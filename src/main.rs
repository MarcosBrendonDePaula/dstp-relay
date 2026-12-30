//! DSTP Relay — tiny HTTP proxy that bridges the DST mod to a remote DSTP
//! backend. The DST Lua sandbox only allows QueryServer() to 127.0.0.1 /
//! localhost and a hardcoded list of Klei domains, so the mod can't reach a
//! public backend directly. This relay listens on 127.0.0.1 (which passes the
//! sandbox check) and forwards every request to the configured upstream.
//!
//! Ships as a single self-contained executable. No install, no deps.
//!
//! Config precedence (highest to lowest):
//!   1. env vars DSTP_UPSTREAM / DSTP_PORT / DSTP_TOKEN
//!   2. dstp-relay.config.json next to the binary
//!   3. baked-in defaults at build time
//!
//! This is a 1:1 port of the original relay.ts (Bun) to Rust, for a ~400KB
//! binary instead of 116MB.

mod fast;
mod identity;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio_tungstenite::tungstenite::Message;

use crate::identity::Identity;

// ─── Baked defaults ─────────────────────────────────────────────────────
// Edit these before `cargo build --release` to embed your production upstream.
const BAKED_UPSTREAM: &str = "https://dstp.marcosbrendon.com";
// Port 47834 chosen from IANA unassigned range to avoid conflicts with
// common dev services (Node 3000, Vite 5173, Tomcat 8080, etc).
const BAKED_PORT: u16 = 47834;

// Central config fetched from git at startup. One JSON with a `prod` and a
// `dev` entry; the relay picks one by DSTP_ENV (default: prod). Editing this
// in the repo re-points every relay on its next boot — no recompile.
const REMOTE_CONFIG_URL: &str =
    "https://raw.githubusercontent.com/MarcosBrendonDePaula/dstp-relay/main/relay-config.json";

// ─── Config ─────────────────────────────────────────────────────────────

#[derive(Clone)]
struct Config {
    upstream: String,
    port: u16,
    token: Option<String>,
}

fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

// Overlay a JSON object's upstream/port/token onto an existing Config.
fn apply_json(cfg: &mut Config, v: &Value) {
    if let Some(u) = v.get("upstream").and_then(|x| x.as_str()) {
        if !u.is_empty() {
            cfg.upstream = u.to_string();
        }
    }
    if let Some(p) = v.get("port").and_then(|x| x.as_u64()) {
        if p > 0 && p < 65536 {
            cfg.port = p as u16;
        }
    }
    if let Some(t) = v.get("token").and_then(|x| x.as_str()) {
        if !t.is_empty() {
            cfg.token = Some(t.to_string());
        }
    }
}

// Fetch the central config from git and pick the prod/dev entry.
// Returns None on any failure — the caller falls back to local/baked.
async fn fetch_remote_config(http: &reqwest::Client, env: &str) -> Option<Value> {
    let res = http.get(REMOTE_CONFIG_URL).send().await.ok()?;
    if !res.status().is_success() {
        return None;
    }
    let body = res.text().await.ok()?;
    let root: Value = serde_json::from_str(&body).ok()?;
    root.get(env).cloned()
}

// Config precedence (highest to lowest):
//   1. env vars DSTP_UPSTREAM / DSTP_PORT / DSTP_TOKEN
//   2. dstp-relay.config.json next to the binary (or CWD)
//   3. central config from git, entry chosen by DSTP_ENV (default: prod)
//   4. baked-in defaults
async fn load_config(http: &reqwest::Client) -> Config {
    // Start from baked defaults.
    let mut cfg = Config {
        upstream: BAKED_UPSTREAM.to_string(),
        port: BAKED_PORT,
        token: None,
    };

    // (3) Remote git config. DSTP_ENV selects the entry; default "prod".
    let env = std::env::var("DSTP_ENV").unwrap_or_else(|_| "prod".to_string());
    match fetch_remote_config(http, &env).await {
        Some(entry) => {
            apply_json(&mut cfg, &entry);
            println!("[relay] Using remote config (env: {}) -> {}", env, cfg.upstream);
        }
        None => {
            eprintln!(
                "[relay] Remote config unavailable (env: {}), falling back to local/baked",
                env
            );
        }
    }

    // (2) Local config file next to the binary, then CWD.
    let mut candidates: Vec<std::path::PathBuf> = Vec::new();
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            candidates.push(dir.join("dstp-relay.config.json"));
        }
    }
    if let Ok(cwd) = std::env::current_dir() {
        candidates.push(cwd.join("dstp-relay.config.json"));
    }
    for path in candidates {
        if path.exists() {
            match std::fs::read_to_string(&path) {
                Ok(raw) => match serde_json::from_str::<Value>(&raw) {
                    Ok(v) => {
                        apply_json(&mut cfg, &v);
                        println!("[relay] Using local config: {}", path.display());
                        break;
                    }
                    Err(e) => eprintln!("[relay] Failed to parse {}: {}", path.display(), e),
                },
                Err(e) => eprintln!("[relay] Failed to read {}: {}", path.display(), e),
            }
        }
    }

    // (1) Env vars win over everything.
    if let Ok(u) = std::env::var("DSTP_UPSTREAM") {
        if !u.is_empty() {
            cfg.upstream = u;
        }
    }
    if let Some(p) = std::env::var("DSTP_PORT").ok().and_then(|s| s.parse::<u16>().ok()).filter(|p| *p > 0) {
        cfg.port = p;
    }
    if let Some(t) = std::env::var("DSTP_TOKEN").ok().filter(|s| !s.is_empty()) {
        cfg.token = Some(t);
    }

    cfg
}

// ─── Shared runtime state ───────────────────────────────────────────────

// Rolling latency stats for the live dashboard. Keeps the last N upstream
// round-trip times (ms) for a sparkline + avg/min/max/jitter.
const LAT_WINDOW: usize = 60;

struct Metrics {
    started_at: i64,
    latencies: std::collections::VecDeque<f64>, // last N request times (ms)
    last_req_count: u64,                          // for req/s between ticks
    last_tick_at: i64,
}

impl Metrics {
    fn new(now: i64) -> Self {
        Metrics {
            started_at: now,
            latencies: std::collections::VecDeque::with_capacity(LAT_WINDOW),
            last_req_count: 0,
            last_tick_at: now,
        }
    }
    fn record(&mut self, ms: f64) {
        if self.latencies.len() == LAT_WINDOW {
            self.latencies.pop_front();
        }
        self.latencies.push_back(ms);
    }
}

struct AppState {
    cfg: Config,
    verbose: bool,
    use_ws: bool,
    http: reqwest::Client,

    request_count: AtomicU64,
    error_count: AtomicU64,
    last_upstream_ok_at: AtomicI64,
    metrics: Mutex<Metrics>,
    // Transport actually used by the last /dst/sync: 0=none yet, 1=WS, 2=HTTP.
    // Lets the dashboard show whether we're on the fast WS tunnel or the
    // HTTP fallback.
    last_sync_transport: AtomicU8,

    // WebSocket tunnel state
    ws_ready: AtomicBool,
    ws_seq: AtomicU64,
    ws_tx: Mutex<Option<mpsc::UnboundedSender<Message>>>,
    ws_pending: Mutex<HashMap<u64, oneshot::Sender<Value>>>,
    /// Per shard: the commands waiting for the mod, and whether the panel is answering.
    shards: fast::Shards,
    /// How long a poll with nothing to say waits for a command before it is answered.
    hold: Duration,

    identity: Identity,
    /// The panel's clock minus ours, learnt when it refuses a signature.
    clock_offset: AtomicI64,
    /// The panel accepted this connection's signature: only then syncs go through it.
    ws_signed: AtomicBool,
    /// Set when the upstream is not the panel this relay was paired with: nothing is sent.
    blocked: AtomicBool,
    /// What the last pairing or authentication said, for the dashboard.
    notice: std::sync::Mutex<String>,
}

fn say(state: &AppState, text: &str) {
    if state.verbose {
        println!("[relay] {}", text);
    }
    if let Ok(mut notice) = state.notice.lock() {
        *notice = text.to_string();
    }
}

/// Shows the code to the panel, signed with this relay's key. On success the panel address is pinned.
async fn pair(state: Arc<AppState>, code: String) -> bool {
    let code = code.trim().to_uppercase();
    let url = format!("{}/api/dst/pair", state.cfg.upstream.trim_end_matches('/'));
    let body = json!({ "code": code, "key": state.identity.public_key(), "signature": state.identity.sign_pair(&code) });
    let answer = state.http.post(&url).header("content-type", "application/json").body(body.to_string()).send().await;
    let answer: Value = match answer {
        Ok(res) => res.text().await.ok().and_then(|t| serde_json::from_str(&t).ok()).unwrap_or(Value::Null),
        Err(e) => {
            say(&state, &format!("Pareamento falhou: {}", e));
            return false;
        }
    };
    if let Some(server) = answer.get("server_id").and_then(|s| s.as_str()) {
        if let Err(e) = identity::pin(&identity::home(), &state.cfg.upstream) {
            say(&state, &format!("Pareado, mas nao consegui gravar o endereco: {}", e));
        } else {
            say(&state, &format!("Pareado com o servidor {}", server));
        }
        state.blocked.store(false, Ordering::SeqCst);
        // drop the socket, so the next one starts signed
        *state.ws_tx.lock().await = None;
        return true;
    }
    let why = match answer.get("error").and_then(|e| e.as_str()) {
        Some("invalid_code") => "codigo errado ou vencido",
        Some("too_many_attempts") => "muitas tentativas, espere um minuto",
        _ => "o painel recusou (versao antiga?)",
    };
    say(&state, &format!("Pareamento falhou: {}", why));
    false
}

// ─── WebSocket tunnel ───────────────────────────────────────────────────
// Each DST sync HTTP request from the mod is tunneled as one WS message
// (request/response correlated by `id`). One persistent TLS connection.

fn ws_url(upstream: &str) -> Option<String> {
    let mut u = url::Url::parse(upstream).ok()?;
    let scheme = if u.scheme() == "https" { "wss" } else { "ws" };
    u.set_scheme(scheme).ok()?;
    u.set_path("/api/dst/relay");
    u.set_query(None);
    Some(u.to_string())
}

async fn connect_ws(state: Arc<AppState>) {
    if !state.use_ws {
        return;
    }
    let url = match ws_url(&state.cfg.upstream) {
        Some(u) => u,
        None => return,
    };
    let mut reconnect_delay = 1000u64;

    loop {
        if state.blocked.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_secs(1)).await;
            continue;
        }
        if state.verbose {
            println!("[relay-ws] connecting to {}", url);
        }
        match tokio_tungstenite::connect_async(&url).await {
            Ok((ws_stream, _)) => {
                reconnect_delay = 1000;
                println!("[relay-ws] connected to {}", url);
                // ready once the panel accepts the signature; an older panel never asks, so after a moment
                state.ws_signed.store(false, Ordering::SeqCst);
                let opened = state.clone();
                tokio::spawn(async move {
                    for _ in 0..30 {
                        if opened.ws_signed.load(Ordering::SeqCst) {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    if opened.ws_tx.lock().await.is_some() {
                        opened.ws_ready.store(true, Ordering::SeqCst);
                    }
                });

                let (mut write, mut read) = ws_stream.split();
                let (tx, mut rx) = mpsc::unbounded_channel::<Message>();
                {
                    *state.ws_tx.lock().await = Some(tx);
                }

                // Writer task: drains outbound messages onto the socket.
                let writer = tokio::spawn(async move {
                    while let Some(msg) = rx.recv().await {
                        if write.send(msg).await.is_err() {
                            break;
                        }
                    }
                    // the sender was dropped (a pairing): closing ends the read loop too
                    let _ = write.close().await;
                });

                // Reader loop: dispatch incoming messages.
                while let Some(item) = read.next().await {
                    match item {
                        Ok(Message::Text(txt)) => handle_ws_message(&state, &txt).await,
                        Ok(Message::Binary(bin)) => {
                            if let Ok(txt) = String::from_utf8(bin.to_vec()) {
                                handle_ws_message(&state, &txt).await;
                            }
                        }
                        Ok(Message::Close(_)) | Err(_) => break,
                        _ => {}
                    }
                }

                // Disconnected: tear down.
                state.ws_ready.store(false, Ordering::SeqCst);
                state.shards.disconnected();
                *state.ws_tx.lock().await = None;
                writer.abort();
                // Reject all pending requests.
                {
                    let mut pending = state.ws_pending.lock().await;
                    pending.clear(); // dropping senders rejects the receivers
                }
                println!(
                    "[relay-ws] disconnected, reconnecting in {}ms",
                    reconnect_delay
                );
            }
            Err(e) => {
                if state.verbose {
                    eprintln!("[relay-ws] error: {}", e);
                }
                println!(
                    "[relay-ws] disconnected, reconnecting in {}ms",
                    reconnect_delay
                );
            }
        }

        tokio::time::sleep(Duration::from_millis(reconnect_delay)).await;
        reconnect_delay = (reconnect_delay * 2).min(30_000);
    }
}

async fn handle_ws_message(state: &Arc<AppState>, txt: &str) {
    let msg: Value = match serde_json::from_str(txt) {
        Ok(v) => v,
        Err(e) => {
            if state.verbose {
                eprintln!("[relay-ws] bad message: {}", e);
            }
            return;
        }
    };

    // The panel asks who we are when the socket opens.
    match msg.get("type").and_then(|t| t.as_str()) {
        Some("challenge") => {
            if let Some(nonce) = msg.get("nonce").and_then(|n| n.as_str()) {
                let time = now_ms() + state.clock_offset.load(Ordering::SeqCst);
                let answer = json!({ "type": "auth", "key": state.identity.public_key(), "time": time,
                    "signature": state.identity.sign_ws(nonce, time) });
                if let Some(sender) = state.ws_tx.lock().await.as_ref() {
                    let _ = sender.send(Message::Text(answer.to_string()));
                }
            }
            return;
        }
        Some("auth.error") => {
            if let Some(panel) = msg.get("time").and_then(|t| t.as_i64()) {
                state.clock_offset.store(panel - now_ms(), Ordering::SeqCst);
            }
            say(state, "O painel nao aceitou a assinatura; tentando de novo");
            // drop the socket: the next one signs with the panel's time
            *state.ws_tx.lock().await = None;
            return;
        }
        Some("auth.ok") => {
            state.ws_signed.store(true, Ordering::SeqCst);
            return;
        }
        _ => {}
    }

    // Server push: a command was enqueued for this shard. Buffer it locally
    // so the mod's next poll gets it instantly without a round-trip.
    if msg.get("type").and_then(|t| t.as_str()) == Some("command") {
        if let (Some(shard_id), Some(command)) = (
            msg.get("shard_id").and_then(|s| s.as_str()),
            msg.get("command"),
        ) {
            state.shards.push(shard_id, command.clone());
            if state.verbose {
                let ctype = command
                    .get("type")
                    .and_then(|t| t.as_str())
                    .unwrap_or("?");
                println!("[relay-ws] push received: {} -> {}", ctype, shard_id);
            }
            return;
        }
    }

    // Response to a sync request we sent.
    if let Some(id) = msg.get("id").and_then(|i| i.as_u64()) {
        let mut pending = state.ws_pending.lock().await;
        if let Some(sender) = pending.remove(&id) {
            let data = msg.get("data").cloned().unwrap_or(Value::Null);
            let _ = sender.send(data);
        }
    }
}

fn is_ws_ready(state: &AppState) -> bool {
    state.ws_ready.load(Ordering::SeqCst)
}

async fn send_sync_via_ws(state: &Arc<AppState>, sync_data: Value) -> Result<Value, String> {
    if !is_ws_ready(state) {
        return Err("ws_not_ready".into());
    }
    let id = state.ws_seq.fetch_add(1, Ordering::SeqCst) + 1;
    let (tx, rx) = oneshot::channel::<Value>();
    {
        state.ws_pending.lock().await.insert(id, tx);
    }
    let payload = json!({ "id": id, "type": "sync", "data": sync_data });
    {
        let guard = state.ws_tx.lock().await;
        match guard.as_ref() {
            Some(sender) => {
                if sender.send(Message::Text(payload.to_string())).is_err() {
                    state.ws_pending.lock().await.remove(&id);
                    return Err("ws_send_failed".into());
                }
            }
            None => {
                state.ws_pending.lock().await.remove(&id);
                return Err("ws_not_ready".into());
            }
        }
    }
    match tokio::time::timeout(Duration::from_secs(10), rx).await {
        Ok(Ok(v)) => Ok(v),
        Ok(Err(_)) => Err("websocket_closed".into()),
        Err(_) => {
            state.ws_pending.lock().await.remove(&id);
            Err("ws_timeout".into())
        }
    }
}

// Dedupe key matching relay.ts: `${type}|${queued_at}|${JSON(data)}`.
fn command_key(c: &Value) -> String {
    let ctype = c.get("type").and_then(|t| t.as_str()).unwrap_or("");
    let queued = match c.get("queued_at") {
        Some(Value::Null) | None => String::new(),
        Some(v) => v.to_string().trim_matches('"').to_string(),
    };
    let data = c
        .get("data")
        .cloned()
        .unwrap_or_else(|| json!({}))
        .to_string();
    format!("{}|{}|{}", ctype, queued, data)
}

// ─── HTTP handler ───────────────────────────────────────────────────────

fn full(body: impl Into<Bytes>) -> Full<Bytes> {
    Full::new(body.into())
}

async fn handle(
    state: Arc<AppState>,
    req: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, std::convert::Infallible> {
    state.request_count.fetch_add(1, Ordering::SeqCst);

    let method = req.method().clone();
    let path = req.uri().path().to_string();
    let query = req.uri().query().map(|q| q.to_string());
    let path_and_query = match &query {
        Some(q) => format!("{}?{}", path, q),
        None => path.clone(),
    };

    // Status endpoints — handy for diagnostics without touching upstream.
    if path == "/" || path == "/relay-status" {
        let transport = match state.last_sync_transport.load(Ordering::SeqCst) {
            1 => "ws",
            2 => "http",
            _ => "none",
        };
        let body = json!({
            "relay": "DSTP",
            "listening": format!("http://127.0.0.1:{}", state.cfg.port),
            "upstream": state.cfg.upstream,
            "requests": state.request_count.load(Ordering::SeqCst),
            "errors": state.error_count.load(Ordering::SeqCst),
            "lastUpstreamOkAt": state.last_upstream_ok_at.load(Ordering::SeqCst),
            "wsReady": is_ws_ready(&state),
            "syncTransport": transport,
        });
        let s = serde_json::to_string_pretty(&body).unwrap_or_default();
        return Ok(Response::builder()
            .status(StatusCode::OK)
            .header("content-type", "application/json")
            .body(full(s))
            .unwrap());
    }

    let host = req.headers().get("host").and_then(|h| h.to_str().ok()).unwrap_or("");
    let host = host.rsplit_once(':').map(|(h, _)| h).unwrap_or(host);
    if req.headers().contains_key("origin") || !(host.is_empty() || host == "127.0.0.1" || host == "localhost") {
        return Ok(Response::builder().status(StatusCode::FORBIDDEN).body(full("")).unwrap());
    }

    // Read request body up front (needed for both WS fast-path and HTTP).
    let req_headers = req.headers().clone();
    let body_bytes = match req.into_body().collect().await {
        Ok(c) => c.to_bytes(),
        Err(_) => Bytes::new(),
    };

    if state.verbose {
        println!("[relay] -> {} {}", method, path_and_query);
    }

    if state.blocked.load(Ordering::SeqCst) {
        return Ok(Response::builder()
            .status(StatusCode::BAD_GATEWAY)
            .header("content-type", "application/json")
            .body(full(json!({ "error": "relay_panel_changed" }).to_string()))
            .unwrap());
    }

    // Fast path: tunnel DST sync through the persistent WebSocket if it's up.
    if method == hyper::Method::POST && path == "/api/dst/sync" && is_ws_ready(&state) {
        if let Some(resp) = try_ws_sync(&state, &body_bytes).await {
            return Ok(resp);
        }
        // else fall through to HTTP path
    }

    // Build upstream target URL preserving path + query.
    let target = format!(
        "{}{}",
        state.cfg.upstream.trim_end_matches('/'),
        path_and_query
    );

    // Clone headers, strip hop-by-hop, fix Host.
    let upstream_host = url::Url::parse(&state.cfg.upstream)
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_string()))
        .unwrap_or_default();

    let mut headers = reqwest::header::HeaderMap::new();
    for (name, value) in req_headers.iter() {
        let n = name.as_str().to_ascii_lowercase();
        // Strip accept-encoding: let reqwest negotiate + transparently decode
        // compression. Otherwise the upstream's gzip/br body would be forwarded
        // compressed and DST's libcurl (which doesn't decode) gets garbage.
        // x-dstp-key and friends are ours to set: whatever came in is dropped
        if n == "host" || n == "connection" || n == "content-length" || n == "accept-encoding" || n == "x-forwarded-for" || n.starts_with("x-dstp-") {
            continue;
        }
        if let (Ok(hn), Ok(hv)) = (
            reqwest::header::HeaderName::from_bytes(name.as_str().as_bytes()),
            reqwest::header::HeaderValue::from_bytes(value.as_bytes()),
        ) {
            headers.insert(hn, hv);
        }
    }
    if let Ok(hv) = reqwest::header::HeaderValue::from_str(&upstream_host) {
        headers.insert(reqwest::header::HOST, hv);
    }
    headers.insert("x-dstp-relay", reqwest::header::HeaderValue::from_static("1"));
    if let Some(token) = &state.cfg.token {
        if let Ok(hv) = reqwest::header::HeaderValue::from_str(token) {
            headers.insert("x-dstp-relay-token", hv);
        }
    }

    if method == hyper::Method::POST && path == "/api/dst/sync" {
        let time = now_ms() + state.clock_offset.load(Ordering::SeqCst);
        for (name, value) in [
            ("x-dstp-key", state.identity.public_key()),
            ("x-dstp-time", time.to_string()),
            ("x-dstp-signature", state.identity.sign_http(&path, time, &body_bytes)),
        ] {
            if let Ok(hv) = reqwest::header::HeaderValue::from_str(&value) {
                headers.insert(reqwest::header::HeaderName::from_static(name), hv);
            }
        }
    }

    let send_body = !(method == hyper::Method::GET || method == hyper::Method::HEAD);
    let rmethod = reqwest::Method::from_bytes(method.as_str().as_bytes())
        .unwrap_or(reqwest::Method::GET);

    let mut builder = state.http.request(rmethod, &target).headers(headers);
    if send_body {
        builder = builder.body(body_bytes.to_vec());
    }

    // Timeout (10s) is configured on the client; map errors to 502/504.
    let started = std::time::Instant::now();
    match builder.send().await {
        Ok(res) => {
            state.last_upstream_ok_at.store(now_ms(), Ordering::SeqCst);
            state.metrics.lock().await.record(started.elapsed().as_secs_f64() * 1000.0);
            // A sync that reached here used the HTTP fallback (WS was down or
            // the WS attempt failed). Mark it so the dashboard can show it.
            if path == "/api/dst/sync" {
                state.last_sync_transport.store(2, Ordering::SeqCst); // 2 = HTTP
            }
            let status = res.status();
            let ct = res
                .headers()
                .get(reqwest::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .map(|s| s.to_string());
            // reqwest auto-decompresses; we rebuild headers cleanly so DST's
            // libcurl doesn't try to re-decompress plain bytes.
            let bytes = res.bytes().await.unwrap_or_default();
            if status.as_u16() == 503 {
                if let Some(panel) = serde_json::from_slice::<Value>(&bytes).ok().and_then(|v| v.get("time").and_then(|t| t.as_i64())) {
                    state.clock_offset.store(panel - now_ms(), Ordering::SeqCst);
                }
            }

            if state.verbose {
                println!(
                    "[relay] <- {} {} {} ({}b)",
                    status.as_u16(),
                    method,
                    path,
                    bytes.len()
                );
            }

            let mut out = Response::builder().status(status.as_u16());
            if let Some(ct) = ct {
                out = out.header("content-type", ct);
            }
            out = out.header("content-length", bytes.len().to_string());
            Ok(out.body(full(bytes)).unwrap())
        }
        Err(e) => {
            state.error_count.fetch_add(1, Ordering::SeqCst);
            let is_timeout = e.is_timeout();
            eprintln!(
                "[relay] {} {} -> {}",
                method,
                path,
                if is_timeout {
                    "TIMEOUT after 10s".to_string()
                } else {
                    e.to_string()
                }
            );
            let err = json!({
                "error": if is_timeout { "relay_upstream_timeout" } else { "relay_upstream_unreachable" },
                "message": e.to_string(),
            });
            Ok(Response::builder()
                .status(StatusCode::BAD_GATEWAY)
                .header("content-type", "application/json")
                .body(full(err.to_string()))
                .unwrap())
        }
    }
}

fn json_ok(body: String) -> Response<Full<Bytes>> {
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "application/json")
        .header("content-length", body.len().to_string())
        .body(full(body))
        .unwrap()
}

async fn try_ws_sync(state: &Arc<AppState>, body_bytes: &Bytes) -> Option<Response<Full<Bytes>>> {
    // DST's json.encode emits \' for single quotes (invalid JSON). Fix it.
    let raw = String::from_utf8_lossy(body_bytes);
    let fixed = raw.replace("\\'", "'");
    let sync_payload: Value = if fixed.is_empty() {
        json!({})
    } else {
        match serde_json::from_str(&fixed) {
            Ok(v) => v,
            Err(_) => return None, // fall through to HTTP
        }
    };

    let shard_id = sync_payload
        .get("shard_id")
        .and_then(|s| s.as_str())
        .unwrap_or("")
        .to_string();

    // Nothing to deliver and the panel is answering: reply now, send the state behind.
    if !shard_id.is_empty() && fast::only_state(&sync_payload) && state.shards.panel_is_fresh(&shard_id) && is_ws_ready(state) {
        if state.shards.begin(&shard_id) {
            let (st, sid) = (state.clone(), shard_id.clone());
            tokio::spawn(async move {
                let started = std::time::Instant::now();
                let answer = send_sync_via_ws(&st, sync_payload).await.ok();
                if answer.is_some() {
                    st.metrics.lock().await.record(started.elapsed().as_secs_f64() * 1000.0);
                    st.last_upstream_ok_at.store(now_ms(), Ordering::SeqCst);
                }
                st.shards.finish(&sid, answer);
            });
        }
        let since = std::time::Instant::now();
        while since.elapsed() < state.hold && !state.shards.has_commands(&shard_id) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        state.last_sync_transport.store(1, Ordering::SeqCst); // 1 = WS
        return Some(json_ok(state.shards.answer(&shard_id).to_string()));
    }

    let started = std::time::Instant::now();
    let response = match send_sync_via_ws(state, sync_payload).await {
        Ok(v) => v,
        Err(e) => {
            if state.verbose {
                println!("[relay] WS sync failed ({}), falling back to HTTP", e);
            }
            state.shards.absorb(&shard_id, None);
            return None;
        }
    };
    state.metrics.lock().await.record(started.elapsed().as_secs_f64() * 1000.0);
    state.last_sync_transport.store(1, Ordering::SeqCst); // 1 = WS

    // A refusal must not reach the mod as delivered: it keeps its events on a 503.
    if response.get("error").and_then(|e| e.as_str()) == Some("relay_key_required") {
        state.shards.absorb(&shard_id, None);
        return Some(
            Response::builder()
                .status(StatusCode::SERVICE_UNAVAILABLE)
                .header("content-type", "application/json")
                .body(full(response.to_string()))
                .unwrap(),
        );
    }

    // Any other refusal goes as it is, and the commands stay for a poll that is accepted.
    let merged_response = if response.get("error").is_some() || !response.is_object() || shard_id.is_empty() {
        state.shards.absorb(&shard_id, None);
        response
    } else {
        state.shards.absorb(&shard_id, Some(response));
        state.shards.answer(&shard_id)
    };

    let body_str = merged_response.to_string();
    state.last_upstream_ok_at.store(now_ms(), Ordering::SeqCst);
    if state.verbose {
        println!("[relay] <- WS 200 POST /api/dst/sync ({}b)", body_str.len());
    }

    Some(json_ok(body_str))
}

// ─── Live dashboard (ratatui TUI) ───────────────────────────────────────

struct LatStats {
    avg: f64,
    min: f64,
    max: f64,
    last: f64,
    jitter: f64, // mean absolute deviation from avg
    n: usize,
}

fn lat_stats(data: &std::collections::VecDeque<f64>) -> LatStats {
    if data.is_empty() {
        return LatStats { avg: 0.0, min: 0.0, max: 0.0, last: 0.0, jitter: 0.0, n: 0 };
    }
    let n = data.len();
    let sum: f64 = data.iter().sum();
    let avg = sum / n as f64;
    let min = data.iter().cloned().fold(f64::INFINITY, f64::min);
    let max = data.iter().cloned().fold(f64::NEG_INFINITY, f64::max);
    let last = *data.back().unwrap();
    let jitter = data.iter().map(|v| (v - avg).abs()).sum::<f64>() / n as f64;
    LatStats { avg, min, max, last, jitter, n }
}

fn fmt_uptime(secs: i64) -> String {
    let s = secs.max(0);
    let (h, m, sec) = (s / 3600, (s % 3600) / 60, s % 60);
    if h > 0 { format!("{}h{:02}m{:02}s", h, m, sec) }
    else if m > 0 { format!("{}m{:02}s", m, sec) }
    else { format!("{}s", sec) }
}

// A health label for latency variation (jitter).
fn jitter_label(jitter: f64) -> (&'static str, ratatui::style::Color) {
    use ratatui::style::Color;
    if jitter < 5.0 { ("estavel", Color::Green) }
    else if jitter < 20.0 { ("ok", Color::Green) }
    else if jitter < 50.0 { ("instavel", Color::Yellow) }
    else { ("ruim", Color::Red) }
}

// Snapshot of everything the dashboard renders, sampled once per tick.
struct DashSnapshot {
    reqs: u64,
    errs: u64,
    rps: f64,
    ws_up: bool,
    transport: u8, // 0=nenhum sync ainda, 1=WS, 2=HTTP
    uptime: String,
    last_sync: String,
    stats: LatStats,
    history: Vec<(f64, f64)>, // (x, y) points for the latency chart
    paused: bool,
    notice: String,
    typing: Option<String>,
}

fn draw_dashboard(f: &mut ratatui::Frame, cfg: &Config, s: &DashSnapshot) {
    use ratatui::layout::{Constraint, Direction, Layout, Alignment};
    use ratatui::style::{Color, Modifier, Style};
    use ratatui::text::{Line, Span};
    use ratatui::widgets::{Axis, Block, Borders, Chart, Dataset, GraphType, Paragraph};
    use ratatui::symbols;

    let area = f.area();
    let chunks = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(4), // header
            Constraint::Length(6), // stats
            Constraint::Min(8),    // latency chart
            Constraint::Length(1), // footer
        ])
        .split(area);

    // ── Header ──
    let ws = if s.ws_up {
        Span::styled("● ONLINE", Style::default().fg(Color::Green).add_modifier(Modifier::BOLD))
    } else {
        Span::styled("○ OFFLINE", Style::default().fg(Color::Red).add_modifier(Modifier::BOLD))
    };
    // Transport actually carrying the sync (WS fast tunnel vs HTTP fallback).
    let transport = match s.transport {
        1 => Span::styled("WebSocket", Style::default().fg(Color::Green).add_modifier(Modifier::BOLD)),
        2 => Span::styled("HTTP (fallback)", Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)),
        _ => Span::styled("aguardando", Style::default().fg(Color::DarkGray)),
    };
    let header = Paragraph::new(vec![
        Line::from(vec![
            Span::styled("DSTP Relay", Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::raw(format!("  ·  127.0.0.1:{}  ·  túnel ", cfg.port)),
            ws,
            Span::raw("  ·  via "),
            transport,
        ]),
        Line::from(Span::styled(format!("→ {}", cfg.upstream), Style::default().fg(Color::DarkGray))),
    ])
    .block(Block::default().borders(Borders::ALL).title(" relay "));
    f.render_widget(header, chunks[0]);

    // ── Stats row ──
    let st = &s.stats;
    let stats = Paragraph::new(vec![
        Line::from(vec![
            Span::styled("Requests  ", Style::default().fg(Color::Gray)),
            Span::styled(format!("{}", s.reqs), Style::default().fg(Color::White).add_modifier(Modifier::BOLD)),
            Span::raw(format!("  ·  {:.1} req/s  ·  ", s.rps)),
            Span::styled(format!("{} err", s.errs), Style::default().fg(if s.errs > 0 { Color::Red } else { Color::DarkGray })),
        ]),
        Line::from(vec![
            Span::styled("Latência  ", Style::default().fg(Color::Gray)),
            Span::styled(format!("{:.0}ms", st.last), Style::default().fg(Color::Cyan).add_modifier(Modifier::BOLD)),
            Span::raw(format!("  atual  ·  {:.0} média  ·  {:.0} min  ·  {:.0} max", st.avg, st.min, st.max)),
        ]),
        Line::from({
            let (label, color) = jitter_label(st.jitter);
            vec![
                Span::styled("Variação  ", Style::default().fg(Color::Gray)),
                Span::styled(format!("±{:.0}ms ", st.jitter), Style::default().fg(color).add_modifier(Modifier::BOLD)),
                Span::styled(format!("[{}]", label), Style::default().fg(color)),
                Span::raw(format!("   uptime {}  ·  sync {}", s.uptime, s.last_sync)),
            ]
        }),
    ])
    .block(Block::default().borders(Borders::ALL).title(" métricas "));
    f.render_widget(stats, chunks[1]);

    // ── Latency chart ──
    if s.history.len() >= 2 {
        let ymax = s.history.iter().map(|(_, y)| *y).fold(0.0_f64, f64::max).max(10.0);
        let xmax = s.history.last().map(|(x, _)| *x).unwrap_or(1.0);
        let datasets = vec![Dataset::default()
            .marker(symbols::Marker::Braille)
            .graph_type(GraphType::Line)
            .style(Style::default().fg(Color::Cyan))
            .data(&s.history)];
        let chart = Chart::new(datasets)
            .block(Block::default().borders(Borders::ALL).title(" latência upstream (ms) "))
            .x_axis(Axis::default().style(Style::default().fg(Color::DarkGray)).bounds([0.0, xmax.max(1.0)]))
            .y_axis(
                Axis::default()
                    .style(Style::default().fg(Color::DarkGray))
                    .labels([
                        Line::from("0"),
                        Line::from(format!("{:.0}", ymax / 2.0)),
                        Line::from(format!("{:.0}", ymax)),
                    ])
                    .bounds([0.0, ymax]),
            );
        f.render_widget(chart, chunks[2]);
    } else {
        let waiting = Paragraph::new("aguardando tráfego…")
            .style(Style::default().fg(Color::DarkGray))
            .alignment(Alignment::Center)
            .block(Block::default().borders(Borders::ALL).title(" latência upstream (ms) "));
        f.render_widget(waiting, chunks[2]);
    }

    // ── Footer ──
    let hint = if s.paused { "PAUSADO" } else { "ao vivo" };
    let footer = Paragraph::new(Line::from(match &s.typing {
        Some(code) => vec![Span::styled(
            format!(" Codigo de pareamento: {}_   (Enter confirma, Esc cancela)", code),
            Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD),
        )],
        None => vec![
            Span::styled(format!(" {} ", hint), Style::default().fg(if s.paused { Color::Yellow } else { Color::Green })),
            Span::styled("·  q sair  ·  espaço pausar  ·  c limpar  ·  p parear  ", Style::default().fg(Color::DarkGray)),
            Span::styled(s.notice.clone(), Style::default().fg(Color::Cyan)),
        ],
    }));
    f.render_widget(footer, chunks[3]);
}

// Run the interactive dashboard. Owns the terminal until the user presses q
// (which exits the whole process). Blocking — runs on its own thread.
fn run_tui(state: Arc<AppState>, cfg: Config, runtime: tokio::runtime::Handle) -> std::io::Result<()> {
    use crossterm::event::{self, Event, KeyCode};
    use crossterm::terminal::{disable_raw_mode, enable_raw_mode, EnterAlternateScreen, LeaveAlternateScreen};
    use crossterm::execute;
    use ratatui::backend::CrosstermBackend;
    use ratatui::Terminal;

    enable_raw_mode()?;
    let mut stdout = std::io::stdout();
    execute!(stdout, EnterAlternateScreen)?;
    let backend = CrosstermBackend::new(stdout);
    let mut terminal = Terminal::new(backend)?;

    // Restore the terminal on the way out, no matter how we leave.
    let restore = || {
        let _ = disable_raw_mode();
        let _ = execute!(std::io::stdout(), LeaveAlternateScreen);
    };

    let mut paused = false;
    let mut typing: Option<String> = None;
    let mut last_tick = std::time::Instant::now();
    let tick = Duration::from_millis(1000);

    loop {
        // Sample state for this frame.
        let now = now_ms();
        let reqs = state.request_count.load(Ordering::SeqCst);
        let errs = state.error_count.load(Ordering::SeqCst);
        let last_ok = state.last_upstream_ok_at.load(Ordering::SeqCst);
        let ws_up = is_ws_ready(&state);

        let snapshot = {
            let mut m = state.metrics.blocking_lock();
            let dt = ((now - m.last_tick_at) as f64 / 1000.0).max(0.001);
            let rps = (reqs.saturating_sub(m.last_req_count)) as f64 / dt;
            if !paused {
                m.last_req_count = reqs;
                m.last_tick_at = now;
            }
            let stats = lat_stats(&m.latencies);
            let history: Vec<(f64, f64)> = m
                .latencies
                .iter()
                .enumerate()
                .map(|(i, v)| (i as f64, *v))
                .collect();
            DashSnapshot {
                reqs,
                errs,
                rps,
                ws_up,
                transport: state.last_sync_transport.load(Ordering::SeqCst),
                uptime: fmt_uptime((now - m.started_at) / 1000),
                last_sync: if last_ok == 0 { "nunca".into() } else { format!("{}s atras", (now - last_ok) / 1000) },
                stats,
                history,
                paused,
                notice: state.notice.lock().map(|n| n.clone()).unwrap_or_default(),
                typing: typing.clone(),
            }
        };

        terminal.draw(|f| draw_dashboard(f, &cfg, &snapshot))?;
        last_tick = std::time::Instant::now();

        // Poll keys for up to one tick; redraw when it elapses.
        if event::poll(tick)? {
            if let Event::Key(key) = event::read()? {
                // Windows reports press and release: only one of them types
                if key.kind == crossterm::event::KeyEventKind::Release {
                    continue;
                }
                if let Some(code) = typing.as_mut() {
                    match key.code {
                        KeyCode::Char(c) if c.is_ascii_alphanumeric() && code.len() < 8 => code.push(c.to_ascii_uppercase()),
                        KeyCode::Backspace => {
                            code.pop();
                        }
                        KeyCode::Esc => typing = None,
                        KeyCode::Enter => {
                            if let Some(code) = typing.take() {
                                runtime.spawn(pair(state.clone(), code));
                            }
                        }
                        _ => {}
                    }
                    continue;
                }
                match key.code {
                    KeyCode::Char('p') => typing = Some(String::new()),
                    KeyCode::Char('q') | KeyCode::Esc => {
                        restore();
                        std::process::exit(0);
                    }
                    KeyCode::Char(' ') => paused = !paused,
                    KeyCode::Char('c') => {
                        let mut m = state.metrics.blocking_lock();
                        m.latencies.clear();
                    }
                    _ => {}
                }
            }
        }
    }
}

// ─── Banner & heartbeat ─────────────────────────────────────────────────

fn pad(s: &str, w: usize) -> String {
    let mut out = s.to_string();
    if out.len() > w {
        out.truncate(w);
    } else {
        while out.len() < w {
            out.push(' ');
        }
    }
    out
}

fn banner(cfg: &Config) {
    println!();
    println!("╔═══════════════════════════════════════════════════════════════╗");
    println!("║                    DSTP Relay (running)                       ║");
    println!("╠═══════════════════════════════════════════════════════════════╣");
    println!("║  Listening:  http://127.0.0.1:{}║", pad(&cfg.port.to_string(), 31));
    println!("║  Upstream:   {}║", pad(&cfg.upstream, 49));
    println!("║                                                               ║");
    println!("║  In the DST mod config, set BACKEND_URL to:                   ║");
    println!("║    http://127.0.0.1:{}║", pad(&cfg.port.to_string(), 41));
    println!("║                                                               ║");
    println!("║  Keep this window open. Close it to stop the relay.           ║");
    println!("╚═══════════════════════════════════════════════════════════════╝");
    println!();
}

// ─── main ───────────────────────────────────────────────────────────────

#[tokio::main]
async fn main() {
    let verbose = std::env::var("DSTP_VERBOSE").ok().as_deref() == Some("1");
    let use_ws = std::env::var("DSTP_USE_WS").ok().as_deref() != Some("0");

    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("failed to build http client");

    // Resolve config (env > local file > remote git > baked). Uses `http` to
    // fetch the central config from the dstp-relay repo.
    let cfg = load_config(&http).await;

    let home = identity::home();
    let identity = match Identity::load(&home) {
        Ok(id) => id,
        Err(e) => {
            eprintln!("[relay] AVISO: nao consegui ler ou criar a chave ({}). Sigo sem pareamento guardado.", e);
            match Identity::temporary() {
                Ok(id) => id,
                Err(e) => {
                    eprintln!("[relay] ERRO: sem numeros aleatorios do sistema: {}", e);
                    std::process::exit(1);
                }
            }
        }
    };
    // `--pair CODIGO` (or DSTP_PAIR): pair once, then run as usual.
    let args: Vec<String> = std::env::args().skip(1).collect();
    let code = args
        .windows(2)
        .find(|w| w[0] == "--pair")
        .map(|w| w[1].clone())
        .or_else(|| std::env::var("DSTP_PAIR").ok().filter(|c| !c.is_empty()));
    let elsewhere = identity::pinned(&home).is_some_and(|panel| panel != cfg.upstream);

    let state = Arc::new(AppState {
        cfg: cfg.clone(),
        verbose,
        use_ws,
        http,
        request_count: AtomicU64::new(0),
        error_count: AtomicU64::new(0),
        last_upstream_ok_at: AtomicI64::new(0),
        metrics: Mutex::new(Metrics::new(now_ms())),
        last_sync_transport: AtomicU8::new(0),
        ws_ready: AtomicBool::new(false),
        ws_seq: AtomicU64::new(0),
        ws_tx: Mutex::new(None),
        ws_pending: Mutex::new(HashMap::new()),
        shards: fast::Shards::default(),
        hold: Duration::from_millis(std::env::var("DSTP_HOLD_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(50).min(2000)),
        identity,
        clock_offset: AtomicI64::new(0),
        ws_signed: AtomicBool::new(false),
        blocked: AtomicBool::new(elsewhere),
        notice: std::sync::Mutex::new(String::new()),
    });
    if elsewhere {
        eprintln!("[relay] ATENCAO: o endereco do painel mudou desde o pareamento; pareie de novo (--pair).");
        say(&state, "Endereco do painel mudou: nada sera enviado ate parear de novo");
    }
    if let Some(code) = code {
        pair(state.clone(), code).await;
    }

    // Start the WS tunnel.
    {
        let st = state.clone();
        tokio::spawn(async move { connect_ws(st).await });
    }

    // Interactive TUI dashboard (ratatui) — flicker-free, keyboard input.
    // In verbose mode we keep the scrolling logs instead.
    if !verbose {
        let st = state.clone();
        let dcfg = cfg.clone();
        // Run the blocking TUI loop on a dedicated thread (crossterm input +
        // ratatui draw are sync; we don't want to block the tokio runtime).
        let runtime = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            if let Err(e) = run_tui(st, dcfg, runtime) {
                eprintln!("[relay] dashboard error: {}", e);
            }
        });
    } else {
        banner(&cfg);
    }

    let addr = SocketAddr::from(([127, 0, 0, 1], cfg.port));
    let listener = match TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
            eprintln!();
            eprintln!("[relay] ERRO: a porta {} ja esta em uso.", cfg.port);
            eprintln!("[relay] Outro relay provavelmente ja esta rodando — feche-o,");
            eprintln!("[relay] ou rode com outra porta:  DSTP_PORT=47835 dstp-relay");
            eprintln!();
            std::process::exit(1);
        }
        Err(e) => {
            eprintln!("[relay] ERRO ao abrir a porta {}: {}", cfg.port, e);
            std::process::exit(1);
        }
    };

    loop {
        let (stream, _) = match listener.accept().await {
            Ok(x) => x,
            Err(e) => {
                eprintln!("[relay] accept error: {}", e);
                continue;
            }
        };
        let io = TokioIo::new(stream);
        let st = state.clone();
        let verbose = st.verbose;
        tokio::spawn(async move {
            let service = service_fn(move |req| {
                let st = st.clone();
                async move { handle(st, req).await }
            });
            if let Err(e) = http1::Builder::new().serve_connection(io, service).await {
                // Mirrors relay.ts error() handler: log and keep serving.
                if verbose {
                    eprintln!("[relay] server error: {}", e);
                }
            }
        });
    }
}
