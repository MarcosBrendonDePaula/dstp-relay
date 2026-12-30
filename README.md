# DSTP Relay

Tiny HTTP forwarder that makes the DSTP mod work with a **remote** DSTP backend.

## Why this exists

Don't Starve Together's Lua sandbox only allows HTTP calls to `127.0.0.1` / `localhost`. This is a hardcoded whitelist in the game binary — you cannot bypass it from Lua.

If you want to host DSTP centrally (one backend, many DST servers connecting to it), each DST server host has to run this relay on their machine. The relay listens on `127.0.0.1:3000`, passes the DST sandbox check, and forwards every request to your public DSTP backend.

```
DST Server (user's machine)
   │
   ▼  HTTP 127.0.0.1:3000  (passes DST sandbox)
dstp-relay.exe
   │
   ▼  HTTPS
https://your-backend.example.com  (your central DSTP)
```

## Install & run

1. Download the binary for your OS from the latest release:
   - Windows: `dstp-relay.exe`
   - Linux:   `dstp-relay-linux`
   - macOS:   `dstp-relay-mac` (Apple Silicon)
2. Put it in any folder. (Optional) drop a `dstp-relay.config.json` next to it
   to override the upstream panel — see Configuration below. Without a config
   file it uses the baked-in defaults.
3. Run it: double-click on Windows, or `./dstp-relay-linux` on Linux/macOS
   (you may need `chmod +x` first). A window opens showing the relay status.
   Keep it open.
4. Install the DSTP mod in DST. It's already configured to use
   `http://127.0.0.1:47834` (the relay's port) — no configuration needed.

Done. The mod talks to the relay on localhost; the relay forwards to your
chosen panel backend.

The relay is a single self-contained ~2MB native binary (Rust) with no
runtime dependencies — nothing to install.

## Configuration

The relay resolves its upstream/port/token from several sources, **highest
priority first**:

1. **Env vars** — `DSTP_UPSTREAM`, `DSTP_PORT`, `DSTP_TOKEN`.
2. **Local file** — `dstp-relay.config.json` next to the binary (or in CWD).
3. **Central config from git** — fetched at startup from
   [`relay-config.json`](./relay-config.json) in this repo. It has a `prod`
   and a `dev` entry; the relay picks one by `DSTP_ENV` (default: `prod`).
   Editing that file re-points every relay on its next boot — no recompile.
4. **Baked defaults** — embedded at build time, used if everything else fails
   (e.g. no internet at boot).

| Option | Env var | Default (baked) | Description |
|---|---|---|---|
| `upstream` | `DSTP_UPSTREAM` | `https://dstp.marcosbrendon.com` | Central backend URL |
| `port` | `DSTP_PORT` | `47834` | Local port to listen on. **Must match the mod's BACKEND_URL port.** |
| `token` | `DSTP_TOKEN` | `null` | Optional shared secret sent as `X-DSTP-Relay-Token` header |
| — | `DSTP_ENV` | `prod` | Which entry of the remote config to use (`prod` or `dev`) |
| — | `DSTP_HOLD_MS` | `50` | How long a poll with no events waits for a command before the relay answers it |

`dev` points the relay at a local backend (`http://localhost:3000`); `prod`
at the public panel. Run with `DSTP_ENV=dev` while developing.

Fields starting with `_` (like `_comment`) are ignored, so you can keep notes
inline in any JSON config.

## Build from source

Requires the Rust toolchain (`rustup`).

```bash
cd relay
cargo build --release        # produces target/release/dstp-relay(.exe)
```

Cross-compile to another platform with `cargo build --release --target <triple>`
(e.g. `x86_64-unknown-linux-gnu`, `x86_64-pc-windows-msvc`, `aarch64-apple-darwin`).
The release CI builds all three on native runners.

## Security notes

- The relay binds to `127.0.0.1` only — never exposed to LAN/WAN.
- All traffic is TLS terminated at the upstream if it's HTTPS.
- If your backend requires auth, use `DSTP_TOKEN` so the backend can verify requests come from a legitimate relay, not a stray script.

## Protect your server (pairing)

On the panel, open the account menu → **Protect the server** and generate a code. With the relay open, press
`p`, type the code and press Enter (or start it with `dstp-relay --pair CODE`). From then on only this relay
can speak for that server.

The relay keeps its private key in `dstp-relay.key` and the panel address in `dstp-relay.paired`, next to the
executable. Keep the key file private; if it is lost or copied, unpair on the panel and pair again. If the
panel address changes, the relay stops sending until you pair again.
