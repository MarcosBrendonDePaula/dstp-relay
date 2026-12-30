//! Answering the mod without waiting for the panel.
//!
//! The mod sends one request at a time, so a poll held for a panel round trip delays both the commands
//! already pushed here and the next click. A sync with nothing to deliver (no events) is answered from
//! what the relay has, and its state goes to the panel behind it.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use crate::command_key;

/// The panel must have answered this recently for the relay to answer in its place.
const PANEL_FRESH: Duration = Duration::from_secs(3);
/// How long a delivered command is remembered: it arrives twice (pushed, then in a sync answer).
const REMEMBER: Duration = Duration::from_secs(60);

#[derive(Default)]
struct Shard {
    commands: Vec<Value>,
    /// Fields of the panel's answers (enable_events, watch_keys...) the mod hasn't seen yet.
    extras: Map<String, Value>,
    ok_at: Option<Instant>,
    in_flight: bool,
    seen: HashMap<String, Instant>,
}

impl Shard {
    fn push(&mut self, command: Value) {
        // only a queued command has an identity; one without `queued_at` is never taken for a repeat
        if command.get("queued_at").is_some_and(|q| !q.is_null()) {
            let now = Instant::now();
            self.seen.retain(|_, at| now.duration_since(*at) < REMEMBER);
            if self.seen.insert(command_key(&command), now).is_some() {
                return;
            }
        }
        self.commands.push(command);
    }
}

#[derive(Default)]
pub struct Shards(Mutex<HashMap<String, Shard>>);

/// A sync carrying nothing that must be confirmed as delivered.
pub fn only_state(payload: &Value) -> bool {
    let empty = match payload.get("events") {
        None | Some(Value::Null) => true,
        Some(Value::Array(a)) => a.is_empty(),
        // Lua encodes an empty table as an object
        Some(Value::Object(o)) => o.is_empty(),
        _ => false,
    };
    empty && payload.get("prefabs").is_none() && payload.get("game_items").is_none()
}

impl Shards {
    fn with<T>(&self, shard: &str, f: impl FnOnce(&mut Shard) -> T) -> T {
        let mut map = self.0.lock().unwrap_or_else(|e| e.into_inner());
        f(map.entry(shard.to_string()).or_default())
    }

    pub fn push(&self, shard: &str, command: Value) {
        self.with(shard, |s| s.push(command));
    }

    pub fn has_commands(&self, shard: &str) -> bool {
        self.with(shard, |s| !s.commands.is_empty())
    }

    pub fn panel_is_fresh(&self, shard: &str) -> bool {
        self.with(shard, |s| s.ok_at.is_some_and(|at| at.elapsed() < PANEL_FRESH))
    }

    /// True when the caller is the one to send this shard's state to the panel.
    pub fn begin(&self, shard: &str) -> bool {
        self.with(shard, |s| !std::mem::replace(&mut s.in_flight, true))
    }

    /// Takes in what the panel answered to a sync sent behind the mod's back.
    pub fn finish(&self, shard: &str, answer: Option<Value>) {
        self.with(shard, |s| s.in_flight = false);
        self.absorb(shard, answer);
    }

    /// Keeps the commands and fields of an answer. A refusal or a failure stops the fast answers, so the
    /// next poll goes to the panel and the mod sees what is wrong.
    pub fn absorb(&self, shard: &str, answer: Option<Value>) {
        self.with(shard, |s| match answer {
            Some(Value::Object(mut fields)) if !fields.contains_key("error") => {
                s.ok_at = Some(Instant::now());
                if let Some(Value::Array(commands)) = fields.remove("commands") {
                    for command in commands {
                        s.push(command);
                    }
                }
                s.extras.extend(fields);
            }
            _ => s.ok_at = None,
        });
    }

    /// What goes back to the mod: everything waiting for this shard, once.
    pub fn answer(&self, shard: &str) -> Value {
        self.with(shard, |s| {
            let mut fields = std::mem::take(&mut s.extras);
            fields.insert("commands".into(), Value::Array(std::mem::take(&mut s.commands)));
            Value::Object(fields)
        })
    }

    /// The socket dropped: nothing is answered for the panel until it speaks again.
    pub fn disconnected(&self) {
        let mut map = self.0.lock().unwrap_or_else(|e| e.into_inner());
        for shard in map.values_mut() {
            shard.ok_at = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn give(at: u64) -> Value {
        json!({ "type": "give", "queued_at": at, "data": { "prefab": "log" } })
    }
    fn count(answer: &Value) -> usize {
        answer["commands"].as_array().unwrap().len()
    }

    #[test]
    fn a_command_pushed_and_then_answered_is_delivered_once() {
        let shards = Shards::default();
        shards.push("a", give(1));
        assert_eq!(count(&shards.answer("a")), 1);
        shards.absorb("a", Some(json!({ "commands": [give(1)] })));
        assert_eq!(count(&shards.answer("a")), 0);
        shards.push("a", give(2));
        assert_eq!(count(&shards.answer("a")), 1);
    }

    #[test]
    fn a_command_without_queued_at_is_never_a_repeat() {
        let shards = Shards::default();
        let catalog = json!({ "type": "set_catalog", "data": {} });
        shards.push("a", catalog.clone());
        assert_eq!(count(&shards.answer("a")), 1);
        shards.push("a", catalog);
        assert_eq!(count(&shards.answer("a")), 1);
    }

    #[test]
    fn fields_reach_the_mod_once_and_a_refusal_stops_the_fast_answers() {
        let shards = Shards::default();
        assert!(!shards.panel_is_fresh("a"));
        shards.absorb("a", Some(json!({ "commands": [], "enable_events": { "chat": true } })));
        assert!(shards.panel_is_fresh("a"));
        assert_eq!(shards.answer("a")["enable_events"]["chat"], true);
        assert!(shards.answer("a").get("enable_events").is_none());
        shards.absorb("a", Some(json!({ "error": "shard_in_use" })));
        assert!(!shards.panel_is_fresh("a"));
    }

    #[test]
    fn events_and_the_prefab_list_wait_for_the_panel() {
        assert!(only_state(&json!({ "events": [] })));
        assert!(only_state(&json!({ "events": {} })));
        assert!(!only_state(&json!({ "events": [{ "type": "chat_message" }] })));
        assert!(!only_state(&json!({ "events": [], "prefabs": [] })));
    }

    #[test]
    fn one_sync_at_a_time_goes_behind() {
        let shards = Shards::default();
        assert!(shards.begin("a"));
        assert!(!shards.begin("a"));
        shards.finish("a", None);
        assert!(shards.begin("a"));
    }
}
