use paperclip_runner_core::durable::CommandExecutor; // Fork: public command interface
use paperclip_runner_core::provider_backend::CodexCommandExecutor; // Fork: real Pi facade
use serde_json::{json, Value}; // Fork: wire data
use std::fs; // Fork: isolated replay
// Fork: Replay one synthetic Pi RPC stream over stdio. Put the turn/start reply last
// Fork: so the runner has read all notifications before we drain its event queue.
fn compacted(id: &str, automatic: bool) -> Vec<Value> { // Fork: protocol input
    let dir = std::env::temp_dir().join(format!("pi-compact-{}", uuid::Uuid::new_v4())); // Fork: unique
    fs::create_dir(&dir).unwrap(); // Fork: session directory
    let mut params = json!({ // Fork: original manual shape
        "threadId":"thread", "turnId":"turn", "compactionId":id, "preTokens":123 // Fork: bound
    }); // Fork: no optional keys
    if automatic { // Fork: only automatic has five fields
        params["trigger"] = json!("automatic"); // Fork: proxy trigger
    } // Fork: leave manual untouched
    let frames = [ // Fork: synthetic JSONL, not a session trace
        json!({"id":1,"result":{}}), // Fork: initialize
        json!({"id":2,"result":{"thread":{"id":"thread"}}}), // Fork: thread/start
        json!({"method":"turn/started","params":{"threadId":"thread","turn":{"id":"turn"}}}), // Fork: active
        json!({"method":"thread/compacted","params":params}), // Fork: input under test
        json!({"id":3,"result":{"turn":{"id":"turn"}}}), // Fork: turn/start
    ]; // Fork: complete stream
    let lines = frames.iter().map(Value::to_string).collect::<Vec<_>>(); // Fork: encode
    fs::write(dir.join("input.jsonl"), lines.join("\n") + "\n").unwrap(); // Fork: replay file
    let provider = json!({ // Fork: real supervised stdio transport
        "provider":"pi_rpc", "driver":"pi_rpc", "providerVersion":"pi-rpc-v1", // Fork: Pi
        "cwd":dir, "model":"anthropic/example", "command":"sh", // Fork: no network
        "args":["-c", "cat input.jsonl; exec cat >/dev/null"] // Fork: stay open until shutdown
    }); // Fork: launch configuration
    let mut runner = CodexCommandExecutor::new(&dir); // Fork: public facade
    for (seq, kind, payload) in [ // Fork: normal command sequence
        (1, "run.prepare", json!({"provider":provider})), // Fork: select Pi
        (2, "session.open", json!({})), // Fork: bind thread
        (3, "turn.start", json!({"text":"Continue."})), // Fork: bind turn
    ] { // Fork: deliver commands
        let command = serde_json::from_value(json!({ // Fork: public command schema
            "schema":"paperclip.prp.command.v1", "commandId":kind, "controllerSeq":seq, // Fork: order
            "type":kind, "issuedAt":"2026-01-01T00:00:00Z", "payload":payload // Fork: input
        })).unwrap(); // Fork: deserialize
        runner.execute(&command).unwrap(); // Fork: execute
    } // Fork: session active
    let mut events = Vec::new(); // Fork: drain all buffered batches
    loop { // Fork: an unacknowledged startup batch holds subsequent events
        let batch = runner.poll_events().unwrap(); // Fork: no waits
        if batch.is_empty() { // Fork: replay exhausted
            break; // Fork: no retry
        } // Fork: acknowledge each batch once
        runner.acknowledge_events(batch.len()).unwrap(); // Fork: release next batch
        events.extend(batch); // Fork: retain duplicates
    } // Fork: all output
    runner.shutdown().unwrap(); // Fork: close transport
    fs::remove_dir_all(dir).unwrap(); // Fork: discard synthetic files
    assert!(events.iter().any(|e| e.event_type == "turn.started")); // Fork: require active turn
    events // Fork: keep exact payloads and multiplicity
        .into_iter() // Fork: public output
        .filter(|e| e.event_type == "context.compacted") // Fork: divider only
        .map(|e| e.payload) // Fork: entire payload
        .collect() // Fork: no deduplication
} // Fork: end replay
// Fork: A receipt must neither lose the native id nor invent a post-compaction measurement.
fn receipt(id: &str, reason: &str) -> Value { // Fork: expected payload
    json!({ // Fork: exact schema
        "schema":"paperclip.context.compacted.v1", "reason":reason, "compactionId":id, // Fork: identity
        "preTokens":123, "postTokens":null, "sameSession":true // Fork: counters
    }) // Fork: no content
} // Fork: end payload
#[test] // Fork: RED
fn automatic_anthropic_compaction_is_recorded_once() { // Fork: native message
    let id = "msg_Ab-9_x"; // Fork: made-up id
    assert_eq!(compacted(id, true), [receipt(id, "context_window")]); // Fork: exactly once
} // Fork: Anthropic
#[test] // Fork: control
fn openai_compaction_keeps_its_reason() { // Fork: both shapes
    let id = "cmp_Ab-9_x"; // Fork: same suffix
    assert_eq!(compacted(id, true), [receipt(id, "context_window")]); // Fork: automatic
    assert_eq!(compacted(id, false), [receipt(id, "manual")]); // Fork: manual
} // Fork: OpenAI
#[test] // Fork: validation boundaries
fn pi_ids_keep_their_limits_and_manual_scope() { // Fork: no weaker manual receipt
    assert!(compacted("msg_Ab-9_x", false).is_empty()); // Fork: manual is cmp_ only
    for id in ["other_x", "msg_", "msg_bad/id", "cmp_bad.id"] { // Fork: prefix and alphabet
        assert!(compacted(id, true).is_empty(), "{id}"); // Fork: no divider
    } // Fork: end invalid cases
    let id = format!("msg_{}", "a".repeat(124)); // Fork: maximum
    assert!(compacted(&format!("{id}a"), true).is_empty()); // Fork: 129
    assert_eq!(compacted(&id, true), [receipt(&id, "context_window")]); // Fork: 128
} // Fork: end bounds
