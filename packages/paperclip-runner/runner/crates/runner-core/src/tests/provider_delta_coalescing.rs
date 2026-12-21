//! Delta coalescing on the Codex-protocol path (codex, opencode, pi_rpc).
//!
//! One SYNTHETIC recorded provider stream, the "coalescing twin", is driven
//! through a real CodexCommandExecutor and a scripted app server. With the
//! knob off, its polled events must stay byte-identical to the golden that
//! was recorded before coalescing.
use super::*;
use std::path::Path;

/// SHA-256 of the entire stream including the original event ids, at 0d88bd49.
const BASE_GOLDEN: &str = "0792ad12638038ae4c0c20ab2bfc8ee15a77485f2a2decbc2c9d8d2f7fec67a2";

/// The twin stream: one turn with a reasoning item, a progress message sent in
/// three parts, a command with three updates (two of them empty),
/// and a final answer. Every text is synthetic.
#[cfg(unix)]
const TWIN_SCRIPT: &str = r#"
delta() { printf '{"method":"%s","params":{"threadId":"thread-1","turnId":"turn-1","itemId":"%s","delta":"%s","summaryIndex":0}}\n' "$1" "$2" "$3"; }
item() { printf '{"method":"item/%s","params":{"threadId":"thread-1","turnId":"turn-1","item":%s}}\n' "$1" "$2"; }
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*) printf '%s\n' '{"id":1,"result":{}}' ;;
    *'"method":"thread/start"'*) printf '%s\n' '{"id":2,"result":{"thread":{"id":"thread-1"}}}' ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"id":3,"result":{"turn":{"id":"turn-1"}}}'
      printf '%s\n' '{"method":"turn/started","params":{"threadId":"thread-1","turn":{"id":"turn-1","status":"inProgress"}}}'
      item started '{"id":"reasoning-1","type":"reasoning","summary":[],"content":[]}'
      r=""; i=0
      while [ "$i" -lt 40 ]; do delta item/reasoning/summaryTextDelta reasoning-1 "r$i "; r="${r}r$i "; i=$((i+1)); done
      item completed "{\"id\":\"reasoning-1\",\"type\":\"reasoning\",\"summary\":[\"$r\"],\"content\":[]}"
      item started '{"id":"message-1","type":"agentMessage","phase":"commentary","text":""}'
      m=""; b=0
      while [ "$b" -lt 3 ]; do
        i=0
        while [ "$i" -lt 40 ]; do delta item/agentMessage/delta message-1 "w$b.$i "; m="${m}w$b.$i "; i=$((i+1)); done
        b=$((b+1))
      done
      item completed "{\"id\":\"message-1\",\"type\":\"agentMessage\",\"phase\":\"commentary\",\"text\":\"$m\"}"
      item started '{"id":"cmd-1","type":"commandExecution","command":"make check","status":"inProgress","aggregatedOutput":""}'
      item updated '{"id":"cmd-1","type":"commandExecution","command":"make check","status":"inProgress","aggregatedOutput":""}'
      item updated '{"id":"cmd-1","type":"commandExecution","command":"make check","status":"inProgress","aggregatedOutput":""}'
      item updated '{"id":"cmd-1","type":"commandExecution","command":"make check","status":"inProgress","aggregatedOutput":"checked\n"}'
      item completed '{"id":"cmd-1","type":"commandExecution","command":"make check","status":"completed","aggregatedOutput":"checked\n","exitCode":0}'
      item started '{"id":"message-2","type":"agentMessage","phase":"final_answer","text":""}'
      f=""; i=0
      while [ "$i" -lt 60 ]; do delta item/agentMessage/delta message-2 "f$i "; f="${f}f$i "; i=$((i+1)); done
      item completed "{\"id\":\"message-2\",\"type\":\"agentMessage\",\"phase\":\"final_answer\",\"text\":\"$f\"}"
      printf '%s\n' '{"method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"turn-1","status":"completed"}}}'
      ;;
  esac
done
"#;

fn twin_state() -> CodexProviderState {
    let mut state = CodexProviderState::new(
        CodexProviderConfig {
            provider: "codex".to_owned(),
            driver: "codex_app_server".to_owned(),
            provider_version: "test".to_owned(),
            command: PathBuf::from("/bin/sh"),
            args: vec!["-c".to_owned(), TWIN_SCRIPT.to_owned()],
            cwd: std::env::current_dir()
                .unwrap()
                .to_string_lossy()
                .into_owned(),
            model: None,
            provider_session_id: None,
            instructions: String::new(),
            approval_policy: "never".to_owned(),
            externally_sandboxed: false,
            read_only: false,
            include_skill_instructions: None,
            conversation_mode: None,
        },
        Some(CompletionContractBinding {
            revision: "revision-1".to_owned(),
            criterion_ids: vec!["criterion-1".to_owned()],
        }),
        ProviderToolBridge::default(),
    );
    state.thread_id = Some("thread-1".to_owned());
    state.active_provider_turn_id = Some("turn-1".to_owned());
    state.lifecycle = "turn_active".to_owned();
    state
}

#[cfg(unix)]
fn twin_executor(directory: &Path) -> CodexCommandExecutor {
    let mut state = twin_state();
    let mut provider = CodexProvider::start(&state.config, None).unwrap();
    provider.start_turn("Test", &state.config.cwd).unwrap();
    state.provider_process_generation = provider.process_generation();
    let mut executor = CodexCommandExecutor::new(directory);
    executor.event_identity = Some(ProviderEventIdentity {
        runner_instance_id: "runner-1".to_owned(),
        run_id: "run-1".to_owned(),
        normalized_session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        item_id: "item-1".to_owned(),
    });
    executor.state = Some(state);
    executor.provider = Some(provider);
    executor.restore_checked = true;
    executor.save_state().unwrap();
    executor
}

/// Polls and acknowledges every event until the turn's terminal is handed.
#[cfg(unix)]
fn drive_to_terminal(executor: &mut CodexCommandExecutor) -> Vec<PolledEvent> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut observed = Vec::new();
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "no turn terminal within 30 s"
        );
        let events = executor.poll_events().unwrap();
        let count = events.len();
        let terminal = events
            .iter()
            .any(|event| event.event_type == "turn.completed");
        observed.extend(events);
        executor.acknowledge_events(count).unwrap();
        if terminal {
            return observed;
        }
        if count == 0 {
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
    }
}

/// The events as JSON, with the machine-specific working directory replaced.
fn canonical_events(events: &[PolledEvent]) -> String {
    let cwd = std::env::current_dir()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    serde_json::to_string_pretty(events)
        .unwrap()
        .replace(&cwd, "<CWD>")
        + "\n"
}

#[cfg(unix)]
fn run_twin(prepare: impl FnOnce(&mut CodexCommandExecutor)) -> Vec<PolledEvent> {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-delta-coalescing-{}",
        uuid::Uuid::new_v4()
    ));
    fs::create_dir_all(&directory).unwrap();
    let mut executor = twin_executor(&directory);
    prepare(&mut executor);
    let events = drive_to_terminal(&mut executor);
    executor.provider.as_mut().unwrap().shutdown().unwrap();
    fs::remove_dir_all(directory).unwrap();
    events
}

#[test]
fn coalescing_off_matches_base_event_stream_golden() {
    let bytes = canonical_events(&run_twin(|_| {}));
    assert_eq!(format!("{:x}", Sha256::digest(bytes)), BASE_GOLDEN);
}

fn as_values(events: &[PolledEvent]) -> Vec<Value> {
    serde_json::from_str(&canonical_events(events)).unwrap()
}

/// item id -> the item's delta texts, in order.
fn deltas_by_item(events: &[Value]) -> std::collections::BTreeMap<String, Vec<String>> {
    let mut items = std::collections::BTreeMap::<String, Vec<String>>::new();
    for event in events
        .iter()
        .filter(|event| event["eventType"] == "item.delta")
    {
        items
            .entry(event["payload"]["itemId"].as_str().unwrap().to_owned())
            .or_default()
            .push(event["payload"]["text"].as_str().unwrap().to_owned());
    }
    items
}

/// Every non-delta event, including empty progress.
fn settled_events(events: &[Value]) -> Vec<(Value, Value)> {
    events
        .iter()
        .filter(|event| event["eventType"] != "item.delta")
        .map(|event| (event["eventType"].clone(), event["payload"].clone()))
        .collect()
}

/// RED on the base: one event per provider chunk (220 deltas). With a 200 ms
/// hold the same stream yields one delta for each item's first text, then one
/// per hold or burst, with every item's joined text byte-equal (P2) and every
/// other event equal and in the same order.
#[cfg(unix)]
#[test]
fn coalescing_merges_streamed_deltas_per_item() {
    let base = as_values(&run_twin(|_| {}));
    let coalesced = as_values(&run_twin(|executor| executor.delta_coalesce_hold_ms = 200));
    let (base_deltas, coalesced_deltas) = (deltas_by_item(&base), deltas_by_item(&coalesced));
    assert_eq!(
        base_deltas.keys().collect::<Vec<_>>(),
        coalesced_deltas.keys().collect::<Vec<_>>()
    );
    for (item, chunks) in &base_deltas {
        let merged = &coalesced_deltas[item];
        assert_eq!(
            merged.concat(),
            chunks.concat(),
            "{item}: joined text differs"
        );
        assert_eq!(
            merged[0], chunks[0],
            "{item}: the first text is handed at once, alone"
        );
    }
    let counts = coalesced_deltas
        .iter()
        .map(|(item, merged)| (item.as_str(), merged.len()))
        .collect::<Vec<_>>();
    // reasoning-1 and message-2: first text + one merge; message-1: first + 3 bursts.
    assert!(coalesced_deltas["reasoning-1"].len() <= 3, "{counts:?}");
    assert!(coalesced_deltas["message-2"].len() <= 3, "{counts:?}");
    assert!(coalesced_deltas["message-1"].len() <= 6, "{counts:?}");
    assert_eq!(settled_events(&coalesced), settled_events(&base));
}

#[test]
fn a_split_credential_is_not_reassembled_in_the_saved_fifo() {
    let mut off = twin_state();
    let mut on = twin_state();
    for part in ["before ", "pass", "word=synthetic-only"] {
        let mut events = normalize_codex_notification(
            "item/agentMessage/delta",
            &json!({"threadId": "thread-1", "turnId": "turn-1", "itemId": "reply", "delta": part}),
        );
        let event = events.pop().unwrap();
        assert_eq!(event.payload["text"], part);
        off.push_event(event.clone()).unwrap();
        on.push_stream_delta(event, 200).unwrap();
    }
    let reload = |state: &CodexProviderState| -> CodexProviderState {
        serde_json::from_slice(&serialize_provider_state(state).unwrap()).unwrap()
    };
    assert_eq!(reload(&off).pending_events.len(), 3);
    let restored = reload(&on);
    assert_eq!(restored.pending_events.len(), 2);
    assert_eq!(restored.ready_event_count(), 2);
    assert_eq!(restored.pending_events[0].payload["text"], "before ");
    assert!(!restored.pending_events[1].payload["text"]
        .as_str()
        .unwrap()
        .contains("synthetic-only"));
}
