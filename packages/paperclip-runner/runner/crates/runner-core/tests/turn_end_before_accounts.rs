// Fork: a provider that still reports usage after its turn completed must not cost the turn its end. The end is written
// whatever those reports do. A Runner that finds a turn an earlier program left open in that moment tells its end, once: with
// its result as completed, without one as lost. That program's mark does not say why it was left, so the conversation stays closed.
// The real Runner executor and a provider process (tests/fixtures/late-accounting.fork.mjs).
#![cfg(unix)]
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use paperclip_runner_core::durable::{
    Command, CommandExecution, CommandExecutor, DurableRunnerConfig, DurableRunnerError,
    PolledEvent, DEFAULT_CONTROLLER_SILENCE,
};
use paperclip_runner_core::native_provider_backend::NativeProviderCommandExecutor;
use paperclip_runner_core::provider_bridge::{
    authorized_tool_catalog_digest, AuthorizedTool, AuthorizedToolSet, TOOL_SET_SCHEMA,
};
use serde_json::{json, Value};

/// A hang guard only; every wait below ends on an event.
const GUARD: Duration = Duration::from_secs(60);

struct Conversation {
    provider: &'static str,
    directory: PathBuf,
    words: Vec<&'static str>,
}

impl Drop for Conversation {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

impl Conversation {
    fn new(provider: &'static str, words: &[&'static str]) -> Self {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let directory = std::env::temp_dir().join(format!(
            "paperclip-runner-turn-end-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).unwrap();
        Self {
            provider,
            directory,
            words: words.to_vec(),
        }
    }

    fn runner(&self) -> NativeProviderCommandExecutor {
        NativeProviderCommandExecutor::with_runner_config(
            &self.directory,
            &DurableRunnerConfig {
                connect_url: "ws://127.0.0.1:3000/runner".to_owned(),
                ca_bundle_path: None,
                state_dir: self.directory.clone(),
                runner_instance_id: "runner-1".to_owned(),
                environment_lease_id: "lease-1".to_owned(),
                run_id: "run-1".to_owned(),
                normalized_session_id: "session-1".to_owned(),
                turn_id: "turn-1".to_owned(),
                item_id: "item-1".to_owned(),
                runner_version: "test-1".to_owned(),
                runner_digest: format!("sha256:{}", "a".repeat(64)),
                acpx_launch_profile: None,
                opencode_launch_profile: None,
                cursor_cloud_launch_profile: None,
                max_outbox_bytes: 16 * 1024 * 1024,
                p0_reserve_bytes: 1024 * 1024,
                max_frame_bytes: 1024 * 1024,
                reconnect_delay: Duration::from_millis(1),
                reconnect_grace: None,
                max_runtime: Duration::from_secs(120),
                turn_scoped: false,
                controller_silence: DEFAULT_CONTROLLER_SILENCE,
            },
        )
    }

    /// A Runner with an open conversation, before its first turn.
    fn opened(&self) -> NativeProviderCommandExecutor {
        let node = std::process::Command::new("node")
            .args(["-p", "process.execPath"])
            .output()
            .unwrap();
        let node = String::from_utf8(node.stdout).unwrap().trim().to_owned();
        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/late-accounting.fork.mjs");
        let mut args = vec![json!(fixture), json!(self.directory.join("provider.json"))];
        args.extend(self.words.iter().map(|word| json!(word)));
        let mut profile = json!({
            "command": node, "args": args, "cwd": self.directory, "model": "example/model",
            "instructions": "Answer the person.", "approvalPolicy": "never",
        });
        let kind = if self.provider == "pi_rpc" {
            json!({"kind": "pi_rpc", "provider": "pi_rpc", "driver": "pi_rpc", "providerVersion": "pi-rpc-v1",
                "conversationMode": "task"})
        } else {
            json!({"kind": "codex", "provider": "codex", "driver": "codex_app_server", "providerVersion": "fake-1"})
        };
        profile
            .as_object_mut()
            .unwrap()
            .extend(kind.as_object().unwrap().clone());
        let finish = AuthorizedTool {
            operation_id: "paperclip_finish".to_owned(),
            version: 1,
            description: "Report completed work.".to_owned(),
            input_schema: json!({"type": "object"}),
            response_schema: json!({"type": "object"}),
        };
        let tools = AuthorizedToolSet {
            schema: TOOL_SET_SCHEMA.to_owned(),
            schema_version: 1,
            catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&finish)).unwrap(),
            operations: vec![finish],
        };
        let mut runner = self.runner();
        send(
            &mut runner,
            1,
            "run.prepare",
            json!({"provider": profile, "authorizedTools": tools,
                "completionContract": {"revision": "1", "criterionIds": ["checks"]}}),
        )
        .unwrap();
        send(&mut runner, 2, "session.open", json!({})).unwrap();
        runner
    }

    fn state_path(&self) -> PathBuf {
        self.directory.join("codex-provider-state.json")
    }

    fn saved(&self) -> Value {
        serde_json::from_slice(&fs::read(self.state_path()).unwrap()).unwrap()
    }

    fn provider(&self) -> Value {
        serde_json::from_slice(&fs::read(self.directory.join("provider.json")).unwrap()).unwrap()
    }

    /// No turn, and never opened again: neither by this program nor by the earlier one, which goes by the lifecycle.
    fn is_marked_closed(&self) {
        let saved = self.saved();
        assert_eq!(
            saved["lifecycle"], "reconciliation_required",
            "{}",
            self.provider
        );
        assert_eq!(
            saved["activeProviderTurnId"],
            Value::Null,
            "{}",
            self.provider
        );
        assert_eq!(saved["freshSessionRequired"], true, "{}", self.provider);
    }

    /// What the earlier program saved when the accounts of a completed turn never got quiet: the turn is still open, its
    /// process is gone and the lifecycle asks for a reconciliation.
    fn left_open_by_the_earlier_program(&self) {
        let mut saved = self.saved();
        assert_eq!(saved["lifecycle"], "turn_active");
        assert_eq!(saved["activeProviderTurnId"], "late-turn-1");
        saved["lifecycle"] = json!("reconciliation_required");
        fs::write(self.state_path(), serde_json::to_vec(&saved).unwrap()).unwrap();
    }
}

fn send(
    runner: &mut NativeProviderCommandExecutor,
    sequence: u64,
    command_type: &str,
    payload: Value,
) -> Result<CommandExecution, DurableRunnerError> {
    runner.execute(&Command {
        schema: "paperclip.prp.command.v1".to_owned(),
        command_id: format!("command-{sequence}"),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-12-22T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    })
}

/// Reads the Runner's events and answers its finish call, until `done` or the Runner's own error.
fn follow(
    runner: &mut NativeProviderCommandExecutor,
    events: &mut Vec<PolledEvent>,
    done: impl Fn(&[PolledEvent]) -> bool,
) -> Result<(), DurableRunnerError> {
    let deadline = Instant::now() + GUARD;
    loop {
        let batch = runner.poll_events()?;
        runner.acknowledge_events(batch.len())?;
        let idle = batch.is_empty();
        for event in batch {
            let call = event.payload["semantic_tool"].clone();
            let asked = event.event_type == "semantic_tool.input";
            events.push(event);
            if asked {
                send(
                    runner,
                    100 + events.len() as u64,
                    "semantic_tool.result",
                    json!({"callId": call["callId"], "operationId": "paperclip_finish", "isError": false,
                        "result": {"accepted": true}}),
                )?;
            }
        }
        if idle && done(events) {
            return Ok(());
        }
        assert!(
            Instant::now() < deadline,
            "still waiting after {:?}",
            types(events)
        );
        std::thread::yield_now();
    }
}

fn types(events: &[PolledEvent]) -> Vec<&str> {
    events
        .iter()
        .map(|event| event.event_type.as_str())
        .collect()
}

fn count(events: &[PolledEvent], event_type: &str) -> usize {
    types(events)
        .iter()
        .filter(|name| **name == event_type)
        .count()
}

fn start_turn(runner: &mut NativeProviderCommandExecutor, sequence: u64) {
    send(
        runner,
        sequence,
        "turn.start",
        json!({"text": "Answer the person."}),
    )
    .unwrap();
}

fn reported_output(event: &PolledEvent) -> u64 {
    event.payload["cumulative"]["outputTokens"]
        .as_u64()
        .unwrap()
}

#[test]
fn usage_that_keeps_coming_does_not_cost_the_turn_its_end() {
    for provider in ["codex", "pi_rpc"] {
        let conversation = Conversation::new(provider, &["finish", "late"]);
        let mut runner = conversation.opened();
        start_turn(&mut runner, 3);
        let mut events = Vec::new();
        follow(&mut runner, &mut events, |events| {
            count(events, "turn.completed") > 0
        })
        .unwrap_or_else(|error| panic!("{provider}: the Runner ended itself: {error}"));
        assert_eq!(count(&events, "turn.completed"), 1, "{provider}");
        assert_eq!(count(&events, "run.terminal"), 1, "{provider}");
        assert_eq!(count(&events, "turn.failed"), 0, "{provider}");
        // The controller settles the run's usage at its end, so what was read in time stays before it.
        let end = types(&events)
            .iter()
            .position(|name| *name == "turn.completed")
            .unwrap();
        assert!(count(&events[..end], "usage.reported") > 0, "{provider}");
        let unquiet = events
            .iter()
            .filter(|event| event.payload["code"] == "completed_turn_accounts_not_quiet")
            .collect::<Vec<_>>();
        assert_eq!(unquiet.len(), 1, "{provider}: {:?}", types(&events));
        assert_eq!(unquiet[0].payload["providerTurnId"], "late-turn-1");
        let saved = conversation.saved();
        assert_eq!(saved["lifecycle"], "session_open", "{provider}");
        assert_eq!(saved["activeProviderTurnId"], Value::Null, "{provider}");

        // The same process goes on in the same conversation, with the reports that were still on their way.
        start_turn(&mut runner, 4);
        follow(&mut runner, &mut events, |events| {
            count(events, "turn.completed") > 1
        })
        .unwrap_or_else(|error| panic!("{provider}: the next turn failed: {error}"));
        assert_eq!(count(&events, "turn.completed"), 2, "{provider}");
        assert_eq!(count(&events, "turn.failed"), 0, "{provider}");
        assert_eq!(conversation.provider()["processes"], 1, "{provider}");
        runner.shutdown().unwrap();
    }
}

#[test]
fn every_late_report_is_counted_once() {
    let conversation = Conversation::new("codex", &["finish", "late"]);
    let mut runner = conversation.opened();
    start_turn(&mut runner, 3);
    let mut events = Vec::new();
    // One report before the end, 300 with it, and more on a timer: the last total is the highest one.
    follow(&mut runner, &mut events, |events| {
        count(events, "turn.completed") > 0
            && events
                .iter()
                .filter(|event| event.event_type == "usage.reported")
                .any(|event| reported_output(event) > 311)
    })
    .unwrap();
    let totals = events
        .iter()
        .filter(|event| event.event_type == "usage.reported")
        .map(reported_output)
        .collect::<Vec<_>>();
    assert!(
        totals.windows(2).all(|two| two[0] < two[1]),
        "a total was reported twice or went back: {totals:?}"
    );
    let last = events
        .iter()
        .filter(|event| event.event_type == "usage.reported")
        .next_back()
        .unwrap();
    assert_eq!(
        last.payload["runDelta"]["outputTokens"].as_u64().unwrap(),
        reported_output(last),
        "the run's own usage is the whole of it"
    );
    runner.shutdown().unwrap();
}

#[test]
fn a_foreign_turn_still_ends_the_process_but_the_end_is_written_before() {
    for provider in ["codex", "pi_rpc"] {
        let conversation = Conversation::new(provider, &["finish", "foreign"]);
        let mut runner = conversation.opened();
        start_turn(&mut runner, 3);
        let mut events = Vec::new();
        let error = follow(&mut runner, &mut events, |events| {
            count(events, "turn.completed") > 0
        })
        .expect_err("another turn after the end stays unsafe");
        assert!(
            error
                .to_string()
                .contains("failed to retain completed Codex accounting"),
            "{provider}: {error}"
        );
        assert_eq!(count(&events, "turn.completed"), 0, "{provider}");
        let saved = conversation.saved();
        assert_eq!(saved["lifecycle"], "reconciliation_required", "{provider}");
        assert_eq!(saved["activeProviderTurnId"], Value::Null, "{provider}");
        runner.shutdown().unwrap();
        drop(runner);

        // The next process delivers that end and starts no provider for it.
        let mut next = conversation.runner();
        follow(&mut next, &mut events, |events| {
            count(events, "turn.completed") > 0
        })
        .unwrap();
        assert_eq!(count(&events, "turn.completed"), 1, "{provider}");
        assert_eq!(count(&events, "run.terminal"), 1, "{provider}");
        assert_eq!(conversation.provider()["processes"], 1, "{provider}");
        next.shutdown().unwrap();
    }
}

/// A conversation whose Runner is gone in the middle of its first turn, in the state the earlier program left.
fn left_open(provider: &'static str, words: &[&'static str]) -> Conversation {
    let conversation = Conversation::new(provider, words);
    let mut runner = conversation.opened();
    start_turn(&mut runner, 3);
    let mut events = Vec::new();
    follow(&mut runner, &mut events, |events| {
        count(events, "usage.reported") > 0
    })
    .unwrap();
    runner.shutdown().unwrap();
    drop(runner);
    conversation.left_open_by_the_earlier_program();
    conversation
}

/// Neither a turn nor an opening starts a provider on this conversation again, and a new run is told to take a new one.
fn stays_closed(runner: &mut NativeProviderCommandExecutor, provider: &str) {
    for (sequence, command, payload) in [
        (7, "turn.start", json!({"text": "Go on."})),
        (8, "session.open", json!({})),
        (9, "run.attach", json!({})),
    ] {
        let refused = send(runner, sequence, command, payload)
            .expect_err("a mark without a cause keeps the conversation closed");
        assert!(
            refused.to_string().contains("a fresh session"),
            "{provider} {command}: {refused}"
        );
        assert_eq!(
            refused.classification(),
            (command == "run.attach").then_some("provider_state_incompatible"),
            "{provider} {command}"
        );
    }
}

#[test]
fn a_turn_left_open_with_its_result_is_settled_as_completed_once() {
    for provider in ["codex", "pi_rpc"] {
        let conversation = left_open(provider, &["finish", "hold"]);
        let mut runner = conversation.runner();
        let mut events = Vec::new();
        follow(&mut runner, &mut events, |events| {
            count(events, "run.terminal") > 0
        })
        .unwrap();
        assert_eq!(count(&events, "turn.completed"), 1, "{provider}");
        assert_eq!(count(&events, "turn.failed"), 0, "{provider}");
        let end = events
            .iter()
            .find(|event| event.event_type == "turn.completed")
            .unwrap();
        assert_eq!(end.payload["providerTurnId"], "late-turn-1", "{provider}");
        let terminal = events
            .iter()
            .find(|event| event.event_type == "run.terminal")
            .unwrap();
        assert_eq!(terminal.payload["runTerminalState"], "succeeded");
        conversation.is_marked_closed();
        // The controller sees no open turn, and a stop that crosses this end finds nothing to stop.
        let snapshot = send(&mut runner, 5, "session.snapshot", json!({})).unwrap();
        assert_eq!(snapshot.result["activeProviderTurnId"], Value::Null);
        let stop = send(&mut runner, 6, "turn.stop", json!({})).unwrap();
        assert_eq!(stop.result["status"], "already_settled", "{provider}");
        conversation.is_marked_closed();
        runner.shutdown().unwrap();
        drop(runner);

        // Another process has nothing left to say, and no provider ran the finished turn again.
        let mut next = conversation.runner();
        assert!(next.poll_events().unwrap().is_empty(), "{provider}");
        stays_closed(&mut next, provider);
        assert_eq!(conversation.provider()["processes"], 1, "{provider}");
        next.shutdown().unwrap();
    }
}

#[test]
fn a_turn_left_open_without_a_result_is_lost_and_its_conversation_stays_closed() {
    for provider in ["codex", "pi_rpc"] {
        let conversation = left_open(provider, &["hold"]);
        let mut runner = conversation.runner();
        let mut events = Vec::new();
        follow(&mut runner, &mut events, |events| {
            count(events, "turn.failed") > 0
        })
        .unwrap();
        let lost = events
            .iter()
            .find(|event| event.event_type == "turn.failed")
            .unwrap();
        assert_eq!(lost.payload["providerTurnId"], "late-turn-1", "{provider}");
        assert_eq!(
            lost.payload["error"]["code"], "provider_turn_lost_on_restore",
            "{provider}"
        );
        assert_eq!(lost.payload["error"]["recoverable"], false, "{provider}");
        // The run ends: nothing goes on in this conversation.
        assert_eq!(count(&events, "run.terminal"), 1, "{provider}");
        assert_eq!(count(&events, "turn.completed"), 0, "{provider}");
        stays_closed(&mut runner, provider);
        assert_eq!(count(&events, "turn.failed"), 1, "{provider}");
        conversation.is_marked_closed();
        let state = conversation.provider();
        assert_eq!(state["processes"], 1, "{provider}: no provider was started");
        runner.shutdown().unwrap();
    }
}

#[test]
fn a_new_run_stopped_before_it_was_attached_does_not_open_that_conversation_either() {
    for provider in ["codex", "pi_rpc"] {
        let conversation = left_open(provider, &["hold"]);
        let mut runner = conversation.runner();
        runner.observe_fresh_durable_state().unwrap();
        send(&mut runner, 4, "turn.stop", json!({})).unwrap();
        conversation.is_marked_closed();
        // The old run's end is not this run's to tell.
        assert!(runner.poll_events().unwrap().is_empty(), "{provider}");
        let refused = send(&mut runner, 5, "run.attach", json!({})).unwrap_err();
        assert_eq!(
            refused.classification(),
            Some("provider_state_incompatible"),
            "{provider}: {refused}"
        );
        assert_eq!(conversation.provider()["processes"], 1, "{provider}");
        runner.shutdown().unwrap();
    }
}

/// A Runner that is started again for its run opens the conversation behind a barrier, often in the middle of a turn. A person's stop
/// ends that start; what follows it neither starts the provider again nor gets the ended start's error.
#[test]
fn a_stop_while_a_running_turn_is_restored_leaves_the_conversation_to_the_next_run() {
    for provider in ["codex", "pi_rpc"] {
        let conversation = Conversation::new(provider, &["hold", "mute"]);
        let mut runner = conversation.opened();
        start_turn(&mut runner, 3);
        follow(&mut runner, &mut Vec::new(), |events| {
            count(events, "usage.reported") > 0
        })
        .unwrap();
        runner.shutdown().unwrap();
        drop(runner);

        let mut again = conversation.runner();
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        again.watch_for_stop(stop.clone());
        let asks = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(1));
            stop.store(true, std::sync::atomic::Ordering::Relaxed);
        });
        let ended = send(
            &mut again,
            4,
            "runner.drain",
            json!({"providerStartWaitMs": 60_000}),
        )
        .unwrap_err();
        asks.join().unwrap();
        assert_eq!(
            ended.classification(),
            Some("provider_start_stopped"),
            "{provider}: {ended}"
        );
        again.watch_for_stop(std::sync::Arc::default());
        let stopped = send(&mut again, 5, "turn.stop", json!({}))
            .unwrap_or_else(|error| panic!("{provider}: the stop itself: {error}"));
        assert_eq!(stopped.result["status"], "stopped", "{provider}");
        for (sequence, command) in [(6, "runner.drain"), (7, "runner.suspend")] {
            send(&mut again, sequence, command, json!({}))
                .unwrap_or_else(|error| panic!("{provider} {command}: {error}"));
        }
        assert_eq!(conversation.saved()["lifecycle"], "prepared", "{provider}");
        assert_eq!(conversation.provider()["processes"], 2, "{provider}");
        again.shutdown().unwrap();
        drop(again);

        let mut next = conversation.runner();
        send(&mut next, 8, "session.open", json!({})).unwrap();
        start_turn(&mut next, 9);
        let mut events = Vec::new();
        follow(&mut next, &mut events, |events| {
            count(events, "turn.completed") > 0
        })
        .unwrap();
        let state = conversation.provider();
        assert_eq!(state["resumed"], 1, "{provider}: the same conversation");
        assert_eq!(state["turns"]["late-turn-2"], "completed", "{provider}");
        next.shutdown().unwrap();
    }
}

#[test]
fn a_compaction_that_pi_tells_again_is_recorded_once() {
    let conversation = Conversation::new("pi_rpc", &["finish", "compacts"]);
    let mut runner = conversation.opened();
    start_turn(&mut runner, 3);
    let mut events = Vec::new();
    follow(&mut runner, &mut events, |events| {
        count(events, "turn.completed") > 0
    })
    .unwrap();
    let recorded = events
        .iter()
        .filter(|event| event.event_type == "context.compacted")
        .map(|event| event.payload["compactionId"].as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(recorded, ["msg_earlier", "cmp_own"]);
    runner.shutdown().unwrap();
}
