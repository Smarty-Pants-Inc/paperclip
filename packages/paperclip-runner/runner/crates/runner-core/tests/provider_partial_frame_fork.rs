//! Ours (fork-only): a provider whose stdout ends in the middle of a JSON-RPC
//! frame. A provider process that exits while a frame larger than the pipe
//! buffer is still being written leaves exactly one pipe-full (65,536 bytes on
//! Linux) of an unterminated line. That frame, or a malformed one from a live
//! provider, must end only the provider: its exit is recorded and the next poll
//! restores the same conversation, as after a Runner restart. The runner keeps
//! running, and no terminal session failure is reported.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{
    Command, CommandExecutor, DurableRunnerConfig, PolledEvent, DEFAULT_CONTROLLER_SILENCE,
};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use paperclip_runner_core::provider_bridge::{
    authorized_tool_catalog_digest, AuthorizedTool, AuthorizedToolSet, TOOL_SET_SCHEMA,
};
use serde_json::{json, Value};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

fn temporary_directory(label: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-runner-partial-frame-fork-{label}-{}-{}",
        std::process::id(),
        NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create partial-frame test directory");
    directory
}

/// Runs the fake app-server until it exits after accepting the turn, then
/// writes `tail` to the same stdout and exits with status 1.
fn wrapped_provider_config(directory: &Path, tail: &str) -> CodexProviderConfig {
    scripted_provider_config(
        directory,
        &format!("\"$0\" \"$@\"; {tail}; exit 1"),
        &["--exit-after-turn-start"],
    )
}

/// Runs the fake app-server (as `"$0" "$@"`) inside `script`.
fn scripted_provider_config(
    directory: &Path,
    script: &str,
    switches: &[&str],
) -> CodexProviderConfig {
    let fake = env!("CARGO_BIN_EXE_fake-codex-app-server");
    let script = script.to_owned();
    CodexProviderConfig {
        provider: "codex".to_owned(),
        driver: "codex_app_server".to_owned(),
        provider_version: "fake-1".to_owned(),
        command: PathBuf::from("/bin/sh"),
        args: vec![
            "-c".to_owned(),
            script,
            fake.to_owned(),
            "--state-file".to_owned(),
            directory
                .join("fake-state.json")
                .to_string_lossy()
                .into_owned(),
            "--call-log".to_owned(),
            directory.join("calls.log").to_string_lossy().into_owned(),
        ]
        .into_iter()
        .chain(switches.iter().map(|value| (*value).to_owned()))
        .collect(),
        cwd: std::env::current_dir()
            .expect("resolve test cwd")
            .to_string_lossy()
            .into_owned(),
        model: Some("test-model".to_owned()),
        provider_session_id: None,
        instructions: "Stay inside the test workspace.".to_owned(),
        approval_policy: "never".to_owned(),
        externally_sandboxed: false,
        read_only: false,
        include_skill_instructions: None,
        conversation_mode: None,
    }
}

fn command(id: &str, sequence: u64, command_type: &str, payload: Value) -> Command {
    Command {
        schema: "paperclip.prp.command.v1".to_owned(),
        command_id: id.to_owned(),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-08-24T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    }
}

struct Harness {
    directory: PathBuf,
    executor: CodexCommandExecutor,
    events: Vec<PolledEvent>,
}

impl Harness {
    /// Starts a turn on the wrapped provider.
    fn start(label: &str, tail: &str) -> Self {
        let directory = temporary_directory(label);
        let config = wrapped_provider_config(&directory, tail);
        Self::start_with(directory, config, json!({}), false)
    }

    fn start_with(
        directory: PathBuf,
        config: CodexProviderConfig,
        extra: Value,
        durable_identity: bool,
    ) -> Self {
        let mut prepare = json!({"provider": config,
            "completionContract": {"revision": "contract-1", "criterionIds": ["output"]}});
        if let (Some(prepare), Some(extra)) = (prepare.as_object_mut(), extra.as_object()) {
            prepare.extend(extra.clone());
        }
        let mut executor = if durable_identity {
            CodexCommandExecutor::with_runner_config(&directory, &durable_config(&directory))
        } else {
            CodexCommandExecutor::new(&directory)
        };
        executor
            .execute(&command("prepare", 1, "run.prepare", prepare))
            .unwrap();
        executor
            .execute(&command("open", 2, "session.open", json!({})))
            .unwrap();
        executor
            .execute(&command(
                "start",
                3,
                "turn.start",
                json!({"text": "Run the step."}),
            ))
            .unwrap();
        Self {
            directory,
            executor,
            events: Vec::new(),
        }
    }

    /// Polls until `done` holds for a polled event, or the executor fails.
    fn poll_until(&mut self, done: impl Fn(&PolledEvent) -> bool) -> Result<(), String> {
        if self.events.iter().any(&done) {
            return Ok(());
        }
        for _ in 0..500 {
            let batch = self
                .executor
                .poll_events()
                .map_err(|error| error.to_string())?;
            self.executor.acknowledge_events(batch.len()).unwrap();
            let finished = batch.iter().any(&done);
            self.events.extend(batch);
            if finished {
                return Ok(());
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        Err(format!(
            "timed out; events: {:?}",
            event_summary(&self.events)
        ))
    }

    /// The restored provider no longer reports the lost turn as active.
    fn forget_active_turn(&self) {
        fs::write(
            self.directory.join("fake-state.json"),
            serde_json::to_vec(&json!({
                "threadId": "codex-thread-1", "activeTurnId": null, "nextTurn": 1,
            }))
            .unwrap(),
        )
        .unwrap();
    }

    fn summary(&self) -> Vec<(String, String)> {
        event_summary(&self.events)
    }
}

impl Drop for Harness {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

fn event_summary(events: &[PolledEvent]) -> Vec<(String, String)> {
    events
        .iter()
        .map(|event| {
            (
                event.event_type.clone(),
                event.payload.to_string().chars().take(300).collect(),
            )
        })
        .collect()
}

fn is_exit_diagnostic(event: &PolledEvent) -> bool {
    event.payload["code"] == "provider_process_exited"
}

/// The provider's exit names `note`, no terminal session failure is reported,
/// and the next poll restores the conversation and reports the lost turn,
/// exactly as after a Runner restart. The runner keeps running throughout.
fn assert_exit_then_restore(label: &str, tail: &str, note: &str, kind: &str) {
    let mut harness = Harness::start(label, tail);
    let exited = harness.poll_until(is_exit_diagnostic);
    assert_eq!(
        exited,
        Ok(()),
        "an unusable provider frame must not fail the runner"
    );
    let diagnostic = harness
        .events
        .iter()
        .find(|event| is_exit_diagnostic(event))
        .unwrap();
    assert!(
        diagnostic.payload["stderrTail"]
            .as_str()
            .is_some_and(|tail| tail.contains(note)),
        "the exit diagnostic names the frame; events: {:?}",
        harness.summary()
    );
    assert_eq!(diagnostic.payload["unusableStdoutFrame"]["kind"], kind);
    harness.forget_active_turn();
    let restored = harness.poll_until(|event| event.event_type == "turn.failed");
    assert_eq!(restored, Ok(()), "the next poll restores the conversation");
    let lost = harness
        .events
        .iter()
        .find(|event| event.event_type == "turn.failed")
        .unwrap();
    assert_eq!(
        lost.payload["error"]["code"],
        "provider_turn_lost_on_restore",
        "events: {:?}",
        harness.summary()
    );
    assert!(
        !harness
            .events
            .iter()
            .any(|event| event.event_type == "session.failed"),
        "no terminal session failure; events: {:?}",
        harness.summary()
    );
}

#[test]
fn provider_stdout_ending_mid_frame_is_restored_not_fatal() {
    // One pipe-full plus a byte of an unterminated frame, then the process exits.
    assert_exit_then_restore(
        "mid-frame",
        "printf '{\"jsonrpc\":\"2.0\",\"method\":\"item/completed\",\"params\":{\"text\":\"%s' \"$(head -c 65537 /dev/zero | tr '\\0' x)\"",
        "ended mid-frame after 65598 bytes",
        "truncated",
    );
}

#[test]
fn a_malformed_frame_from_a_live_provider_is_restored_not_fatal() {
    // A complete, newline-terminated line that is not JSON, from a provider that keeps running.
    assert_exit_then_restore(
        "malformed-live",
        "printf 'this is not json\\n'; sleep 30",
        "was not valid JSON-RPC",
        "malformed",
    );
}

#[test]
fn a_provider_exit_without_an_unusable_frame_still_fails_the_session() {
    // Pin: an ordinary unclean exit keeps today's path.
    let mut harness = Harness::start("plain-exit", "true");
    let failed = harness.poll_until(|event| event.event_type == "session.failed");
    assert_eq!(failed, Ok(()));
    assert!(harness
        .events
        .iter()
        .any(|event| event.event_type == "session.failed"
            && event.payload["code"] == "provider_exited"));
}

#[test]
fn a_complete_final_frame_without_a_newline_is_still_read() {
    // A provider may end its last complete frame without a newline; it is read as a
    // frame, as before. This one names a method outside the execution identity, so
    // reading it shows up as the runner's identity rejection of that method.
    let mut harness = Harness::start(
        "complete-final-frame",
        "printf '{\"jsonrpc\":\"2.0\",\"method\":\"paperclip/fork-test-ignored\",\"params\":{}}'",
    );
    let read = harness.poll_until(|event| event.payload["method"] == "paperclip/fork-test-ignored");
    assert_eq!(read, Ok(()), "the complete final frame is read");
    assert!(!harness.events.iter().any(|event| {
        let text = event.payload.to_string();
        text.contains("ended mid-frame") || text.contains("not valid JSON-RPC")
    }));
}

/// A provider that opens normally, then sends a malformed line about a second
/// after every launch (the first and each restore), and keeps running.
const MALFORMED_AFTER_EVERY_LAUNCH: &str =
    "( sleep 1; printf 'this is not json\\n' ) & \"$0\" \"$@\"";

#[test]
fn a_provider_that_keeps_sending_unusable_frames_is_restored_a_bounded_number_of_times() {
    // Each unusable frame is restored like a lost process, but only until the
    // bound: the third in a row without a completed turn fails the session as an
    // ordinary provider exit, instead of restarting the provider forever.
    let directory = temporary_directory("repeated");
    let config =
        scripted_provider_config(&directory, MALFORMED_AFTER_EVERY_LAUNCH, &["--hold-turn"]);
    let mut harness = Harness::start_with(directory, config, json!({}), false);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let batch = harness
            .executor
            .poll_events()
            .expect("an unusable provider frame must not fail the runner");
        harness.executor.acknowledge_events(batch.len()).unwrap();
        harness.events.extend(batch);
        let exits = harness
            .events
            .iter()
            .filter(|event| is_exit_diagnostic(event))
            .count();
        let failed = harness
            .events
            .iter()
            .any(|event| event.event_type == "session.failed");
        if failed || exits > 3 || std::time::Instant::now() > deadline {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let exits: Vec<&PolledEvent> = harness
        .events
        .iter()
        .filter(|event| is_exit_diagnostic(event))
        .collect();
    assert_eq!(
        exits.len(),
        3,
        "three unusable frames in a row, then no more restores; events: {:?}",
        harness.summary()
    );
    assert!(exits
        .iter()
        .all(|event| event.payload["unusableStdoutFrame"]["kind"] == "malformed"));
    let failed = harness
        .events
        .iter()
        .find(|event| event.event_type == "session.failed")
        .unwrap_or_else(|| {
            panic!(
                "the session fails at the bound; events: {:?}",
                harness.summary()
            )
        });
    assert_eq!(failed.payload["code"], "provider_exited");
}

fn task_context_tool_set() -> AuthorizedToolSet {
    let operations = vec![AuthorizedTool {
        operation_id: "get_task_context".to_owned(),
        version: 1,
        description: "Read task context.".to_owned(),
        input_schema: json!({"type": "object"}),
        response_schema: json!({"type": "object"}),
    }];
    AuthorizedToolSet {
        schema: TOOL_SET_SCHEMA.to_owned(),
        schema_version: 1,
        catalog_digest: authorized_tool_catalog_digest(&operations).unwrap(),
        operations,
    }
}

#[test]
fn a_tool_result_delivered_before_the_restore_settles_after_the_turn() {
    // The provider asks for a tool, then sends a malformed line and is stopped. The
    // tool's result arrives before the next poll restores the provider. It must be
    // recorded against the lost turn, not sent to a new provider that never asked.
    let directory = temporary_directory("pending-result");
    let mark = directory.join("injected");
    let script = format!(
        "\"$0\" \"$@\" | while IFS= read -r line; do printf '%s\\n' \"$line\"; \
         case \"$line\" in *item/tool/call*) if [ ! -e '{mark}' ]; then : > '{mark}'; \
         printf 'this is not json\\n'; fi ;; esac; done; exit 1",
        mark = mark.display()
    );
    let config = scripted_provider_config(
        &directory,
        &script,
        &["--require-dynamic-tool", "--emit-tool-call"],
    );
    let mut harness = Harness::start_with(
        directory,
        config,
        json!({"authorizedTools": task_context_tool_set()}),
        true,
    );
    let asked = harness.poll_until(|event| event.event_type == "semantic_tool.input");
    assert_eq!(asked, Ok(()), "events: {:?}", harness.summary());
    let call_id = harness
        .events
        .iter()
        .find(|event| event.event_type == "semantic_tool.input")
        .and_then(|event| {
            event.payload["semantic_tool"]["callId"]
                .as_str()
                .map(str::to_owned)
        })
        .expect("the tool call id");
    let exited = harness.poll_until(is_exit_diagnostic);
    assert_eq!(exited, Ok(()), "events: {:?}", harness.summary());
    harness.forget_active_turn();
    let delivered = harness.executor.execute(&command(
        "late-result",
        4,
        "semantic_tool.result",
        json!({
            "callId": call_id, "operationId": "get_task_context",
            "result": {"ok": true}, "isError": false,
        }),
    ));
    let delivered = delivered.expect("the late tool result is accepted");
    assert_eq!(delivered.result["status"], "settled_after_turn");
    assert!(!harness
        .events
        .iter()
        .any(|event| event.event_type == "session.failed"));
}

/// Semantic tool events carry the durable runner identity.
fn durable_config(directory: &Path) -> DurableRunnerConfig {
    DurableRunnerConfig {
        connect_url: "ws://127.0.0.1:3000/runner".to_owned(),
        ca_bundle_path: None,
        state_dir: directory.to_path_buf(),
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
        reconnect_delay: std::time::Duration::from_millis(1),
        reconnect_grace: None,
        max_runtime: std::time::Duration::from_secs(5),
        turn_scoped: false,
        controller_silence: DEFAULT_CONTROLLER_SILENCE,
    }
}
