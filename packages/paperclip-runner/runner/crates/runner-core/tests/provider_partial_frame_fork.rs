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
use paperclip_runner_core::durable::{Command, CommandExecutor, PolledEvent};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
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
    let fake = env!("CARGO_BIN_EXE_fake-codex-app-server");
    let script = format!("\"$0\" \"$@\"; {tail}; exit 1");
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
            "--exit-after-turn-start".to_owned(),
        ],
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
        let mut executor = CodexCommandExecutor::new(&directory);
        executor
            .execute(&command(
                "prepare",
                1,
                "run.prepare",
                json!({"provider": config,
                    "completionContract": {"revision": "contract-1", "criterionIds": ["output"]}}),
            ))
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
fn assert_exit_then_restore(label: &str, tail: &str, note: &str) {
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
    );
}

#[test]
fn a_malformed_frame_from_a_live_provider_is_restored_not_fatal() {
    // A complete, newline-terminated line that is not JSON, from a provider that keeps running.
    assert_exit_then_restore(
        "malformed-live",
        "printf 'this is not json\\n'; sleep 30",
        "was not valid JSON-RPC",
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
