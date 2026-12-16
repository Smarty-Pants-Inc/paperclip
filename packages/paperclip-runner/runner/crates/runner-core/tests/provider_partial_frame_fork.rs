//! Ours (fork-only): a provider whose stdout ends in the middle of a JSON-RPC
//! frame. A provider process that exits while a frame larger than the pipe
//! buffer is still being written leaves exactly one pipe-full (65,536 bytes on
//! Linux) of an unterminated line. That truncated frame must end the provider
//! (its exit is recorded and the turn fails), not the whole runner.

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

/// Starts a turn on the wrapped provider and polls until the provider's exit
/// is reported, or the executor fails.
fn run_until_provider_exit(label: &str, tail: &str) -> (Result<(), String>, Vec<PolledEvent>) {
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
    let mut events = Vec::new();
    let mut outcome = Ok(());
    for _ in 0..500 {
        match executor.poll_events() {
            Ok(batch) => {
                executor.acknowledge_events(batch.len()).unwrap();
                let exited = batch.iter().any(|event| {
                    event.payload["code"] == "provider_process_exited"
                        || event.event_type == "session.failed"
                });
                events.extend(batch);
                if exited {
                    break;
                }
            }
            Err(error) => {
                outcome = Err(error.to_string());
                break;
            }
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    drop(executor);
    let _ = fs::remove_dir_all(directory);
    (outcome, events)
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

/// The provider's exit takes the ordinary path: a provider_process_exited
/// diagnostic naming `note`, then session.failed with code provider_exited
/// (a restorable lifecycle), and the runner keeps running.
fn assert_provider_exit_names(events: &[PolledEvent], note: &str) {
    let diagnostic = events
        .iter()
        .find(|event| event.payload["code"] == "provider_process_exited")
        .unwrap_or_else(|| {
            panic!(
                "provider exit diagnostic; events: {:?}",
                event_summary(events)
            )
        });
    assert!(
        diagnostic.payload["stderrTail"]
            .as_str()
            .is_some_and(|tail| tail.contains(note)),
        "the exit diagnostic names the frame; events: {:?}",
        event_summary(events)
    );
    assert!(events
        .iter()
        .any(|event| event.event_type == "session.failed"
            && event.payload["code"] == "provider_exited"));
}

#[test]
fn provider_stdout_ending_mid_frame_fails_the_provider_not_the_runner() {
    // One pipe-full plus a byte of an unterminated frame, then the process exits.
    let (outcome, events) = run_until_provider_exit(
        "mid-frame",
        "printf '{\"jsonrpc\":\"2.0\",\"method\":\"item/completed\",\"params\":{\"text\":\"%s' \"$(head -c 65537 /dev/zero | tr '\\0' x)\"",
    );
    assert_eq!(
        outcome,
        Ok(()),
        "a truncated provider frame must not fail the runner"
    );
    assert_provider_exit_names(&events, "ended mid-frame after 65598 bytes");
}

#[test]
fn a_malformed_frame_from_a_live_provider_fails_the_provider_not_the_runner() {
    // A complete, newline-terminated line that is not JSON, from a provider that keeps running.
    let (outcome, events) =
        run_until_provider_exit("malformed-live", "printf 'this is not json\\n'; sleep 30");
    assert_eq!(
        outcome,
        Ok(()),
        "a malformed provider frame must not fail the runner"
    );
    assert_provider_exit_names(&events, "was not valid JSON-RPC");
}

#[test]
fn a_complete_final_frame_without_a_newline_is_still_read() {
    // A provider may end its last complete frame without a newline; it is read as before.
    let (outcome, events) = run_until_provider_exit(
        "complete-final-frame",
        "printf '{\"jsonrpc\":\"2.0\",\"method\":\"paperclip/fork-test-ignored\",\"params\":{}}'",
    );
    assert_eq!(outcome, Ok(()));
    assert!(!events
        .iter()
        .any(|event| event.payload.to_string().contains("ended mid-frame")));
    assert!(!events
        .iter()
        .any(|event| event.payload.to_string().contains("not valid JSON-RPC")));
}
