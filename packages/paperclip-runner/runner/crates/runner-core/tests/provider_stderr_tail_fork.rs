//! Ours (fork-only): the provider_process_exited diagnostic's stderrTail keeps
//! the provider's stderr lines that the runner read DURING the turn, not only
//! the lines still queued when the exit is noticed. A line read while the
//! runner waited for a reply still appears exactly once.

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
        "paperclip-runner-stderr-tail-fork-{label}-{}-{}",
        std::process::id(),
        NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create stderr-tail test directory");
    directory
}

/// Runs the fake app-server (as `"$0" "$@"`) inside `script`.
fn scripted_provider_config(directory: &Path, script: &str) -> CodexProviderConfig {
    let fake = env!("CARGO_BIN_EXE_fake-codex-app-server");
    CodexProviderConfig {
        provider: "codex".to_owned(),
        driver: "codex_app_server".to_owned(),
        provider_version: "fake-1".to_owned(),
        command: PathBuf::from("/bin/sh"),
        args: vec![
            "-c".to_owned(),
            script.to_owned(),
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

/// Starts a turn on the scripted provider and polls until its exit is
/// recorded; returns the provider_process_exited diagnostic's stderrTail.
fn stderr_tail_after_exit(label: &str, script: &str) -> String {
    let directory = temporary_directory(label);
    let config = scripted_provider_config(&directory, script);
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
    let mut events: Vec<PolledEvent> = Vec::new();
    for _ in 0..1000 {
        let batch = executor.poll_events().expect("poll the provider");
        executor.acknowledge_events(batch.len()).unwrap();
        let exited = batch
            .iter()
            .any(|event| event.payload["code"] == "provider_process_exited");
        events.extend(batch);
        if exited {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    drop(executor);
    let _ = fs::remove_dir_all(&directory);
    let exit = events
        .iter()
        .find(|event| event.payload["code"] == "provider_process_exited")
        .unwrap_or_else(|| {
            panic!(
                "the provider's exit is recorded; events: {:?}",
                events
                    .iter()
                    .map(|event| event.event_type.clone())
                    .collect::<Vec<_>>()
            )
        });
    exit.payload["stderrTail"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

#[test]
fn a_stderr_line_read_during_the_turn_is_in_the_exit_diagnostic() {
    // The fake app-server accepts the turn and exits; the wrapper then writes one
    // stderr line while its stdout stays open, so the runner's turn polling reads
    // that line long before the exit. Then the provider exits 1.
    let tail = stderr_tail_after_exit(
        "during-turn",
        "\"$0\" \"$@\"; echo '[fixture] fatal provider error: written during the turn' >&2; sleep 1; exit 1",
    );
    assert!(
        tail.contains("[fixture] fatal provider error: written during the turn"),
        "the line read during the turn is kept; stderrTail: {tail:?}"
    );
}

#[test]
fn a_stderr_line_read_while_waiting_for_a_reply_appears_once() {
    // The line is written before the provider answers anything, so the runner
    // reads it while it waits for a reply. It must be reported once, not twice.
    let tail = stderr_tail_after_exit(
        "reply-wait",
        "echo '[fixture] startup note' >&2; \"$0\" \"$@\"; sleep 1; exit 1",
    );
    assert_eq!(
        tail.matches("[fixture] startup note").count(),
        1,
        "the line appears exactly once; stderrTail: {tail:?}"
    );
}
