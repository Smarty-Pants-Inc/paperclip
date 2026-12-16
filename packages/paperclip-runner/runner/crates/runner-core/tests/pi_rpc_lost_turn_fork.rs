//! Ours (fork-only): a Pi (`pi_rpc`) turn lost when runnerd restores the provider.
//!
//! The Pi proxy restores the same conversation after runner loss (thread/resume
//! reopens the same Pi session file), like the local Codex app-server and
//! OpenCode. A Pi turn that vanished meanwhile must be a recoverable restart
//! interruption, not a terminal failure with no cause.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use serde_json::{json, Value};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

fn temporary_directory(label: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-runner-pi-fork-{label}-{}-{}",
        std::process::id(),
        NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create Pi fork-test directory");
    directory
}

fn pi_provider_config(directory: &Path, switches: &[&str]) -> CodexProviderConfig {
    let mut args = vec![
        "--state-file".to_owned(),
        directory
            .join("fake-state.json")
            .to_string_lossy()
            .into_owned(),
        "--call-log".to_owned(),
        directory.join("calls.log").to_string_lossy().into_owned(),
    ];
    args.extend(switches.iter().map(|value| (*value).to_owned()));
    CodexProviderConfig {
        provider: "pi_rpc".to_owned(),
        driver: "pi_rpc".to_owned(),
        provider_version: "pi-rpc-v1".to_owned(),
        command: PathBuf::from(env!("CARGO_BIN_EXE_fake-codex-app-server")),
        args,
        cwd: std::env::current_dir()
            .expect("resolve test cwd")
            .to_string_lossy()
            .into_owned(),
        model: Some("openai/fixture".to_owned()),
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

#[test]
fn restart_lost_pi_turn_is_continuable_not_a_terminal_failure() {
    let directory = temporary_directory("restart-lost-pi-turn");
    let config = pi_provider_config(
        &directory,
        &["--durable-turn-ids", "--linger-after-turn-start"],
    );
    let mut first = CodexCommandExecutor::new(&directory);
    // A real completion contract: without one the runner emits no outcome
    // events at all, so the terminal path this test guards would not run.
    first
        .execute(&command(
            "prepare",
            1,
            "run.prepare",
            json!({"provider": config,
                "completionContract": {"revision": "contract-1", "criterionIds": ["output"]}}),
        ))
        .unwrap();
    first
        .execute(&command("open", 2, "session.open", json!({})))
        .unwrap();
    first
        .execute(&command(
            "start",
            3,
            "turn.start",
            json!({"text": "Run the long tool step."}),
        ))
        .unwrap();
    drop(first);
    fs::write(
        directory.join("fake-state.json"),
        serde_json::to_vec(&json!({
            "threadId": "codex-thread-1", "activeTurnId": null, "nextTurn": 1,
        }))
        .unwrap(),
    )
    .unwrap();
    let mut restored = CodexCommandExecutor::new(&directory);
    restored
        .execute(&command("snapshot", 4, "session.snapshot", json!({})))
        .unwrap();
    let events = restored.poll_events().unwrap();
    restored.acknowledge_events(events.len()).unwrap();
    let turn = events
        .iter()
        .find(|event| event.event_type == "turn.failed")
        .expect("the lost Pi turn is reported");
    assert_eq!(
        turn.payload["error"]["code"],
        "provider_turn_lost_on_restore"
    );
    assert_eq!(turn.payload["error"]["recoverable"], true);
    // The run stays open for the controller's continuation: no outcome events.
    assert!(!events.iter().any(|event| matches!(
        event.event_type.as_str(),
        "run.result.proposed" | "run.terminal" | "session.failed"
    )));
    restored.shutdown().unwrap();
    fs::remove_dir_all(directory).unwrap();
}
