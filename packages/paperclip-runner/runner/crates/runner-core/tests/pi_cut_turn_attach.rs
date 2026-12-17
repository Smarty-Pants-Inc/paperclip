//! A Pi session whose box was lost in the middle of a turn.
//!
//! The run that owned the session was cut while its turn was open: the runner
//! and the Pi process died together, so the provider state on disk still says
//! `turn_active` and the Pi process that comes back knows no active turn. The
//! next run of the same session must keep the conversation and lose only the
//! cut turn. Two ways to reach it, one refused and one that must work:
//!
//! * A fresh runner for the NEW run attaches straight away. Its provider is
//!   held until `run.attach`, so nothing settles the cut turn first, and the
//!   attachment refuses the open turn (`durable_active_turn`). This stays
//!   refused: a new run never adopts an open turn it did not settle.
//! * A runner relaunched under the CUT run's own identity restores the provider
//!   first. The turn that vanished is ended as a failed turn (for Pi it is not
//!   continued, and no `turn/start` is sent again), and only then does a fresh
//!   runner for the new run attach to the same thread and start its own turn.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{
    Command, CommandExecutor, DurableRunnerConfig, DurableRunnerError, PolledEvent,
};
use paperclip_runner_core::native_provider_backend::NativeProviderCommandExecutor;
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use paperclip_runner_core::provider_bridge::{
    authorized_tool_catalog_digest, AuthorizedTool, AuthorizedToolSet, TOOL_SET_SCHEMA,
};
use serde_json::{json, Value};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);
const EVENT_WAIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

fn temporary_directory(label: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-runner-pi-cut-{label}-{}-{}",
        std::process::id(),
        NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create the test directory");
    directory
}

/// The Pi driver over the fake app server (Pi speaks the same app-server
/// protocol through its proxy; the provider label is what this test is about).
fn pi_provider_config(directory: &Path) -> CodexProviderConfig {
    let mut args = vec![
        "--state-file".to_owned(),
        directory
            .join("fake-state.json")
            .to_string_lossy()
            .into_owned(),
        "--call-log".to_owned(),
        directory.join("calls.log").to_string_lossy().into_owned(),
    ];
    args.extend(
        [
            "--record-process-start",
            "--durable-turn-ids",
            "--linger-after-turn-start",
        ]
        .iter()
        .map(|value| (*value).to_owned()),
    );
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

/// One run's runner identity. The cut run and the next run share the runner
/// instance, lease and session; only the run (and its turn and item) differ.
fn runner_config(directory: &Path, run: &str) -> DurableRunnerConfig {
    DurableRunnerConfig {
        connect_url: "ws://127.0.0.1:3000/runner".to_owned(),
        ca_bundle_path: None,
        state_dir: directory.to_path_buf(),
        runner_instance_id: "runner-1".to_owned(),
        environment_lease_id: "lease-1".to_owned(),
        run_id: format!("{run}-run"),
        normalized_session_id: "session-1".to_owned(),
        turn_id: format!("{run}-turn"),
        item_id: format!("{run}-item"),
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
        controller_silence: paperclip_runner_core::durable::DEFAULT_CONTROLLER_SILENCE,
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

fn call_count(directory: &Path, method: &str) -> usize {
    fs::read_to_string(directory.join("calls.log"))
        .unwrap_or_default()
        .lines()
        .filter(|line| *line == method)
        .count()
}

fn poll_and_ack(
    executor: &mut impl CommandExecutor,
) -> Result<Vec<PolledEvent>, DurableRunnerError> {
    let events = executor.poll_events()?;
    executor.acknowledge_events(events.len())?;
    Ok(events)
}

fn wait_for_event(executor: &mut impl CommandExecutor, expected: &str) -> PolledEvent {
    let deadline = std::time::Instant::now() + EVENT_WAIT_TIMEOUT;
    while std::time::Instant::now() < deadline {
        let events = poll_and_ack(executor).expect("poll executor events");
        if let Some(event) = events
            .into_iter()
            .find(|event| event.event_type == expected)
        {
            return event;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    panic!("no {expected} event before the deadline");
}

/// The cut run opens the Pi session and starts a turn; the box is then lost
/// with the turn open: the runner and the Pi process die together (no close,
/// no suspend). The provider state on disk keeps the open turn, and the Pi
/// process that comes back has no active turn of its own.
fn cut_pi_session(directory: &Path) {
    let mut cut =
        CodexCommandExecutor::with_runner_config(directory, &runner_config(directory, "cut"));
    cut.execute(&command(
        "prepare",
        1,
        "run.prepare",
        json!({"provider": pi_provider_config(directory), "authorizedTools": task_context_tool_set()}),
    ))
    .unwrap();
    cut.execute(&command("open", 2, "session.open", json!({})))
        .unwrap();
    cut.execute(&command(
        "start",
        3,
        "turn.start",
        json!({"text": "Run the long command."}),
    ))
    .unwrap();
    drop(cut);
    let saved: Value =
        serde_json::from_slice(&fs::read(directory.join("codex-provider-state.json")).unwrap())
            .unwrap();
    assert_eq!(
        saved["lifecycle"], "turn_active",
        "the cut leaves the provider turn open: {saved}"
    );
    assert!(saved["activeProviderTurnId"].is_string(), "{saved}");
    let mut provider: Value =
        serde_json::from_slice(&fs::read(directory.join("fake-state.json")).unwrap()).unwrap();
    provider["activeTurnId"] = Value::Null;
    fs::write(
        directory.join("fake-state.json"),
        serde_json::to_vec(&provider).unwrap(),
    )
    .unwrap();
    assert_eq!(call_count(directory, "turn/start"), 1);
}

#[test]
fn a_new_run_cannot_attach_to_a_pi_session_whose_turn_was_cut() {
    let directory = temporary_directory("direct-attach");
    cut_pi_session(&directory);

    let mut next = NativeProviderCommandExecutor::with_runner_config(
        &directory,
        &runner_config(&directory, "next"),
    );
    next.observe_fresh_durable_state().unwrap();
    let refused = next
        .execute(&command(
            "attach",
            1,
            "run.attach",
            json!({"authorizedTools": task_context_tool_set()}),
        ))
        .expect_err("a new run must not attach to a session whose turn is still open");
    assert!(
        refused.to_string().contains("durable_active_turn"),
        "unexpected refusal: {refused}"
    );
    assert_eq!(
        call_count(&directory, "turn/start"),
        1,
        "nothing re-ran the cut turn"
    );
    next.shutdown().unwrap();
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn the_cut_runs_own_runner_ends_the_vanished_pi_turn_then_the_next_run_attaches_to_the_same_thread()
{
    let directory = temporary_directory("settle-then-attach");
    cut_pi_session(&directory);
    let thread_before: Value =
        serde_json::from_slice(&fs::read(directory.join("codex-provider-state.json")).unwrap())
            .unwrap();

    // Relaunched under the cut run's own identity, the runner restores the Pi
    // provider and ends the turn that vanished. For Pi that turn is failed, not
    // continued, and nothing sends it to the provider again.
    let mut settle =
        CodexCommandExecutor::with_runner_config(&directory, &runner_config(&directory, "cut"));
    settle
        .execute(&command("restore", 4, "session.snapshot", json!({})))
        .unwrap();
    let events = poll_and_ack(&mut settle).unwrap();
    let failed = events
        .iter()
        .find(|event| event.event_type == "turn.failed")
        .unwrap_or_else(|| panic!("the vanished turn ends as turn.failed: {events:?}"));
    assert_eq!(
        failed.payload["providerTerminalObserved"], false,
        "{}",
        failed.payload
    );
    assert!(
        failed.payload["error"].is_null(),
        "a Pi turn lost on restore is not continued (no recoverable provider_turn_lost_on_restore): {}",
        failed.payload
    );
    assert_eq!(
        call_count(&directory, "turn/start"),
        1,
        "the cut turn is not started again"
    );
    settle
        .execute(&command("suspend", 5, "runner.suspend", json!({})))
        .expect("the settled runner suspends");
    settle.shutdown().unwrap();
    let settled: Value =
        serde_json::from_slice(&fs::read(directory.join("codex-provider-state.json")).unwrap())
            .unwrap();
    assert!(
        settled["activeProviderTurnId"].is_null(),
        "no open turn is left: {settled}"
    );
    assert_eq!(
        settled["threadId"], thread_before["threadId"],
        "the same thread"
    );

    // The next run attaches to the same thread and runs its own turn.
    let mut next = NativeProviderCommandExecutor::with_runner_config(
        &directory,
        &runner_config(&directory, "next"),
    );
    next.observe_fresh_durable_state().unwrap();
    let attached = next
        .execute(&command(
            "attach",
            1,
            "run.attach",
            json!({"authorizedTools": task_context_tool_set()}),
        ))
        .expect("the next run attaches to the settled session");
    assert!(attached
        .events
        .iter()
        .any(|(event_type, _, _)| event_type == "run.attached"));
    next.execute(&command(
        "turn",
        2,
        "turn.start",
        json!({"text": "What was the output?"}),
    ))
    .expect("the next run starts its own turn");
    wait_for_event(&mut next, "turn.started");
    assert_eq!(
        call_count(&directory, "turn/start"),
        2,
        "exactly one new turn"
    );
    assert_eq!(
        call_count(&directory, "thread/start"),
        1,
        "no new thread was opened"
    );
    next.shutdown().unwrap();
    fs::remove_dir_all(directory).unwrap();
}
