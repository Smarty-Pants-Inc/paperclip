// Fork: reproduce first. A Pi proxy exits 1 with an empty stderr after sending
// RPC frames. The run's harness diagnostic must keep a bounded tail of the last
// frame types and ids (never message text) and the exit path: code, signal and
// which stdout/stderr reader saw EOF.
use std::fs;
use std::path::{Path, PathBuf};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor, DurableRunnerConfig, PolledEvent};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use serde_json::{json, Value};

fn temporary_directory() -> PathBuf {
    // One directory per call: the tests run in parallel threads of one process.
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let directory = std::env::temp_dir().join(format!(
        "paperclip-runner-pi-silent-exit-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create the test directory");
    directory
}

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
        controller_silence: paperclip_runner_core::durable::DEFAULT_CONTROLLER_SILENCE,
    }
}

fn command(id: &str, sequence: u64, command_type: &str, payload: Value) -> Command {
    Command {
        schema: format!("paperclip.prp.command.v{}", 1),
        command_id: id.to_owned(),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-12-17T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    }
}

// The Pi RPC protocol, version 1: the only providerVersion the Runner admits for pi_rpc.
const PI_RPC_PROTOCOL: &str = concat!("pi-rpc-v", 1);

fn pi_config(directory: &Path, close_stderr_first: bool) -> CodexProviderConfig {
    let mut args = vec![json!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/pi-silent-exit-with-frames.fork.mjs"
    ))];
    if close_stderr_first {
        args.push(json!("--close-stderr-first"));
    }
    args.extend([
        json!(env!("CARGO_BIN_EXE_fake-codex-app-server")),
        json!("--state-file"),
        json!(directory.join("fake-state.json")),
        json!("--call-log"),
        json!(directory.join("calls.log")),
    ]);
    serde_json::from_value(json!({
        "provider": "pi_rpc", "driver": "pi_rpc", "providerVersion": PI_RPC_PROTOCOL,
        "command": "node",
        "args": args,
        "cwd": directory, "model": "openai/fixture",
    }))
    .expect("a Pi provider config")
}

/// Runs one Pi turn that exits 1 with nothing on stderr; returns the exit diagnostic's payload.
fn silent_exit_diagnostic(close_stderr_first: bool) -> Value {
    let directory = temporary_directory();
    let mut executor =
        CodexCommandExecutor::with_runner_config(&directory, &durable_config(&directory));
    executor
        .execute(&command(
            "prepare",
            1,
            "run.prepare",
            json!({"provider": pi_config(&directory, close_stderr_first)}),
        ))
        .unwrap();
    executor
        .execute(&command("open", 2, "session.open", json!({})))
        .unwrap();
    executor
        .execute(&command(
            "turn",
            3,
            "turn.start",
            json!({"text": "Exit silently after the Pi turn starts."}),
        ))
        .unwrap();

    let mut events: Vec<PolledEvent> = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    while std::time::Instant::now() < deadline {
        let batch = executor.poll_events().unwrap();
        executor.acknowledge_events(batch.len()).unwrap();
        let exited = batch
            .iter()
            .any(|event| event.event_type == "session.failed");
        events.extend(batch);
        if exited {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let payload = events
        .iter()
        .find(|event| {
            event.event_type == "harness.diagnostic"
                && event.payload["code"] == "provider_process_exited"
        })
        .unwrap_or_else(|| panic!("expected provider_process_exited diagnostic, saw {events:#?}"))
        .payload
        .clone();
    executor.shutdown().unwrap();
    fs::remove_dir_all(directory).unwrap();
    payload
}

fn close_order(payload: &Value) -> Vec<String> {
    payload["exitPath"]["closeOrder"]
        .as_array()
        .unwrap_or_else(|| panic!("exitPath kept no closeOrder: {payload}"))
        .iter()
        .map(|end| {
            end.as_str()
                .unwrap_or_else(|| panic!("closeOrder entry {end}"))
                .to_owned()
        })
        .collect()
}

#[test]
fn the_exit_path_keeps_the_order_in_which_the_runner_saw_the_process_ends() {
    // A plain exit: both ends close at exit, each named once.
    let plain = close_order(&silent_exit_diagnostic(false));
    for end in ["stdoutEof", "stderrEof"] {
        assert_eq!(
            plain.iter().filter(|seen| *seen == end).count(),
            1,
            "{plain:?}"
        );
    }

    // Stderr closed at start, stdout only at exit: stderr's end comes first.
    let stderr_first = close_order(&silent_exit_diagnostic(true));
    let position = |end: &str| {
        stderr_first
            .iter()
            .position(|seen| seen == end)
            .unwrap_or_else(|| panic!("{end} missing from {stderr_first:?}"))
    };
    assert_eq!(
        stderr_first.first().map(String::as_str),
        Some("stderrEof"),
        "{stderr_first:?}"
    );
    assert!(
        position("stderrEof") < position("stdoutEof"),
        "{stderr_first:?}"
    );
}

#[test]
fn a_silent_pi_exit_keeps_last_rpc_frames_and_exit_path_in_the_harness_diagnostic() {
    let directory = temporary_directory();
    let mut executor =
        CodexCommandExecutor::with_runner_config(&directory, &durable_config(&directory));
    executor
        .execute(&command(
            "prepare",
            1,
            "run.prepare",
            json!({"provider": pi_config(&directory, false)}),
        ))
        .unwrap();
    executor
        .execute(&command("open", 2, "session.open", json!({})))
        .unwrap();
    executor
        .execute(&command(
            "turn",
            3,
            "turn.start",
            json!({"text": "Exit silently after the Pi turn starts."}),
        ))
        .unwrap();

    let mut events: Vec<PolledEvent> = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
    while std::time::Instant::now() < deadline {
        let batch = executor.poll_events().unwrap();
        executor.acknowledge_events(batch.len()).unwrap();
        let exited = batch
            .iter()
            .any(|event| event.event_type == "session.failed");
        events.extend(batch);
        if exited {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }

    let diagnostic = events
        .iter()
        .find(|event| {
            event.event_type == "harness.diagnostic"
                && event.payload["code"] == "provider_process_exited"
        })
        .unwrap_or_else(|| panic!("expected provider_process_exited diagnostic, saw {events:#?}"));
    let payload = &diagnostic.payload;
    let serialized = payload.to_string();
    assert!(!serialized.contains("SECRET_PI_FRAME_TEXT"), "{serialized}");
    assert!(
        !serialized.contains("SECRET_PI_RESULT_TEXT"),
        "{serialized}"
    );

    let frames = payload["lastRpcFrames"]
        .as_array()
        .unwrap_or_else(|| panic!("diagnostic kept no lastRpcFrames: {payload}"));
    assert!(!frames.is_empty(), "{payload}");
    assert!(frames.len() <= 16, "frame tail is not bounded: {payload}");
    assert!(
        frames.iter().any(|frame| frame["type"] == "turn/started"),
        "{frames:#?}"
    );
    assert!(
        frames
            .iter()
            .any(|frame| frame["id"] == "pi-frame-id-42" && frame["type"] == "response"),
        "{frames:#?}"
    );
    assert!(
        !frames.iter().any(|frame| frame["type"] == "warning"
            && frame["id"].is_null()
            && frame.as_object().is_some_and(|object| object.len() != 3)),
        "frames must carry only direction, type and id: {frames:#?}"
    );

    let exit_path = payload["exitPath"]
        .as_object()
        .unwrap_or_else(|| panic!("diagnostic kept no exitPath: {payload}"));
    assert_eq!(exit_path.get("exitCode"), Some(&json!(1)), "{payload}");
    assert_eq!(exit_path.get("signal"), Some(&Value::Null), "{payload}");
    assert_eq!(
        exit_path.get("stdoutReaderEof"),
        Some(&json!(true)),
        "{payload}"
    );
    assert_eq!(
        exit_path.get("stderrReaderEof"),
        Some(&json!(true)),
        "{payload}"
    );

    executor.shutdown().unwrap();
    fs::remove_dir_all(directory).unwrap();
}
