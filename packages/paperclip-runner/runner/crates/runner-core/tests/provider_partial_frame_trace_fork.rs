//! Ours (fork-only): with provider tracing on, a stdout frame cut off at EOF
//! keeps its trace record. The record names the frame's size and its rejection;
//! the cut-off bytes themselves (any part of a tool result) are not recorded.
//! A complete malformed line keeps its ordinary trace record, and a provider
//! restored after an unusable frame continues the same trace: one budget, one
//! frame id sequence and one debug sequence for the run.
//!
//! Its own test target: provider tracing is enabled through the process
//! environment, which must not leak into other tests. The tests here share that
//! environment, so they run one at a time.

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use base64::Engine;
use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor, PolledEvent};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use serde_json::{json, Value};

static TRACE_ENVIRONMENT: Mutex<()> = Mutex::new(());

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

/// A fresh directory whose `provider-trace.jsonl` is this process's trace.
fn traced_directory(label: &str, max_bytes: Option<usize>) -> (PathBuf, PathBuf) {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-runner-partial-frame-trace-fork-{label}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).unwrap();
    let trace_path = directory.join("provider-trace.jsonl");
    std::env::set_var("PAPERCLIP_PROVIDER_TRACE_PATH", &trace_path);
    match max_bytes {
        Some(max_bytes) => {
            std::env::set_var("PAPERCLIP_PROVIDER_TRACE_MAX_BYTES", max_bytes.to_string())
        }
        None => std::env::remove_var("PAPERCLIP_PROVIDER_TRACE_MAX_BYTES"),
    }
    (directory, trace_path)
}

/// Runs the fake app-server (as `"$0" "$@"`) inside `script`.
fn scripted_provider_config(
    directory: &Path,
    script: &str,
    switches: &[&str],
) -> CodexProviderConfig {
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
        ]
        .into_iter()
        .chain(switches.iter().map(|value| (*value).to_owned()))
        .collect(),
        cwd: std::env::current_dir()
            .unwrap()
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

fn start_turn(directory: &Path, config: CodexProviderConfig) -> CodexCommandExecutor {
    let mut executor = CodexCommandExecutor::new(directory);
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
    executor
}

fn is_exit_diagnostic(event: &PolledEvent) -> bool {
    event.payload["code"] == "provider_process_exited"
}

/// Polls until `exits` provider exits are seen (or, on a runner without the
/// fix, until the poll fails or the session fails), returning every event.
fn poll_for_exits(executor: &mut CodexCommandExecutor, exits: usize) -> Vec<PolledEvent> {
    let mut events = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while std::time::Instant::now() < deadline {
        match executor.poll_events() {
            Ok(batch) => {
                executor.acknowledge_events(batch.len()).unwrap();
                events.extend(batch);
                let seen = events
                    .iter()
                    .filter(|event| is_exit_diagnostic(event))
                    .count();
                if seen >= exits
                    || events
                        .iter()
                        .any(|event| event.event_type == "session.failed")
                {
                    break;
                }
            }
            Err(_) => break,
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    events
}

/// The trace writer is asynchronous; read until `ready` holds for the records.
fn read_trace(trace_path: &Path, ready: impl Fn(&[Value]) -> bool) -> Vec<Value> {
    let mut records = Vec::new();
    for _ in 0..300 {
        records = fs::read_to_string(trace_path)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .collect::<Vec<_>>();
        if ready(&records) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    records
}

fn is_rejection(record: &Value) -> bool {
    record["kind"] == "interpretation" && record["ruleId"] == "codex.jsonrpc.invalid"
}

fn raw_frame(records: &[Value], frame_id: &Value) -> String {
    let frame = records
        .iter()
        .find(|record| record["kind"] == "frame" && &record["frameId"] == frame_id)
        .expect("the rejected frame is traced");
    let recorded = base64::engine::general_purpose::STANDARD
        .decode(frame["rawBase64"].as_str().unwrap())
        .unwrap();
    String::from_utf8(recorded).unwrap()
}

#[test]
fn a_cut_off_frame_keeps_a_size_only_trace_record() {
    let _environment = TRACE_ENVIRONMENT.lock().unwrap_or_else(|e| e.into_inner());
    let (directory, trace_path) = traced_directory("cut", None);
    let tail = "printf '{\"jsonrpc\":\"2.0\",\"method\":\"item/completed\",\"params\":{\"text\":\"%s' \"$(head -c 65537 /dev/zero | tr '\\0' x)\"";
    let config = scripted_provider_config(
        &directory,
        &format!("\"$0\" \"$@\"; {tail}; exit 1"),
        &["--exit-after-turn-start"],
    );
    let mut executor = start_turn(&directory, config);
    poll_for_exits(&mut executor, 1);
    drop(executor);

    let records = read_trace(&trace_path, |records| records.iter().any(is_rejection));
    let rejection = records
        .iter()
        .find(|record| is_rejection(record))
        .unwrap_or_else(|| panic!("the cut-off frame's rejection is traced: {records:?}"));
    assert_eq!(
        raw_frame(&records, &rejection["frameId"]),
        "[unterminated stdout frame of 65598 bytes; contents not recorded]",
        "the trace names the size, not the cut-off contents"
    );
    let _ = fs::remove_dir_all(&directory);
}

#[test]
fn a_complete_malformed_line_before_a_cut_off_frame_of_the_same_length_keeps_its_trace() {
    // A complete malformed line, then a cut-off frame of the same length (8 bytes
    // each), both queued before the runner reads either. The first line is the one
    // that stops the provider: it is traced as itself and reported as malformed,
    // not taken for the cut-off frame.
    let _environment = TRACE_ENVIRONMENT.lock().unwrap_or_else(|e| e.into_inner());
    let (directory, trace_path) = traced_directory("same-length", None);
    let written = directory.join("written");
    let config = scripted_provider_config(
        &directory,
        &format!(
            "\"$0\" \"$@\"; printf 'not json\\n{{\"x\":123'; : > '{}'; exit 1",
            written.display()
        ),
        &["--exit-after-turn-start"],
    );
    let mut executor = start_turn(&directory, config);
    // Let both lines reach the runner's queue before its first read.
    for _ in 0..500 {
        if written.exists() {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    std::thread::sleep(std::time::Duration::from_millis(200));
    let events = poll_for_exits(&mut executor, 1);
    drop(executor);

    let exit = events
        .iter()
        .find(|event| is_exit_diagnostic(event))
        .unwrap_or_else(|| panic!("the provider's exit is recorded"));
    let frame = &exit.payload["unusableStdoutFrame"];
    assert_eq!(
        (&frame["kind"], &frame["bytes"]),
        (&json!("malformed"), &json!(8)),
        "the complete line is the one reported"
    );
    let records = read_trace(&trace_path, |records| records.iter().any(is_rejection));
    let rejection = records
        .iter()
        .find(|record| is_rejection(record))
        .unwrap_or_else(|| panic!("the malformed line's rejection is traced: {records:?}"));
    assert_eq!(
        raw_frame(&records, &rejection["frameId"]),
        "not json",
        "the complete malformed line keeps its own trace record"
    );
    let _ = fs::remove_dir_all(&directory);
}

#[test]
fn a_restored_provider_continues_the_runs_trace() {
    // A provider sends a malformed line after every launch, so it is restored
    // more than once. Every generation writes to the same trace file: frame ids
    // stay unique, the debug sequence keeps rising, and the run's capture budget
    // is spent once, not once per launch.
    let _environment = TRACE_ENVIRONMENT.lock().unwrap_or_else(|e| e.into_inner());
    let max_bytes = 2048;
    let (directory, trace_path) = traced_directory("generations", Some(max_bytes));
    let config = scripted_provider_config(
        &directory,
        "( sleep 1; printf 'this is not json\\n' ) & \"$0\" \"$@\"",
        &["--hold-turn"],
    );
    let mut executor = start_turn(&directory, config);
    let events = poll_for_exits(&mut executor, 2);
    drop(executor);
    assert!(
        events
            .iter()
            .filter(|event| is_exit_diagnostic(event))
            .count()
            >= 2,
        "the provider was restored at least once"
    );

    let records = read_trace(&trace_path, |records| {
        records
            .iter()
            .filter(|record| record["kind"] == "trace_status")
            .count()
            >= 2
    });
    let frames: Vec<&Value> = records
        .iter()
        .filter(|record| record["kind"] == "frame")
        .collect();
    let frame_ids: BTreeSet<u64> = frames
        .iter()
        .map(|record| record["frameId"].as_u64().unwrap())
        .collect();
    assert_eq!(
        frame_ids.len(),
        frames.len(),
        "frame ids are unique in the run's trace"
    );
    let captured: u64 = frames
        .iter()
        .map(|record| record["byteLength"].as_u64().unwrap())
        .sum();
    assert!(
        captured <= max_bytes as u64,
        "the run's frames fit one capture budget: {captured} > {max_bytes}"
    );
    let sequences: Vec<u64> = records
        .iter()
        .filter(|record| record["debugChannel"] == "rust_native")
        .map(|record| record["debugSequence"].as_u64().unwrap())
        .collect();
    assert!(
        sequences.windows(2).all(|step| step[0] < step[1]),
        "the debug sequence keeps rising across launches: {sequences:?}"
    );
    let _ = fs::remove_dir_all(&directory);
}
