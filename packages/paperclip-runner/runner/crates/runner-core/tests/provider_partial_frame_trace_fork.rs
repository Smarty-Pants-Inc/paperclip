//! Ours (fork-only): with provider tracing on, a stdout frame cut off at EOF
//! keeps its trace record. The record names the frame's size and its rejection;
//! the cut-off bytes themselves (any part of a tool result) are not recorded.
//!
//! Its own test target: provider tracing is enabled through the process
//! environment, which must not leak into other tests.

use std::fs;
use std::path::PathBuf;

use base64::Engine;
use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use serde_json::{json, Value};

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
fn a_cut_off_frame_keeps_a_size_only_trace_record() {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-runner-partial-frame-trace-fork-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).unwrap();
    let trace_path = directory.join("provider-trace.jsonl");
    std::env::set_var("PAPERCLIP_PROVIDER_TRACE_PATH", &trace_path);

    let fake = env!("CARGO_BIN_EXE_fake-codex-app-server");
    let tail = "printf '{\"jsonrpc\":\"2.0\",\"method\":\"item/completed\",\"params\":{\"text\":\"%s' \"$(head -c 65537 /dev/zero | tr '\\0' x)\"";
    let config = CodexProviderConfig {
        provider: "codex".to_owned(),
        driver: "codex_app_server".to_owned(),
        provider_version: "fake-1".to_owned(),
        command: PathBuf::from("/bin/sh"),
        args: vec![
            "-c".to_owned(),
            format!("\"$0\" \"$@\"; {tail}; exit 1"),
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
    };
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
    // Poll until the provider's exit is seen (or, on a runner without the fix,
    // until the poll fails); the trace is what this test checks.
    for _ in 0..500 {
        match executor.poll_events() {
            Ok(batch) => {
                executor.acknowledge_events(batch.len()).unwrap();
                if batch
                    .iter()
                    .any(|event| event.payload["code"] == "provider_process_exited")
                {
                    break;
                }
            }
            Err(_) => break,
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    drop(executor);

    // The trace writer is asynchronous; read until the rejection is recorded.
    let mut records = Vec::new();
    for _ in 0..300 {
        records = fs::read_to_string(&trace_path)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str::<Value>(line).ok())
            .collect::<Vec<_>>();
        if records.iter().any(|record| {
            record["kind"] == "interpretation" && record["ruleId"] == "codex.jsonrpc.invalid"
        }) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let rejection = records
        .iter()
        .find(|record| {
            record["kind"] == "interpretation" && record["ruleId"] == "codex.jsonrpc.invalid"
        })
        .unwrap_or_else(|| panic!("the cut-off frame's rejection is traced: {records:?}"));
    let frame = records
        .iter()
        .find(|record| record["kind"] == "frame" && record["frameId"] == rejection["frameId"])
        .expect("the rejected frame is traced");
    let recorded = base64::engine::general_purpose::STANDARD
        .decode(frame["rawBase64"].as_str().unwrap())
        .unwrap();
    assert_eq!(
        String::from_utf8(recorded).unwrap(),
        "[unterminated stdout frame of 65598 bytes; contents not recorded]",
        "the trace names the size, not the cut-off contents"
    );
    let _ = fs::remove_dir_all(&directory);
}
