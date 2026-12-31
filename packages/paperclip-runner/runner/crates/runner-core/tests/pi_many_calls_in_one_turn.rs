// Fork: an agent on Pi may make as many Paperclip calls in one turn as its work needs. The Runner keeps the newest
// answers for a retry and lets go of older ones; it no longer stops the turn at 4,096 calls or once 128 MiB of answers
// and 8 MiB of receipts are full. The real Runner executor runs a stand-in for the Pi proxy through one long turn.
// Linux only: the thousands of durable saves take many minutes on a Windows CI disk.
#![cfg(target_os = "linux")]

use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor, DurableRunnerConfig};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use paperclip_runner_core::provider_bridge::{
    authorized_tool_catalog_digest, AuthorizedTool, AuthorizedToolSet, TOOL_SET_SCHEMA,
};
use serde_json::{json, Value};

const TOOL: &str = "get_task_context";
/// The Pi RPC protocol version the Runner requires of a Pi provider.
const PI_RPC_PROTOCOL: u32 = 1;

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
        reconnect_delay: Duration::from_millis(1),
        reconnect_grace: None,
        max_runtime: Duration::from_secs(1_800),
        turn_scoped: false,
        controller_silence: paperclip_runner_core::durable::DEFAULT_CONTROLLER_SILENCE,
    }
}

fn command(sequence: u64, command_type: &str, payload: Value) -> Command {
    Command {
        schema: format!("paperclip.prp.command.v{}", 1),
        command_id: format!("command-{sequence}"),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-12-31T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    }
}

fn tool_set() -> AuthorizedToolSet {
    let operations = vec![AuthorizedTool {
        operation_id: TOOL.into(),
        version: 1,
        description: "Read a page".into(),
        input_schema: json!({"type":"object"}),
        response_schema: json!({"type":"object"}),
    }];
    AuthorizedToolSet {
        schema: TOOL_SET_SCHEMA.into(),
        schema_version: 1,
        catalog_digest: authorized_tool_catalog_digest(&operations).unwrap(),
        operations,
    }
}

/// One turn of `total` calls whose answers hold `answer_bytes` each. Every call must reach Paperclip once and be
/// answered; the repeat of the first one at the end must be refused and not reach Paperclip again.
fn one_turn(name: &str, total: usize, answer_bytes: usize) {
    // The Runner saves its state durably at every call. Memory is much faster at that than a disk.
    let memory = PathBuf::from("/dev/shm");
    let parent = if memory.is_dir() {
        memory
    } else {
        std::env::temp_dir()
    };
    let directory = parent.join(format!(
        "paperclip-runner-pi-many-calls-{name}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create the test directory");
    let answers = directory.join("answers.log");
    let provider: CodexProviderConfig = serde_json::from_value(json!({
        "provider": "pi_rpc", "driver": "pi_rpc", "providerVersion": format!("pi-rpc-v{PI_RPC_PROTOCOL}"),
        "command": "node",
        "args": [
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/pi-many-calls.fork.mjs"),
            total.to_string(), answers,
            env!("CARGO_BIN_EXE_fake-codex-app-server"),
            "--state-file", directory.join("fake-state.json"),
            "--call-log", directory.join("calls.log"),
            "--hold-turn",
        ],
        "cwd": directory, "model": "openai/fixture",
    }))
    .expect("a Pi provider config");
    let mut executor =
        CodexCommandExecutor::with_runner_config(&directory, &durable_config(&directory));
    for (sequence, command_type, payload) in [
        (
            1,
            "run.prepare",
            json!({"provider": provider, "authorizedTools": tool_set()}),
        ),
        (2, "session.open", json!({})),
        (
            3,
            "turn.start",
            json!({"text": "Read every page in one turn."}),
        ),
    ] {
        executor
            .execute(&command(sequence, command_type, payload))
            .unwrap();
    }

    let page = "x".repeat(answer_bytes);
    let mut reached = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(1_200);
    let replies = loop {
        assert!(
            Instant::now() < deadline,
            "stuck after {} calls",
            reached.len()
        );
        let events = executor.poll_events().unwrap();
        executor.acknowledge_events(events.len()).unwrap();
        for event in events {
            assert_ne!(
                event.payload["code"],
                "semantic_tool_turn_receipt_limit",
                "the Runner stopped the turn after {} calls",
                reached.len()
            );
            if event.event_type != "semantic_tool.input" {
                continue;
            }
            let call_id = event.payload["semantic_tool"]["callId"]
                .as_str()
                .or_else(|| event.payload["callId"].as_str())
                .unwrap_or_else(|| panic!("a call id: {}", event.payload))
                .to_owned();
            reached.push(call_id.clone());
            executor
                .execute(&command(
                    3 + reached.len() as u64,
                    "semantic_tool.result",
                    json!({"callId": call_id, "operationId": TOOL, "result": {"page": page}, "isError": false}),
                ))
                .unwrap();
        }
        let replies = fs::read_to_string(&answers).unwrap_or_default();
        if replies.contains("many-again ") {
            break replies;
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    let calls = reached.len();
    reached.sort();
    reached.dedup();
    assert_eq!((calls, reached.len()), (total, total), "each call once");
    let replies: Vec<&str> = replies.lines().collect();
    assert_eq!(replies.len(), total + 1);
    assert!(
        replies[..total].iter().all(|reply| reply
            .split(' ')
            .nth(1)
            .unwrap()
            .parse::<usize>()
            .unwrap()
            > answer_bytes),
        "every answer whole"
    );
    assert!(
        replies[total].contains("too old to replay"),
        "{}",
        replies[total]
    );
    executor.shutdown().unwrap();
    fs::remove_dir_all(directory).unwrap();
}

#[test]
fn more_calls_than_the_runner_once_held_all_get_their_answer() {
    one_turn("count", 4_200, 100);
}

#[test]
fn reads_of_half_a_megabyte_do_not_use_up_the_turn() {
    one_turn("bytes", 320, 480_000);
}
