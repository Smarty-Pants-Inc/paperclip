use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor, DurableRunnerConfig, PolledEvent};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use paperclip_runner_core::provider_bridge::{
    authorized_tool_catalog_digest, AuthorizedTool, AuthorizedToolSet, RESULT_STORE_DIRECTORY,
    TOOL_SET_SCHEMA,
};
use serde_json::{json, Value};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

fn temporary_root(label: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "paperclip-runner-result-prune-{label}-{}-{}",
        std::process::id(),
        NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).expect("create integration-test root");
    root
}

fn provider_config(
    directory: &Path,
    state_directory: &Path,
    switches: &[&str],
) -> CodexProviderConfig {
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
        provider: "codex".to_owned(),
        driver: "codex_app_server".to_owned(),
        provider_version: "fake-1".to_owned(),
        command: PathBuf::from(env!("CARGO_BIN_EXE_fake-codex-app-server")),
        args,
        cwd: state_directory.to_string_lossy().into_owned(),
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
        max_runtime: std::time::Duration::from_secs(30),
        turn_scoped: false,
        controller_silence: paperclip_runner_core::durable::DEFAULT_CONTROLLER_SILENCE,
    }
}

const COMMAND_SCHEMA_VERSION: u32 = 1;

fn command(id: &str, sequence: u64, command_type: &str, payload: Value) -> Command {
    Command {
        schema: format!("paperclip.prp.command.v{COMMAND_SCHEMA_VERSION}"),
        command_id: id.to_owned(),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-08-24T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    }
}

fn poll_and_ack(
    executor: &mut impl CommandExecutor,
) -> Result<Vec<PolledEvent>, paperclip_runner_core::durable::DurableRunnerError> {
    let events = executor.poll_events()?;
    executor.acknowledge_events(events.len())?;
    Ok(events)
}

fn wait_for_event(executor: &mut impl CommandExecutor, expected: &str) -> PolledEvent {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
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
    panic!("did not observe {expected} before the deadline");
}

fn persisted_record_files(directory: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    fn visit(directory: &Path, files: &mut Vec<(PathBuf, Vec<u8>)>) {
        let Ok(entries) = fs::read_dir(directory) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(kind) = entry.file_type() else {
                continue;
            };
            if kind.is_dir() {
                visit(&path, files);
            } else if kind.is_file() {
                if let Ok(bytes) = fs::read(&path) {
                    files.push((path, bytes));
                }
            }
        }
    }
    let mut files = Vec::new();
    visit(directory, &mut files);
    files
}

fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty()
        && haystack
            .windows(needle.len())
            .any(|window| window == needle)
}

#[test]
fn pruned_large_tool_result_stays_recoverable_from_the_persisted_record() {
    let root = temporary_root("pruned-full-result");
    let state_dir = root.join("state");
    let provider_dir = root.join("provider");
    fs::create_dir_all(&state_dir).unwrap();
    fs::create_dir_all(&provider_dir).unwrap();
    let runner_config = durable_config(&state_dir);
    let canonical_context = json!({
        "companyId": "company-1",
        "actorId": "actor-1",
        "taskId": "task-1",
    })
    .to_string();
    let provider = provider_config(
        &provider_dir,
        &state_dir,
        &[
            "--require-dynamic-tool",
            "--emit-tool-call",
            "--expected-canonical-task-context",
            &canonical_context,
        ],
    );
    let mut executor = CodexCommandExecutor::with_runner_config(&state_dir, &runner_config);

    executor
        .execute(&command(
            "prepare",
            1,
            "run.prepare",
            json!({
                "provider": provider,
                "authorizedTools": task_context_tool_set(),
            }),
        ))
        .expect("prepare the authorized tool catalog");
    executor
        .execute(&command("open", 2, "session.open", json!({})))
        .expect("open the provider session");
    executor
        .execute(&command(
            "turn-1",
            3,
            "turn.start",
            json!({"text": "Inspect the task through the authorized tool."}),
        ))
        .expect("start the first provider turn");

    let input = wait_for_event(&mut executor, "semantic_tool.input");
    assert_eq!(
        input.payload["semantic_tool"]["callId"], "semantic-call-1",
        "fake provider requested the expected tool call"
    );

    // A result larger than the 1,024-byte inline floor: the bridge moves its
    // exact serialized body into state_dir/tool-result-bodies instead of
    // keeping it inline in the durable provider state.
    let marker = "PRUNED-FULL-TOOL-RESULT-BODY-c0ffee6b";
    let result_body = json!({
        "ok": true,
        "operationId": "get_task_context",
        "callId": "semantic-call-1",
        "value": {
            "company": {"id": "company-1"},
            "actor": {"id": "actor-1"},
            "activeTask": {"id": "task-1"},
            "run": {"id": "run-1"},
        },
        "body": format!("{marker}{}", "x".repeat(20_000)),
    });
    let serialized_result = serde_json::to_vec(&result_body).unwrap();
    assert!(
        serialized_result.len() > 1024,
        "the result must exceed the bridge's inline limit ({} bytes)",
        serialized_result.len()
    );

    let delivered = executor
        .execute(&command(
            "tool-result",
            4,
            "semantic_tool.result",
            json!({
                "callId": "semantic-call-1",
                "operationId": "get_task_context",
                "result": result_body,
                "isError": false,
            }),
        ))
        .expect("deliver the large semantic tool result");
    assert_eq!(delivered.result["status"], "delivered");

    let store = state_dir.join(RESULT_STORE_DIRECTORY);
    let stored_names = fs::read_dir(&store)
        .expect("result store directory exists")
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    assert_eq!(
        stored_names.len(),
        1,
        "a result over the inline limit is written to one store file"
    );
    let stored_path = store.join(&stored_names[0]);
    assert_eq!(
        fs::read(&stored_path).unwrap(),
        serialized_result,
        "the store file holds the exact full result bytes"
    );

    let saved: Value =
        serde_json::from_slice(&fs::read(state_dir.join("codex-provider-state.json")).unwrap())
            .unwrap();
    let receipt = &saved["toolBridge"]["completed"]["semantic-call-1"];
    assert!(
        receipt["result"]["result"].is_null(),
        "the durable receipt stores no inline body: {receipt}"
    );
    assert_eq!(
        receipt["storedResult"]["bytes"],
        json!(serialized_result.len()),
        "the durable receipt records the body byte length"
    );

    // Finish the turn, acknowledge its terminal events, then start the next
    // turn. Starting a turn calls prepare_turn (dropping settled references)
    // and save_state, which persists the state and prunes the store.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut turn_completed = false;
    while !turn_completed && std::time::Instant::now() < deadline {
        let events = poll_and_ack(&mut executor).expect("poll turn completion");
        turn_completed = events
            .iter()
            .any(|event| event.event_type == "turn.completed");
        if !turn_completed {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    assert!(turn_completed, "the first turn completed");

    executor
        .execute(&command(
            "turn-2",
            5,
            "turn.start",
            json!({"text": "Start the next turn after the result settled."}),
        ))
        .expect("start the next turn");

    let persisted = persisted_record_files(&state_dir);
    let recovered = persisted
        .iter()
        .any(|(_, bytes)| contains_bytes(bytes, marker.as_bytes()));
    let persisted_names = persisted
        .iter()
        .map(|(path, _)| {
            path.strip_prefix(&state_dir)
                .unwrap_or(path)
                .display()
                .to_string()
        })
        .collect::<Vec<_>>();
    eprintln!(
        "persisted record files after prune: {persisted_names:?}; store files: {}",
        fs::read_dir(&store).unwrap().count()
    );
    assert!(
        recovered,
        "the full result bytes are not recoverable from the persisted record after the prune; \
         the receipt keeps only storedResult {{sha256, bytes}} with result.result=null \
         and the semantic_tool.result event is digest_only; persisted files: {persisted_names:?}"
    );

    let _ = executor.execute(&command("close", 6, "session.close", json!({})));
    let _ = executor.shutdown();
    let _ = fs::remove_dir_all(root);
}
