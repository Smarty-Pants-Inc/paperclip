use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor, DurableRunnerConfig, PolledEvent};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use paperclip_runner_core::provider_bridge::{
    authorized_tool_catalog_digest, AuthorizedTool, AuthorizedToolSet, RESULT_STORE_DIRECTORY,
    RESULT_STORE_UNACKNOWLEDGED_WARNING_BYTES, RESULT_STORE_UNACKNOWLEDGED_WARNING_CODE,
    TOOL_SET_SCHEMA,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

fn temporary_root(label: &str) -> PathBuf {
    let root = std::env::temp_dir().join(format!(
        "paperclip-runner-result-custody-{label}-{}-{}",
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

fn wait_for_turn_completed(executor: &mut impl CommandExecutor) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while std::time::Instant::now() < deadline {
        let events = poll_and_ack(executor).expect("poll turn completion");
        if events
            .iter()
            .any(|event| event.event_type == "turn.completed")
        {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    panic!("the provider turn did not complete before the deadline");
}

fn start_first_turn(state_dir: &Path) -> (CodexCommandExecutor, PathBuf) {
    let provider_dir = state_dir.parent().unwrap().join("provider");
    fs::create_dir_all(&provider_dir).unwrap();
    let runner_config = durable_config(state_dir);
    let canonical_context = json!({
        "companyId": "company-1",
        "actorId": "actor-1",
        "taskId": "task-1",
    })
    .to_string();
    let provider = provider_config(
        &provider_dir,
        state_dir,
        &[
            "--require-dynamic-tool",
            "--emit-tool-call",
            "--expected-canonical-task-context",
            &canonical_context,
        ],
    );
    let mut executor = CodexCommandExecutor::with_runner_config(state_dir, &runner_config);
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
        .expect("prepare authorized tool catalog");
    executor
        .execute(&command("open", 2, "session.open", json!({})))
        .expect("open session");
    executor
        .execute(&command(
            "turn-1",
            3,
            "turn.start",
            json!({"text": "Inspect the task."}),
        ))
        .expect("start first turn");
    let input = wait_for_event(&mut executor, "semantic_tool.input");
    assert_eq!(input.payload["semantic_tool"]["callId"], "semantic-call-1");
    (executor, state_dir.join(RESULT_STORE_DIRECTORY))
}

fn large_result(marker: &str) -> Value {
    json!({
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
    })
}

fn deliver_result(
    executor: &mut CodexCommandExecutor,
    id: &str,
    sequence: u64,
    result: Value,
    ack: Option<Value>,
) -> Value {
    let mut payload = json!({
        "callId": "semantic-call-1",
        "operationId": "get_task_context",
        "result": result,
        "isError": false,
    });
    if let Some(ack) = ack {
        payload["resultStoreAcknowledgement"] = ack;
    }
    executor
        .execute(&command(id, sequence, "semantic_tool.result", payload))
        .expect("deliver result")
        .result
}

fn saved_state(state_dir: &Path) -> Value {
    serde_json::from_slice(&fs::read(state_dir.join("codex-provider-state.json")).unwrap()).unwrap()
}

fn single_stored_file(store: &Path) -> PathBuf {
    let names = fs::read_dir(store)
        .expect("store directory")
        .map(|entry| entry.unwrap().file_name())
        .collect::<Vec<_>>();
    assert_eq!(names.len(), 1, "expected exactly one stored result file");
    store.join(&names[0])
}

fn sha256_hex(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

#[test]
fn next_turn_keeps_the_same_stored_digest_without_an_acknowledgement() {
    let root = temporary_root("next-turn-digest");
    let state_dir = root.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let (mut executor, store) = start_first_turn(&state_dir);
    let marker = "NEXT-TURN-DIGEST-CUSTODY-7d2f";
    let result = large_result(marker);
    let expected_bytes = serde_json::to_vec(&result).unwrap();
    let delivered = deliver_result(&mut executor, "tool-result", 4, result, None);
    assert_eq!(delivered["status"], "delivered");
    let stored = single_stored_file(&store);
    assert_eq!(fs::read(&stored).unwrap(), expected_bytes);
    let expected_digest = format!("sha256:{}", sha256_hex(&expected_bytes));
    let first_saved = saved_state(&state_dir);
    assert_eq!(
        first_saved["toolBridge"]["completed"]["semantic-call-1"]["storedResult"]["sha256"],
        json!(expected_digest)
    );

    wait_for_turn_completed(&mut executor);
    executor
        .execute(&command(
            "turn-2",
            5,
            "turn.start",
            json!({"text": "Next turn reads the retained body."}),
        ))
        .expect("start next turn");
    assert!(
        stored.exists(),
        "the unacknowledged result body must survive the next turn's save"
    );
    let next_bytes = fs::read(&stored).unwrap();
    assert_eq!(
        next_bytes, expected_bytes,
        "the next turn reads the exact same stored bytes"
    );
    let next_saved = saved_state(&state_dir);
    assert!(
        next_saved["toolBridge"]
            .get("resultStoreAcknowledgements")
            .is_none(),
        "an unacknowledged body has no acknowledgement to retire"
    );

    let _ = executor.execute(&command("close", 6, "session.close", json!({})));
    let _ = executor.shutdown();
    let _ = fs::remove_dir_all(root);
}

#[test]
fn acknowledged_matching_body_is_pruned_and_ack_is_retired_after_next_save() {
    let root = temporary_root("ack-retire");
    let state_dir = root.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let (mut executor, store) = start_first_turn(&state_dir);
    let result = large_result("ACK-RETIRE-BODY-4a19");
    let expected_bytes = serde_json::to_vec(&result).unwrap();
    assert_eq!(
        deliver_result(&mut executor, "tool-result", 4, result.clone(), None)["status"],
        "delivered"
    );
    let stored = single_stored_file(&store);
    let ack = json!({
        "sha256": format!("sha256:{}", sha256_hex(&expected_bytes)),
        "bytes": expected_bytes.len(),
    });
    assert_eq!(
        deliver_result(&mut executor, "tool-result-ack", 5, result, Some(ack))["status"],
        "duplicate"
    );
    let saved_with_ack = saved_state(&state_dir);
    assert_eq!(
        saved_with_ack["toolBridge"]["resultStoreAcknowledgements"]["semantic-call-1"]["bytes"],
        json!(expected_bytes.len())
    );

    wait_for_turn_completed(&mut executor);
    executor
        .execute(&command(
            "turn-2",
            6,
            "turn.start",
            json!({"text": "Save the next state."}),
        ))
        .expect("start next turn");
    assert!(
        !stored.exists(),
        "an acknowledged matching body is pruned after the next save"
    );
    let saved_after = saved_state(&state_dir);
    assert!(saved_after["toolBridge"].get("resultStoreAcknowledgements").is_none(),
        "acknowledged entries must be retired from the saved state rather than growing to the state ceiling: {saved_after}");

    let _ = executor.execute(&command("close", 7, "session.close", json!({})));
    let _ = executor.shutdown();
    let _ = fs::remove_dir_all(root);
}

#[test]
fn changed_body_survives_pruning_after_mismatch() {
    let root = temporary_root("changed-body");
    let state_dir = root.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let (mut executor, store) = start_first_turn(&state_dir);
    let result = large_result("CHANGED-BODY-6c33");
    let expected_bytes = serde_json::to_vec(&result).unwrap();
    assert_eq!(
        deliver_result(&mut executor, "tool-result", 4, result.clone(), None)["status"],
        "delivered"
    );
    let stored = single_stored_file(&store);
    let ack = json!({"sha256": format!("sha256:{}", sha256_hex(&expected_bytes))});
    assert_eq!(
        deliver_result(&mut executor, "tool-result-ack", 5, result, Some(ack))["status"],
        "duplicate"
    );
    let changed = b"changed after acknowledgement".to_vec();
    fs::write(&stored, &changed).unwrap();
    wait_for_turn_completed(&mut executor);
    executor
        .execute(&command(
            "turn-2",
            6,
            "turn.start",
            json!({"text": "Save the next state."}),
        ))
        .expect("start next turn");
    assert!(stored.exists(), "a changed body must survive pruning");
    assert_eq!(fs::read(&stored).unwrap(), changed);

    let _ = executor.execute(&command("close", 7, "session.close", json!({})));
    let _ = executor.shutdown();
    let _ = fs::remove_dir_all(root);
}

#[test]
fn small_inline_result_never_creates_a_body_file() {
    let root = temporary_root("inline");
    let state_dir = root.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let (mut executor, store) = start_first_turn(&state_dir);
    let result = json!({
        "ok": true,
        "operationId": "get_task_context",
        "callId": "semantic-call-1",
        "value": {
            "company": {"id": "company-1"},
            "actor": {"id": "actor-1"},
            "activeTask": {"id": "task-1"},
            "run": {"id": "run-1"},
        },
        "body": "tiny",
    });
    assert_eq!(
        deliver_result(&mut executor, "tool-result", 4, result, None)["status"],
        "delivered"
    );
    assert_eq!(
        fs::read_dir(&store)
            .map(|entries| entries.count())
            .unwrap_or(0),
        0
    );
    let saved = saved_state(&state_dir);
    assert!(saved["toolBridge"]["completed"]["semantic-call-1"]["storedResult"].is_null());

    wait_for_turn_completed(&mut executor);
    executor
        .execute(&command(
            "turn-2",
            5,
            "turn.start",
            json!({"text": "Save the next state."}),
        ))
        .expect("start next turn");
    assert_eq!(
        fs::read_dir(&store)
            .map(|entries| entries.count())
            .unwrap_or(0),
        0
    );

    let _ = executor.execute(&command("close", 6, "session.close", json!({})));
    let _ = executor.shutdown();
    let _ = fs::remove_dir_all(root);
}

#[test]
fn unacknowledged_store_over_bound_warns_and_keeps_every_body() {
    let root = temporary_root("warning");
    let state_dir = root.join("state");
    fs::create_dir_all(&state_dir).unwrap();
    let (mut executor, store) = start_first_turn(&state_dir);
    fs::create_dir_all(&store).unwrap();
    let large_file = store.join("large.bin");
    fs::File::create(&large_file)
        .unwrap()
        .set_len((RESULT_STORE_UNACKNOWLEDGED_WARNING_BYTES + 1) as u64)
        .unwrap();
    let small_file = store.join("small.bin");
    fs::write(&small_file, b"12345").unwrap();
    let result = json!({
        "ok": true,
        "operationId": "get_task_context",
        "callId": "semantic-call-1",
        "value": {
            "company": {"id": "company-1"},
            "actor": {"id": "actor-1"},
            "activeTask": {"id": "task-1"},
            "run": {"id": "run-1"},
        },
        "body": "tiny",
    });
    assert_eq!(
        deliver_result(&mut executor, "tool-result", 4, result, None)["status"],
        "delivered"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut warning = None;
    while std::time::Instant::now() < deadline && warning.is_none() {
        for event in poll_and_ack(&mut executor).unwrap() {
            if event.event_type == "harness.diagnostic"
                && event.payload["code"] == json!(RESULT_STORE_UNACKNOWLEDGED_WARNING_CODE)
            {
                warning = Some(event);
            }
        }
    }
    let warning = warning.expect("unacknowledged store warning event");
    assert_eq!(warning.payload["count"], json!(2));
    assert_eq!(
        warning.payload["bytes"],
        json!(RESULT_STORE_UNACKNOWLEDGED_WARNING_BYTES + 6)
    );
    assert!(large_file.exists());
    assert!(small_file.exists());

    let _ = executor.execute(&command("close", 5, "session.close", json!({})));
    let _ = executor.shutdown();
    let _ = fs::remove_dir_all(root);
}
