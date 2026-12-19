//! Reuse the B147 workload across a real file-backed attach and a cold reload.
use super::super::{semantic_input_event, ProviderEventIdentity};
use super::Admission;
use crate::provider_bridge::{
    authorized_tool_catalog_digest, AuthorizedTool, AuthorizedToolSet, ProviderToolBridge,
    ToolResult, TOOL_SET_SCHEMA,
};
use serde_json::{json, Value};
use std::fs;
use std::path::Path;

fn round(
    directory: &Path,
    tools: &AuthorizedToolSet,
    run: &str,
    body: &Value,
    count: u64,
) -> Vec<u8> {
    let mut bridge = ProviderToolBridge::default();
    bridge.attach_result_store(directory);
    bridge.attach_run(tools.clone()).unwrap();
    let owner = ProviderEventIdentity {
        run_id: run.to_owned(),
        normalized_session_id: "same-session".into(),
        runner_instance_id: format!("runner-{run}"),
        turn_id: format!("turn-{run}"),
        item_id: format!("item-{run}"),
    };
    let input = json!({"path":"p".repeat(86)});
    assert_eq!(serde_json::to_vec(body).unwrap().len(), 23_626);
    for n in 1..=count {
        let id = (n + 2).to_string();
        let call = bridge
            .begin_call(id.clone(), "get_task".into(), input.clone())
            .unwrap_or_else(|err| panic!("run {run}, read {n}: {err}"));
        let event = semantic_input_event(&owner, &call).unwrap();
        bridge.output_admissions.insert(
            id.clone(),
            Admission::new(&owner, n, &call, &event.payload["semantic_tool"]),
        );
        bridge
            .apply_result(ToolResult {
                call_id: id,
                operation_id: call.operation_id,
                result: body.clone(),
                is_error: false,
            })
            .unwrap();
    }
    assert!(!bridge.durable_run_receipt_limit_reached());
    serde_json::to_vec(&bridge).unwrap()
}

fn tools() -> AuthorizedToolSet {
    let ops = vec![AuthorizedTool {
        operation_id: "get_task".into(),
        version: 1,
        description: "Read a task".into(),
        input_schema: json!({"type":"object"}),
        response_schema: json!({"type":"object"}),
    }];
    AuthorizedToolSet {
        schema: TOOL_SET_SCHEMA.into(),
        schema_version: 1,
        catalog_digest: authorized_tool_catalog_digest(&ops).unwrap(),
        operations: ops,
    }
}

fn copy_store(from: &Path, to: &Path) {
    fs::create_dir(to).unwrap();
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        assert!(entry.file_type().unwrap().is_file());
        fs::copy(entry.path(), to.join(entry.file_name())).unwrap();
    }
}

fn restored(directory: &Path, state: &[u8]) -> ProviderToolBridge {
    let mut bridge: ProviderToolBridge = serde_json::from_slice(state).unwrap();
    bridge.attach_result_store(directory);
    bridge.attach_existing_run().unwrap();
    bridge
}

#[test]
fn either_receipt_keeps_its_own_slot_across_a_prune_of_the_other() {
    let root = std::env::temp_dir().join(format!("slot-prune-{}", uuid::Uuid::new_v4()));
    let directory = root.join("store");
    let tools = tools();
    let first = json!({"body":"a".repeat(23_615)});
    let next = json!({"body":"b".repeat(23_615)});
    let a = round(&directory, &tools, "old", &first, 1);
    let b = round(&directory, &tools, "new", &next, 1);
    let again = round(&directory, &tools, "new", &next, 1);
    assert_eq!(b, again);
    assert_eq!(fs::read_dir(&directory).unwrap().count(), 2);
    let legacy: Value = serde_json::from_slice(&a).unwrap();
    let scoped: Value = serde_json::from_slice(&b).unwrap();
    assert!(legacy["completed"]["3"]["storedResult"]
        .get("replayScope")
        .is_none());
    assert!(scoped["completed"]["3"]["storedResult"]["replayScope"].is_string());
    for (name, state, expected) in [("a", a, first), ("b", b, next)] {
        // The original two files stay in the private store. Prune only an
        // expendable copy with a single authoritative receipt, never the Pi store.
        let copy = root.join(name);
        copy_store(&directory, &copy);
        let cold = restored(&copy, &state);
        cold.prune_result_store();
        assert_eq!(fs::read_dir(&copy).unwrap().count(), 1);
        let result = cold
            .replay_result("3", "get_task", &json!({"path":"p".repeat(86)}))
            .unwrap()
            .unwrap();
        assert!(result.result == expected);
    }
    fs::remove_dir_all(root).unwrap();
}

#[test]
fn repeated_cold_ids_preserve_both_runs_and_the_400_read_budget() {
    let root = std::env::temp_dir().join(format!("cold-cache-{}", uuid::Uuid::new_v4()));
    let directory = root.join("store");
    let tools = tools();
    let first = json!({"body":"a".repeat(23_615)});
    let next = json!({"body":"b".repeat(23_615)});
    let a = round(&directory, &tools, "old", &first, 400);
    let b = round(&directory, &tools, "new", &next, 400);
    let backup = root.join("backup");
    let restore = root.join("restored");
    copy_store(&directory, &backup);
    copy_store(&backup, &restore);
    assert_eq!(fs::read_dir(&restore).unwrap().count(), 800);
    for store in [&directory, &restore] {
        for (state, expected) in [(&a, &first), (&b, &next)] {
            let cold = restored(store, state);
            for id in 3..=402 {
                let result = cold
                    .replay_result(&id.to_string(), "get_task", &json!({"path":"p".repeat(86)}))
                    .unwrap()
                    .unwrap();
                assert!(&result.result == expected, "wrong reply for id {id}");
            }
        }
    }
    fs::remove_dir_all(&root).unwrap();
}
