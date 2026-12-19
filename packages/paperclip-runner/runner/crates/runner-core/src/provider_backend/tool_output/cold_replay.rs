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

fn round(directory: &Path, tools: &AuthorizedToolSet, run: &str, body: &Value) -> Vec<u8> {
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
    for n in 1..=400 {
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

#[test]
fn repeated_cold_ids_preserve_both_runs_and_the_400_read_budget() {
    let directory = std::env::temp_dir().join(format!("cold-cache-{}", uuid::Uuid::new_v4()));
    let ops = vec![AuthorizedTool {
        operation_id: "get_task".into(),
        version: 1,
        description: "Read a task".into(),
        input_schema: json!({"type":"object"}),
        response_schema: json!({"type":"object"}),
    }];
    let tools = AuthorizedToolSet {
        schema: TOOL_SET_SCHEMA.into(),
        schema_version: 1,
        catalog_digest: authorized_tool_catalog_digest(&ops).unwrap(),
        operations: ops,
    };
    let first = json!({"body":"a".repeat(23_615)});
    let next = json!({"body":"b".repeat(23_615)});
    let a = round(&directory, &tools, "old", &first);
    let b = round(&directory, &tools, "new", &next);
    for (state, expected) in [(a, first), (b, next)] {
        let mut cold: ProviderToolBridge = serde_json::from_slice(&state).unwrap();
        cold.attach_result_store(&directory);
        cold.attach_existing_run().unwrap();
        for id in 3..=402 {
            let result = cold
                .replay_result(&id.to_string(), "get_task", &json!({"path":"p".repeat(86)}))
                .unwrap()
                .unwrap();
            assert!(result.result == expected, "wrong reply for id {id}");
        }
    }
    fs::remove_dir_all(&directory).unwrap();
}
