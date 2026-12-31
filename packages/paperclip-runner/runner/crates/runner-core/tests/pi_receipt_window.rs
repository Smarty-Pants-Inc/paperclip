// The Pi pack's numeric request IDs survive eviction from the MCP cache.
// A later result can settle first; the replay fence must not swallow an
// outstanding effect or let a retired one through after a durable reload.
use paperclip_runner_core::provider_bridge::{
    authorized_tool_catalog_digest, AuthorizedTool, AuthorizedToolSet, ProviderToolBridge,
    ToolResult, TOOL_SET_SCHEMA,
};
use serde_json::json;

#[test]
fn pi_receipts_survive_out_of_order_settlement_and_reload() {
    let operations = vec![AuthorizedTool {
        operation_id: "read_mail".into(),
        version: 1,
        description: "Read mail".into(),
        input_schema: json!({"type":"object"}),
        response_schema: json!({"type":"object"}),
    }];
    let mut bridge = ProviderToolBridge::default();
    bridge
        .prepare(AuthorizedToolSet {
            schema: TOOL_SET_SCHEMA.into(),
            schema_version: 1,
            catalog_digest: authorized_tool_catalog_digest(&operations).unwrap(),
            operations,
        })
        .unwrap();
    let id = |n: usize| format!("pi2-0123456789abcdef0123456789abcdef-{n:016}");
    let answer = |n| ToolResult {
        call_id: id(n),
        operation_id: "read_mail".into(),
        result: json!({"ok": n}),
        is_error: false,
    };
    for n in 1..=10_000 {
        bridge
            .begin_pi_call(id(n), "read_mail".into(), json!({"id":n}))
            .unwrap();
        if n > 1 {
            bridge.apply_result(answer(n)).unwrap();
        }
        if n == 5_000 {
            let saved = serde_json::to_vec(&bridge).unwrap();
            assert!(saved.len() < 64 * 1024);
            bridge = serde_json::from_slice(&saved).unwrap();
            bridge.attach_existing_run().unwrap();
            for input in [json!({"id":2}), json!({"id":99})] {
                assert!(bridge
                    .begin_pi_call(id(2), "read_mail".into(), input)
                    .is_err());
            }
            assert_eq!(
                bridge
                    .replay_result(&id(n), "read_mail", &json!({"id":n}))
                    .unwrap(),
                Some(answer(n))
            );
            assert!(bridge
                .replay_result(&id(n), "read_mail", &json!({}))
                .is_err());
            bridge
                .begin_pi_call(id(1), "read_mail".into(), json!({"id":1}))
                .unwrap();
            assert_eq!(bridge.pending_calls().count(), 1);
            bridge.apply_result(answer(1)).unwrap();
        }
    }
    bridge.settle_turn("closed").unwrap();
    bridge.prepare_turn().unwrap();
    assert!(bridge
        .begin_pi_call(id(1), "read_mail".into(), json!({"id":1}))
        .is_err());
    let other = id(1).replace("01234567", "76543210");
    bridge
        .begin_pi_call(other, "read_mail".into(), json!({"id":1}))
        .unwrap();
}
