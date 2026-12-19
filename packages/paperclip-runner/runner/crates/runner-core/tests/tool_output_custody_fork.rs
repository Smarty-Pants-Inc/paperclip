//! Drive the real durable Pi backend through the repository's app-server protocol peer.
use base64::{engine::general_purpose::STANDARD, Engine};
use paperclip_runner_core::durable::{
    Command, CommandExecutor, DurableRunnerConfig, DEFAULT_CONTROLLER_SILENCE,
};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use paperclip_runner_core::provider_bridge::{
    authorized_tool_catalog_digest, AuthorizedTool, TOOL_SET_SCHEMA,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::PathBuf,
    time::{Duration, Instant},
};

struct Rig {
    dir: PathBuf,
    config: DurableRunnerConfig,
    executor: CodexCommandExecutor,
    seq: u64,
}

impl Rig {
    fn start() -> Self {
        Self::with_calls(1)
    }

    fn with_calls(count: usize) -> Self {
        let dir = std::env::temp_dir().join(format!("output-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&dir).unwrap();
        let config = DurableRunnerConfig {
            connect_url: "ws://127.0.0.1:3000/runner".into(),
            ca_bundle_path: None,
            state_dir: dir.clone(),
            runner_instance_id: "runner-1".into(),
            environment_lease_id: "lease-1".into(),
            run_id: uuid::Uuid::new_v4().to_string(),
            normalized_session_id: uuid::Uuid::new_v4().to_string(),
            turn_id: "turn-1".into(),
            item_id: "item-1".into(),
            runner_version: "test-1".into(),
            runner_digest: format!("sha256:{}", "a".repeat(64)),
            acpx_launch_profile: None,
            opencode_launch_profile: None,
            cursor_cloud_launch_profile: None,
            max_outbox_bytes: 16 << 20,
            p0_reserve_bytes: 1 << 20,
            max_frame_bytes: 1 << 20,
            reconnect_delay: Duration::from_millis(1),
            reconnect_grace: None,
            max_runtime: Duration::from_secs(10),
            turn_scoped: false,
            controller_silence: DEFAULT_CONTROLLER_SILENCE,
        };
        let executor = CodexCommandExecutor::with_runner_config(&dir, &config);
        let mut rig = Self {
            dir,
            config,
            executor,
            seq: 0,
        };
        let tools = [AuthorizedTool {
            operation_id: "get_task_context".into(),
            version: 1,
            description: "Read task context.".into(),
            input_schema: json!({"type":"object"}),
            response_schema: json!({"type":"object"}),
        }];
        rig.send("run.prepare", json!({
            "provider": {"provider":"pi_rpc", "driver":"pi_rpc", "providerVersion":"pi-rpc-v1",
                "command":env!("CARGO_BIN_EXE_fake-codex-app-server"), "cwd":rig.dir, "model":"fixture/model",
                "args":["--state-file",rig.dir.join("thread.json"),"--call-log",rig.dir.join("calls.log"),"--tool-burst-count",count.to_string()]},
            "authorizedTools":{"schema":TOOL_SET_SCHEMA,"schemaVersion":1,"catalogDigest":authorized_tool_catalog_digest(&tools).unwrap(),"operations":tools}
        }));
        rig.send("session.open", json!({}));
        rig.send("turn.start", json!({"text":"Read the task."}));
        rig
    }

    fn send(&mut self, kind: &str, payload: Value) -> Value {
        self.try_send(kind, payload).unwrap()
    }

    fn try_send(
        &mut self,
        kind: &str,
        payload: Value,
    ) -> Result<Value, paperclip_runner_core::durable::DurableRunnerError> {
        self.seq += 1;
        self.executor
            .execute(&Command {
                schema: "paperclip.prp.command.v1".into(),
                command_type: kind.into(),
                command_id: format!("command-{}", self.seq),
                controller_seq: self.seq,
                issued_at: "2026-08-24T00:00:00.000Z".into(),
                deadline_at: None,
                precondition: None,
                payload,
            })
            .map(|reply| reply.result)
    }

    fn reply(&mut self, body: Value) -> Value {
        self.replies(body, 1).pop().unwrap()
    }

    fn replies(&mut self, body: Value, count: usize) -> Vec<Value> {
        let mut replies = vec![];
        let deadline = Instant::now() + Duration::from_secs(15);
        while Instant::now() < deadline {
            let events = self.executor.poll_events().unwrap();
            self.executor.acknowledge_events(events.len()).unwrap();
            for input in events
                .into_iter()
                .filter(|e| e.event_type == "semantic_tool.input")
            {
                let semantic = &input.payload["semantic_tool"];
                let source = format!(
                    "paperclip.executor-event.v1\0{}\0{}",
                    self.config.runner_instance_id, input.executor_event_id
                );
                replies.push(json!({"sourceEventId":format!("event_executor_{:x}",Sha256::digest(source)),"sourceEventType":input.event_type,
                    "correlation":semantic["correlation"], "callId":semantic["callId"],"operationId":semantic["operationId"],
                    "inputDigest":semantic["content"]["digest"].as_str().unwrap().strip_prefix("sha256:").unwrap(), "result":body, "isError":false}));
                if replies.len() == count {
                    return replies;
                }
            }
            std::thread::yield_now();
        }
        panic!("the provider did not request a tool");
    }

    fn records(&self) -> Vec<Value> {
        let path = self
            .dir
            .join("tool-outputs-v1")
            .join(&self.config.run_id)
            .join("pending");
        if !path.exists() {
            return vec![];
        }
        fs::read_dir(path)
            .unwrap()
            .map(|file| serde_json::from_slice(&fs::read(file.unwrap().path()).unwrap()).unwrap())
            .collect()
    }
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = self.executor.shutdown();
        fs::remove_dir_all(&self.dir).unwrap();
    }
}

#[test]
fn preserves_a_late_large_result_once_across_restart_and_lost_ack() {
    let mut rig = Rig::start();
    let reply = rig.reply(json!({"ok":true,"text":"λ".repeat(12_000)}));
    let bytes = serde_json::to_vec(&reply["result"]).unwrap();
    rig.send("turn.interrupt", json!({"reason":"stop"}));
    assert_eq!(
        rig.send("semantic_tool.result", reply.clone())["status"],
        "settled_after_turn"
    );
    rig.executor = CodexCommandExecutor::with_runner_config(&rig.dir, &rig.config);
    assert_eq!(
        rig.send("semantic_tool.result", reply.clone())["status"],
        "duplicate"
    );
    let records = rig.records();
    assert_eq!(
        records.len(),
        1,
        "late reply needs an immutable record outside the replay cache"
    );
    let record = &records[0];
    assert_eq!(record["schema"], "trace.tool-output.v1");
    assert_eq!(record["sourceEventId"], reply["sourceEventId"]);
    assert_eq!(record["runId"], rig.config.run_id);
    assert_eq!(record["disposition"], "settled_after_turn");
    assert_eq!(record["kind"], "bridge_result");
    assert_eq!(record["bytes"], bytes.len());
    assert_eq!(record["sha256"], format!("{:x}", Sha256::digest(&bytes)));
    assert_eq!(
        STANDARD.decode(record["body"].as_str().unwrap()).unwrap(),
        bytes
    );
}

#[test]
fn distinct_admissions_keep_identical_bytes_and_inline_results() {
    let mut rig = Rig::with_calls(4);
    let mut replies = rig.replies(json!({"ok":true,"data":"z".repeat(24_000)}), 4);
    replies[2]["result"] = json!({"x":"x".repeat(1015)});
    replies[3]["result"] = json!({"x":"x".repeat(1016)});
    for reply in &replies {
        assert_eq!(
            rig.send("semantic_tool.result", reply.clone())["status"],
            "delivered"
        );
    }
    let records = rig.records();
    assert_eq!(records.len(), 4);
    for (reply, kind) in replies.iter().zip([
        "bridge_result",
        "bridge_result",
        "inline_result",
        "bridge_result",
    ]) {
        let r = records
            .iter()
            .find(|r| r["sourceEventId"] == reply["sourceEventId"])
            .unwrap();
        assert_eq!(r["kind"], kind);
        assert_eq!(r["callId"], reply["callId"]);
        assert_eq!(r["inputDigest"], reply["inputDigest"]);
        assert_eq!(r["disposition"], "delivered");
        assert_eq!(
            STANDARD.decode(r["body"].as_str().unwrap()).unwrap(),
            serde_json::to_vec(&reply["result"]).unwrap()
        );
    }
}

#[test]
fn lost_spool_cannot_turn_a_completed_operation_into_a_provider_reply() {
    let mut rig = Rig::start();
    let reply = rig.reply(json!({"ok":true,"private":"do-not-log"}));
    let path = rig.dir.join("tool-outputs-v1").join(&rig.config.run_id);
    fs::create_dir_all(&path).unwrap();
    fs::write(path.join("pending"), b"not a directory").unwrap();
    let error = rig.try_send("semantic_tool.result", reply).unwrap_err();
    assert!(error.to_string().contains("tool_output_custody"));
    assert!(!error.to_string().contains("do-not-log"));
    let saved: Value =
        serde_json::from_slice(&fs::read(rig.dir.join("codex-provider-state.json")).unwrap())
            .unwrap();
    assert_eq!(saved["toolBridge"]["pending"].as_object().unwrap().len(), 1);
}

#[test]
fn bounded_controller_error_carries_only_the_originals_fingerprint() {
    let mut rig = Rig::start();
    let mut reply=rig.reply(json!({"error":{"code":"semantic_tool_result_too_large","retryable":false,"message":"Too large"}}));
    reply["isError"] = json!(true);
    let raw = format!(r#"{{"z":"{}","a":0}}"#, "δ".repeat(600_000));
    let digest = format!("{:x}", Sha256::digest(&raw));
    reply["originalNotReturned"] = json!({"bytes":raw.len(),"sha256":digest});
    assert_eq!(
        rig.send("semantic_tool.result", reply)["status"],
        "delivered"
    );
    let records = rig.records();
    assert_eq!(records.len(), 2);
    let marker = records
        .iter()
        .find(|r| r["kind"] == "original_not_returned")
        .unwrap();
    assert!(marker.get("body").is_none());
    assert_eq!(marker["sha256"], digest);
    assert_eq!(marker["bytes"], raw.len());
    assert_eq!(marker["representation"], "js_json_stringify_v1");
    assert!(records
        .iter()
        .any(|r| r["kind"] == "error_result" && r["isError"] == true));
}

#[test]
fn keeps_the_unreturnable_body_and_the_distinct_failure() {
    let mut rig = Rig::start();
    let reply = rig.reply(json!("wrong shape for an object result"));
    assert_eq!(
        rig.send("semantic_tool.result", reply.clone())["status"],
        "delivered"
    );
    let records = rig.records();
    assert_eq!(records.len(), 2);
    let original = records
        .iter()
        .find(|r| r["disposition"] == "replaced")
        .unwrap();
    assert_eq!(
        STANDARD.decode(original["body"].as_str().unwrap()).unwrap(),
        serde_json::to_vec(&reply["result"]).unwrap()
    );
    assert!(records
        .iter()
        .any(|r| r["kind"] == "error_result" && r["disposition"] == "delivered"));
}
