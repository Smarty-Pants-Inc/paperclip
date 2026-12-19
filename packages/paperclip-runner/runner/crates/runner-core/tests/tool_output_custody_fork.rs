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

// Exercise both launch modes without mutating the environment of parallel tests.
fn opted_in() -> bool {
    const FLAG: &str = "PAPERCLIP_TOOL_OUTPUT_CUSTODY";
    if std::env::var(FLAG).as_deref() == Ok("1") {
        return true;
    }
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .arg("--exact")
        .arg(std::thread::current().name().unwrap())
        .env(FLAG, "1")
        .status()
        .unwrap();
    assert!(status.success());
    false
}

struct Rig {
    cwd: PathBuf,
    dir: PathBuf,
    config: DurableRunnerConfig,
    executor: CodexCommandExecutor,
    seq: u64,
    catalog: Value,
    inputs: Vec<Value>,
}

impl Rig {
    fn start() -> Self {
        Self::with_calls(1)
    }

    fn with_calls(count: usize) -> Self {
        let cwd = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("output-{}", uuid::Uuid::new_v4()));
        // Shared synthetic admission vector with the private receiver; each rig still has a unique directory.
        let session_id = "4452b353-8cb3-4072-95d2-5834009996a8".to_owned();
        let dir = cwd
            .join(".paperclip-runtime/paperclip-runner/sessions")
            .join(format!("{:x}", Sha256::digest(&session_id)))
            .join("runner");
        fs::create_dir_all(&dir).unwrap();
        let config = DurableRunnerConfig {
            connect_url: "ws://127.0.0.1:3000/runner".into(),
            ca_bundle_path: None,
            state_dir: dir.clone(),
            runner_instance_id: "runner-1".into(),
            environment_lease_id: "lease-1".into(),
            run_id: "e5305a40-730a-4531-9691-eb5b9d4fac25".to_owned(),
            normalized_session_id: session_id,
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
            cwd,
            dir,
            config,
            executor,
            seq: 0,
            catalog: Value::Null,
            inputs: vec![],
        };
        let tools = [AuthorizedTool {
            operation_id: "get_task_context".into(),
            version: 1,
            description: "Read task context.".into(),
            input_schema: json!({"type":"object"}),
            response_schema: json!({"type":"object"}),
        }];
        rig.catalog = json!({"schema":TOOL_SET_SCHEMA,"schemaVersion":1,"catalogDigest":authorized_tool_catalog_digest(&tools).unwrap(),"operations":tools});
        rig.send("run.prepare", json!({
            "provider": {"provider":"pi_rpc", "driver":"pi_rpc", "providerVersion":"pi-rpc-v1",
                "command":env!("CARGO_BIN_EXE_fake-codex-app-server"), "cwd":rig.cwd, "model":"fixture/model",
                "args":["--state-file",rig.dir.join("thread.json"),"--call-log",rig.dir.join("calls.log"),"--durable-turn-ids","--tool-burst-count",count.to_string()]},
            "authorizedTools":rig.catalog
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
                self.inputs.push(semantic.clone());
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

    fn output_dir(&self) -> PathBuf {
        self.cwd
            .join(".paperclip-runtime/paperclip-runner/tool-outputs-v1")
            .join(format!(
                "{:x}",
                Sha256::digest(&self.config.normalized_session_id)
            ))
            .join(&self.config.run_id)
    }

    fn manifest(&self) -> Vec<Value> {
        fs::read_to_string(self.output_dir().join("manifest-runner.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn records(&self) -> Vec<Value> {
        let path = self.output_dir().join("pending");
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
        fs::remove_dir_all(&self.cwd).unwrap();
    }
}

#[test]
fn matches_the_api_redactors_semantic_input_fingerprints() {
    let vectors: Vec<Value> =
        serde_json::from_str(include_str!("tool_output_redaction_vectors.json")).unwrap();
    for vector in vectors {
        assert_eq!(
            paperclip_runner_core::provider_bridge::semantic_value_digest(&vector["semantic_tool"]),
            format!("sha256:{}", vector["inputEventSha256"].as_str().unwrap())
        );
    }
}

#[test]
fn preserves_a_late_large_result_once_across_restart_and_lost_ack() {
    if !opted_in() {
        return;
    }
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
    let ledger = rig.manifest();
    assert_eq!(
        ledger.len(),
        2,
        "one intent and one completion even after replay"
    );
    assert_eq!(ledger[0]["state"], "staging");
    assert_eq!(ledger[1]["state"], "staged");
    assert!(uuid::Uuid::parse_str(ledger[0]["intentId"].as_str().unwrap()).is_ok());
    assert_eq!(ledger[0]["intentId"], ledger[1]["intentId"]);
    assert_eq!(ledger[0]["bodySha256"], record["sha256"]);
    assert_eq!(ledger[0]["bodyBytes"], record["bytes"]);
    assert_eq!(
        ledger[0]["fileName"],
        "f7d594c338891f1c1a2b0a6fb29a2a9cc0b3b89f5f6a1a1c113c1f5fd77269a7.bridge_result.json"
    );
    assert_eq!(
        ledger[0]["identity"]["sourceEventId"],
        reply["sourceEventId"]
    );
    let staged = fs::read(
        rig.output_dir()
            .join("pending")
            .join(ledger[0]["fileName"].as_str().unwrap()),
    )
    .unwrap();
    assert_eq!(
        ledger[1]["archivedJsonSha256"],
        format!("{:x}", Sha256::digest(&staged))
    );
    assert_eq!(ledger[1]["archivedJsonBytes"], staged.len());
    assert!(!serde_json::to_string(&ledger)
        .unwrap()
        .contains("\"body\":"));
    assert_eq!(record["schema"], "trace.tool-output.v1");
    assert_eq!(record["sourceEventId"], reply["sourceEventId"]);
    let digest = paperclip_runner_core::provider_bridge::semantic_value_digest(&rig.inputs[0]);
    assert_eq!(
        record["inputEventSha256"],
        digest.strip_prefix("sha256:").unwrap()
    );
    assert_eq!(ledger[0]["inputEventSha256"], record["inputEventSha256"]);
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
fn an_interrupted_publication_must_be_repaired_before_duplicate_success() {
    if !opted_in() {
        return;
    }
    for detached in [true, false] {
        let mut rig = Rig::start();
        let reply = rig.reply(json!({"text":"kept".repeat(1024)}));
        if detached {
            rig.send("turn.interrupt", json!({"reason":"stop"}));
        }
        // Occupy only this fixture's 32 publication slots. This leaves a real
        // persisted completion and its staging intent but no final JSON file.
        let pending = rig.output_dir().join("pending");
        let mut dirs = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dirs.mode(0o700);
        }
        dirs.recursive(true).create(&pending).unwrap();
        let slot = |i| pending.join(format!(".runner-state.json.{}.{i}.tmp", std::process::id()));
        for i in 0..32 {
            fs::write(slot(i), b"occupied").unwrap();
        }
        let failure = rig
            .try_send("semantic_tool.result", reply.clone())
            .unwrap_err();
        assert_eq!(
            failure.classification(),
            Some("tool_output_custody_write_failed")
        );
        // The live process knows which side of the transport write it reached.
        assert_eq!(
            failure.tool_output(),
            Some((
                "bridge_result",
                if detached {
                    "settled_after_turn"
                } else {
                    "delivered"
                }
            ))
        );
        let original = rig.manifest();
        assert_eq!(original.len(), 1);
        assert_eq!(original[0]["state"], "staging");
        let path = pending.join(original[0]["fileName"].as_str().unwrap());
        assert!(!path.exists());
        for i in 0..32 {
            fs::remove_file(slot(i)).unwrap();
        }
        let before = fs::read_to_string(rig.dir.join("calls.log")).unwrap();
        rig.executor = CodexCommandExecutor::with_runner_config(&rig.dir, &rig.config);
        for _ in 0..2 {
            assert_eq!(
                rig.send("semantic_tool.result", reply.clone())["status"],
                "duplicate"
            );
            let ledger = rig.manifest();
            assert_eq!(ledger.len(), 2, "duplicate success bypassed publication");
            assert_eq!(ledger[1]["intentId"], original[0]["intentId"]);
            assert_eq!(ledger[1]["state"], "staged");
            let bytes = fs::read(&path).unwrap();
            assert_eq!(
                ledger[1]["archivedJsonSha256"],
                format!("{:x}", Sha256::digest(&bytes))
            );
            let record: Value = serde_json::from_slice(&bytes).unwrap();
            // After process loss, the durable cut proves detachment, not a send.
            assert_eq!(
                record["disposition"],
                if detached {
                    "settled_after_turn"
                } else {
                    "orphan"
                }
            );
            assert_eq!(
                record["body"],
                STANDARD.encode(serde_json::to_vec(&reply["result"]).unwrap())
            );
        }
        let calls = fs::read_to_string(rig.dir.join("calls.log")).unwrap();
        assert_eq!(calls.lines().filter(|s| *s == "turn/start").count(), 1);
        let deliveries = |s: &str| {
            s.lines()
                .filter(|l| l.contains("tool-burst-") && l.contains("success=true"))
                .count()
        };
        assert_eq!(deliveries(&before), usize::from(!detached));
        assert_eq!(deliveries(&calls), deliveries(&before));
    }
}

#[test]
fn a_conflicting_scoped_slot_keeps_both_files_and_reports_only_the_code() {
    if !opted_in() {
        return;
    }
    let mut rig = Rig::start();
    let reply = rig.reply(json!({"body":"private-output".repeat(1800)}));
    let id = reply["callId"].as_str().unwrap();
    let source = reply["sourceEventId"].as_str().unwrap();
    let scope = format!(
        "sha256:{:x}",
        Sha256::digest(format!("{}\0{source}", rig.config.run_id))
    );
    let store = rig.dir.join("tool-result-bodies");
    let mut builder = fs::DirBuilder::new();
    let mut options = fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
        builder.mode(0o700);
        options.mode(0o600);
    }
    builder.recursive(true).create(&store).unwrap();
    let first = store.join(format!("{:x}.json", Sha256::digest(id)));
    let second = store.join(format!(
        "{:x}.json",
        Sha256::digest(format!("{id}\0{scope}"))
    ));
    for (path, body) in [(&first, "first"), (&second, "second")] {
        use std::io::Write;
        options
            .write(true)
            .create_new(true)
            .open(path)
            .unwrap()
            .write_all(body.as_bytes())
            .unwrap();
    }
    assert_eq!(
        rig.send("semantic_tool.result", reply.clone())["status"],
        "delivered"
    );
    assert_eq!(
        rig.send("semantic_tool.result", reply)["status"],
        "duplicate"
    );
    assert_eq!(fs::read_to_string(first).unwrap(), "first");
    assert_eq!(fs::read_to_string(second).unwrap(), "second");
    assert_eq!(fs::read_dir(store).unwrap().count(), 2);
    let events = rig.executor.retained_events().unwrap();
    let conflicts = events
        .iter()
        .filter(|event| {
            event.event_type == "harness.diagnostic"
                && event.payload["code"] == "stored_result_scope_conflict"
        })
        .collect::<Vec<_>>();
    assert_eq!(conflicts.len(), 1);
    assert_eq!(
        conflicts[0].payload,
        json!({"code":"stored_result_scope_conflict","severity":"warning"})
    );
}

#[test]
fn link_without_staged_is_completed_with_the_same_bytes_and_no_new_delivery() {
    if !opted_in() {
        return;
    }
    let mut rig = Rig::start();
    let reply = rig.reply(json!({"ok":true}));
    assert_eq!(
        rig.send("semantic_tool.result", reply.clone())["status"],
        "delivered"
    );
    let before = rig.manifest();
    let file = rig
        .output_dir()
        .join("pending")
        .join(before[0]["fileName"].as_str().unwrap());
    let bytes = fs::read(&file).unwrap();
    // Restore the exact post-link/pre-append cut in this private fixture.
    let log = rig.output_dir().join("manifest-runner.jsonl");
    fs::rename(&log, rig.cwd.join("complete-manifest")).unwrap();
    let mut options = fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    use std::io::Write;
    writeln!(
        options.write(true).create_new(true).open(&log).unwrap(),
        "{}",
        before[0]
    )
    .unwrap();
    rig.executor = CodexCommandExecutor::with_runner_config(&rig.dir, &rig.config);
    assert_eq!(
        rig.send("semantic_tool.result", reply.clone())["status"],
        "duplicate"
    );
    assert_eq!(rig.manifest(), before);
    assert_eq!(fs::read(file).unwrap(), bytes);
    // A restored checkpoint with the whole spool absent is not publication proof.
    fs::rename(rig.output_dir(), rig.cwd.join("prior-spool")).unwrap();
    let err = rig.try_send("semantic_tool.result", reply).unwrap_err();
    assert_eq!(err.tool_output(), Some(("inline_result", "orphan")));
    let calls = fs::read_to_string(rig.dir.join("calls.log")).unwrap();
    assert_eq!(
        calls
            .lines()
            .filter(|l| l.contains("tool-burst-") && l.contains("success=true"))
            .count(),
        1
    );
}

#[test]
fn distinct_admissions_keep_identical_bytes_and_inline_results() {
    if !opted_in() {
        return;
    }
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
    if !opted_in() {
        return;
    }
    let mut rig = Rig::start();
    let reply = rig.reply(json!({"ok":true,"private":"do-not-log"}));
    let path = rig.output_dir();
    let mut dirs = fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        dirs.mode(0o700);
    }
    dirs.recursive(true).create(&path).unwrap();
    fs::write(path.join("pending"), b"not a directory").unwrap();
    let error = rig.try_send("semantic_tool.result", reply).unwrap_err();
    let ledger = rig.manifest();
    assert_eq!(ledger.len(), 1, "failed stage leaves a discoverable intent");
    assert_eq!(ledger[0]["state"], "staging");
    assert!(error.to_string().contains("tool_output_custody"));
    assert!(!error.to_string().contains("do-not-log"));
    let saved: Value =
        serde_json::from_slice(&fs::read(rig.dir.join("codex-provider-state.json")).unwrap())
            .unwrap();
    assert_eq!(saved["toolBridge"]["pending"].as_object().unwrap().len(), 1);
    assert_eq!(
        error.classification(),
        Some("tool_output_custody_write_failed")
    );
    let events = rig.executor.retained_events().unwrap();
    let failures = events
        .iter()
        .filter(|event| event.event_type == "turn.failed")
        .collect::<Vec<_>>();
    assert_eq!(failures.len(), 1);
    assert_eq!(
        failures[0].payload["error"]["code"],
        "tool_output_custody_write_failed"
    );
    assert!(!events
        .iter()
        .any(|event| event.event_type == "semantic_tool.result"));
    // This process peer still has an active turn on disk. Removing the stale
    // expiry write must never turn that into proof the provider is idle.
    rig.config.run_id = uuid::Uuid::new_v4().to_string();
    rig.executor = CodexCommandExecutor::with_runner_config(&rig.dir, &rig.config);
    let error = rig
        .try_send("run.attach", json!({"authorizedTools":rig.catalog}))
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("prepared provider checkpoint resumed unexpected active work"),
        "{error}"
    );
}

#[test]
fn replay_after_link_of_the_original_marker_completes_its_specific_intent() {
    if !opted_in() {
        return;
    }
    let mut rig = Rig::start();
    let mut reply =
        rig.reply(json!({"error":{"code":"semantic_tool_result_too_large","retryable":false}}));
    reply["isError"] = json!(true);
    reply["originalNotReturned"] = json!({"bytes":700000,"sha256":"a".repeat(64)});
    rig.send("turn.interrupt", json!({"reason":"stop"}));
    let state = rig.dir.join("codex-provider-state.json");
    fs::copy(&state, rig.cwd.join("pre-result")).unwrap();
    assert_eq!(
        rig.send("semantic_tool.result", reply.clone())["status"],
        "settled_after_turn"
    );
    let rows = rig.manifest();
    assert_eq!(rows[0]["identity"]["kind"], "original_not_returned");
    let pending = rig.output_dir().join("pending");
    // Snapshot just the first link, before staged and before the provider checkpoint.
    fs::rename(&state, rig.cwd.join("post-result")).unwrap();
    fs::copy(rig.cwd.join("pre-result"), &state).unwrap();
    fs::rename(
        pending.join(rows[2]["fileName"].as_str().unwrap()),
        rig.cwd.join("post-marker"),
    )
    .unwrap();
    let log = rig.output_dir().join("manifest-runner.jsonl");
    fs::rename(&log, rig.cwd.join("complete-manifest")).unwrap();
    let mut options = fs::OpenOptions::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    use std::io::Write;
    writeln!(
        options.write(true).create_new(true).open(&log).unwrap(),
        "{}",
        rows[0]
    )
    .unwrap();
    rig.executor = CodexCommandExecutor::with_runner_config(&rig.dir, &rig.config);
    assert_eq!(
        rig.send("semantic_tool.result", reply.clone())["status"],
        "settled_after_turn"
    );
    assert_eq!(
        rig.send("semantic_tool.result", reply)["status"],
        "duplicate"
    );
    let repaired = rig.manifest();
    assert_eq!(repaired.len(), 4);
    assert_eq!(&repaired[..2], &rows[..2]);
}

#[test]
fn bounded_controller_error_carries_only_the_originals_fingerprint() {
    if !opted_in() {
        return;
    }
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
    if !opted_in() {
        return;
    }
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

#[test]
fn transport_failure_leaves_only_the_undelivered_record() {
    if !opted_in() {
        return;
    }
    let mut rig = Rig::start();
    let reply = rig.reply(json!({"text":"result whose rpc will disappear"}));
    rig.executor.shutdown().unwrap();
    rig.executor = CodexCommandExecutor::with_runner_config(&rig.dir, &rig.config);
    let failure = rig.try_send("semantic_tool.result", reply).unwrap_err();
    assert!(
        failure.to_string().contains("pending JSON-RPC request"),
        "{failure}"
    );
    let records = rig.records();
    assert_eq!(
        records.len(),
        1,
        "no extra temporary result marked delivered"
    );
    assert_eq!(records[0]["disposition"], "undelivered");
}

#[test]
fn refused_attachment_does_not_expire_a_late_reply() {
    if !opted_in() {
        return;
    }
    let mut rig = Rig::start();
    let reply = rig.reply(json!({"text":"late result"}));
    rig.send("turn.stop", json!({}));
    let mut bad = rig.catalog.clone();
    bad["catalogDigest"] = json!(format!("sha256:{}", "0".repeat(64)));
    let error = rig
        .try_send("run.attach", json!({"authorizedTools":bad}))
        .unwrap_err();
    assert!(error.to_string().contains("catalog digest"), "{error}");
    assert!(
        rig.records().is_empty(),
        "a rejected attach cannot commit an expiry"
    );
    assert_eq!(
        rig.send("semantic_tool.result", reply)["status"],
        "settled_after_turn"
    );
    assert_eq!(rig.records().len(), 1);
}

fn interrupt_and_stop(rig: &mut Rig) {
    rig.send("turn.interrupt", json!({"reason":"stop"}));
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let events = rig.executor.poll_events().unwrap();
        rig.executor.acknowledge_events(events.len()).unwrap();
        if events
            .iter()
            .any(|e| matches!(e.event_type.as_str(), "turn.interrupted" | "turn.cancelled"))
        {
            break;
        }
        assert!(Instant::now() < deadline, "no interrupt terminal");
        std::thread::yield_now();
    }
    rig.send("turn.stop", json!({}));
}

#[test]
fn next_attach_does_not_write_a_synthetic_body_into_the_failed_run() {
    if !opted_in() {
        return;
    }
    for fail_next in [false, true] {
        let mut rig = Rig::start();
        let reply = rig.reply(json!({"text":"known old outcome"}));
        interrupt_and_stop(&mut rig);
        let old = rig.output_dir();
        let mut dirs = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            dirs.mode(0o700);
        }
        dirs.create(&old).unwrap();
        fs::write(old.join("pending"), b"old failure").unwrap();
        let failed = rig.try_send("semantic_tool.result", reply).unwrap_err();
        assert_eq!(
            failed.classification(),
            Some("tool_output_custody_write_failed")
        );
        let prior = rig.manifest();
        rig.config.run_id = uuid::Uuid::new_v4().to_string();
        rig.executor = CodexCommandExecutor::with_runner_config(&rig.dir, &rig.config);
        let attached = rig.send("run.attach", json!({"authorizedTools":rig.catalog}));
        let calls = fs::read_to_string(rig.dir.join("calls.log")).unwrap();
        assert_eq!(calls.lines().filter(|m| *m == "thread/start").count(), 1);
        assert_eq!(calls.lines().filter(|m| *m == "thread/resume").count(), 1);
        assert_eq!(
            attached["expiredAfterHold"][0]["disposition"],
            "expired_after_hold"
        );
        assert_eq!(
            attached["expiredAfterHold"][0]["runId"],
            prior[0]["identity"]["runId"]
        );
        assert!(attached["expiredAfterHold"][0].get("body").is_none());
        assert_eq!(fs::read(old.join("pending")).unwrap(), b"old failure");
        assert_eq!(
            fs::read_to_string(old.join("manifest-runner.jsonl"))
                .unwrap()
                .lines()
                .count(),
            prior.len()
        );
        assert!(rig.records().is_empty());
        rig.send("turn.start", json!({"text":"Use the same thread."}));
        let next = rig.reply(json!({"text":"new outcome"}));
        if fail_next {
            dirs.create(rig.output_dir()).unwrap();
            fs::write(rig.output_dir().join("pending"), b"new failure").unwrap();
            assert_eq!(
                rig.try_send("semantic_tool.result", next)
                    .unwrap_err()
                    .classification(),
                Some("tool_output_custody_write_failed")
            );
        } else {
            assert_eq!(
                rig.send("semantic_tool.result", next)["status"],
                "delivered"
            );
            assert_eq!(rig.records()[0]["runId"], rig.config.run_id);
        }
    }
}

#[test]
fn successful_attach_expires_only_the_old_admission() {
    if !opted_in() {
        return;
    }
    let mut rig = Rig::start();
    let reply = rig.reply(json!({"text":"old result"}));
    interrupt_and_stop(&mut rig);
    rig.send("run.attach", json!({"authorizedTools":rig.catalog}));
    let old = rig.records();
    assert_eq!(old.len(), 1);
    assert_eq!(old[0]["disposition"], "undelivered");
    assert_eq!(old[0]["sourceEventId"], reply["sourceEventId"]);
    assert_eq!(old[0]["runId"], rig.config.run_id);
    rig.config.run_id = uuid::Uuid::new_v4().to_string();
    rig.executor.rotate_authority(&rig.config);
    assert!(rig.records().is_empty());
    rig.send("turn.start", json!({"text":"Read the next task."}));
    let fresh = rig.reply(json!({"text":"fresh result"}));
    assert_eq!(fresh["callId"], reply["callId"]);
    assert!(rig.try_send("semantic_tool.result", reply).is_err());
    assert!(rig.records().is_empty());
    rig.send("semantic_tool.result", fresh);
    assert_eq!(rig.records()[0]["runId"], rig.config.run_id);
}

#[test]
fn refuses_the_wrong_origin_and_preserves_conflicting_bytes() {
    if !opted_in() {
        return;
    }
    let mut rig = Rig::start();
    let mut reply = rig.reply(json!({"text":"first"}));
    let mut forged = reply.clone();
    forged["sourceEventId"] = json!("event_executor_wrong");
    assert!(rig.try_send("semantic_tool.result", forged).is_err());
    assert!(rig.records().is_empty());
    rig.send("semantic_tool.result", reply.clone());
    let first = rig.records().pop().unwrap();
    reply["result"] = json!({"text":"different"});
    assert!(rig.try_send("semantic_tool.result", reply.clone()).is_err());
    assert!(rig.try_send("semantic_tool.result", reply).is_err());
    let records = rig.records();
    assert!(records.contains(&first));
    assert_eq!(records.len(), 2, "preserve exactly one conflicting record");
    assert_eq!(
        rig.manifest().len(),
        4,
        "a second delivery of the same conflict adds no new intent"
    );
}

#[test]
fn ordinary_launch_stages_nothing() {
    let mut rig = Rig::start();
    let reply = rig.reply(json!({"text":"default-off canary"}));
    assert_eq!(
        rig.send("semantic_tool.result", reply)["status"],
        "delivered"
    );
    assert!(!rig.dir.join("tool-outputs-v1").exists());
    assert!(!rig.dir.parent().unwrap().join("tool-outputs-v1").exists());
    assert!(!rig.output_dir().exists());
}

#[test]
fn pre_mask_record_is_not_in_the_runner_backup_tree() {
    if !opted_in() {
        return;
    }
    let mut rig = Rig::start();
    let reply = rig.reply(json!({"text":"capture location canary"}));
    rig.send("semantic_tool.result", reply);
    assert!(!rig.dir.join("tool-outputs-v1").exists());
    let old_session = rig.dir.parent().unwrap();
    rig.executor.shutdown().unwrap();
    fs::rename(old_session, rig.cwd.join("restarted-session")).unwrap();
    assert_eq!(rig.records().len(), 1);
}
