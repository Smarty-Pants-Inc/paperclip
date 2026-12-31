//! Exercise the public provider executor against a real app-server process.
#![cfg(unix)]
use paperclip_runner_core::durable::{
    Command, CommandExecutor, DurableRunnerConfig, PolledEvent, DEFAULT_CONTROLLER_SILENCE,
    PROTOCOL_MIN_VERSION,
};
use paperclip_runner_core::provider_backend::{CodexCommandExecutor, CODEX_PROVIDER_STATE_FILE};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::Path,
    time::{Duration, Instant},
};

const SETTING: &str = "PAPERCLIP_RUN_EVENT_COALESCE_MS";

fn stream(directory: &Path) -> Vec<PolledEvent> {
    let config = DurableRunnerConfig {
        state_dir: directory.into(),
        connect_url: "ws://127.0.0.1:3000/runner".into(),
        ca_bundle_path: None,
        runner_instance_id: "runner-1".into(),
        environment_lease_id: "lease-1".into(),
        run_id: "run-1".into(),
        normalized_session_id: "session-1".into(),
        turn_id: "turn-1".into(),
        item_id: "item-1".into(),
        runner_version: "test-1".into(),
        runner_digest: format!("sha256:{}", "a".repeat(64)),
        acpx_launch_profile: None,
        opencode_launch_profile: None,
        cursor_cloud_launch_profile: None,
        max_outbox_bytes: 16 * 1024 * 1024,
        p0_reserve_bytes: 1024 * 1024,
        max_frame_bytes: 1024 * 1024,
        reconnect_delay: Duration::from_millis(1),
        reconnect_grace: None,
        max_runtime: Duration::from_secs(30),
        turn_scoped: false,
        controller_silence: DEFAULT_CONTROLLER_SILENCE,
    };
    let mut executor = CodexCommandExecutor::with_runner_config(directory, &config);
    let mut send = |controller_seq, kind: &str, payload| {
        executor
            .execute(&Command {
                schema: format!("paperclip.prp.command.v{PROTOCOL_MIN_VERSION}"),
                command_id: format!("command-{controller_seq}"),
                controller_seq,
                command_type: kind.into(),
                issued_at: "2026-12-20T00:00:00.000Z".into(),
                deadline_at: None,
                precondition: None,
                payload,
            })
            .unwrap();
    };
    send(
        1,
        "run.prepare",
        json!({
            "provider": { "provider":"codex", "driver":"codex_app_server", "providerVersion":"test",
                "command":env!("CARGO_BIN_EXE_fake-codex-app-server"),
                "args":["--state-file",directory.join("state.json"),"--call-log",directory.join("calls.log"),"--stream-twin"],
                "cwd":directory, "approvalPolicy":"never" },
            "completionContract":{"revision":"revision-1","criterionIds":["criterion-1"]}
        }),
    );
    send(2, "session.open", json!({}));
    send(3, "turn.start", json!({"text":"Test"}));
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut events = Vec::new();
    loop {
        assert!(Instant::now() < deadline, "no provider terminal");
        let batch = executor.poll_events().unwrap();
        if batch.is_empty() {
            std::thread::yield_now();
            continue;
        }
        // A handoff must be an exact prefix of the persisted queue, even
        // when the last fragment remains there for another poll.
        let saved: Value =
            serde_json::from_slice(&fs::read(directory.join(CODEX_PROVIDER_STATE_FILE)).unwrap())
                .unwrap();
        assert!(saved["pendingEvents"]
            .as_array()
            .unwrap()
            .starts_with(serde_json::to_value(&batch).unwrap().as_array().unwrap()));
        let terminal = batch
            .iter()
            .any(|event| event.event_type == "turn.completed");
        executor.acknowledge_events(batch.len()).unwrap();
        events.extend(batch);
        if terminal {
            break;
        }
    }
    executor.shutdown().unwrap();
    events
}

#[test]
fn coalescing_off_matches_base_event_stream_golden() {
    // Isolate the process setting from every other test and provider.
    if std::env::var_os("STREAM_FIXTURE_ARM").is_none() {
        for interval in ["0", "200"] {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "coalescing_off_matches_base_event_stream_golden",
                    "--nocapture",
                ])
                .env("STREAM_FIXTURE_ARM", interval)
                .env(SETTING, interval)
                .env("PAPERCLIP_TOOL_PROGRESS_INTERVAL_MS", "0")
                .status()
                .unwrap();
            assert!(status.success(), "stream fixture at {interval} ms");
        }
        return;
    }
    let directory = std::env::temp_dir().join(format!("provider-deltas-{}", uuid::Uuid::new_v4()));
    fs::create_dir(&directory).unwrap();
    let events = stream(&directory);
    let deltas: Vec<_> = events
        .iter()
        .filter(|event| event.event_type == "item.delta")
        .collect();
    let off = std::env::var(SETTING).unwrap() == "0";
    if off {
        assert_eq!(deltas.len(), 1204);
        // SHA-256 of all original serialized delta envelopes, including ids.
        let digest = Sha256::digest(serde_json::to_vec(&deltas).unwrap());
        assert_eq!(
            format!("{digest:x}"),
            "09a120c35e7b302a56b5f8f6fee145510cee02f26e07bce925808d2bda2b67a2"
        );
    } else {
        assert!(deltas.len() <= 120);
    }
    let item = |id: &str| {
        deltas
            .iter()
            .filter(|event| event.payload["itemId"] == id)
            .map(|event| event.payload["text"].as_str().unwrap())
            .collect::<String>()
    };
    assert_eq!(
        item("twin-reasoning"),
        (0..600)
            .map(|n| format!("reasoning part {n:04} / "))
            .collect::<String>()
    );
    assert_eq!(
        item("twin-progress"),
        (0..600).map(|n| format!("w{n} 再開\n")).collect::<String>()
    );
    assert_eq!(item("twin-secret").contains("ghijklmnopqrstu0123"), off);
    assert_eq!(
        events
            .iter()
            .filter(|e| e.event_type == "tool.execution.progressed")
            .count(),
        3
    );
    fs::remove_dir_all(directory).unwrap();
}
