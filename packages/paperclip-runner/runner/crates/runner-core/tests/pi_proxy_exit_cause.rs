// Fork (the silent Pi proxy exit): when the Pi proxy exits 1, the run's record named no cause (stderrTail ""). The proxy keeps
// its fatal line in its runtime directory (PAPERCLIP_PI_RUNTIME_DIR/proxy-exit.json); the Runner reads it into the
// provider_process_exited diagnostic. The real Runner executor runs the fake app server as a Pi provider that writes
// that file and exits 1 inside a turn, with nothing on stderr.
use std::fs;
use std::path::{Path, PathBuf};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor, DurableRunnerConfig, PolledEvent};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use serde_json::{json, Value};

fn temporary_directory() -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-runner-pi-proxy-exit-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create the test directory");
    directory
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
        max_runtime: std::time::Duration::from_secs(5),
        turn_scoped: false,
        controller_silence: paperclip_runner_core::durable::DEFAULT_CONTROLLER_SILENCE,
    }
}

fn command(id: &str, sequence: u64, command_type: &str, payload: Value) -> Command {
    Command {
        schema: format!("paperclip.prp.command.v{}", 1),
        command_id: id.to_owned(),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-12-17T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    }
}

/// The Pi RPC protocol version the Runner requires of a Pi provider.
const PI_RPC_PROTOCOL: u32 = 1;

fn pi_config(directory: &Path) -> CodexProviderConfig {
    // The Pi provider's own launch shape (as Paperclip sends it): its protocol version, an explicit provider/model
    // and the sandbox's own permissions; the fake app server stands in for the Pi proxy.
    serde_json::from_value(json!({
        "provider": "pi_rpc", "driver": "pi_rpc", "providerVersion": format!("pi-rpc-v{PI_RPC_PROTOCOL}"),
        "command": env!("CARGO_BIN_EXE_fake-codex-app-server"),
        "args": [
            "--state-file", directory.join("fake-state.json"),
            "--call-log", directory.join("calls.log"),
            "--pi-proxy-exit-fail",
        ],
        "cwd": directory, "model": "openai/fixture",
    }))
    .expect("a Pi provider config")
}

#[test]
fn a_pi_proxy_exit_names_its_fatal_line_in_the_exit_diagnostic() {
    let directory = temporary_directory();
    let runtime = directory.join("runtime");
    fs::create_dir_all(&runtime).unwrap();
    std::env::set_var("PAPERCLIP_PI_RUNTIME_DIR", &runtime);
    let mut executor =
        CodexCommandExecutor::with_runner_config(&directory, &durable_config(&directory));
    executor
        .execute(&command(
            "prepare",
            1,
            "run.prepare",
            json!({"provider": pi_config(&directory)}),
        ))
        .unwrap();
    executor
        .execute(&command("open", 2, "session.open", json!({})))
        .unwrap();
    executor
        .execute(&command(
            "turn",
            3,
            "turn.start",
            json!({"text": "Page the saved result."}),
        ))
        .unwrap();

    let mut exited: Option<PolledEvent> = None;
    let mut seen: Vec<String> = Vec::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while exited.is_none() && std::time::Instant::now() < deadline {
        let events = match executor.poll_events() {
            Ok(events) => events,
            Err(error) => {
                seen.push(format!("poll error: {error}"));
                break;
            }
        };
        executor.acknowledge_events(events.len()).unwrap();
        seen.extend(
            events
                .iter()
                .map(|event| format!("{} {}", event.event_type, event.payload)),
        );
        exited = events.into_iter().find(|event| {
            event.event_type == "harness.diagnostic"
                && event.payload["code"] == "provider_process_exited"
        });
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    let exited =
        exited.unwrap_or_else(|| panic!("no provider_process_exited diagnostic: {seen:#?}"));
    assert_eq!(exited.payload["exitCode"], 1, "{exited:?}");
    assert_eq!(exited.payload["providerExit"]["exitCode"], 1, "{exited:?}");
    assert!(
        exited.payload["providerExit"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("Pi facade output frame exceeded its 4 MiB frame limit"),
        "{exited:?}"
    );
    // Read once: a later exit does not repeat it.
    assert!(!runtime.join("proxy-exit.json").exists());
    assert!(runtime.join("proxy-exit.read.json").exists());
    drop(executor);
    fs::remove_dir_all(directory).unwrap();
}
