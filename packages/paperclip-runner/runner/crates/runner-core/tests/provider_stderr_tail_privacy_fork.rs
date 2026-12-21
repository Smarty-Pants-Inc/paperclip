//! Ours (fork-only): the provider_process_exited diagnostic saves no stderr
//! text, so no credential a provider echoes can reach the run event or the
//! saved provider state, whatever its shape: a configured secret of several
//! lines or of a few characters, the provider key passed outside the
//! configured-environment marker, a JWT, the agent identity key, an opaque
//! value no pattern names. Only counts and end-of-stream facts are saved. A
//! provider error (a provider that exits before it answers) names the counts,
//! never the text.
//! Its own test binary: it sets the environment.

use std::fs;
use std::path::{Path, PathBuf};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{
    Command, CommandExecutor, DurableRunnerConfig, DurableStateStore, PolledEvent,
};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use serde_json::{json, Value};

fn temporary_directory(label: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-runner-stderr-privacy-fork-{label}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create stderr-privacy test directory");
    directory
}

fn command(id: &str, sequence: u64, command_type: &str, payload: Value) -> Command {
    Command {
        schema: "paperclip.prp.command.v1".to_owned(),
        command_id: id.to_owned(),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-08-24T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    }
}

/// The fake app-server behind `script`; it exits after the turn starts.
fn provider_config(directory: &Path, script: &str) -> CodexProviderConfig {
    CodexProviderConfig {
        provider: "codex".to_owned(),
        driver: "codex_app_server".to_owned(),
        provider_version: "fake-1".to_owned(),
        command: PathBuf::from("/bin/sh"),
        args: vec![
            "-c".to_owned(),
            script.to_owned(),
            env!("CARGO_BIN_EXE_fake-codex-app-server").to_owned(),
            "--state-file".to_owned(),
            directory
                .join("fake-state.json")
                .to_string_lossy()
                .into_owned(),
            "--exit-after-turn-start".to_owned(),
        ],
        cwd: std::env::current_dir()
            .expect("resolve test cwd")
            .to_string_lossy()
            .into_owned(),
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

/// Returns the exit diagnostic (as JSON text) and the saved provider state file.
fn exit_diagnostic_and_saved_state(directory: &Path, script: &str) -> (String, String) {
    let mut executor = CodexCommandExecutor::new(directory);
    executor
        .execute(&command(
            "prepare",
            1,
            "run.prepare",
            json!({"provider": provider_config(directory, script),
                "completionContract": {"revision": "contract-1", "criterionIds": ["output"]}}),
        ))
        .unwrap();
    executor
        .execute(&command("open", 2, "session.open", json!({})))
        .unwrap();
    executor
        .execute(&command(
            "start",
            3,
            "turn.start",
            json!({"text": "Run the step."}),
        ))
        .unwrap();
    let mut events: Vec<PolledEvent> = Vec::new();
    for _ in 0..1000 {
        let batch = executor.poll_events().expect("poll the provider");
        let exited = batch
            .iter()
            .any(|event| event.payload["code"] == "provider_process_exited");
        if exited {
            // Left unacknowledged, so the diagnostic is still pending in the
            // saved provider state when it is read below.
            events.extend(batch);
            break;
        }
        executor.acknowledge_events(batch.len()).unwrap();
        events.extend(batch);
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    drop(executor);
    let tail = events
        .iter()
        .find(|event| event.payload["code"] == "provider_process_exited")
        .expect("the provider's exit is recorded")
        .payload
        .to_string();
    let saved = fs::read_to_string(directory.join("codex-provider-state.json"))
        .expect("the provider state is saved");
    (tail, saved)
}

fn durable_config(state_dir: PathBuf) -> DurableRunnerConfig {
    DurableRunnerConfig {
        connect_url: "ws://127.0.0.1:3000/api/runner/v1/connect/run_1".to_owned(),
        ca_bundle_path: None,
        state_dir,
        runner_instance_id: "runner_1".to_owned(),
        environment_lease_id: "environment_1".to_owned(),
        run_id: "run_1".to_owned(),
        normalized_session_id: "session_1".to_owned(),
        turn_id: "turn_1".to_owned(),
        item_id: "item_1".to_owned(),
        runner_version: "0.0.0".to_owned(),
        runner_digest: "sha256:test".to_owned(),
        acpx_launch_profile: None,
        opencode_launch_profile: None,
        cursor_cloud_launch_profile: None,
        max_outbox_bytes: 1 << 20,
        p0_reserve_bytes: 4096,
        max_frame_bytes: 65_536,
        reconnect_delay: std::time::Duration::from_millis(1),
        reconnect_grace: None,
        max_runtime: std::time::Duration::from_secs(1),
        turn_scoped: false,
        controller_silence: paperclip_runner_core::durable::DEFAULT_CONTROLLER_SILENCE,
    }
}

/// Every file under `directory`, as text, each prefixed by its path.
fn every_file(directory: &Path) -> String {
    let mut text = String::new();
    let mut pending = vec![directory.to_path_buf()];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(&path).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else if let Ok(bytes) = fs::read(&path) {
                text.push_str(&format!(
                    "{}\n{}\n",
                    path.display(),
                    String::from_utf8_lossy(&bytes)
                ));
            }
        }
    }
    text
}

/// A provider that writes `lines` on stderr, reads the runner's initialize
/// request and exits without answering it. Each command's outcome is kept as
/// the durable runner keeps it (runner.rs: a failed command's message in
/// fail_command, a result's events in enqueue_event, then save), in a real
/// DurableStateStore. Returns the runner's error, the reported events, and
/// every file the provider executor and the durable store saved.
fn provider_error_events_and_saved_state(
    directory: &Path,
    lines: &str,
) -> (String, String, String) {
    fs::write(directory.join("lines"), lines).unwrap();
    let script = format!(
        "cat '{}' >&2; read -r initialize; exit 1",
        directory.join("lines").display()
    );
    let durable_dir = directory.join("durable");
    let config = durable_config(durable_dir.clone());
    let store = DurableStateStore::new(&durable_dir).expect("create the durable store");
    let (mut state, _) = store.load_or_create(&config).expect("create durable state");
    fs::create_dir_all(directory.join("provider")).unwrap();
    let mut executor = CodexCommandExecutor::new(&directory.join("provider"));
    let mut errors = Vec::new();
    let mut events = Vec::new();
    for (id, sequence, kind, payload) in [
        (
            "prepare",
            1,
            "run.prepare",
            json!({"provider": provider_config(directory, &script),
            "completionContract": {"revision": "contract-1", "criterionIds": ["output"]}}),
        ),
        ("open", 2, "session.open", json!({})),
    ] {
        let command = command(id, sequence, kind, payload);
        state.begin_command(&command).expect("journal the command");
        match executor.execute(&command) {
            Ok(result) => {
                events.push(format!("{:?}", result.events));
                for (event_type, priority, payload) in result.events {
                    state
                        .enqueue_event(&config, event_type, priority, payload)
                        .expect("keep the event");
                }
                state
                    .complete_command(&command, result.result)
                    .expect("keep the result");
            }
            Err(error) => {
                errors.push(error.to_string());
                state
                    .fail_command(
                        &command,
                        json!({"code": "command_execution_failed", "message": error.to_string()}),
                    )
                    .expect("keep the failure");
            }
        }
        store.save(&state).expect("save the durable state");
    }
    if let Ok(batch) = executor.poll_events() {
        events.extend(batch.iter().map(|event| event.payload.to_string()));
    }
    drop(executor);
    let saved = every_file(&directory.join("provider")) + &every_file(&durable_dir);
    assert!(
        saved.contains("runner-state.json") && saved.contains("command_execution_failed"),
        "the durable state was saved with the failed command"
    );
    (errors.join("\n"), events.join("\n"), saved)
}

/// Every 6-byte window of `secret`, the last one included, found in `text`.
fn pieces_in(secret: &str, text: &str) -> Vec<String> {
    (0..=secret.len() - 6)
        .map(|start| &secret[start..start + 6])
        .filter(|piece| text.contains(piece))
        .map(str::to_owned)
        .collect()
}

#[test]
fn no_byte_of_a_secret_echoed_to_stderr_is_reported_or_saved() {
    // Secrets of letters G-Z only, so no 6-byte piece can occur by chance in
    // the hex ids and lower-case keys of an event or the saved state.
    let multiline = "QWRTXYZ\nMNPKLHG"; // a configured secret whose lines are short
    let short = "QZJ"; // a configured secret of three characters
    let provider_key = "PKRXZQWMTNVYHGLSJUKRXZQW"; // passed outside the marker
    let opaque = "GHJKLMNPQRSTUVWXYZGHJKLMNPQRSTUVWXYZGHJKLMNPQRSTUVWXYZGHJKLMNPQR";
    // Set before anything else in this binary runs or reads the environment.
    std::env::set_var(
        "PAPERCLIP_CONFIGURED_ENV_KEYS",
        r#"["CFG_MULTI","CFG_SHORT"]"#,
    );
    std::env::set_var("PAPERCLIP_SECRET_ENV_KEYS", r#"["CFG_MULTI","CFG_SHORT"]"#);
    std::env::set_var("CFG_MULTI", multiline);
    std::env::set_var("CFG_SHORT", short);
    std::env::set_var("PAPERCLIP_AI_PROVIDER_KEY", provider_key);
    let key_body = "MIIEvQIBQZXWVTRMKPGHJLNSUYQZXWVTRMKPGHJLNSUYQZXWVTRMKPGHJLNSUY";
    std::env::set_var(
        "PAPERCLIP_AGENT_PRIVATE_KEY",
        format!("-----BEGIN PRIVATE KEY-----\n{key_body}\n-----END PRIVATE KEY-----\n"),
    );
    let jwt =
        "eyJhbGciOiJIUzI1NiJ9.eyJQWRTXZYMNPKLHGVJQWRTXZYMNPKLHGVJ.QWRTXZYMNPKLHGVJQWRTXZYMNPKLHGVJ";
    let lines = [
        format!("[fixture] env CFG_MULTI={multiline}"), // two lines on stderr
        format!("[fixture] short={short} key={provider_key}"),
        format!("[fixture] token {jwt} identity {key_body}"),
        format!("{}{opaque} end", "o".repeat(480)),
    ];
    let directory = temporary_directory("echoes");
    // The lines reach the provider through a file, so the saved provider command
    // carries none. The first is read while the runner waits for the initialize
    // reply; the rest after the provider has answered turn/start, by polling.
    fs::write(directory.join("first.lines"), format!("{}\n", lines[0])).unwrap();
    fs::write(
        directory.join("rest.lines"),
        format!("{}\n", lines[1..].join("\n")),
    )
    .unwrap();
    let file = |name: &str| directory.join(name).display().to_string();
    let script = format!(
        "cat '{}' >&2; \"$0\" \"$@\"; cat '{}' >&2; sleep 1; exit 1",
        file("first.lines"),
        file("rest.lines")
    );
    let (exit, saved) = exit_diagnostic_and_saved_state(&directory, &script);
    let _ = fs::remove_dir_all(&directory);
    let mut leaks = Vec::new();
    for (name, secret) in [
        ("multi-line configured secret, line 1", "QWRTXYZ"),
        ("multi-line configured secret, line 2", "MNPKLHG"),
        ("short configured secret", "QZJ=QZJ"), // its echo with its neighbours
        ("provider key", provider_key),
        ("jwt", jwt),
        ("identity key", key_body),
        ("opaque value", opaque),
    ] {
        for (place, text) in [("run event", &exit), ("saved state", &saved)] {
            let pieces = if name == "short configured secret" {
                ["short=QZJ", "=QZJ "]
                    .iter()
                    .filter(|p| text.contains(**p))
                    .map(|p| p.to_string())
                    .collect()
            } else {
                pieces_in(secret, text)
            };
            if let Some(piece) = pieces.first() {
                leaks.push(format!("{name} in {place}: {piece:?}"));
            }
        }
    }
    assert!(
        leaks.is_empty(),
        "no byte of an echoed secret is reported or saved; leaked {leaks:?}"
    );
    // Every line was read (so the check above is not vacuous): five stderr lines.
    let value: serde_json::Value = serde_json::from_str(&exit).unwrap();
    assert_eq!(
        value["streams"]["stderrLines"], 5,
        "every echoed line was read and counted: {exit}"
    );
    assert!(
        saved.contains("provider_process_exited"),
        "the diagnostic is in the saved provider state"
    );

    // The same echoes from a provider that exits before it answers anything:
    // the runner's error said "process exited before responding" and, before
    // this change, carried the provider's stderr after it.
    let directory = temporary_directory("error");
    let (error, events, saved) =
        provider_error_events_and_saved_state(&directory, &format!("{}\n", lines.join("\n")));
    let _ = fs::remove_dir_all(&directory);
    let mut leaks = Vec::new();
    for (name, secret) in [
        ("multi-line configured secret, line 1", "QWRTXYZ"),
        ("multi-line configured secret, line 2", "MNPKLHG"),
        ("provider key", provider_key),
        ("jwt", jwt),
        ("identity key", key_body),
        ("opaque value", opaque),
    ] {
        for (place, text) in [
            ("error", &error),
            ("events", &events),
            ("saved state", &saved),
        ] {
            if let Some(piece) = pieces_in(secret, text).first() {
                leaks.push(format!("{name} in {place}: {piece:?}"));
            }
        }
    }
    for (place, text) in [
        ("error", &error),
        ("events", &events),
        ("saved state", &saved),
    ] {
        if text.contains("short=QZJ") || text.contains("stderrTail") {
            leaks.push(format!("stderr text in {place}"));
        }
    }
    assert!(
        leaks.is_empty(),
        "a provider error carries no byte of an echoed secret; leaked {leaks:?}; error: {error}"
    );
    assert!(
        error.contains("exited before responding") && error.contains("stderrLines=5"),
        "the error names the exit and the stderr counts: {error}"
    );
}
