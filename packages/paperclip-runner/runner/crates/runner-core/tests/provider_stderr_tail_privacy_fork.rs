//! Ours (fork-only): the provider_process_exited diagnostic's stderrTail caps
//! each stderr line at 512 bytes. A credential that straddles that cap must be
//! redacted from the complete line first, so no part of it is reported.
//! Its own test binary: it sets the agent identity key in the environment.

use std::fs;
use std::path::{Path, PathBuf};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor, PolledEvent};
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

fn stderr_tail_after_exit(directory: &Path, script: &str) -> String {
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
        executor.acknowledge_events(batch.len()).unwrap();
        let exited = batch
            .iter()
            .any(|event| event.payload["code"] == "provider_process_exited");
        events.extend(batch);
        if exited {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    drop(executor);
    events
        .iter()
        .find(|event| event.payload["code"] == "provider_process_exited")
        .expect("the provider's exit is recorded")
        .payload["stderrTail"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

#[test]
fn a_credential_straddling_the_line_cap_is_not_reported_even_in_part() {
    // The agent identity key: its body line is redacted wherever it appears.
    let key_body = format!("MIIEv{}", "QIBADANBgkqhkiG9w0BAQEFAASC".repeat(8));
    // Set before anything else in this binary runs or reads the environment.
    std::env::set_var(
        "PAPERCLIP_AGENT_PRIVATE_KEY",
        format!("-----BEGIN PRIVATE KEY-----\n{key_body}\n-----END PRIVATE KEY-----\n"),
    );
    // A JWT: header {"alg":"HS256"}, a long payload, a signature.
    let jwt = format!(
        "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOi{}.c2lnbmF0dXJlLXNpZ25hdHVyZS1zaWduYXR1cmU",
        "JwcmluY2lwYWwtMTIzNDU2Nzg5".repeat(10)
    );
    // Each secret starts before byte 512 of its line and ends after it.
    let jwt_line = format!("{} {jwt} end", "j".repeat(470));
    let key_line = format!("{} key {key_body} end", "k".repeat(470));
    assert!(jwt_line.find(&jwt).unwrap() < 512 && jwt_line.find(&jwt).unwrap() + jwt.len() > 512);
    assert!(
        key_line.find(&key_body).unwrap() < 512
            && key_line.find(&key_body).unwrap() + key_body.len() > 512
    );
    let directory = temporary_directory("straddle");
    // One line is read while the runner waits for a reply, the other during the turn.
    let script =
        format!("echo '{jwt_line}' >&2; \"$0\" \"$@\"; echo '{key_line}' >&2; sleep 1; exit 1");
    let tail = stderr_tail_after_exit(&directory, &script);
    let _ = fs::remove_dir_all(&directory);
    // Both lines arrived (so the check below is not vacuous)...
    assert!(
        tail.contains(&"j".repeat(470)) && tail.contains(&"k".repeat(470)),
        "both lines are in the diagnostic; stderrTail: {tail:?}"
    );
    // ...and no part of either secret did: not its start, not any later piece.
    let leaks = [("jwt", &jwt), ("identity key", &key_body)]
        .into_iter()
        .filter_map(|(name, secret)| {
            (0..secret.len().saturating_sub(12))
                .step_by(4)
                .map(|start| &secret[start..start + 12])
                .find(|piece| tail.contains(piece))
                .map(|piece| format!("{name}: {piece:?}"))
        })
        .collect::<Vec<_>>();
    assert!(
        leaks.is_empty(),
        "no piece of a credential is reported; leaked {leaks:?}"
    );
}
