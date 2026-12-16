//! Ours (fork-only): the provider_process_exited diagnostic's stderrTail never
//! reports part of a secret, in the run event or in the saved provider state.
//! A known credential is redacted from the complete line; a line still over
//! the per-line bound is withheld whole, so an opaque value the runner cannot
//! recognise is never cut into a fragment. A configured secret value passed to
//! the provider is masked on the original line, before any pattern can split it.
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

/// Returns the exit diagnostic's stderrTail and the saved provider state file.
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
        .payload["stderrTail"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let saved = fs::read_to_string(directory.join("codex-provider-state.json"))
        .expect("the provider state is saved");
    (tail, saved)
}

/// Every 12-byte window of `secret`, the last one included, found in `text`.
fn pieces_in(secret: &str, text: &str) -> Vec<String> {
    (0..=secret.len() - 12)
        .map(|start| &secret[start..start + 12])
        .filter(|piece| text.contains(piece))
        .map(str::to_owned)
        .collect()
}

#[test]
fn no_piece_of_a_secret_is_reported_or_saved() {
    // The agent identity key: its body line is redacted wherever it appears.
    let key_body = format!("MIIEv{}", "QIBADANBgkqhkiG9w0BAQEFAASC".repeat(8));
    // Set before anything else in this binary runs or reads the environment.
    std::env::set_var(
        "PAPERCLIP_AGENT_PRIVATE_KEY",
        format!("-----BEGIN PRIVATE KEY-----\n{key_body}\n-----END PRIVATE KEY-----\n"),
    );
    // Two configured secret values passed to the provider, as the controller
    // projects them: a short opaque one, and one a password pattern would end
    // at its comma.
    let configured_token = "Hn5Tq8Wz2LcRv7Yb3Kp9";
    let configured_password = "Zq4Lm8Rt,Wx2Pk7Vn9Hs3";
    std::env::set_var(
        "PAPERCLIP_CONFIGURED_ENV_KEYS",
        r#"["CFG_API_TOKEN","CFG_DB_PASSWORD"]"#,
    );
    std::env::set_var(
        "PAPERCLIP_SECRET_ENV_KEYS",
        r#"["CFG_API_TOKEN","CFG_DB_PASSWORD"]"#,
    );
    std::env::set_var("CFG_API_TOKEN", configured_token);
    std::env::set_var("CFG_DB_PASSWORD", configured_password);
    let token_line = format!("[fixture] provider echo {configured_token} end");
    let password_line = format!("[fixture] password={configured_password} end");
    // A JWT: header {"alg":"HS256"}, a long payload, a signature.
    let jwt = format!(
        "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOi{}.c2lnbmF0dXJlLXNpZ25hdHVyZS1zaWduYXR1cmU",
        "JwcmluY2lwYWwtMTIzNDU2Nzg5".repeat(10)
    );
    // An opaque 64-byte configured value: no pattern names it, so only an
    // exact whole-value mask (the server's) can remove it.
    let opaque = "q7Rv2mXk9TzL4wPa8NcY3hJd6FsB1uGe5KoQ0iVyZtWnMrHxEbCjSlDgUfApIqOw";
    assert_eq!(opaque.len(), 64);
    // Each secret starts before byte 512 of its line and ends after it.
    let jwt_line = format!("{} {jwt} end", "j".repeat(470));
    let key_line = format!("{} key {key_body} end", "k".repeat(470));
    let opaque_line = format!("{}{opaque} end", "o".repeat(480));
    for (line, secret) in [
        (&jwt_line, &jwt),
        (&key_line, &key_body),
        (&opaque_line, &opaque.to_owned()),
    ] {
        let at = line.find(secret.as_str()).unwrap();
        assert!(
            at < 512 && at + secret.len() > 512,
            "the secret straddles byte 512"
        );
    }
    let directory = temporary_directory("straddle");
    // The lines live in files, so the provider command saved in the state
    // carries no secret. Readers by construction: the JWT line is written
    // before the provider starts, so the runner takes it while it waits for
    // the initialize reply, and so is the configured token line. The others
    // are written only after the provider has answered turn/start and
    // returned, so the turn's polling takes them.
    for (name, line) in [
        ("jwt.line", &jwt_line),
        ("key.line", &key_line),
        ("opaque.line", &opaque_line),
        ("token.line", &token_line),
        ("password.line", &password_line),
    ] {
        fs::write(directory.join(name), format!("{line}\n")).unwrap();
    }
    let file = |name: &str| directory.join(name).display().to_string();
    let script = format!(
        "cat '{}' '{}' >&2; \"$0\" \"$@\"; cat '{}' '{}' '{}' >&2; sleep 1; exit 1",
        file("jwt.line"),
        file("token.line"),
        file("key.line"),
        file("opaque.line"),
        file("password.line")
    );
    let (tail, saved) = exit_diagnostic_and_saved_state(&directory, &script);
    let _ = fs::remove_dir_all(&directory);
    let mut leaks = Vec::new();
    for (name, secret) in [
        ("jwt", jwt.as_str()),
        ("identity key", key_body.as_str()),
        ("opaque value", opaque),
        ("configured token", configured_token),
        ("configured password", configured_password),
    ] {
        for (place, text) in [("run event", &tail), ("saved state", &saved)] {
            if let Some(piece) = pieces_in(secret, text).first() {
                leaks.push(format!("{name} in {place}: {piece:?}"));
            }
        }
    }
    assert!(
        leaks.is_empty(),
        "no piece of a secret is reported or saved; leaked {leaks:?}"
    );
    // Every line arrived (so the check above is not vacuous): the known
    // credentials and both configured values masked inside whole lines, the
    // opaque line withheld.
    assert!(
        tail.contains(&format!("{} [REDACTED] end", "j".repeat(470)))
            && tail.contains(&format!("{} key [REDACTED] end", "k".repeat(470)))
            && tail.contains(&format!(
                "[stderr line of {} bytes withheld]",
                opaque_line.len()
            ))
            && tail.contains("[fixture] provider echo [REDACTED] end")
            && tail.contains("[fixture] password=[REDACTED] end"),
        "every line is in the diagnostic; stderrTail: {tail:?}"
    );
    assert!(
        saved.contains("provider_process_exited") && saved.contains("bytes withheld]"),
        "the diagnostic is in the saved provider state"
    );
}
