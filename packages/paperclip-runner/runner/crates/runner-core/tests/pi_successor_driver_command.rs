// Fork: a kept Pi conversation can move to a successor provider pack, whose driver has its own path. A fresh run's
// cold run.attach names that driver, and runnerd starts it on the same thread. Every other change of the durable
// profile stays refused, and a provider that runs is never moved.
// The real Runner executor starts each pack's driver as a process; the fake app server stands in for Pi behind it.
#![cfg(unix)]
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use paperclip_runner_core::durable::{
    Command, CommandExecution, CommandExecutor, DurableRunnerConfig, DurableRunnerError,
    DEFAULT_CONTROLLER_SILENCE,
};
use paperclip_runner_core::native_provider_backend::NativeProviderCommandExecutor;
use serde_json::{json, Value};

const REFUSED: &str = "run.attach cannot change the durable Codex provider profile";

struct Conversation {
    directory: PathBuf,
}

impl Conversation {
    fn new(label: &str) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "paperclip-runner-pi-driver-command-{label}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(directory.join("other-workspace")).unwrap();
        let conversation = Self { directory };
        conversation.install_driver("a");
        conversation.install_driver("b");
        conversation
    }

    /// One pack's driver: it writes its own name down, then speaks the provider protocol.
    fn install_driver(&self, pack: &str) {
        let driver = self.driver(pack);
        fs::write(
            &driver,
            format!(
                "#!/bin/sh\necho {pack} >> '{directory}/drivers.log'\nexec '{provider}' --state-file '{directory}/provider.json' --call-log '{directory}/calls.log' --durable-turn-ids\n",
                directory = self.directory.display(),
                provider = env!("CARGO_BIN_EXE_fake-codex-app-server"),
            ),
        )
        .unwrap();
        fs::set_permissions(&driver, fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn driver(&self, pack: &str) -> PathBuf {
        self.directory.join(format!("driver-{pack}"))
    }

    fn profile(&self, command: &Path) -> Value {
        json!({
            "kind": "pi_rpc", "provider": "pi_rpc", "driver": "pi_rpc", "providerVersion": "pi-rpc-v1",
            "command": command, "args": [], "cwd": self.directory, "model": "example/first",
            "instructions": "Run one.", "approvalPolicy": "never", "conversationMode": "task",
        })
    }

    fn runner(&self, run: &str) -> NativeProviderCommandExecutor {
        NativeProviderCommandExecutor::with_runner_config(
            &self.directory,
            &DurableRunnerConfig {
                connect_url: "ws://127.0.0.1:3000/runner".to_owned(),
                ca_bundle_path: None,
                state_dir: self.directory.clone(),
                runner_instance_id: "runner-1".to_owned(),
                environment_lease_id: "lease-1".to_owned(),
                run_id: run.to_owned(),
                normalized_session_id: "session-1".to_owned(),
                turn_id: format!("turn-{run}"),
                item_id: format!("item-{run}"),
                runner_version: "test-1".to_owned(),
                runner_digest: format!("sha256:{}", "a".repeat(64)),
                acpx_launch_profile: None,
                opencode_launch_profile: None,
                cursor_cloud_launch_profile: None,
                max_outbox_bytes: 16 * 1024 * 1024,
                p0_reserve_bytes: 1024 * 1024,
                max_frame_bytes: 1024 * 1024,
                reconnect_delay: Duration::from_millis(1),
                reconnect_grace: None,
                max_runtime: Duration::from_secs(60),
                turn_scoped: false,
                controller_silence: DEFAULT_CONTROLLER_SILENCE,
            },
        )
    }

    /// The conversation's first run, on pack A, through its completed turn. Its provider still runs.
    fn born_on_pack_a(&self) -> NativeProviderCommandExecutor {
        let mut runner = self.runner("run-1");
        let provider = self.profile(&self.driver("a"));
        send(&mut runner, 1, "run.prepare", json!({"provider": provider})).unwrap();
        send(&mut runner, 2, "session.open", json!({})).unwrap();
        turn(&mut runner, 3);
        runner
    }

    /// The next run's Runner, started after the first one stopped.
    fn cold_runner(&self) -> NativeProviderCommandExecutor {
        self.born_on_pack_a().shutdown().unwrap();
        let mut runner = self.runner("run-2");
        runner.observe_fresh_durable_state().unwrap();
        runner
    }

    fn drivers(&self) -> Vec<String> {
        lines(&self.directory.join("drivers.log"))
    }

    fn calls(&self, method: &str) -> usize {
        lines(&self.directory.join("calls.log"))
            .iter()
            .filter(|line| *line == method)
            .count()
    }
}

impl Drop for Conversation {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

fn lines(path: &Path) -> Vec<String> {
    fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(str::to_owned)
        .collect()
}

fn send(
    runner: &mut NativeProviderCommandExecutor,
    sequence: u64,
    command_type: &str,
    payload: Value,
) -> Result<CommandExecution, DurableRunnerError> {
    runner.execute(&Command {
        schema: "paperclip.prp.command.v1".to_owned(),
        command_id: format!("command-{sequence}"),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-12-22T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    })
}

fn turn(runner: &mut NativeProviderCommandExecutor, sequence: u64) {
    send(
        runner,
        sequence,
        "turn.start",
        json!({"text": "Answer the person."}),
    )
    .unwrap();
    // A hang guard, far above a normal turn; the loop waits on the turn's own event.
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut completed = false;
    loop {
        let events = runner.poll_events().unwrap();
        runner.acknowledge_events(events.len()).unwrap();
        completed |= events
            .iter()
            .any(|event| event.event_type == "turn.completed");
        if completed && events.is_empty() {
            return;
        }
        assert!(Instant::now() < deadline, "the turn did not complete");
        std::thread::yield_now();
    }
}

#[test]
fn a_cold_attach_of_a_fresh_run_starts_the_successor_packs_driver_on_the_same_thread() {
    let conversation = Conversation::new("cold");
    let mut runner = conversation.cold_runner();
    let mut provider = conversation.profile(&conversation.driver("b"));
    // The run's own instructions and model travel with it, as before.
    provider["instructions"] = json!("Run two.");
    provider["model"] = json!("example/second");
    send(&mut runner, 4, "run.attach", json!({"provider": provider})).unwrap();
    turn(&mut runner, 5);
    assert_eq!(conversation.drivers(), ["a", "b"]);
    assert_eq!(conversation.calls("thread/start"), 1);
    assert_eq!(conversation.calls("thread/resume"), 1);
    assert_eq!(conversation.calls("turn/start"), 2);
    runner.shutdown().unwrap();
}

#[test]
fn a_cold_attach_refuses_a_relative_command_and_any_other_changed_field() {
    let changes: [(&str, &str, Value); 5] = [
        ("relative", "command", json!("driver-b")),
        ("args", "args", json!(["--other"])),
        ("cwd", "cwd", Value::Null),
        ("mode", "conversationMode", json!("conversation")),
        ("session", "providerSessionId", json!("another-session")),
    ];
    for (label, field, value) in changes {
        let conversation = Conversation::new(label);
        let mut runner = conversation.cold_runner();
        let mut provider = conversation.profile(&conversation.driver("b"));
        provider[field] = if field == "cwd" {
            json!(conversation.directory.join("other-workspace"))
        } else {
            value
        };
        let error = send(&mut runner, 4, "run.attach", json!({"provider": provider})).unwrap_err();
        assert!(error.to_string().contains(REFUSED), "{label}: {error}");
        assert_eq!(conversation.drivers(), ["a"], "{label}");

        // The refusal took nothing: the conversation still attaches on the driver it has.
        let provider = conversation.profile(&conversation.driver("a"));
        send(&mut runner, 5, "run.attach", json!({"provider": provider})).unwrap();
        assert_eq!(conversation.drivers(), ["a", "a"], "{label}");
        runner.shutdown().unwrap();
    }
}

#[test]
fn a_live_provider_is_never_moved_to_another_driver() {
    // A warm Runner whose provider still runs.
    let conversation = Conversation::new("live");
    let mut runner = conversation.born_on_pack_a();
    let moved = conversation.profile(&conversation.driver("b"));
    let error = send(&mut runner, 4, "run.attach", json!({"provider": moved})).unwrap_err();
    assert!(error.to_string().contains(REFUSED), "{error}");
    let kept = conversation.profile(&conversation.driver("a"));
    send(&mut runner, 5, "run.attach", json!({"provider": kept})).unwrap();
    turn(&mut runner, 6);
    assert_eq!(conversation.drivers(), ["a"]);
    runner.shutdown().unwrap();

    // The same run's restarted Runner restores its own provider first, so its driver stays too.
    let mut restarted = conversation.runner("run-1");
    let error = send(&mut restarted, 7, "run.attach", json!({"provider": moved})).unwrap_err();
    assert!(error.to_string().contains(REFUSED), "{error}");
    assert_eq!(conversation.drivers(), ["a", "a"]);
    restarted.shutdown().unwrap();
}
