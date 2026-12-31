// Fork: a person answers at once, while the provider is still telling the rest about the turn that has just ended. The next run
// waits for that to be over and takes the same provider; anything that isn't history still refuses the attachment at once.
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{
    Command, CommandExecution, CommandExecutor, DurableRunnerError,
};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use serde_json::{json, Value};

fn command(sequence: u64, command_type: &str, payload: Value) -> Command {
    Command {
        schema: format!("paperclip.prp.command.v{}", 1),
        command_id: format!("{command_type}-{sequence}"),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-12-25T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    }
}

struct Play {
    directory: PathBuf,
    executor: CodexCommandExecutor,
}

impl Play {
    /// One finished turn of a provider that talks on. `then` is what it says beside that when the next run comes.
    fn after_a_turn(provider: &str, mode: &str, then: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let directory = std::env::temp_dir().join(format!(
            "paperclip-runner-talkative-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&directory).unwrap();
        let pi = provider == "pi_rpc";
        let config: CodexProviderConfig = serde_json::from_value(json!({
            "provider": provider,
            "driver": if pi { "pi_rpc" } else { "codex_app_server" },
            "providerVersion": if pi { concat!("pi-rpc-v", 1) } else { "fixture" },
            "command": "node",
            "args": [
                concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/talks-after-its-turn.fork.mjs"),
                directory, mode, then,
                env!("CARGO_BIN_EXE_fake-codex-app-server"),
                "--state-file", directory.join("fake-state.json"),
                "--call-log", directory.join("calls.log"),
                "--record-process-start", "--durable-turn-ids",
            ],
            "cwd": directory, "model": "openai/fixture",
        }))
        .unwrap();
        let mut play = Self {
            executor: CodexCommandExecutor::new(&directory),
            directory,
        };
        play.execute(1, "run.prepare", json!({"provider": config}))
            .unwrap();
        play.execute(2, "session.open", json!({})).unwrap();
        play.turn(3);
        play
    }

    fn execute(
        &mut self,
        sequence: u64,
        kind: &str,
        payload: Value,
    ) -> Result<CommandExecution, DurableRunnerError> {
        self.executor.execute(&command(sequence, kind, payload))
    }

    fn turn(&mut self, sequence: u64) {
        self.execute(sequence, "turn.start", json!({"text": "Work."}))
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(120);
        loop {
            let batch = self.executor.poll_events().unwrap();
            self.executor.acknowledge_events(batch.len()).unwrap();
            if batch
                .iter()
                .any(|event| event.event_type == "turn.completed")
            {
                return;
            }
            assert!(Instant::now() < deadline, "the turn did not end");
        }
    }

    /// The next run comes now; from here the provider counts what it still has to say.
    fn attach(&mut self) -> Result<CommandExecution, DurableRunnerError> {
        fs::write(self.directory.join("go"), "").unwrap();
        let sent = self.directory.join("sent");
        let deadline = Instant::now() + Duration::from_secs(10);
        while !sent.exists() {
            assert!(Instant::now() < deadline, "no post-turn burst");
            std::thread::yield_now();
        }
        self.execute(4, "run.attach", json!({}))
    }

    fn calls(&self, name: &str) -> usize {
        let log = fs::read_to_string(self.directory.join("calls.log")).unwrap();
        log.lines().filter(|line| line.contains(name)).count()
    }
}

impl Drop for Play {
    fn drop(&mut self) {
        let _ = self.executor.shutdown();
    }
}

#[test]
fn a_run_that_comes_while_the_last_turn_is_still_being_told_takes_the_same_provider() {
    for provider in ["pi_rpc", "codex"] {
        let mut play = Play::after_a_turn(provider, "burst", "");
        play.attach()
            .unwrap_or_else(|error| panic!("{provider}: the next run fell: {error}"));
        play.turn(5);
        assert_eq!(play.calls("process-start"), 1, "{provider}: a new process");
        assert_eq!(play.calls("turn/start"), 2);
    }
}

#[test]
fn a_stream_tagged_with_the_completed_turn_is_not_silence() {
    let mut play = Play::after_a_turn("pi_rpc", "tagged", "");
    let error = play.attach().map(|_| ()).unwrap_err().to_string();
    assert!(is_about_talk(&error), "{error}");
}

fn is_about_talk(error: &str) -> bool {
    error.contains("did not become quiescent") || error.contains("bounded frame limit")
}

#[test]
fn work_among_the_late_talk_refuses_the_next_run_without_waiting_for_the_end() {
    for then in ["turn/started", "request", "exit"] {
        let mut play = Play::after_a_turn("pi_rpc", "burst", then);
        let error = play.attach().map(|_| ()).unwrap_err().to_string();
        assert!(!is_about_talk(&error), "{then}: {error}");
        println!("{then}: {error}");
    }
}
