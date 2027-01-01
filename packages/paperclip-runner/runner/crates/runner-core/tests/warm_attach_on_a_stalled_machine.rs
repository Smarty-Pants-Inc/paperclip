// Fork: a machine that stops the Runner again and again, as a busy one or one that is being saved does. The provider has long
// been silent: time in which the Runner itself did not run is no talk of the provider, so the next run takes it.
// In a file of its own, because the whole test process is stopped.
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
    fn after_a_turn(provider: &str, talk_ms: &str, then: &str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let directory = std::env::temp_dir().join(format!(
            "paperclip-runner-talkative-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).unwrap();
        let pi = provider == "pi_rpc";
        let config: CodexProviderConfig = serde_json::from_value(json!({
            "provider": provider,
            "driver": if pi { "pi_rpc" } else { "codex_app_server" },
            "providerVersion": if pi { concat!("pi-rpc-v", 1) } else { "fixture" },
            "command": "node",
            "args": [
                concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/talks-after-its-turn.fork.mjs"),
                directory, talk_ms, then,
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
        let _ = fs::remove_dir_all(&self.directory);
    }
}

#[test]
fn a_silent_provider_is_taken_although_the_machine_stalls() {
    let mut play = Play::after_a_turn("pi_rpc", "0", "");
    let deadline = Instant::now() + Duration::from_secs(30);
    // The provider's late talk ends with `go`: read on until it is over, so that only the stalls are left.
    fs::write(play.directory.join("go"), "").unwrap();
    let mut quiet = Instant::now();
    while quiet.elapsed() < Duration::from_millis(500) {
        let batch = play.executor.poll_events().unwrap();
        play.executor.acknowledge_events(batch.len()).unwrap();
        if !batch.is_empty() {
            quiet = Instant::now();
        }
        assert!(
            Instant::now() < deadline,
            "the provider did not fall silent"
        );
    }
    // 4 ms to run, then 150 ms stopped, over and over: never 10 ms in one piece, always more than 100 ms between two pieces.
    let mut stalls = std::process::Command::new("sh")
        .args([
            "-c",
            "for i in $(seq 40); do kill -STOP $0; sleep 0.15; kill -CONT $0; sleep 0.004; done",
            &std::process::id().to_string(),
        ])
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(1));
    let attached = play.attach().map(|_| ());
    let _ = stalls.wait();
    attached.unwrap();
    play.turn(5);
    assert_eq!(play.calls("process-start"), 1);
}
