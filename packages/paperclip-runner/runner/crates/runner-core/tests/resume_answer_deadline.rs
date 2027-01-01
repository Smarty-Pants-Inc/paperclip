// Fork: a saved conversation reopens slowly on a machine that has just woken. The controller says in the command how long
// it waits for the provider to start (`providerStartWaitMs`), and the Runner's whole start (initialize, thread/resume and
// thread/read together) ends inside that wait, with a class the controller reads. Without the field nothing changes.
// The real Runner executor starts each provider as a process; the fake app server stands in for Codex and for Pi.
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

/// The controller's cold admission, from the moment the Runner has signed in.
const ADMISSION: Duration = Duration::from_secs(60);
const NEVER_MS: &str = "600000";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Provider {
    Codex,
    Pi,
}

/// What the provider does with a request of its second start.
#[derive(Clone, Copy)]
enum Second {
    /// Answers thread/resume after this many ms, once.
    ResumeAfter(&'static str),
    /// Answers thread/resume at once and never answers thread/read.
    ReadNever,
}

struct Conversation {
    provider: Provider,
    directory: PathBuf,
}

impl Conversation {
    /// A conversation whose first run completed a turn and whose Runner then stopped.
    fn saved(label: &str, provider: Provider, second: Second) -> Self {
        let directory = std::env::temp_dir().join(format!(
            "paperclip-runner-resume-deadline-{label}-{provider:?}-{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).unwrap();
        let conversation = Self {
            provider,
            directory,
        };
        conversation.install(second);
        let mut runner = conversation.runner("run-1");
        let provider = conversation.profile();
        send(&mut runner, 1, "run.prepare", json!({"provider": provider})).unwrap();
        send(&mut runner, 2, "session.open", json!({})).unwrap();
        turn(&mut runner, 3);
        runner.shutdown().unwrap();
        conversation
    }

    /// The provider command: it writes its process id down, then becomes the fake provider.
    fn install(&self, second: Second) {
        let directory = self.directory.display();
        let fake = env!("CARGO_BIN_EXE_fake-codex-app-server");
        let args = format!(
            "--state-file '{directory}/provider.json' --call-log '{directory}/calls.log' --durable-turn-ids"
        );
        let start = match second {
            Second::ResumeAfter(ms) => {
                format!("exec '{fake}' {args} --stall-first-thread-resume-ms {ms}\n")
            }
            // Only the second start loses its thread/read; the pipe ends with either side.
            Second::ReadNever => format!(
                "if [ \"$(wc -l < '{directory}/starts.log')\" -eq 2 ]; then grep --line-buffered -v '\"thread/read\"' | '{fake}' {args}; else exec '{fake}' {args}; fi\n"
            ),
        };
        let command = self.command();
        fs::write(
            &command,
            format!("#!/bin/sh\necho $$ >> '{directory}/starts.log'\n{start}"),
        )
        .unwrap();
        fs::set_permissions(&command, fs::Permissions::from_mode(0o755)).unwrap();
    }

    fn command(&self) -> PathBuf {
        self.directory.join("provider-command")
    }

    fn profile(&self) -> Value {
        let mut profile = json!({
            "command": self.command(), "args": [], "cwd": self.directory, "model": "example/model",
            "instructions": "Answer the person.", "approvalPolicy": "never",
        });
        let kind = match self.provider {
            Provider::Codex => json!({
                "kind": "codex", "provider": "codex", "driver": "codex_app_server", "providerVersion": "fake-1",
            }),
            Provider::Pi => json!({
                "kind": "pi_rpc", "provider": "pi_rpc", "driver": "pi_rpc", "providerVersion": "pi-rpc-v1",
                "conversationMode": "task",
            }),
        };
        profile
            .as_object_mut()
            .unwrap()
            .extend(kind.as_object().unwrap().clone());
        profile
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

    /// The next run's cold Runner attaches; `wait` is the controller's own wait, when it says one.
    fn attach(&self, run: &str, wait: Option<Duration>) -> Attached {
        let mut runner = self.runner(run);
        runner.observe_fresh_durable_state().unwrap();
        let mut payload = json!({"provider": self.profile()});
        if let Some(wait) = wait {
            payload["providerStartWaitMs"] = json!(wait.as_millis() as u64);
        }
        let started = Instant::now();
        let outcome = send(&mut runner, 4, "run.attach", payload);
        Attached {
            runner,
            outcome,
            elapsed: started.elapsed(),
        }
    }

    fn starts(&self) -> Vec<String> {
        lines(&self.directory.join("starts.log"))
    }

    fn calls(&self, method: &str) -> usize {
        lines(&self.directory.join("calls.log"))
            .iter()
            .filter(|line| *line == method)
            .count()
    }

    /// No provider process of any start is left.
    fn assert_provider_gone(&self) {
        for pid in self.starts() {
            assert!(
                !Path::new("/proc").exists() || !Path::new("/proc").join(&pid).exists(),
                "{:?}: provider process {pid} still runs",
                self.provider
            );
        }
    }
}

impl Drop for Conversation {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

struct Attached {
    runner: NativeProviderCommandExecutor,
    outcome: Result<CommandExecution, DurableRunnerError>,
    elapsed: Duration,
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

/// Codex and Pi side by side: each case waits out real seconds.
fn for_both(case: impl Fn(Provider) + Sync) {
    std::thread::scope(|scope| {
        for provider in [Provider::Codex, Provider::Pi] {
            let case = &case;
            scope.spawn(move || case(provider));
        }
    });
}

#[test]
fn a_provider_that_answers_after_35_seconds_goes_on_in_its_conversation() {
    for_both(|provider| {
        let conversation = Conversation::saved("slow", provider, Second::ResumeAfter("35000"));
        let mut attached = conversation.attach("run-2", Some(ADMISSION));
        let result = attached
            .outcome
            .unwrap_or_else(|error| panic!("{provider:?} after {:?}: {error}", attached.elapsed));
        assert_eq!(result.result["status"], "resumed", "{provider:?}");
        assert!(attached.elapsed >= Duration::from_secs(35), "{provider:?}");
        turn(&mut attached.runner, 5);
        assert_eq!(conversation.calls("thread/start"), 1, "{provider:?}");
        assert_eq!(conversation.calls("thread/resume"), 1, "{provider:?}");
        assert_eq!(conversation.calls("turn/start"), 2, "{provider:?}");
        attached.runner.shutdown().unwrap();
    });
}

#[test]
fn a_provider_that_never_answers_fails_inside_the_admission_and_keeps_its_conversation() {
    for_both(|provider| {
        let conversation = Conversation::saved("silent", provider, Second::ResumeAfter(NEVER_MS));
        let attached = conversation.attach("run-2", Some(ADMISSION));
        let error = attached.outcome.unwrap_err();
        assert!(
            attached.elapsed < ADMISSION,
            "{provider:?}: the Runner answered after {:?}, when the controller had given up: {error}",
            attached.elapsed
        );
        assert_eq!(
            error.classification(),
            Some("provider_start_no_answer"),
            "{provider:?}: {error}"
        );
        assert!(error.to_string().contains("thread/resume"), "{error}");
        conversation.assert_provider_gone();
        drop(attached.runner);

        // The conversation is as it was: the next run resumes the same thread.
        let mut next = conversation.attach("run-3", Some(ADMISSION));
        next.outcome.unwrap();
        turn(&mut next.runner, 5);
        assert_eq!(conversation.calls("thread/start"), 1, "{provider:?}");
        assert_eq!(conversation.calls("thread/resume"), 2, "{provider:?}");
        next.runner.shutdown().unwrap();
    });
}

#[test]
fn a_controller_that_waits_less_ends_the_start_and_nothing_runs_after_it() {
    let wait = Duration::from_secs(10);
    for_both(|provider| {
        let conversation = Conversation::saved("short", provider, Second::ResumeAfter(NEVER_MS));
        let mut attached = conversation.attach("run-2", Some(wait));
        let error = attached.outcome.unwrap_err();
        assert!(
            attached.elapsed < wait,
            "{provider:?}: the Runner worked on for {:?}: {error}",
            attached.elapsed
        );
        conversation.assert_provider_gone();
        // The same Runner can still drain, and starts the provider no second time.
        send(&mut attached.runner, 5, "runner.drain", json!({})).unwrap();
        assert!(send(&mut attached.runner, 6, "session.open", json!({})).is_err());
        assert_eq!(conversation.starts().len(), 2, "{provider:?}");
        assert_eq!(conversation.calls("thread/resume"), 1, "{provider:?}");
        assert_eq!(conversation.calls("turn/start"), 1, "{provider:?}");
    });
}

#[test]
fn the_reading_of_the_reopened_thread_shares_the_same_wait() {
    let wait = Duration::from_secs(10);
    for_both(|provider| {
        let conversation = Conversation::saved("read", provider, Second::ReadNever);
        let attached = conversation.attach("run-2", Some(wait));
        let error = attached.outcome.unwrap_err();
        assert!(
            attached.elapsed < wait,
            "{provider:?}: the Runner worked on for {:?}: {error}",
            attached.elapsed
        );
        assert_eq!(
            error.classification(),
            Some("provider_start_no_answer"),
            "{provider:?}: {error}"
        );
        assert!(error.to_string().contains("thread/read"), "{error}");
        conversation.assert_provider_gone();
    });
}

#[test]
fn without_the_controllers_wait_each_provider_keeps_its_own_limit() {
    for_both(|provider| {
        let conversation = Conversation::saved("before", provider, Second::ResumeAfter(NEVER_MS));
        let attached = conversation.attach("run-2", None);
        let error = attached.outcome.unwrap_err();
        let limit = match provider {
            Provider::Codex => 30,
            Provider::Pi => 25,
        };
        assert!(
            attached.elapsed >= Duration::from_secs(limit)
                && attached.elapsed < Duration::from_secs(limit + 5),
            "{provider:?}: {:?}: {error}",
            attached.elapsed
        );
        assert_eq!(error.classification(), None, "{provider:?}: {error}");
    });
}
