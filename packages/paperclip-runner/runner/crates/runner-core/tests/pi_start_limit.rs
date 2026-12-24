// Fork: Pi's own driver ends a slow start by itself, so it has to know how long this one may take. The controller says in
// run.attach how long it waits (`providerStartWaitMs`); the Runner's start ends inside that wait, and Pi learns what is
// left of the Runner's limit, less two seconds, as PAPERCLIP_PI_START_LIMIT_MS. Only Pi, only for that start, and never in
// the saved state. The real Runner executor starts the provider as a process; the fake app server stands in for it.
#![cfg(unix)]
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use paperclip_runner_core::durable::{
    Command, CommandExecution, CommandExecutor, DurableRunnerConfig, DurableRunnerError,
    DEFAULT_CONTROLLER_SILENCE,
};
use paperclip_runner_core::native_provider_backend::NativeProviderCommandExecutor;
use serde_json::{json, Value};

/// The controller's wait for a cold reopening.
const ADMISSION_MS: u64 = 60_000;

struct Conversation {
    provider: &'static str,
    directory: PathBuf,
}

impl Drop for Conversation {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

impl Conversation {
    /// A conversation with one finished turn, whose next start answers thread/resume after `delay_ms`.
    fn saved(provider: &'static str, delay_ms: u64) -> Self {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let directory = std::env::temp_dir().join(format!(
            "paperclip-runner-pi-start-limit-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).unwrap();
        let conversation = Self {
            provider,
            directory,
        };
        let at = conversation.directory.display();
        let fake = env!("CARGO_BIN_EXE_fake-codex-app-server");
        // Each start writes down the limit it was given, or `none`.
        let command = conversation.directory.join("provider-command");
        fs::write(
            &command,
            format!(
                "#!/bin/sh\necho \"${{PAPERCLIP_PI_START_LIMIT_MS-none}}\" >> '{at}/limits.log'\nexec '{fake}' --state-file '{at}/provider.json' --call-log '{at}/calls.log' --durable-turn-ids --stall-first-thread-resume-ms {delay_ms}\n"
            ),
        )
        .unwrap();
        fs::set_permissions(&command, fs::Permissions::from_mode(0o755)).unwrap();
        let mut runner = conversation.runner("run-1");
        send(
            &mut runner,
            1,
            "run.prepare",
            json!({"provider": conversation.profile()}),
        )
        .unwrap();
        send(&mut runner, 2, "session.open", json!({})).unwrap();
        turn(&mut runner, 3);
        runner.shutdown().unwrap();
        conversation
    }

    fn profile(&self) -> Value {
        let mut profile = json!({
            "command": self.directory.join("provider-command"), "args": [], "cwd": self.directory,
            "model": "example/model", "instructions": "Answer the person.", "approvalPolicy": "never",
        });
        let kind = if self.provider == "pi_rpc" {
            json!({"kind": "pi_rpc", "provider": "pi_rpc", "driver": "pi_rpc", "providerVersion": "pi-rpc-v1",
                "conversationMode": "task"})
        } else {
            json!({"kind": "codex", "provider": "codex", "driver": "codex_app_server", "providerVersion": "fake-1"})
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
                max_runtime: Duration::from_secs(300),
                turn_scoped: false,
                controller_silence: DEFAULT_CONTROLLER_SILENCE,
            },
        )
    }

    /// The next run's cold Runner attaches.
    fn attach(
        &self,
        run: &str,
        waits: Value,
    ) -> (
        NativeProviderCommandExecutor,
        Result<CommandExecution, DurableRunnerError>,
        Duration,
    ) {
        let mut runner = self.runner(run);
        runner.observe_fresh_durable_state().unwrap();
        let mut payload = json!({"provider": self.profile()});
        payload
            .as_object_mut()
            .unwrap()
            .extend(waits.as_object().unwrap().clone());
        let started = Instant::now();
        let outcome = send(&mut runner, 4, "run.attach", payload);
        let elapsed = started.elapsed();
        (runner, outcome, elapsed)
    }

    fn limits(&self) -> Vec<String> {
        fs::read_to_string(self.directory.join("limits.log"))
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn calls(&self, method: &str) -> usize {
        fs::read_to_string(self.directory.join("calls.log"))
            .unwrap()
            .lines()
            .filter(|line| *line == method)
            .count()
    }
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
fn pi_learns_what_is_left_of_the_runners_limit() {
    expect_limit(
        json!({ "providerStartWaitMs": ADMISSION_MS }),
        48_000 - 2_000,
    );
}

/// Pi's start gets the given limit, less what passed before Pi was started, and nothing of it is kept.
fn expect_limit(waits: Value, limit_ms: u64) {
    let conversation = Conversation::saved("pi_rpc", 0);
    let (mut runner, outcome, elapsed) = conversation.attach("run-2", waits.clone());
    outcome.unwrap();
    let limits = conversation.limits();
    assert_eq!(
        limits[0], "none",
        "the first start had no controller's wait"
    );
    let given: u64 = limits[1]
        .parse()
        .unwrap_or_else(|_| panic!("Pi was given {:?} for {waits}", limits[1]));
    assert!(
        given <= limit_ms && given + elapsed.as_millis() as u64 + 1 >= limit_ms,
        "{given} for {waits}, after {elapsed:?}"
    );
    let saved =
        fs::read_to_string(conversation.directory.join("codex-provider-state.json")).unwrap();
    assert!(!saved.contains("START_LIMIT") && !saved.contains("providerStart"));
    runner.shutdown().unwrap();
}

#[test]
fn no_wait_no_limit_and_never_for_another_provider() {
    let waits = json!({ "providerStartWaitMs": ADMISSION_MS });
    for (provider, waits) in [("pi_rpc", json!({})), ("codex", waits)] {
        let conversation = Conversation::saved(provider, 0);
        let (mut runner, outcome, _) = conversation.attach("run-2", waits);
        outcome.unwrap();
        assert_eq!(conversation.limits(), ["none", "none"], "{provider}");
        runner.shutdown().unwrap();
    }
}

#[test]
fn a_pi_that_answers_late_but_inside_the_controllers_wait_goes_on_in_its_conversation() {
    expect_late_answer_goes_on(json!({ "providerStartWaitMs": ADMISSION_MS }), 40_000);
}

fn expect_late_answer_goes_on(waits: Value, answer_ms: u64) {
    let conversation = Conversation::saved("pi_rpc", answer_ms);
    let (mut runner, outcome, elapsed) = conversation.attach("run-2", waits.clone());
    let opened = outcome.unwrap_or_else(|error| {
        panic!("an answer after {answer_ms} ms, {waits}, {elapsed:?}: {error}")
    });
    assert_eq!(opened.result["status"], "resumed");
    assert!(elapsed >= Duration::from_millis(answer_ms));
    turn(&mut runner, 5);
    assert_eq!(conversation.calls("thread/start"), 1);
    assert_eq!(conversation.calls("thread/resume"), 1);
    assert_eq!(conversation.calls("turn/start"), 2);
    runner.shutdown().unwrap();
}

/// The longer wait for a machine whose disk is still coming back. Only a Runner that ends a start on a stop reads it.
const RESTORING_MS: u64 = 162_000;

#[test]
fn a_disk_that_is_still_coming_back_gives_the_start_the_longer_wait() {
    expect_limit(
        json!({ "providerStartWaitMs": ADMISSION_MS, "providerStartRestoringWaitMs": RESTORING_MS }),
        150_000 - 2_000,
    );
    // Outside 60,000 to 600,000, or no whole number: as if it were not there.
    for other in [
        json!(59_999),
        json!(600_001),
        json!(-1),
        json!(162_000.5),
        json!("162000"),
        json!(null),
    ] {
        expect_limit(
            json!({ "providerStartWaitMs": ADMISSION_MS, "providerStartRestoringWaitMs": other }),
            48_000 - 2_000,
        );
    }
}

#[test]
fn a_pi_that_answers_after_the_ordinary_limit_goes_on_while_the_disk_is_coming_back() {
    expect_late_answer_goes_on(
        json!({ "providerStartWaitMs": ADMISSION_MS, "providerStartRestoringWaitMs": RESTORING_MS }),
        52_000,
    );
}
