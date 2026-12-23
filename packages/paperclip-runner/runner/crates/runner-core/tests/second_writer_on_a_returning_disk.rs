// Fork: a save that waits for its disk can find another Runner's state there when the disk is back. It may only go over what this
// Runner itself read or wrote last; anything else is another writer's, and the save says that it failed. The real program twice
// on one saved session, and the real executor with a provider process, on a home that is a link.
#![cfg(target_os = "linux")]
use std::fs;
use std::io::Read;
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use paperclip_runner_core::durable::{
    Command as RunnerCommand, CommandExecution, CommandExecutor, DurableRunnerConfig,
    DurableRunnerError, DEFAULT_CONTROLLER_SILENCE,
};
use paperclip_runner_core::native_provider_backend::NativeProviderCommandExecutor;
use serde_json::{json, Value};

/// A hang guard only; every wait below ends on a Runner's own act.
const GUARD: Duration = Duration::from_secs(60);

struct Machine(PathBuf);

impl Drop for Machine {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Runner(Child);

impl Drop for Runner {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Machine {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!("runner-second-{}", uuid::Uuid::new_v4()));
        let state = root.join("disk/state");
        fs::create_dir_all(&state).unwrap();
        fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
        let machine = Self(root);
        machine.show("disk");
        machine
    }

    /// Turns the home to another place, in one step. "nothing" is a disk that is away.
    fn show(&self, place: &str) {
        let link = self.0.join("next");
        symlink(self.0.join(place), &link).unwrap();
        fs::rename(&link, self.0.join("home")).unwrap();
    }

    /// The state as a Runner of this machine sees it.
    fn seen(&self) -> PathBuf {
        self.0.join("home/state")
    }

    /// The same files on the disk itself, whatever the home shows.
    fn on_the_disk(&self) -> PathBuf {
        self.0.join("disk/state")
    }

    fn start(&self, state: &Path, runs: Duration) -> (Runner, u16) {
        for _ in 0..10 {
            let port = TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port();
            let mut runner = Runner(
                Command::new(env!("CARGO_BIN_EXE_paperclip-runnerd"))
                    .env("PAPERCLIP_RUNNER_BOOTSTRAP_TICKET", "fixture-ticket")
                    .args([
                        "--listen-address",
                        "127.0.0.1",
                        "--listen-port",
                        &port.to_string(),
                    ])
                    .args(["--listen-path", "/api/runner/v1/connect/run_1"])
                    .args([
                        "--state-dir",
                        state.to_str().unwrap(),
                        "--runner-id",
                        "runner",
                    ])
                    .args(["--environment-lease-id", "lease", "--run-id", "run_1"])
                    .args([
                        "--session-id",
                        "session",
                        "--turn-id",
                        "turn",
                        "--item-id",
                        "item",
                    ])
                    .args(["--runner-version", "0.0.0", "--runner-digest"])
                    .arg(format!("sha256:{}", "a".repeat(64)))
                    .args(["--max-runtime-ms", &runs.as_millis().to_string()])
                    .stdout(Stdio::null())
                    .stderr(Stdio::piped())
                    .spawn()
                    .unwrap(),
            );
            let deadline = Instant::now() + GUARD;
            while runner.0.try_wait().unwrap().is_none() {
                if TcpStream::connect(("127.0.0.1", port)).is_ok() {
                    return (runner, port);
                }
                assert!(
                    Instant::now() < deadline,
                    "the Runner neither listened nor ended"
                );
                std::thread::yield_now();
            }
            // Another process took the free port in between; take another one.
        }
        panic!("no free port in ten tries");
    }
}

fn events(state: &Path) -> Vec<String> {
    let saved: Value =
        serde_json::from_slice(&fs::read(state.join("runner-state.json")).unwrap()).unwrap();
    saved["outbox"]
        .as_array()
        .unwrap()
        .iter()
        .map(|event| event["eventType"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn a_runner_whose_disk_comes_back_leaves_the_journal_of_a_second_runner_as_it_is() {
    let machine = Machine::new();
    // Its last act is a save, two seconds from now. The disk is away then.
    let (mut first, _) = machine.start(&machine.seen(), Duration::from_secs(2));
    machine.show("nothing");
    // Another Runner of the same session starts on the disk and writes down that it restored the session.
    let (second, _) = machine.start(&machine.on_the_disk(), Duration::from_secs(120));
    let deadline = Instant::now() + GUARD;
    while events(&machine.on_the_disk()).is_empty() {
        assert!(Instant::now() < deadline, "the second Runner wrote nothing");
        std::thread::yield_now();
    }
    // The first one stands in its save by now, and waits.
    std::thread::sleep(Duration::from_secs(3));
    assert!(
        first.0.try_wait().unwrap().is_none(),
        "the first Runner did not wait for its disk"
    );
    machine.show("disk");
    let status = first.0.wait().unwrap();
    let mut said = String::new();
    first
        .0
        .stderr
        .take()
        .unwrap()
        .read_to_string(&mut said)
        .unwrap();
    assert!(!status.success());
    assert_eq!(
        events(&machine.on_the_disk()),
        ["runner.reconciled"],
        "{said}"
    );
    assert!(said.contains("belongs to another writer"), "{said}");
    drop(second);
}

fn executor(machine: &Machine, state: &Path) -> NativeProviderCommandExecutor {
    let _ = machine;
    NativeProviderCommandExecutor::with_runner_config(
        state,
        &DurableRunnerConfig {
            connect_url: "ws://127.0.0.1:3000/runner".to_owned(),
            ca_bundle_path: None,
            state_dir: state.to_path_buf(),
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
            reconnect_delay: Duration::from_millis(1),
            reconnect_grace: None,
            max_runtime: Duration::from_secs(120),
            turn_scoped: false,
            controller_silence: DEFAULT_CONTROLLER_SILENCE,
        },
    )
}

fn send(
    runner: &mut NativeProviderCommandExecutor,
    sequence: u64,
    command_type: &str,
    payload: Value,
) -> Result<CommandExecution, DurableRunnerError> {
    runner.execute(&RunnerCommand {
        schema: "paperclip.prp.command.v1".to_owned(),
        command_id: format!("command-{sequence}"),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-12-23T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    })
}

fn provider(machine: &Machine) -> Value {
    json!({"provider": {"kind": "pi_rpc", "provider": "pi_rpc", "driver": "pi_rpc", "providerVersion": "pi-rpc-v1",
        "conversationMode": "task", "command": env!("CARGO_BIN_EXE_fake-codex-app-server"),
        "args": ["--state-file", machine.0.join("provider.json"), "--durable-turn-ids"], "cwd": machine.0,
        "model": "example/model", "instructions": "Answer the person.", "approvalPolicy": "never"}})
}

/// The accounts after a turn's end are saved, and then the end itself. The first of these saves waits for the disk and finds a second
/// Runner's state; the one behind it is not made again, and has to leave that state alone as well.
#[test]
fn the_save_after_a_refused_one_leaves_the_second_runner_alone_too() {
    let machine = Machine::new();
    let state = machine.0.join("late.json");
    let node = std::process::Command::new("node")
        .args(["-p", "process.execPath"])
        .output()
        .unwrap();
    let fixture =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/late-accounting.fork.mjs");
    let mut profile = provider(&machine);
    profile["provider"]["command"] = json!(String::from_utf8(node.stdout).unwrap().trim());
    profile["provider"]["args"] = json!([fixture, state, "late", "gate"]);
    let mut first = executor(&machine, &machine.seen());
    send(&mut first, 1, "run.prepare", profile).unwrap();
    send(&mut first, 2, "session.open", json!({})).unwrap();
    send(&mut first, 3, "turn.start", json!({"text": "Go on."})).unwrap();
    // Everything before the turn's end is read, saved and acknowledged.
    let mut read = Vec::new();
    while !read.iter().any(|name| name == "usage.reported") {
        let batch = first.poll_events().unwrap();
        first.acknowledge_events(batch.len()).unwrap();
        read.extend(batch.into_iter().map(|event| event.event_type));
        std::thread::sleep(Duration::from_millis(5));
    }
    while !first.poll_events().unwrap().is_empty() {
        std::thread::sleep(Duration::from_millis(5));
    }
    let file = machine.on_the_disk().join("codex-provider-state.json");
    machine.show("nothing");
    fs::write(machine.0.join("late.json.go"), "").unwrap();
    let taken = std::thread::scope(|scope| {
        let shown = &machine;
        let file = &file;
        let second = scope.spawn(move || {
            std::thread::sleep(Duration::from_millis(700));
            // The Runner of the next run says that it waits to be attached.
            executor(shown, &shown.on_the_disk())
                .observe_fresh_durable_state()
                .unwrap();
            let taken = fs::read(file).unwrap();
            shown.show("disk");
            taken
        });
        let deadline = Instant::now() + Duration::from_secs(60);
        let error = loop {
            assert!(Instant::now() < deadline, "the turn did not end");
            match first.poll_events() {
                Ok(batch) => first.acknowledge_events(batch.len()).unwrap_or(()),
                Err(error) => break error,
            }
        };
        assert!(
            error.to_string().contains("belongs to another writer"),
            "{error}"
        );
        second.join().unwrap()
    });
    assert_eq!(
        serde_json::from_slice::<Value>(&taken).unwrap()["awaitingRunAttach"],
        true
    );
    assert!(
        fs::read(&file).unwrap() == taken,
        "the second Runner's state was replaced"
    );
    // Nor does any later save of the first one.
    let _ = send(&mut first, 4, "turn.stop", json!({}));
    let _ = first.shutdown();
    assert!(
        fs::read(&file).unwrap() == taken,
        "the second Runner's state was replaced by a stop"
    );
}

#[test]
fn a_conversation_that_a_second_runner_opened_meanwhile_is_not_overwritten() {
    let machine = Machine::new();
    let (prepared, is_prepared) = std::sync::mpsc::channel();
    let (go, may_go) = std::sync::mpsc::channel();
    let file = machine.on_the_disk().join("codex-provider-state.json");
    let (said, opened) = std::thread::scope(|scope| {
        // An executor stays on its own thread.
        let shown = &machine;
        let waiting = scope.spawn(move || {
            let mut first = executor(shown, &shown.seen());
            send(&mut first, 1, "run.prepare", provider(shown)).unwrap();
            prepared.send(()).unwrap();
            may_go.recv().unwrap();
            let said = send(&mut first, 2, "session.open", json!({})).map(|_| ());
            let _ = first.shutdown();
            said
        });
        is_prepared.recv().unwrap();
        machine.show("nothing");
        go.send(()).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        // The second one finds what the first had prepared, and opens the conversation.
        let mut second = executor(&machine, &machine.on_the_disk());
        send(&mut second, 2, "session.open", json!({})).unwrap();
        let opened = fs::read(&file).unwrap();
        machine.show("disk");
        let said = waiting.join().unwrap();
        second.shutdown().unwrap();
        (said, opened)
    });
    let saved: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    let opened: Value = serde_json::from_slice(&opened).unwrap();
    let error = said.expect_err("a save that no longer owns its file says so");
    assert!(
        error.to_string().contains("belongs to another writer"),
        "{error}"
    );
    assert_eq!(saved["threadId"], opened["threadId"]);
    assert_eq!(
        saved["providerProcessGeneration"],
        opened["providerProcessGeneration"]
    );
}
