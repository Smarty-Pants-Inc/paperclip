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
    DurableRunnerError, DurableStateStore, DEFAULT_CONTROLLER_SILENCE,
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

    fn launch(&self, state: &Path, runs: Duration) -> (Runner, u16) {
        let port = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
            .port();
        let runner = Runner(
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
        (runner, port)
    }

    /// Launches a Runner and waits until it listens.
    fn start(&self, state: &Path, runs: Duration) -> (Runner, u16) {
        for _ in 0..10 {
            let (mut runner, port) = self.launch(state, runs);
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

fn config(state: &Path) -> DurableRunnerConfig {
    DurableRunnerConfig {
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
    }
}

fn executor(machine: &Machine, state: &Path) -> NativeProviderCommandExecutor {
    let _ = machine;
    NativeProviderCommandExecutor::with_runner_config(state, &config(state))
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

/// What Runners do in the state folder, in its order.
struct Watch {
    events: std::os::fd::OwnedFd,
    unread: std::cell::RefCell<std::collections::VecDeque<Seen>>,
}

#[derive(Clone, Copy, PartialEq)]
enum Seen {
    /// The journal was read to its end.
    Looked,
    /// A new journal was put in its place.
    Replaced,
    /// The process with this number has written a new journal beside it.
    Ready(u32),
}

impl Watch {
    fn new(state: &Path) -> Self {
        use rustix::fs::inotify::{add_watch, init, CreateFlags, WatchFlags};
        let events = init(CreateFlags::NONBLOCK | CreateFlags::CLOEXEC).unwrap();
        let wanted = WatchFlags::CLOSE_NOWRITE | WatchFlags::CLOSE_WRITE | WatchFlags::MOVED_TO;
        add_watch(&events, state, wanted).unwrap();
        let unread = std::cell::RefCell::default();
        Self { events, unread }
    }

    fn read(&self) {
        use rustix::fs::inotify::{ReadFlags, Reader};
        let mut buffer = [std::mem::MaybeUninit::uninit(); 4096];
        let mut reader = Reader::new(&self.events, &mut buffer);
        while let Ok(event) = reader.next() {
            let name = event.file_name().map_or("", |name| name.to_str().unwrap());
            let did = event.events();
            let writer = name
                .strip_prefix(".runner-state.json.")
                .and_then(|rest| rest.split('.').next()?.parse().ok());
            let seen = match writer {
                Some(writer) if did.contains(ReadFlags::CLOSE_WRITE) => Seen::Ready(writer),
                None if name != "runner-state.json" => continue,
                None if did.contains(ReadFlags::MOVED_TO) => Seen::Replaced,
                None if did.contains(ReadFlags::CLOSE_NOWRITE) => Seen::Looked,
                _ => continue,
            };
            self.unread.borrow_mut().push_back(seen);
        }
    }

    /// Waits for the next such act, for `longest` at most.
    fn within(&self, longest: Duration, wanted: Seen) -> bool {
        let deadline = Instant::now() + longest;
        loop {
            self.read();
            while let Some(seen) = self.unread.borrow_mut().pop_front() {
                if seen == wanted {
                    return true;
                }
            }
            if Instant::now() >= deadline {
                return false;
            }
            std::thread::yield_now();
        }
    }

    fn until(&self, wanted: Seen) {
        assert!(self.within(GUARD, wanted), "a Runner did nothing");
    }
}

impl Runner {
    fn signal(&self, signal: rustix::process::Signal) {
        rustix::process::kill_process(rustix::process::Pid::from_child(&self.0), signal).unwrap();
    }

    fn end(&mut self) -> String {
        let mut said = String::new();
        let mut stderr = self.0.stderr.take().unwrap();
        stderr.read_to_string(&mut said).unwrap();
        assert!(!self.0.wait().unwrap().success());
        said
    }
}

/// The two saves of a Runner that look first.
#[derive(Clone, Copy, Debug)]
enum Save {
    /// Its last one, made again because the disk was away.
    Again,
    /// The note why it ended.
    Note,
}

/// A Runner at its end that has looked at its journal, found it its own, and has not replaced it yet. The journal is long, as after
/// much unread work, so that this takes a while.
fn a_runner_that_has_looked(machine: &Machine, save: Save) -> (Runner, Watch) {
    let state = machine.on_the_disk();
    let file = state.join("runner-state.json");
    drop(machine.start(&machine.seen(), Duration::from_secs(120)));
    let mut saved: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
    saved["diagnostics"] = json!(["x".repeat(8 * 1024 * 1024)]);
    fs::write(&file, serde_json::to_vec(&saved).unwrap()).unwrap();
    let watch = Watch::new(&state);
    let runs = Duration::from_secs(10);
    let started = Instant::now();
    let (runner, _) = machine.start(&machine.seen(), runs);
    // What it saves at its start.
    watch.until(Seen::Replaced);
    while watch.within(Duration::from_secs(2), Seen::Replaced) {}
    match save {
        Save::Again => {
            machine.show("nothing");
            // It stands in its last save by then, and waits.
            std::thread::sleep((runs + Duration::from_secs(2)).saturating_sub(started.elapsed()));
            machine.show("disk");
        }
        Save::Note => {
            watch.until(Seen::Replaced);
            // What the note is added to.
            watch.until(Seen::Looked);
        }
    }
    watch.until(Seen::Looked);
    (runner, watch)
}

/// Starts the Runner that takes the session over, and waits until its first save is ready to go into its place.
fn a_second_runner(machine: &Machine, watch: &Watch) -> (Runner, u16) {
    let (second, port) = machine.launch(&machine.on_the_disk(), Duration::from_secs(120));
    watch.until(Seen::Ready(second.0.id()));
    (second, port)
}

/// Whether this journal is the one of the Runner on that port. A Runner's first save says where it listens.
fn is_of(state: &Path, port: u16) -> bool {
    let saved: Value =
        serde_json::from_slice(&fs::read(state.join("runner-state.json")).unwrap()).unwrap();
    let address = saved["listenerAddress"].as_str().unwrap();
    address.contains(&format!(":{port}"))
}

/// Between its look and its save the first Runner stands still for a moment, and a second one saves. That one waits until the first
/// is through, and nothing goes over what it has saved.
fn a_second_runner_saves_between_the_look_and(save: Save) {
    use rustix::process::Signal;
    let machine = Machine::new();
    let (mut first, watch) = a_runner_that_has_looked(&machine, save);
    first.signal(Signal::STOP);
    let (second, port) = a_second_runner(&machine, &watch);
    let saved = watch.within(Duration::from_secs(2), Seen::Replaced);
    if saved {
        // Lost right after its save.
        second.signal(Signal::KILL);
    }
    first.signal(Signal::CONT);
    let said = first.end();
    if !saved {
        // The first one's own save, if it still made one, and then this.
        let deadline = Instant::now() + GUARD;
        while !is_of(&machine.on_the_disk(), port) && Instant::now() < deadline {
            std::thread::yield_now();
        }
    }
    assert!(
        is_of(&machine.on_the_disk(), port),
        "{save:?}: what the second Runner had saved is gone; the first one said: {said}"
    );
}

#[test]
fn a_second_runner_that_saves_before_a_repeated_save_is_not_lost() {
    a_second_runner_saves_between_the_look_and(Save::Again);
}

#[test]
fn a_second_runner_that_saves_before_the_last_note_is_not_lost() {
    a_second_runner_saves_between_the_look_and(Save::Note);
}

/// A Runner that is killed there leaves the folder free.
#[test]
fn a_runner_that_is_killed_between_its_look_and_its_save_keeps_nobody_waiting() {
    let machine = Machine::new();
    let (first, watch) = a_runner_that_has_looked(&machine, Save::Note);
    first.signal(rustix::process::Signal::KILL);
    let (_second, port) = a_second_runner(&machine, &watch);
    watch.until(Seen::Replaced);
    assert!(is_of(&machine.on_the_disk(), port));
}

/// One that stands still there keeps it. The other one's save then ends as an error after a while, never as a success.
#[test]
fn a_save_that_waits_too_long_for_another_runner_is_an_error() {
    use rustix::process::Signal;
    let machine = Machine::new();
    let file = machine.on_the_disk().join("runner-state.json");
    let (first, watch) = a_runner_that_has_looked(&machine, Save::Note);
    first.signal(Signal::STOP);
    let before = fs::read(&file).unwrap();
    let (mut second, _) = a_second_runner(&machine, &watch);
    let started = Instant::now();
    // Without a word from the first one it would go on for two minutes.
    let ended = loop {
        if second.0.try_wait().unwrap().is_some() {
            break true;
        }
        if started.elapsed() > GUARD {
            break false;
        }
        std::thread::yield_now();
    };
    assert!(ended, "the second Runner went on");
    let said = second.end();
    assert!(said.contains("another Runner is saving"), "{said}");
    assert!(
        fs::read(&file).unwrap() == before,
        "the journal was replaced"
    );
}

/// Between the look and the save another disk takes the place of the first one. The save is made again there.
#[test]
fn a_save_whose_disk_is_exchanged_after_the_look_is_made_again() {
    use rustix::process::Signal;
    use std::os::unix::fs::MetadataExt;
    let machine = Machine::new();
    let device = |path: &Path| fs::metadata(path).unwrap().dev();
    let other = ["/dev/shm", "/tmp", "/var/tmp", env!("CARGO_MANIFEST_DIR")]
        .map(PathBuf::from)
        .into_iter()
        .find(|path| path.exists() && device(path) != device(&machine.0))
        .expect("this test needs two disks");
    let other = Machine(other.join(format!(".runner-second-{}", uuid::Uuid::new_v4())));
    let state = other.0.join("state");
    fs::create_dir_all(&state).unwrap();
    fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
    let (mut first, _) = a_runner_that_has_looked(&machine, Save::Again);
    first.signal(Signal::STOP);
    machine.show(other.0.to_str().unwrap());
    first.signal(Signal::CONT);
    let said = first.end();
    let saved: Value =
        serde_json::from_slice(&fs::read(state.join("runner-state.json")).unwrap()).unwrap();
    let failure = saved["recoverableFailure"].as_str().unwrap();
    assert_eq!(failure, "transport_reconnect_deadline_exceeded", "{said}");
}

/// Without any help: a Runner that looks before every save, because it has met another one, and that other one, both at once.
#[test]
fn of_two_runners_that_save_at_once_the_second_one_is_never_lost() {
    let machine = Machine::new();
    let file = machine.on_the_disk().join("runner-state.json");
    let store = |state_dir: PathBuf| {
        let store = DurableStateStore::new(&state_dir).unwrap();
        let (state, _) = store.load_or_create(&config(&state_dir)).unwrap();
        (store, state)
    };
    let (first, mut old) = store(machine.seen());
    let (second, mut new) = store(machine.on_the_disk());
    old.diagnostics = vec!["x".repeat(256 * 1024)];
    first.save(&old).unwrap();
    let mut own = fs::read(&file).unwrap();
    new.reconnect_count = 1;
    second.save(&new).unwrap();
    machine.show("nothing");
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(Duration::from_millis(300));
            machine.show("disk");
        });
        let error = first.save(&old).unwrap_err().to_string();
        assert!(error.contains("belongs to another writer"), "{error}");
    });
    let (mut behind, mut before, mut lost) = (0, 0, 0);
    for round in 0..200 {
        fs::write(&file, &own).unwrap();
        old.reconnect_count = 1_000 + round;
        let started = Instant::now();
        first.save(&old).unwrap();
        // The second one starts a little later in every round, until the first one is through.
        let later = started.elapsed() * u32::try_from(round).unwrap() / 200;
        own = fs::read(&file).unwrap();
        old.reconnect_count = 2_000 + round;
        new.reconnect_count = 3_000 + round;
        let both = std::sync::Barrier::new(2);
        let saved = std::thread::scope(|scope| {
            let first = scope.spawn(|| {
                both.wait();
                first.save(&old).is_ok()
            });
            both.wait();
            let started = Instant::now();
            while started.elapsed() < later {
                std::hint::spin_loop();
            }
            second.save(&new).unwrap();
            first.join().unwrap()
        });
        let there: Value = serde_json::from_slice(&fs::read(&file).unwrap()).unwrap();
        match (there["reconnectCount"] == new.reconnect_count, saved) {
            (true, true) => behind += 1,
            (true, false) => before += 1,
            (false, _) => lost += 1,
        }
    }
    eprintln!("the second one saved behind the first {behind} times, before it {before} times, lost {lost}");
    assert_eq!(lost, 0, "of 200");
}

/// The conversation's own file has the same rule, from its first save on.
#[test]
fn a_conversation_is_saved_only_when_no_other_runner_is_saving() {
    use rustix::fs::{flock, FlockOperation};
    let machine = Machine::new();
    let state = machine.on_the_disk();
    let folder = fs::File::open(&state).unwrap();
    flock(&folder, FlockOperation::NonBlockingLockExclusive).unwrap();
    let (say, said) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let shown = &machine;
        scope.spawn(move || {
            let mut runner = executor(shown, &shown.seen());
            say.send(send(&mut runner, 1, "run.prepare", provider(shown)).map(|_| ()))
                .unwrap();
            runner.shutdown().unwrap();
        });
        assert!(
            said.recv_timeout(Duration::from_secs(1)).is_err(),
            "saved while another Runner was between its look and its save"
        );
        assert!(!state.join("codex-provider-state.json").exists());
        flock(&folder, FlockOperation::Unlock).unwrap();
        said.recv_timeout(GUARD).unwrap().unwrap();
    });
    assert!(state.join("codex-provider-state.json").exists());
    // Nothing else is left in the folder, which the server reads and copies.
    let names: Vec<_> = fs::read_dir(&state)
        .unwrap()
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert_eq!(names, ["codex-provider-state.json"]);
}
