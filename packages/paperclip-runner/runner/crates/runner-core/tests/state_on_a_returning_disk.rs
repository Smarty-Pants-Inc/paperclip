// Fork: the program behind a machine's disk can end while the machine is still being restored, and stand there again a good
// second later. Until then every path fails; just before it is back, the path shows the disk below for a moment, and what is
// saved there is covered for good. Neither may end the Runner or lose its state. The real Runner executor with a provider
// process, on a home that is a link: it is turned to nothing, or to another disk, and back.
#![cfg(target_os = "linux")]
use std::fs;
use std::os::unix::fs::{symlink, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use paperclip_runner_core::durable::{
    Command, CommandExecution, CommandExecutor, DurableRunnerConfig, DurableRunnerError,
    DurableStateStore, DEFAULT_CONTROLLER_SILENCE,
};
use paperclip_runner_core::native_provider_backend::NativeProviderCommandExecutor;
use serde_json::{json, Value};

/// How long such a disk is away.
const AWAY: Duration = Duration::from_millis(1_300);

struct Machine {
    root: PathBuf,
    /// The home as it is, and the other disk under it.
    disks: [PathBuf; 2],
}

impl Drop for Machine {
    fn drop(&mut self) {
        for directory in self.disks.iter().chain([&self.root]) {
            let _ = fs::remove_dir_all(directory);
        }
    }
}

impl Machine {
    fn new() -> Self {
        let id = uuid::Uuid::new_v4();
        let device = |path: &Path| fs::metadata(path).map(|metadata| metadata.dev()).ok();
        let first = std::env::temp_dir();
        let second = ["/dev/shm", "/tmp", "/var/tmp", env!("CARGO_MANIFEST_DIR")]
            .map(PathBuf::from)
            .into_iter()
            .find(|path| device(path).is_some() && device(path) != device(&first))
            .expect("this test needs two disks");
        let machine = Self {
            root: first.join(format!("runner-disk-{id}")),
            disks: [
                first.join(format!("runner-disk-home-{id}")),
                second.join(format!(".runner-disk-below-{id}")),
            ],
        };
        // The disk below has the same folders, without the files.
        for directory in machine.disks.iter().chain([&machine.root]) {
            let state = directory.join("state");
            fs::create_dir_all(&state).unwrap();
            fs::set_permissions(&state, fs::Permissions::from_mode(0o700)).unwrap();
        }
        machine.show(&machine.disks[0]);
        machine
    }

    /// Turns the home to another place, in one step.
    fn show(&self, place: &Path) {
        let link = self.root.join("next");
        symlink(place, &link).unwrap();
        fs::rename(&link, self.root.join("home")).unwrap();
    }

    fn state_dir(&self) -> PathBuf {
        self.root.join("home/state")
    }

    /// The disk is away for a good second.
    fn away_and_back(&self) {
        self.show(&self.root.join("nothing"));
        std::thread::sleep(AWAY);
        self.show(&self.disks[0]);
    }

    /// The path shows the disk below until `file` was saved there, and then the home again.
    fn shows_the_disk_below_until_a_save(&self, file: &str) {
        self.show(&self.disks[1]);
        let deadline = Instant::now() + Duration::from_secs(30);
        while !self.disks[1].join("state").join(file).exists() {
            assert!(Instant::now() < deadline, "nothing was saved");
            std::thread::yield_now();
        }
        self.show(&self.disks[0]);
    }

    /// What the home itself holds, whatever the path shows.
    fn at_home(&self, file: &str) -> Value {
        serde_json::from_slice(&fs::read(self.disks[0].join("state").join(file)).unwrap()).unwrap()
    }

    fn config(&self) -> DurableRunnerConfig {
        DurableRunnerConfig {
            connect_url: "ws://127.0.0.1:3000/runner".to_owned(),
            ca_bundle_path: None,
            state_dir: self.state_dir(),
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

    /// The state directory under a name that nothing was saved to in this process, as a Runner that starts again finds it.
    fn as_after_a_restart(&self) -> DurableRunnerConfig {
        let name = self.root.join("home-after-a-restart");
        symlink(self.root.join("home"), &name).unwrap();
        DurableRunnerConfig {
            state_dir: name.join("state"),
            ..self.config()
        }
    }

    /// A Runner with an open conversation.
    fn opened(&self) -> NativeProviderCommandExecutor {
        let mut runner = self.prepared();
        send(&mut runner, 2, "session.open", json!({})).unwrap();
        runner
    }

    fn prepared(&self) -> NativeProviderCommandExecutor {
        let mut runner =
            NativeProviderCommandExecutor::with_runner_config(&self.state_dir(), &self.config());
        let provider = json!({"kind": "pi_rpc", "provider": "pi_rpc", "driver": "pi_rpc", "providerVersion": "pi-rpc-v1",
            "conversationMode": "task", "command": env!("CARGO_BIN_EXE_fake-codex-app-server"),
            "args": ["--state-file", self.root.join("provider.json"), "--durable-turn-ids"], "cwd": self.root,
            "model": "example/model", "instructions": "Answer the person.", "approvalPolicy": "never"});
        send(&mut runner, 1, "run.prepare", json!({"provider": provider})).unwrap();
        runner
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
        issued_at: "2026-12-23T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    })
}

/// Starts a turn while the disk does what `disk` says, and reads the turn to its end.
fn turn_while(machine: &Machine, disk: impl Fn(&Machine) + Sync) {
    let mut runner = machine.opened();
    let (ready, go) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        scope.spawn(|| {
            ready.send(()).unwrap();
            disk(machine);
        });
        go.recv().unwrap();
        while fs::read_link(machine.root.join("home")).unwrap() == machine.disks[0] {
            std::thread::yield_now();
        }
        send(
            &mut runner,
            3,
            "turn.start",
            json!({"text": "Answer the person."}),
        )
        .expect("the turn starts once the disk is back");
    });
    // The command was answered, so its state is at home: a Runner that is lost now finds the turn.
    let saved = machine.at_home("codex-provider-state.json");
    assert_eq!(saved["activeProviderTurnId"], "provider-turn-1");
    let deadline = Instant::now() + Duration::from_secs(60);
    let mut ended = 0;
    loop {
        let events = runner.poll_events().unwrap();
        runner.acknowledge_events(events.len()).unwrap();
        ended += events
            .iter()
            .filter(|event| event.event_type == "turn.completed")
            .count();
        if ended > 0 && events.is_empty() {
            break;
        }
        assert!(Instant::now() < deadline, "the turn did not end");
        std::thread::yield_now();
    }
    assert_eq!(ended, 1);
    let saved = machine.at_home("codex-provider-state.json");
    assert_eq!(saved["lifecycle"], "session_open");
    assert_eq!(saved["completedProviderTurnId"], "provider-turn-1");
    runner.shutdown().unwrap();
}

#[test]
fn a_turn_goes_on_when_the_disk_is_away_for_a_second() {
    turn_while(&Machine::new(), Machine::away_and_back);
}

#[test]
fn a_save_that_went_to_the_disk_below_is_made_again() {
    turn_while(&Machine::new(), |machine| {
        machine.shows_the_disk_below_until_a_save("codex-provider-state.json");
    });
}

/// The Runner's own journal, saved while the disk does what `disk` says.
fn save_while(machine: &Machine, disk: impl Fn(&Machine) + Sync) {
    let store = DurableStateStore::new(&machine.state_dir()).unwrap();
    let (mut state, _) = store.load_or_create(&machine.config()).unwrap();
    state.reconnect_count = 7;
    std::thread::scope(|scope| {
        scope.spawn(|| disk(machine));
        while fs::read_link(machine.root.join("home")).unwrap() == machine.disks[0] {
            std::thread::yield_now();
        }
        store.save(&state).unwrap();
    });
    assert_eq!(machine.at_home("runner-state.json")["reconnectCount"], 7);
}

#[test]
fn the_journal_waits_for_a_disk_that_is_away_for_a_second() {
    save_while(&Machine::new(), Machine::away_and_back);
}

#[test]
fn a_journal_that_went_to_the_disk_below_is_saved_again() {
    save_while(&Machine::new(), |machine| {
        machine.shows_the_disk_below_until_a_save("runner-state.json");
    });
}

#[test]
fn a_home_that_moves_to_another_disk_for_good_is_saved_there_once() {
    // At the end of a restore the whole disk takes the place of the program's.
    let machine = Machine::new();
    let store = DurableStateStore::new(&machine.state_dir()).unwrap();
    let (mut state, _) = store.load_or_create(&machine.config()).unwrap();
    machine.show(&machine.disks[1]);
    state.reconnect_count = 1;
    store.save(&state).unwrap();
    // From then on a save costs no wait.
    let started = Instant::now();
    for count in 2..12 {
        state.reconnect_count = count;
        store.save(&state).unwrap();
    }
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "{:?}",
        started.elapsed()
    );
    let saved: Value = serde_json::from_slice(
        &fs::read(machine.disks[1].join("state/runner-state.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(saved["reconnectCount"], 11);
}

#[test]
fn a_disk_that_does_not_come_back_is_still_an_error() {
    let machine = Machine::new();
    let store = DurableStateStore::new(&machine.state_dir()).unwrap();
    let (state, _) = store.load_or_create(&machine.config()).unwrap();
    machine.show(&machine.root.join("nothing"));
    let started = Instant::now();
    store.save(&state).unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(25),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn the_first_save_of_a_runner_that_started_again_waits_as_well() {
    // The journal.
    let machine = Machine::new();
    let store = DurableStateStore::new(&machine.state_dir()).unwrap();
    store.load_or_create(&machine.config()).unwrap();
    let config = machine.as_after_a_restart();
    let store = DurableStateStore::new(&config.state_dir).unwrap();
    let (mut state, recovered) = store.load_or_create(&config).unwrap();
    assert!(recovered);
    state.reconnect_count = 7;
    while_away(&machine, || store.save(&state)).unwrap();
    assert_eq!(machine.at_home("runner-state.json")["reconnectCount"], 7);

    // The conversation.
    let machine = Machine::new();
    machine.prepared().shutdown().unwrap();
    let config = machine.as_after_a_restart();
    let mut runner = NativeProviderCommandExecutor::with_runner_config(&config.state_dir, &config);
    assert!(runner.poll_events().unwrap().is_empty());
    while_away(&machine, || send(&mut runner, 2, "session.open", json!({}))).unwrap();
    assert_eq!(
        machine.at_home("codex-provider-state.json")["lifecycle"],
        "session_open"
    );
    runner.shutdown().unwrap();
}

#[test]
fn a_disk_that_comes_back_with_an_older_save_of_this_runner_gets_the_new_one() {
    let machine = Machine::new();
    let store = DurableStateStore::new(&machine.state_dir()).unwrap();
    let (mut state, _) = store.load_or_create(&machine.config()).unwrap();
    let file = machine.disks[0].join("state/runner-state.json");
    let older = fs::read(&file).unwrap();
    for count in 1..4 {
        state.reconnect_count = count;
        store.save(&state).unwrap();
    }
    state.reconnect_count = 7;
    fs::write(&file, &older).unwrap();
    while_away(&machine, || store.save(&state)).unwrap();
    assert_eq!(machine.at_home("runner-state.json")["reconnectCount"], 7);

    // The conversation.
    let machine = Machine::new();
    let mut runner = machine.prepared();
    let file = machine.disks[0].join("state/codex-provider-state.json");
    let older = fs::read(&file).unwrap();
    send(&mut runner, 2, "session.open", json!({})).unwrap();
    fs::write(&file, &older).unwrap();
    while_away(&machine, || {
        send(&mut runner, 3, "turn.start", json!({"text": "Go on."}))
    })
    .unwrap();
    assert_eq!(
        machine.at_home("codex-provider-state.json")["activeProviderTurnId"],
        "provider-turn-1"
    );
    runner.shutdown().unwrap();
}

/// The path shows the disk below for longer than the wait for a steady one, and this Runner, alone, goes on saving there. Its home
/// then comes back with what it had saved on it before.
#[test]
fn a_home_that_comes_back_after_many_saves_on_the_disk_below_is_still_its_own() {
    let machine = Machine::new();
    let store = DurableStateStore::new(&machine.state_dir()).unwrap();
    let (mut state, _) = store.load_or_create(&machine.config()).unwrap();
    let mut save = |count: u64| {
        state.reconnect_count = count;
        store.save(&state)
    };
    save(1).unwrap();
    for time in 1..3 {
        machine.show(&machine.disks[1]);
        for count in 0..100 {
            save(time * 1_000 + count).unwrap();
        }
        machine.show(&machine.disks[0]);
        save(time * 1_000 + 500).unwrap();
        assert_eq!(
            machine.at_home("runner-state.json")["reconnectCount"],
            time * 1_000 + 500
        );
    }

    // The conversation.
    let machine = Machine::new();
    let mut runner = machine.opened();
    machine.show(&machine.disks[1]);
    // Every message is a turn, and every turn several saves.
    let mut turns = 0;
    let mut turn = |runner: &mut NativeProviderCommandExecutor| {
        turns += 1;
        send(runner, 2 + turns, "turn.start", json!({"text": "Go on."})).unwrap();
        let mut ended = false;
        while !ended {
            let events = runner.poll_events().unwrap();
            runner.acknowledge_events(events.len()).unwrap();
            ended = events
                .iter()
                .any(|event| event.event_type == "turn.completed");
        }
    };
    for _ in 0..40 {
        turn(&mut runner);
    }
    machine.show(&machine.disks[0]);
    turn(&mut runner);
    assert_eq!(
        machine.at_home("codex-provider-state.json")["completedProviderTurnId"],
        "provider-turn-41"
    );
    runner.shutdown().unwrap();
}

/// The same, and the home comes back as another mount: with its files, under a number that was never seen before. Twice.
#[test]
fn a_home_that_comes_back_under_another_number_is_still_its_own() {
    let machine = Machine::new();
    let device = |path: &Path| fs::metadata(path).map(|metadata| metadata.dev()).ok();
    let seen = machine.disks.each_ref().map(|disk| device(disk));
    let run = format!("/run/user/{}", fs::metadata(&machine.root).unwrap().uid());
    let Some(third) = [
        "/dev/shm",
        "/tmp",
        "/var/tmp",
        env!("CARGO_MANIFEST_DIR"),
        &run,
    ]
    .map(PathBuf::from)
    .into_iter()
    .find(|path| {
        let probe = path.join(format!(".runner-disk-probe-{}", uuid::Uuid::new_v4()));
        let writable = fs::write(&probe, b"").is_ok();
        let _ = fs::remove_file(&probe);
        writable && !seen.contains(&device(path))
    }) else {
        // The unit case next to the code needs one disk only.
        eprintln!("skipped: this test needs three disks");
        return;
    };
    let mounts = Machine {
        root: machine.root.join("mounts"),
        disks: [
            third.join(format!(".runner-disk-again-{}", uuid::Uuid::new_v4())),
            machine.root.join("mounts-second"),
        ],
    };
    // The home's files on the next mount.
    let mount = |from: &Path, to: &Path| {
        let (from, to) = (from.join("state"), to.join("state"));
        fs::create_dir_all(&to).unwrap();
        fs::set_permissions(&to, fs::Permissions::from_mode(0o700)).unwrap();
        for file in ["runner-state.json", "codex-provider-state.json"] {
            if from.join(file).exists() {
                fs::copy(from.join(file), to.join(file)).unwrap();
            }
        }
    };
    let saved = |disk: &Path| -> Value {
        serde_json::from_slice(&fs::read(disk.join("state/runner-state.json")).unwrap()).unwrap()
    };

    let store = DurableStateStore::new(&machine.state_dir()).unwrap();
    let (mut state, _) = store.load_or_create(&machine.config()).unwrap();
    let mut save = |count: u64| {
        state.reconnect_count = count;
        store.save(&state)
    };
    save(1).unwrap();
    // The first time the home comes back with a new number, the second time with its old one and what the new one held.
    let mut home = &machine.disks[0];
    for (time, next) in [(1, &mounts.disks[0]), (2, &machine.disks[0])] {
        machine.show(&machine.disks[1]);
        for count in 0..200 {
            save(time * 1_000 + count).unwrap();
        }
        mount(home, next);
        machine.show(next);
        save(time * 1_000 + 500).unwrap();
        assert_eq!(saved(next)["reconnectCount"], time * 1_000 + 500);
        home = next;
    }
    // What somebody else saved there is left alone all the same.
    machine.show(&machine.disks[1]);
    for count in 0..200 {
        save(3_000 + count).unwrap();
    }
    mount(home, &mounts.disks[0]);
    let mut foreign = saved(&mounts.disks[0]);
    foreign["reconnectCount"] = json!(77);
    fs::write(
        mounts.disks[0].join("state/runner-state.json"),
        serde_json::to_vec(&foreign).unwrap(),
    )
    .unwrap();
    machine.show(&mounts.disks[0]);
    save(3_500).unwrap_err();
    assert_eq!(saved(&mounts.disks[0])["reconnectCount"], 77);
}

/// Does `act` while the disk is away for a good second.
fn while_away<T>(machine: &Machine, act: impl FnOnce() -> T) -> T {
    machine.show(&machine.root.join("nothing"));
    std::thread::scope(|scope| {
        scope.spawn(|| {
            std::thread::sleep(AWAY);
            machine.show(&machine.disks[0]);
        });
        act()
    })
}
