// Fork: a Runner that cannot bind its port leaves nothing behind. It used to write and save `runner.reconciled` first, so
// every start on a taken port left one more event that no controller had received, and after a few of them the saved
// conversation counted as unsettled and was given up. The real program, started again on its own saved state.
#![cfg(unix)]
use std::fs;
use std::io::ErrorKind;
use std::net::{TcpListener, TcpStream};
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

/// A hang guard only; every wait below ends on the Runner's own act.
const GUARD: Duration = Duration::from_secs(30);

struct Session {
    directory: PathBuf,
    port: u16,
}

impl Drop for Session {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

struct Runner(Child);

impl Drop for Runner {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Session {
    fn start(&self) -> Runner {
        Runner(
            Command::new(env!("CARGO_BIN_EXE_paperclip-runnerd"))
                .env(
                    "PAPERCLIP_RUNNER_BOOTSTRAP_TICKET",
                    "fixture-bootstrap-ticket",
                )
                .args([
                    "--listen-address",
                    "127.0.0.1",
                    "--listen-port",
                    &self.port.to_string(),
                    "--listen-path",
                    "/api/runner/v1/connect/run_1",
                    "--state-dir",
                    self.directory.to_str().unwrap(),
                    "--runner-id",
                    "runner",
                    "--environment-lease-id",
                    "lease",
                    "--run-id",
                    "run_1",
                    "--session-id",
                    "session",
                    "--turn-id",
                    "turn",
                    "--item-id",
                    "item",
                    "--runner-version",
                    "0.0.0",
                    "--runner-digest",
                    &format!("sha256:{}", "a".repeat(64)),
                    "--max-runtime-ms",
                    "60000",
                ])
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        )
    }

    /// The first start of a session, up to its open port.
    fn first() -> (Self, Runner) {
        for _ in 0..10 {
            let port = TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port();
            let directory =
                std::env::temp_dir().join(format!("runner-port-taken-{}", uuid::Uuid::new_v4()));
            fs::create_dir(&directory).unwrap();
            fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
            let session = Self { directory, port };
            let mut runner = session.start();
            if session.listens(&mut runner) {
                return (session, runner);
            }
            // Another process took the free port in between; take another one.
        }
        panic!("no free port in ten tries");
    }

    /// Waits until this Runner accepts a connection, or ends.
    fn listens(&self, runner: &mut Runner) -> bool {
        let deadline = Instant::now() + GUARD;
        loop {
            if runner.0.try_wait().unwrap().is_some() {
                return false;
            }
            if TcpStream::connect(("127.0.0.1", self.port)).is_ok() {
                return true;
            }
            assert!(
                Instant::now() < deadline,
                "the Runner neither listened nor ended"
            );
            std::thread::yield_now();
        }
    }

    /// Another process takes the port. A connection to the Runner that just ended can keep it for a moment.
    fn hold_port(&self) -> TcpListener {
        let deadline = Instant::now() + GUARD;
        loop {
            match TcpListener::bind(("127.0.0.1", self.port)) {
                Ok(holder) => return holder,
                Err(error) => assert!(
                    error.kind() == ErrorKind::AddrInUse && Instant::now() < deadline,
                    "the port stayed taken: {error}"
                ),
            }
            std::thread::yield_now();
        }
    }

    fn state(&self) -> Value {
        let file = fs::read_dir(&self.directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.ends_with("runner-state.json"))
            .expect("the Runner saved its state");
        serde_json::from_slice(&fs::read(file).unwrap()).unwrap()
    }

    /// The events no controller has received yet.
    fn unreceived(&self) -> Vec<String> {
        self.state()["outbox"]
            .as_array()
            .unwrap()
            .iter()
            .map(|event| event["eventType"].as_str().unwrap().to_owned())
            .collect()
    }

    fn refused_starts(&self, starts: usize) {
        for start in 1..=starts {
            let mut runner = self.start();
            let status = runner.0.wait().unwrap();
            assert!(
                !status.success(),
                "start {start} ran on a port that is taken"
            );
        }
    }
}

#[test]
fn starts_on_a_port_another_process_holds_leave_no_event_behind() {
    let (session, runner) = Session::first();
    drop(runner);
    let before = session.state();
    let holder = session.hold_port();
    session.refused_starts(3);
    assert_eq!(session.unreceived(), Vec::<String>::new());
    let after = session.state();
    for field in [
        "nextSourceSeq",
        "ackedSourceSeq",
        "reconnectCount",
        "lifecycle",
    ] {
        assert_eq!(after[field], before[field], "{field}");
    }

    // The start that gets the port says once that it restored the session.
    drop(holder);
    let mut runner = session.start();
    assert!(session.listens(&mut runner));
    let deadline = Instant::now() + GUARD;
    while session.unreceived().is_empty() {
        assert!(
            Instant::now() < deadline,
            "the restored Runner said nothing"
        );
        std::thread::yield_now();
    }
    assert_eq!(session.unreceived(), ["runner.reconciled"]);
}

#[test]
fn a_second_runner_on_the_same_session_leaves_the_living_one_as_it_was() {
    let (session, mut living) = Session::first();
    session.refused_starts(3);
    assert_eq!(session.unreceived(), Vec::<String>::new());
    assert!(living.0.try_wait().unwrap().is_none());
    assert!(TcpStream::connect(("127.0.0.1", session.port)).is_ok());
}
