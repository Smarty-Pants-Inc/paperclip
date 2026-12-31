// Fork: a provider that ends in the middle of a turn has often written its reason on stderr. The exit diagnostic says which of
// our Pi driver's own fixed endings that was, by a name from a closed list, and how many lines there were. It holds no text of
// the provider.
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor, DurableRunnerConfig, PolledEvent};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use serde_json::{json, Value};

const BACKLOG: &str = "Pi event backlog exceeded 4 MiB";
const FRAME: &str = "Pi facade output frame exceeded its 4 MiB frame limit";
// Made up, for the text around an ending: no piece of it may appear in what the Runner reports or saves.
const MARK: &str = "quietharborlantern";

fn durable_config(directory: &Path) -> DurableRunnerConfig {
    DurableRunnerConfig {
        connect_url: "ws://127.0.0.1:3000/runner".to_owned(),
        ca_bundle_path: None,
        state_dir: directory.to_path_buf(),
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
        max_runtime: Duration::from_secs(5),
        turn_scoped: false,
        controller_silence: paperclip_runner_core::durable::DEFAULT_CONTROLLER_SILENCE,
    }
}

fn command(id: &str, sequence: u64, command_type: &str, payload: Value) -> Command {
    Command {
        schema: format!("paperclip.prp.command.v{}", 1),
        command_id: id.to_owned(),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-12-25T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    }
}

fn files_under(directory: &Path, found: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(directory).expect("read a folder of the run") {
        let path = entry.expect("an entry of the run's folder").path();
        if path.is_dir() {
            files_under(&path, found);
        } else {
            found.push(path);
        }
    }
}

/// One Pi turn whose provider writes `words` on stderr and exits 1. Returns the exit diagnostic; no event of the run and no file
/// that the Runner kept, before or after its shutdown, may hold a piece of the marked text.
fn exit_after(provider: &str, words: &[u8]) -> Value {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let root = std::env::temp_dir().join(format!(
        "paperclip-runner-pi-last-words-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    let directory = root.join("state");
    fs::create_dir_all(&directory).expect("create the run's folder");
    let words_file = root.join("words");
    fs::write(&words_file, words).expect("write the provider's words");
    let config: CodexProviderConfig = serde_json::from_value(json!({
        "provider": provider,
        "driver": if provider == "pi_rpc" { "pi_rpc" } else { "codex_app_server" },
        "providerVersion": if provider == "pi_rpc" { concat!("pi-rpc-v", 1) } else { "fixture" },
        "command": "node",
        "args": [
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/pi-last-words.fork.mjs"),
            words_file,
            env!("CARGO_BIN_EXE_fake-codex-app-server"),
            "--state-file", directory.join("fake-state.json"),
            "--call-log", directory.join("calls.log"),
        ],
        "cwd": directory, "model": "openai/fixture",
    }))
    .expect("a provider config");
    let mut executor =
        CodexCommandExecutor::with_runner_config(&directory, &durable_config(&directory));
    for (sequence, kind, payload) in [
        (1, "run.prepare", json!({"provider": config})),
        (2, "session.open", json!({})),
        (3, "turn.start", json!({"text": "Work."})),
    ] {
        executor
            .execute(&command(kind, sequence, kind, payload))
            .unwrap();
    }

    let mut events: Vec<PolledEvent> = Vec::new();
    let mut kept = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(120);
    while !events
        .iter()
        .any(|event| event.event_type == "session.failed")
    {
        assert!(
            Instant::now() < deadline,
            "the provider's exit was not reported"
        );
        let batch = executor.poll_events().unwrap();
        if !batch.is_empty() {
            // The state as it stands while these events wait to be taken.
            files_under(&directory, &mut kept);
            for path in kept.drain(..) {
                assert_no_piece(
                    &path.display().to_string(),
                    &fs::read(&path).unwrap_or_default(),
                );
            }
        }
        executor.acknowledge_events(batch.len()).unwrap();
        events.extend(batch);
        std::thread::yield_now();
    }
    executor.shutdown().unwrap();
    files_under(&directory, &mut kept);
    assert!(!kept.is_empty());
    for path in kept {
        assert_no_piece(&path.display().to_string(), &fs::read(&path).unwrap());
    }
    for event in &events {
        assert_no_piece(&event.event_type, event.payload.to_string().as_bytes());
    }
    let exit = events
        .into_iter()
        .find(|event| event.payload["code"] == "provider_process_exited")
        .expect("the exit diagnostic")
        .payload;
    assert!(exit.get("stderrTail").is_none());
    exit
}

fn assert_no_piece(place: &str, bytes: &[u8]) {
    let text = String::from_utf8_lossy(bytes);
    for start in 0..=MARK.len() - 6 {
        let piece = &MARK[start..start + 6];
        assert!(
            !text.contains(piece),
            "{place} holds {piece:?} of the marked text"
        );
    }
}

fn last_words(name: &str, lines: u64) -> Value {
    json!({"name": name, "lines": lines, "exitCode": 1})
}

#[test]
fn an_ending_that_the_driver_wrote_during_the_turn_is_named() {
    let exit = exit_after("pi_rpc", format!("{BACKLOG}\n").as_bytes());
    assert_eq!(exit["lastWords"], last_words("event_backlog", 1), "{exit}");
    assert_eq!(exit["exitCode"], 1);
    assert_eq!(exit["message"], "provider_process_exited (event_backlog)");
    let exit = exit_after(
        "pi_rpc",
        format!("[pi] a notice\n{FRAME}\n[pi] output drain failed\n").as_bytes(),
    );
    // The first ending is the cause; the ones behind it follow from it.
    assert_eq!(exit["lastWords"], last_words("frame_limit", 3), "{exit}");
}

#[test]
fn a_line_with_more_than_the_ending_is_only_counted_and_never_kept() {
    let line = |text: String| exit_after("pi_rpc", text.as_bytes())["lastWords"].clone();
    // Before it, behind it, inside it; then the same without a line break at the end.
    assert_eq!(line(format!("{MARK} {BACKLOG}\n")), last_words("other", 1));
    assert_eq!(line(format!("{BACKLOG} {MARK}\n")), last_words("other", 1));
    assert_eq!(
        line(format!("Pi event {MARK} backlog exceeded 4 MiB\n")),
        last_words("other", 1)
    );
    assert_eq!(line(format!("{BACKLOG} {MARK}")), last_words("other", 1));
    // On lines of its own around it: the name, and nothing else of any line.
    assert_eq!(
        line(format!("{MARK}\n{BACKLOG}\n{MARK}")),
        last_words("event_backlog", 3)
    );
}

#[test]
fn many_lines_are_counted_and_do_not_hide_the_ending() {
    let noise = format!("[pi] {MARK}\n").repeat(3000);
    let exit = exit_after("pi_rpc", format!("{BACKLOG}\n{noise}").as_bytes());
    assert_eq!(
        exit["lastWords"],
        last_words("event_backlog", 3001),
        "{exit}"
    );
    let exit = exit_after("pi_rpc", format!("{noise}{BACKLOG}\n").as_bytes());
    assert_eq!(
        exit["lastWords"],
        last_words("event_backlog", 3001),
        "{exit}"
    );
    let exit = exit_after("pi_rpc", &[noise.as_bytes(), &[0xff, 0xfe, b'\n']].concat());
    assert_eq!(exit["lastWords"], last_words("other", 3001), "{exit}");
}

#[test]
fn a_silent_exit_and_another_providers_words_have_no_name() {
    assert_eq!(
        exit_after("pi_rpc", b"")["lastWords"],
        last_words("other", 0)
    );
    let exit = exit_after("codex", format!("{BACKLOG}\n{MARK}\n").as_bytes());
    assert_eq!(exit["lastWords"], last_words("other", 2), "{exit}");
}

#[test]
fn only_fixed_driver_endings_get_a_name() {
    for (sentence, name) in [
        ("Pi facade output stalled: its reader took nothing for 300 seconds with the backlog at its bound", "output_stalled"),
        ("[pi] output drain failed", "output_drain"),
        ("[pi] shutdown failed", "shutdown"),
        ("Invalid Pi facade JSON-RPC input", "input_invalid"),
        ("Pi RPC record exceeds 8 MiB", "input_limit"),
        ("Pi exited unexpectedly (SIGKILL)", "pi_exited"),
        ("Pi exited unexpectedly (255)", "pi_exited"),
        ("Pi exited unexpectedly (256)", "other"),
        ("Pi exited unexpectedly (+1)", "other"),
        ("Pi exited unexpectedly (01)", "other"),
        ("Pi exited unexpectedly (SIGOTHER)", "other"),
    ] {
        let exit = exit_after("pi_rpc", sentence.as_bytes());
        assert_eq!(exit["lastWords"], last_words(name, 1), "{sentence}");
    }
}

#[test]
fn an_uncaught_error_is_named_by_the_fixed_head_of_its_line() {
    // The driver writes the error, its stack and Pi's own last lines as one line, without a break at its end; what its shutdown
    // still says lands on the same line.
    let line = |sentence: &str| {
        format!(
            "[pi] fatal proxy error: Error: {sentence} Error: {sentence}     at push (/pack/{MARK}.cjs:1:1) [pi] pi stderr tail (1 lines): {MARK} [pi] output drain failed\n"
        )
    };
    let exit = exit_after("pi_rpc", line(BACKLOG).as_bytes());
    assert_eq!(exit["lastWords"], last_words("event_backlog", 1), "{exit}");
    let exit = exit_after("pi_rpc", line(FRAME).trim_end().as_bytes());
    assert_eq!(exit["lastWords"], last_words("frame_limit", 1), "{exit}");
    // A longer sentence, or one that isn't in the list, is an uncaught error without a name.
    let exit = exit_after("pi_rpc", line(&format!("{BACKLOG} {MARK}")).as_bytes());
    assert_eq!(exit["lastWords"], last_words("other", 1), "{exit}");
    let exit = exit_after("codex", line(BACKLOG).as_bytes());
    assert_eq!(exit["lastWords"], last_words("other", 1), "{exit}");
}
