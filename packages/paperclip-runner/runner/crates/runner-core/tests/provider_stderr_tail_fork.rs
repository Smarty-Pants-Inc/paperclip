//! Ours (fork-only): the provider_process_exited diagnostic's stderrTail keeps
//! the provider's stderr lines that the runner read DURING the turn, not only
//! the lines still queued when the exit is noticed. A line read while the
//! runner waited for a reply still appears exactly once. A later turn on the
//! same warm process reports only its own lines; a run attached to the warm
//! process reports nothing read for the earlier run; a compaction is a turn
//! like any other. Lines are never cut, and no later redaction of the tail
//! can cut it either.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{
    redact_diagnostic_text, Command, CommandExecutor, PolledEvent,
};
use paperclip_runner_core::provider_backend::CodexCommandExecutor;
use serde_json::{json, Value};

static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(1);

fn temporary_directory(label: &str) -> PathBuf {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-runner-stderr-tail-fork-{label}-{}-{}",
        std::process::id(),
        NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create stderr-tail test directory");
    directory
}

/// Runs the fake app-server (as `"$0" "$@"`) inside `script`.
fn scripted_provider_config(directory: &Path, script: &str) -> CodexProviderConfig {
    scripted_provider_config_with(directory, script, &["--exit-after-turn-start"])
}

fn scripted_provider_config_with(
    directory: &Path,
    script: &str,
    extra: &[&str],
) -> CodexProviderConfig {
    let fake = env!("CARGO_BIN_EXE_fake-codex-app-server");
    let mut args = vec![
        "-c".to_owned(),
        script.to_owned(),
        fake.to_owned(),
        "--state-file".to_owned(),
        directory
            .join("fake-state.json")
            .to_string_lossy()
            .into_owned(),
        "--call-log".to_owned(),
        directory.join("calls.log").to_string_lossy().into_owned(),
    ];
    args.extend(extra.iter().map(|value| (*value).to_owned()));
    CodexProviderConfig {
        provider: "codex".to_owned(),
        driver: "codex_app_server".to_owned(),
        provider_version: "fake-1".to_owned(),
        command: PathBuf::from("/bin/sh"),
        args,
        cwd: std::env::current_dir()
            .expect("resolve test cwd")
            .to_string_lossy()
            .into_owned(),
        model: Some("test-model".to_owned()),
        provider_session_id: None,
        instructions: "Stay inside the test workspace.".to_owned(),
        approval_policy: "never".to_owned(),
        externally_sandboxed: false,
        read_only: false,
        include_skill_instructions: None,
        conversation_mode: None,
    }
}

fn command(id: &str, sequence: u64, command_type: &str, payload: Value) -> Command {
    Command {
        schema: "paperclip.prp.command.v1".to_owned(),
        command_id: id.to_owned(),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-08-24T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    }
}

/// Starts `turns` turns on the scripted provider (each after the previous one
/// completed) and polls until its exit is recorded; returns the
/// provider_process_exited diagnostic's stderrTail.
fn stderr_tail_after_turns(directory: &Path, config: CodexProviderConfig, turns: u64) -> String {
    stderr_tail_after_turns_attaching(directory, config, turns, None, &[])
}

/// As `stderr_tail_after_turns`; before turn `attach_before` a new run attaches
/// to the warm process (run.attach), then the file `attached` is created and
/// the runner keeps polling for 500 ms before that turn starts.
fn stderr_tail_after_turns_attaching(
    directory: &Path,
    config: CodexProviderConfig,
    turns: u64,
    attach_before: Option<u64>,
    compactions: &[u64],
) -> String {
    let mut executor = CodexCommandExecutor::new(directory);
    executor
        .execute(&command(
            "prepare",
            1,
            "run.prepare",
            json!({"provider": config,
                "completionContract": {"revision": "contract-1", "criterionIds": ["output"]}}),
        ))
        .unwrap();
    executor
        .execute(&command("open", 2, "session.open", json!({})))
        .unwrap();
    let mut events: Vec<PolledEvent> = Vec::new();
    let mut sequence = 2;
    for turn in 1..=turns {
        if attach_before == Some(turn) {
            sequence += 1;
            executor
                .execute(&command(
                    "attach",
                    sequence,
                    "run.attach",
                    json!({"completionContract":
                        {"revision": "contract-1", "criterionIds": ["output"]}}),
                ))
                .expect("attach a new run to the warm provider");
            fs::write(directory.join("attached"), b"").unwrap();
            for _ in 0..50 {
                let batch = executor.poll_events().expect("poll the provider");
                executor.acknowledge_events(batch.len()).unwrap();
                events.extend(batch);
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
        }
        sequence += 1;
        executor
            .execute(&command(
                &format!("start-{turn}"),
                sequence,
                "turn.start",
                if compactions.contains(&turn) {
                    json!({"compact": true})
                } else {
                    json!({"text": "Run the step."})
                },
            ))
            .unwrap();
        let last = turn == turns;
        let mut done = false;
        for _ in 0..1000 {
            let batch = executor.poll_events().expect("poll the provider");
            executor.acknowledge_events(batch.len()).unwrap();
            done = batch.iter().any(|event| {
                if last {
                    event.payload["code"] == "provider_process_exited"
                } else {
                    event.event_type == "turn.completed"
                }
            });
            events.extend(batch);
            if done {
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(
            done,
            "turn {turn} reached its end; events: {:?}",
            events
                .iter()
                .map(|event| event.event_type.clone())
                .collect::<Vec<_>>()
        );
    }
    drop(executor);
    let exit = events
        .iter()
        .find(|event| event.payload["code"] == "provider_process_exited")
        .expect("the provider's exit is recorded");
    exit.payload["stderrTail"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

/// One turn on a provider that exits after the turn starts.
fn stderr_tail_after_exit(label: &str, script: &str) -> String {
    let directory = temporary_directory(label);
    let config = scripted_provider_config(&directory, script);
    let tail = stderr_tail_after_turns(&directory, config, 1);
    let _ = fs::remove_dir_all(&directory);
    tail
}

#[test]
fn a_stderr_line_read_during_the_turn_is_in_the_exit_diagnostic() {
    // The fake app-server accepts the turn and exits; the wrapper then writes one
    // stderr line while its stdout stays open, so the runner's turn polling reads
    // that line long before the exit. Then the provider exits 1.
    let tail = stderr_tail_after_exit(
        "during-turn",
        "\"$0\" \"$@\"; echo '[fixture] fatal provider error: written during the turn' >&2; sleep 1; exit 1",
    );
    assert!(
        tail.contains("[fixture] fatal provider error: written during the turn"),
        "the line read during the turn is kept; stderrTail: {tail:?}"
    );
}

#[test]
fn a_stderr_line_read_while_waiting_for_a_reply_appears_once() {
    // The line is written before the provider answers anything, so the runner
    // reads it while it waits for a reply. It must be reported once, not twice.
    let tail = stderr_tail_after_exit(
        "reply-wait",
        "echo '[fixture] startup note' >&2; \"$0\" \"$@\"; sleep 1; exit 1",
    );
    assert_eq!(
        tail.matches("[fixture] startup note").count(),
        1,
        "the line appears exactly once; stderrTail: {tail:?}"
    );
}

#[test]
fn a_later_turn_on_the_same_process_reports_only_its_own_stderr() {
    // A startup line is read before turn 1. Turn 1 completes on the same
    // process; once turn 2 has started, the wrapper writes a second line and
    // ends the provider with exit 1. Turn 2's diagnostic holds only turn 2's line.
    let directory = temporary_directory("warm-turn");
    let requests = directory.join("requests.log");
    let script = format!(
        "echo '[fixture] line from before turn 1' >&2; \
         exec 3<&0; \"$0\" \"$@\" <&3 3<&- & provider=$!; exec 3<&-; \
         until [ \"$(cat '{log}' 2>/dev/null | grep -c '\"method\":\"turn/start\"')\" -ge 2 ]; do sleep 0.02; done; \
         echo '[fixture] line from turn 2' >&2; sleep 0.3; kill $provider; wait $provider; exit 1",
        log = requests.display()
    );
    let request_log = requests.to_string_lossy().into_owned();
    let config =
        scripted_provider_config_with(&directory, &script, &["--request-log", &request_log]);
    let tail = stderr_tail_after_turns(&directory, config, 2);
    let _ = fs::remove_dir_all(&directory);
    assert!(
        tail.contains("[fixture] line from turn 2"),
        "turn 2's own line is kept; stderrTail: {tail:?}"
    );
    assert!(
        !tail.contains("[fixture] line from before turn 1"),
        "turn 1's lines are not reported for turn 2; stderrTail: {tail:?}"
    );
}

#[test]
fn a_run_attached_to_the_warm_process_reports_only_its_own_stderr() {
    // Run 1 reads a line during its turn. A new run then attaches to the same
    // process; a line arrives after the attachment and before its turn, and one
    // during its turn, which ends with exit 1. The new run's diagnostic holds
    // both of its own lines and none of run 1's.
    let directory = temporary_directory("warm-attach");
    let requests = directory.join("requests.log");
    let attached = directory.join("attached");
    let turn_starts = |count: u32| {
        format!(
            "until [ \"$(cat '{log}' 2>/dev/null | grep -c '\"method\":\"turn/start\"')\" -ge {count} ]; do sleep 0.02; done",
            log = requests.display()
        )
    };
    let script = format!(
        "exec 3<&0; \"$0\" \"$@\" <&3 3<&- & provider=$!; exec 3<&-; \
         {first}; echo '[fixture] line from run 1' >&2; \
         until [ -e '{attached}' ]; do sleep 0.02; done; echo '[fixture] line after the attachment' >&2; \
         {second}; echo '[fixture] line from the attached run' >&2; \
         sleep 0.3; kill $provider; wait $provider; exit 1",
        first = turn_starts(1),
        second = turn_starts(2),
        attached = attached.display()
    );
    let request_log = requests.to_string_lossy().into_owned();
    let config =
        scripted_provider_config_with(&directory, &script, &["--request-log", &request_log]);
    let tail = stderr_tail_after_turns_attaching(&directory, config, 2, Some(2), &[]);
    let _ = fs::remove_dir_all(&directory);
    for own in [
        "[fixture] line after the attachment",
        "[fixture] line from the attached run",
    ] {
        assert!(
            tail.contains(own),
            "the attached run's own line {own:?} is kept; stderrTail: {tail:?}"
        );
    }
    assert!(
        !tail.contains("[fixture] line from run 1"),
        "run 1's line is not reported for the attached run; stderrTail: {tail:?}"
    );
}

#[test]
fn the_tail_keeps_whole_lines_and_withholds_a_long_one() {
    // 30 numbered lines of 200 bytes (about 6 KiB) exceed the 4 KiB tail, and
    // one 600-byte line exceeds the per-line bound. The tail holds only whole
    // lines, the newest ones, and the long line as a length-only marker.
    let line = |n: u32| format!("[fixture] {n:03} {}", "w".repeat(186));
    let mut script = String::from("\"$0\" \"$@\"; ");
    script.push_str(&format!("echo '{}' >&2; ", "L".repeat(600)));
    for n in 0..30 {
        script.push_str(&format!("echo '{}' >&2; ", line(n)));
    }
    script.push_str("sleep 1; exit 1");
    let tail = stderr_tail_after_exit("whole-lines", &script);
    assert!(
        tail.len() <= 4096,
        "the tail fits 4 KiB; {} bytes",
        tail.len()
    );
    assert!(
        tail.contains(&line(29)),
        "the newest line is kept; stderrTail: {tail:?}"
    );
    for kept in tail.split('\n') {
        assert!(
            (0..30).any(|n| kept == line(n)) || kept.starts_with("[stderr line of"),
            "every kept line is whole ({kept:?}); stderrTail: {tail:?}"
        );
    }
    assert!(
        !tail.contains("LLLL"),
        "the long line is not cut; stderrTail: {tail:?}"
    );
}

#[test]
fn a_long_line_is_withheld_with_its_length() {
    let script = format!(
        "\"$0\" \"$@\"; echo '{}' >&2; echo '[fixture] short reason' >&2; sleep 1; exit 1",
        "L".repeat(600)
    );
    let tail = stderr_tail_after_exit("withheld", &script);
    assert!(
        tail.contains("[stderr line of 600 bytes withheld]")
            && tail.contains("[fixture] short reason")
            && !tail.contains("LLLL"),
        "the long line is a marker and the short one is whole; stderrTail: {tail:?}"
    );
}

/// A startup line is read before the first turn; once the second turn (a
/// prompt or a compaction) has started, a second line arrives and the provider
/// exits 1. Returns the second turn's stderrTail.
fn stderr_tail_of_second_turn(label: &str, compactions: &[u64]) -> String {
    let directory = temporary_directory(label);
    let requests = directory.join("requests.log");
    let script = format!(
        "echo '[fixture] line from before turn 1' >&2; \
         exec 3<&0; \"$0\" \"$@\" <&3 3<&- & provider=$!; exec 3<&-; \
         until [ \"$(cat '{log}' 2>/dev/null | grep -cE '\"method\":\"(turn|thread/compact)/start\"')\" -ge 2 ]; do sleep 0.02; done; \
         echo '[fixture] line from turn 2' >&2; sleep 0.3; kill $provider; wait $provider; exit 1",
        log = requests.display()
    );
    let request_log = requests.to_string_lossy().into_owned();
    let config =
        scripted_provider_config_with(&directory, &script, &["--request-log", &request_log]);
    let tail = stderr_tail_after_turns_attaching(&directory, config, 2, None, compactions);
    let _ = fs::remove_dir_all(&directory);
    tail
}

#[test]
fn a_compaction_after_a_prompt_reports_only_its_own_stderr() {
    let tail = stderr_tail_of_second_turn("prompt-compact", &[2]);
    assert!(
        tail.contains("[fixture] line from turn 2")
            && !tail.contains("[fixture] line from before turn 1"),
        "the compaction reports only its own line; stderrTail: {tail:?}"
    );
}

#[test]
fn a_prompt_after_a_compaction_reports_only_its_own_stderr() {
    let tail = stderr_tail_of_second_turn("compact-prompt", &[1]);
    assert!(
        tail.contains("[fixture] line from turn 2")
            && !tail.contains("[fixture] line from before turn 1"),
        "the prompt reports only its own line; stderrTail: {tail:?}"
    );
}

#[test]
fn a_later_redaction_of_the_tail_does_not_cut_it() {
    // Ten lines joined to exactly 4,096 bytes. Redacted as a whole, as each
    // later save of the event redacts its strings, "token:" then "x" across
    // the line break grows the text past 4 KiB, and a cut there would split
    // the last line. The tail must already be what that redaction keeps.
    let marker = "Tm3Qx8Vb2Nc7Lw4Hp9Rk1Zs6Yd5Fj0GaUeOiByCtXqWvMnPlKjHgFdSaZxCvBnM1";
    assert_eq!(marker.len(), 64);
    let last = format!("{}{marker}", "e".repeat(432));
    let mut lines = vec!["token:".to_owned(), "x".to_owned()];
    lines.extend((0..7).map(|_| "f".repeat(512)));
    lines.push(last.clone());
    assert_eq!(lines.join("\n").len(), 4096);
    let directory = temporary_directory("later-redaction");
    let file = directory.join("lines");
    fs::write(&file, format!("{}\n", lines.join("\n"))).unwrap();
    let script = format!(
        "\"$0\" \"$@\"; cat '{}' >&2; sleep 1; exit 1",
        file.display()
    );
    let config = scripted_provider_config(&directory, &script);
    let tail = stderr_tail_after_turns(&directory, config, 1);
    let _ = fs::remove_dir_all(&directory);
    let saved = redact_diagnostic_text(&tail);
    assert!(
        saved.len() <= 4096 && !saved.contains("[truncated]") && saved.ends_with(&last),
        "a later redaction keeps the tail whole and its last line complete; \
         stderrTail: {} bytes, redacted again: {} bytes ending {:?}",
        tail.len(),
        saved.len(),
        &saved[saved.len().saturating_sub(80)..]
    );
}
