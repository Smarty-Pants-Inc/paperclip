//! Ours (fork-only): the provider_process_exited diagnostic reports the
//! provider's exit as its streams show it, with no stderr text: how many stderr
//! lines and bytes the runner took for the turn (read during the turn, while
//! it waited for a reply, or still queued at the exit; each once), and whether
//! each reader reached the end of its stream. A later turn on the same warm
//! process, a compaction, and a run attached to the warm process each count
//! only their own lines. The stderr text is withheld everywhere it is saved.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor, PolledEvent};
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
/// provider_process_exited diagnostic's payload.
fn exit_after_turns(directory: &Path, config: CodexProviderConfig, turns: u64) -> Value {
    exit_after_turns_attaching(directory, config, turns, None, &[])
}

/// As `exit_after_turns`; before turn `attach_before` a new run attaches
/// to the warm process (run.attach), then the file `attached` is created and
/// the runner keeps polling for 500 ms before that turn starts.
fn exit_after_turns_attaching(
    directory: &Path,
    config: CodexProviderConfig,
    turns: u64,
    attach_before: Option<u64>,
    compactions: &[u64],
) -> Value {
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
    events
        .iter()
        .find(|event| event.payload["code"] == "provider_process_exited")
        .expect("the provider's exit is recorded")
        .payload
        .clone()
}

/// One turn on a provider that exits after the turn starts.
fn exit_after_one_turn(label: &str, script: &str) -> Value {
    let directory = temporary_directory(label);
    let config = scripted_provider_config(&directory, script);
    let exit = exit_after_turns(&directory, config, 1);
    let _ = fs::remove_dir_all(&directory);
    exit
}

fn streams(exit: &Value) -> (u64, u64, bool, bool) {
    let streams = &exit["streams"];
    (
        streams["stderrLines"].as_u64().unwrap_or(u64::MAX),
        streams["stderrBytes"].as_u64().unwrap_or(u64::MAX),
        streams["stdoutEof"] == true,
        streams["stderrEof"] == true,
    )
}

/// The diagnostic carries no stderr text: no tail field, and none of `texts`.
fn assert_no_stderr_text(exit: &Value, texts: &[&str]) {
    let saved = exit.to_string();
    assert!(
        exit.get("stderrTail").is_none() && texts.iter().all(|text| !saved.contains(text)),
        "the exit diagnostic carries no stderr text: {exit}"
    );
}

#[test]
fn a_stderr_line_read_during_the_turn_is_counted_not_kept() {
    // The fake app-server accepts the turn and exits; the wrapper then writes one
    // stderr line while its stdout stays open, so the runner's turn polling reads
    // that line long before the exit. Then the provider exits 1.
    let line = "[fixture] fatal provider error: written during the turn";
    let exit = exit_after_one_turn(
        "during-turn",
        &format!("\"$0\" \"$@\"; echo '{line}' >&2; sleep 1; exit 1"),
    );
    assert_eq!(
        streams(&exit),
        (1, line.len() as u64, true, true),
        "one stderr line counted, both streams ended: {exit}"
    );
    assert_eq!(exit["exitCode"], 1, "{exit}");
    assert_no_stderr_text(&exit, &["fatal provider error"]);
}

#[test]
fn a_stderr_line_read_while_waiting_for_a_reply_is_counted_once() {
    // The line is written before the provider answers anything, so the runner
    // reads it while it waits for a reply. It must be counted once, not twice.
    let line = "[fixture] startup note";
    let exit = exit_after_one_turn(
        "reply-wait",
        &format!("echo '{line}' >&2; \"$0\" \"$@\"; sleep 1; exit 1"),
    );
    assert_eq!(streams(&exit).0, 1, "counted once: {exit}");
    assert_eq!(streams(&exit).1, line.len() as u64, "{exit}");
    assert_no_stderr_text(&exit, &["startup note"]);
}

#[test]
fn a_long_stderr_line_counts_its_bytes_and_is_not_kept() {
    let exit = exit_after_one_turn(
        "long-line",
        &format!(
            "\"$0\" \"$@\"; echo '{}' >&2; sleep 1; exit 1",
            "L".repeat(600)
        ),
    );
    assert_eq!(streams(&exit), (1, 600, true, true), "{exit}");
    assert_no_stderr_text(&exit, &["LLLLLL"]);
}

/// A 1,000-byte startup line is read before the first turn; once the second
/// turn (a prompt or a compaction) has started, a 7-byte line arrives and the
/// provider exits 1. Returns the second turn's stderr bytes.
fn second_turn_stderr_bytes(label: &str, compactions: &[u64]) -> u64 {
    let directory = temporary_directory(label);
    let requests = directory.join("requests.log");
    let script = format!(
        "echo '{startup}' >&2; \
         exec 3<&0; \"$0\" \"$@\" <&3 3<&- & provider=$!; exec 3<&-; \
         until [ \"$(cat '{log}' 2>/dev/null | grep -cE '\"method\":\"(turn|thread/compact)/start\"')\" -ge 2 ]; do sleep 0.02; done; \
         echo 'turn 2!' >&2; sleep 0.3; kill $provider; wait $provider; exit 1",
        startup = "s".repeat(1000),
        log = requests.display()
    );
    let request_log = requests.to_string_lossy().into_owned();
    let config =
        scripted_provider_config_with(&directory, &script, &["--request-log", &request_log]);
    let exit = exit_after_turns_attaching(&directory, config, 2, None, compactions);
    let _ = fs::remove_dir_all(&directory);
    assert_no_stderr_text(&exit, &["ssssss", "turn 2!"]);
    streams(&exit).1
}

#[test]
fn a_later_prompt_turn_counts_only_its_own_stderr() {
    let bytes = second_turn_stderr_bytes("warm-turn", &[]);
    assert!(
        (7..1000).contains(&bytes),
        "turn 2 counts its own line and not the 1,000-byte line before turn 1: {bytes} bytes"
    );
}

#[test]
fn a_compaction_after_a_prompt_counts_only_its_own_stderr() {
    let bytes = second_turn_stderr_bytes("prompt-compact", &[2]);
    assert!((7..1000).contains(&bytes), "{bytes} bytes");
}

#[test]
fn a_prompt_after_a_compaction_counts_only_its_own_stderr() {
    let bytes = second_turn_stderr_bytes("compact-prompt", &[1]);
    assert!((7..1000).contains(&bytes), "{bytes} bytes");
}

#[test]
fn a_run_attached_to_the_warm_process_counts_only_its_own_stderr() {
    // Run 1 reads a 1,000-byte line during its turn. A new run then attaches to
    // the same process; a 300-byte line arrives after the attachment and before
    // its turn, and a 50-byte line during its turn, which ends with exit 1.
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
         {first}; echo '{run1}' >&2; \
         until [ -e '{attached}' ]; do sleep 0.02; done; echo '{after}' >&2; \
         {second}; echo '{own}' >&2; \
         sleep 0.3; kill $provider; wait $provider; exit 1",
        first = turn_starts(1),
        second = turn_starts(2),
        run1 = "r".repeat(1000),
        after = "a".repeat(300),
        own = "o".repeat(50),
        attached = attached.display()
    );
    let request_log = requests.to_string_lossy().into_owned();
    let config =
        scripted_provider_config_with(&directory, &script, &["--request-log", &request_log]);
    let exit = exit_after_turns_attaching(&directory, config, 2, Some(2), &[]);
    let _ = fs::remove_dir_all(&directory);
    let bytes = streams(&exit).1;
    assert!(
        (350..1000).contains(&bytes),
        "the attached run counts its own 300- and 50-byte lines, not run 1's 1,000-byte line: {bytes} bytes; {exit}"
    );
    assert_no_stderr_text(&exit, &["rrrrrr", "aaaaaa", "oooooo"]);
}
