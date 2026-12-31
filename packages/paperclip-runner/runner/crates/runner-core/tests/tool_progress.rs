// Fork: a command that runs reports up to ten times a second, each time with its whole output so far, and each report was one
// event for good. Now at most one goes out every 300 ms for each tool by default, the newest, and nothing is lost: a report that the
// next one does not contain goes out, pieces of output go out as they come, and the last state goes out before the command
// ends, before its turn ends, fails or is stopped, and before the Runner rests.
// The real Runner executor and a provider process (tests/fixtures/tool-progress.fork.mjs) that writes down what it reports.
#![cfg(unix)]
use std::fs;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use paperclip_runner_core::durable::{
    Command, CommandExecution, CommandExecutor, DurableRunnerConfig, DurableRunnerError,
    PolledEvent, DEFAULT_CONTROLLER_SILENCE,
};
use paperclip_runner_core::native_provider_backend::NativeProviderCommandExecutor;
use serde_json::{json, Value};

/// A hang guard only; every wait below ends on an event.
const GUARD: Duration = Duration::from_secs(120);
const PROGRESSED: &str = "tool.execution.progressed";

struct Conversation {
    provider: &'static str,
    directory: PathBuf,
}

impl Drop for Conversation {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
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
        issued_at: "2026-12-28T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    })
}

impl Conversation {
    fn new(provider: &'static str, plan: Value) -> Self {
        static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let directory = std::env::temp_dir().join(format!(
            "paperclip-runner-tool-progress-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).unwrap();
        fs::write(directory.join("plan.json"), plan.to_string()).unwrap();
        Self {
            provider,
            directory,
        }
    }

    fn runner(&self) -> NativeProviderCommandExecutor {
        NativeProviderCommandExecutor::with_runner_config(
            &self.directory,
            &DurableRunnerConfig {
                connect_url: "ws://127.0.0.1:3000/runner".to_owned(),
                ca_bundle_path: None,
                state_dir: self.directory.clone(),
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
                max_runtime: Duration::from_secs(300),
                turn_scoped: false,
                controller_silence: DEFAULT_CONTROLLER_SILENCE,
            },
        )
    }

    /// A Runner whose first turn, with the plan's commands, has just begun, and a time before that.
    fn started(&self) -> (NativeProviderCommandExecutor, Instant) {
        let node = std::process::Command::new("node")
            .args(["-p", "process.execPath"])
            .output()
            .unwrap();
        let node = String::from_utf8(node.stdout).unwrap().trim().to_owned();
        let fixture =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/tool-progress.fork.mjs");
        let mut profile = json!({
            "command": node, "args": [fixture, self.directory], "cwd": self.directory, "model": "example/model",
            "instructions": "Answer the person.", "approvalPolicy": "never",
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
        let mut runner = self.runner();
        send(
            &mut runner,
            1,
            "run.prepare",
            json!({"provider": profile, "completionContract": {"revision": "1", "criterionIds": ["checks"]}}),
        )
        .unwrap();
        send(&mut runner, 2, "session.open", json!({})).unwrap();
        let before = Instant::now();
        send(
            &mut runner,
            3,
            "turn.start",
            json!({"text": "Run the checks."}),
        )
        .unwrap();
        (runner, before)
    }

    /// What the provider wrote down before it said it, oldest first.
    fn reports(&self) -> Vec<Value> {
        fs::read_to_string(self.directory.join("reports.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn outputs(&self, tool: &str) -> Vec<String> {
        self.reports()
            .iter()
            .filter(|report| report["id"] == tool)
            .map(|report| report["output"].as_str().unwrap().to_owned())
            .collect()
    }

    fn saved_events(&self) -> Vec<PolledEvent> {
        let saved: Value = serde_json::from_slice(
            &fs::read(self.directory.join("codex-provider-state.json")).unwrap(),
        )
        .unwrap();
        serde_json::from_value(saved["pendingEvents"].clone()).unwrap()
    }
}

/// Everything the Runner hands out, with its time, until `done` says so. Returns the longest pause between two looks.
fn collect(
    runner: &mut NativeProviderCommandExecutor,
    events: &mut Vec<(Instant, PolledEvent)>,
    mut done: impl FnMut(&[(Instant, PolledEvent)]) -> bool,
) -> Duration {
    let deadline = Instant::now() + GUARD;
    let (mut looked, mut pause) = (Instant::now(), Duration::ZERO);
    while !done(events) {
        assert!(Instant::now() < deadline, "the awaited event did not come");
        pause = pause.max(looked.elapsed());
        looked = Instant::now();
        let batch = runner.poll_events().unwrap();
        if batch.is_empty() {
            std::thread::yield_now();
            continue;
        }
        runner.acknowledge_events(batch.len()).unwrap();
        let now = Instant::now();
        events.extend(batch.into_iter().map(|event| (now, event)));
    }
    pause
}

fn seen(event_type: &'static str) -> impl FnMut(&[(Instant, PolledEvent)]) -> bool {
    move |events| {
        events
            .iter()
            .any(|(_, event)| event.event_type == event_type)
    }
}

/// The rows of one tool's running state.
fn rows(events: &[(Instant, PolledEvent)], tool: &str) -> Vec<String> {
    events
        .iter()
        .filter(|(_, event)| event.event_type == PROGRESSED && event.payload["executionId"] == tool)
        .map(|(_, event)| event.payload["output"].as_str().unwrap().to_owned())
        .collect()
}

/// Every report is a row, or the next row holds it whole. The last report is the last row.
fn assert_nothing_missing(rows: &[String], reports: &[String]) {
    let mut row = rows.iter().peekable();
    for (index, report) in reports.iter().enumerate() {
        let next = row
            .peek()
            .unwrap_or_else(|| panic!("report {index} is not in any row"));
        assert!(
            next.starts_with(report.as_str()),
            "report {index} is missing:\n{report}\nbefore\n{next}"
        );
        // It went out here, unless the same or a longer output follows and that one did.
        if *next == report && reports.get(index + 1).is_none_or(|next| next != report) {
            row.next();
        }
    }
    let left: Vec<_> = row.collect();
    assert!(left.is_empty(), "rows nobody reported: {left:?}");
}

/// The Runner's own default, in ms.
const INTERVAL: u64 = 300;

/// At most one row in each interval, the first at once and one more at the end, however slow the host is.
fn allowed(took: Duration) -> usize {
    2 + usize::try_from(took.as_millis() / u128::from(INTERVAL)).unwrap()
}

/// So many rows have to come while the tool reports, less only by the pauses this host made.
fn needed(run: &Conversation, tool: &str, pause: Duration) -> usize {
    let at: Vec<u64> = run
        .reports()
        .iter()
        .filter(|report| report["id"] == tool)
        .map(|report| report["at"].as_u64().unwrap())
        .collect();
    let silence = at.windows(2).map(|two| two[1] - two[0]).max().unwrap();
    let every = INTERVAL + u64::try_from(pause.as_millis()).unwrap() + silence;
    usize::try_from((at[at.len() - 1] - at[0]) / every).unwrap()
}

fn position(events: &[(Instant, PolledEvent)], event_type: &str, tool: &str) -> usize {
    events
        .iter()
        .rposition(|(_, event)| {
            event.event_type == event_type
                && (tool.is_empty() || event.payload["executionId"] == tool)
        })
        .unwrap_or_else(|| panic!("no {event_type} of {tool}"))
}

/// The server acknowledges only an unbroken line, so no number may be left out.
fn assert_unbroken(events: &[(Instant, PolledEvent)]) {
    let numbers: Vec<u64> = events
        .iter()
        .map(|(_, event)| {
            let id = &event.executor_event_id;
            id[id.rfind(|c: char| !c.is_ascii_digit()).unwrap() + 1..]
                .parse()
                .unwrap()
        })
        .collect();
    let first = numbers[0];
    assert_eq!(
        numbers,
        (first..first + numbers.len() as u64).collect::<Vec<_>>()
    );
}

#[test]
fn a_growing_output_goes_out_once_in_each_interval_with_its_newest_state() {
    let run = Conversation::new(
        "pi_rpc",
        json!({"tools": [{"id": "grows", "count": 110, "output": "grows"}], "end": "completed"}),
    );
    let (mut runner, started) = run.started();
    let mut events = Vec::new();
    let pause = collect(&mut runner, &mut events, seen("turn.completed"));
    let took = started.elapsed();
    runner.shutdown().unwrap();

    let (rows, reports) = (rows(&events, "grows"), run.outputs("grows"));
    println!("grows: {} reports, {} rows", reports.len(), rows.len());
    assert_eq!(reports.len(), 110);
    assert!(rows.len() <= allowed(took), "{} rows", rows.len());
    assert!(
        rows.len() > needed(&run, "grows", pause),
        "{} rows",
        rows.len()
    );
    assert_eq!(rows[0], "", "the first report goes out at once");
    assert_nothing_missing(&rows, &reports);
    // The end: the last state, then `completed` with the same output letter for letter.
    let completed = position(&events, "tool.execution.completed", "grows");
    assert!(position(&events, PROGRESSED, "grows") < completed);
    assert_eq!(rows.last(), reports.last());
    assert_eq!(
        events[completed].1.payload["output"],
        json!(reports.last().unwrap())
    );
    assert_unbroken(&events);
}

#[test]
fn an_output_that_does_not_change_still_goes_out_once_in_each_interval() {
    let run = Conversation::new(
        "pi_rpc",
        json!({"tools": [{"id": "same", "count": 105, "output": "same"}], "end": "completed"}),
    );
    let (mut runner, started) = run.started();
    let mut events = Vec::new();
    let pause = collect(&mut runner, &mut events, seen("turn.completed"));
    let took = started.elapsed();
    runner.shutdown().unwrap();

    let rows = rows(&events, "same");
    println!("same: 105 reports, {} rows", rows.len());
    assert!(rows.len() <= allowed(took), "{} rows", rows.len());
    // The watchdog for silent runs lives on these.
    let needed = needed(&run, "same", pause);
    println!("same: more than {needed} needed");
    assert!(rows.len() > needed, "{} rows", rows.len());
    assert!(rows.iter().all(|row| row == &rows[0]));
    assert_unbroken(&events);
}

#[test]
fn an_output_that_does_not_hold_the_earlier_one_loses_nothing() {
    let run = Conversation::new(
        "pi_rpc",
        json!({"tools": [
            {"id": "window", "count": 30, "output": "window"},
            {"id": "grows", "count": 30, "output": "grows"},
        ], "end": "completed"}),
    );
    let (mut runner, started) = run.started();
    let mut events = Vec::new();
    collect(&mut runner, &mut events, seen("turn.completed"));
    let took = started.elapsed();
    runner.shutdown().unwrap();

    assert_eq!(rows(&events, "window"), run.outputs("window"));
    let grows = rows(&events, "grows");
    assert!(grows.len() <= allowed(took), "{} rows", grows.len());
    assert_nothing_missing(&grows, &run.outputs("grows"));
    assert_unbroken(&events);
}

#[test]
fn pieces_of_output_all_go_out_in_their_order() {
    let run = Conversation::new(
        "codex",
        json!({"tools": [
            {"id": "pieces", "count": 30, "output": "pieces"},
            {"id": "grows", "count": 30, "output": "grows"},
        ], "end": "completed"}),
    );
    let (mut runner, started) = run.started();
    let mut events = Vec::new();
    collect(&mut runner, &mut events, seen("turn.completed"));
    let took = started.elapsed();
    runner.shutdown().unwrap();

    let pieces: Vec<_> = events
        .iter()
        .filter(|(_, event)| {
            event.event_type == PROGRESSED && event.payload["executionId"] == "pieces"
        })
        .map(|(_, event)| event.payload["progress"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(pieces, run.outputs("pieces"), "equal pieces included");
    let grows = rows(&events, "grows");
    assert!(grows.len() <= allowed(took), "{} rows", grows.len());
    assert_nothing_missing(&grows, &run.outputs("grows"));
    assert_unbroken(&events);
}

#[test]
fn two_tools_each_have_their_own_clock() {
    let run = Conversation::new(
        "pi_rpc",
        json!({"tools": [
            {"id": "first", "count": 60, "output": "grows"},
            {"id": "second", "count": 45, "startMs": 1000, "output": "grows"},
        ], "end": "completed"}),
    );
    let (mut runner, started) = run.started();
    let mut events = Vec::new();
    let pause = collect(&mut runner, &mut events, seen("turn.completed"));
    let took = started.elapsed();
    runner.shutdown().unwrap();

    for tool in ["first", "second"] {
        let rows = rows(&events, tool);
        println!("{tool}: {} rows", rows.len());
        assert!(rows.len() <= allowed(took), "{tool}: {} rows", rows.len());
        assert!(
            rows.len() > needed(&run, tool, pause),
            "{tool}: {} rows",
            rows.len()
        );
        assert_eq!(rows[0], "", "{tool}: the first report goes out at once");
        assert_nothing_missing(&rows, &run.outputs(tool));
        assert_eq!(rows.last(), run.outputs(tool).last(), "{tool}");
        assert!(
            position(&events, PROGRESSED, tool)
                < position(&events, "tool.execution.completed", tool)
        );
    }
    assert_unbroken(&events);
}

/// The answer and the thinking are the same events in the same order as if no tool ran.
fn assert_text_beside_a_tool(kinds: &[&str]) {
    let run = Conversation::new(
        "pi_rpc",
        json!({"tools": [{"id": "grows", "count": 40, "output": "grows"}], "text": kinds, "end": "completed"}),
    );
    let (mut runner, started) = run.started();
    let mut events = Vec::new();
    collect(&mut runner, &mut events, seen("turn.completed"));
    let took = started.elapsed();
    runner.shutdown().unwrap();

    let texts: Vec<_> = events
        .iter()
        .filter(|(_, event)| event.event_type == "item.delta")
        .map(|(_, event)| {
            (
                event.payload["kind"].clone(),
                event.payload["text"]
                    .as_str()
                    .unwrap()
                    .trim_end()
                    .to_owned(),
            )
        })
        .collect();
    let said: Vec<_> = run
        .reports()
        .iter()
        .filter(|report| report["text"].is_string())
        .map(|report| {
            (
                report["kind"].clone(),
                report["text"].as_str().unwrap().trim_end().to_owned(),
            )
        })
        .collect();
    assert_eq!(said.len(), 40 * kinds.len());
    assert_eq!(texts, said);
    // A text comes right after the report it belongs to, so the texts before a row tell which reports the Runner knew.
    let mut known = 0;
    for (_, event) in &events {
        if event.event_type == "item.delta" {
            known = event.payload["text"]
                .as_str()
                .unwrap()
                .split(' ')
                .nth(1)
                .unwrap()
                .parse()
                .unwrap();
        } else if event.event_type == PROGRESSED {
            let lines = event.payload["output"].as_str().unwrap().lines().count();
            assert!(
                lines >= known,
                "a row with {lines} lines after report {known}"
            );
        }
    }
    let grows = rows(&events, "grows");
    assert!(grows.len() <= allowed(took), "{} rows", grows.len());
    assert_nothing_missing(&grows, &run.outputs("grows"));
    assert_unbroken(&events);
}

#[test]
fn text_and_thinking_beside_a_running_tool_come_one_by_one_in_their_order() {
    assert_text_beside_a_tool(&["reasoning", "agentMessage"]);
}

/// Runs one case of this file in a process of its own, for settings that hold for a whole process.
fn alone(case: &str, settings: &[(&str, PathBuf)]) {
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", case, "--nocapture"])
        .envs(settings.iter().map(|(name, value)| (name, value)))
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn text_beside_a_running_tool_stays_the_same_where_pieces_of_text_are_joined() {
    const JOINED: &str = "PAPERCLIP_RUN_EVENT_COALESCE_MS";
    if std::env::var(JOINED).is_ok_and(|ms| ms == "1000") {
        // A report between two pieces has always kept them apart.
        assert_text_beside_a_tool(&["agentMessage"]);
    } else {
        alone(
            "text_beside_a_running_tool_stays_the_same_where_pieces_of_text_are_joined",
            &[(JOINED, "1000".into())],
        );
    }
}

/// A command that has made twelve reports and runs on in silence. The Runner has read them all: a text follows each.
fn in_the_middle(
    run: &Conversation,
) -> (
    NativeProviderCommandExecutor,
    Vec<(Instant, PolledEvent)>,
    Instant,
) {
    let (mut runner, started) = run.started();
    let mut events = Vec::new();
    collect(&mut runner, &mut events, |events| {
        events
            .iter()
            .any(|(_, event)| event.payload["text"] == "agentMessage 11 ")
    });
    (runner, events, started)
}

fn silent_after_twelve() -> Value {
    json!({"tools": [{"id": "grows", "count": 12, "output": "grows"}], "text": ["agentMessage"]})
}

/// Few rows, nothing missing, and the last of the twelve reports is there.
fn assert_last_state(run: &Conversation, events: &[(Instant, PolledEvent)], started: Instant) {
    let (rows, reports) = (rows(events, "grows"), run.outputs("grows"));
    println!("{} reports, {} rows", reports.len(), rows.len());
    assert_eq!(reports.len(), 12);
    assert!(
        rows.len() <= allowed(started.elapsed()),
        "{} rows",
        rows.len()
    );
    assert_nothing_missing(&rows, &reports);
    assert_eq!(rows.last(), reports.last());
    assert_unbroken(events);
}

#[test]
fn the_last_state_of_a_command_that_falls_silent_goes_out_in_its_time() {
    let run = Conversation::new("pi_rpc", silent_after_twelve());
    let (mut runner, mut events, started) = in_the_middle(&run);
    let last = run.outputs("grows").pop();
    collect(&mut runner, &mut events, |events| {
        rows(events, "grows").last() == last.as_ref()
    });
    assert_last_state(&run, &events, started);
    runner.shutdown().unwrap();
}

#[test]
fn a_server_that_is_away_or_acknowledges_nothing_does_not_keep_the_last_state_off_the_disk() {
    // All the Runner does meanwhile: no reading, no handing out.
    for away in [true, false] {
        let run = Conversation::new("pi_rpc", silent_after_twelve());
        let (mut runner, events, started) = in_the_middle(&run);
        let last = run.outputs("grows").pop().unwrap();
        let written = || {
            let mut all = events.clone();
            all.extend(
                run.saved_events()
                    .into_iter()
                    .map(|event| (Instant::now(), event)),
            );
            all
        };
        let deadline = Instant::now() + GUARD;
        while rows(&written(), "grows").last() != Some(&last) {
            assert!(Instant::now() < deadline, "the last state was not saved");
            if away {
                runner.maintain_disconnected_provider().unwrap();
            } else {
                runner.maintain_backpressured_provider().unwrap();
            }
            std::thread::yield_now();
        }
        assert_last_state(&run, &written(), started);
        runner.shutdown().unwrap();
    }
}

#[test]
fn a_stop_in_the_middle_of_a_command_sends_the_last_state_before_the_turn_ends() {
    let run = Conversation::new("pi_rpc", silent_after_twelve());
    let (mut runner, mut events, started) = in_the_middle(&run);
    send(
        &mut runner,
        4,
        "turn.interrupt",
        json!({"reason": "The person stopped it."}),
    )
    .unwrap();
    collect(&mut runner, &mut events, seen("turn.interrupted"));
    runner.shutdown().unwrap();
    assert_last_state(&run, &events, started);
    assert!(position(&events, PROGRESSED, "grows") < position(&events, "turn.interrupted", ""));
}

#[test]
fn a_stop_that_ends_the_provider_keeps_the_last_state() {
    let run = Conversation::new("pi_rpc", silent_after_twelve());
    let (mut runner, mut events, started) = in_the_middle(&run);
    send(&mut runner, 4, "turn.stop", json!({})).unwrap();
    // What a stopped Runner still has is on its disk, where the next one finds it.
    events.extend(
        run.saved_events()
            .into_iter()
            .map(|event| (Instant::now(), event)),
    );
    runner.shutdown().unwrap();
    assert_last_state(&run, &events, started);
}

#[test]
fn a_turn_that_fails_in_the_middle_of_a_command_sends_the_last_state_first() {
    let run = Conversation::new(
        "pi_rpc",
        json!({"tools": [{"id": "grows", "count": 12, "output": "grows"}], "end": "failed"}),
    );
    let (mut runner, started) = run.started();
    let mut events = Vec::new();
    collect(&mut runner, &mut events, seen("turn.failed"));
    runner.shutdown().unwrap();
    assert_last_state(&run, &events, started);
    assert!(position(&events, PROGRESSED, "grows") < position(&events, "turn.failed", ""));
}

#[test]
fn a_provider_that_ends_in_the_middle_of_a_command_leaves_the_last_state() {
    let run = Conversation::new(
        "pi_rpc",
        json!({"tools": [{"id": "grows", "count": 12, "output": "grows"}], "end": "exit"}),
    );
    let (mut runner, started) = run.started();
    let mut events = Vec::new();
    collect(&mut runner, &mut events, seen("session.failed"));
    assert_last_state(&run, &events, started);
    assert!(position(&events, PROGRESSED, "grows") < position(&events, "session.failed", ""));
}

#[test]
fn a_runner_that_drains_in_the_middle_of_a_command_hands_out_the_last_state() {
    // The server asks for it, or the Runner does it by itself after a fault.
    for asked in [true, false] {
        let run = Conversation::new("pi_rpc", silent_after_twelve());
        let (mut runner, mut events, started) = in_the_middle(&run);
        if asked {
            send(&mut runner, 4, "runner.drain", json!({})).unwrap();
        }
        let batch = runner.retained_events().unwrap();
        runner.acknowledge_events(batch.len()).unwrap();
        events.extend(batch.into_iter().map(|event| (Instant::now(), event)));
        runner.shutdown().unwrap();
        assert_last_state(&run, &events, started);
    }
}

#[test]
fn a_runner_that_rests_in_the_middle_of_a_command_leaves_the_last_state_to_the_next_one() {
    // The server sends it to rest, or its time with the server is over.
    for asked in [true, false] {
        let run = Conversation::new("pi_rpc", silent_after_twelve());
        let (mut runner, mut events, started) = in_the_middle(&run);
        if asked {
            send(&mut runner, 4, "runner.suspend", json!({})).unwrap();
        }
        runner.shutdown().unwrap();
        // The Runner that takes the conversation up again hands out what the first one had left, then tells how it found it.
        let mut next = run.runner();
        collect(&mut next, &mut events, seen("session.resumed"));
        next.shutdown().unwrap();
        assert_last_state(&run, &events, started);
    }
}

/// The debugging trace names the event each provider frame became. A state that waited is named when it goes out.
#[test]
fn the_provider_trace_names_the_frame_of_every_row() {
    const FOLDER: &str = "TOOL_PROGRESS_TRACE_FOLDER";
    let Some(folder) = std::env::var_os(FOLDER).map(PathBuf::from) else {
        // The trace is a setting of the whole process, so this case runs in one of its own.
        let folder = Conversation::new("pi_rpc", json!({}));
        alone(
            "the_provider_trace_names_the_frame_of_every_row",
            &[
                (FOLDER, folder.directory.clone()),
                (
                    "PAPERCLIP_PROVIDER_TRACE_PATH",
                    folder.directory.join("trace.jsonl"),
                ),
            ],
        );
        return;
    };
    let run = Conversation::new(
        "pi_rpc",
        json!({"tools": [{"id": "grows", "count": 45, "output": "grows"}], "end": "completed"}),
    );
    let (mut runner, started) = run.started();
    let mut events = Vec::new();
    collect(&mut runner, &mut events, seen("turn.completed"));
    let took = started.elapsed();
    runner.shutdown().unwrap();
    let trace: Vec<Value> = fs::read_to_string(folder.join("trace.jsonl"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let named: Vec<(u64, Vec<String>)> = trace
        .iter()
        .filter(|entry| entry["ruleId"] == "codex.normalize.item.updated")
        .map(|entry| {
            (
                entry["frameId"].as_u64().unwrap(),
                serde_json::from_value(entry["emittedEventIds"].clone()).unwrap(),
            )
        })
        .collect();
    let mut frames: Vec<u64> = named.iter().map(|(frame, _)| *frame).collect();
    frames.sort_unstable();
    frames.dedup();
    assert_eq!((named.len(), frames.len()), (45, 45), "each frame once");
    let count = rows(&events, "grows").len();
    assert!(count <= allowed(took), "{count} rows");
    let mut ids: Vec<_> = named.iter().flat_map(|(_, ids)| ids).collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), count, "each row once");
}

/// Regressions: use the same public executor, on-disk queue and provider as the cadence cases.
fn completed(plan: Value) -> Vec<(Instant, PolledEvent)> {
    let run = Conversation::new("codex", plan);
    let (mut runner, _) = run.started();
    let mut events = Vec::new();
    collect(&mut runner, &mut events, seen("turn.completed"));
    runner.shutdown().unwrap();
    assert_unbroken(&events);
    events
}

#[test]
fn matching_previews_do_not_hide_a_different_suffix_or_new_facts() {
    let common = "word ".repeat(840);
    let events = completed(json!({"tools":[
        {"id":"suffix", "count":4, "samples":["", format!("{common}old suffix"),format!("{common}B"),format!("{common}C")]},
        {"id":"facts", "count":3, "samples":["","a","ab"], "facts":[{},{},{"durationMs":42}]}
    ], "end":"completed"}));
    let lengths: Vec<_> = events
        .iter()
        .filter(|(_, e)| e.event_type == PROGRESSED && e.payload["executionId"] == "suffix")
        .map(|(_, e)| e.payload["outputBytes"].as_u64().unwrap())
        .collect();
    assert_eq!(lengths, [0, 4210, 4201, 4201]);
    assert_eq!(rows(&events, "facts"), ["", "a", "ab"]);
}

#[test]
fn empty_child_pieces_stay_in_place() {
    let events = completed(
        json!({"tools":[{"id":"pieces","output":"pieces","count":4,"samples":["","","","end"]}], "end":"completed"}),
    );
    assert_eq!(rows(&events, "pieces"), ["", "", "", "end"]);
}

#[test]
fn a_progress_deadline_does_not_split_a_text_or_thinking_join() {
    const JOINED: &str = "PAPERCLIP_RUN_EVENT_COALESCE_MS";
    const MODE: &str = "TOOL_PROGRESS_JOIN_MODE";
    let Ok(mode) = std::env::var(MODE) else {
        for ms in ["0", "1000"] {
            alone(
                "a_progress_deadline_does_not_split_a_text_or_thinking_join",
                &[(JOINED, ms.into()), (MODE, ms.into())],
            );
        }
        return;
    };
    for method in ["item/agentMessage/delta", "item/reasoning/summaryTextDelta"] {
        let events = completed(json!({"tools":[{"id":"timer","output":"grows"}], "join":method}));
        let chunks: Vec<_> = events
            .iter()
            .filter(|(_, e)| e.event_type == "item.delta")
            .map(|(_, e)| e.payload["text"].as_str().unwrap())
            .collect();
        let expected = if mode == "0" {
            vec!["A", "B", "C"]
        } else {
            vec!["A", "BC"]
        };
        assert_eq!(chunks, expected, "{method}");
    }
}

#[test]
fn the_last_progress_precedes_the_process_exit_diagnostic() {
    let run = Conversation::new(
        "pi_rpc",
        json!({"tools":[{"id":"cmd","count":2,"output":"grows"}],"end":"exit"}),
    );
    let (mut runner, _) = run.started();
    let mut events = Vec::new();
    collect(&mut runner, &mut events, seen("session.failed"));
    let exit = events
        .iter()
        .position(|(_, e)| e.payload["code"] == "provider_process_exited")
        .unwrap();
    assert_eq!(rows(&events, "cmd"), run.outputs("cmd"));
    assert!(position(&events, PROGRESSED, "cmd") < exit);
    assert_unbroken(&events);
}

fn trace_case(case: &str, ending: &str, expected_rows: usize) {
    const TRACE: &str = "PAPERCLIP_PROVIDER_TRACE_PATH";
    const MODE: &str = "TOOL_PROGRESS_TRACE_END";
    if std::env::var(MODE).as_deref() != Ok(ending) {
        let dir = Conversation::new("pi_rpc", json!({}));
        alone(
            case,
            &[
                (TRACE, dir.directory.join("trace.jsonl")),
                (MODE, ending.into()),
            ],
        );
        return;
    }
    let mut plan =
        json!({"tools":[{"id":"cmd","count":2,"output":"grows"}],"text":["agentMessage"]});
    if ending == "edit" {
        plan["tools"][0]["output"] = json!("edit");
        plan["end"] = json!("completed");
    } else if ending == "exit" {
        plan["end"] = json!("exit");
    }
    let run = Conversation::new("pi_rpc", plan);
    let (mut runner, _) = run.started();
    let mut events = Vec::new();
    match ending {
        "exit" => collect(&mut runner, &mut events, seen("session.failed")),
        "edit" => collect(&mut runner, &mut events, seen("turn.completed")),
        _ => collect(&mut runner, &mut events, |ev| {
            ev.iter()
                .any(|(_, e)| e.payload["text"] == "agentMessage 1 ")
        }),
    };
    if ending == "stop" {
        send(&mut runner, 4, "turn.stop", json!({})).unwrap();
    }
    runner.shutdown().unwrap();
    let mappings: Vec<Value> = fs::read_to_string(std::env::var_os(TRACE).unwrap())
        .unwrap()
        .lines()
        .map(|s| serde_json::from_str::<Value>(s).unwrap())
        .filter(|v| v["ruleId"] == "codex.normalize.item.updated")
        .collect();
    assert_eq!(mappings.len(), 2, "{ending}: one interpretation per update");
    assert_ne!(mappings[0]["frameId"], mappings[1]["frameId"]);
    let mut ids: Vec<_> = mappings
        .iter()
        .flat_map(|v| v["emittedEventIds"].as_array().unwrap())
        .map(|id| id.as_str().unwrap())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    assert_eq!(ids.len(), expected_rows, "{ending}: every emitted row");
}

#[test]
fn one_trace_per_update_even_when_an_edit_also_emits_an_item() {
    trace_case(
        "one_trace_per_update_even_when_an_edit_also_emits_an_item",
        "edit",
        4,
    );
}

#[test]
fn trace_includes_waiting_progress_before_provider_teardown() {
    for ending in ["exit", "stop", "shutdown"] {
        if std::env::var("TOOL_PROGRESS_TRACE_END").is_ok_and(|value| value != ending) {
            continue;
        }
        trace_case(
            "trace_includes_waiting_progress_before_provider_teardown",
            ending,
            2,
        );
    }
}

fn before_deadline(
    full_batch: bool,
) -> (
    Conversation,
    NativeProviderCommandExecutor,
    Vec<(Instant, PolledEvent)>,
) {
    let run = Conversation::new(
        "pi_rpc",
        json!({"tools":[{"id":"grows","count":2,"output":"grows"}],
        "text":["agentMessage"],"fullBatch":full_batch}),
    );
    let (mut runner, _) = run.started();
    let mut events = Vec::new();
    collect(&mut runner, &mut events, |events| {
        events
            .iter()
            .any(|(_, e)| e.payload["text"] == "agentMessage 1 ")
    });
    assert_eq!(rows(&events, "grows"), [""]);
    (run, runner, events)
}

#[test]
fn loading_a_folder_publishes_before_any_new_provider_or_drain() {
    let (run, runner, _) = before_deadline(false);
    drop(runner);
    let mut successor = run.runner();
    // This is a real cold path with no resume or drain to hide a missing load-time publication.
    successor.reconcile_terminal_delivery().unwrap();
    let saved = run.saved_events();
    let last = run.outputs("grows").pop().unwrap();
    assert_eq!(
        saved
            .iter()
            .filter(|e| e.event_type == PROGRESSED && e.payload["output"] == last)
            .count(),
        1,
        "loading alone must leave the waiting state in the durable FIFO"
    );
    successor.shutdown().unwrap();
}

#[test]
fn first_disconnected_maintenance_publishes_before_the_deadline() {
    // The controller can reconnect, send just a snapshot, and leave again
    // before the next ordinary provider poll. The second departure counts too.
    // Codex permits passive disconnected intake; Pi does not.
    let run = Conversation::new(
        "codex",
        json!({"tools":[{"id":"grows","count":2,"output":"grows"}],"text":["agentMessage"]}),
    );
    let (mut runner, _) = run.started();
    runner.maintain_disconnected_provider().unwrap();
    let deadline = Instant::now() + GUARD;
    loop {
        assert!(Instant::now() < deadline);
        let batch = runner.poll_disconnected_events().unwrap();
        runner.acknowledge_events(batch.len()).unwrap();
        if batch.iter().any(|e| e.payload["text"] == "agentMessage 1 ") {
            break;
        }
        std::thread::yield_now();
    }
    send(&mut runner, 4, "session.snapshot", json!({})).unwrap();
    runner.maintain_disconnected_provider().unwrap();
    let last = run.outputs("grows").pop().unwrap();
    assert!(
        run.saved_events()
            .iter()
            .any(|e| e.event_type == PROGRESSED && e.payload["output"] == last),
        "controller departure must publish without waiting for a timer or another poll"
    );
    runner.shutdown().unwrap();
}

#[test]
fn a_full_batch_and_queued_progress_never_redirect_a_text_join() {
    if std::env::var("TOOL_PROGRESS_FULL_BATCH").is_err() {
        alone(
            "a_full_batch_and_queued_progress_never_redirect_a_text_join",
            &[
                ("TOOL_PROGRESS_FULL_BATCH", "yes".into()),
                ("PAPERCLIP_RUN_EVENT_COALESCE_MS", "1000".into()),
                ("PAPERCLIP_TOOL_PROGRESS_INTERVAL_MS", "400".into()),
            ],
        );
        return;
    }
    let (run, mut runner, mut events) = before_deadline(true);
    send(&mut runner, 4, "turn.steer", json!({"text":"continue"})).unwrap();
    let batch = runner.poll_events().unwrap();
    assert_eq!(batch.len(), 127, "one held delta after the ready prefix");
    assert_eq!(run.saved_events().len(), 128);
    // As in the transport under ACK debt, let the timer run before acknowledging the prefix.
    let deadline = Instant::now() + GUARD;
    loop {
        assert!(
            Instant::now() < deadline,
            "timer did not publish into the second queue"
        );
        runner.maintain_backpressured_provider().unwrap();
        let disk: Value = serde_json::from_slice(
            &fs::read(run.directory.join("codex-provider-state.json")).unwrap(),
        )
        .unwrap();
        if disk["queuedEvents"][0]["eventType"] == PROGRESSED {
            break;
        }
        std::thread::yield_now();
    }
    runner.acknowledge_events(batch.len()).unwrap();
    events.extend(batch.into_iter().map(|e| (Instant::now(), e)));
    fs::write(run.directory.join("continue"), "go").unwrap();
    collect(&mut runner, &mut events, seen("turn.completed"));
    runner.shutdown().unwrap();
    assert_unbroken(&events);
    let mut tail = Vec::new();
    for (_, e) in &events {
        if e.event_type == PROGRESSED {
            assert!(
                e.payload.get("text").is_none(),
                "progress acquired a text field"
            );
        }
        if e.event_type == "item.delta" {
            assert!(e.payload.get("output").is_none());
            if e.payload["itemId"] == "tail" {
                tail.push(e.payload["text"].as_str().unwrap());
            }
        }
    }
    assert_eq!(tail, ["A", "BC"]);
    assert_eq!(rows(&events, "grows"), run.outputs("grows"));
}
