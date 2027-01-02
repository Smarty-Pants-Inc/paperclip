// Fork: an agent on Pi may make as many Paperclip calls in one turn as its work needs. The Runner keeps the newest
// answers for a retry and lets go of older ones; it no longer stops the turn at 4,096 calls or once 128 MiB of answers
// and 8 MiB of receipts are full. The real Runner executor runs a stand-in for the Pi proxy through one long turn.
// One limit is left: a Pi process that made 65,536 calls is replaced between two turns.
// Linux only: the thousands of durable saves take many minutes on a Windows CI disk.
#![cfg(target_os = "linux")]

use std::fs;
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use paperclip_runner_core::codex_provider::CodexProviderConfig;
use paperclip_runner_core::durable::{Command, CommandExecutor, DurableRunnerConfig};
use paperclip_runner_core::provider_backend::{CodexCommandExecutor, CODEX_PROVIDER_STATE_FILE};
use paperclip_runner_core::provider_bridge::{
    authorized_tool_catalog_digest, AuthorizedTool, AuthorizedToolSet, ProviderToolBridge,
    ToolResult, TOOL_SET_SCHEMA,
};
use serde_json::{json, Value};

const TOOL: &str = "get_task_context";
/// The Pi RPC protocol version the Runner requires of a Pi provider.
const PI_RPC_PROTOCOL: u32 = 1;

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
        max_runtime: Duration::from_secs(1_800),
        turn_scoped: false,
        controller_silence: paperclip_runner_core::durable::DEFAULT_CONTROLLER_SILENCE,
    }
}

fn command(sequence: u64, command_type: &str, payload: Value) -> Command {
    Command {
        schema: format!("paperclip.prp.command.v{}", 1),
        command_id: format!("command-{sequence}"),
        controller_seq: sequence,
        command_type: command_type.to_owned(),
        issued_at: "2026-12-31T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload,
    }
}

fn tool_set() -> AuthorizedToolSet {
    let operations = vec![AuthorizedTool {
        operation_id: TOOL.into(),
        version: 1,
        description: "Read a page".into(),
        input_schema: json!({"type":"object"}),
        response_schema: json!({"type":"object"}),
    }];
    AuthorizedToolSet {
        schema: TOOL_SET_SCHEMA.into(),
        schema_version: 1,
        catalog_digest: authorized_tool_catalog_digest(&operations).unwrap(),
        operations,
    }
}

/// The ID that the Pi proxy gives the request `number` of an MCP connection.
fn id(connection: &str, number: usize) -> String {
    format!("pi2-{}-{number:016}", connection.repeat(32))
}

struct Turn {
    /// The calls that reached Paperclip, in order.
    reached: Vec<String>,
    /// What the Pi proxy got back for each call of the plan, cut to its start, and its full length.
    replies: Vec<(usize, String)>,
    /// The tool calls and answers that the Runner had saved at the end.
    saved: ProviderToolBridge,
}

/// What happens beside the calls.
#[derive(Default)]
struct Besides {
    /// After this many answers the Runner goes away and a new one takes over.
    restart_after: Option<usize>,
    /// These calls get their answers only when the call with the second number has reached Paperclip.
    late: Option<(RangeInclusive<usize>, usize)>,
    /// The Pi process already made this many calls, each in a turn of its own. Then the Runner may stop the turn.
    calls_before: usize,
}

/// Makes `total` calls in the saved state, one in each turn, the way the Runner makes them.
fn make_calls_before(state_file: &Path, total: usize) {
    let mut state: Value = serde_json::from_slice(&fs::read(state_file).unwrap()).unwrap();
    let mut bridge: ProviderToolBridge =
        serde_json::from_value(state["toolBridge"].take()).unwrap();
    for number in 1..=total {
        bridge.prepare_turn().unwrap();
        let call = bridge
            .begin_pi_call(id("a", number), TOOL.into(), json!({}))
            .unwrap();
        bridge
            .apply_result(ToolResult {
                call_id: call.call_id,
                operation_id: call.operation_id,
                result: json!({}),
                is_error: false,
            })
            .unwrap();
        bridge.settle_turn("done").unwrap();
    }
    bridge.prepare_turn().unwrap();
    state["toolBridge"] = serde_json::to_value(bridge).unwrap();
    fs::write(state_file, state.to_string()).unwrap();
}

/// One turn that makes the calls of `plan` one after the other. Paperclip answers the call number n that reaches it
/// with "answer n." and `answer_bytes` more.
fn one_turn(name: &str, plan: &[String], answer_bytes: usize, besides: Besides) -> Turn {
    // The Runner saves its state durably at every call. Memory is much faster at that than a disk.
    let memory = PathBuf::from("/dev/shm");
    let parent = if memory.is_dir() {
        memory
    } else {
        std::env::temp_dir()
    };
    let directory = parent.join(format!(
        "paperclip-runner-pi-many-calls-{name}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).expect("create the test directory");
    let answers = directory.join("answers.log");
    let plan_file = directory.join("plan.json");
    let mut requests = plan.to_vec();
    for call in besides.late.iter().flat_map(|(late, _)| late.clone()) {
        requests[call - 1].insert(0, '+');
    }
    fs::write(&plan_file, json!(requests).to_string()).unwrap();
    let provider: CodexProviderConfig = serde_json::from_value(json!({
        "provider": "pi_rpc", "driver": "pi_rpc", "providerVersion": format!("pi-rpc-v{PI_RPC_PROTOCOL}"),
        "command": "node",
        "args": [
            concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/pi-many-calls.fork.mjs"),
            plan_file, answers,
            env!("CARGO_BIN_EXE_fake-codex-app-server"),
            "--state-file", directory.join("fake-state.json"),
            "--call-log", directory.join("calls.log"),
            "--hold-turn",
        ],
        "cwd": directory, "model": "openai/fixture",
    }))
    .expect("a Pi provider config");
    let mut executor =
        CodexCommandExecutor::with_runner_config(&directory, &durable_config(&directory));
    for (sequence, command_type, payload) in [
        (
            1,
            "run.prepare",
            json!({"provider": provider, "authorizedTools": tool_set()}),
        ),
        (2, "session.open", json!({})),
        (
            3,
            "turn.start",
            json!({"text": "Read every page in one turn."}),
        ),
    ] {
        if command_type == "turn.start" && besides.calls_before > 0 {
            executor.shutdown().unwrap();
            make_calls_before(
                &directory.join(CODEX_PROVIDER_STATE_FILE),
                besides.calls_before,
            );
            executor =
                CodexCommandExecutor::with_runner_config(&directory, &durable_config(&directory));
        }
        executor
            .execute(&command(sequence, command_type, payload))
            .unwrap();
    }

    let filler = "x".repeat(answer_bytes);
    let mut reached = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(1_200);
    let replies = 'turn: loop {
        assert!(
            Instant::now() < deadline,
            "stuck after {} calls",
            reached.len()
        );
        let events = executor.poll_events().unwrap();
        executor.acknowledge_events(events.len()).unwrap();
        for event in events {
            if event.payload["code"] == "semantic_tool_turn_receipt_limit" {
                assert!(
                    besides.calls_before > 0,
                    "the Runner stopped the turn after {} calls",
                    reached.len()
                );
                break 'turn fs::read_to_string(&answers).unwrap();
            }
            if event.event_type != "semantic_tool.input" {
                continue;
            }
            let call_id = event.payload["semantic_tool"]["callId"]
                .as_str()
                .or_else(|| event.payload["callId"].as_str())
                .unwrap_or_else(|| panic!("a call id: {}", event.payload))
                .to_owned();
            reached.push(call_id.clone());
            let answer = |executor: &mut CodexCommandExecutor, call: usize, call_id: &str| {
                let page = format!("answer {call}.{filler}");
                executor
                    .execute(&command(
                        3 + call as u64,
                        "semantic_tool.result",
                        json!({"callId": call_id, "operationId": TOOL, "result": {"page": page}, "isError": false}),
                    ))
                    .unwrap();
            };
            if let Some((late, until)) = &besides.late {
                if late.contains(&reached.len()) {
                    continue;
                }
                if reached.len() == *until {
                    for call in late.clone() {
                        answer(&mut executor, call, &reached[call - 1]);
                    }
                }
            }
            answer(&mut executor, reached.len(), &call_id);
            if besides.restart_after == Some(reached.len()) {
                executor.shutdown().unwrap();
                executor = CodexCommandExecutor::with_runner_config(
                    &directory,
                    &durable_config(&directory),
                );
            }
        }
        let replies = fs::read_to_string(&answers).unwrap_or_default();
        if replies.lines().count() == plan.len() && replies.ends_with('\n') {
            break replies;
        }
        std::thread::sleep(Duration::from_millis(1));
    };
    executor.shutdown().unwrap();
    let state: Value =
        serde_json::from_slice(&fs::read(directory.join(CODEX_PROVIDER_STATE_FILE)).unwrap())
            .unwrap();
    let saved = serde_json::from_value(state["toolBridge"].clone()).unwrap();
    fs::remove_dir_all(directory).unwrap();
    let mut replies: Vec<(usize, usize, String)> = replies
        .lines()
        .map(|reply| {
            let mut parts = reply.strip_prefix("many-").unwrap().splitn(3, ' ');
            let mut number = || parts.next().unwrap().parse().unwrap();
            (number(), number(), parts.next().unwrap().to_owned())
        })
        .collect();
    replies.sort();
    let replies = replies
        .into_iter()
        .map(|(_, length, start)| (length, start))
        .collect();
    Turn {
        reached,
        replies,
        saved,
    }
}

impl Turn {
    /// The reply `at` of the plan is the whole answer that Paperclip gave to its call number `call`.
    fn answered(&self, at: usize, call: usize, answer_bytes: usize) {
        let (length, start) = &self.replies[at];
        assert!(
            start.contains(&format!("answer {call}.")) && *length > answer_bytes,
            "reply {at} is not answer {call}: {length} bytes, {start}"
        );
    }

    fn too_old(&self, at: usize) {
        let (_, start) = &self.replies[at];
        assert!(start.contains("too old to replay"), "reply {at}: {start}");
    }
}

/// `total` calls and a retry of the first one. Each gets its answer, and none reaches Paperclip twice.
fn many_calls(name: &str, total: usize, answer_bytes: usize) {
    let mut plan: Vec<_> = (1..=total).map(|number| id("a", number)).collect();
    plan.push(id("a", 1));
    let turn = one_turn(name, &plan, answer_bytes, Besides::default());
    assert_eq!(turn.reached, plan[..total]);
    for at in 0..total {
        turn.answered(at, at + 1, answer_bytes);
    }
    turn.too_old(total);
}

#[test]
fn more_calls_than_the_runner_once_held_all_get_their_answer() {
    many_calls("count", 4_200, 100);
}

#[test]
fn reads_of_half_a_megabyte_do_not_use_up_the_turn() {
    many_calls("bytes", 320, 480_000);
}

#[test]
fn a_retry_that_is_too_old_costs_no_newer_answer() {
    // 100 answers of 2,000 bytes, which the Runner keeps in files. The oldest ones are asked for again and again, and
    // then each of the newest 64.
    let mut plan: Vec<_> = (1..=100).map(|number| id("a", number)).collect();
    plan.extend([1, 2, 3, 1, 2, 3].map(|number| id("a", number)));
    plan.extend((37..=100).map(|number| id("a", number)));
    let turn = one_turn("stale", &plan, 2_000, Besides::default());
    assert_eq!(turn.reached, plan[..100]);
    for at in 100..106 {
        turn.too_old(at);
    }
    for (at, call) in (106..).zip(37..=100) {
        turn.answered(at, call, 2_000);
    }
}

#[test]
fn a_second_mcp_connection_does_not_push_out_the_newest_answer() {
    // The ID of the second connection sorts before the first one's, and the third one's between them.
    for (name, second, third) in [("lower", "0", "5"), ("higher", "f", "c")] {
        let mut plan: Vec<_> = (1..=70).map(|number| id("a", number)).collect();
        plan.push(id(second, 1));
        plan.push(id("a", 70));
        plan.push(id(second, 1));
        plan.push(id(third, 1));
        plan.extend([id(second, 1), id("a", 70), id("a", 10), id("a", 1)]);
        let turn = one_turn(name, &plan, 2_000, Besides::default());
        assert_eq!(turn.reached, [&plan[..71], &plan[73..74]].concat());
        for (at, call) in [
            (70, 71),
            (71, 70),
            (72, 71),
            (73, 72),
            (74, 71),
            (75, 70),
            (76, 10),
        ] {
            turn.answered(at, call, 2_000);
        }
        turn.too_old(77);
    }
}

#[test]
fn a_new_runner_keeps_the_newest_answers() {
    // The Runner goes away after answer 80.
    let mut plan: Vec<_> = (1..=80).map(|number| id("a", number)).collect();
    plan.extend([80, 1, 40, 79].map(|number| id("a", number)));
    plan.extend([id("0", 1), id("a", 1), id("a", 40)]);
    let besides = Besides {
        restart_after: Some(80),
        ..Besides::default()
    };
    let turn = one_turn("restart", &plan, 2_000, besides);
    assert_eq!(turn.reached, [&plan[..80], &plan[84..85]].concat());
    for (at, call) in [(79, 80), (80, 80), (82, 40), (83, 79), (84, 81), (86, 40)] {
        turn.answered(at, call, 2_000);
    }
    turn.too_old(81);
    turn.too_old(85);
}

#[test]
fn a_call_that_is_still_open_outlives_all_newer_ones() {
    // Call 1 gets its answer after call 99. Then it is the newest answer but one, and number 2 is long too old.
    let mut plan: Vec<_> = (1..=100).map(|number| id("a", number)).collect();
    plan.extend([1, 2, 60, 1].map(|number| id("a", number)));
    let besides = Besides {
        late: Some((1..=1, 100)),
        ..Besides::default()
    };
    let turn = one_turn("open", &plan, 2_000, besides);
    assert_eq!(turn.reached, plan[..100]);
    for (at, call) in [(0, 1), (99, 100), (100, 1), (102, 60), (103, 1)] {
        turn.answered(at, call, 2_000);
    }
    turn.too_old(101);
}

#[test]
fn a_burst_leaves_no_more_than_the_newest_answers() {
    // Calls 65 to 70 are all open at once. After their answers no new call comes, only retries.
    let mut plan: Vec<_> = (1..=70).map(|number| id("a", number)).collect();
    plan.extend_from_within(..);
    let besides = Besides {
        late: Some((65..=69, 70)),
        ..Besides::default()
    };
    let turn = one_turn("burst", &plan, 2_000, besides);
    assert_eq!(turn.reached, plan[..70]);
    for call in 1..=6 {
        turn.too_old(69 + call);
    }
    for call in 7..=70 {
        turn.answered(69 + call, call, 2_000);
    }
}

#[test]
fn the_last_call_of_a_pi_process_can_still_be_saved() {
    // There is room for 65 more: the newest 64 answers and the number that stands for all older ones.
    let before = 65_536 - 65;
    let plan: Vec<_> = (1..=70).map(|number| id("a", before + number)).collect();
    let besides = Besides {
        calls_before: before,
        ..Besides::default()
    };
    let turn = one_turn("full", &plan, 100, besides);
    assert_eq!(turn.reached, plan[..65]);
    for call in 1..=65 {
        turn.answered(call - 1, call, 100);
    }
    // The next Runner can read what this one saved, and it replaces the Pi process before the next turn.
    let mut saved = turn.saved;
    saved.attach_existing_run().unwrap();
    assert_eq!(saved.pending_calls().count(), 0);
    saved.settle_turn("done").unwrap();
    saved.prepare_turn().unwrap();
    assert!(saved.durable_run_receipt_limit_reached());
}
