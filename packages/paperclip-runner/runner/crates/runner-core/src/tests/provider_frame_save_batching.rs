use super::*;

fn frame_test_state() -> CodexProviderState {
    let mut state = CodexProviderState::new(
        CodexProviderConfig {
            provider: "opencode".to_owned(),
            driver: "opencode_server".to_owned(),
            provider_version: "1.18.34".to_owned(),
            command: PathBuf::from("node"),
            args: Vec::new(),
            cwd: std::env::current_dir()
                .unwrap()
                .to_string_lossy()
                .into_owned(),
            model: Some("openrouter/model".to_owned()),
            provider_session_id: None,
            instructions: String::new(),
            approval_policy: "never".to_owned(),
            externally_sandboxed: false,
            read_only: false,
            include_skill_instructions: None,
            conversation_mode: None,
        },
        Some(CompletionContractBinding {
            revision: "revision-1".to_owned(),
            criterion_ids: vec!["criterion-1".to_owned()],
        }),
        ProviderToolBridge::default(),
    );
    state.thread_id = Some("thread-1".to_owned());
    state.active_provider_turn_id = Some("turn-1".to_owned());
    state.lifecycle = "turn_active".to_owned();
    state
}

fn streamed_task_context_operation() -> crate::provider_bridge::AuthorizedTool {
    crate::provider_bridge::AuthorizedTool {
        operation_id: "get_task_context".to_owned(),
        version: 1,
        description: "Read the active task context.".to_owned(),
        input_schema: json!({"type": "object"}),
        response_schema: json!({"type": "object"}),
    }
}

#[cfg(unix)]
fn streamed_turn_before_tool_call(
    frames: usize,
    retained_results: usize,
    tool: &str,
    wait_for_stream: bool,
) -> (PathBuf, CodexCommandExecutor) {
    let tail = format!(
        r#"{{"id":"tool-1","method":"item/tool/call","params":{{"threadId":"thread-1","turnId":"turn-1","callId":"call-streamed","tool":"{tool}","arguments":{{}}}}}}"#
    );
    streamed_turn(frames, retained_results, &tail, wait_for_stream, |_| {})
}

#[cfg(unix)]
fn streamed_turn(
    frames: usize,
    retained_results: usize,
    tail: &str,
    wait_for_stream: bool,
    prepare_provider: impl FnOnce(&mut CodexProvider),
) -> (PathBuf, CodexCommandExecutor) {
    streamed_turn_then(
        frames,
        retained_results,
        tail,
        ":",
        wait_for_stream,
        prepare_provider,
    )
}

#[cfg(unix)]
fn streamed_turn_then(
    frames: usize,
    retained_results: usize,
    tail: &str,
    after: &str,
    wait_for_stream: bool,
    prepare_provider: impl FnOnce(&mut CodexProvider),
) -> (PathBuf, CodexCommandExecutor) {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-streamed-frames-{}",
        uuid::Uuid::new_v4()
    ));
    fs::create_dir_all(&directory).unwrap();
    let streamed = directory.join("streamed");
    let script = r#"
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*) printf '%s\n' '{"id":1,"result":{}}' ;;
    *'"method":"thread/start"'*) printf '%s\n' '{"id":2,"result":{"thread":{"id":"thread-1"}}}' ;;
    *'"method":"turn/start"'*)
      printf '%s\n' '{"id":3,"result":{"turn":{"id":"turn-1"}}}'
      printf '%s\n' '{"method":"turn/started","params":{"threadId":"thread-1","turn":{"id":"turn-1","status":"inProgress"}}}'
      i=0
      while [ "$i" -lt FRAMES ]; do
        printf '%s\n' '{"method":"item/agentMessage/delta","params":{"threadId":"thread-1","turnId":"turn-1","itemId":"message-1","delta":"x"}}'
        printf '%s\n' '{"method":"item/updated","params":{"threadId":"thread-1","turnId":"turn-1","item":{"id":"reasoning-1","type":"reasoning","summary":[],"content":[]}}}'
        i=$((i+1))
      done
      printf '%s\n' 'TAIL'
      touch 'STREAMED'
      AFTER ;;
  esac
done
"#
    .replace("FRAMES", &frames.to_string())
    .replace("TAIL", tail)
    .replace("AFTER", after)
    .replace("STREAMED", &streamed.display().to_string());
    let operation = streamed_task_context_operation();
    let mut bridge = ProviderToolBridge::default();
    bridge
        .prepare(AuthorizedToolSet {
            schema: TOOL_SET_SCHEMA.to_owned(),
            schema_version: 1,
            catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                .unwrap(),
            operations: vec![operation.clone()],
        })
        .unwrap();
    for index in 0..retained_results {
        let call_id = format!("retained-{index}");
        bridge
            .begin_call(call_id.clone(), "get_task_context".to_owned(), json!({}))
            .unwrap();
        bridge
            .apply_result(ToolResult {
                call_id,
                operation_id: "get_task_context".to_owned(),
                result: json!({"body": "x".repeat(10_000)}),
                is_error: false,
            })
            .unwrap();
    }
    let mut state = frame_test_state();
    state.config.provider = "codex".to_owned();
    state.config.driver = "codex_app_server".to_owned();
    state.config.command = PathBuf::from("/bin/sh");
    state.config.args = vec!["-c".to_owned(), script];
    state.config.model = None;
    state.tool_bridge = bridge;
    let mut provider = CodexProvider::start_with_tools(&state.config, [operation], None).unwrap();
    prepare_provider(&mut provider);
    provider.start_turn("Test", &state.config.cwd).unwrap();
    state.provider_process_generation = provider.process_generation();
    let mut executor = CodexCommandExecutor::new(&directory);
    executor.event_identity = Some(ProviderEventIdentity {
        runner_instance_id: "runner-1".to_owned(),
        run_id: "run-1".to_owned(),
        normalized_session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        item_id: "item-1".to_owned(),
    });
    executor.state = Some(state);
    executor.provider = Some(provider);
    executor.restore_checked = true;
    executor.save_state().unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while wait_for_stream && !streamed.exists() {
        assert!(std::time::Instant::now() < deadline);
        std::thread::sleep(std::time::Duration::from_millis(5));
    }
    (directory, executor)
}

fn poll_until_semantic_tool_call(executor: &mut CodexCommandExecutor) -> Vec<PolledEvent> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut observed = Vec::new();
    loop {
        assert!(std::time::Instant::now() < deadline);
        let events = executor.poll_events().unwrap();
        let count = events.len();
        let delivered = events
            .iter()
            .any(|event| event.event_type == "semantic_tool.input");
        observed.extend(events);
        if delivered {
            return observed;
        }
        executor.acknowledge_events(count).unwrap();
    }
}

#[cfg(unix)]
#[test]
fn streamed_frames_do_not_multiply_durable_saves_before_a_tool_call() {
    let mut saves = Vec::new();
    for frames in [8, 48] {
        let (directory, mut executor) =
            streamed_turn_before_tool_call(frames, 4, "get_task_context", true);
        let before = executor.persist_count.get();
        let observed = poll_until_semantic_tool_call(&mut executor);
        saves.push(executor.persist_count.get() - before);
        assert_eq!(
            observed
                .iter()
                .filter(|event| event.event_type == "item.delta")
                .count(),
            frames
        );
        executor.provider.as_mut().unwrap().shutdown().unwrap();
        fs::remove_dir_all(directory).unwrap();
    }
    eprintln!("durable saves before the tool call: {saves:?}");
    assert_eq!(
        saves[0], saves[1],
        "saves grew with streamed frames: {saves:?}"
    );
}

fn saved_provider_state(executor: &CodexCommandExecutor) -> CodexProviderState {
    serde_json::from_slice(&fs::read(executor.state_path()).unwrap()).unwrap()
}

#[cfg(unix)]
#[test]
fn batched_frame_state_is_saved_before_events_leave_and_survives_a_restart() {
    let (directory, mut executor) =
        streamed_turn_before_tool_call(300, 4, "get_task_context", false);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        assert!(std::time::Instant::now() < deadline);
        let events = executor.poll_events().unwrap();
        assert!(!executor.unsaved_frame_state.get());
        let saved = saved_provider_state(&executor);
        assert_eq!(
            serde_json::to_value(&saved).unwrap(),
            serde_json::to_value(executor.state.as_ref().unwrap()).unwrap()
        );
        assert_eq!(saved.pending_events, events);
        if events
            .iter()
            .any(|event| event.event_type == "semantic_tool.input")
        {
            break;
        }
        let count = events.len();
        executor.acknowledge_events(count).unwrap();
    }
    let live = executor.state.clone().unwrap();
    executor.provider.as_mut().unwrap().shutdown().unwrap();
    drop(executor);

    let mut resumed = CodexCommandExecutor::new(&directory);
    resumed.load_state_without_provider().unwrap();
    let resumed_state = resumed.state.as_ref().unwrap();
    assert_eq!(
        serde_json::to_value(resumed_state).unwrap(),
        serde_json::to_value(&live).unwrap()
    );
    assert!(resumed_state
        .tool_bridge
        .pending_calls()
        .any(|call| call.call_id == "call-streamed"));
    assert_eq!(
        resumed.retained_events().unwrap(),
        live.pending_events.iter().cloned().collect::<Vec<_>>()
    );
    fs::remove_dir_all(directory).unwrap();
}

#[cfg(unix)]
#[test]
fn batched_frame_state_is_saved_when_a_later_frame_fails() {
    let (directory, mut executor) = streamed_turn_before_tool_call(20, 0, "", true);
    assert!(executor.poll_events().is_err());
    assert!(!executor.unsaved_frame_state.get());
    let saved = saved_provider_state(&executor);
    assert_eq!(
        serde_json::to_value(&saved).unwrap(),
        serde_json::to_value(executor.state.as_ref().unwrap()).unwrap()
    );
    assert_eq!(
        saved
            .pending_events
            .iter()
            .filter(|event| event.event_type == "item.delta")
            .count(),
        20
    );
    let _ = executor.provider.as_mut().unwrap().shutdown();
    fs::remove_dir_all(directory).unwrap();
}

fn previous_release_state() -> CodexProviderState {
    let mut state = frame_test_state();
    state.config.provider = "codex".to_owned();
    state.config.driver = "codex_app_server".to_owned();
    state.config.model = None;
    state
}

#[test]
fn previous_release_state_is_rewritten_by_the_first_batched_save() {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-batched-save-upgrade-{}",
        uuid::Uuid::new_v4()
    ));
    fs::create_dir_all(&directory).unwrap();
    #[cfg(unix)]
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    let mut previous = serde_json::to_value(previous_release_state()).unwrap();
    let object = previous.as_object_mut().unwrap();
    assert!(object.remove("activeTerminalToolRejected").is_some());
    assert!(object.remove("descendantThreadIds").is_some());
    let previous_bytes = serde_json::to_vec(&previous).unwrap();
    let path = directory.join(CODEX_PROVIDER_STATE_FILE);
    fs::write(&path, &previous_bytes).unwrap();
    #[cfg(unix)]
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();

    let mut resumed = CodexCommandExecutor::new(&directory);
    resumed.load_state_without_provider().unwrap();
    assert_eq!(resumed.state.as_ref().unwrap(), &previous_release_state());
    resumed.unsaved_frame_state.set(true);
    resumed.save_unsaved_frame_state().unwrap();
    assert_eq!(resumed.persist_count.get(), 1);
    assert_ne!(fs::read(&path).unwrap(), previous_bytes);
    assert_eq!(
        serde_json::to_value(saved_provider_state(&resumed)).unwrap(),
        serde_json::to_value(resumed.state.as_ref().unwrap()).unwrap()
    );

    resumed.unsaved_frame_state.set(true);
    resumed.save_unsaved_frame_state().unwrap();
    assert_eq!(resumed.persist_count.get(), 1);

    resumed.state.as_mut().unwrap().last_agent_message = Some("streamed".to_owned());
    resumed.unsaved_frame_state.set(true);
    resumed.save_unsaved_frame_state().unwrap();
    assert_eq!(resumed.persist_count.get(), 2);
    assert_eq!(
        saved_provider_state(&resumed).last_agent_message.as_deref(),
        Some("streamed")
    );
    fs::remove_dir_all(directory).unwrap();
}

#[cfg(unix)]
#[test]
#[ignore = "timing measurement; run with --ignored --nocapture"]
fn measure_streamed_frame_cost_before_a_tool_call() {
    for retained in [0, 20, 80] {
        for frames in [50, 200] {
            let (directory, mut executor) =
                streamed_turn_before_tool_call(frames, retained, "get_task_context", false);
            let state_bytes = fs::metadata(executor.state_path()).unwrap().len();
            let before = executor.persist_count.get();
            let started = std::time::Instant::now();
            poll_until_semantic_tool_call(&mut executor);
            let elapsed = started.elapsed();
            eprintln!(
                "retained={retained} stateBytes={state_bytes} frames={} saves={} toolCallLatencyMs={:.1}",
                frames * 2,
                executor.persist_count.get() - before,
                elapsed.as_secs_f64() * 1000.0
            );
            executor.provider.as_mut().unwrap().shutdown().unwrap();
            fs::remove_dir_all(directory).unwrap();
        }
    }
}

#[cfg(unix)]
fn event_identity_for_tests() -> ProviderEventIdentity {
    ProviderEventIdentity {
        runner_instance_id: "runner-1".to_owned(),
        run_id: "run-1".to_owned(),
        normalized_session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        item_id: "item-1".to_owned(),
    }
}

#[cfg(unix)]
fn read_saved_state(path: &std::path::Path) -> CodexProviderState {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

#[cfg(unix)]
#[test]
fn courtesy_rejections_reach_the_provider_only_after_earlier_frames_are_saved() {
    let directory_slot = std::sync::Arc::new(std::sync::Mutex::new(None::<PathBuf>));
    let saved_at_rejection = std::sync::Arc::new(std::sync::Mutex::new(None::<CodexProviderState>));
    let observer_directory = std::sync::Arc::clone(&directory_slot);
    let observer_saved = std::sync::Arc::clone(&saved_at_rejection);
    let tail = r#"{"id":"courtesy-1","method":"paperclip/test/unsupported","params":{"threadId":"thread-1","turnId":"turn-1"}}"#;
    let (directory, mut executor) = streamed_turn(20, 0, tail, true, move |provider| {
        provider.sent_frame_observer = Some(Box::new(move |frame: &Value| {
            if frame["id"] != "courtesy-1" {
                return;
            }
            let directory = observer_directory.lock().unwrap().clone().unwrap();
            *observer_saved.lock().unwrap() =
                Some(read_saved_state(&directory.join(CODEX_PROVIDER_STATE_FILE)));
        }));
    });
    *directory_slot.lock().unwrap() = Some(directory.clone());
    let events = executor.poll_events().unwrap();
    assert!(events.iter().any(|event| event.event_type == "item.delta"));

    let resumed = saved_at_rejection
        .lock()
        .unwrap()
        .take()
        .expect("runnerd sent the courtesy rejection");
    assert_eq!(
        resumed
            .pending_events
            .iter()
            .filter(|event| event.event_type == "item.delta")
            .count(),
        20
    );
    assert_eq!(
        serde_json::to_value(&resumed).unwrap(),
        serde_json::to_value(executor.state.as_ref().unwrap()).unwrap()
    );
    executor.provider.as_mut().unwrap().shutdown().unwrap();
    fs::remove_dir_all(directory).unwrap();
}

#[cfg(unix)]
#[test]
fn trace_interpretations_name_only_saved_events() {
    let directory_slot = std::sync::Arc::new(std::sync::Mutex::new(None::<PathBuf>));
    let checked = std::sync::Arc::new(std::sync::Mutex::new((0usize, Vec::<String>::new())));
    let observer_directory = std::sync::Arc::clone(&directory_slot);
    let observer_checked = std::sync::Arc::clone(&checked);
    let trace_path = std::env::temp_dir().join(format!(
        "paperclip-frame-trace-{}.jsonl",
        uuid::Uuid::new_v4()
    ));
    let provider_trace_path = trace_path.clone();
    let (directory, mut executor) = streamed_turn_before_tool_call_with(40, move |provider| {
        provider.enable_trace_for_test(provider_trace_path);
        provider.interpretation_observer = Some(Box::new(move |ids: &[String]| {
            if ids.is_empty() {
                return;
            }
            let directory = observer_directory.lock().unwrap().clone().unwrap();
            let saved = read_saved_state(&directory.join(CODEX_PROVIDER_STATE_FILE));
            let identity = event_identity_for_tests();
            let saved_ids = (0..saved.next_provider_event_seq)
                .map(|sequence| identity.source_event_id(&provider_event_id(sequence)))
                .collect::<HashSet<_>>();
            let mut checked = observer_checked.lock().unwrap();
            checked.0 += ids.len();
            checked
                .1
                .extend(ids.iter().filter(|id| !saved_ids.contains(*id)).cloned());
        }));
    });
    *directory_slot.lock().unwrap() = Some(directory.clone());
    poll_until_semantic_tool_call(&mut executor);
    let (count, unsaved) = checked.lock().unwrap().clone();
    assert!(count >= 40, "trace named {count} events");
    assert!(
        unsaved.is_empty(),
        "trace named unsaved events: {unsaved:?}"
    );
    executor.provider.as_mut().unwrap().shutdown().unwrap();
    fs::remove_dir_all(directory).unwrap();
    let _ = fs::remove_file(trace_path);
}

#[cfg(unix)]
#[test]
fn a_crash_inside_an_unsaved_batch_leaves_saved_state_and_provider_output_unchanged() {
    let sent = std::sync::Arc::new(std::sync::Mutex::new(Vec::<Value>::new()));
    let observer_sent = std::sync::Arc::clone(&sent);
    let tail = r#"{"method":"item/agentMessage/delta","params":{"threadId":"thread-1","turnId":"turn-1","itemId":"message-1","delta":"last"}}"#;
    let (directory, mut executor) = streamed_turn(60, 0, tail, true, move |provider| {
        provider.sent_frame_observer = Some(Box::new(move |frame: &Value| {
            observer_sent.lock().unwrap().push(frame.clone());
        }));
    });
    let path = executor.state_path();
    let saved_before = fs::read(&path).unwrap();
    let sent_before = sent.lock().unwrap().len();
    executor
        .provider
        .as_mut()
        .unwrap()
        .hold_courtesy_responses();
    executor.poll_provider_frames(true, false).unwrap();
    assert!(executor.unsaved_frame_state.get());
    let live_next = executor.state.as_ref().unwrap().next_provider_event_seq;
    let saved_next = read_saved_state(&path).next_provider_event_seq;
    assert!(live_next >= saved_next + 121);
    assert_eq!(fs::read(&path).unwrap(), saved_before);
    assert_eq!(sent.lock().unwrap().len(), sent_before);
    executor.provider.as_mut().unwrap().shutdown().unwrap();
    drop(executor);

    let mut resumed = CodexCommandExecutor::new(&directory);
    resumed.load_state_without_provider().unwrap();
    let resumed_state = resumed.state.as_ref().unwrap();
    assert_eq!(resumed_state.next_provider_event_seq, saved_next);
    assert!(resumed_state.pending_events.is_empty());
    fs::remove_dir_all(directory).unwrap();
}

#[cfg(unix)]
fn streamed_turn_before_tool_call_with(
    frames: usize,
    prepare_provider: impl FnOnce(&mut CodexProvider),
) -> (PathBuf, CodexCommandExecutor) {
    let tail = r#"{"id":"tool-1","method":"item/tool/call","params":{"threadId":"thread-1","turnId":"turn-1","callId":"call-streamed","tool":"get_task_context","arguments":{}}}"#;
    streamed_turn(frames, 0, tail, true, prepare_provider)
}

#[cfg(unix)]
#[test]
fn a_held_cancellation_that_cannot_reach_the_provider_keeps_the_completed_turn() {
    // Shutdown during the script's `sleep 2` can orphan it for a moment.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    let _orphans = crate::process_lineage::host_orphans::may_orphan();
    let tail = r#"{"id":"tool-1","method":"item/tool/call","params":{"threadId":"thread-1","turnId":"turn-1","callId":"call-streamed","tool":"get_task_context","arguments":{}}}"#;
    let after = r#"exec 0<&-; printf '%s\n' '{"method":"turn/completed","params":{"threadId":"thread-1","turn":{"id":"turn-1","status":"completed"}}}'; sleep 2; exit 0"#;
    let (directory, mut executor) = streamed_turn_then(10, 0, tail, after, true, |_| {});
    std::thread::sleep(std::time::Duration::from_millis(200));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut observed = Vec::new();
    while !observed
        .iter()
        .any(|event: &PolledEvent| event.event_type == "turn.completed")
    {
        assert!(std::time::Instant::now() < deadline);
        let events = executor.poll_events().unwrap();
        let count = events.len();
        observed.extend(events);
        executor.acknowledge_events(count).unwrap();
    }
    assert!(observed
        .iter()
        .any(|event| event.event_type == "semantic_tool.input"));
    let saved = read_saved_state(&executor.state_path());
    assert!(saved.completed_turn_authoritative);
    if let Some(provider) = executor.provider.as_mut() {
        let _ = provider.shutdown();
    }
    fs::remove_dir_all(directory).unwrap();
}

#[cfg(unix)]
#[test]
fn trace_interpretations_survive_a_provider_exit_in_the_same_poll() {
    let named = std::sync::Arc::new(std::sync::Mutex::new(0usize));
    let observer_named = std::sync::Arc::clone(&named);
    let tail = r#"{"method":"item/agentMessage/delta","params":{"threadId":"thread-1","turnId":"turn-1","itemId":"message-1","delta":"last"}}"#;
    let trace_path = std::env::temp_dir().join(format!(
        "paperclip-frame-trace-exit-{}.jsonl",
        uuid::Uuid::new_v4()
    ));
    let provider_trace_path = trace_path.clone();
    let (directory, mut executor) =
        streamed_turn_then(20, 0, tail, "exit 0", true, move |provider| {
            provider.enable_trace_for_test(provider_trace_path);
            provider.interpretation_observer = Some(Box::new(move |ids: &[String]| {
                *observer_named.lock().unwrap() += ids.len();
            }));
        });
    std::thread::sleep(std::time::Duration::from_millis(200));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while executor.provider.is_some() {
        assert!(std::time::Instant::now() < deadline);
        let events = executor.poll_events().unwrap();
        let count = events.len();
        executor.acknowledge_events(count).unwrap();
    }
    assert!(*named.lock().unwrap() >= 41);
    fs::remove_dir_all(directory).unwrap();
    let _ = fs::remove_file(trace_path);
}

#[test]
fn a_recovered_backend_stores_large_tool_results_beside_its_state_and_replays_them() {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-result-store-backend-{}",
        uuid::Uuid::new_v4()
    ));
    fs::create_dir_all(&directory).unwrap();
    #[cfg(unix)]
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    let operation = streamed_task_context_operation();
    let mut bridge = ProviderToolBridge::default();
    bridge
        .prepare(AuthorizedToolSet {
            schema: TOOL_SET_SCHEMA.to_owned(),
            schema_version: 1,
            catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                .unwrap(),
            operations: vec![operation],
        })
        .unwrap();
    bridge
        .begin_call(
            "call-1".to_owned(),
            "get_task_context".to_owned(),
            json!({}),
        )
        .unwrap();
    // The provider turn ended with the call pending, so its late result
    // settles without a provider process.
    bridge.settle_turn("provider_turn_terminated").unwrap();
    let mut state = frame_test_state();
    state.config.provider = "codex".to_owned();
    state.config.driver = "codex_app_server".to_owned();
    state.config.command = PathBuf::from("/bin/sh");
    state.config.model = None;
    state.tool_bridge = bridge;
    CodexCommandExecutor::new(&directory)
        .persist_state(&state)
        .unwrap();

    let mut executor = CodexCommandExecutor::new(&directory);
    executor.load_state_without_provider().unwrap();
    executor.event_identity = Some(ProviderEventIdentity {
        runner_instance_id: "runner-1".to_owned(),
        run_id: "run-1".to_owned(),
        normalized_session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        item_id: "item-1".to_owned(),
    });
    let body = json!({"body": "x".repeat(20_000)});
    let execution = executor
        .deliver_semantic_result(&json!({
            "callId": "call-1", "operationId": "get_task_context",
            "result": body, "isError": false,
        }))
        .unwrap();
    assert_eq!(execution.result["status"], "settled_after_turn");
    let store = directory.join(RESULT_STORE_DIRECTORY);
    assert_eq!(fs::read_dir(&store).unwrap().count(), 1);
    let saved: Value =
        serde_json::from_slice(&fs::read(directory.join(CODEX_PROVIDER_STATE_FILE)).unwrap())
            .unwrap();
    let receipt = &saved["toolBridge"]["settledResults"]["call-1"];
    assert!(receipt["result"]["result"].is_null(), "{receipt}");
    assert_eq!(
        receipt["storedResult"]["bytes"],
        json!(serde_json::to_vec(&body).unwrap().len())
    );

    // A restarted runner returns the original result from the file.
    let mut recovered = CodexCommandExecutor::new(&directory);
    recovered.load_state_without_provider().unwrap();
    let replay = recovered
        .state
        .as_ref()
        .unwrap()
        .tool_bridge
        .replay_result("call-1", "get_task_context", &json!({}))
        .unwrap()
        .unwrap();
    assert_eq!(replay.result, body);
    // Without a server acknowledgement the body survives the next turn's save.
    recovered
        .state
        .as_mut()
        .unwrap()
        .tool_bridge
        .prepare_turn()
        .unwrap();
    assert_eq!(fs::read_dir(&store).unwrap().count(), 1);
    recovered.save_state().unwrap();
    assert_eq!(fs::read_dir(&store).unwrap().count(), 1);
    let _ = fs::remove_dir_all(&directory);
}

#[test]
fn an_unacknowledged_result_store_over_the_bound_warns_and_keeps_every_body() {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-result-store-warning-{}",
        uuid::Uuid::new_v4()
    ));
    fs::create_dir_all(&directory).unwrap();
    let limit = crate::provider_bridge::RESULT_STORE_UNACKNOWLEDGED_WARNING_BYTES;
    let large_file = directory.join("large.bin");
    fs::File::create(&large_file)
        .unwrap()
        .set_len((limit + 1) as u64)
        .unwrap();
    let small_file = directory.join("small.bin");
    fs::write(&small_file, b"12345").unwrap();
    let mut state = frame_test_state();
    let mut bridge = ProviderToolBridge::default();
    bridge.attach_result_store(&directory);
    state.tool_bridge = bridge;
    state
        .warn_if_unacknowledged_result_store_is_large()
        .unwrap();
    assert_eq!(state.pending_events.len(), 1);
    let event = &state.pending_events[0];
    assert_eq!(event.event_type, "harness.diagnostic");
    assert_eq!(
        event.payload["code"],
        crate::provider_bridge::RESULT_STORE_UNACKNOWLEDGED_WARNING_CODE
    );
    assert_eq!(event.payload["count"], json!(2));
    assert_eq!(event.payload["bytes"], json!((limit + 6) as u64));
    assert!(large_file.exists());
    assert!(small_file.exists());
    state
        .warn_if_unacknowledged_result_store_is_large()
        .unwrap();
    assert_eq!(state.pending_events.len(), 1);
    let _ = fs::remove_dir_all(&directory);
}

#[test]
fn an_acknowledged_matching_result_body_is_pruned_after_the_next_save() {
    let directory = std::env::temp_dir().join(format!(
        "paperclip-result-store-ack-{}",
        uuid::Uuid::new_v4()
    ));
    fs::create_dir_all(&directory).unwrap();
    #[cfg(unix)]
    fs::set_permissions(&directory, fs::Permissions::from_mode(0o700)).unwrap();
    let operation = streamed_task_context_operation();
    let mut bridge = ProviderToolBridge::default();
    bridge
        .prepare(AuthorizedToolSet {
            schema: TOOL_SET_SCHEMA.to_owned(),
            schema_version: 1,
            catalog_digest: authorized_tool_catalog_digest(std::slice::from_ref(&operation))
                .unwrap(),
            operations: vec![operation],
        })
        .unwrap();
    bridge
        .begin_call(
            "call-1".to_owned(),
            "get_task_context".to_owned(),
            json!({}),
        )
        .unwrap();
    bridge.settle_turn("provider_turn_terminated").unwrap();
    let mut state = frame_test_state();
    state.config.provider = "codex".to_owned();
    state.config.driver = "codex_app_server".to_owned();
    state.config.command = PathBuf::from("/bin/sh");
    state.config.model = None;
    state.tool_bridge = bridge;
    CodexCommandExecutor::new(&directory)
        .persist_state(&state)
        .unwrap();
    let mut executor = CodexCommandExecutor::new(&directory);
    executor.load_state_without_provider().unwrap();
    executor.event_identity = Some(ProviderEventIdentity {
        runner_instance_id: "runner-1".to_owned(),
        run_id: "run-1".to_owned(),
        normalized_session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        item_id: "item-1".to_owned(),
    });
    let body = json!({"body": "x".repeat(20_000)});
    let body_bytes = serde_json::to_vec(&body).unwrap();
    let initial = executor
        .deliver_semantic_result(&json!({
            "callId": "call-1", "operationId": "get_task_context",
            "result": body, "isError": false,
        }))
        .unwrap();
    assert_eq!(initial.result["status"], "settled_after_turn");
    let store = directory.join(RESULT_STORE_DIRECTORY);
    assert_eq!(fs::read_dir(&store).unwrap().count(), 1);
    // A different acknowledged digest is not recorded on the runner state.
    let mismatched = executor
        .deliver_semantic_result(&json!({
            "callId": "call-1", "operationId": "get_task_context",
            "result": body, "isError": false,
            "resultStoreAcknowledgement": {
                "sha256": format!("sha256:{}", "0".repeat(64)),
                "bytes": body_bytes.len(),
            },
        }))
        .unwrap();
    assert_eq!(mismatched.result["status"], "duplicate");
    let saved: Value =
        serde_json::from_slice(&fs::read(directory.join(CODEX_PROVIDER_STATE_FILE)).unwrap())
            .unwrap();
    assert!(saved["toolBridge"]
        .get("resultStoreAcknowledgements")
        .is_none());
    assert_eq!(fs::read_dir(&store).unwrap().count(), 1);

    // Acknowledging the exact bytes persists with the duplicate delivery; the
    // next turn's save prunes the file.
    let matching = executor
        .deliver_semantic_result(&json!({
            "callId": "call-1", "operationId": "get_task_context",
            "result": body, "isError": false,
            "resultStoreAcknowledgement": {
                "sha256": crate::provider_bridge::sha256_digest(&body_bytes),
                "bytes": body_bytes.len(),
            },
        }))
        .unwrap();
    assert_eq!(matching.result["status"], "duplicate");
    let saved: Value =
        serde_json::from_slice(&fs::read(directory.join(CODEX_PROVIDER_STATE_FILE)).unwrap())
            .unwrap();
    assert_eq!(
        saved["toolBridge"]["resultStoreAcknowledgements"]["call-1"]["bytes"],
        json!(body_bytes.len())
    );
    executor
        .state
        .as_mut()
        .unwrap()
        .tool_bridge
        .prepare_turn()
        .unwrap();
    executor.save_state().unwrap();
    assert_eq!(fs::read_dir(&store).unwrap().count(), 0);
    let _ = fs::remove_dir_all(&directory);
}

/// One provider that makes `calls` tool calls in a row, each sent as soon as
/// the previous result arrives (a code-mode script's call pattern).
#[cfg(unix)]
fn serial_tool_calls_turn(calls: usize) -> (PathBuf, CodexCommandExecutor) {
    let after = r#"n=1
      while IFS= read -r reply; do
        case "$reply" in *'"contentItems"'*) ;; *) continue ;; esac
        [ "$n" -lt CALLS ] || break
        n=$((n+1))
        printf '{"id":"tool-%s","method":"item/tool/call","params":{"threadId":"thread-1","turnId":"turn-1","callId":"call-%s","tool":"get_task_context","arguments":{}}}\n' "$n" "$n"
      done"#
        .replace("CALLS", &calls.to_string());
    let first = r#"{"id":"tool-1","method":"item/tool/call","params":{"threadId":"thread-1","turnId":"turn-1","callId":"call-1","tool":"get_task_context","arguments":{}}}"#;
    let (directory, mut executor) = streamed_turn_then(0, 0, first, &after, true, |_| {});
    executor
        .state
        .as_mut()
        .unwrap()
        .tool_bridge
        .attach_result_store(directory.join(RESULT_STORE_DIRECTORY));
    (directory, executor)
}

#[cfg(unix)]
fn tool_result_command(index: usize, body_bytes: usize) -> Command {
    Command {
        schema: "paperclip.prp.command.v1".to_owned(),
        command_id: format!("tool-result-{index}"),
        controller_seq: index as u64,
        command_type: "semantic_tool.result".to_owned(),
        issued_at: "2026-08-24T00:00:00.000Z".to_owned(),
        deadline_at: None,
        precondition: None,
        payload: json!({
            "callId": format!("call-{index}"),
            "operationId": "get_task_context",
            "result": {"body": "x".repeat(body_bytes)},
            "isError": false,
        }),
    }
}

/// The runner's order for a polled batch (`commit_executor_events`): an event
/// it holds no receipt for goes to its outbox, then the batch is
/// acknowledged. Returns how many events were new to the runner.
#[cfg(unix)]
fn commit_as_the_runner_does(
    runner: &mut crate::durable::DurableState,
    config: &crate::durable::DurableRunnerConfig,
    executor: &mut CodexCommandExecutor,
    events: Vec<PolledEvent>,
) -> usize {
    let count = events.len();
    let mut new_to_the_runner = 0;
    for event in events {
        if !runner
            .has_executor_event_receipt(
                &event.executor_event_id,
                &event.event_type,
                event.priority,
                &event.payload,
            )
            .unwrap()
        {
            runner
                .enqueue_executor_event(
                    config,
                    event.executor_event_id,
                    event.event_type,
                    event.priority,
                    event.payload,
                )
                .unwrap();
            new_to_the_runner += 1;
        }
    }
    executor.acknowledge_events(count).unwrap();
    new_to_the_runner
}

/// The guarantee behind an acknowledgement that is not a save of its own: a
/// process that dies right after it leaves the acknowledged batch in the saved
/// queue, the next process hands that batch out again, and the runner's
/// receipt journal recognizes every event in it, so its outbox gains nothing.
#[cfg(unix)]
#[test]
fn a_crash_right_after_an_acknowledgement_replays_only_events_the_runner_holds() {
    let (directory, mut executor) = serial_tool_calls_turn(1);
    let config = crate::durable::DurableRunnerConfig {
        connect_url: "ws://127.0.0.1/runner".to_owned(),
        ca_bundle_path: None,
        state_dir: directory.clone(),
        runner_instance_id: "runner-1".to_owned(),
        environment_lease_id: "lease-1".to_owned(),
        run_id: "run-1".to_owned(),
        normalized_session_id: "session-1".to_owned(),
        turn_id: "turn-1".to_owned(),
        item_id: "item-1".to_owned(),
        runner_version: "0.0.0".to_owned(),
        runner_digest: "sha256:test".to_owned(),
        acpx_launch_profile: None,
        opencode_launch_profile: None,
        cursor_cloud_launch_profile: None,
        max_outbox_bytes: 1024 * 1024,
        p0_reserve_bytes: 64 * 1024,
        max_frame_bytes: 1024 * 1024,
        reconnect_delay: std::time::Duration::from_millis(1),
        reconnect_grace: None,
        max_runtime: std::time::Duration::from_secs(60),
        turn_scoped: false,
        controller_silence: crate::durable::DEFAULT_CONTROLLER_SILENCE,
    };
    let mut runner = crate::durable::DurableState::new(&config);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        assert!(std::time::Instant::now() < deadline);
        let events = executor.poll_events().unwrap();
        let input = events
            .iter()
            .any(|event| event.event_type == "semantic_tool.input");
        commit_as_the_runner_does(&mut runner, &config, &mut executor, events);
        if input {
            break;
        }
    }
    let outbox = runner.outbox.clone();
    assert_eq!(
        outbox
            .iter()
            .filter(|event| event.event_type == "semantic_tool.input")
            .count(),
        1
    );
    // The process dies here: no shutdown, no further save.
    drop(executor);
    let state_path = directory.join(CODEX_PROVIDER_STATE_FILE);
    let saved: Value = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
    assert!(
        saved["pendingEvents"]
            .as_array()
            .unwrap()
            .iter()
            .any(|event| event["eventType"] == "semantic_tool.input"),
        "the acknowledged batch is still in the saved queue: {saved}"
    );

    let mut recovered = CodexCommandExecutor::new(&directory);
    recovered.load_state_without_provider().unwrap();
    let replayed = recovered.retained_events().unwrap();
    assert!(replayed
        .iter()
        .any(|event| event.event_type == "semantic_tool.input"));
    assert!(replayed.len() <= MAX_EVENTS_PER_POLL);
    assert_eq!(
        commit_as_the_runner_does(&mut runner, &config, &mut recovered, replayed),
        0,
        "the runner already holds every replayed event"
    );
    assert_eq!(runner.outbox, outbox);
    // The next hand-off saves the queue without the acknowledged batch.
    assert!(recovered.retained_events().unwrap().is_empty());
    let saved: Value = serde_json::from_slice(&fs::read(&state_path).unwrap()).unwrap();
    assert_eq!(saved["pendingEvents"], json!([]), "{saved}");
    let _ = fs::remove_dir_all(directory);
}

#[cfg(unix)]
#[test]
fn acknowledging_a_tool_calls_events_adds_no_provider_state_save() {
    let calls = 40;
    let (directory, mut executor) = serial_tool_calls_turn(calls);
    let mut per_call = Vec::new();
    let mut elapsed = Vec::new();
    for index in 1..=calls {
        let started = std::time::Instant::now();
        let before = executor.persist_count.get();
        // The runner's order: poll, commit to its outbox, acknowledge.
        let observed = poll_until_semantic_tool_call(&mut executor);
        let input_saves = executor.persist_count.get() - before;
        executor.acknowledge_events(observed.len()).unwrap();
        let acknowledged_saves = executor.persist_count.get() - before;
        // The result arrives as the runner delivers it: a command, not a
        // direct call, so whatever a command saves first is counted too.
        let delivered = executor
            .execute(&tool_result_command(index, 3_000))
            .unwrap();
        assert_eq!(delivered.result["status"], "delivered");
        let reply_saves = executor.persist_count.get() - before;
        // The result event is retained, committed and acknowledged next.
        let retained = executor.retained_events().unwrap();
        assert!(retained
            .iter()
            .any(|event| event.event_type == "semantic_tool.result"));
        executor.acknowledge_events(retained.len()).unwrap();
        per_call.push((
            input_saves,
            acknowledged_saves,
            reply_saves,
            executor.persist_count.get() - before,
        ));
        elapsed.push(started.elapsed());
    }
    let state_bytes = fs::metadata(directory.join(CODEX_PROVIDER_STATE_FILE))
        .unwrap()
        .len();
    eprintln!(
        "B1 serial tool calls: saves per call (input, +ack, +reply, +result ack) first={:?} last={:?}; ms per call first={:?} last={:?}; state bytes after {calls} calls={state_bytes}",
        per_call[0],
        per_call[calls - 1],
        elapsed[0],
        elapsed[calls - 1],
    );
    // One save admits the call before its event leaves, one records the
    // result before the reply, and one follows the acknowledged result event,
    // when no call is in flight any more. Acknowledging the call's input
    // while the call is in flight adds none, and neither does the start of
    // the result command: the result's own save carries that trim. The first
    // call's input may show one more save, for the turn's opening events.
    assert!(
        per_call.iter().all(
            |(input, acknowledged, reply, result)| (1..=2).contains(input)
                && acknowledged == input
                && *reply == input + 1
                && *result == reply + 1
        ),
        "{per_call:?}"
    );
    assert!(
        per_call[1..].iter().all(|(input, ..)| *input == 1),
        "{per_call:?}"
    );
    // Shutdown still leaves no acknowledged event in the saved state.
    executor.shutdown().unwrap();
    let saved: Value =
        serde_json::from_slice(&fs::read(directory.join(CODEX_PROVIDER_STATE_FILE)).unwrap())
            .unwrap();
    assert_eq!(saved["pendingEvents"], json!([]), "{saved}");
    let _ = fs::remove_dir_all(directory);
}
