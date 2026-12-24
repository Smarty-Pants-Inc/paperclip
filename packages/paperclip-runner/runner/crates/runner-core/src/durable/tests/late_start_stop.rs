/// Fork: the controller sends a start again whose answer was lost with the connection, or one the Runner refuses, and a
/// person's stop arrives right behind it. The Runner starts nothing for such a command, so that stop has nothing to end.
/// It must not end the start the next command makes.
#[cfg(unix)]
#[test]
fn a_stop_for_a_start_that_is_sent_again_does_not_end_the_next_start() {
    a_stop_behind_a_command_that_does_not_run("again", 1, "completed");
}

#[cfg(unix)]
#[test]
fn a_stop_for_a_start_that_is_refused_does_not_end_the_next_start() {
    a_stop_behind_a_command_that_does_not_run("refused", 9, "rejected");
}

#[cfg(unix)]
fn a_stop_behind_a_command_that_does_not_run(name: &str, sequence: u64, status: &'static str) {
    use std::sync::atomic::AtomicBool;

    /// Every command but the shutdown starts a provider, which looks at the signal it was given last, as the real one does.
    struct Starts(Option<Arc<AtomicBool>>);

    impl super::super::CommandExecutor for Starts {
        fn watch_for_stop(&mut self, stop: Arc<AtomicBool>) {
            self.0 = Some(stop);
        }

        fn execute(
            &mut self,
            command: &Command,
        ) -> Result<super::super::CommandExecution, DurableRunnerError> {
            assert_ne!(command.command_type, "session.open");
            if self
                .0
                .as_ref()
                .is_some_and(|stop| stop.load(Ordering::Relaxed))
            {
                return Err(DurableRunnerError::invalid("the start was stopped"));
            }
            Ok(super::super::CommandExecution::result(
                json!({"status": "started"}),
            ))
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut config = config(listener.local_addr().unwrap().port());
    config.max_runtime = Duration::from_secs(20);
    let directory = std::env::temp_dir().join(format!(
        "paperclip-runner-late-start-stop-{}-{name}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&directory);
    config.state_dir = directory.clone();
    let command = |sequence: u64, command_type: &str| {
        json!({
            "schema": "paperclip.prp.command.v1",
            "commandId": format!("command_{sequence}"),
            "controllerSeq": sequence,
            "type": command_type,
            "issuedAt": "2026-12-23T00:00:00.000Z",
            "payload": {},
        })
    };
    {
        // This Runner opened the session; the connection was lost before the answer.
        let store = super::super::DurableStateStore::new(&directory).unwrap();
        let (mut state, _) = store.load_or_create(&config).unwrap();
        let opened: Command = serde_json::from_value(command(1, "session.open")).unwrap();
        state.begin_command(&opened).unwrap();
        state
            .complete_command(&opened, json!({"status": "opened"}))
            .unwrap();
        store.save(&state).unwrap();
    }

    let state = test_state(&config);
    let expires = current_unix_ms().unwrap() + 60_000;
    let server_config = config.clone();
    let opening = command(sequence, "session.open");
    let (turn, shutdown) = (command(2, "turn.start"), command(3, "runner.shutdown"));
    let server = thread::spawn(move || {
        let (stream, _) = listener.accept().unwrap();
        let mut socket = accept(stream).unwrap();
        let mut secure = server_authenticate(
            &mut socket,
            &server_config,
            &state,
            ServerCredential {
                token: "bootstrap-secret",
                kind: "bootstrap",
                lease_id: None,
                expires_at_unix_ms: expires,
                revocation_epoch: 0,
            },
        );
        let control = |kind: &str, payload: Value| control(&state, "connection_1", kind, payload);
        let stop = control("start_stop", json!({"commandId": opening["commandId"]}));
        let welcome = welcome(
            &state,
            "connection_1",
            Some("lease-secret"),
            expires,
            0,
            vec![opening.clone()],
        );
        // In one write, so the stop is there while the command is worked on.
        for message in [welcome, stop] {
            let frame = secure
                .encrypt(&serde_json::to_vec(&message).unwrap(), true)
                .unwrap();
            socket
                .write(encode_plain_message(&frame, server_config.max_frame_bytes).unwrap())
                .unwrap();
        }
        socket.flush().unwrap();
        // The next answer; the events before it are acknowledged.
        let result = |socket: &mut WebSocket<TcpStream>, secure: &mut SecureChannel| loop {
            let message = receive_secure(socket, secure, &server_config);
            if message["kind"] == "command_result" {
                break message["payload"].clone();
            }
            if message["kind"] == "event" {
                let ack = json!({"ackedSourceSeq": message["payload"]["sourceSeq"]});
                send_secure(socket, secure, &server_config, &control("ack", ack));
            }
        };
        let opened = result(&mut socket, &mut secure);
        assert_eq!(opened["commandId"], opening["commandId"]);
        assert_eq!(opened["status"], status, "{opened}");
        send_secure(
            &mut socket,
            &mut secure,
            &server_config,
            &control("command", turn),
        );
        let started = result(&mut socket, &mut secure);
        assert_eq!(started["commandId"], "command_2");
        // Before the assertion, so a red case ends at once.
        send_secure(
            &mut socket,
            &mut secure,
            &server_config,
            &control("command", shutdown),
        );
        let ended = result(&mut socket, &mut secure);
        send_secure(
            &mut socket,
            &mut secure,
            &server_config,
            &control(
                "command_result_ack",
                json!({"commandId": "command_3", "commandType": "runner.shutdown", "controllerSeq": 3, "status": ended["status"]}),
            ),
        );
        while receive_plain(&mut socket, server_config.max_frame_bytes).is_ok() {}
        started
    });

    super::super::run_durable_runner(
        config,
        BootstrapTicket::new("bootstrap-secret".to_owned()).unwrap(),
        Starts(None),
    )
    .unwrap();
    let started = server.join().unwrap();
    assert_eq!(started["status"], "completed", "{name}: {started}");
    std::fs::remove_dir_all(directory).unwrap();
}
