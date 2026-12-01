#[cfg(unix)]
mod event_wait {
    use super::*;
    use crate::durable::{CommandExecution, CommandExecutor, EventPriority, PolledEvent};
    use crate::process_supervisor::{ProcessOutput, ProviderEventSource, SupervisedProcess};
    use std::sync::Mutex;

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Mode {
        Wake,
        Batch,
        ControlDuringPoll,
        Window,
    }

    impl Mode {
        fn event_count(self) -> usize {
            match self {
                Self::Wake => 1,
                Self::Window => 129,
                _ => 3,
            }
        }
    }

    struct OutputExecutor {
        process: Option<SupervisedProcess>,
        mode: Mode,
        next: usize,
        delays: Arc<Mutex<Vec<Duration>>>,
        log: Arc<Mutex<Vec<String>>>,
        in_poll: mpsc::Sender<()>,
        resume: mpsc::Receiver<()>,
    }

    impl CommandExecutor for OutputExecutor {
        fn execute(&mut self, command: &Command) -> Result<CommandExecution, DurableRunnerError> {
            self.log.lock().unwrap().push(command.command_type.clone());
            if command.command_type == "session.open" {
                let count = self.mode.event_count();
                let timestamp = if cfg!(target_os = "linux") {
                    "date +%s%N"
                } else {
                    "perl -MTime::HiRes=time -e 'printf \"%.0f\\n\", time*1e9'"
                };
                self.process = Some(SupervisedProcess::spawn(
                    Path::new("/bin/sh"),
                    &["-c".to_owned(), format!(
                        "sleep 0.05; i=0; while [ $i -lt {count} ]; do {timestamp}; i=$((i+1)); sleep 0.005; done; cat >/dev/null"
                    )],
                    Duration::from_millis(100),
                    1024,
                ).unwrap());
            }
            if self.mode == Mode::Window && command.command_type == "session.snapshot" {
                assert_eq!(self.next, 128, "ACK debt must bound live ingress");
            }
            Ok(CommandExecution::result(json!({"status":"completed"})))
        }

        fn provider_poll_is_live(&self) -> bool {
            self.process.is_some()
        }

        fn provider_event_source(&self) -> Option<ProviderEventSource<'_>> {
            self.process.as_ref().map(SupervisedProcess::event_source)
        }

        fn poll_events(&mut self) -> Result<Vec<PolledEvent>, DurableRunnerError> {
            self.log.lock().unwrap().push("poll".to_owned());
            if self.mode == Mode::ControlDuringPoll && self.next == 0 {
                self.in_poll.send(()).unwrap();
                self.resume.recv_timeout(Duration::from_secs(2)).unwrap();
            }
            // Deliberately expose one frame per poll to exercise consecutive
            // readiness, not just the Vec batching that already worked.
            if let Some(process) = &self.process {
                if let Ok(ProcessOutput::Stdout(line)) = process.try_recv() {
                    let ready_at = UNIX_EPOCH + Duration::from_nanos(line.trim().parse().unwrap());
                    self.delays
                        .lock()
                        .unwrap()
                        .push(SystemTime::now().duration_since(ready_at).unwrap());
                    self.next += 1;
                    return Ok(vec![PolledEvent {
                        executor_event_id: format!("output_{}", self.next),
                        event_type: "provider.notice.recorded".to_owned(),
                        priority: EventPriority::P1,
                        payload: json!({"index":self.next}),
                    }]);
                }
            }
            Ok(Vec::new())
        }

        fn shutdown(&mut self) -> Result<(), DurableRunnerError> {
            if let Some(mut process) = self.process.take() {
                process.terminate_group().unwrap();
            }
            Ok(())
        }
    }

    #[test]
    fn provider_output_wakes_the_control_wait() {
        exercise(Mode::Wake);
    }

    #[test]
    fn ready_provider_events_do_not_wait_for_individual_controller_acks() {
        exercise(Mode::Batch);
    }

    #[test]
    fn a_command_arriving_during_a_poll_precedes_the_next_poll() {
        exercise(Mode::ControlDuringPoll);
    }

    #[test]
    fn live_ingress_stops_at_the_window_until_a_cumulative_ack() {
        exercise(Mode::Window);
    }

    #[test]
    fn both_ready_prefers_control_and_an_empty_wait_keeps_the_idle_bound() {
        use std::os::fd::AsFd;
        use std::os::unix::net::UnixStream;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = config(listener.local_addr().unwrap().port());
        let state = test_state(&config);
        let server_config = config.clone();
        let server_state = state.clone();
        let (queued, ready) = mpsc::channel();
        let (done, finished) = mpsc::channel();
        let (authenticated, auth_done) = mpsc::channel();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream.set_nodelay(true).unwrap();
            let mut socket = accept(stream).unwrap();
            let expires = current_unix_ms().unwrap() + 60_000;
            let mut secure = server_authenticate(
                &mut socket,
                &server_config,
                &server_state,
                ServerCredential {
                    token: "bootstrap-secret",
                    kind: "bootstrap",
                    lease_id: None,
                    expires_at_unix_ms: expires,
                    revocation_epoch: 0,
                },
            );
            send_secure(
                &mut socket,
                &mut secure,
                &server_config,
                &welcome(
                    &server_state,
                    "connection_1",
                    Some("lease-secret"),
                    expires,
                    0,
                    Vec::new(),
                ),
            );
            auth_done.recv_timeout(Duration::from_secs(2)).unwrap();
            send_secure(
                &mut socket,
                &mut secure,
                &server_config,
                &control(
                    &server_state,
                    "connection_1",
                    "ack",
                    json!({"ackedSourceSeq":0}),
                ),
            );
            queued.send(()).unwrap();
            finished.recv_timeout(Duration::from_secs(3)).unwrap();
        });
        let endpoint = RunnerTransportEndpoint::new(&config.connect_url, &config.run_id).unwrap();
        let (mut transport, _) = AuthenticatedTransport::connect(
            &endpoint,
            &config,
            &state,
            Some(&BootstrapTicket::new("bootstrap-secret".to_owned()).unwrap()),
            None,
            Instant::now() + Duration::from_secs(2),
        )
        .unwrap()
        .unwrap();
        authenticated.send(()).unwrap();
        ready.recv_timeout(Duration::from_secs(2)).unwrap();
        // The control frame must be at the receiver, not merely sent by a
        // thread that can run before TCP delivery. Authentication read no tail.
        assert!(
            transport
                .socket
                .tcp_stream()
                .unwrap()
                .peek(&mut [0])
                .unwrap()
                > 0
        );
        let (mut readable, mut writer) = UnixStream::pair().unwrap();
        writer.write_all(&[1]).unwrap();
        let message = transport
            .receive_json_or_provider(ProviderEventSource::new(readable.as_fd(), true))
            .unwrap()
            .unwrap();
        assert_eq!(message["kind"], "ack");
        readable.read_exact(&mut [0]).unwrap();
        let started = Instant::now();
        assert!(transport
            .receive_json_or_provider(ProviderEventSource::new(readable.as_fd(), false))
            .unwrap()
            .is_none());
        assert!(
            started.elapsed() >= Duration::from_millis(200),
            "an empty loop must not busy poll"
        );
        done.send(()).unwrap();
        server.join().unwrap();
    }

    fn exercise(mode: Mode) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut config = config(listener.local_addr().unwrap().port());
        // Keep the flow-control fixture below its byte limit. The ordinary
        // 64 KiB transport fixture cannot hold 128 durable event envelopes.
        config.max_outbox_bytes = 1024 * 1024;
        config.max_runtime = Duration::from_secs(if mode == Mode::Window { 20 } else { 4 });
        let directory = std::env::temp_dir().join(format!(
            "paperclip-event-wait-{}-{mode:?}",
            uuid::Uuid::new_v4()
        ));
        config.state_dir = directory.clone();
        let state = test_state(&config);
        let server_config = config.clone();
        let server_state = state.clone();
        let (in_poll, entered) = mpsc::channel();
        let (resume, resumed) = mpsc::channel();
        let server = thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .unwrap();
            let mut socket = accept(stream).unwrap();
            let expires = current_unix_ms().unwrap() + 60_000;
            let mut secure = server_authenticate(
                &mut socket,
                &server_config,
                &server_state,
                ServerCredential {
                    token: "bootstrap-secret",
                    kind: "bootstrap",
                    lease_id: None,
                    expires_at_unix_ms: expires,
                    revocation_epoch: 0,
                },
            );
            send_secure(
                &mut socket,
                &mut secure,
                &server_config,
                &welcome(
                    &server_state,
                    "connection_1",
                    Some("lease-secret"),
                    expires,
                    0,
                    Vec::new(),
                ),
            );
            let command = |seq, kind| {
                json!({
                    "schema":"paperclip.prp.command.v1", "commandId":format!("command_{seq}"),
                    "controllerSeq":seq, "type":kind, "issuedAt":"2026-08-24T00:00:00.000Z", "payload":{},
                })
            };
            send_secure(
                &mut socket,
                &mut secure,
                &server_config,
                &control(
                    &server_state,
                    "connection_1",
                    "command",
                    command(1, "session.open"),
                ),
            );
            assert_eq!(
                receive_secure(&mut socket, &mut secure, &server_config)["kind"],
                "command_result"
            );
            if mode == Mode::ControlDuringPoll {
                entered.recv_timeout(Duration::from_secs(2)).unwrap();
                send_secure(
                    &mut socket,
                    &mut secure,
                    &server_config,
                    &control(
                        &server_state,
                        "connection_1",
                        "command",
                        command(2, "session.snapshot"),
                    ),
                );
                // The command is on the wire before this poll can return.
                resume.send(()).unwrap();
            }
            let count = mode.event_count();
            let mut events = 0;
            let mut snapshot = mode != Mode::ControlDuringPoll;
            while events < count || !snapshot {
                let frame = receive_secure(&mut socket, &mut secure, &server_config);
                if frame["kind"] == "command_result" {
                    assert_eq!(frame["payload"]["commandType"], "session.snapshot");
                    snapshot = true;
                } else {
                    assert_eq!(frame["kind"], "event");
                    events += 1;
                    assert_eq!(frame["payload"]["payload"]["index"], events);
                    if mode == Mode::Window && events == 128 {
                        send_secure(
                            &mut socket,
                            &mut secure,
                            &server_config,
                            &control(
                                &server_state,
                                "connection_1",
                                "command",
                                command(2, "session.snapshot"),
                            ),
                        );
                        let result = receive_secure(&mut socket, &mut secure, &server_config);
                        assert_eq!(
                            result["kind"], "command_result",
                            "the 129th event must wait for credit"
                        );
                        send_secure(
                            &mut socket,
                            &mut secure,
                            &server_config,
                            &control(
                                &server_state,
                                "connection_1",
                                "ack",
                                json!({"ackedSourceSeq":128}),
                            ),
                        );
                    }
                }
            }
            // No ACK until the entire ready suffix has arrived.
            send_secure(
                &mut socket,
                &mut secure,
                &server_config,
                &control(
                    &server_state,
                    "connection_1",
                    "ack",
                    json!({"ackedSourceSeq":count}),
                ),
            );
            let shutdown_seq = if matches!(mode, Mode::ControlDuringPoll | Mode::Window) {
                3
            } else {
                2
            };
            send_secure(
                &mut socket,
                &mut secure,
                &server_config,
                &control(
                    &server_state,
                    "connection_1",
                    "command",
                    command(shutdown_seq, "runner.shutdown"),
                ),
            );
            assert_eq!(
                receive_secure(&mut socket, &mut secure, &server_config)["kind"],
                "command_result"
            );
            send_secure(
                &mut socket,
                &mut secure,
                &server_config,
                &control(
                    &server_state,
                    "connection_1",
                    "command_result_ack",
                    json!({
                        "commandId":format!("command_{shutdown_seq}"), "commandType":"runner.shutdown",
                        "controllerSeq":shutdown_seq, "status":"completed",
                    }),
                ),
            );
        });
        let log = Arc::new(Mutex::new(Vec::new()));
        let delays = Arc::new(Mutex::new(Vec::new()));
        let result = super::super::super::run_durable_runner(
            config,
            BootstrapTicket::new("bootstrap-secret".to_owned()).unwrap(),
            OutputExecutor {
                process: None,
                mode,
                next: 0,
                delays: delays.clone(),
                log: log.clone(),
                in_poll,
                resume: resumed,
            },
        );
        let server_result = server.join();
        eprintln!(
            "event_wait mode={mode:?} output_ready_to_poll={:?} calls={:?}",
            delays.lock().unwrap(),
            log.lock().unwrap()
        );
        result.unwrap();
        server_result.unwrap();
        if mode == Mode::ControlDuringPoll {
            let calls = log.lock().unwrap();
            let first_poll = calls.iter().position(|s| s == "poll").unwrap();
            assert_eq!(
                calls[first_poll + 1],
                "session.snapshot",
                "control must win before another poll"
            );
        }
        if mode == Mode::Wake {
            // Tail delays in the other modes intentionally include per-event
            // durable fsyncs and command handling, not just the control wait.
            assert!(
                delays.lock().unwrap()[0] < Duration::from_millis(150),
                "ready provider output waited for the idle control timeout"
            );
        }
        std::fs::remove_dir_all(directory).unwrap();
    }
}
