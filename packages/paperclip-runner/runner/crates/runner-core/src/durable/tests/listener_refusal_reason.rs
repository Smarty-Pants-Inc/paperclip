//! Fork-only (pi_rpc): the Runner's listener names which test refused an upgrade, never the request's values.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::thread;
use std::time::{Duration, Instant};

use super::RunnerTransportEndpoint;

/// The listener refuses an upgrade that is not exactly its own (another path, a query string, an extensions header), and the
/// error names which test refused it, never the request's own path, query or header values.
#[test]
fn listener_refusal_names_the_test_that_refused_and_never_the_request_values() {
    let path = "/api/runner/v1/connect/run_1";
    for (cause, request_path, extra_header) in [
        (
            "path_mismatch",
            "/api/runner/v1/connect/other-run-secret".to_owned(),
            "",
        ),
        ("query", format!("{path}?ticket=query-secret"), ""),
        (
            "extensions",
            path.to_owned(),
            "Sec-WebSocket-Extensions: x-extension-secret\r\n",
        ),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let endpoint = RunnerTransportEndpoint::Listen {
            listener,
            path: path.to_owned(),
        };
        let request = format!(
            "GET {request_path} HTTP/1.1\r\nHost: {address}\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n{extra_header}\r\n"
        );
        let peer = thread::spawn(move || {
            let mut stream = TcpStream::connect(address).unwrap();
            stream.write_all(request.as_bytes()).unwrap();
            let mut response = String::new();
            let _ = stream.read_to_string(&mut response);
            response
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        let error = loop {
            match endpoint.open(64 * 1024, None, deadline) {
                Ok(None) => thread::sleep(Duration::from_millis(5)),
                Ok(Some(_)) => panic!("{cause}: an altered upgrade was accepted"),
                Err(error) => break error.to_string(),
            }
        };
        let response = peer.join().unwrap();
        assert!(response.starts_with("HTTP/1.1 400"), "{cause}: {response}");
        assert!(
            error.contains("runner ingress WebSocket upgrade failed"),
            "{cause}: {error}"
        );
        assert!(
            error.contains(&format!("refused: {cause}")),
            "{cause}: {error}"
        );
        for secret in ["other-run-secret", "query-secret", "x-extension-secret"] {
            assert!(!error.contains(secret), "{cause}: {error}");
        }
    }
}
