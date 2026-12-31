//! What a person asks for while the controller takes no events is answered behind all that the provider has written until then.
#![cfg(target_os = "linux")]

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use paperclip_runner_core::codex_provider::{
    CodexProvider, CodexProviderConfig, CodexProviderEvent,
};

const TURN: &str = "turn-behind-output";
/// One of them reads this process's memory.
static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

/// A provider that writes `count` pieces of `bytes` before it answers a turn/steer or a turn/interrupt, or, with `answers` false, never answers.
fn provider(count: usize, bytes: usize, answers: bool) -> CodexProvider {
    let script = r#"
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  case "$line" in
    *'"method":"initialize"'*) printf '{"id":%s,"result":{}}\n' "$id" ;;
    *'"method":"thread/start"'*) printf '{"id":%s,"result":{"thread":{"id":"thread-behind-output"}}}\n' "$id" ;;
    *'"method":"turn/start"'*) printf '{"id":%s,"result":{"turn":{"id":"__TURN__"}}}\n' "$id" ;;
    *'"method":"turn/steer"'*|*'"method":"turn/interrupt"'*)
      awk 'BEGIN { text = " "; while (length(text) < __BYTES__) text = text text; text = substr(text, 1, __BYTES__)
        head = "{\"method\":\"item/agentMessage/delta\",\"params\":{\"threadId\":\"thread-behind-output\",\"turnId\":\"__TURN__\",\"itemId\":\"answer\",\"delta\":\""
        for (i = 0; i < __COUNT__; i++) print head i text "\"}}" }'
      if __ANSWERS__; then printf '{"id":%s,"result":{}}\n' "$id"; fi ;;
  esac
done
"#
    .replace("__TURN__", TURN)
    .replace("__BYTES__", &bytes.to_string())
    .replace("__COUNT__", &count.to_string())
    .replace("__ANSWERS__", if answers { "true" } else { "false" });
    let cwd = std::env::current_dir()
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let config = CodexProviderConfig {
        provider: "codex".to_owned(),
        driver: "codex_app_server".to_owned(),
        provider_version: "behind-output-fixture".to_owned(),
        command: PathBuf::from("/bin/sh"),
        args: vec!["-c".to_owned(), script],
        cwd: cwd.clone(),
        model: None,
        provider_session_id: None,
        instructions: "Test only.".to_owned(),
        approval_policy: "never".to_owned(),
        externally_sandboxed: false,
        read_only: false,
        include_skill_instructions: None,
        conversation_mode: None,
    };
    let mut provider = CodexProvider::start(&config, None).unwrap();
    provider.start_turn("Work for a while.", &cwd).unwrap();
    provider
}

fn resident_kib() -> usize {
    std::fs::read_to_string(Path::new("/proc/self/status"))
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| value.trim().trim_end_matches(" kB").parse().ok())
        .unwrap()
}

/// The numbers of the pieces in the order they are told.
fn told(provider: &mut CodexProvider, count: usize) -> Vec<usize> {
    let mut told = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(120);
    while told.len() < count {
        assert!(
            Instant::now() < deadline,
            "{} of {count} pieces",
            told.len()
        );
        if let Some(CodexProviderEvent::Notification { method, params, .. }) =
            provider.poll().unwrap()
        {
            if method == "item/agentMessage/delta" {
                told.push(
                    params["delta"]
                        .as_str()
                        .unwrap()
                        .trim_end()
                        .parse()
                        .unwrap(),
                );
            }
        }
    }
    told
}

#[test]
fn a_message_and_a_stop_are_answered_behind_all_that_a_waiting_provider_has_written() {
    let _alone = ONE_AT_A_TIME.lock();
    // About what the Pi proxy keeps before it holds its model: 3 MiB, in the shortest lines.
    let count = 20_000;
    for stop in [false, true] {
        let mut provider = provider(count, 1, true);
        let answered = if stop {
            provider.interrupt_turn(Some("person_stop"))
        } else {
            provider.steer_turn("Also look at March.", None)
        };
        answered.unwrap();
        assert_eq!(told(&mut provider, count), (0..count).collect::<Vec<_>>());
    }
}

#[test]
fn what_lies_before_an_answer_is_bounded_by_its_bytes_and_by_its_number() {
    let _alone = ONE_AT_A_TIME.lock();
    // Many small ones, and few big ones: more of each than may be kept.
    for (count, bytes, refused) in [
        (400_000, 1, "too many messages before a request response"),
        (12, 3 * 1024 * 1024, "16 MiB aggregate limit"),
    ] {
        let mut provider = provider(count, bytes, false);
        let before = resident_kib();
        let error = provider
            .steer_turn("Also look at March.", None)
            .unwrap_err()
            .to_string();
        let grown = resident_kib().saturating_sub(before);
        println!("{count} messages of {bytes} bytes: {grown} KiB more, {error}");
        assert!(error.contains(refused), "{error}");
        assert!(grown < 128 * 1024, "{grown} KiB");
    }
}
