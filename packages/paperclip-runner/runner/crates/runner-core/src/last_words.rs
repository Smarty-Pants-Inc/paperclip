//! Process-exit diagnostics. Keep only a count and the first matching Pi proxy
//! ending (subsequent messages may describe errors during shutdown).
#[derive(Clone, Copy, Default)]
pub(crate) struct LastWords {
    ending: Option<&'static str>,
    lines: u64,
}

impl LastWords {
    pub(crate) fn observe(&mut self, line: &str) {
        self.lines = self.lines.saturating_add(1);
        self.ending = self.ending.or_else(|| pi_ending(line));
    }

    pub(crate) fn report(self, pi: bool) -> (&'static str, u64) {
        (self.ending.filter(|_| pi).unwrap_or("other"), self.lines)
    }
}

fn pi_ending(line: &str) -> Option<&'static str> {
    // failProxy flattens the error, its stack and Pi's stderr into one line.
    // Require identical sentences at the start of both the error and stack;
    // never search a stack frame or Pi's own text for an explanation.
    let sentence = if let Some(rest) = line.strip_prefix("[pi] fatal proxy error: Error: ") {
        let (message, stack) = rest.split_once(" Error: ")?;
        stack.strip_prefix(message)?.strip_prefix("     at ")?;
        message
    } else {
        line
    };
    Some(match sentence {
        "Pi event backlog exceeded 4 MiB" => "event_backlog",
        "Pi facade output frame exceeded its 4 MiB frame limit" => "frame_limit",
        "Pi facade output stalled: its reader took nothing for 300 seconds with the backlog at its bound" => "output_stalled",
        "[pi] output drain failed" => "output_drain",
        "[pi] shutdown failed" => "shutdown",
        "Invalid Pi facade JSON-RPC input" => "input_invalid",
        "Pi RPC record exceeds 8 MiB" => "input_limit",
        _ => {
            let how = sentence.strip_prefix("Pi exited unexpectedly (")?.strip_suffix(')')?;
            let signal = matches!(how, "SIGABRT" | "SIGBUS" | "SIGFPE" | "SIGHUP" | "SIGILL" |
                "SIGINT" | "SIGKILL" | "SIGPIPE" | "SIGQUIT" | "SIGSEGV" | "SIGSYS" |
                "SIGTERM" | "SIGTRAP" | "SIGXCPU");
            let code = how.parse::<u8>().is_ok_and(|n| n.to_string() == how);
            if !signal && !code {
                return None;
            }
            "pi_exited"
        }
    })
}
