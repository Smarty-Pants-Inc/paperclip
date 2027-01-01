//! Fork: the name of a provider's ending, for the exit diagnostic. A provider often writes its reason on stderr. The report has a
//! name for it, never its text: each line is compared, as it is read, with the fixed sentences our own Pi driver ends with, and
//! only a name from this closed list and the number of lines go on.

use std::sync::LazyLock;

/// Every sentence is a whole line of the Pi driver (`pi-app-server-proxy.cjs`), byte for byte.
static ENDINGS: LazyLock<Vec<(String, &'static str)>> = LazyLock::new(|| {
    let fixed = [
        ("Pi event backlog exceeded 4 MiB", "event_backlog"),
        ("Pi facade output frame exceeded its 4 MiB frame limit", "frame_limit"),
        ("Pi facade output stalled: its reader took nothing for 300 seconds with the backlog at its bound", "output_stalled"),
        ("[pi] output drain failed", "output_drain"),
        ("[pi] shutdown failed", "shutdown"),
        ("Invalid Pi facade JSON-RPC input", "input_invalid"),
        ("Pi RPC record exceeds 8 MiB", "input_limit"),
    ];
    // Pi itself ended under the driver. Which code or signal it was is not reported.
    let signals = [
        "SIGABRT", "SIGBUS", "SIGFPE", "SIGHUP", "SIGILL", "SIGINT", "SIGKILL", "SIGPIPE",
        "SIGQUIT", "SIGSEGV", "SIGSYS", "SIGTERM", "SIGTRAP", "SIGXCPU",
    ];
    let how = (0..=u8::MAX)
        .map(|code| code.to_string())
        .chain(signals.map(str::to_owned));
    let exits = how.map(|how| (format!("Pi exited unexpectedly ({how})"), "pi_exited"));
    fixed
        .map(|(sentence, name)| (sentence.to_owned(), name))
        .into_iter()
        .chain(exits)
        .collect()
});

/// A line that is no ending of ours, or no line at all.
const OTHER: &str = "other";

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct LastWords {
    ending: Option<&'static str>,
    lines: u64,
}

impl LastWords {
    /// The first ending is the reason; the driver's later ones follow from it.
    pub(crate) fn observe(&mut self, line: &str) {
        self.lines = self.lines.saturating_add(1);
        self.ending = self.ending.or_else(|| ending(line));
    }

    /// The name, for a provider that is our Pi driver, and the number of stderr lines since the process started.
    pub(crate) fn report(self, ours: bool) -> (&'static str, u64) {
        (self.ending.filter(|_| ours).unwrap_or(OTHER), self.lines)
    }
}

/// An error that nothing caught leaves the driver as one line: this, the sentence, the sentence once more (the first line of the
/// error's stack) and the stack. Pi's own last lines stand behind that: nothing after the head is looked at.
const UNCAUGHT: &str = "[pi] fatal proxy error: Error: ";

fn ending(line: &str) -> Option<&'static str> {
    let uncaught = line.strip_prefix(UNCAUGHT);
    ENDINGS
        .iter()
        .find(|(sentence, _)| match uncaught {
            Some(rest) => rest
                .strip_prefix(sentence.as_str())
                .and_then(|rest| rest.strip_prefix(" Error: "))
                .and_then(|rest| rest.strip_prefix(sentence.as_str()))
                .is_some_and(|rest| rest.starts_with("     at ")),
            None => line == sentence,
        })
        .map(|(_, name)| *name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn said(lines: &[&str]) -> (&'static str, u64) {
        let mut words = LastWords::default();
        lines.iter().for_each(|line| words.observe(line));
        words.report(true)
    }

    #[test]
    fn each_whole_ending_has_its_name() {
        for (sentence, name) in ENDINGS.iter() {
            assert_eq!(said(&[sentence]), (*name, 1));
        }
        for how in ["0", "1", "137", "255", "SIGKILL", "SIGSEGV"] {
            assert_eq!(
                said(&[&format!("Pi exited unexpectedly ({how})")]),
                ("pi_exited", 1)
            );
        }
    }

    #[test]
    fn anything_beside_the_ending_makes_it_another_line() {
        for (sentence, _) in ENDINGS.iter() {
            let (head, tail) = sentence.split_at(sentence.len() / 2);
            for line in [
                format!("key {sentence}"),
                format!("{sentence} key"),
                format!("{head}key{tail}"),
                format!("{sentence} "),
                format!("{sentence}\r"),
                head.to_owned(),
                sentence.to_uppercase(),
            ] {
                assert_eq!(said(&[&line]), (OTHER, 1), "{line:?}");
            }
        }
        for how in ["key", "", "256", "01", "+1", "null", "SIGKEY", "1) (2"] {
            let line = format!("Pi exited unexpectedly ({how})");
            assert_eq!(said(&[&line]), (OTHER, 1), "{line:?}");
        }
    }

    #[test]
    fn the_fixed_head_of_an_uncaught_error_names_its_sentence() {
        for (sentence, name) in ENDINGS.iter() {
            let head =
                format!("[pi] fatal proxy error: Error: {sentence} Error: {sentence}     at ");
            for line in [
                head.clone(),
                format!("{head}key"),
                format!("{head}x [pi] shutdown failed"),
            ] {
                assert_eq!(said(&[&line]), (*name, 1), "{line:?}");
            }
            for line in [
                format!("key{head}"),
                format!(" {head}"),
                format!("{head}key").replacen("Error: ", "Error: key ", 1),
                format!("[pi] fatal proxy error: Error: {sentence} Error: key     at "),
                format!("[pi] fatal proxy error: Error: {sentence} key Error: {sentence}     at "),
                format!("[pi] fatal proxy error: Error: {sentence} Error: {sentence} key     at "),
                format!("[pi] fatal proxy error: Error: {sentence} Error: {sentence}"),
                format!(
                    "[pi] fatal proxy error: TypeError: {sentence} TypeError: {sentence}     at "
                ),
                format!("[pi] fatal proxy error: Error: key {sentence}"),
            ] {
                assert_eq!(said(&[&line]), (OTHER, 1), "{line:?}");
            }
        }
        // Two different endings in one head are no ending.
        let line = "[pi] fatal proxy error: Error: Pi event backlog exceeded 4 MiB Error: Pi RPC record exceeds 8 MiB     at ";
        assert_eq!(said(&[line]), (OTHER, 1));
    }

    #[test]
    fn the_first_ending_stands_and_every_line_counts() {
        assert_eq!(said(&[]), (OTHER, 0));
        assert_eq!(
            said(&[
                "key",
                "[pi] shutdown failed",
                "[pi] output drain failed",
                "key"
            ]),
            ("shutdown", 4)
        );
    }

    #[test]
    fn another_providers_line_has_no_name() {
        let mut words = LastWords::default();
        words.observe("[pi] shutdown failed");
        assert_eq!(words.report(false), (OTHER, 1));
    }
}
