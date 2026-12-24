# Reading a count

A count is one whole run of `fix-line-ci.yml` on a pull request's head merged onto the line. `ci-count.mjs` compares its
failing titles with `known-reds.json`. It can clear a title that stands on the line with the same error at the same place.
Everything under "To read" belongs to the change until somebody has shown that it doesn't. These notes are what that
reading taught us up to December 24, 2026.

## Three ways to clear a title

1. The bare line fails with the same error at the same line of the test. The title alone is not enough.
2. The same commit passes when the test is played again, often enough for the rate: 8 rounds say little about a case that
   fails 1 time in 28.
3. In a group of several changes, the failing line lies in files that only another member touches. Then that member has it.

## What cost us the most

- **Compare the error and the line, not the title.** One case of `pre-turn-busy-upload` failed at line 699 on the bare line
  (words heard twice, under load) and at line 701 with a change (one answer too many). Same title, two faults.
- **Play the whole file before you call a case chance.** The case at line 701 passed 20 of 20 times by its name alone and
  failed every time in the whole file. It needed the cases before it, in the same process.
- **A change's own test files must have run.** Look for their names in the logs. A file may be skipped for want of an
  environment variable, or be missing from the list of suites its job runs. "Not seen" can also mean that its part hasn't
  finished.
- **A play that keeps going through failures ends green.** Read its log, not its result.
- **Read what is known by chance as well.** If such a title lies in the area a change touches, it is the change's until a
  repeat clears it.
- **Never a row in the list for a line that guards privacy, a person's message, an edit, a Stop, a Retry or a limit.**
- **A failed suite without a case** ("suite > file") failed before its first test. Read that error; it hides every case in
  the file.

## What a count does not see

- The browser configurations in `tests/e2e/native-configs.json`. They run in `e2e-native.yml` only. A journey that is
  marked `-` in a shard was skipped there; play it with its own configuration.
- `packages/mcp-server`.
- Seven suites that need an object store or a second database, for example `native-run-log-export`. No workflow starts one.
- The jobs `e2e` and `verify` only sum up other jobs. They are never a finding of their own.

## Signs of a slow machine

`runner_prp_terminal_timeout`, `Maintenance did not settle`, a poll of 15 seconds that saw nothing, a file that took twice
its usual time. They are a reason to repeat, not a reason to clear.

## Faults that come up again and again in new changes

- A new test under `server/src/__tests__/chat-channels` needs a line in both `scripts/chat-shard-durations.json` and
  `scripts/general-server-shard-durations.json`.
- A change to a pinned source file needs a new `tests/runner-e2e/source-sdk-public-inputs.json`; the error names the command.
- A type error in a test file fails only in "Typecheck + Release Registry".
- A new import can change which module loads first. `python3 scripts/ci/module-load-order.py CLONE BASE HEAD` prints the
  values that could then be read before they exist. It reads the text, not the types, and doesn't see a function that is
  called while a file loads. A value that only one possible first file reads too early matters only to a test that opens
  that file first.

## Every time the line moves

Learn what stands on it from the new tip's own count. A head that was counted on the tip before stays counted as long as
the merge has no conflict and no file is touched by both sides. Otherwise play the suites that use the shared files; if a
test helper is shared, a whole new count is quicker.
