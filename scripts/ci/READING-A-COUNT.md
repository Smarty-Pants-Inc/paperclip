# Reading a count

**A count can't prove everything.** It doesn't see a test that was deleted, a case that was skipped beside green ones, or a part of a job
that is gone. "0 OWN" means the rules below left no objection. It does not prove that every test ran or that no new fault exists.

A count is one whole run of `fix-line-ci.yml` on GitHub's merge of a pull request and its line. `ci-count.mjs` compares its reds with
up to fifteen recent results on the line. What it can't clear stands under "To read": that is the change's own until somebody has shown that
it isn't. The rules of the script stand at its top; this page is about the reading.

## What the count can clear

- **Same failure.** Compare the resolved test file, title, source expression and the message up to the first stack or code
  frame. That includes both sides of an assertion and browser table rows starting with `|`. Blank lines and reporter
  progress are left out. A reason that looks just like Vitest progress, such as `  × database 5000ms`, can disappear too.
  An insertion above a Vitest assertion need not change the count. The same preceding source lines and expression must identify one block in the same source file in the line
  checkout. For a repeated block or missing context, compare the printed frame numbers when available.
  Under `Expected` and `Received`, only clocks are masked. Playwright's `Call log:` starts a separate section. There the
  poll count and `radix-` ids inside the opening tag in `locator resolved to <…>` can vary. An id on the first line or
  outside that tag still counts. Outside assertion values the count can also ignore durations, local ports, UUIDs and a
  six-character alphanumeric suffix after `-` under `/tmp/`. The suffix needs both lower and upper case and must end at
  a slash, quote, space or line end, not a file extension.
  History compares the text on each recognized `Caused by:` line. It can miss the reason on the lines below it.
  **The same helper called from another place looks the same.** The count compares the line that failed, not who called it.
  If that line stands in a helper, compare the lower frames of the stack in both logs.
  **The report shows only the first line.** Under "To read", check both logs for a difference farther down. Even identical
  messages can need a reader: the test file changed, a second line looks like another error, or the history is too short.
- **Node.** A failed `node --test` case goes to a reader. Different checks and different groups can print the same test name
  and message. The count does not compare the assertion coordinates or values printed below the stack.
- **Mixed output.** When the count spots application output before the Vitest diagnostic or a second possible error such
  as another `Error:`, it asks for a reader. An indented error or one after `Expected` or `Received` can look like a value
  instead. Check the original log for the full error, stack and cause.
- **Same attempt.** A saved result belongs to one repository, run, attempt, update time and reader format. A rerun can replace a
  failure with a pass without changing the run number. Never carry a red over from the superseded attempt.
- **Whole result.** A missing log or command exit, or fewer failures than the reporter counted, gives **no verdict** for the
  pull request's own run. A stopped run cannot provide a verdict, whatever its summary jobs say. An unexplained annotation,
  killed process, failed suite or step without a test needs a reader. A suite that didn't load doesn't prove that a test ran.
- **History.** The report names the newest three finished suites and the runs left out. An unfinished job disqualifies its
  suite. A watchdog stop or unreadable log supplies no evidence. The count never takes a sixteenth result to replace a gap.
  The three newest finished suites must all be readable for a history match. An older run cannot stand in for one of them.
  **A cancelled or unfinished newest run is not one of them, and it doesn't hold back an older one.** If a fix landed with
  that run, the three runs before it can still show the old red as standing. The report doesn't always name such a run, so
  look at the line's newest runs on GitHub.
  A workflow edit also needs the newest inventory. Fewer than three readable suites means **no verdict**.
- **A repeat.** Only a later attempt can clear a red. Playwright must name the case. For Vitest, the same job must show the
  same file passing in full with the same number of tests, none skipped. If the failed log omits the file total, the file must
  be unchanged and the newest three whole line runs must independently show the same full passing count as the repeat.
  A green job alone, a different file or a partial collection is not enough. Two failures of one title count as two even
  when the causes differ. A single old match for each cause is not enough.
- **Red by design.** A red under `byDesign` still needs its twin, even alongside a different error. For Vitest the unchanged twin file must still contain
  the listed words and pass in full with exactly `twinTests` cases. Review that count against a full run if the file changes.
  A short collection, skip or red in that file isn't proof. The report names both sides.

## Is it the change's own?

Look at the error and the failing line, never at the title alone. Then, in this order:

1. **It is, without a repeat,** if the change touches the failing test, the code it names or the types it uses; if a build, a type check
   or a policy step is red with an error about a changed file; or if a test of the change never ran.
2. **It isn't,** if a run of the bare line shows the same error at the same assertion, and the change touches nothing near it.
   The report says in how many of the fifteen.
3. **It isn't,** if the same commit passes when the whole file is played again, often enough: eight green rounds say little about a case
   that fails once in 28.
4. **Otherwise it's open.** Name what is missing. Don't clear it.

A row under `read` in `known-reds.json` clears a red that a person has read: title, error, failing line and `pr`, the number of the pull
request. It comes by a pull request of its own.

**A line under `guards`** asks for privacy, a person's message, an edit, a Stop, a Retry or a limit. Points 2 and 3 are not enough for
it: say what the error means for the person, and why the change can't have caused it. If it comes back, the test has to be mended.

## What cost us the most

- **The same title, two faults.** One case failed at line 699 on the bare line, under load, and at line 701 with a change: one answer
  too many.
- **Play the whole file, not the case.** The case at line 701 passed 20 of 20 times by its name alone, and failed every time in the
  whole file. It needed the cases before it, in the same process.
- **A play that goes on after failures ends green.** Read its log, not its result.
- **"Not seen" is not "green".** The file may have been skipped for want of an environment variable, may be missing from its job's list,
  or its part hasn't finished.
- **Read "By chance" as well.** If a title there lies in the area that the change touches, treat it as the change's until a repeat
  clears it.
- **A suite that failed without a case** failed before its first test. Its error hides every case in the file.
- **Slow machines** show as `runner_prp_terminal_timeout`, "Maintenance did not settle", a poll that saw nothing, or a file that took
  twice its time. That's a reason to repeat, not a reason to clear.

## What a count doesn't see

- Jobs called `verify` and `e2e` are treated as summaries. A test failure printed only in one of them is not counted.
- A later serial browser test marked `did not run` is not a second failure. A single full green repeat can clear a flaky
  new test. A duration in a test name can disappear from the title. A grouped Node name ending in `# 1` can give no verdict.
- The browser journeys of `tests/e2e/native-configs.json`. They run after the landing, in `e2e-native.yml`.
- The paths under `elsewhere` in `known-reds.json`, each with where it runs.
- What landed after the commit that the status names. No conflict is no proof: two changes in different files can break together.
- A check that was only made weaker. That's for the review of the change. File totals don't prove which cases were collected.
- A passing library test in the file's own Rust crate counts for a modified source module, not for a new one. A new module
  needs a reader. A standalone Rust test or binary still needs its own target. For Node, only direct, unfiltered file
  arguments count as file evidence. If a command builds its list dynamically, check the job yourself.

## Faults that new changes often bring

- A new test under `server/src/__tests__/chat-channels` needs a line in `scripts/chat-shard-durations.json` and in
  `scripts/general-server-shard-durations.json`.
- A change to a pinned source file needs a new `tests/runner-e2e/source-sdk-public-inputs.json`. The error names the command.
- A type error in a test file shows only in "Typecheck + Release Registry".
- A new import can change which module loads first, so that a value is read before it exists ("Cannot access … before initialization").
