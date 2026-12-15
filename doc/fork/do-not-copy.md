# Patterns not to copy

Most code near a change in this fork came from upstream, and some came from this fork before these rules. Nearby code is not a guide. Each pattern below exists in the repository. Do not add another, even when the file you are editing has one. Locations are at commit `9d83c022ab`.

1. **Mocking our own modules in tests.**
   Seen at: `server/src/__tests__/heartbeat-native-stop-before-admission.test.ts:13`, `vi.mock("../services/budget-reservations.js")`.
   Who: upstream (`06a4a07781`). Of the 932 `vi.mock` calls of a relative path in `server/src`, upstream wrote 872 and this fork 60 (for example `b657d8a6b9` in `server/src/services/heartbeat/queue.test.ts`).
   Instead: run the real module against a test database (`startEmbeddedPostgresTestDatabase`). Fake only what is outside the process, such as a provider's HTTP API or the clock.

2. **Fixed sleeps or waits of 1 second or more.**
   Seen at: `server/src/services/public-mcp/client-mirror-lifecycle.postgres.test.ts:141`, `setTimeout(resolve,5001)`.
   Who: upstream (`af0fe8fe81`). All 38 long sleeps the check below finds across every test file at this commit came from upstream.
   Instead: wait for the event or state change itself, or use fake timers. Run `node scripts/check-test-budget.mjs --base <ref>` before you push.

3. **New cases in upstream test files.**
   Seen at: `server/src/services/native-runtime/native-session-executor.test.ts:4557`, the case "leaves a Pi session's re-creatable tool stores out of its save".
   Who: this fork (`3cda5072f2`), in a file upstream changed more than 60 times in the 30 days before 15 December 2026.
   Instead: add a fork-only file beside it, named `<upstream file>.fork-<topic>.test.ts`, as in `server/src/shutdown.fork-shutdown-close.test.ts`. A short fork-only file that starts a database carries `// test-budget:allow-standalone-db: <reason>`, as `server/src/__tests__/conversation-events.fork-final-turn-error.test.ts` does.

4. **Retries that hide a defect.**
   Seen at: `server/src/services/heartbeat/retries.ts:488`, `computeReusableSandboxResumeRetrySchedule`. A refused sandbox resume is retried after one second because it "usually resumes moments later"; why it was refused is not named.
   Who: this fork (`46bae5c044`).
   Instead: find why the first try fails and fix that. Retry only a typed, documented transient failure, as `2c085aabae` does for one runner refusal.

5. **State writes that replace a record and drop marks another path set.**
   Seen at: `server/src/services/deferred-execution-wait.ts:65`, `writeDeferredExecutionWait` with `replace: true`.
   Who: upstream's replace (`3ee4c5b613`) reset the whole wait record. It dropped the Pause marks this fork added (`d0b92212a2`) until #1721 carried them over.
   Instead: before a write that replaces stored state, list the keys other paths set and carry them. Add a test where the other path's mark survives the write.
