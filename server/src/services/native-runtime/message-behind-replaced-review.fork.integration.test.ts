// Fork: a person writes on the task of a GitHub review that is running, and a newer version replaces that review. Nobody stopped the person's
// message: once the old review is proven stopped and its files are saved, the message starts by itself. A person's own Stop keeps it waiting. Real queue, PostgreSQL, executor,
// Runner, file save and hold; the sandbox provider and the model are stand-ins.
import { readdirSync } from "node:fs";
import { afterEach, expect, vi } from "vitest";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { joinSplitServers } from "../../__tests__/helpers/split-server.fork.js";

/** The save waits for the proof of the stop. A look that comes too early is repeated after 30 seconds, then after 60 more. */
const SAVED_MS = 180_000;

describeEmbeddedPostgres("a person's message on the task of a replaced review", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, leave: (() => Promise<void>) | undefined;
  afterEach(async () => { await leave?.(); leave = undefined; vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", ""); await t?.close(); });

  /** A review that has written a file and is still in its turn. */
  async function review(shared: boolean) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared ? "true" : "");
    t = await refusingSandboxTask(fixture);
    if (shared) leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString);
    t.provider.reopenRecordedFolder = true;
    await t.writeMonthOnNextTurn();
    await t.holdNextTurn();
    void t.say("Review the change.").catch(() => undefined);
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1);
    return (await t.runs())[0]!;
  }
  /** What a server's own clock does, and nothing else. */
  async function passes() {
    await t.heartbeat.reapOrphanedRuns();
    await t.heartbeat.sweepPendingCleanupLeases();
    await t.heartbeat.resumeQueuedRuns();
  }
  const saved = async () => (await t.holds()).some(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state === "complete");

  boxIt.each([
    ["before the review is replaced", false], ["before the review is replaced", true], ["after the review is replaced", false], ["after the review is replaced", true],
  ])("starts by itself, once, on the saved files: written %s, shared work: %s", async (when, shared) => {
    const run = await review(shared);
    if (when.startsWith("before")) await t.say("Look at April too.");
    await t.heartbeat.cancelRun(run.id, "A newer change replaced this review",
      { errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true });
    if (when.startsWith("after")) await t.say("Look at April too.");
    await expect.poll(async () => { await passes(); return [await saved(), await t.heard("Look at April too."), (await t.runs()).at(-1)!.status]; },
      { timeout: SAVED_MS, interval: 1_000 }).toEqual([true, 1, "succeeded"]);
    const [box] = t.boxes.values();
    expect(t.boxes.size).toBe(1);
    expect(readdirSync(box!.outside("/box"), { recursive: true }).filter(name => String(name).endsWith("/month.txt"))).toHaveLength(1);
    await passes();
    expect((await t.runs()).map(({ status }) => status)).toEqual(["cancelled", "succeeded"]);
  }, 300_000);

  boxIt.each([false, true])("control: waits when a person stopped the run after it was written, shared work: %s", async shared => {
    const run = await review(shared);
    await t.say("Look at April too.");
    await t.heartbeat.cancelRun(run.id, "Stopped", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
    await expect.poll(async () => { await passes(); return saved(); }, { timeout: SAVED_MS, interval: 1_000 }).toBe(true);
    // The pass that follows the save is where the message would start.
    await t.heartbeat.resumeRemoteStopComments((await t.runs())[0] as never);
    await passes();
    expect((await t.runs()).map(({ status }) => status)).toEqual(["cancelled"]);
    expect(await t.heard("Look at April too.")).toBe(0);
  }, 300_000);
});
