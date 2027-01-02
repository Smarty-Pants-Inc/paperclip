/** What several servers do when Pi does not answer while it opens a conversation: the server starts the task once more by itself, and mostly another server takes that start.
 * Servers often share one folder, and the Runner of the turn before has nearly always gone to sleep by then. Both are said in each case, because the outcome hangs on them. */
import { readdirSync } from "node:fs";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

describeEmbeddedPostgres("the server's own second start, taken by another server", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await t?.close(); });
  const WORDS = "Check April too.";

  boxIt.each([
    { runner: "asleep", folder: "shared" }, { runner: "asleep", folder: "its own" },
    { runner: "awake", folder: "shared" }, { runner: "awake", folder: "its own" },
  ])("keeps the conversation: the Runner of the turn before is $runner, the other server's folder is $folder", async ({ runner, folder }) => {
    t.provider.reopenRecordedFolder = true;
    const other = await t.otherServer({ sameDisk: folder === "shared" }), [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    if (runner === "asleep") await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await t.holdNextResume();
    await t.say(WORDS, { refreshTools: true });
    const fallen = (await t.drain()).at(-1)!;
    expect(fallen, fallen.error ?? "the fallen start").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    // The fallen start found the Runner before it asleep and kept its receipt in the server's folder. Without it the case would not be the one that its name says.
    const receipts = readdirSync(t.controller, { recursive: true }).filter(name => String(name).endsWith("plugin-runner-state.json")).length;
    expect(receipts > 0, `receipts in the folder: ${receipts}`).toBe(runner === "asleep");
    await expect.poll(async () => {
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60_000));
      await deliverReconciledExecutions(t.db, other.wakeup as never);
      const last = (await t.runs()).at(-1)!;
      return last.id !== fallen.id && last.status === "succeeded";
    }, { timeout: 180_000, interval: 1_000 }).toBe(true);
    const runs = await t.runs(), opens = await t.opens();
    console.log("BENCH", runner, folder, JSON.stringify({ runs: runs.map(run => [run.status, run.errorCode]), opens: opens.map(open => open.event), kept: new Set(opens.map(open => open.thread)).size === 1, heard: await t.heard(WORDS), boxes: t.boxes.size }));
    expect(await t.heard(WORDS), "her message").toBe(1);
    expect(t.boxes.size, "sandboxes").toBe(1);
    expect(opens.map(open => [open.event, open.thread === opens[0]!.thread]), runs.map(run => run.error).join(" | ")).toEqual([["start", true], ["resume", true], ["resume", true]]);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
  }, 400_000);
});
