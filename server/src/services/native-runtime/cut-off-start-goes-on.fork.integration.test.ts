// Fork: another server is cut off while it starts a run for a person's message, and file recovery can't verify that run's files.
// The run then has two holds: its interruption's, which blocked the task and has the receipt for it, and its files'. The second
// one asked only itself, took the block for somebody's decision, and the task stood still although it said that it goes on.
// Real queue, worker, PostgreSQL, object store, executor, Runner and recovery passes; the other server is a process of its own.
// Only the provider and the model are stand-ins.
import { eq, sql } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { registerNativeCancellationDelivery } from "./native-cancellation-delivery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a start that was cut off, with files that nobody can verify", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); });

  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const settled = async () => (await t.holds()).find(hold => hold.evidence.retainedSourceFallback);

  /** No run is left to do. Servers that share their work start one a moment after it was asked for. */
  const ended = () => expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 60_000 }).toBe(0);

  /** One answered message. The next one goes to another server, which ends while it brings its files into the sandbox. */
  async function cutOff(shared: boolean) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared));
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    let takesWork = true;
    t = await refusingSandboxTask(fixture, shared ? {
      startServer: (db, url, heartbeat) => shareWork(db, url, heartbeat, () => takesWork,
        work => registerNativeCancellationDelivery(db, work, { personStopRunCancellation: heartbeat }).ready),
    } : {});
    await t.say("Check March.");
    await ended();
    const [first] = await t.runs();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    const other = await t.otherServer();
    let cut = false;
    takesWork = false;
    t.provider.refuse = ({ direction }) => { if (direction === "in" && !cut) { cut = true; other.child.kill("SIGKILL"); } return false; };
    void t.say(WORDS, { refreshTools: true }, other.wakeup).catch(() => undefined);
    await expect.poll(() => cut, { timeout: 60_000, message: "the start was cut off during an upload" }).toBe(true);
    takesWork = true;
  }

  /** The server notices the end of the other one, tries its session again and gives it up. That blocks the task. */
  async function giveUp() {
    await expect.poll(async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.runId} = ${(await t.runs()).at(-1)!.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      return (await task()).status;
    }, { timeout: 120_000, interval: 250 }).toBe("blocked");
    // The interruption's hold leaves the run to the files' hold before file recovery has its answer.
    await settleUnrecoverableExecutions(t.db, new Date());
    expect((await t.holds()).map(hold => [hold.cause, hold.status, Boolean(hold.evidence.nativeFailureBlock)])).toEqual([
      ["native_session_interrupted", "cancelled", true], ["native_continuation_requires_reconciliation", "resolved", false]]);
    expect(await settled(), "file recovery has not answered yet").toBeUndefined();
  }
  /** File recovery opens the sandbox, finds another folder than the one on record, and settles the files' hold for good. That start
   * never launched a Runner, so its folder goes back unchanged and nothing of it is missing. */
  const refuseFiles = () => expect.poll(async () => {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
    return (await settled())?.nextAction;
  }, { timeout: 60_000, interval: 250 }).toContain("The previous run ended before its agent started, so no files were changed.");
  /** The server's other passes, also an hour from now. */
  async function pass() {
    for (const now of [new Date(), new Date(Date.now() + 60 * 60_000)]) {
      await settleUnrecoverableExecutions(t.db, now);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(now);
      await ended();
    }
  }

  boxIt.each([["alone", false], ["beside others", true]] as const)("goes on from the last save and answers the message once, the server %s", async (_how, shared) => {
    await cutOff(shared);
    await giveUp();
    await refuseFiles();
    for (let again = 0; again < 3; again++) await pass();
    expect(await t.heard(WORDS)).toBe(1);
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "succeeded"]);
    expect((await task()).status).not.toBe("blocked");
  }, 280_000);

  boxIt("control: waits when a person blocked the task again in the meantime", async () => {
    await cutOff(false);
    await giveUp();
    for (const status of ["todo", "blocked"] as const) await issueService(t.db).update(t.issueId, { status, actorUserId: t.owner });
    await refuseFiles();
    for (let again = 0; again < 3; again++) await pass();
    expect((await task()).status).toBe("blocked");
    expect(await t.heard(WORDS)).toBe(0);
  }, 280_000);
});
