// Fork: a start crashes while it opens the saved conversation, and the provider doesn't confirm that its sandbox has stopped. So its
// files can't be saved. The next start asks for that stop itself and gets it. It goes on in the same conversation, in a new sandbox,
// from the last saved files. Real queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";
type Call = (plugin: string, method: string, params: Record<string, any>, ...rest: unknown[]) => Promise<unknown>;

describeEmbeddedPostgres("a start whose predecessor's sandbox confirms its first stop only now", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (!boxSupported) return; t = await refusingSandboxTask(fixture); resetBacklogContinuationPacingForTests(t.db); });
  afterEach(async () => { await t?.close(); });

  /** The server's own work of one minute. */
  async function minute(wakeup: typeof t.heartbeat.wakeup) {
    await expect.poll(() => advanceStoredTime(t.db, 60_000).then(() => true, () => false), { timeout: 20_000 }).toBe(true);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, wakeup);
    await t.heartbeat.promoteDueScheduledRetries(new Date());
    await t.drain();
  }

  boxIt.each([["this server", false], ["another server", false], ["this server", true]] as const)("goes on in the same conversation: on %s, after a start that fell for another reason: %s", async (which, fellBefore) => {
    const wakeup = (which === "this server" ? t.heartbeat.wakeup : (await t.otherServer()).wakeup) as typeof t.heartbeat.wakeup;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 60_000 }).toContain("current");
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    t.provider.reopenRecordedFolder = true;
    const crash = fellBefore ? 2 : 1, started = async () => (await t.runs()).length > crash + 1;
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    let refused = 0, uploads = 0;
    manager.call = async (plugin, method, params, ...rest) => {
      // Every stop from the crash on, until the next start is there.
      if (method === "environmentStopLease" && (await t.runs()).length > crash && !await started()) {
        refused++;
        throw new JsonRpcCallError({ code: -32000, message: "Boat request failed: 502 Bad Gateway" });
      }
      return call(plugin, method, params, ...rest);
    };
    await t.holdNextResume();
    // The provider refuses one upload before the turn. The server starts again by itself, and that start crashes at the opening.
    if (fellBefore) t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && ++uploads === 1;
    await t.say(WORDS, { refreshTools: fellBefore });
    if (fellBefore) for (const end = Date.now() + 100_000; Date.now() < end && (await t.opens()).length < 2;) { await t.drain(); await minute(t.heartbeat.wakeup); }
    await expect.poll(async () => (await t.opens()).length, { timeout: 60_000 }).toBeGreaterThan(1);
    t.provider.refuse = ({ direction, to }) => direction === "out" && to.includes("/failover-backups/");
    await t.drain();
    if (fellBefore) expect((await t.runs())[1], "it fell before its turn").toMatchObject({ status: "failed", nativeSessionId: first!.nativeSessionId });
    if (fellBefore) expect((await t.runs())[1]!.errorCode).not.toBe("native_provider_process_crashed");
    expect((await t.runs())[crash], "the start crashed").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    expect(await t.heard(WORDS)).toBe(0);
    expect(refused, "the stop was asked for, and not confirmed").toBeGreaterThan(0);

    const answered = async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0;
    for (const end = Date.now() + 200_000; Date.now() < end && !await started();) await minute(wakeup);
    await expect.poll(answered, { timeout: 30_000 }).toBe(true).catch(() => undefined);
    const runs = await t.runs(), seen = JSON.stringify([runs.map(run => [run.status, run.errorCode, run.error]), (await t.holds()).map(hold => [hold.cause, hold.status, hold.ownerType, hold.nextAction])]);
    expect(runs, seen).toHaveLength(crash + 2);
    expect(runs.at(-1), seen).toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), "it knows the turn before").toEqual([0, 1]);
    expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
    if (!fellBefore) expect(t.boxes.size, "in another sandbox, and the old one is kept").toBe(2);
  }, 280_000);
});
