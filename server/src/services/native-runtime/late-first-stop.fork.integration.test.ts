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

  boxIt.each(["this server", "another server"])("goes on in the same conversation: on %s", async which => {
    const wakeup = (which === "this server" ? t.heartbeat.wakeup : (await t.otherServer()).wakeup) as typeof t.heartbeat.wakeup;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 60_000 }).toContain("current");
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    t.provider.reopenRecordedFolder = true;
    const [old] = [...t.boxes.keys()], started = async () => (await t.runs()).length > 2;
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    let refused = 0;
    manager.call = async (plugin, method, params, ...rest) => {
      if (method === "environmentStopLease" && (params?.providerLeaseId ?? params?.lease?.providerLeaseId) === old && !await started()) {
        refused++;
        throw new JsonRpcCallError({ code: -32000, message: "Boat request failed: 502 Bad Gateway" });
      }
      return call(plugin, method, params, ...rest);
    };
    await t.holdNextResume();
    await t.say(WORDS);
    await expect.poll(async () => (await t.opens()).length, { timeout: 60_000 }).toBeGreaterThan(1);
    t.provider.refuse = ({ providerLeaseId, direction, to }) => providerLeaseId === old && direction === "out" && to.includes("/failover-backups/");
    await t.drain();
    expect((await t.runs())[1], "the start crashed").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    expect(await t.heard(WORDS)).toBe(0);
    expect(refused, "the stop was asked for, and not confirmed").toBeGreaterThan(0);

    const answered = async () => (await t.runs()).at(-1)!.status === "succeeded" && await t.heard(WORDS) > 0;
    for (const end = Date.now() + 200_000; Date.now() < end && !await started();) {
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
    await expect.poll(answered, { timeout: 30_000 }).toBe(true).catch(() => undefined);
    const runs = await t.runs(), seen = JSON.stringify([runs.map(run => [run.status, run.errorCode, run.error]), (await t.holds()).map(hold => [hold.cause, hold.status, hold.ownerType, hold.nextAction])]);
    expect(runs, seen).toHaveLength(3);
    expect(runs[2], seen).toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), "it knows the turn before").toEqual([0, 1]);
    expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
    expect(t.boxes.size, "in another sandbox, and the old one is kept").toBe(2);
  }, 280_000);
});
