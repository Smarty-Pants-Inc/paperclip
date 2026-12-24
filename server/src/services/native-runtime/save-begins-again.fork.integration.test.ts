// Fork: a start ends, and the provider doesn't confirm for a long time that its sandbox has stopped. So its files can't be saved. The
// server tries that in rounds: when the first is over without the stop, the next begins at once. The task waits for the first only, and goes on
// from the last saved files. Real queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
// What the person hears when a turn had begun: failed-writer-continuation-save.fork.integration.test.ts.
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { issueComments, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { UNRECOVERED_FILES_NOTICE_KIND } from "@paperclipai/shared";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";
type Call = (plugin: string, method: string, params: Record<string, any>, ...rest: unknown[]) => Promise<unknown>;
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a task whose failed start's files are being saved again", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  beforeEach(async () => { if (!boxSupported) return; t = await refusingSandboxTask(fixture); resetBacklogContinuationPacingForTests(t.db); t.provider.reopenRecordedFolder = true; });
  afterEach(async () => { await t?.close(); });

  const started = async () => (await t.runs()).length > 2;
  const notices = async () => (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId)))
    .filter(comment => comment.metadata?.kind === UNRECOVERED_FILES_NOTICE_KIND).map(comment => comment.body);
  /** What the server records about the save of the failed start's files. */
  const save = async () => (await t.holds()).map(hold => hold.evidence as Record<string, any>).find(evidence => evidence.systemRecovery);

  /** One finished turn, saved. */
  async function firstTurn() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 60_000 }).toContain("current");
    return first!;
  }

  /** The provider confirms no stop of this sandbox before another start begins. */
  function stopsLate(old: string) {
    const manager = t.pluginWorkerManager as unknown as { call: Call }, call = manager.call;
    manager.call = async (plugin, method, params, ...rest) => {
      if (method === "environmentStopLease" && (params?.providerLeaseId ?? params?.lease?.providerLeaseId) === old && !await started())
        throw new JsonRpcCallError({ code: -32000, message: "Boat request failed: 502 Bad Gateway" });
      return call(plugin, method, params, ...rest);
    };
  }

  /** The server's own work, a minute later each time. The save comes first each time: it has tried what is due, and begun again when a round was over. */
  async function untilNextStart() {
    const resting = async () => { const state = await save();
      // On a server the next round is due now, and its worker has a timer for that. Here this call stands for it.
      if (state?.systemRecovery.state === "exhausted" && !state.stopProofRecovery) await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      return !state || Boolean(state.stopProofRecovery)
      || state.systemRecovery.state === "awaiting_evidence" && state.systemRecovery.nextAttemptAt > Date.now(); };
    let minutes = 0;
    for (; minutes < 45 && !await started(); minutes++) {
      await expect.poll(() => advanceStoredTime(t.db, 60_000).then(() => true, () => false), { timeout: 20_000 }).toBe(true);
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.companyId} = ${t.companyId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await expect.poll(resting, { timeout: 20_000 }).toBe(true);
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.drain();
    }
    await expect.poll(async () => { await t.drain(); return ["queued", "running"].includes((await t.runs()).at(-1)!.status); }, { timeout: 60_000 }).toBe(false);
    expect((await save())?.stopProofRecovery, "the save began again before the task went on").toMatchObject({ rearms: 1 });
    const runs = await t.runs(), seen = JSON.stringify([minutes, runs.map(run => [run.status, run.errorCode, run.error]), (await t.holds()).map(hold => [hold.cause, hold.status, hold.ownerType, hold.nextAction])]);
    expect(runs, seen).toHaveLength(3);
    expect(runs[2], seen).toMatchObject({ status: "succeeded" });
    expect(minutes, "before the half hour after which a person is asked").toBeLessThan(25);
    expect(t.boxes.size, "in another sandbox, and the old one is kept").toBe(2);
    return runs[2]!;
  }

  boxIt("goes on in the same conversation after a start that crashed while it opened it", async () => {
    const first = await firstTurn(), [old] = [...t.boxes.keys()];
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    stopsLate(old!);
    await t.holdNextResume();
    await t.say(WORDS);
    await expect.poll(async () => (await t.opens()).length, { timeout: 60_000 }).toBeGreaterThan(1);
    t.provider.refuse = ({ providerLeaseId, direction, to }) => providerLeaseId === old && direction === "out" && to.includes("/failover-backups/");
    await t.drain();
    expect((await t.runs())[1], "the start crashed").toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    expect(await untilNextStart()).toMatchObject({ nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), "it knows the turn before").toEqual([0, 1]);
    expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
    expect(await notices(), "no turn had begun, so no file is missing").toEqual([]);
  }, 280_000);
});
