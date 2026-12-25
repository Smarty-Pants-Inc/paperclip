// Fork: Pi doesn't answer while it opens a NEW conversation, because its sandbox is too slow. The Runner reports the failed
// start and ends, and the server tries again in the same run. That try was refused: the Runner writes down each step of a
// start, and the check knew a failed start only without any such step. A second start without an answer ends the run.
// Real queue, PostgreSQL, executor and Runner; only the sandbox provider and the model are stand-ins.
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a new conversation that Pi didn't open in time", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await t?.close(); });

  /** What the server saved about the start of this run: the orders it gave with their answers, and the Runner's reports. */
  async function record(runId: string) {
    const saved = await loadNativeRunnerCheckpoint(t.db, { companyId: t.companyId, issueId: t.issueId, runId });
    const parts = [...saved!.records].map(([part, value]) => ({ part, value: JSON.parse(value) }));
    return { orders: parts.filter(p => p.part.startsWith("command:")).map(p => `${p.value.type} ${p.value.status}`),
      reports: parts.filter(p => p.part.startsWith("event:")).map(p => p.value.eventType as string) };
  }

  /** The start failed as it does on a full machine: no conversation, a Runner that has ended, and a second try on record. */
  async function fell(runId: string) {
    const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(owner).toMatchObject({ phase: "retryable_failure", failureDetail: { recoveryMode: "bootstrap_retry", runnerExitConfirmed: true,
      originalFailureCode: "provider_session_open_rejected", providerSessionEstablished: false, providerEventsExist: false } });
    expect(JSON.stringify(owner!.failureDetail)).toContain("Codex thread/start response timed out");
    const { orders, reports } = await record(runId);
    expect(orders).toContain("session.open failed");
    expect(new Set(reports)).toEqual(new Set(["harness.diagnostic"]));
  }

  /** The server's own second try, when it is due. */
  async function secondTry(runId: string) {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.runId, runId));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    return t.drain();
  }

  boxIt("is opened by the server's second try in the same run", async () => {
    await t.holdStarts();
    const [first] = await t.wake();
    await fell(first!.id);
    const runs = await secondTry(first!.id);
    expect(runs.map(run => [run.id, run.status, run.error])).toEqual([[first!.id, "succeeded", null]]);
    expect((await t.opens()).map(open => open.event)).toEqual(["start"]);
    expect((await t.turns()).map(turn => turn.before)).toEqual([0]);
    expect((await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status) || hold.ownerType === "board")).toEqual([]);
  }, 300_000);

  boxIt("ends the run after a second start without an answer, asks nobody, and the next run answers", async () => {
    t.provider.reopenRecordedFolder = true;
    await t.holdStarts(2);
    await t.say(WORDS);
    const [first] = await t.drain();
    await fell(first!.id);
    await secondTry(first!.id);
    const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first!.id));
    expect(owner).toMatchObject({ phase: "terminal_failure", failureCode: "native_session_retry_exhausted" });
    expect((await t.runs())[0]).toMatchObject({ status: "failed", errorCode: "provider_session_open_rejected" });
    // The server's own passes save the box's files and start the next run.
    await expect.poll(async () => {
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      return (await t.drain()).map(run => run.status);
    }, { timeout: 90_000, interval: 500 }).toEqual(["failed", "succeeded"]);
    expect(await t.heard(WORDS)).toBe(1);
    expect((await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status) || hold.ownerType === "board")).toEqual([]);
  }, 300_000);

  boxIt("is opened by the second try also in a task that was worked on before", async () => {
    const [answered] = await t.wake();
    expect(answered!.status, answered!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    // A review that a newer one replaced: its conversation isn't opened again, and the next run gets a new one. That run
    // still names the earlier conversation.
    await t.db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "github_review_superseded" }).where(eq(heartbeatRuns.id, answered!.id));
    await t.holdStarts();
    await t.say(WORDS);
    const second = (await t.drain())[1]!;
    expect(second.sessionIdBefore).toBe(answered!.sessionIdAfter);
    expect(second.runnerProfileJson!.sessionContinuity).toMatchObject({ freshWithPriorConversation: true, reason: "checkpoint_rejected" });
    expect(second.nativeSessionId).not.toBe(answered!.nativeSessionId);
    await fell(second.id);
    const runs = await secondTry(second.id);
    expect(runs.map(run => [run.id, run.status, run.error])).toEqual([[answered!.id, "cancelled", null], [second.id, "succeeded", null]]);
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "start"]);
    expect(await t.heard(WORDS)).toBe(1);
    expect((await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status) || hold.ownerType === "board")).toEqual([]);
  }, 300_000);

  boxIt("control: a saved conversation that Pi didn't open in time is not replaced by a new one", async () => {
    const [answered] = await t.wake();
    expect(answered!.status, answered!.error ?? "first turn").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await t.holdNextResume();
    await t.say(WORDS);
    const second = (await t.drain())[1]!;
    expect(second).toMatchObject({ status: "failed", nativeSessionId: answered!.nativeSessionId });
    // The Runner is asked to go on in the saved session, not to open one: the second try above is not for this start.
    expect((await record(second.id)).orders).toContain("run.attach failed");
    await secondTry(second.id);
    expect((await t.opens()).filter(open => open.event === "start")).toHaveLength(1);
  }, 300_000);
});
