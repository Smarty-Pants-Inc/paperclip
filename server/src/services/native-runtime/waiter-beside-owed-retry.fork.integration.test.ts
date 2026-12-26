// Fork: a start falls, and the server owes it a second try. Before that comes, a person changes the task: its status, or its owner and back.
// That ends the server's hold, so a new start begins at once. It finds the folder still with the fallen run, waits for it, and keeps the
// task's lock meanwhile. The second try needs that lock. Neither could go on, and nobody was heard until the folder was let go after an hour.
// Now the second try takes the lock back and the new start comes after it, in the same conversation. Real queue, worker, routes,
// PostgreSQL, executor and Runner; only the provider (at its plug-in's RPC edge) and the model are stand-ins.
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../recovery/ownership-invariant-report.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

type Run = typeof heartbeatRuns.$inferSelect;
const SERVERS = [["one server", false], ["servers that share the work", true]] as const;
const MAY = "And May?", JUNE = "And June?";

describeEmbeddedPostgres("a start that waits for the folder of a fallen run whose second try is still owed", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, shared = false, alone: undefined | (() => Promise<void>);
  // The hooks run in this order: close the task while its database is still open.
  afterEach(async () => {
    if (!t) return;
    // The next case moves the clock of the whole database. This one's task is over by then.
    await t.db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
    await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, t.issueId));
    await alone?.();
    alone = undefined;
    await t.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  /** The task's server is the only one, or shares its work with others. */
  async function serverOf(several: boolean) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false"); // Only shareWork, below, makes this process such a server.
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", String(shared = several));
    if (shared) alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    t.provider.reopenRecordedFolder = true;
  }
  /** No run is left to do. Servers that share their work start one a moment after it was asked for. */
  async function ended() {
    if (shared) await expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 120_000 }).toBe(0);
    return t.drain();
  }

  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const owed = async (run: Run) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id)))[0]!;
  const seen = async () => `${(await t.runs()).map(run => `${run.id.slice(0, 6)} ${run.status} ${run.errorCode ?? "-"} ${run.scheduledRetryReason ?? "-"} session=${run.nativeSessionId}`).join("\n")}\ntask ${(await task()).status} lock ${(await task()).executionRunId?.slice(0, 6)}\n${
    (await t.holds()).map(hold => `${hold.cause} ${hold.status} ${hold.outcome} ${hold.resolutionNote}`).join("\n")}`;
  /** The person changes the task on its page. */
  async function change(...bodies: Record<string, unknown>[]) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] } as never; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "page"))), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    for (const body of bodies) {
      const answer = await request(app).patch(`/api/issues/${t.issueId}`).send(body);
      expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    }
  }
  async function goodTurns(): Promise<Run> {
    for (const words of ["Check March.", "Check April."]) { await t.say(words); await ended(); }
    expect((await t.runs()).map(run => run.status), await seen()).toEqual(["succeeded", "succeeded"]);
    return (await t.runs())[1]!;
  }
  /** The upload into the sandbox is refused once: the start falls before its turn. */
  async function fallsBeforeItsTurn(): Promise<Run> {
    let refused = false;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && !refused && (refused = true);
    await t.say(MAY, { refreshTools: true });
    await ended();
    t.provider.refuse = () => false;
    return (await t.runs())[2]!;
  }
  async function owesASecondTry(fallen: Run) {
    expect(fallen, await seen()).toMatchObject({ status: "failed", runtimeMode: "native" });
    expect(await owed(fallen)).toMatchObject({ phase: "retryable_failure", attempt: 1, failureDetail: { recoveryMode: "exact_checkpoint_resume" } });
  }
  /** The new start has met the fallen run's folder: it waits, has done nothing, and holds the task's lock. */
  async function newStartWaits(fallen: Run): Promise<Run> {
    await expect.poll(async () => (await ended()).at(-1), { timeout: 60_000, message: await seen() }).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "workspace_busy", startedAt: null });
    const waiting = (await t.runs()).at(-1)!;
    expect((await task()).executionRunId).toBe(waiting.id);
    expect((await owed(fallen)).phase, "the second try is still owed").toBe("retryable_failure");
    return waiting;
  }
  /** The server's own passes, 30 seconds apart. At most ten minutes: nobody waits for the hour in which the folder is let go. */
  async function serverGoesOn(after: Run, words?: string) {
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    const wentOn = async () => {
      const last = (await ended()).at(-1)!;
      return last.id !== after.id && last.status === "succeeded" && (!words || await t.heard(words) > 0) ? last : null;
    };
    for (let round = 0; round < 20 && !await wentOn(); round++) {
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      await settleUnrecoverableExecutions(t.db, new Date());
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await runOwnershipReconciliationPass(t.db, { state: createOwnershipReportState(), record: true });
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      // A start that these passes made must not meet the change of the clock.
      if (await wentOn()) break;
      await advanceStoredTimeBesideWork(t.db, 30_000);
    }
    const last = await wentOn();
    expect(last, await seen()).not.toBeNull();
    return last!;
  }
  /** Both messages reached the model once, the older one first or both in one turn, whose history tells their order. */
  async function bothHeardInOrder() {
    expect([await t.heard(MAY), await t.heard(JUNE)], "each message once").toEqual([1, 1]);
    const turns = await t.turns(), at = (words: string) => turns.findIndex(turn => turn.text!.includes(words));
    expect(at(MAY), "in the order in which they were written").toBeLessThanOrEqual(at(JUNE));
  }
  const tookLockBack = async (run: Run) => (await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.id)))
    .filter(event => event.eventType === "native.recovery.execution_reclaimed").length;
  async function sameConversation(good: Run, last: Run) {
    expect(last.nativeSessionId, await seen()).toBe(good.nativeSessionId);
    expect((await t.opens()).filter(open => open.event === "start"), "one conversation of the model").toHaveLength(1);
    expect((await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status)), await seen()).toEqual([]);
  }

  boxIt.each(SERVERS)("hears a person who set the task to do and wrote again, %s", async (_servers, several) => {
    await serverOf(several);
    const good = await goodTurns(), fallen = await fallsBeforeItsTurn();
    await owesASecondTry(fallen);
    await change({ status: "todo" });
    await t.say(JUNE);
    const waiting = await newStartWaits(fallen);
    const last = await serverGoesOn(waiting, JUNE);
    expect(await tookLockBack(fallen)).toBe(1);
    await bothHeardInOrder();
    await sameConversation(good, last);
  }, 300_000);

  boxIt.each(SERVERS)("goes on by itself when the owner was changed and changed back, %s", async (_servers, several) => {
    await serverOf(several);
    const good = await goodTurns(), fallen = await fallsBeforeItsTurn();
    await owesASecondTry(fallen);
    await change({ assigneeAgentId: null, assigneeUserId: t.owner }, { assigneeAgentId: t.agentId, assigneeUserId: null });
    const waiting = await newStartWaits(fallen);
    const last = await serverGoesOn(waiting, MAY);
    expect(await tookLockBack(fallen)).toBe(1);
    expect(await t.heard(MAY)).toBe(1);
    await sameConversation(good, last);
  }, 300_000);

  boxIt("goes on once, one after the other, when two servers look at both in the same moment", async () => {
    await serverOf(true);
    const good = await goodTurns(), fallen = await fallsBeforeItsTurn();
    await owesASecondTry(fallen);
    await change({ status: "todo" });
    await t.say(JUNE);
    // The agent's own files lie on the first server's disk.
    const waiting = await newStartWaits(fallen), other = await t.otherServer({ sharesWork: true, sameDisk: true });
    // The second try and the next look of the waiting start are due together now.
    await advanceStoredTimeBesideWork(t.db, 2 * 60_000);
    await Promise.all([other.takesOver(), t.heartbeat.promoteDueScheduledRetries(new Date()), t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }), other.takesOver()]);
    expect((await t.runs()).filter(run => run.status === "running").length, await seen()).toBeLessThanOrEqual(1);
    await other.drain();
    const last = await serverGoesOn(waiting, JUNE);
    expect(await tookLockBack(fallen)).toBe(1);
    await bothHeardInOrder();
    await sameConversation(good, last);
  }, 400_000);
});
