// A board edit releases a failed run's task lock but not its workspace. Only
// the model and sandbox provider are stand-ins. No run transition is seeded.
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { issueService } from "../services/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { claimNativeRestartRecoveries } from "../services/native-runtime/native-restart-recovery.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { issueRoutes } from "../routes/issues.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { reconcileRetainedWorkspaces } from "../services/workspace-recovery.js";
import { advanceStoredTimeBesideWork } from "./helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "./helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "./helpers/refusing-sandbox-provider.fork.js";

const message = "Please add May as well.";
const interrupted = "Continue with April.";

describeEmbeddedPostgres("a comment waiting for its own task's failed writer", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt.each([
    "before the turn", "during the turn", "past cutoff", "with two servers", "stop", "pause", "new owner", "closed",
  ] as const)("respects the task and the saved message: %s", async when => {
    const t = await refusingSandboxTask(fixture, { agentFiles: when !== "during the turn", ownCompany: true });
    const { db, issueId, heartbeat } = t;
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const owner = async (id: string) => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, id)))[0]!;
    const options = { pluginWorkerManager: t.pluginWorkerManager };
    const runtime = environmentRuntimeService(db, options);
    const path = `/api/issues/${issueId}`;
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] } as never;
      next();
    }).use("/api", agentRoutes(db), issueTreeControlRoutes(db, options),
      issueRoutes(db, {} as Parameters<typeof issueRoutes>[1], options)).use(errorHandler);
    // The first controller supplies the model's previous turns. Reopen through
    // the service before asking for another turn, never by editing the task row.
    const ask = async (body: string, wake: (...args: Parameters<typeof heartbeat.wakeup>) => Promise<unknown> = heartbeat.wakeup, refreshTools = false) => {
      const tasks = issueService(db);
      if ((await task()).status !== "in_progress") await tasks.update(issueId, { status: "in_progress" });
      const comment = await tasks.addComment(issueId, body, { userId: t.owner });
      await wake(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId, commentId: comment.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment.id, source: "issue.comment",
          wakeReason: "issue_commented", refreshTools } });
    };
    try {
      t.provider.reopenRecordedFolder = when !== "during the turn";
      if (when !== "during the turn") {
        await t.wake();
        await ask("Check March.");
        await t.drain();
        let refused = false;
        t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && !refused && (refused = true);
        await ask(interrupted, heartbeat.wakeup, true);
        await t.drain();
      } else {
        const first = await t.otherServer();
        await ask("Check March.", first.wakeup);
        expect((await t.runs())[0]?.status).toBe("succeeded");
        await t.holdNextTurn();
        const pending = ask(interrupted, first.wakeup);
        await expect.poll(() => t.heard(interrupted), { timeout: 60_000 }).toBe(1);
        t.provider.refuse = ({ direction }) => direction === "out";
        t.provider.answers = () => false;
        for (const box of t.boxes.values()) box.halt();
        await pending;
        const gone = new Promise(resolve => first.child.once("exit", resolve));
        first.child.kill("SIGKILL");
        await gone;
      }
      const writer = (await t.runs()).at(-1)!;
      expect(writer.status).toBe("failed");
      expect(await owner(writer.id)).toMatchObject({ phase: "retryable_failure", attempt: 1,
        failureDetail: { recoveryMode: "exact_checkpoint_resume" } });
      await request(app).patch(path).send({ status: "todo" }).expect(200);
      expect((await task()).executionRunId).toBeNull();
      await request(app).post(`${path}/comments`).send({ body: message }).expect(201);
      await expect.poll(async () => (await t.drain()).map(r => r.status), { timeout: 30_000 })
        .toContain("scheduled_retry");
      const waiter = (await t.runs()).at(-1)!;
      expect(waiter).toMatchObject({ status: "scheduled_retry", scheduledRetryReason: "workspace_busy" });
      expect((await task()).executionRunId).toBe(waiter.id);
      expect(await t.heard(message)).toBe(0);
      t.provider.refuse = () => false;
      t.provider.answers = () => true;

      if (when === "stop" || when === "pause" || when === "new owner" || when === "closed") {
        if (when === "stop") await request(app).post(`/api/heartbeat-runs/${waiter.id}/cancel`).send({}).expect(200);
        if (when === "pause") await request(app).post(`${path}/tree-holds`).send({ mode: "pause" }).expect(201);
        if (when === "new owner") await request(app).patch(path).send({ assigneeAgentId: null, assigneeUserId: t.owner }).expect(200);
        if (when === "closed") await request(app).patch(path).send({ status: "done" }).expect(200);
        await advanceStoredTimeBesideWork(db, 90_000);
        await heartbeat.recoverNativeRunsAfterRestart(new Date(), [writer.id]);
        await heartbeat.promoteDueScheduledRetries(new Date());
        await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await t.drain();
        expect(await t.heard(message)).toBe(0);
        expect((await owner(writer.id)).attempt).toBe(1);
        expect((await task()).executionRunId).not.toBe(writer.id);
        return;
      }

      // Let the scheduler win at the one-hour cutoff. Stop at the real
      // promotion and executor entry, then let the workspace gate refuse it.
      if (when === "past cutoff") {
        await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - 61 * 60_000) }).where(eq(heartbeatRuns.id, writer.id));
        await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, writer.id));
        const review = () => claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [writer.id] });
        const promotion = await createRunDispatch(db).promoteScheduledRetry({ companyId: t.companyId,
          runId: waiter.id, now: new Date(Date.now() + 61 * 60_000) });
        expect(promotion.outcome).toBe("promoted");
        expect((await t.runs()).at(-1)!.status).toBe("queued");
        const waiting = [{ kind: "blocked", runId: writer.id, reason: "issue_execution_lock_changed" }];
        expect(await review(), "queued, before the workspace check").toMatchObject(waiting);
        let running: unknown;
        const worker = heartbeatService(db, { pluginWorkerManager: t.pluginWorkerManager, beforeRunAttempt: async id => {
          if (id !== waiter.id) return;
          running = { status: (await t.runs()).at(-1)!.status, claims: await review() };
        } });
        await worker.resumeQueuedRunsForAgent(t.companyId, t.agentId);
        await worker.drainActiveRunExecutions();
        expect(running, "running, before the workspace check").toMatchObject({ status: "running", claims: waiting });
        expect((await t.runs()).at(-1)).toMatchObject({ id: waiter.id, status: "failed", errorCode: "setup_failed",
          resultJson: { executionRecovery: { providerWorkStarted: false } } });
        expect((await task()).status, "unsettled writer still visible at the existing cutoff").toBe("blocked");
      }

      const other = when === "with two servers" ? await t.otherServer({ sameDisk: true }) : null;
      // Advance only stored deadlines between passes, charging both that
      // time and actual processing time against the two-minute bound.
      const since = Date.now();
      let advanced = 0;
      while (Date.now() - since + advanced < 120_000) {
        const step = advanced ? 10_000 : 30_000;
        await advanceStoredTimeBesideWork(db, step);
        advanced += step;
        await heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
        await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await Promise.all([heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }), advanced === 30_000 ? other?.takesOver() : undefined]);
        expect((await t.runs()).filter(run => run.status === "running").length).toBeLessThanOrEqual(1);
        await t.drain();
        await settleUnrecoverableExecutions(db, new Date());
        await Promise.all(await reconcileRetainedWorkspaces(db, runtime, heartbeat.resumeRemoteStopComments, true) ?? []);
        await deliverReconciledExecutions(db, heartbeat.wakeup);
        await heartbeat.recoverNativeRunsAfterRestart(new Date(), [writer.id]);
        await heartbeat.reconcileStrandedAssignedIssues();
        await heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
        await heartbeat.promoteDueScheduledRetries(new Date());
        await t.drain();
        await settleUnrecoverableExecutions(db, new Date());
        await deliverReconciledExecutions(db, heartbeat.wakeup);
        await t.drain();
        if (await t.heard(message) && (await t.runs()).at(-1)?.status === "succeeded") break;
      }
      const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, writer.id));
      expect(events.filter(e => e.eventType === "native.recovery.execution_reclaimed")).toHaveLength(1);
      expect(await t.heard(message), "the new message reached the model").toBe(1);
      const elapsed = Date.now() - since + advanced;
      expect(elapsed).toBeLessThan(120_000);
      console.info("Message delivered, including clock advances (ms)", elapsed);
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 120_000));
      await t.drain();
      expect(await t.heard(message), "nothing to replay").toBe(1);
      expect((await t.runs()).filter(run => ["running", "queued", "scheduled_retry"].includes(run.status))).toEqual([]);
      if (when !== "during the turn") {
        expect(await t.heard(interrupted)).toBe(1);
        expect(new Set((await t.turns()).map(turn => turn.thread)).size).toBe(1);
      }
    } finally { await t.close(); }
  }, 250_000);
});
