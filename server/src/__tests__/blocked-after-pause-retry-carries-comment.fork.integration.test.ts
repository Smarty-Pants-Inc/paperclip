import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, asc, eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companyMemberships, createDb, heartbeatRuns,
  issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { issueRoutes } from "../routes/issues.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { errorHandler } from "../middleware/index.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

// A subtree Pause lands on the assignee's native run after admission but before
// its first turn starts. The person's comment was deferred behind that run and
// the Pause cancels that deferred wake. Resume then leaves the task BLOCKED on
// its recovery hold (the RED shape). This test calls the board's Retry button
// endpoint on that blocked task: the hold must resolve, exactly one new run
// must start for the assignee, that run's context must carry the person's
// comment, and the task must leave BLOCKED. Real PostgreSQL, real tree-control
// routes and board Retry route, production heartbeat queue and native executor;
// only the provider session is a stub that is never opened before the Pause.
const admission = vi.hoisted(() => ({ beforeReserve: undefined as ((runId: string) => Promise<void>) | undefined }));
vi.mock("../services/budget-reservations.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/budget-reservations.js")>();
  return {
    ...actual,
    reserveRunBudget: async (...args: Parameters<typeof actual.reserveRunBudget>) => {
      await admission.beforeReserve?.(args[2]);
      return actual.reserveRunBudget(...args);
    },
  };
});

const support = await getRecoveryPostgresSupport({});

function nativeBackend(opened: string[]): NonNullable<HeartbeatServiceOptions["nativeSessionBackendFactory"]> {
  const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
  return execution => ({
    descriptor: async () => ({ kind: "mock", name: "pause-retry-comment", version: "1", capabilities,
      runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }),
    openSession: async () => {
      opened.push(execution.binding.runId);
      throw new Error("provider session stub");
    },
    recoverSession: async () => {
      opened.push(execution.binding.runId);
      throw new Error("provider session stub");
    },
  });
}

function contextCarriesComment(context: unknown, commentId: string): boolean {
  const record = (context ?? {}) as Record<string, unknown>;
  const explicit = (record.explicitUserContinuation ?? {}) as Record<string, unknown>;
  return [record.wakeCommentId, record.commentId, explicit.commentId].includes(commentId) ||
    (Array.isArray(record.wakeCommentIds) && record.wakeCommentIds.includes(commentId)) ||
    queuedCommentIdsFromWakePayload(record).includes(commentId);
}

describe.skipIf(!support.supported)("board Retry after a pre-turn subtree Pause leaves the task BLOCKED", () => {
  const fixture = nativeRestartFixture({});

  it("resolves the hold, starts exactly one run for the assignee, carries the person's comment, and leaves BLOCKED", async () => {
    const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 6 });
    const opened: string[] = [];
    const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: nativeBackend(opened) });
    const { companyId, agentId } = fixture.current;
    const userId = randomUUID();
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      (req as any).actor = { type: "board", userId, companyIds: [companyId], memberships: [{ companyId, membershipRole: "owner", status: "active" }], source: "session", isInstanceAdmin: false };
      next();
    });
    server.use("/api", issueTreeControlRoutes(db));
    server.use("/api", issueRoutes(db, {} as never));
    server.use(errorHandler);
    try {
      await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.invalid`,
        createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
      await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex" } }).where(eq(agents.id, agentId));
      await instanceSettingsService(db).updateExperimental({ enableNativeRunner: true });
      const [task] = await db.insert(issues).values({ companyId, title: "Road work", status: "todo",
        assigneeAgentId: agentId, responsibleUserId: userId }).returning();
      let comment: typeof issueComments.$inferSelect | undefined;
      let holdId: string | undefined;
      let pausedStatus: number | undefined;

      // The run is admitted and running; its turn has not started. Now the person comments (deferred behind
      // the live run), and then the board Pause lands on the run.
      admission.beforeReserve = async runId => {
        admission.beforeReserve = undefined;
        [comment] = await db.insert(issueComments).values({ companyId, issueId: task!.id, authorType: "user", authorUserId: userId,
          body: "Please also check the road" }).returning();
        await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          payload: { issueId: task!.id, commentId: comment!.id, mutation: "comment" },
          requestedByActorType: "user", requestedByActorId: userId,
          contextSnapshot: { issueId: task!.id, taskId: task!.id, commentId: comment!.id, wakeCommentId: comment!.id,
            source: "issue.comment", wakeReason: "issue_commented" } });
        const paused = await request(server).post(`/api/issues/${task!.id}/tree-holds`)
          .send({ mode: "pause", reason: "Paused from the board" });
        pausedStatus = paused.status;
        holdId = paused.body?.hold?.id;
        await waitForCondition("the Pause's Stop to be recorded", async () => {
          const [current] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns)
            .where(eq(heartbeatRuns.id, runId));
          return Boolean(current?.resultJson?.cancellation || current?.resultJson?.startupCancellation);
        });
      };
      const run = await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
        payload: { issueId: task!.id }, requestedByActorType: "user", requestedByActorId: userId,
        contextSnapshot: { issueId: task!.id, taskId: task!.id, source: "issue.assignment", wakeReason: "issue_assigned" } });
      expect(run).not.toBeNull();
      await waitForCondition("the paused run to settle", async () => {
        const [current] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
        return current?.status !== "running" && current?.status !== "queued";
      }, 30_000);
      await waitForCondition("the heartbeat to drain", () => heartbeat.getTaskDrainStatus().quiescent, 30_000);
      expect(pausedStatus).toBe(201);
      expect(holdId).toBeTruthy();
      const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
      // The shape on the real build: cancelled by the pause before any provider session opened.
      expect(stopped).toMatchObject({ status: "cancelled", error: "Cancelled by a user's subtree pause" });
      expect(opened).toEqual([]);

      const released = await request(server).post(`/api/issues/${task!.id}/tree-holds/${holdId}/release`)
        .send({ reason: "Resumed from the board", metadata: { wakeAgents: true } });
      expect(released.status).toBe(200);
      await waitForCondition("the heartbeat to drain after Resume", () => heartbeat.getTaskDrainStatus().quiescent, 30_000);

      const [afterResume] = await db.select().from(issues).where(eq(issues.id, task!.id));
      const holdsBefore = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, task!.id));
      const activeHoldsBefore = holdsBefore.filter(hold => hold.status === "active");
      // Precondition (the RED shape): Resume leaves the task BLOCKED with an active recovery hold.
      expect.soft(afterResume!.status, "Resume must leave the task BLOCKED to reproduce the RED state").toBe("blocked");
      expect.soft(activeHoldsBefore.length, "Resume must leave an active recovery hold").toBeGreaterThan(0);

      // The board Retry button: POST /api/issues/:id/retry with the observed stopped run id.
      closeProcessRunAdmission();
      let retryStatus: number | undefined;
      let retryBody: any;
      try {
        const retryRes = await request(server).post(`/api/issues/${task!.id}/retry`)
          .send({ idempotencyKey: randomUUID(), observedRunId: stopped!.id });
        retryStatus = retryRes.status;
        retryBody = retryRes.body;
        await waitForCondition("the Retry to admit its new run", async () => {
          const [row] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
            eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
            sql`${heartbeatRuns.id} <> ${stopped!.id}`,
            sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${task!.id}`));
          return Boolean(row);
        }, 10_000);
        // Let any duplicate admission surface before counting runs.
        await new Promise(resolve => setTimeout(resolve, 1_500));
      } finally {
        resetProcessRunAdmissionForTests();
      }

      const [afterRetry] = await db.select().from(issues).where(eq(issues.id, task!.id));
      const holdsAfter = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, task!.id));
      const runsAfter = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId))
        .orderBy(asc(heartbeatRuns.createdAt));
      const newRuns = runsAfter.filter(row => row.id !== stopped!.id);
      const wakesAfter = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId))
        .orderBy(asc(agentWakeupRequests.requestedAt));
      const wakeById = new Map(wakesAfter.map(wake => [wake.id, wake]));
      const runCarriesComment = (row: typeof heartbeatRuns.$inferSelect) => {
        if (contextCarriesComment(row.contextSnapshot, comment!.id)) return true;
        const wake = row.wakeupRequestId ? wakeById.get(row.wakeupRequestId) : undefined;
        if (wake && contextCarriesComment(wake.payload, comment!.id)) return true;
        // A run context may name the source receipt(s) it adopted instead of the comment id itself.
        const sourceWakeIds = (row.contextSnapshot as any)?.queuedCommentSourceWakeIds;
        return Array.isArray(sourceWakeIds) && sourceWakeIds.some(id => {
          const source = wakeById.get(id);
          return Boolean(source && contextCarriesComment(source.payload, comment!.id));
        });
      };
      const log = await db.select({ action: activityLog.action, details: activityLog.details, actorId: activityLog.actorId })
        .from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, task!.id)))
        .orderBy(asc(activityLog.createdAt));
      const diagnosis = JSON.stringify({
        statusAfterResume: afterResume!.status,
        activeHoldsBeforeRetry: activeHoldsBefore.map(hold => ({ id: hold.id, status: hold.status, cause: hold.cause })),
        retryStatus, retryAccepted: retryBody?.accepted, retryStale: retryBody?.stale,
        retryRequestId: retryBody?.requestId,
        holdsAfterRetry: holdsAfter.map(hold => ({ id: hold.id, status: hold.status, outcome: hold.outcome,
          resolutionNote: hold.resolutionNote })),
        statusAfterRetry: afterRetry!.status,
        executionRunIdAfterRetry: afterRetry!.executionRunId,
        newRuns: newRuns.map(row => ({ id: row.id, status: row.status, agentId: row.agentId, issueId: row.issueId,
          wakeReason: row.contextSnapshot?.wakeReason, previousRunId: row.contextSnapshot?.previousRunId,
          taskRetryRequestId: row.contextSnapshot?.taskRetryRequestId,
          explicitUserContinuation: row.contextSnapshot?.explicitUserContinuation,
          queuedCommentSourceWakeIds: row.contextSnapshot?.queuedCommentSourceWakeIds,
          wakeCommentId: row.contextSnapshot?.wakeCommentId,
          wakeCommentIds: row.contextSnapshot?.wakeCommentIds,
          carriesComment: runCarriesComment(row) })),
        wakes: wakesAfter.map(wake => ({ id: wake.id, status: wake.status, reason: wake.reason, runId: wake.runId,
          actorId: wake.requestedByActorId, carriesComment: contextCarriesComment(wake.payload, comment!.id),
          queuedCommentIds: queuedCommentIdsFromWakePayload(wake.payload), error: wake.error })),
        log: log.map(row => ({ action: row.action, actor: row.actorId, status: (row.details as any)?.status,
          source: (row.details as any)?.source ?? (row.details as any)?.reason })),
      }, null, 1);
      console.info("RETRY_DIAGNOSIS", diagnosis);

      // (a) The hold is resolved.
      expect.soft(holdsAfter.filter(hold => activeHoldsBefore.some(before => before.id === hold.id && hold.status === "active")).length,
        `the recovery hold must be resolved\n${diagnosis}`).toBe(0);
      for (const hold of holdsAfter.filter(hold => activeHoldsBefore.some(before => before.id === hold.id))) {
        expect.soft(hold.status, `hold ${hold.id} must be resolved\n${diagnosis}`).toBe("resolved");
      }
      // (b) Exactly ONE new run starts for the assignee.
      expect.soft(retryStatus, `board Retry must accept the request\n${diagnosis}`).toBe(202);
      expect.soft(retryBody?.accepted, `board Retry must be accepted\n${diagnosis}`).toBe(true);
      expect.soft(newRuns.length, `exactly one new run must start\n${diagnosis}`).toBe(1);
      const startedRun = newRuns[0];
      if (startedRun) {
        expect.soft(startedRun.agentId, `the new run must belong to the assignee\n${diagnosis}`).toBe(agentId);
        expect.soft(["queued", "running"], `the new run must have started\n${diagnosis}`).toContain(startedRun.status);
        // (c) That run's context carries the person's comment.
        expect.soft(runCarriesComment(startedRun),
          `the new run's context must carry the person's comment ${comment!.id}\n${diagnosis}`).toBe(true);
      }
      // (d) The task leaves BLOCKED.
      expect.soft(afterRetry!.status, `the task must leave BLOCKED\n${diagnosis}`).not.toBe("blocked");
    } finally {
      resetProcessRunAdmissionForTests();
      admission.beforeReserve = undefined;
      await heartbeat.drainActiveRunExecutions();
      await closeIdleWarmNativeSessionsForRestart();
      await db.$client.end();
    }
  }, 120_000);
});
