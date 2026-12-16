import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, asc, eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companyMemberships, createDb, heartbeatRuns, issueComments, issues,
} from "@paperclipai/db";
import { heartbeatService, type HeartbeatServiceOptions } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { issueTreeControlRoutes } from "../routes/issue-tree-control.js";
import { errorHandler } from "../middleware/index.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { nativeRestartFixture, waitForCondition } from "./helpers/native-restart-fixture.js";
import { getRecoveryPostgresSupport } from "./helpers/recovery-postgres-fixture.js";

// The pre-turn shape, seen on a real test server on Dec 16. A person comments while
// the assignee's native run is live, so the comment's wake is deferred behind it. Then the board Pause
// (POST tree-holds {mode: pause}) reaches the run after its admission, BEFORE its first turn started: the
// run ends "Cancelled by a user's subtree pause". Then the Resume (release with metadata.wakeAgents=true).
// The person's comment must be answered exactly once by that Resume: one run carrying it, and the task not
// left blocked. Real PostgreSQL, the real tree-control routes, the production heartbeat queue and native
// executor; only the provider session is a stub that is never opened before the Pause.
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
    descriptor: async () => ({ kind: "mock", name: "subtree-pause-before-turn", version: "1", capabilities,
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

// The Resume's own run reaches this harness's provider stub (no runner binary here) and fails; that new
// run's failure is not the Pause's. So the task's status is read when the Resume's run is admitted.
async function pauseBeforeTurnThenResume(fixture: ReturnType<typeof nativeRestartFixture>, wakeAgents: boolean) {
  const db = createDb(fixture.current.temporary.connectionString, { maxConnections: 6 });
  const opened: string[] = [];
  const heartbeat = heartbeatService(db, { nativeSessionBackendFactory: nativeBackend(opened) });
  const { companyId, agentId } = fixture.current;
  const userId = randomUUID();
  const server = express();
  server.use(express.json());
  server.use((req, _res, next) => {
    (req as any).actor = { type: "board", userId, companyIds: [companyId], source: "session", isInstanceAdmin: false };
    next();
  });
  server.use("/api", issueTreeControlRoutes(db));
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
    const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    // The shape on the real build: cancelled by the pause before any provider session opened.
    expect(stopped).toMatchObject({ status: "cancelled", error: "Cancelled by a user's subtree pause" });
    expect(opened).toEqual([]);
    const [paused] = await db.select().from(issues).where(eq(issues.id, task!.id));

    let statusAtResumeAdmission: string | undefined;
    admission.beforeReserve = async () => {
      admission.beforeReserve = undefined;
      const [current] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, task!.id));
      statusAtResumeAdmission = current?.status;
    };
    const released = await request(server).post(`/api/issues/${task!.id}/tree-holds/${holdId}/release`)
      .send({ reason: "Resumed from the board", ...(wakeAgents ? { metadata: { wakeAgents: true } } : {}) });
    expect(released.status).toBe(200);
    await waitForCondition("the heartbeat to drain after Resume", () => heartbeat.getTaskDrainStatus().quiescent, 30_000);

    const [after] = await db.select().from(issues).where(eq(issues.id, task!.id));
    const carries = (ctx: unknown) => {
      const record = (ctx ?? {}) as Record<string, unknown>;
      return [record.wakeCommentId, record.commentId, ...(Array.isArray(record.wakeCommentIds) ? record.wakeCommentIds : [])]
        .includes(comment!.id) || queuedCommentIdsFromWakePayload(record).includes(comment!.id);
    };
    const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId))
      .orderBy(asc(agentWakeupRequests.requestedAt));
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.id} <> ${run!.id}`, sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${task!.id}`));
    const log = await db.select({ action: activityLog.action, details: activityLog.details, actorId: activityLog.actorId,
      runId: activityLog.runId })
      .from(activityLog).where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityId, task!.id)))
      .orderBy(asc(activityLog.createdAt));
    const diagnosis = JSON.stringify({ statusWhilePaused: paused!.status, statusAtResumeAdmission,
      statusAfterResume: after!.status,
      stopped: { errorCode: stopped!.errorCode, resultKeys: Object.keys(stopped!.resultJson ?? {}),
        nativeCancellation: stopped!.resultJson?.nativeCancellation, cancellation: stopped!.resultJson?.cancellation },
      wakes: wakes.map(wake => ({ status: wake.status, reason: wake.reason, runId: wake.runId, carries: carries(wake.payload),
        error: wake.error })),
      runs: runs.map(r => ({ status: r.status, reason: (r.contextSnapshot as any)?.wakeReason, carries: carries(r.contextSnapshot) })),
      log: log.map(row => ({ action: row.action, actor: row.actorId, status: (row.details as any)?.status,
        source: (row.details as any)?.source ?? (row.details as any)?.reason })) }, null, 1);

    // The Pause did not leave the task blocked, so the Resume can wake it.
    expect(paused!.status, diagnosis).not.toBe("blocked");
    expect(log.filter(row => row.runId === run!.id && row.actorId === "execution-recovery"), diagnosis).toEqual([]);
    expect(statusAtResumeAdmission, diagnosis).toBe("in_progress");
    // Exactly one run carries the person's comment: it is answered once.
    expect(runs.filter(r => carries(r.contextSnapshot)).length, diagnosis).toBe(1);
    return { diagnosis, statusAfterResume: after!.status };
  } finally {
    admission.beforeReserve = undefined;
    await heartbeat.drainActiveRunExecutions();
    await closeIdleWarmNativeSessionsForRestart();
    await db.$client.end();
  }
}

describe.skipIf(!support.supported)("a subtree Pause that lands before the run's turn started", () => {
  const fixture = nativeRestartFixture({});
  it("answers the person's deferred comment once on Resume, and does not leave the task blocked", async () => {
    await pauseBeforeTurnThenResume(fixture, true);
  }, 120_000);
});

describe.skipIf(!support.supported)("the same Pause, released without waking agents", () => {
  const fixture = nativeRestartFixture({});
  it("answers the person's deferred comment once on release, and does not leave the task blocked", async () => {
    await pauseBeforeTurnThenResume(fixture, false);
  }, 120_000);
});
