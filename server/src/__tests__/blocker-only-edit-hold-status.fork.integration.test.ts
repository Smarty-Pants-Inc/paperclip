// test-budget:allow-standalone-db: real Postgres route flow: blocked task under a recovery hold, blocker-only PATCH, then a person's Retry.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, inArray, ne } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns,
  issueRecoveryActions, issueRelations, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a blocker-only edit preserves the recovery hold's Retry", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("blocker-only-hold-status-");
    db = createDb(temporary.connectionString, { maxConnections: 4 });
  }, 90_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "board-person", issueId = randomUUID();
    const runId = randomUUID(), resultId = randomUUID(), contractId = randomUUID(), holdId = randomUUID();
    const oldBlockerId = randomUUID(), liveBlockerId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(authUsers).values({ id: userId, name: "Board person", email: `${userId}@example.test`,
      createdAt: finishedAt, updatedAt: finishedAt }).onConflictDoNothing();
    await db.insert(companies).values({ id: companyId, name: "Blocked hold", issuePrefix: `BH${companyId.slice(0, 6)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Blocked under a recovery hold", status: "blocked",
      assigneeAgentId: agentId, responsibleUserId: userId, statusVersion: 2, blockedTransitionAt: finishedAt });
    await db.insert(issues).values([
      { id: oldBlockerId, companyId, title: "Cancelled prerequisite", status: "cancelled" },
      { id: liveBlockerId, companyId, title: "Finished prerequisite", status: "done" },
    ]);
    await db.insert(issueRelations).values([
      { companyId, issueId: oldBlockerId, relatedIssueId: issueId, type: "blocks" },
      { companyId, issueId: liveBlockerId, relatedIssueId: issueId, type: "blocks" },
    ]);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "failed", errorCode: "native_continuation_requires_reconciliation",
      error: "native_continuation_requires_reconciliation", startedAt: new Date(finishedAt.getTime() - 60_000),
      finishedAt, nativePhase: "terminal_failure", contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    await db.insert(issueRecoveryActions).values({ id: holdId, companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: agentId,
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${runId}`,
      nextAction: "Retry, or your next message, tries the save once more.", createdAt: finishedAt,
      evidence: {
        runId, originalFailureCode: "native_continuation_requires_reconciliation",
        workspaceFinalizationBlock: {
          schema: "paperclip.native-workspace-finalization-block.v1", companyId, issueId, runId, agentId,
          resultId, resultSha256: resultId, contractId, contractSha256: contractId, identityContextId: null,
          responsibleUserId: userId, statusVersion: 2, priorDecisionId: null,
        },
        nativeFailureBlock: { runId, statusVersion: 2 },
      } });
    // Occupy the only slot so an admitted Retry cannot launch a provider on this box.
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress" }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running",
      contextSnapshot: { issueId: other!.id } });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId, companyIds: [companyId], isInstanceAdmin: true, source: "local_implicit" } as never;
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    return { app, companyId, issueId, runId, holdId, userId, liveBlockerId };
  }

  async function passes() {
    resetBacklogContinuationPacingForTests(db);
    await settleUnrecoverableExecutions(db);
    await continueHeldExecutions(db);
  }

  it("a blocker-only edit that keeps the status Blocked leaves the hold owning it and the person's Retry continues", async () => {
    const f = await seed();
    const patched = await request(f.app).patch(`/api/issues/${f.issueId}`).send({ blockedByIssueIds: [f.liveBlockerId] });
    expect(patched.status, JSON.stringify(patched.body)).toBe(200);
    expect(patched.body).toMatchObject({ status: "blocked" });

    const retry = await request(f.app).post(`/api/issues/${f.issueId}/retry`)
      .send({ observedRunId: f.runId, idempotencyKey: randomUUID() });
    expect([200, 202], JSON.stringify(retry.body)).toContain(retry.status);
    expect(retry.body.accepted, JSON.stringify(retry.body)).toBe(true);
    expect(retry.body.requestId).toBeTruthy();

    await passes();
    await heartbeatService(db).resumeTaskRetry(f.companyId, retry.body.requestId);

    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.holdId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [retryWake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, retry.body.requestId));
    const successors = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      ne(heartbeatRuns.id, f.runId), inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
      eq(heartbeatRuns.agentId, (await db.select({ id: agents.id }).from(agents).where(eq(agents.companyId, f.companyId)))[0]!.id)));
    expect({
      status: task!.status,
      holdOutcome: hold!.outcome,
      freshContinuation: hold!.evidence.freshContinuation,
      retryWake: retryWake && { status: retryWake.status, error: retryWake.error,
        wait: (retryWake.payload?.executionWait as { reason?: string } | undefined)?.reason },
      queuedTaskRuns: successors.filter(run => run.issueId === f.issueId || run.contextSnapshot?.issueId === f.issueId).length,
    }, JSON.stringify({ hold: hold!.evidence, task, retryWake })).toMatchObject({
      status: "todo",
      holdOutcome: "restored",
      freshContinuation: { sourceRunId: f.runId, delivery: "saved_input" },
      queuedTaskRuns: 1,
    });
  }, 90_000);

  it("control: an explicit Blocked decision still takes the blocked status from the hold", async () => {
    const f = await seed();
    const patched = await request(f.app).patch(`/api/issues/${f.issueId}`).send({ status: "blocked" });
    expect(patched.status, JSON.stringify(patched.body)).toBe(200);
    expect(patched.body).toMatchObject({ status: "blocked", statusVersion: 3 });
    await passes();
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.holdId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const taskRuns = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      ne(heartbeatRuns.id, f.runId), inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"])));
    expect({ status: task!.status, outcome: hold!.outcome, freshContinuation: hold!.evidence.freshContinuation,
      taskRuns: taskRuns.filter(run => run.issueId === f.issueId || run.contextSnapshot?.issueId === f.issueId).length })
      .toEqual({ status: "blocked", outcome: "blocked", freshContinuation: undefined, taskRuns: 0 });
  }, 90_000);

  it("control: adding a new live blocker keeps the task blocked by that blocker", async () => {
    const f = await seed();
    const newBlockerId = randomUUID();
    await db.insert(issues).values({ id: newBlockerId, companyId: f.companyId, title: "New live prerequisite", status: "in_progress" });
    const patched = await request(f.app).patch(`/api/issues/${f.issueId}`)
      .send({ blockedByIssueIds: [f.liveBlockerId, newBlockerId] });
    expect(patched.status, JSON.stringify(patched.body)).toBe(200);
    expect(patched.body).toMatchObject({ status: "blocked" });
    await passes();
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const relations = await db.select().from(issueRelations).where(and(eq(issueRelations.companyId, f.companyId),
      eq(issueRelations.relatedIssueId, f.issueId)));
    expect(task!.status).toBe("blocked");
    expect(relations.map(relation => relation.issueId).sort()).toEqual([f.liveBlockerId, newBlockerId].sort());
  }, 90_000);

  it("control: a person moving the task to In Progress keeps that status", async () => {
    const f = await seed();
    const cleared = await request(f.app).patch(`/api/issues/${f.issueId}`).send({ blockedByIssueIds: [f.liveBlockerId] });
    expect(cleared.status, JSON.stringify(cleared.body)).toBe(200);
    const patched = await request(f.app).patch(`/api/issues/${f.issueId}`).send({ status: "in_progress" });
    expect(patched.status, JSON.stringify(patched.body)).toBe(200);
    expect(patched.body).toMatchObject({ status: "in_progress" });
    await passes();
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task!.status).toBe("in_progress");
  }, 90_000);
});
