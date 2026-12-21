import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, asc, eq, sql } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import {
  agentTaskSessions,
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  completionContracts,
  createDb,
  heartbeatRunEvents,
  heartbeatRuns,
  issueComments,
  issues,
} from "@paperclipai/db";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { routeApp, seedCompanyWithBoardAccess } from "../../__tests__/helpers/route-test-harness.js";
import { issueRoutes } from "../../routes/issues.js";
import { issueService } from "../issues.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { heartbeatService } from "../heartbeat.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

// Fork: a fresh-session notice belongs to the session.started that created it.
// A comment woke a run that failed before any provider turn; a later recovery run
// started the new session. The notice must carry that real session.started's time
// and the recovery run's id, and order after the recovery started, not at the
// comment's own time before the recovery existed. Real PostgreSQL, the real comment
// route, the real continuation delivery, and the real control-plane port.
const MARKER = "New session · Earlier messages are still available.";

describe("fresh-session notice time and run attribution (fork)", () => {
  it("dates and attributes the notice by the recovery run's session.started, not the waking comment", async () => {
    const temp = await startEmbeddedPostgresTestDatabase("paperclip-fresh-notice-recovery-");
    const database = createDb(temp.connectionString);
    try {
      const fixture = await seed(database, "Recovery notice");
      const comment = await postComment(database, fixture, "Please pick this up after the failed run.");
      const wakeRun = await waitForCommentRun(database, fixture.companyId, comment.id);
      const failedRun = await failBeforeProviderTurn(database, wakeRun.id, fixture.issueId);
      await releaseIssue(database, fixture.issueId);

      const continued = await ensureFreshContinuation(database, {
        companyId: fixture.companyId,
        runId: failedRun.id,
        trigger: "held_recovery",
      });
      expect(continued).toMatchObject({ kind: "continued", delivery: "recorded" });
      const heartbeat = heartbeatService(database, {
        nativeSessionBackendFactory: () => { throw new Error("no provider work in this test"); },
      });
      await deliverReconciledExecutions(database, heartbeat.wakeup);
      const recoveryRun = await recoveryRunOf(database, fixture.companyId, failedRun.id);
      expect(recoveryRun).toBeDefined();
      expect(recoveryRun!.contextSnapshot).toMatchObject({
        wakeCommentId: comment.id,
        commentId: comment.id,
        forceFreshSession: true,
        previousRunId: failedRun.id,
        retryOfRunId: failedRun.id,
      });

      const bound = await bindNativeStart(database, fixture, recoveryRun!, "provider-recovery", true);
      const [startedRun] = await database.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, recoveryRun!.id));
      const started = await bound.port.appendEvent(bound.event);
      expect(started.disposition).toBe("committed");
      const startedRow = (await database.select().from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, recoveryRun!.id)))[0]!;

      const [stored] = await database.select().from(issueComments).where(and(
        eq(issueComments.companyId, fixture.companyId), eq(issueComments.issueId, fixture.issueId),
        sql`${issueComments.presentation}->>'kind' = 'system_notice'`));
      expect(stored).toBeDefined();
      expect(stored).toMatchObject({
        body: MARKER,
        authorType: "system",
        conversationSessionGeneration: 0,
        metadata: { version: 1, sourceRunId: recoveryRun!.id },
      });
      // The real session.started created the notice: its receipt time and its run.
      expect(stored!.createdAt).toEqual(startedRow.createdAt);
      expect(stored!.createdAt.getTime()).toBeGreaterThan(startedRun!.startedAt!.getTime());
      expect(stored!.createdAt.getTime()).toBeGreaterThan(comment.createdAt.getTime());

      const thread = await issueService(database).listComments(fixture.issueId, {
        companyId: fixture.companyId, order: "asc",
      });
      const markerIndex = thread.findIndex((item) => item.id === stored!.id);
      expect(markerIndex).toBeGreaterThan(thread.findIndex((item) => item.id === comment.id));
      expect(markerIndex).toBeGreaterThan(thread.findIndex((item) => item.id === fixture.priorReplyId));
    } finally {
      await database.$client.end({ timeout: 1 }).catch(() => {});
      await temp.cleanup();
    }
  }, 120_000);

  it("keeps a direct comment-started fresh session's notice before that comment's reply", async () => {
    const temp = await startEmbeddedPostgresTestDatabase("paperclip-fresh-notice-direct-");
    const database = createDb(temp.connectionString);
    try {
      const fixture = await seed(database, "Direct notice");
      const comment = await postComment(database, fixture, "Start a new session for this answer.");
      const wakeRun = await waitForCommentRun(database, fixture.companyId, comment.id);
      const bound = await bindNativeStart(database, fixture, wakeRun, "provider-direct");
      await bound.port.appendEvent(bound.event);
      const startedRow = (await database.select().from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, wakeRun.id)))[0]!;
      const reply = await database.insert(issueComments).values({
        companyId: fixture.companyId, issueId: fixture.issueId, authorType: "agent",
        authorAgentId: fixture.agentId, createdByRunId: wakeRun.id, body: "The answer in the new session.",
        createdAt: new Date(startedRow.createdAt.getTime() + 1000),
      }).returning().then((rows) => rows[0]!);

      const [stored] = await database.select().from(issueComments).where(and(
        eq(issueComments.companyId, fixture.companyId), eq(issueComments.issueId, fixture.issueId),
        sql`${issueComments.presentation}->>'kind' = 'system_notice'`));
      expect(stored).toBeDefined();
      expect(stored).toMatchObject({ body: MARKER, metadata: { sourceRunId: wakeRun.id } });
      expect(stored!.createdAt).toEqual(startedRow.createdAt);
      const thread = await issueService(database).listComments(fixture.issueId, {
        companyId: fixture.companyId, order: "asc",
      });
      const markerIndex = thread.findIndex((item) => item.id === stored!.id);
      expect(markerIndex).toBeGreaterThan(thread.findIndex((item) => item.id === comment.id));
      expect(markerIndex).toBeLessThan(thread.findIndex((item) => item.id === reply.id));
    } finally {
      await database.$client.end({ timeout: 1 }).catch(() => {});
      await temp.cleanup();
    }
  }, 120_000);

  it("writes no notice when the run keeps the session", async () => {
    const temp = await startEmbeddedPostgresTestDatabase("paperclip-fresh-notice-kept-");
    const database = createDb(temp.connectionString);
    try {
      const fixture = await seed(database, "Kept session");
      const runId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID();
      await createCompletionContract(database, fixture, fixture.issueId);
      await database.insert(heartbeatRuns).values({
        id: runId, companyId: fixture.companyId, agentId: fixture.agentId, status: "running",
        runtimeMode: "native", nativeIssueId: fixture.issueId, nativeSessionId: sessionId,
        runnerInstanceId: runnerId, completionContractId: fixture.contractId,
        completionContractSha256: fixture.contractSha, startedAt: new Date(),
        contextSnapshot: { issueId: fixture.issueId, conversationSessionGeneration: 0 },
      });
      const identity = { companyId: fixture.companyId, agentId: fixture.agentId,
        issueId: fixture.issueId, runId, sessionId };
      const port = new PaperclipControlPlanePort(database, {
        ...identity, completionContractId: fixture.contractId, completionContractSha256: fixture.contractSha,
        sourceInstanceId: runnerId, controlPlaneSourceInstanceId: "kept-session-control",
      });
      await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerId });
      await port.appendEvent({
        schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceEventId: `${runnerId}:1`,
        sourceInstanceId: runnerId, sourceSeq: 1, sourceKind: "runner", runId, normalizedSessionId: sessionId,
        eventType: "session.resumed", priority: 0, emittedAt: new Date().toISOString(), payload: {},
      } as PrpEvent);

      const notes = await database.select().from(issueComments).where(and(
        eq(issueComments.issueId, fixture.issueId),
        sql`${issueComments.presentation}->>'kind' = 'system_notice'`));
      expect(notes).toHaveLength(0);
    } finally {
      await database.$client.end({ timeout: 1 }).catch(() => {});
      await temp.cleanup();
    }
  }, 120_000);
});

type Database = ReturnType<typeof createDb>;

async function createCompletionContract(db: Database, fixture: { companyId: string; issueId: string },
  issueId: string) {
  const id = fixture.issueId === issueId ? fixture.contractId : randomUUID();
  if (fixture.issueId === issueId) return id;
  await db.insert(completionContracts).values({
    id, companyId: fixture.companyId, issueId, revision: 1,
    schemaVersion: "paperclip.completion-contract.v1", policyVersion: "fresh-notice-test",
    risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
    contractJson: { revision: "fresh-notice-test", objective: "Test notice", criteria: [{ id: "objective", requirement: "finish" }] },
    canonicalSha256: id, createdByActorType: "system", createdByActorId: "test",
  });
  return id;
}

async function seed(db: Database, name: string) {
  const seeded = await seedCompanyWithBoardAccess(db, name);
  const { companyId, userId } = seeded;
  const agentId = randomUUID();
  const issueId = randomUUID(), contractId = randomUUID(), contractSha = `sha-${contractId}`;
  const priorRunId = randomUUID(), priorSessionId = randomUUID(), priorRunnerId = randomUUID();
  const priorReplyId = randomUUID();
  const blockerIssueId = randomUUID(), blockerRunId = randomUUID();
  const now = Date.now();
  const [company] = await db.select().from(companies).where(eq(companies.id, companyId));
  await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`,
    createdAt: new Date(now), updatedAt: new Date(now) });
  await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "engineer",
    status: "active", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
    runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
  await db.insert(issues).values([
    { id: issueId, companyId, identifier: `${company!.issuePrefix}-1`,
      title: "Chat", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: userId },
    // One occupied run slot keeps the real comment/recovery wakeups queued:
    // this test drives the control-plane port itself, never a provider worker.
    { id: blockerIssueId, companyId, identifier: `${company!.issuePrefix}-2`,
      title: "Busy task", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: userId },
  ]);
  await createCompletionContract(db, { companyId, issueId, contractId }, issueId);
  const old = new Date(now - 120_000);
  const priorStartedAt = new Date(now - 110_000);
  await db.insert(heartbeatRuns).values({ id: blockerRunId, companyId, agentId, status: "running",
    runtimeMode: "native", nativeIssueId: blockerIssueId,
    invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: blockerIssueId },
    responsibleUserId: userId, createdAt: new Date(now - 5000), startedAt: new Date(now - 4000) });
  await db.insert(heartbeatRuns).values({ id: priorRunId, companyId, agentId, status: "succeeded",
    runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: priorSessionId,
    invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId },
    responsibleUserId: userId, sessionIdAfter: priorSessionId, runnerInstanceId: priorRunnerId,
    completionContractId: contractId, completionContractSha256: contractSha,
    createdAt: old, startedAt: priorStartedAt, finishedAt: new Date(now - 60_000) });
  await db.insert(heartbeatRunEvents).values({ companyId, runId: priorRunId, agentId,
    seq: 1, eventType: "session.started", stream: "system", level: "info",
    sourceInstanceId: priorRunnerId, sourceEventId: `${priorRunnerId}:1`, sourceSeq: 1,
    protocolSchemaVersion: 1, payload: { prpEvent: { eventType: "session.started" } },
    createdAt: new Date(priorStartedAt.getTime() + 100) });
  await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner",
    taskKey: issueId, sessionParamsJson: { sessionId: priorSessionId },
    sessionDisplayId: priorSessionId, lastRunId: priorRunId });
  await db.insert(issueComments).values({ id: priorReplyId, companyId, issueId, authorType: "agent",
    authorAgentId: agentId, createdByRunId: priorRunId, body: "Prior session answer.",
    createdAt: new Date(now - 50_000) });
  return { companyId, userId, actor: seeded.actor, agentId, issueId, contractId, contractSha, priorRunId, priorReplyId };
}

async function postComment(db: Database, fixture: Awaited<ReturnType<typeof seed>>, body: string) {
  const app = routeApp(db, fixture.actor, issueRoutes);
  const response = await request(app).post(`/api/issues/${fixture.issueId}/comments`)
    .send({ body, clientRequestId: randomUUID() });
  expect(response.status, JSON.stringify(response.body)).toBe(201);
  const [comment] = await db.select().from(issueComments).where(eq(issueComments.id, response.body.id));
  return comment!;
}

async function waitForCommentRun(db: Database, companyId: string, commentId: string) {
  const deadline = Date.now() + 8_000;
  while (Date.now() < deadline) {
    const [run] = await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${commentId}`));
    if (run) return run;
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error(`no comment wake run appeared for comment ${commentId}`);
}

async function failBeforeProviderTurn(db: Database, runId: string, issueId: string) {
  const now = new Date();
  await db.update(heartbeatRuns).set({
    status: "failed", runtimeMode: "native", runtimeModeResolvedAt: now, nativeIssueId: issueId,
    errorCode: "setup_failed", error: "workspace preparation failed before any provider turn",
    nativePhase: "terminal_failure", startedAt: new Date(now.getTime() - 1000), finishedAt: now,
    resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
  }).where(eq(heartbeatRuns.id, runId));
  const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, runId));
  if (wake) await db.update(agentWakeupRequests).set({ status: "finished", finishedAt: now })
    .where(eq(agentWakeupRequests.id, wake.id));
  return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
}

async function releaseIssue(db: Database, issueId: string) {
  await db.update(issues).set({ executionRunId: null, checkoutRunId: null, status: "in_progress",
    updatedAt: new Date() }).where(eq(issues.id, issueId));
}

async function recoveryRunOf(db: Database, companyId: string, sourceRunId: string) {
  return (await db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.retryOfRunId, sourceRunId))).orderBy(asc(heartbeatRuns.createdAt)))[0];
}

async function bindNativeStart(db: Database,
  fixture: Awaited<ReturnType<typeof seed>>,
  run: typeof heartbeatRuns.$inferSelect, label: string, namedFresh = false) {
  const sessionId = randomUUID(), runnerId = randomUUID();
  const now = new Date();
  await db.update(heartbeatRuns).set({
    status: "running", runtimeMode: "native", runtimeModeResolvedAt: now,
    nativeIssueId: fixture.issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId,
    completionContractId: fixture.contractId, completionContractSha256: fixture.contractSha,
    startedAt: run.startedAt ?? now,
    ...(namedFresh ? { runnerProfileJson: { sessionContinuity: {
      freshWithPriorConversation: true, reason: "checkpoint_rejected",
    } } } : {}),
  }).where(eq(heartbeatRuns.id, run.id));
  const identity = { companyId: fixture.companyId, agentId: fixture.agentId,
    issueId: fixture.issueId, runId: run.id, sessionId };
  const port = new PaperclipControlPlanePort(db, {
    ...identity, completionContractId: fixture.contractId, completionContractSha256: fixture.contractSha,
    sourceInstanceId: runnerId, controlPlaneSourceInstanceId: label,
  });
  await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerId });
  const event: PrpEvent = {
    schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceEventId: `${runnerId}:1`,
    sourceInstanceId: runnerId, sourceSeq: 1, sourceKind: "runner", runId: run.id,
    normalizedSessionId: sessionId, eventType: "session.started", priority: 0,
    emittedAt: new Date().toISOString(), payload: {},
  };
  return { port, event };
}
