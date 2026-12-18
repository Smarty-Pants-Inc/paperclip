import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentTaskSessions, agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { requestInterruptedNativeTurnRetry } from "../heartbeat/restart-interrupted-turn.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { heartbeatService } from "../heartbeat.js";
import { NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE } from "./predecessor-retirement.js";

const NO_REPLAY = "native_continuation_requires_reconciliation";

// A run that failed only because a controller's lease or hand-over did not complete, before any provider turn, ran
// nothing in the task's session. The task keeps its session, and the run's continuation resumes that same session.
describe("a run that ended on a controller lease before any provider turn", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), owner = randomUUID();
  /** What this agent's run preparation writes beside a session id: the configuration the saved session belongs to. */
  let sessionMetadata: Record<string, unknown>;
  const noProviderWork = () => heartbeatService(db, { nativeSessionBackendFactory: () => { throw new Error("no provider work in this test"); } });

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-lease-failure-session-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Lease failure", issuePrefix: "LSF", defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active",
      membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {} });
    // One real preparation on another task of the agent records the configuration metadata a saved session carries.
    const bootstrapIssueId = randomUUID();
    await db.insert(issues).values({ id: bootstrapIssueId, companyId, title: "First task", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: bootstrapIssueId,
      sessionParamsJson: { sessionId: randomUUID() } });
    const heartbeat = noProviderWork();
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: bootstrapIssueId }, contextSnapshot: { issueId: bootstrapIssueId, taskId: bootstrapIssueId } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [prepared] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.taskKey, bootstrapIssueId)));
    expect(prepared?.sessionParamsJson, "the configuration metadata of a prepared session").toBeTruthy();
    sessionMetadata = prepared!.sessionParamsJson!;
  }, 60_000);

  afterAll(async () => {
    if (db) {
      await heartbeatService(db).drainActiveRunExecutions();
      await db.$client.end();
    }
    await temporary?.cleanup();
  });

  /** The task's last turn ran in `sessionId`; its next run failed on a controller lease before any provider turn. */
  async function leaseFailedTask(failure: { code: string; error: string }) {
    const issueId = randomUUID(), priorRunId = randomUUID(), runId = randomUUID(), sessionId = randomUUID();
    const now = Date.now();
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner });
    await db.insert(heartbeatRuns).values([
      { id: priorRunId, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId }, responsibleUserId: owner,
        sessionIdAfter: sessionId, createdAt: new Date(now - 300_000), startedAt: new Date(now - 299_000),
        finishedAt: new Date(now - 240_000) },
      { id: runId, companyId, agentId, status: "failed", runtimeMode: "native", nativeIssueId: issueId,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId }, responsibleUserId: owner,
        sessionIdBefore: sessionId, errorCode: failure.code, nativePhase: "terminal_failure", error: failure.error,
        createdAt: new Date(now - 200_000), startedAt: new Date(now - 199_000), finishedAt: new Date(now - 60_000) },
    ]);
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      failureCode: failure.code, recoveryState: failure.code === NO_REPLAY ? "blocked" : null });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { ...sessionMetadata, sessionId }, sessionDisplayId: sessionId, lastRunId: priorRunId });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "system", returnOwnerAgentId: agentId, cause: NO_REPLAY,
      fingerprint: `native-continuation:${runId}`, nextAction: "Waiting for execution recovery.",
      evidence: { runId, originalFailureCode: NO_REPLAY } });
    return { issueId, runId, sessionId };
  }

  it.each([
    // The holder claimed the run's retry and later re-attached a Runner that belonged to an earlier run.
    { code: NO_REPLAY, error: "native_remote_recovery_lease_mismatch: stage=runner_verification field=identity_run_id" },
    // The controller holding the session warm did not hand it over within the bound.
    { code: "native_warm_owner_handover_timeout",
      error: "native_warm_owner_handover_timeout: the controller holding this session did not hand it over in 600 s" },
  ])("keeps the task's session for the continuation instead of starting a fresh one ($code)", async failure => {
    const { issueId, runId, sessionId } = await leaseFailedTask(failure);
    expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const heartbeat = noProviderWork();
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${runId}`));
    await heartbeat.drainActiveRunExecutions();
    expect(next, "the continuation run").toBeDefined();
    expect({ sessionIdBefore: next!.sessionIdBefore, forceFreshSession: next!.contextSnapshot?.forceFreshSession ?? false })
      .toEqual({ sessionIdBefore: sessionId, forceFreshSession: false });
    const [pointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)));
    expect(pointer?.sessionDisplayId).toBe(sessionId);
  }, 60_000);

  it.each([
    { turnStarted: false, session: "kept" },
    { turnStarted: true, session: "fresh" },
  ])("unproven predecessor retirement: $session continuation (turn started: $turnStarted)", async ({ turnStarted }) => {
    const { runId, sessionId } = await leaseFailedTask({ code: NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE,
      error: "Could not prove the previous Runner stopped" });
    if (turnStarted) await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, seq: 1,
      eventType: "turn.started", payload: { prpEvent: { turnId: randomUUID() } } });
    expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const heartbeat = noProviderWork();
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.drainActiveRunExecutions();
    const next = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'previousRunId' = ${runId}`));
    expect(next).toHaveLength(1);
    expect(next[0]!.contextSnapshot?.forceFreshSession ?? false).toBe(turnStarted);
    expect(next[0]!.sessionIdBefore).toBe(turnStarted ? null : sessionId);
  }, 60_000);

  // The run's own failure write: an attempt that ended on a controller lease before any provider turn ran nothing in
  // the task's session, so the session the task names stays, whatever the attempt itself prepared to resume (here
  // nothing: the agent's settings changed since). It never leaves the task pointing at no session.
  it("keeps the task's session pointer when a run ends on a controller lease before any provider turn", async () => {
    const issueId = randomUUID(), priorRunId = randomUUID(), sessionId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner });
    await db.insert(heartbeatRuns).values({ id: priorRunId, companyId, agentId, status: "succeeded", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId },
      responsibleUserId: owner, sessionIdAfter: sessionId, createdAt: new Date(Date.now() - 300_000),
      startedAt: new Date(Date.now() - 299_000), finishedAt: new Date(Date.now() - 240_000) });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { ...sessionMetadata, sessionId }, sessionDisplayId: sessionId, lastRunId: priorRunId });
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    await db.update(agents).set({ adapterConfig: { provider: "codex", model: "another-model" } }).where(eq(agents.id, agentId));
    const heartbeat = heartbeatService(db, {
      nativeSessionBackendFactory: () => { throw new Error("no provider work in this test"); },
      // A native run's later attempt (as a re-attach is) whose Runner turns out to be another run's: it ends without
      // replay, as the executor and workspace preservation leave it.
      beforeNativeRuntimeSelection: async runId => {
        await db.update(heartbeatRuns).set({ runtimeMode: "native", runtimeModeResolvedAt: new Date(), nativeIssueId: issueId })
          .where(eq(heartbeatRuns.id, runId));
        await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", failureCode: NO_REPLAY,
          recoveryState: "blocked" });
        throw new Error("native_remote_recovery_lease_mismatch: stage=runner_verification field=identity_run_id");
      },
    });
    try {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
    } finally {
      await db.update(agents).set({ adapterConfig: agent!.adapterConfig }).where(eq(agents.id, agentId));
    }
    const failed = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`,
      sql`${heartbeatRuns.id} <> ${priorRunId}`));
    expect(failed.map(run => ({ status: run.status, errorCode: run.errorCode }))).toEqual([{ status: "failed", errorCode: NO_REPLAY }]);
    const [pointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)));
    expect({ display: pointer?.sessionDisplayId, sessionId: pointer?.sessionParamsJson?.sessionId, lastRunId: pointer?.lastRunId })
      .toEqual({ display: sessionId, sessionId, lastRunId: priorRunId });
  }, 60_000);

  // The other door into the same loss: a person's message whose run lost its re-attachment is retried automatically
  // (a task Retry under that person). Every task Retry starts a fresh session; this one ran nothing in the task's
  // session, so it resumes it. A Retry the person presses still starts fresh.
  it("resumes the task's session when a person's message is retried after a controller lease failure", async () => {
    const issueId = randomUUID(), priorRunId = randomUUID(), runId = randomUUID(), sessionId = randomUUID();
    const now = Date.now();
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner,
      body: "What did the last run find?" }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "finished", requestedByActorType: "user", requestedByActorId: owner,
      payload: { issueId, commentId: comment!.id } }).returning();
    await db.insert(heartbeatRuns).values([
      { id: priorRunId, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId,
        invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId }, responsibleUserId: owner,
        sessionIdAfter: sessionId, createdAt: new Date(now - 300_000), startedAt: new Date(now - 299_000), finishedAt: new Date(now - 240_000) },
      { id: runId, companyId, agentId, status: "failed", runtimeMode: "native", nativeIssueId: issueId, wakeupRequestId: wake!.id,
        invocationSource: "automation", triggerDetail: "system", responsibleUserId: owner,
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", commentId: comment!.id, wakeCommentId: comment!.id },
        sessionIdBefore: sessionId, errorCode: NO_REPLAY, nativePhase: "terminal_failure",
        error: "native_remote_recovery_lease_mismatch: stage=runner_verification field=identity_run_id",
        createdAt: new Date(now - 200_000), startedAt: new Date(now - 199_000), finishedAt: new Date(now - 60_000) },
    ]);
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wake!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", failureCode: NO_REPLAY,
      recoveryState: "blocked" });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { ...sessionMetadata, sessionId }, sessionDisplayId: sessionId, lastRunId: priorRunId });
    const retry = await requestInterruptedNativeTurnRetry(db, runId);
    expect(retry).toMatchObject({ requested: true });
    const heartbeat = noProviderWork();
    await heartbeat.resumeTaskRetry(companyId, (retry as { requestId: string }).requestId);
    const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${(retry as { requestId: string }).requestId}`));
    await heartbeat.drainActiveRunExecutions();
    expect(next, "the retry run").toBeDefined();
    expect({ sessionIdBefore: next!.sessionIdBefore, forceFreshSession: next!.contextSnapshot?.forceFreshSession ?? false })
      .toEqual({ sessionIdBefore: sessionId, forceFreshSession: false });
  }, 60_000);

  // The recorded continuation is not always the next run: a person's message admitted before its delivery becomes the
  // continuation itself. It carries the same keep, so it resumes the task's session too. A person's own reset (here a
  // "/new" wake that asks for a fresh session) still wins.
  it.each([
    { wake: "a person's message", fresh: false },
    { wake: "a person's reset", fresh: true },
  ])("keeps the task's session when $wake arrives before the continuation is delivered", async ({ fresh }) => {
    const { issueId, runId, sessionId } = await leaseFailedTask({ code: NO_REPLAY,
      error: "native_remote_recovery_lease_mismatch: stage=runner_verification field=identity_run_id" });
    expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner,
      body: fresh ? "/new" : "Did it finish?" }).returning();
    const heartbeat = noProviderWork();
    const run = await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId, taskId: issueId, commentId: comment!.id, wakeCommentId: comment!.id, source: "issue.comment",
        wakeReason: "issue_commented", ...(fresh ? { forceFreshSession: true } : {}) } });
    await heartbeat.drainActiveRunExecutions();
    expect(run, "the person's run").toBeTruthy();
    const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    // It is the recorded continuation, not a second run.
    expect(next!.contextSnapshot).toMatchObject({ retryOfRunId: runId });
    if (fresh) expect(next!.contextSnapshot?.forceFreshSession).toBe(true);
    else expect({ sessionIdBefore: next!.sessionIdBefore, forceFreshSession: next!.contextSnapshot?.forceFreshSession ?? false })
      .toEqual({ sessionIdBefore: sessionId, forceFreshSession: false });
  }, 60_000);

  // The other early entry: the automatic task Retry of a person's message (its run lost its re-attachment) admitted
  // before the recorded continuation is delivered. It becomes the continuation and keeps the session too.
  it("keeps the task's session when the automatic Retry of a person's message arrives before the continuation is delivered", async () => {
    const { issueId, runId, sessionId } = await leaseFailedTask({ code: NO_REPLAY,
      error: "native_remote_recovery_lease_mismatch: stage=runner_verification field=identity_run_id" });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner,
      body: "What did the last run find?" }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "finished", requestedByActorType: "user", requestedByActorId: owner, runId,
      payload: { issueId, commentId: comment!.id } }).returning();
    await db.update(heartbeatRuns).set({ wakeupRequestId: wake!.id, invocationSource: "automation",
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", commentId: comment!.id, wakeCommentId: comment!.id } })
      .where(eq(heartbeatRuns.id, runId));
    expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const retry = await requestInterruptedNativeTurnRetry(db, runId);
    expect(retry).toMatchObject({ requested: true });
    const heartbeat = noProviderWork();
    await heartbeat.resumeTaskRetry(companyId, (retry as { requestId: string }).requestId);
    const [next] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${(retry as { requestId: string }).requestId}`));
    await heartbeat.drainActiveRunExecutions();
    expect(next, "the retry run").toBeDefined();
    expect(next!.contextSnapshot).toMatchObject({ retryOfRunId: runId });
    expect({ sessionIdBefore: next!.sessionIdBefore, forceFreshSession: next!.contextSnapshot?.forceFreshSession ?? false })
      .toEqual({ sessionIdBefore: sessionId, forceFreshSession: false });
  }, 60_000);
});
