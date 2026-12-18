import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { heartbeatService } from "../heartbeat.js";
import { deferNativeControllerRecovery, WARM_OWNER_HANDOVER_TIMEOUT_MS } from "./native-controller-recovery.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A conversation turn A waits on a warm owner that never hands its session over. A second message B is saved behind it
// while A holds the task. When A's wait ends at the bound, each of A's and B's messages must reach the task's next run
// exactly once, on the task's own session.
suite("a run whose wait on a warm owner ends at the bound", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-warm-owner-end-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "WOE",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.delete(companyMemberships).where(and(eq(companyMemberships.companyId, companyId),
      eq(companyMemberships.principalId, userId), eq(companyMemberships.principalType, "user")));
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, tool_invocations,
      issue_approvals, approvals, issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases, execution_workspaces, heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** Waiter A holds the task; its message A is its owed input; message B is saved behind it. */
  async function waiterWithMessages(mode: "executor" | "refusal", options: { leaseLive?: boolean } = {}) {
    const issueId = randomUUID(), runId = randomUUID(), ownerRunId = randomUUID(), ownerBootId = randomUUID(), ownBootId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: mode === "refusal" ? "blocked" : "in_progress", assigneeAgentId: agentId,
      conversationUserId: userId, conversationAgentId: agentId, conversationState: "active" } as typeof issues.$inferInsert);
    const say = async (body: string) => (await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
      authorUserId: userId, body } as typeof issueComments.$inferInsert).returning())[0]!;
    const a = await say("Reply with A");
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "on_demand", issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "running", startedAt: new Date(), responsibleUserId: userId,
      contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentId: a.id, wakeCommentIds: [a.id] },
      runnerProfileJson: { nativeExecutionInput: { schema: "paperclip.native-execution-input.v1" },
        sessionCheckpoint: { providerSessionId: "kept-provider-session", providerIdentity: { kind: "codex", id: "kept-provider-session" } } } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const since = new Date(Date.now() - WARM_OWNER_HANDOVER_TIMEOUT_MS - 60_000).toISOString();
    if (mode === "executor") {
      // The run's own resume claim is executing and re-enters the wait (deferNativeControllerRecovery ends it).
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", controllerBootId: ownBootId,
        recoveryHistory: [{ disposition: "same_run_resume", at: new Date().toISOString(), controllerBootId: ownBootId, controllerGeneration: 0,
          evidence: { waitingForOwner: { runId: ownerRunId, controllerBootId: ownerBootId, since } } }] });
    } else {
      // Between re-checks, as deferNativeControllerRecovery left it; the task refuses the resume claim.
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure",
        nextAttemptAt: new Date(Date.now() - 1_000), failureCode: "native_controller_recovery_waiting_for_owner", recoveryState: "resuming_session",
        ...(options.leaseLive ? { leaseOwner: "other-controller:resume:live", leaseExpiresAt: new Date(Date.now() + 600_000) } : {}),
        failureDetail: { originalFailureCode: "native_controller_recovery_waiting_for_owner", recoveryMode: "same_session_resume",
          providerSessionEstablished: false, providerEventsExist: false,
          waitingForOwner: { runId: ownerRunId, controllerBootId: ownerBootId, since } } });
    }
    const b = await say("Reply with B");
    const heartbeat = heartbeatService(db);
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId, commentId: b.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId, taskId: issueId, commentId: b.id, wakeCommentId: b.id, source: "issue.comment", wakeReason: "issue_commented" } });
    return { issueId, runId, ownerRunId, ownerBootId, a, b, heartbeat };
  }

  const nextRuns = (issueId: string, sourceRunId: string) => db.select().from(heartbeatRuns).where(and(
    sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, sql`${heartbeatRuns.id} <> ${sourceRunId}`));

  /** The task's next runs: each message must be in exactly one of them. */
  const delivered = async (issueId: string, sourceRunId: string) => {
    const runs = await nextRuns(issueId, sourceRunId);
    return { runs, comments: runs.flatMap(run => (run.contextSnapshot as { wakeCommentIds?: string[] })?.wakeCommentIds ?? []).sort() };
  };
  const settleContinuation = async (heartbeat: ReturnType<typeof heartbeatService>) => {
    await settleUnrecoverableExecutions(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await heartbeat.resumeQueuedRuns();
  };
  const expectKeptSessionContinuation = async (f: Awaited<ReturnType<typeof waiterWithMessages>>, messages: string[]) => {
    const { runs, comments } = await delivered(f.issueId, f.runId);
    // Every message reaches the task's next run(s) exactly once.
    expect(comments).toEqual([...messages].sort());
    expect(runs.length).toBeGreaterThanOrEqual(1);
    const [first] = runs.sort((x, y) => x.createdAt.getTime() - y.createdAt.getTime());
    expect(first.contextSnapshot).toMatchObject({ previousRunId: f.runId });
    expect(first.contextSnapshot).not.toHaveProperty("forceFreshSession");
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    expect(hold.evidence).toMatchObject({ freshContinuation: { session: "kept", delivery: "saved_input", sourceRunId: f.runId,
      failureCode: "native_warm_owner_handover_timeout" } });
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(source.runnerProfileJson).toMatchObject({ sessionCheckpoint: { providerSessionId: "kept-provider-session" } });
    const wakes = await db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`);
    expect(wakes.filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
  };

  it("executor end: A's and B's messages each reach the task's next run once, on the kept session", async () => {
    const f = await waiterWithMessages("executor");
    // The wait ends at the bound (deferNativeControllerRecovery), then the run's ordinary settlement. The reaper stands in
    // for the executor's failure write: it writes process_lost, the executor writes the run's own code.
    await expect(deferNativeControllerRecovery(db, { companyId, agentId, issueId: f.issueId, runId: f.runId,
      retryAt: new Date(Date.now() + 5_000), waitingForOwner: { runId: f.ownerRunId, controllerBootId: f.ownerBootId } }))
      .rejects.toMatchObject({ name: "NativeWarmOwnerHandoverTimeoutError" });
    await f.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await db.update(heartbeatRuns).set({ errorCode: "native_warm_owner_handover_timeout" }).where(eq(heartbeatRuns.id, f.runId));
    await settleContinuation(f.heartbeat);
    await expectKeptSessionContinuation(f, [f.a.id, f.b.id]);
  }, 90_000);

  it("refusal end: the same, when the task refuses the waiter's resume claim at the bound", async () => {
    const f = await waiterWithMessages("refusal");
    // The boot-time recovery pass is the real caller of the resume claim (reapOrphanedRuns, unscoped).
    await f.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await settleContinuation(f.heartbeat);
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(source).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
    await expectKeptSessionContinuation(f, [f.a.id, f.b.id]);
  }, 90_000);

  it("refusal end: a message C sent after the end, before the continuation starts, is delivered once as well", async () => {
    const f = await waiterWithMessages("refusal");
    await f.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    const [c] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: userId, body: "Reply with C" } as typeof issueComments.$inferInsert).returning();
    await f.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: c.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: c.id, wakeCommentId: c.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await settleContinuation(f.heartbeat);
    await expectKeptSessionContinuation(f, [f.a.id, f.b.id, c.id]);
  }, 90_000);

  it("never ends a waiter whose resume lease is live, whatever the task says", async () => {
    const f = await waiterWithMessages("refusal", { leaseLive: true });
    await f.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(source.status).toBe("running");
    expect((await nextRuns(f.issueId, f.runId))).toEqual([]);
  }, 90_000);
});
