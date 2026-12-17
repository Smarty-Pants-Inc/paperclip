// test-budget:allow-standalone-db: fork-only real-Postgres cases kept out of the upstream suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions, agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { heartbeatService } from "../heartbeat.js";
import { withQueuedCommentIdsInRunContext } from "../../lib/queued-comment-context.js";
import { recordAgentTaskRetry } from "../agent-task-retry.js";
import { requestTaskRetry } from "../task-retry.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * A lost-box settle that was dispatched and never saved leaves the box possibly half settled: nothing may go on as if it were untouched. The keep path already
 * refuses in the executor; a FRESH fallback must hold too, visibly. Real Postgres, the real recovery restore and the real queued-run claim; no Runner starts.
 */
suite("a fresh fallback holds while the task's lost-box settle is incomplete", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", alice = "", bob = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-lost-box-fresh-hold-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); alice = randomUUID(); bob = randomUUID();
    await db.insert(authUsers).values([alice, bob].map(id => ({ id, name: id === alice ? "Alice" : "Bob", email: `${id}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() })));
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "LBH", requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: alice });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: {},
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(companyMemberships).values([alice, bob].map(principalId =>
      ({ companyId, principalId, principalType: "user", status: "active", membershipRole: "operator" })));
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, agent_task_sessions, environment_leases, issue_approvals, approvals,
      issue_thread_interactions, activity_log, agent_wakeup_requests, execution_workspaces, heartbeat_runs, issue_comments, issues cascade`);
  });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /**
   * alice's Pi run A lost its box; its kept continuation B claimed A's box to settle it, reached `state`, and failed owing alice's message. The recovery restores
   * B: B already spent the chain's one kept resume, so the restore starts a NEW session (a fresh fallback). The agent's slot is then free and the queued
   * continuation is claimed through the real claim; a claim that gets as far as the chat-control check is stopped there, before any dispatch.
   */
  async function freshFallbackAfterSettle(state: "dispatch_consumed" | "saved") {
    const issueId = randomUUID(), ownerId = randomUUID(), settlerId = randomUUID(), sessionId = randomUUID();
    const ownerAt = new Date(Date.now() - 30 * 60_000), finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", status: "blocked", assigneeAgentId: agentId, statusVersion: 4,
      blockedTransitionAt: finishedAt });
    await db.insert(heartbeatRuns).values({ id: ownerId, companyId, agentId, invocationSource: "assignment", issueId, nativeIssueId: issueId, runtimeMode: "native",
      driverKind: "pi_rpc", nativeSessionId: sessionId, status: "failed", errorCode: "native_provider_terminal_failed", startedAt: ownerAt,
      finishedAt: new Date(ownerAt.getTime() + 60_000), createdAt: ownerAt, responsibleUserId: alice, contextSnapshot: { issueId } });
    await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: ownerId, provider: "daytona", providerLeaseId: randomUUID(), status: "released",
      leasePolicy: "ephemeral", metadata: { lostBoxCustody: { claimedBy: settlerId, state, at: finishedAt.toISOString() } } });
    const [owed] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: alice, body: "Use the March numbers." }).returning();
    await db.insert(heartbeatRuns).values({ id: settlerId, companyId, agentId, invocationSource: "automation", issueId, nativeIssueId: issueId, runtimeMode: "native",
      driverKind: "pi_rpc", nativeSessionId: sessionId, status: "failed", errorCode: "native_session_interrupted", retryOfRunId: ownerId,
      error: "runner_ingress_auth_failed: Runner ingress did not complete PRP authentication",
      startedAt: new Date(finishedAt.getTime() - 10 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 11 * 60_000), responsibleUserId: alice,
      nativePhase: "terminal_failure", contextSnapshot: withQueuedCommentIdsInRunContext({ issueId, wakeReason: "issue_recovery_action_restored",
        keptSessionContinuation: true, retryOfRunId: ownerId, previousRunId: ownerId }, [owed!.id]),
      runnerProfileJson: { sessionCheckpoint: { sessionId, driverKind: "pi_rpc", providerSessionId: "provider-session",
        identity: { companyId, issueId, runId: settlerId, agentId, sessionId } } } });
    await db.insert(nativeRunFinalizations).values({ runId: settlerId, companyId, issueId, phase: "terminal_failure", recoveryState: "blocked",
      failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    await db.insert(heartbeatRunEvents).values({ companyId, runId: settlerId, agentId, eventType: "turn.completed", seq: 1 });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId, sessionParamsJson: { sessionId }, lastRunId: settlerId });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active", ownerType: "board",
      returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${settlerId}`,
      nextAction: "Inspect the original failure and reconcile the previous execution before continuing. Automatic recovery cannot start another incident.",
      maxAttempts: 3, createdAt: finishedAt, evidence: { runId: settlerId, originalFailureCode: "native_session_interrupted",
        nativeFailureBlock: { runId: settlerId, statusVersion: 4 } } });

    await settleUnrecoverableExecutions(db);
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } }).returning();
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, settlerId));
    expect(next).toBeDefined();
    expect(next!.contextSnapshot).toMatchObject({ forceFreshSession: true });
    expect(next!.status).toBe("queued");

    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
    const reachedClaim: string[] = [];
    const claimer = heartbeatService(db, { beforeChatControlRecoveryCheck: async ({ runId }) => {
      reachedClaim.push(runId);
      throw new Error("test: stopped at the claim, before any dispatch");
    } });
    await claimer.resumeQueuedRuns().catch(() => undefined);
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next!.id));
    const [wake] = next!.wakeupRequestId
      ? await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, next!.wakeupRequestId))
      : [];
    return { issueId, ownerId, owed: owed!.id, run: after!, reachedClaim: reachedClaim.includes(next!.id), wakeStatus: wake?.status ?? null };
  }

  /** The agent's only slot is taken by other work, so a new run of the task waits queued; returns the release of that slot. */
  async function slotTaken() {
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    const [busy] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } }).returning();
    return () => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id));
  }

  /** The slot frees and the queued run is claimed through the real claim; a claim that reaches the chat-control check is stopped there, before dispatch. */
  async function claimed(runId: string, free: () => Promise<unknown>) {
    await free();
    const reached: string[] = [];
    await heartbeatService(db, { beforeChatControlRecoveryCheck: async ({ runId: id }) => {
      reached.push(id);
      throw new Error("test: stopped at the claim, before any dispatch");
    } }).resumeQueuedRuns().catch(() => undefined);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return { status: run!.status, errorCode: run!.errorCode, startedAt: run!.startedAt, reachedClaim: reached.includes(runId) };
  }

  const custody = async (ownerId: string) => {
    const [lease] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, ownerId));
    return (lease!.metadata as { lostBoxCustody: { state: string; releasedBy?: string } }).lostBoxCustody;
  };

  /** A Retry of the held run as `alice` (the person, an agent with her grant, or one Paperclip requests itself), admitted as the route admits it. */
  async function retryOfHeld(f: { issueId: string; run: { id: string } }, by: "person" | "agent" | "system") {
    const idempotencyKey = randomUUID();
    if (by === "agent") await recordAgentTaskRetry(db, { companyId, issueId: f.issueId, agentId, runId: f.run.id, grantedByUserId: alice, idempotencyKey });
    const receipt = await requestTaskRetry({ db, companyId, issueId: f.issueId, actorId: alice, idempotencyKey, observedRunId: f.run.id,
      ...(by === "system" ? { initiatedBy: "restart_recovery" as const } : {}) });
    expect(receipt).toMatchObject({ accepted: true });
    await heartbeatService(db).resumeTaskRetry(companyId, (receipt as { requestId: string }).requestId);
    const runs = await db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${(receipt as { requestId: string }).requestId}`);
    return runs;
  }

  it("RED: the fresh continuation of a spent keep fails before any work with lost_box_settle_incomplete, and the person's message stays owed", async () => {
    const f = await freshFallbackAfterSettle("dispatch_consumed");
    const observed = { status: f.run.status, errorCode: f.run.errorCode, startedAt: f.run.startedAt, reachedClaim: f.reachedClaim,
      hold: (f.run.resultJson as Record<string, unknown> | null)?.lostBoxSettleHold ?? null, wakeStatus: f.wakeStatus };
    console.log("OBS settle-incomplete", JSON.stringify(observed));
    expect(observed).toMatchObject({ status: "failed", errorCode: "lost_box_settle_incomplete", startedAt: null, reachedClaim: false,
      hold: { code: "lost_box_settle_incomplete", providerDispatched: false } });
    expect(f.run.error).toContain("Your message is saved");
    // Nothing was delivered: the person's message is still the run's own owed input, and no reply exists.
    expect((f.run.contextSnapshot as Record<string, unknown>).wakeCommentIds ?? (f.run.contextSnapshot as Record<string, unknown>).queuedCommentIds).toEqual(
      expect.arrayContaining([f.owed]));
    const replies = await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.issueId, f.issueId), eq(issueComments.authorType, "agent")));
    expect(replies).toEqual([]);
  }, 60_000);

  // What must still work: once the settle is saved, the fresh continuation is claimed as before.
  it("a saved settle does not hold the fresh continuation: the claim goes on", async () => {
    const f = await freshFallbackAfterSettle("saved");
    const observed = { status: f.run.status, errorCode: f.run.errorCode, reachedClaim: f.reachedClaim };
    console.log("OBS settle-saved", JSON.stringify(observed));
    expect(observed.reachedClaim).toBe(true);
    expect(observed.errorCode).not.toBe("lost_box_settle_incomplete");
  }, 60_000);

  it("RED: an ordinary run with no fresh request on the held task is held too", async () => {
    const f = await freshFallbackAfterSettle("dispatch_consumed");
    const free = await slotTaken();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user", authorUserId: alice, body: "Any news?" }).returning();
    await heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user",
      requestedByActorId: alice, payload: { issueId: f.issueId, commentId: comment!.id }, contextSnapshot: { issueId: f.issueId, wakeCommentId: comment!.id } });
    const [ordinary] = await db.select().from(heartbeatRuns).where(and(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`,
      eq(heartbeatRuns.status, "queued")));
    expect(ordinary).toBeDefined();
    expect((ordinary!.contextSnapshot as Record<string, unknown>).forceFreshSession).not.toBe(true);
    const observed = await claimed(ordinary!.id, free);
    console.log("OBS ordinary-run", JSON.stringify(observed));
    expect(observed).toMatchObject({ status: "failed", errorCode: "lost_box_settle_incomplete", startedAt: null, reachedClaim: false });
  }, 60_000);

  it("RED: a run that turns fresh only at session preparation (its keep names another person) is held too", async () => {
    const f = await freshFallbackAfterSettle("dispatch_consumed");
    const free = await slotTaken();
    const [prepared] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", status: "queued", responsibleUserId: bob,
      contextSnapshot: { issueId: f.issueId, keptSessionContinuation: true, keptSessionPerson: alice, wakeReason: "issue_commented" } }).returning();
    const observed = await claimed(prepared!.id, free);
    console.log("OBS preparation-fresh", JSON.stringify(observed));
    expect(observed).toMatchObject({ status: "failed", errorCode: "lost_box_settle_incomplete", startedAt: null, reachedClaim: false });
  }, 60_000);

  it("the way out: alice's own Retry of the held run releases the hold as her, and exactly one Retry run goes on", async () => {
    const f = await freshFallbackAfterSettle("dispatch_consumed");
    const free = await slotTaken();
    const runs = await retryOfHeld(f, "person");
    const released = await custody(f.ownerId);
    console.log("OBS person-retry", JSON.stringify({ runs: runs.length, released }));
    expect(released).toMatchObject({ state: "abandoned", releasedBy: alice });
    expect(runs).toHaveLength(1);
    await free();
    const after = await db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${(runs[0]!.contextSnapshot as Record<string, unknown>).taskRetryRequestId as string}`);
    expect(after).toHaveLength(1);
    expect(after[0]!.errorCode).not.toBe("lost_box_settle_incomplete");
  }, 60_000);

  it.each(["agent", "system"] as const)("RED: a Retry made by %s does not release the hold; its run is held", async by => {
    const f = await freshFallbackAfterSettle("dispatch_consumed");
    const free = await slotTaken();
    const runs = await retryOfHeld(f, by);
    expect(runs).toHaveLength(1);
    const observed = { custody: (await custody(f.ownerId)).state, run: await claimed(runs[0]!.id, free) };
    console.log(`OBS ${by}-retry`, JSON.stringify(observed));
    expect(observed).toMatchObject({ custody: "dispatch_consumed", run: { status: "failed", errorCode: "lost_box_settle_incomplete", startedAt: null } });
  }, 60_000);
});
