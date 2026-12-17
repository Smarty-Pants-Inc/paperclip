// test-budget:allow-standalone-db: fork-only real-Postgres cases kept out of the upstream suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions, agentWakeupRequests, agents, authUsers, companies, createDb, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "../fresh-continuation-fallback.js";
import { heartbeatService } from "../heartbeat.js";
import { withQueuedCommentIdsInRunContext } from "../../lib/queued-comment-context.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * A lost-box settle that was dispatched and never saved leaves the box possibly half settled: nothing may go on as if it were untouched. The keep path already
 * refuses in the executor; a FRESH fallback must hold too, visibly. Real Postgres, the real recovery restore and the real queued-run claim; no Runner starts.
 */
suite("a fresh fallback holds while the task's lost-box settle is incomplete", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", alice = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-lost-box-fresh-hold-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); alice = randomUUID();
    await db.insert(authUsers).values({ id: alice, name: "Alice", email: `${alice}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "LBH", requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: alice });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: {},
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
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
    return { issueId, owed: owed!.id, run: after!, reachedClaim: reachedClaim.includes(next!.id), wakeStatus: wake?.status ?? null };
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
});
