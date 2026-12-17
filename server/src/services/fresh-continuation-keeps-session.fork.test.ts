// test-budget:allow-standalone-db: fork-only real-Postgres case kept out of the upstream fresh-continuation suites so upstream syncs merge cleanly
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions, agentWakeupRequests, agents, authUsers, environmentLeases, heartbeatRunEvents, chatConversations, chatEndpoints, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations, toolApplications, toolConnections,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "./execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "./fresh-continuation-fallback.js";
import { heartbeatService } from "./heartbeat.js";
import { withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { ensureFreshContinuation } from "./fresh-continuation-fallback.js";
import { continuationKeepsSession, retryKeepsSession } from "./native-runtime/retry-keeps-session.js";
import { requestTaskRetry } from "./task-retry.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { freshSessionRetryContext } from "./native-runtime/fresh-session-retry-context.js";
import { mergeCoalescedContextSnapshot } from "./heartbeat/run-preparation.js";
// The context key a kept-session continuation carries (one resume per failed chain).
const KEPT_SESSION_CONTINUATION_KEY = "keptSessionContinuation";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * A transient failure must not cost the agent its completed turns. The system's continuation of a failed Pi run keeps the task's session under exactly
 * the rule a person's Retry of the same run does (retryKeepsSession), once per chain. Real Postgres, the real fallback and delivery, no stand-ins.
 */
suite("the fresh-continuation fallback keeps the task's Pi session after a transient failure", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-continuation-keeps-session-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "KSC", requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: {},
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, agent_task_sessions, chat_conversations, issue_approvals, approvals,
      issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases, execution_workspaces, heartbeat_runs, issues cascade`);
  });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A Pi run that ended on a transient failure, the way staging leaves it, with its own sealed checkpoint and the task's saved session pointing at it. */
  async function failedPiRun(options: { driverKind?: string | null; errorCode?: string; context?: Record<string, unknown>; resultJson?: Record<string, unknown>;
    pointer?: boolean; lease?: "stopped" | "live"; retryable?: boolean; chain?: boolean; lagging?: boolean; middle?: { status: string; errorCode: string; error?: string; resultJson?: Record<string, unknown> }; fillers?: number; pointerOnSource?: boolean; finalization?: { failureCode: string; failureDetail?: Record<string, unknown> }; subMs?: boolean; sameMsFillers?: number; sourceProgress?: boolean; tie?: boolean; terminalBlocker?: boolean } = {}) {
    const issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    const errorCode = options.errorCode ?? "native_session_interrupted";
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", status: "blocked", assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId, nativeIssueId: issueId, runtimeMode: "native",
      driverKind: options.driverKind === undefined ? "pi_rpc" : options.driverKind, nativeSessionId: sessionId,
      status: "failed", errorCode, error: "runner_ingress_auth_failed: Runner ingress did not complete PRP authentication",
      startedAt: new Date(finishedAt.getTime() - 10 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 11 * 60_000), responsibleUserId: userId,
      nativePhase: options.retryable ? "retryable_failure" : "terminal_failure", contextSnapshot: { issueId, wakeReason: "issue_assigned", ...(options.chain && !options.sourceProgress ? { keptSessionContinuation: true } : {}), ...options.context },
      ...(options.resultJson ? { resultJson: options.resultJson } : {}),
      runnerProfileJson: { sessionCheckpoint: { sessionId, driverKind: "pi_rpc", providerSessionId: "provider-session", identity: { companyId, issueId, runId, agentId, sessionId } } } });
    await db.insert(nativeRunFinalizations).values(options.retryable
      // The original shape: a same-run resume is scheduled (retryable_failure, due) and nothing claimed it.
      ? { runId, companyId, issueId, phase: "retryable_failure", attempt: 1, recoveryState: "resuming_session", nextAttemptAt: new Date(Date.now() - 120_000),
        failureCode: "native_session_interrupted", failureDetail: { replacementDenied: "operator_reconciled", recoveryMode: "exact_checkpoint_resume", recoverable: true, providerSessionEstablished: true, checkpointExists: true }, leaseOwner: null }
      : { runId, companyId, issueId, phase: "terminal_failure", recoveryState: "blocked", failureCode: options.finalization?.failureCode ?? "native_continuation_requires_reconciliation",
        ...(options.finalization?.failureDetail ? { failureDetail: options.finalization.failureDetail } : {}), leaseOwner: null });
    if (options.lease) {
      const lease = { companyId, id: randomUUID(), issueId, heartbeatRunId: runId, provider: "boat", providerLeaseId: randomUUID() };
      await db.insert(environmentLeases).values({ ...lease, status: "active", ...(options.lease === "stopped"
        ? { metadata: { remoteExecutionTermination: { ...remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" })!, confirmedAt: new Date(Date.now() - 30_000).toISOString() } } } : {}) });
    }
    // The source took at least one turn (the completed turns the keep protects), except in a chain where it is the no-work follow-up.
    if (!options.chain || options.sourceProgress) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, eventType: "turn.completed", seq: 1 });
    let pointerRunId = runId;
    if (options.lagging) {
      // The original shape: A settled the earlier turns; the follow-up B resumed the session, took its own checkpoint and failed with a scheduled same-run resume.
      // That return path never writes the failure record, so the saved pointer still names A.
      const earlier = randomUUID();
      await db.insert(heartbeatRuns).values({ id: earlier, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "succeeded", driverKind: "pi_rpc",
        nativeSessionId: sessionId, createdAt: new Date(finishedAt.getTime() - 31 * 60_000), startedAt: new Date(finishedAt.getTime() - 30 * 60_000),
        finishedAt: new Date(finishedAt.getTime() - 20 * 60_000), contextSnapshot: { issueId },
        runnerProfileJson: { sessionCheckpoint: { sessionId, identity: { companyId, agentId, issueId, runId: earlier, sessionId } } } });
      pointerRunId = earlier;
    }
    if (options.chain) {
      // A real chain: A settled the earlier turns; a later attempt was cancelled before any work (workspace busy); the failed run took no turn and carries a
      // checkpoint Paperclip rebound to it; the saved pointer still names A.
      const earlier = randomUUID();
      // A tie at the source's own timestamp needs the run to sort BEFORE it by id (uuid order is the lowercase hex order).
      let cancelled = randomUUID();
      if (options.tie) while (cancelled >= runId) cancelled = randomUUID();
      const checkpoint = (id: string) => ({ sessionCheckpoint: { backendKind: "pi_rpc", driverKind: "pi_rpc", sessionId, providerSessionId: "provider-session", cursor: null,
        identity: { companyId, agentId, issueId, runId: id, sessionId } } });
      await db.insert(heartbeatRuns).values({ id: earlier, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "succeeded", driverKind: "pi_rpc",
        nativeSessionId: sessionId, createdAt: new Date(finishedAt.getTime() - 31 * 60_000), startedAt: new Date(finishedAt.getTime() - 30 * 60_000),
        finishedAt: new Date(finishedAt.getTime() - 20 * 60_000), contextSnapshot: { issueId }, runnerProfileJson: checkpoint(earlier) });
      // A run the provider ended terminally (no turn event, no session after: Paperclip's selection still treats it as an unresumable barrier) between the settled
      // run and the harmless attempts.
      if (options.terminalBlocker) await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "failed",
        driverKind: "pi_rpc", nativeSessionId: sessionId, errorCode: "native_provider_terminal_failed", createdAt: new Date(finishedAt.getTime() - 30 * 60_000),
        finishedAt: new Date(finishedAt.getTime() - 30 * 60_000), contextSnapshot: { issueId }, runnerProfileJson: checkpoint(randomUUID()) });
      // Many harmless no-work attempts earlier in the interval: the veto must be found over the WHOLE interval, not in the first window.
      if (options.fillers) await db.insert(heartbeatRuns).values(Array.from({ length: options.fillers }, (_, index) => ({ companyId, agentId, issueId, nativeIssueId: issueId,
        runtimeMode: "native" as const, status: "cancelled", driverKind: "pi_rpc", nativeSessionId: sessionId, errorCode: "workspace_busy",
        createdAt: new Date(finishedAt.getTime() - 29 * 60_000 + index * 1_000), finishedAt: new Date(finishedAt.getTime() - 29 * 60_000 + index * 1_000),
        contextSnapshot: { issueId }, runnerProfileJson: checkpoint(randomUUID()) })));
      await db.insert(heartbeatRuns).values({ id: cancelled, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: options.middle?.status ?? "cancelled", driverKind: "pi_rpc",
        nativeSessionId: sessionId, errorCode: options.middle?.errorCode ?? "workspace_busy", ...(options.middle?.error ? { error: options.middle.error } : {}),
        ...(options.middle?.resultJson ? { resultJson: options.middle.resultJson } : {}), createdAt: new Date(finishedAt.getTime() - 15 * 60_000), finishedAt: new Date(finishedAt.getTime() - 14 * 60_000),
        contextSnapshot: { issueId }, runnerProfileJson: checkpoint(cancelled) });
      await db.update(heartbeatRuns).set({ runnerProfileJson: checkpoint(runId) }).where(eq(heartbeatRuns.id, runId));
      pointerRunId = options.pointerOnSource ? runId : earlier;
      const at = (id: string, micro: string) => db.execute(sql`update heartbeat_runs set created_at = date_trunc('second', ${new Date(finishedAt.getTime() - 11 * 60_000).toISOString()}::timestamptz) + ${micro}::interval where id = ${id}::uuid`);
      if (options.tie) await db.execute(sql`update heartbeat_runs set created_at = (select hr.created_at from heartbeat_runs hr where hr.id = ${runId}::uuid) where id = ${cancelled}::uuid`);
      if (options.subMs) {
        // Microsecond stamps inside ONE millisecond: a refusal at .123100 sits before the source at .123900 (a JS Date sees both as .123).
        await db.execute(sql`update heartbeat_runs set created_at = date_trunc('second', ${new Date(finishedAt.getTime() - 40 * 60_000).toISOString()}::timestamptz) where id = ${earlier}::uuid`);
        await at(cancelled, '123100 microseconds');
        await at(runId, '123900 microseconds');
      }
      if (options.sameMsFillers) {
        const ids = (await db.insert(heartbeatRuns).values(Array.from({ length: options.sameMsFillers }, () => ({ companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: 'native' as const,
          status: 'cancelled', driverKind: 'pi_rpc', nativeSessionId: sessionId, errorCode: 'workspace_busy', finishedAt: new Date(), contextSnapshot: { issueId },
          runnerProfileJson: checkpoint(randomUUID()) }))).returning({ id: heartbeatRuns.id })).map(row => row.id);
        for (const [index, id] of ids.entries()) await db.execute(sql`update heartbeat_runs set created_at = date_trunc('second', ${new Date(finishedAt.getTime() - 11 * 60_000).toISOString()}::timestamptz) + interval '100000 microseconds' + ${String(index)}::int * interval '1 microsecond' where id = ${id}::uuid`);
        await at(cancelled, '100900 microseconds');
        await at(runId, '100999 microseconds');
      }
    }
    if (options.pointer !== false)
      await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId, sessionParamsJson: { sessionId }, lastRunId: pointerRunId });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: agentId,
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${runId}`,
      nextAction: "Inspect the original failure and reconcile the previous execution before continuing. Automatic recovery cannot start another incident.",
      maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: errorCode, nativeFailureBlock: { runId, statusVersion: 4 } } });
    return { issueId, runId, sessionId };
  }

  /** The fallback settles the held run into one continuation and delivers it; the successor's context is what session preparation reads. */
  async function continuationOf(f: { issueId: string; runId: string }) {
    await settleUnrecoverableExecutions(db);
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const next = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    expect(next).toHaveLength(1);
    return next[0]!.contextSnapshot as Record<string, unknown>;
  }

  it("keeps the session: the continuation of a failed Pi run does not ask for a fresh one, and is stamped as the chain's one kept resume", async () => {
    const context = await continuationOf(await failedPiRun());
    expect(context).toMatchObject({ wakeReason: "issue_recovery_action_restored", source: "execution.reconciled", [KEPT_SESSION_CONTINUATION_KEY]: true });
    expect(context.forceFreshSession).toBeUndefined();
  }, 60_000);

  // A real case (a recovery wake after workspace-busy attempts): the run in between did no provider work and must not block the keep.
  it("keeps the session through a no-work cancelled attempt between the settled run and the failed follow-up", async () => {
    const context = await continuationOf(await failedPiRun({ chain: true, errorCode: "native_continuation_requires_reconciliation" }));
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBe(true);
    expect(context.forceFreshSession).toBeUndefined();
  }, 60_000);

  it("keeps the session when the saved pointer LAGS a retryable failure (A settled, B resumed the session and failed)", async () => {
    const context = await continuationAfterUnclaimedResume(await failedPiRun({ retryable: true, lagging: true, errorCode: "native_session_interrupted" }));
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBe(true);
    expect(context.forceFreshSession).toBeUndefined();
  }, 60_000);

  it("a typed admission refusal is never kept", async () => {
    const refused = await failedPiRun({ errorCode: "runner_task_admission_rejected" });
    expect(await continuationKeepsSession(db, { companyId, issueId: refused.issueId, agentId, sourceRunId: refused.runId })).toBe(false);
  }, 60_000);

  it("a successor never inherits its predecessor's kept-session stamp", () => {
    expect(freshSessionRetryContext({ issueId: "i", keptSessionContinuation: true, forceFreshSession: true }).keptSessionContinuation).toBeUndefined();
  });

  /** The scheduled same-run resume was never claimed: the fallback records the continuation (ensureFreshContinuation) and the reconciliation delivers it. */
  async function continuationAfterUnclaimedResume(f: { issueId: string; runId: string }) {
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued", delivery: "recorded" });
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const next = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    expect(next).toHaveLength(1);
    return next[0]!.contextSnapshot as Record<string, unknown>;
  }

  // An unstarted refusal in between is skipped by session selection like a workspace-busy cancellation, but it refused this session.
  it.each(["runner_task_admission_rejected", "native_checkpoint_resume_refused", "native_event_replay_conflict", "native_provider_startup_rejected"])("a no-work run between that carries %s vetoes the keep", async errorCode => {
    const context = await continuationOf(await failedPiRun({ chain: true, errorCode: "native_continuation_requires_reconciliation", middle: { status: "failed", errorCode } }));
    expect(context.forceFreshSession).toBe(true);
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBeUndefined();
  }, 60_000);

  // The source's own vetoes apply to every run in between: a refused Pi startup model, a missing retained sandbox binding.
  it.each([
    ["the Pi startup model rejection", { status: "failed", errorCode: "native_provider_model_rejected", resultJson: { providerFailure: { schema: "paperclip.provider-failure.v1",
      provider: "pi_rpc", phase: "startup", category: "model_unavailable", retryability: "requires_action", message: "pi_model_not_in_catalog" } } }],
    ["the retained sandbox binding refusal", { status: "failed", errorCode: "native_continuation_requires_reconciliation",
      error: "native_controller_recovery_missing_evidence:retained_sandbox_binding" }],
  ] as const)("a no-work run between that ended with %s vetoes the keep", async (_name, middle) => {
    const context = await continuationOf(await failedPiRun({ chain: true, errorCode: "native_session_interrupted", middle: middle as never }));
    expect(context.forceFreshSession).toBe(true);
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBeUndefined();
  }, 60_000);

  // The fast path must not skip the scan: a no-work follow-up that is itself the session's barrier has an unproven ancestry when the selector's bounded window is
  // exhausted before the settled run (a refusal hides behind many harmless attempts); the pointer on the follow-up must not make it keep.
  it.each([30, 140])("declines the keep when the pointer names the no-work follow-up and the selector's window is exhausted (%i harmless attempts, then a refusal)", async fillers => {
    const context = await continuationOf(await failedPiRun({ chain: true, pointerOnSource: true, fillers, errorCode: "native_continuation_requires_reconciliation",
      middle: { status: "failed", errorCode: "native_provider_startup_rejected" } }));
    expect(context.forceFreshSession).toBe(true);
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBeUndefined();
  }, 120_000);

  // The selector's window (32 runs) is used up by harmless attempts: the keep must resolve the checkpoint's owner BEYOND it, not forget a healthy session.
  it.each([30, 140])("keeps the session when %i harmless no-work attempts fill the selector's window and nothing refused (pointer on the follow-up)", async fillers => {
    const context = await continuationOf(await failedPiRun({ chain: true, pointerOnSource: true, fillers, errorCode: "native_continuation_requires_reconciliation" }));
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBe(true);
    expect(context.forceFreshSession).toBeUndefined();
  }, 120_000);

  // A lost box mid-turn ends the run terminal (native_provider_terminal_failed). POSITIVE evidence that the BOX was lost (the notification transport broke, the executor's
  // exact-resume verdict, the run's lease carries Paperclip's bound stop receipt, a Pi provider session, no failed run terminal; nativeRunLostItsBox) lets the successor keep the session. The same code without that evidence is a
  // provider-side end and stays a barrier (the coordinator's recoveryMode alone is not evidence).
  const lostBox = { failureCode: "native_provider_terminal_failed", failureDetail: { replacementDenied: "operator_reconciled", originalFailureCode: "notification_transport_failed", recoveryMode: "exact_checkpoint_resume", recoverable: false, providerSessionEstablished: true, checkpointExists: true } };
  it("keeps the session after a terminal failure that lost its box", async () => {
    const context = await continuationOf(await failedPiRun({ errorCode: "native_provider_terminal_failed", lease: "stopped", finalization: lostBox }));
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBe(true);
    expect(context.forceFreshSession).toBeUndefined();
  }, 60_000);
  // Hop 2 of this chain (the continuation of a continuation that failed before any provider work) is covered through the real builder in
  // native-runtime/native-session-keep-through-builder.fork.test.ts: hop 1's checkpoint there is the builder's own output, not installed by hand.

  // A person's SAVED message (a deferred wake) promoted by the fallback keeps the session only for the person the failed run was responsible to. Through the real fallback.
  it.each([
    { who: "the same person", actor: "same", kept: true },
    { who: "another person", actor: "other", kept: false },
  ])("a saved message from $who: the promoted wake keeps the session only for the held run's own person", async ({ actor, kept }) => {
    const f = await failedPiRun();
    const author = actor === "same" ? userId : "another-person";
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId, issueId: f.issueId, authorType: "user", authorUserId: author, body: "Please continue", createdAt: new Date() });
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: author,
      status: "deferred_issue_execution", payload: withQueuedCommentIdsInWakePayload({ issueId: f.issueId, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_commented" } }, [commentId]) });
    await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.requestedByActorId, author)));
    const context = ((wake!.payload as Record<string, unknown>)._paperclipWakeContext ?? {}) as Record<string, unknown>;
    expect(context[KEPT_SESSION_CONTINUATION_KEY] === true).toBe(kept);
    expect(context.forceFreshSession === true).toBe(!kept);
  }, 60_000);

  // The RESTORED wake of a sealed system cancel (the owner's Restore) keeps the session through the restore rule; a person's Stop on the same run, and another person's
  // owed message, do not. Real settlement and delivery; the run is the held run of one person.
  async function sealedSystemCancel(options: { stop?: boolean } = {}) {
    const f = await failedPiRun({ resultJson: undefined });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const checkpoint = (run!.runnerProfileJson as { sessionCheckpoint: Record<string, unknown> }).sessionCheckpoint;
    await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", error: "Native session cancelled",
      resultJson: { cancellation: { source: "unknown", expected: false, initiator: { type: "system" }, reason: "Execution stopped without a recorded cancellation request: Native session cancelled", recordedAt: new Date().toISOString() },
        ...(options.stop ? { personStop: { requestedAt: new Date().toISOString(), userId } } : {}) },
      runnerProfileJson: { sessionCheckpoint: { ...checkpoint, terminal: { runTerminalState: "cancelled", turnTerminalState: "cancelled", reportedWorkDisposition: "needs_review" }, activeTurnId: null } } })
      .where(eq(heartbeatRuns.id, f.runId));
    await db.update(nativeRunFinalizations).set({ phase: "committed", failureCode: null, failureDetail: null }).where(eq(nativeRunFinalizations.runId, f.runId));
    return f;
  }
  // The owner's Restore of that held run: the resolved action with a pending continuation delivery (what deliverReconciledExecutions picks up).
  async function restoredWakeOf(f: { issueId: string; runId: string }) {
    // The run's own hold is what the owner's Restore resolves.
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", returnOwnerAgentId: agentId, resolvedAt: new Date(),
      evidence: { ...hold!.evidence, executionReconciliation: { runId: f.runId, providerStopped: true, actionOutcome: "not_performed", outcomeEvidence: "The run's turn was sealed and nothing is running." },
        continuationDelivery: "pending" } }).where(eq(issueRecoveryActions.id, hold!.id));
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const next = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    expect(next).toHaveLength(1);
    return next[0]!.contextSnapshot as Record<string, unknown>;
  }
  it.each([
    { shape: "a sealed system cancel", stop: false, kept: true },
    { shape: "the same run after a person's Stop", stop: true, kept: false },
  ])("the restored wake of $shape: the continuation keeps the session only without Stop evidence", async ({ stop, kept }) => {
    const context = await restoredWakeOf(await sealedSystemCancel({ stop }));
    expect(context[KEPT_SESSION_CONTINUATION_KEY] === true).toBe(kept);
    expect(context.forceFreshSession === true).toBe(!kept);
  }, 60_000);

  // Every lookup of a run is scoped by company: a run of ANOTHER company with the same session and task id strings inside the interval does not count.
  it("a refusal recorded by another company with the same session and task ids does not count", async () => {
    const f = await failedPiRun({ chain: true, errorCode: "native_continuation_requires_reconciliation" });
    const otherCompany = randomUUID(), otherAgent = randomUUID();
    await db.insert(companies).values({ id: otherCompany, name: "Other", issuePrefix: `O${otherCompany.replaceAll("-", "").slice(0, 8)}` });
    await db.insert(agents).values({ id: otherAgent, companyId: otherCompany, name: "Other agent" });
    await db.insert(heartbeatRuns).values({ companyId: otherCompany, agentId: otherAgent, issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native", status: "failed", driverKind: "pi_rpc",
      nativeSessionId: f.sessionId, errorCode: "native_checkpoint_resume_refused", createdAt: new Date(Date.now() - 80 * 60_000), contextSnapshot: {}, runnerProfileJson: {} });
    expect(await continuationKeepsSession(db, { companyId, issueId: f.issueId, agentId, sourceRunId: f.runId })).toBe(true);
  }, 60_000);

  it("starts a new session after a terminal failure whose provider reported the session ended, even with a stop receipt", async () => {
    const context = await continuationOf(await failedPiRun({ errorCode: "native_provider_terminal_failed", lease: "stopped", finalization: { ...lostBox, failureDetail: { ...lostBox.failureDetail, originalFailureCode: "provider_exited" } } }));
    expect(context.forceFreshSession).toBe(true);
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBeUndefined();
  }, 60_000);

  // Paperclip's own barrier list: a provider-terminal run between the settled run and many harmless attempts ends the session's use, beyond the window too.
  it.each([3, 40])("starts a new session when a provider-terminal run lies behind %i harmless no-work attempts", async fillers => {
    const context = await continuationOf(await failedPiRun({ chain: true, pointerOnSource: true, fillers, terminalBlocker: true, errorCode: "native_continuation_requires_reconciliation" }));
    expect(context.forceFreshSession).toBe(true);
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBeUndefined();
  }, 120_000);

  // Equal timestamps at the END of the interval: a refusal with exactly the source's created_at and a lower id is inside the interval, as in the selector's order.
  it("a refusal tied with the source's timestamp (lower id) is inside the interval", async () => {
    const f = await failedPiRun({ chain: true, tie: true, errorCode: "native_continuation_requires_reconciliation",
      middle: { status: "failed", errorCode: "native_checkpoint_resume_refused" } });
    expect(await continuationKeepsSession(db, { companyId, issueId: f.issueId, agentId, sourceRunId: f.runId })).toBe(false);
  }, 60_000);

  // The fallback's own "something already follows this run" test: an earlier run inside the SAME millisecond is not a successor (it compared a database timestamp
  // with a millisecond Date, saw the earlier row as newer, and a stuck task followed).
  it("an earlier attempt in the source's own millisecond is not a successor", async () => {
    const f = await failedPiRun({ chain: true, subMs: true, errorCode: "native_continuation_requires_reconciliation", middle: { status: "cancelled", errorCode: "workspace_busy" } });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued" });
  }, 60_000);

  // Timestamps keep microseconds in the database; a millisecond Date would put a refusal at .123100 outside an interval that ends at a source stamped .123900.
  it("a refusal and the source inside ONE millisecond are ordered at the database's precision", async () => {
    // Straight at the rule: the fallback's own eligibility reads run times at millisecond precision, which would make this fixture's outcome depend on random ids.
    const f = await failedPiRun({ chain: true, subMs: true, errorCode: "native_continuation_requires_reconciliation",
      middle: { status: "failed", errorCode: "native_checkpoint_resume_refused" } });
    expect(await continuationKeepsSession(db, { companyId, issueId: f.issueId, agentId, sourceRunId: f.runId })).toBe(false);
  }, 60_000);

  it("keeps the session through more than one page of harmless attempts that share one millisecond", async () => {
    // The source took a turn itself (a resumed follow-up that failed), the pointer lags on the settled run: the whole interval is scanned.
    const f = await failedPiRun({ chain: true, sourceProgress: true, sameMsFillers: 150, errorCode: "native_continuation_requires_reconciliation" });
    expect(await continuationKeepsSession(db, { companyId, issueId: f.issueId, agentId, sourceRunId: f.runId })).toBe(true);
  }, 120_000);

  it("finds a refusal at the END of a long interval of harmless no-work attempts (more than one page)", async () => {
    const context = await continuationOf(await failedPiRun({ chain: true, errorCode: "native_continuation_requires_reconciliation", fillers: 140,
      middle: { status: "failed", errorCode: "native_checkpoint_resume_refused" } }));
    expect(context.forceFreshSession).toBe(true);
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBeUndefined();
  }, 120_000);

  // A run whose context carries both the stamp and a fresh request (what the startup requeue, scheduled retries and saved-input promotion produce) did not
  // resume: its failure can still be resumed once.
  it("a stamped-but-fresh source has not spent the chain's one resume", async () => {
    const context = await continuationOf(await failedPiRun({ context: { [KEPT_SESSION_CONTINUATION_KEY]: true, forceFreshSession: true } }));
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBe(true);
    expect(context.forceFreshSession).toBeUndefined();
  }, 60_000);

  it("keeps the session for the original shape: a failed run whose scheduled same-run resume was never claimed (retryable_failure)", async () => {
    const context = await continuationAfterUnclaimedResume(await failedPiRun({ retryable: true, errorCode: "native_session_interrupted" }));
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBe(true);
    expect(context.forceFreshSession).toBeUndefined();
  }, 60_000);

  describe.each([
    ["a continuation of a kept-session continuation (one resume per failed chain)", { context: { [KEPT_SESSION_CONTINUATION_KEY]: true } }],
    ["a run that is not a Pi run", { driverKind: "codex" }],
    ["a session its own failure says can never be loaded again", { errorCode: "native_provider_state_incompatible" }],
    ["a session whose exact resume was already refused", { resultJson: { nativeExactResumeRefusal: { code: "native_resume_requirement_unmet" } } }],
    ["a task whose saved session pointer is not this run's session", { pointer: false }],
  ] as const)("stays a fresh session for %s", (_name, options) => {
    it("asks for a fresh session, as before", async () => {
      const context = await continuationOf(await failedPiRun(options as Parameters<typeof failedPiRun>[0]));
      expect(context.forceFreshSession).toBe(true);
      expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBeUndefined();
    }, 60_000);
  });

  it("stays a fresh session for a task bound to an external chat endpoint (a Board continuation never runs with the requester's authority)", async () => {
    const f = await failedPiRun();
    const applicationId = randomUUID(), connectionId = randomUUID(), endpointId = randomUUID();
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: "Slack", type: "chat" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Slack", uid: connectionId, transport: "chat_sdk",
      connectionPurpose: "channel", status: "active", enabled: true });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "slack", publicId: endpointId, assignedAgentId: agentId, status: "active" });
    await db.insert(chatConversations).values({ companyId, endpointId, issueId: f.issueId, externalConversationId: "channel", externalLabel: "#work", state: "active" });
    expect((await continuationOf(f)).forceFreshSession).toBe(true);
  }, 60_000);

  // A person who presses "move forward" on a recorded continuation (offered after a wait) gets the same kept session: the Retry's own stock fresh request does
  // not win over the rule. The Retry is admitted before any delivery, so the run it starts IS the continuation.
  it("a person's move-forward on a pending continuation keeps the session too", async () => {
    const f = await failedPiRun();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued", delivery: "recorded" });
    const retry = await requestTaskRetry({ db, companyId, issueId: f.issueId, actorId: userId, observedRunId: f.runId, idempotencyKey: randomUUID(), retryAction: "move_forward" });
    expect(retry).toMatchObject({ accepted: true });
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const runs = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
      .filter(run => run.id !== f.runId && (run.contextSnapshot as { issueId?: string } | null)?.issueId === f.issueId);
    expect(runs).toHaveLength(1);
    const context = runs[0]!.contextSnapshot as Record<string, unknown>;
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBe(true);
    expect(context.forceFreshSession).not.toBe(true);
  }, 60_000);

  // A Board wake that asks for a fresh session itself is honoured on a kept continuation: only the stock Retry reset is withdrawn.
  it("a Board wake that asks for a fresh session on a pending continuation stays fresh", async () => {
    const f = await failedPiRun();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" })).toMatchObject({ kind: "continued", delivery: "recorded" });
    await heartbeatService(db).wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", requestedByActorType: "user", requestedByActorId: userId,
      payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, taskId: f.issueId, forceFreshSession: true, triggeredBy: "board", actorId: userId } });
    await heartbeatService(db).drainActiveRunExecutions();
    const runs = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
      .filter(run => run.id !== f.runId && (run.contextSnapshot as { issueId?: string } | null)?.issueId === f.issueId);
    expect(runs).toHaveLength(1);
    const asked = runs[0]!.contextSnapshot as Record<string, unknown>;
    expect(asked.forceFreshSession).toBe(true);
    // A run that starts fresh because the caller asked does not spend the chain's one resume: it is not stamped as a kept continuation.
    expect(asked[KEPT_SESSION_CONTINUATION_KEY]).toBeUndefined();
  }, 60_000);

  // The merge of a coalesced wake into a kept continuation (a Board retry of the original failure while the successor is queued): the stock Retry reset is
  // removed from the merged context, a caller-requested fresh session is not.
  it("a coalesced stock Retry never takes the session from a kept continuation; a caller-requested fresh session still does", () => {
    const kept = { issueId: "i", keptSessionContinuation: true };
    expect(mergeCoalescedContextSnapshot(kept, { issueId: "i", forceFreshSession: true, taskRetryRequestId: "r" }).forceFreshSession).toBeUndefined();
    expect(mergeCoalescedContextSnapshot(kept, { issueId: "i", forceFreshSession: true, wakeReason: "retry_failed_run" }).forceFreshSession).toBeUndefined();
    expect(mergeCoalescedContextSnapshot(kept, { issueId: "i", forceFreshSession: true, wakeReason: "manual" }).forceFreshSession).toBe(true);
    expect(mergeCoalescedContextSnapshot({ issueId: "i" }, { issueId: "i", forceFreshSession: true, taskRetryRequestId: "r" }).forceFreshSession).toBe(true);
    expect(mergeCoalescedContextSnapshot(kept, { issueId: "i", forceFreshSession: true, wakeReason: "manual" })[KEPT_SESSION_CONTINUATION_KEY]).toBeUndefined();
  });

  // A typed stale-backup refusal is recorded as a replay conflict; board reconciliation can still deliver such a run, but its session must not be kept.
  it("a session refused as a stale backup (replay conflict) is not nominated for keeping", async () => {
    const refused = await failedPiRun({ errorCode: "native_event_replay_conflict" });
    expect(await continuationKeepsSession(db, { companyId, issueId: refused.issueId, agentId, sourceRunId: refused.runId })).toBe(false);
    const transient = await failedPiRun();
    expect(await continuationKeepsSession(db, { companyId, issueId: transient.issueId, agentId, sourceRunId: transient.runId })).toBe(true);
  }, 60_000);

  // The continuation's exclusions: a reconstruction chain and a typed refusal stay fresh. (A person's or the restart lane's Retry is the release base's own rule, `retryKeepsSession`.)
  it("the continuation honours the reconstruction and typed-refusal exclusions", async () => {
    const reconstruction = await failedPiRun({ context: { workspaceReconstructionActionId: randomUUID() } });
    expect(await continuationKeepsSession(db, { companyId, issueId: reconstruction.issueId, agentId, sourceRunId: reconstruction.runId })).toBe(false);
    const refused = await failedPiRun({ errorCode: "native_checkpoint_resume_refused" });
    expect(await continuationKeepsSession(db, { companyId, issueId: refused.issueId, agentId, sourceRunId: refused.runId })).toBe(false);
    const plain = await failedPiRun();
    expect(await continuationKeepsSession(db, { companyId, issueId: plain.issueId, agentId, sourceRunId: plain.runId })).toBe(true);
  }, 60_000);

  // One resume per failed chain across both paths: a person's plain Retry of a run that is itself a kept-session continuation stays fresh.
  it("a person's Retry of a failed kept-session continuation does not resume the session a second time", async () => {
    const kept = await failedPiRun({ context: { [KEPT_SESSION_CONTINUATION_KEY]: true } });
    expect(await retryKeepsSession(db, { companyId, issueId: kept.issueId, agentId, adapterType: "paperclip_runner", sourceRunId: kept.runId })).toBe(false);
    const plain = await failedPiRun();
    expect(await retryKeepsSession(db, { companyId, issueId: plain.issueId, agentId, adapterType: "paperclip_runner", sourceRunId: plain.runId })).toBe(true);
  }, 60_000);

  it("a workspace reconstruction chain stays fresh (its dispatch requires it)", async () => {
    const context = await continuationOf(await failedPiRun({ context: { workspaceReconstructionActionId: randomUUID() } }));
    expect(context.forceFreshSession).toBe(true);
    expect(context[KEPT_SESSION_CONTINUATION_KEY]).toBeUndefined();
  }, 60_000);
});
