import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { requeueNativePreDispatchInput } from "../services/native-runtime/native-predispatch-input.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";

// Real PostgreSQL, the production heartbeat queue and the production wake-queue
// adapter. Run admission is closed so an admitted run stays queued and is read
// from its row; nothing here stands in for admission or the wait writers.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a Pause hand-back while its stopped run's no-replay hold is in force", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("pause-handback-hold-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A chat whose first message's run a manual Pause cancelled after native
   * resolution, before any provider turn, and whose saved files left a
   * resolved no-replay hold on that run (the order a real deployment recorded). */
  async function seedPausedChat() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = `user-${randomUUID()}`;
    const runId = randomUUID(), wakeId = randomUUID(), firstId = randomUUID(), leaseId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Chat owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paused chat", issuePrefix: `P${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "engineer", status: "paused",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    const sentAt = new Date(Date.now() - 10 * 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Agent chat", status: "in_progress",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active",
      responsibleUserId: userId });
    await db.insert(issueComments).values({ id: firstId, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "First message", createdAt: sentAt });
    const context = { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId: firstId,
      wakeCommentId: firstId, wakeCommentIds: [firstId], conversationSessionGeneration: 0 };
    const stoppedAt = new Date(sentAt.getTime() + 8_000);
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "cancelled", requestedByActorType: "user", requestedByActorId: userId,
      idempotencyKey: `conversation-comment:${firstId}`, requestedAt: sentAt, finishedAt: stoppedAt,
      error: "Cancelled due to agent pause", payload: { issueId, commentId: firstId } });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "cancelled", errorCode: "agent_paused",
      runtimeMode: "native", runtimeModeResolvedAt: new Date(sentAt.getTime() + 7_000), nativeIssueId: issueId,
      wakeupRequestId: wakeId, responsibleUserId: userId, contextSnapshot: context, createdAt: sentAt,
      startedAt: new Date(sentAt.getTime() + 200), finishedAt: stoppedAt,
      // The recorded stop of such a run: the Pause reached it in preparation, before the
      // executor had a startup, so the acknowledgement names no provider handle.
      resultJson: { stopReason: "paused", cancellation: { reason: "Cancelled due to agent pause", source: "control_plane", expected: true,
        initiator: { type: "system" }, recordedAt: stoppedAt.toISOString() },
        startupCancellation: { errorCode: "agent_paused", requestedAt: stoppedAt.toISOString(), beforeNativeSelection: false },
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId, companyId, issueId, scope: "run",
          effects: ["release_run_resources"], reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: false,
          recordedAt: stoppedAt.toISOString(), acknowledgedAt: stoppedAt.toISOString() },
        workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] },
        startupPreparationSettledAt: new Date(stoppedAt.getTime() + 12_000).toISOString() } });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    // Its controller row never claimed it, and its sandbox lease was released and stopped.
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure" });
    const [environment] = await db.insert(environments).values({ name: `env-${runId}`, driver: "sandbox" }).returning();
    const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId,
      environmentId: environment!.id, provider: "sandbox-test", providerLeaseId: `lease-${runId}`, leasePolicy: "reuse_by_environment",
      status: "released", cleanupStatus: "success", releasedAt: new Date(stoppedAt.getTime() + 11_000), metadata: {} }).returning();
    await db.update(environmentLeases).set({ metadata: { remoteExecutionTermination:
      remoteTerminationReceipt(lease!, { providerLeaseId: lease!.providerLeaseId, state: "stopped" }) } }).where(eq(environmentLeases.id, leaseId));
    return { companyId, agentId, issueId, userId, runId, firstId, stoppedAt, leaseId };
  }
  type Chat = Awaited<ReturnType<typeof seedPausedChat>>;

  /** The resolved no-replay hold on the stopped run, after its files were saved
   * (copyback) and recovery completed: the recorded action and its workspace
   * operations, field for field. */
  async function recordSavedNoReplayHold(f: Chat, options: { saved?: boolean } = {}) {
    const now = new Date(f.stoppedAt.getTime() + 600);
    const [action] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId,
      kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${f.runId}`,
      status: "resolved", outcome: "blocked", ownerType: "system", resolvedAt: now, createdAt: now, updatedAt: now, attemptCount: 1,
      nextAction: "Press Retry to continue from the last saved version in a new workspace.", evidence: { runId: f.runId,
        originalFailureCode: "agent_paused", workspaceRestoreFailure: "restore_failed", continuationDelivery: "invalidated",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [f.leaseId] },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId: f.runId, replay: "blocked", actionOutcome: "unknown",
          recordedAt: now.toISOString() } } }).returning();
    if (options.saved !== false) await saveFiles(f, action!);
    return action!;
  }

  /** Recovery saved the files back into the task workspace and completed. */
  async function saveFiles(f: Chat, action: typeof issueRecoveryActions.$inferSelect) {
    const now = new Date();
    const [copyback] = await db.insert(workspaceOperations).values({ companyId: f.companyId, issueId: f.issueId,
      heartbeatRunId: f.runId, phase: "workspace_recovery", status: "succeeded", finishedAt: now,
      metadata: { recoveryActionId: action.id, leaseId: f.leaseId, storage: "remote_workspace", generation: 1 } }).returning();
    await db.insert(workspaceOperations).values({ companyId: f.companyId, issueId: f.issueId, heartbeatRunId: f.runId,
      phase: "workspace_finalize", status: "succeeded", finishedAt: now,
      metadata: { owningService: "workspace_recovery", preservationOperationIds: [copyback!.id] } });
    await db.update(issueRecoveryActions).set({ evidence: { ...action.evidence,
      systemRecovery: { schema: "paperclip.system-recovery.v1", policyVersion: 1, capturePolicyVersion: 3, phase: "reconcile_effects",
        state: "complete", sourceRunId: f.runId, generationId: randomUUID(), attemptId: randomUUID(), attempts: 1, retriesUsed: 0,
        revision: 4, failure: null, preservationOperationIds: [copyback!.id] },
      workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: f.runId, status: "recovered", stage: "saving_receipts",
        attempt: 1, attemptLimit: 6, retryable: true, requestIds: [] } } }).where(eq(issueRecoveryActions.id, action.id));
  }

  const handBack = async (f: Chat) => (await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${f.runId}`))))[0];
  const runsAfterStop = (f: Chat) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    sql`${heartbeatRuns.id} <> ${f.runId}`)).orderBy(asc(heartbeatRuns.createdAt));
  const resume = async (f: Chat) => {
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
  };

  it("the Resume sends the stopped run's own first message once its files are saved", async () => {
    const f = await seedPausedChat();
    // The Pause's release hook saves the run's unsent input for the Resume.
    await requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });
    const saved = await handBack(f);
    expect(saved?.payload?.executionWait).toMatchObject({ reason: "agent.not_invokable", trigger: "pause_lifted",
      savedAtPauseStop: true, status: "paused" });
    expect(saved?.requestedAt.getTime()).toBeLessThan(f.stoppedAt.getTime());
    await recordSavedNoReplayHold(f);
    // The Pause landed before any Runner: once the files are saved, nothing ran
    // whose outcome is unknown, so the hold does not refuse the hand-back.
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();

    await resume(f);
    const after = await handBack(f);
    console.info("pause hand-back after Resume", JSON.stringify({ status: after?.status, runId: after?.runId,
      executionWait: after?.payload?.executionWait }));
    const runs = await runsAfterStop(f);
    console.info("runs after Resume", JSON.stringify(runs.map(run => ({ id: run.id, status: run.status,
      wakeCommentIds: run.contextSnapshot?.wakeCommentIds }))));
    expect(runs.filter(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(f.firstId)),
      "the Resume must give the stopped run's first message exactly one run").toHaveLength(1);
    expect(after?.status).not.toBe("deferred_issue_execution");
  }, 60_000);

  // Why the hold had to change: keeping the Pause's claim alone does not send the
  // hand-back while a hold that still means an unknown outcome stands. Each tick
  // refuses it the same way, without a run and without a new activity row.
  it("keeps the hand-back waiting, with its Pause claim, while a Runner had started and the stop has no proof", async () => {
    const f = await seedPausedChat();
    await requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });
    const action = await recordSavedNoReplayHold(f);
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 10,
      eventType: "native.process_start_requested", stream: "system", level: "info", message: "runner start requested" });
    expect((await getExecutionBlocker(db, f.companyId, f.issueId))?.recoveryActionId).toBe(action.id);
    const { reason: _reason, message: _message, ...marks } = (await handBack(f))!.payload!.executionWait as Record<string, unknown>;
    await resume(f);
    for (let tick = 1; tick < 5; tick += 1) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(await runsAfterStop(f)).toEqual([]);
    // The refusal rewrote the wait as a merge would: every Pause mark is kept.
    expect((await handBack(f))?.payload?.executionWait).toEqual({ ...marks, reason: "message_predates_stop",
      message: expect.any(String), recoveryActionId: action.id });
    const waits = await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.execution_waiting")));
    console.info("activity rows after 5 ticks", JSON.stringify(waits.map(row => row.details)));
    expect(waits).toHaveLength(1);
  }, 60_000);

  it("a later Pause keeps a hand-back that the Resume could not send yet", async () => {
    const f = await seedPausedChat();
    await requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });
    await recordSavedNoReplayHold(f);
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 10,
      eventType: "native.process_start_requested", stream: "system", level: "info", message: "runner start requested" });
    await resume(f);
    expect((await handBack(f))?.payload?.executionWait).toMatchObject({ reason: "message_predates_stop" });
    // The person pauses the agent again: the Pause's stop keeps what a Pause saved.
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    await heartbeat.agentInvocationStopBlocker([f.agentId], "Agent lifecycle stop requested", { preservePauseDeferred: true });
    expect(await handBack(f)).toMatchObject({ status: "deferred_issue_execution", runId: null,
      payload: { executionWait: { trigger: "pause_lifted", savedAtPauseStop: true } } });
  }, 60_000);

  it("a Resume before the files are saved sends the hand-back once they are", async () => {
    const f = await seedPausedChat();
    await requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });
    const action = await recordSavedNoReplayHold(f, { saved: false });
    expect((await getExecutionBlocker(db, f.companyId, f.issueId))?.recoveryActionId).toBe(action.id);
    await resume(f);
    const refused = await handBack(f);
    console.info("window: hand-back after the early Resume", JSON.stringify(refused?.payload?.executionWait));
    // Refused while the hold stands, it keeps the Pause's claim on it.
    expect(refused?.payload?.executionWait).toMatchObject({ reason: "message_predates_stop", trigger: "pause_lifted",
      savedAtPauseStop: true, status: "paused" });
    expect(await runsAfterStop(f)).toEqual([]);
    await saveFiles(f, (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action.id)))[0]!);
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    // Later worker ticks (the 30 s passes see the receipt as idle).
    await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) }).where(eq(agentWakeupRequests.id, refused!.id));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const runs = await runsAfterStop(f);
    console.info("window: runs after the save", JSON.stringify(runs.map(run => ({ id: run.id, wakeCommentIds: run.contextSnapshot?.wakeCommentIds }))),
      "hand-back", JSON.stringify((await handBack(f))?.payload?.executionWait));
    expect(runs.filter(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(f.firstId))).toHaveLength(1);
  }, 60_000);

  it("control: without the hold, the same Resume gives the hand-back its run", async () => {
    const f = await seedPausedChat();
    await requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    await resume(f);
    const runs = await runsAfterStop(f);
    console.info("control runs after Resume", JSON.stringify(runs.map(run => ({ id: run.id, status: run.status,
      wakeCommentIds: run.contextSnapshot?.wakeCommentIds }))));
    expect(runs.some(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(f.firstId))).toBe(true);
  }, 60_000);
});
