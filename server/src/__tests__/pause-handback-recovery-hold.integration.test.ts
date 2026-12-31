import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues,
  nativeRunFinalizations, workspaceOperations,
  subscribeDatabaseWork,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { requeueNativePreDispatchInput } from "../services/native-runtime/native-predispatch-input.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { hasVerifiedWorkspaceRepair } from "../services/workspace-recovery-receipt.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { PAUSE_SAVED_RECOVERY_WAIT_MESSAGE, writeDeferredExecutionWait } from "../services/deferred-execution-wait.js";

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
          recordedAt: now.toISOString() },
        // Saved-work recovery is adopted at once and runs until the files are saved.
        systemRecoveryActiveAt: now.getTime(),
        systemRecovery: { ...createSystemRecovery(f.runId), state: "running", attemptId: randomUUID(), attempts: 1, revision: 1,
          capturePolicyVersion: 3 } } }).returning();
    // The fixture is a state the production reader accepts, not one it ignores.
    expect(readSystemRecovery(action!.evidence)).toMatchObject({ state: "running" });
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
      systemRecovery: { ...createSystemRecovery(f.runId), phase: "reconcile_effects", state: "complete", attemptId: randomUUID(),
        attempts: 1, revision: 4, capturePolicyVersion: 3, preservationOperationIds: [copyback!.id] },
      workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: f.runId, status: "recovered", stage: "saving_receipts",
        attempt: 1, attemptLimit: 6, retryable: true, requestIds: [] } } }).where(eq(issueRecoveryActions.id, action.id));
    const [saved] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action.id));
    expect(readSystemRecovery(saved!.evidence)).toMatchObject({ state: "complete" });
  }

  const handBack = async (f: Chat) => (await db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${f.runId}`))))[0];
  const runsAfterStop = (f: Chat) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    sql`${heartbeatRuns.id} <> ${f.runId}`)).orderBy(asc(heartbeatRuns.createdAt));
  /** Worker passes 30 s apart: every saved receipt of the task ages by 120 s (their order
   * kept), so run-control's waits pass and the pause-lifted pass are both due. */
  const agedPass = async (f: Chat) => {
    await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
  };
  /** Signals on the saved-receipt work topic: each one wakes the deferred-receipt worker. */
  const receiptSignals = () => {
    const events: string[] = [];
    const stop = subscribeDatabaseWork(db, DELIVERY_QUEUES.deferredExecutionReceipts, event => { events.push(event); });
    return { events, stop };
  };
  /** "Couldn't answer your message ... press Retry" notices in the chat. */
  const retryNotices = async (f: Chat) => (await db.select().from(issueComments).where(and(
    eq(issueComments.companyId, f.companyId), sql`${issueComments.body} like '%press Retry%'`))).map(comment => comment.body);
  async function checkOffer(f: Chat, offered: boolean) {
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const blocker = await getExecutionBlocker(db, f.companyId, f.issueId);
    const page = await taskInterruptionPresentation(db, issue!);
    expect(blocker).toMatchObject({ workspaceRepairRequired: true, canRetry: offered });
    expect(page).toMatchObject({ observedRunId: f.runId, canRetry: offered, state: offered ? "failed" : "working" });
    const notices = await retryNotices(f);
    expect(notices).toHaveLength(offered ? 1 : 0);
    if (!offered) return;
    expect(notices[0]).toContain("latest files may be missing");
    expect(blocker!.nextAction).toContain("latest files may be missing");
    const click = { db, companyId: f.companyId, issueId: f.issueId, actorId: f.userId, observedRunId: f.runId, idempotencyKey: randomUUID() };
    expect(await requestTaskRetry(click)).toMatchObject({ accepted: true });
    await requestTaskRetry(click);
    await agedPass(f); await agedPass(f);
    expect(await runsAfterStop(f)).toMatchObject([{ status: "queued", contextSnapshot: { wakeCommentIds: [f.firstId] } }]);
  }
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
  // hand-back while a hold that still means an unknown outcome stands. Passes 30 s
  // apart leave it waiting for that hold: no run, and no new activity row per pass.
  it("keeps the hand-back waiting, with its Pause claim, while a Runner had started and the stop has no proof", async () => {
    const f = await seedPausedChat();
    await requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });
    const action = await recordSavedNoReplayHold(f);
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 10,
      eventType: "native.process_start_requested", stream: "system", level: "info", message: "runner start requested" });
    expect((await getExecutionBlocker(db, f.companyId, f.issueId))?.recoveryActionId).toBe(action.id);
    const { reason: _reason, message: _message, ...marks } = (await handBack(f))!.payload!.executionWait as Record<string, unknown>;
    await resume(f);
    // The refusal rewrote the wait as a merge would: every Pause mark is kept.
    expect((await handBack(f))?.payload?.executionWait).toEqual({ ...marks, reason: "message_predates_stop",
      message: PAUSE_SAVED_RECOVERY_WAIT_MESSAGE, recoveryActionId: action.id });
    const waits = async () => (await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.execution_waiting")))).map(row => (row.details as { reason?: string }).reason);
    const signals = receiptSignals();
    await agedPass(f);
    await agedPass(f);
    const settled = await waits(), signalled = signals.events.length;
    // The subscription hears this writer: the refusals so far signalled the worker.
    expect(signalled).toBeGreaterThan(0);
    for (let count = 0; count < 3; count += 1) await agedPass(f);
    signals.stop();
    expect(await runsAfterStop(f)).toEqual([]);
    expect((await handBack(f))?.payload?.executionWait).toMatchObject({ ...marks, recoveryActionId: action.id });
    console.info("activity reasons after 5 aged passes", JSON.stringify(await waits()), "signals", signalled, signals.events.length);
    // No new waiting row and no new worker signal per pass while the hold stands:
    // one retry owner (run-control's dry run), one row per refusal reason.
    expect(await waits()).toEqual(settled);
    expect(settled.length).toBeLessThanOrEqual(2);
    expect(signals.events.length).toBe(signalled);
    await checkOffer(f, true);
  }, 60_000);

  // Only a receipt that keeps the Resume's claim is selected again; any other one is not
  // promised a send. A trigger alone (a message saved while paused) is not that claim.
  it.each(["unmarked", "trigger-only"] as const)
  ("keeps today's text for a message that predates a stop and lacks the Resume's claim (%s)", async shape => {
    const f = await seedPausedChat();
    const before = shape === "unmarked" ? { reason: "execution_recovery", message: "Waiting for execution recovery. Your message is saved." }
      : { status: "paused", reason: "agent.not_invokable", trigger: "pause_lifted", message: "Agent is not invokable in its current state." };
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: f.userId, payload: { issueId: f.issueId, commentId: f.firstId, executionWait: before } }).returning();
    const condition = { recoveryActionId: null, reason: "message_predates_stop",
      message: "This message arrived before the previous run stopped. Send a new message to continue." };
    await writeDeferredExecutionWait(db, { companyId: f.companyId, requestId: wake!.id }, condition, { replace: true });
    const [after] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    expect(after!.payload!.executionWait).toEqual(shape === "unmarked" ? condition
      : { status: "paused", trigger: "pause_lifted", ...condition });
  }, 60_000);

  /** The run's files were saved and the copyback verified (the remote workspace's saved
   * snapshot, its authority and the recovery receipt), as the box recorded for this run. */
  async function verifySavedFiles(f: Chat, actionId: string) {
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId: f.companyId, sourceIssueId: f.issueId,
      mode: "isolated_workspace", strategyType: "remote_sandbox", name: "Chat workspace" }).returning();
    const [copyback] = await db.select().from(workspaceOperations).where(and(eq(workspaceOperations.heartbeatRunId, f.runId),
      eq(workspaceOperations.phase, "workspace_recovery")));
    const sha256 = "a".repeat(64), providerLeaseId = `lease-${f.runId}`;
    const [snapshot] = await db.insert(executionWorkspaceSnapshots).values({ companyId: f.companyId,
      executionWorkspaceId: workspace!.id, sourceOperationId: copyback!.id, sourceRunId: f.runId, generation: 1, epoch: 1,
      status: "committed", sha256 }).returning();
    await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1,
      snapshotId: snapshot!.id, source: { kind: "empty" }, location: null, writerRunId: null, dirty: false } } })
      .where(eq(executionWorkspaces.id, workspace!.id));
    await db.update(workspaceOperations).set({ executionWorkspaceId: workspace!.id, metadata: { recoveryActionId: actionId,
      leaseId: f.leaseId, providerLeaseId, storage: "remote_workspace", generation: 1, epoch: 1, snapshotId: snapshot!.id, sha256 } })
      .where(eq(workspaceOperations.id, copyback!.id));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...run!.runnerProfileJson, remoteWorkspace: {
      schema: "paperclip.remote-workspace-run.v1", workspaceId: workspace!.id, leaseId: f.leaseId, providerLeaseId,
      remoteCwd: "/workspace", epoch: 1, state: "saved", snapshotId: snapshot!.id } } }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(issues).set({ executionWorkspaceId: workspace!.id }).where(eq(issues.id, f.issueId));
  }

  it.each(["manual Pause", "person Stop", "company stop"] as const)("pairs the parked message's Retry advice with the page offer after %s", async cut => {
    const f = await seedPausedChat();
    const { companyId, agentId, issueId, runId, userId } = f;
    const action = await recordSavedNoReplayHold(f);
    await verifySavedFiles(f, action.id);
    // The turn had begun. Its files are back, but the unknown effects still prevent automatic replay.
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    await breakProof(f, "dispatched");
    await breakProof(f, "provider-event");
    if (cut === "person Stop") await breakProof(f, "person-stop");
    if (cut === "company stop") await db.update(heartbeatRuns).set({ errorCode: "company_emergency_stop",
      resultJson: sql`${heartbeatRuns.resultJson} || '{"pauseStop":{"holds":["company_paused"],"companyPauseReason":"emergency_stop"}}'::jsonb`,
    }).where(eq(heartbeatRuns.id, runId));
    const sent = new Date(f.stoppedAt.getTime() - 1_000);
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Please include May.", createdAt: sent }).returning();
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, requestedAt: sent,
      payload: { issueId, commentId: message!.id, _paperclipWakeContext: { issueId, wakeCommentId: message!.id, wakeCommentIds: [message!.id] },
        executionWait: { reason: "execution_recovery", recoveryActionId: action.id } } });
    await resume(f);
    expect(await runsAfterStop(f)).toEqual([]);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const blocker = await getExecutionBlocker(db, companyId, issueId);
    const page = await taskInterruptionPresentation(db, issue!);
    const offered = cut === "manual Pause";
    const [notice] = await db.select({ body: issueComments.body }).from(issueRecoveryActions).innerJoin(issueComments,
      sql`${issueComments.id}::text = ${issueRecoveryActions.evidence}->>'savedPersonWakeNoticeCommentId'`)
      .where(and(eq(issueRecoveryActions.id, action.id), eq(issueComments.issueId, issueId)));
    expect(notice?.body).toContain("Your message is saved");
    expect(blocker).toMatchObject({ runId, savedMessageCount: 1, workspaceRepairRequired: false, workspaceRecovery: { status: "recovered" } });
    expect.soft(await retryNotices(f)).toHaveLength(offered ? 1 : 0);
    expect.soft(blocker?.canRetry).toBe(offered);
    expect.soft(page).toMatchObject({ observedRunId: runId, canRetry: offered, ...(offered ? { state: "failed" } : {}) });
    if (offered) expect(await requestTaskRetry({ db, companyId, issueId, actorId: userId, observedRunId: runId, idempotencyKey: randomUUID() }))
      .toMatchObject({ accepted: true, observedRunId: runId });
  }, 60_000);

  it("with a second message sent after the stop and a hold that never clears, adds no waiting row per pass", async () => {
    const f = await seedPausedChat();
    await requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });
    const action = await recordSavedNoReplayHold(f);
    await verifySavedFiles(f, action.id);
    expect(await hasVerifiedWorkspaceRepair(db, (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!)).toBe(true);
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 10,
      eventType: "native.process_start_requested", stream: "system", level: "info", message: "runner start requested" });
    expect((await getExecutionBlocker(db, f.companyId, f.issueId))?.recoveryActionId).toBe(action.id);
    const secondId = randomUUID();
    const sentAt = new Date(f.stoppedAt.getTime() + 60_000);
    await db.insert(issueComments).values({ id: secondId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Second message", createdAt: sentAt });
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: f.userId, requestedAt: sentAt, idempotencyKey: `conversation-comment:${secondId}`,
      payload: { issueId: f.issueId, commentId: secondId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
        source: "issue.comment", wakeReason: "issue_commented", commentId: secondId, wakeCommentId: secondId,
        wakeCommentIds: [secondId], conversationSessionGeneration: 0 },
        executionWait: { status: "paused", reason: "agent.not_invokable", trigger: "pause_lifted",
          message: "Agent is not invokable in its current state. Your message is saved." } } });
    await resume(f);
    const waits = async () => (await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.execution_waiting")))).map(row => row.details as { reason?: string; requestId?: string });
    const signals = receiptSignals();
    await agedPass(f);
    await agedPass(f);
    const settled = await waits(), signalled = signals.events.length;
    // The subscription hears this writer: the refusals so far signalled the worker.
    expect(signalled).toBeGreaterThan(0);
    for (let count = 0; count < 3; count += 1) await agedPass(f);
    signals.stop();
    const receipts = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    console.info("P3 two messages: activity", JSON.stringify(await waits()), "signals", signalled, signals.events.length, "runs",
      JSON.stringify((await runsAfterStop(f)).map(run => run.contextSnapshot?.wakeCommentIds)),
      "receipts", JSON.stringify(receipts.map(r => ({ key: r.idempotencyKey?.slice(0, 22), status: r.status, wait: r.payload?.executionWait }))));
    expect(await runsAfterStop(f)).toEqual([]);
    // The second message is held behind the first; the chat hold's retry of the first
    // waits for the same hold, so no waiting row is added per pass.
    expect((await handBack(f))?.payload?.executionWait).toMatchObject({ trigger: "pause_lifted", savedAtPauseStop: true,
      recoveryActionId: action.id });
    expect(await waits()).toEqual(settled);
    expect(signals.events.length).toBe(signalled);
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
    // While paused again, passes 30 s apart leave the kept hand-back alone: no waiting row
    // and no worker signal per pass, no run.
    const waits = async () => (await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.execution_waiting")))).map(row => (row.details as { reason?: string }).reason);
    const signals = receiptSignals();
    await agedPass(f);
    await agedPass(f);
    const settled = await waits(), signalled = signals.events.length;
    expect(signalled).toBeGreaterThan(0);
    for (let count = 0; count < 3; count += 1) await agedPass(f);
    signals.stop();
    console.info("second Pause: activity", JSON.stringify(await waits()), "signals", signalled, signals.events.length);
    expect(await runsAfterStop(f)).toEqual([]);
    expect(await waits()).toEqual(settled);
    expect(await waits()).not.toContain("agent.not_invokable");
    expect(signals.events.length).toBe(signalled);
    expect((await handBack(f))?.status).toBe("deferred_issue_execution");
    // Resume, not Retry, is what the person needs while paused.
    expect(await retryNotices(f)).toEqual([]);

    // The skip is keyed to the agent's status: Resumed again with the hold still standing, the
    // receipt is tried again without growing the rows, and it runs once the hold clears.
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
    await agedPass(f);
    expect((await waits()).length).toBeLessThanOrEqual(settled.length + 1);
    expect(await waits()).not.toContain("agent.not_invokable");
    expect(await runsAfterStop(f)).toEqual([]);
    const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, f.companyId),
      eq(issueRecoveryActions.sourceIssueId, f.issueId)));
    // Stand-in for an operator or recovery clearing the hold (not a product path): replay allowed.
    await db.update(issueRecoveryActions).set({ evidence: { ...hold!.evidence,
      automaticRecovery: { ...(hold!.evidence.automaticRecovery as Record<string, unknown>), replay: "allowed" } } })
      .where(eq(issueRecoveryActions.id, hold!.id));
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    await agedPass(f);
    expect((await runsAfterStop(f)).filter(run => (run.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(f.firstId)))
      .toHaveLength(1);
  }, 60_000);

  it("while the agent is paused again, leaves alone a saved message without the Pause's trigger too", async () => {
    const f = await seedPausedChat();
    await requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });
    await recordSavedNoReplayHold(f);
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 10,
      eventType: "native.process_start_requested", stream: "system", level: "info", message: "runner start requested" });
    await resume(f);
    // A saved person message without the Pause's marks (for example one rewritten before them).
    const saved = await handBack(f);
    const { trigger: _trigger, savedAtPauseStop: _claim, status: _status, ...wait } = saved!.payload!.executionWait as Record<string, unknown>;
    await db.update(agentWakeupRequests).set({ payload: { ...saved!.payload, executionWait: wait } }).where(eq(agentWakeupRequests.id, saved!.id));
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    const waits = async () => (await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.execution_waiting")))).map(row => (row.details as { reason?: string }).reason);
    await agedPass(f);
    await agedPass(f);
    const settled = await waits();
    for (let count = 0; count < 3; count += 1) await agedPass(f);
    console.info("paused, no trigger: activity", JSON.stringify(await waits()));
    expect(await waits()).toEqual(settled);
    expect(await waits()).not.toContain("agent.not_invokable");
    expect(await runsAfterStop(f)).toEqual([]);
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
      savedAtPauseStop: true, status: "paused", message: PAUSE_SAVED_RECOVERY_WAIT_MESSAGE });
    expect(await runsAfterStop(f)).toEqual([]);
    // The save takes longer than the 30 s passes.
    await agedPass(f);
    await agedPass(f);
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
    // Nothing told the person to press Retry for a message that was then sent.
    expect(await retryNotices(f)).toEqual([]);
  }, 60_000);

  // An expired window is not a reason to race a save that is still reporting progress.
  it.each(["recovery-exhausted", "recovery-past-deadline", "recovery-past-window", "first-attempt-heartbeating-past-window",
    "not-adopted-past-window", "no-pause-claim"] as const)
  ("offers Retry once for stalled work, not during a live save (%s)", async shape => {
    const f = await seedPausedChat();
    await requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });
    const action = await recordSavedNoReplayHold(f, { saved: false });
    const evidence = action.evidence as Record<string, unknown>;
    const recovery = evidence.systemRecovery as Record<string, unknown>;
    if (shape === "recovery-exhausted") await db.update(issueRecoveryActions).set({ evidence: { ...evidence,
      systemRecovery: { ...recovery, state: "exhausted" } } }).where(eq(issueRecoveryActions.id, action.id));
    if (shape === "recovery-past-deadline") await db.update(issueRecoveryActions).set({ evidence: { ...evidence,
      systemRecovery: { ...recovery, firstFailureAt: Date.now() - 600_000, deadlineAt: Date.now() - 1_000 } } })
      .where(eq(issueRecoveryActions.id, action.id));
    // No first failure yet, so no deadline: the recovery window from its start bounds the wait.
    if (shape === "recovery-past-window") await db.update(issueRecoveryActions).set({ evidence: { ...evidence,
      systemRecoveryActiveAt: Date.now() - 31 * 60_000 }, createdAt: new Date(Date.now() - 31 * 60_000) })
      .where(eq(issueRecoveryActions.id, action.id));
    // A first attempt still running past the window marks itself active every 15 s.
    if (shape === "first-attempt-heartbeating-past-window") await db.update(issueRecoveryActions).set({ evidence: { ...evidence,
      systemRecovery: { ...recovery, state: "running", attemptId: randomUUID(), attempts: 1 }, systemRecoveryActiveAt: Date.now() },
      createdAt: new Date(Date.now() - 31 * 60_000) }).where(eq(issueRecoveryActions.id, action.id));
    expect(readSystemRecovery((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action.id)))[0]!
      .evidence)).toMatchObject({ state: expect.any(String) });
    // Files owed, but recovery never adopted the hold within the window from its creation.
    if (shape === "not-adopted-past-window") {
      const { systemRecovery: _recovery, systemRecoveryActiveAt: _activeAt, ...unadopted } = evidence;
      await db.update(issueRecoveryActions).set({ evidence: unadopted, createdAt: new Date(Date.now() - 31 * 60_000) })
        .where(eq(issueRecoveryActions.id, action.id));
    }
    if (shape === "no-pause-claim") {
      const saved = await handBack(f);
      const { savedAtPauseStop: _claim, ...wait } = saved!.payload!.executionWait as Record<string, unknown>;
      await db.update(agentWakeupRequests).set({ payload: { ...saved!.payload, executionWait: wait } })
        .where(eq(agentWakeupRequests.id, saved!.id));
    }
    await resume(f);
    for (let count = 0; count < 3; count += 1) await agedPass(f);
    expect(await runsAfterStop(f)).toEqual([]);
    const offered = shape !== "first-attempt-heartbeating-past-window" && shape !== "no-pause-claim";
    expect(await retryNotices(f)).toHaveLength(offered ? 1 : 0);
    for (let count = 0; count < 2; count += 1) await agedPass(f);
    await checkOffer(f, offered);
  }, 60_000);

  it("waits while the hold's owed files are not yet adopted by recovery, within the window", async () => {
    const f = await seedPausedChat();
    await requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });
    const action = await recordSavedNoReplayHold(f, { saved: false });
    const { systemRecovery: _recovery, systemRecoveryActiveAt: _activeAt, ...unadopted } = action.evidence as Record<string, unknown>;
    await db.update(issueRecoveryActions).set({ evidence: unadopted }).where(eq(issueRecoveryActions.id, action.id));
    await resume(f);
    for (let count = 0; count < 3; count += 1) await agedPass(f);
    expect(await runsAfterStop(f)).toEqual([]);
    expect(await retryNotices(f)).toEqual([]);
  }, 60_000);

  it("posts the press-Retry notice exactly once when the recovery finishes and the hold still stands", async () => {
    const f = await seedPausedChat();
    await requeueNativePreDispatchInput(db, { id: f.runId, companyId: f.companyId });
    const action = await recordSavedNoReplayHold(f, { saved: false });
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 10,
      eventType: "native.process_start_requested", stream: "system", level: "info", message: "runner start requested" });
    await resume(f);
    await agedPass(f);
    await agedPass(f);
    // In flight: nothing tells the person to press Retry yet.
    await checkOffer(f, false);
    await saveFiles(f, (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action.id)))[0]!);
    // The files are saved, but a Runner had started: the hold stands, so now the person is told, once.
    expect((await getExecutionBlocker(db, f.companyId, f.issueId))?.recoveryActionId).toBe(action.id);
    for (let count = 0; count < 2; count += 1) await agedPass(f);
    expect(await retryNotices(f)).toHaveLength(1);
    for (let count = 0; count < 2; count += 1) await agedPass(f);
    expect(await runsAfterStop(f)).toEqual([]);
    await checkOffer(f, true);
  }, 60_000);

  // The release leg itself, on the recorded run: before the files are saved the hold
  // stays; once they are, it no longer blocks the same agent.
  it("releases the hold of a run a manual Pause stopped before any Runner once its files are saved", async () => {
    const f = await seedPausedChat();
    const action = await recordSavedNoReplayHold(f, { saved: false });
    expect((await getExecutionBlocker(db, f.companyId, f.issueId))?.recoveryActionId).toBe(action.id);
    await saveFiles(f, (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action.id)))[0]!);
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    // The audit row keeps its no-replay evidence.
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action.id)))[0])
      .toMatchObject({ status: "resolved", outcome: "blocked", evidence: { automaticRecovery: { replay: "blocked" } } });
  }, 60_000);

  /** One fact of the recorded stop that no longer proves a manual Pause before any Runner. */
  async function breakProof(f: Chat, variant: string) {
    const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const result = { ...stopped!.resultJson } as Record<string, unknown>;
    if (variant === "dispatched") result.nativeCancellation = { ...result.nativeCancellation as object, dispatched: true };
    if (variant === "no-cancellation-record") delete result.nativeCancellation;
    if (variant === "person-stop") result.personStop = { requestedAt: f.stoppedAt.toISOString() };
    if (variant === "company-pause") result.pauseStop = { holds: ["manual", "company_paused"], companyPauseReason: null };
    await db.update(heartbeatRuns).set({ resultJson: result,
      ...(variant === "process-recorded" ? { processPid: 4242, processStartedAt: f.stoppedAt } : {}) })
      .where(eq(heartbeatRuns.id, f.runId));
    if (variant === "runner-requested") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId,
      agentId: f.agentId, seq: 10, eventType: "native.process_start_requested", stream: "system", level: "info", message: "runner start requested" });
    if (variant === "provider-event") await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId,
      agentId: f.agentId, seq: 11, eventType: "item.completed", stream: "system", level: "info", message: "provider item",
      sourceEventId: randomUUID() });
    if (variant === "lease-unsettled") await db.update(environmentLeases).set({ status: "active", releasedAt: null })
      .where(eq(environmentLeases.id, f.leaseId));
    if (variant === "coordinator-owned") await db.update(nativeRunFinalizations).set({ leaseOwner: "another-controller",
      leaseExpiresAt: new Date(Date.now() + 60_000) }).where(eq(nativeRunFinalizations.runId, f.runId));
    if (variant === "coordinator-claimed") await db.update(nativeRunFinalizations).set({ attempt: 1, controllerGeneration: 1 })
      .where(eq(nativeRunFinalizations.runId, f.runId));
  }

  it.each(["dispatched", "person-stop", "company-pause", "runner-requested", "provider-event", "no-cancellation-record",
    "process-recorded", "lease-unsettled", "coordinator-owned", "coordinator-claimed"] as const)
  ("keeps the hold when the stop does not prove a manual Pause before any Runner (%s)", async variant => {
    const f = await seedPausedChat();
    await breakProof(f, variant);
    const action = await recordSavedNoReplayHold(f);
    expect((await getExecutionBlocker(db, f.companyId, f.issueId))?.recoveryActionId).toBe(action.id);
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
