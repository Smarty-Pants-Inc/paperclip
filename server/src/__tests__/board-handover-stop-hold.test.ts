import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, assets, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, environments, heartbeatRuns, issueAttachments, issueComments, issueRecoveryActions, issueRelations, issues, issueThreadInteractions, nativeRunFinalizations,
  workspaceOperations, chatActions, chatConversations, chatDeliveries, chatEndpoints, chatExternalPrincipals, chatIdentityLinks,
  chatMessageLinks, toolApplications, toolConnections,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { releaseDecisionHeldExecution, writeDeferredExecutionWait } from "../services/deferred-execution-wait.js";
import { chatChannelService } from "../services/chat-channels.js";
import { claimFirstTurnQueuedInput } from "../services/native-runtime/first-turn-queued-input.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { credentialFingerprint } from "../services/chat-channels/credential-fingerprint.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { parseObject } from "../adapters/utils.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { adoptSystemRecovery } from "../services/system-recovery.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { createHeartbeatRunPreparation } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { readQueuedInteractionResponse, recordInteractionResponseRead } from "../services/queued-interaction-response.js";
import { createQueuedCommentQueue } from "../modules/wake-queue/index.js";
import { issueReferenceService } from "../services/issue-references.js";
import { externalObjectService } from "../services/external-objects.js";
import { buildExecutionContinuation } from "../services/execution-continuation.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { issueService } from "../services/issues.js";
import { resumeDeferredChatWake } from "../services/durable-chat-wakeup.js";

// A Board hand-over during the sender's live native run, in the order a real
// deployment recorded:
//   06:10:14.29 the hand-over's Stop cancels the sender's run, files not yet saved;
//   06:10:14.53 the receiver's assignment wake is queued (no hold exists yet);
//   06:10:22.66 the cancelled-workspace sweep records the files' hold (system-adopted);
//   06:10:28.54 the receiver's queued run reaches the dispatch gate while the hold is saving.
// Real PostgreSQL, the production wake queue, the production file-hold producer
// and adoption, and the production dispatch gate. Run admission is closed so the
// receiver's run stays queued until the gate is called, as the queue does.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a Board hand-over during the sender's live run", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("board-handover-hold-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seedHandover() {
    const companyId = randomUUID(), senderId = randomUUID(), receiverId = randomUUID(), issueId = randomUUID();
    const userId = `user-${randomUUID()}`, senderRunId = randomUUID(), leaseId = randomUUID(), commentId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Hand-over", issuePrefix: `H${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    for (const [id, name] of [[senderId, "Sender"], [receiverId, "Receiver"]] as const)
      await db.insert(agents).values({ id, companyId, name, role: "engineer", status: "idle",
        adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    const startedAt = new Date(Date.now() - 90_000), stoppedAt = new Date(Date.now() - 20_000);
    // The task after the hand-over: the receiver owns it; the hand-over note is the person's comment.
    await db.insert(issues).values({ id: issueId, companyId, title: "Build count.md in five verified append steps",
      status: "todo", assigneeAgentId: receiverId, responsibleUserId: userId });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Board hand-over: receiver, take this task when the sender is done.", createdAt: stoppedAt });
    const [environment] = await db.insert(environments).values({ name: `env-${senderRunId}`, driver: "sandbox" }).returning();
    const remoteCwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${senderRunId}`;
    // The sender's run as recorded: native, Stopped by the hand-over and acknowledged
    // by its Runner, its remote workspace still `prepared` (files not saved yet).
    await db.insert(heartbeatRuns).values({ id: senderRunId, companyId, agentId: senderId, status: "cancelled",
      errorCode: "issue_reassigned", error: "Cancelled before issue reassignment", invocationSource: "assignment",
      runtimeMode: "native", runtimeModeResolvedAt: startedAt, nativeIssueId: issueId, issueId, responsibleUserId: userId,
      contextSnapshot: { issueId }, createdAt: startedAt, startedAt, finishedAt: stoppedAt,
      runnerProfileJson: { mode: "native", backend: "pi_rpc", remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1",
        workspaceId: randomUUID(), leaseId, providerLeaseId: `bx_${senderRunId.slice(0, 8)}`, remoteCwd, epoch: 1,
        state: "prepared", snapshotId: randomUUID() } },
      resultJson: { stopReason: "cancelled", reassignmentStopConfirmed: true, reassignmentStopRequested: true,
        cancellation: { reason: "Cancelled before issue reassignment", source: "control_plane", expected: true,
          initiator: { type: "system" }, recordedAt: stoppedAt.toISOString() },
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", runId: senderRunId, companyId, issueId, scope: "run",
          effects: ["release_run_resources"], reasonCode: "cancellation_run_only", dispatchState: "acknowledged", dispatched: true,
          intentAuditId: randomUUID(), acknowledgementAuditId: randomUUID(),
          recordedAt: stoppedAt.toISOString(), acknowledgedAt: stoppedAt.toISOString() } } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: senderRunId, phase: "terminal_failure" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: senderRunId,
      environmentId: environment!.id, provider: "sandbox-test", providerLeaseId: `bx_${senderRunId.slice(0, 8)}`,
      leasePolicy: "reuse_by_environment", status: "active", metadata: { remoteCwd } });
    return { companyId, senderId, receiverId, issueId, userId, senderRunId, leaseId, commentId };
  }
  type Handover = Awaited<ReturnType<typeof seedHandover>>;

  /** The hand-over's wake for the receiver, exactly as the issue update route queues it. */
  async function queueReceiverWake(f: Handover) {
    await heartbeat.wakeup(f.receiverId, {
      source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: f.issueId, commentId: f.commentId, mutation: "update", interruptedRunId: f.senderRunId },
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: f.commentId, wakeCommentId: f.commentId,
        source: "issue.update", interruptedRunId: f.senderRunId },
    });
    const runs = await receiverRuns(f);
    expect(runs, "the hand-over queues one receiver run before any hold exists").toHaveLength(1);
    expect(runs[0]).toMatchObject({ status: "queued", startedAt: null });
    return runs[0]!;
  }

  /** The cancelled-workspace sweep records the Stopped run's files, and system recovery adopts the hold. */
  async function openFileHold(f: Handover) {
    const [sender] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.senderRunId));
    await preserveNativeFailedWorkspace(db, sender!, { allowPreterminal: true, requireCancelledStop: true });
    const [action] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, f.companyId),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${f.senderRunId}`));
    expect(action, "the Stopped run's files are held").toBeDefined();
    await adoptSystemRecovery(db, { companyId: f.companyId, issueId: f.issueId, runId: f.senderRunId, actionId: action!.id });
    const [adopted] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action!.id));
    expect(readSystemRecovery(adopted!.evidence), "system recovery owns saving them; no person action is owed").not.toBeNull();
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ recoveryActionId: action!.id });
    return adopted!;
  }

  /** System recovery saved the Stopped run's files and completed (its recorded end state, field for field). */
  async function saveFiles(f: Handover, hold: typeof issueRecoveryActions.$inferSelect) {
    const now = new Date();
    const [copyback] = await db.insert(workspaceOperations).values({ companyId: f.companyId, issueId: f.issueId,
      heartbeatRunId: f.senderRunId, phase: "workspace_recovery", status: "succeeded", finishedAt: now,
      metadata: { recoveryActionId: hold.id, leaseId: f.leaseId, storage: "remote_workspace", generation: 1 } }).returning();
    await db.insert(workspaceOperations).values({ companyId: f.companyId, issueId: f.issueId, heartbeatRunId: f.senderRunId,
      phase: "workspace_finalize", status: "succeeded", finishedAt: now,
      metadata: { owningService: "workspace_recovery", preservationOperationIds: [copyback!.id] } });
    const [current] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold.id));
    const state = readSystemRecovery(current!.evidence)!;
    await db.update(issueRecoveryActions).set({ evidence: { ...current!.evidence,
      systemRecovery: { ...createSystemRecovery(f.senderRunId), ...state, phase: "reconcile_effects", state: "complete",
        revision: state.revision + 1, preservationOperationIds: [copyback!.id] },
      workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: f.senderRunId, status: "recovered",
        stage: "saving_receipts", attempt: 1, attemptLimit: 6, retryable: true, requestIds: [] } } })
      .where(eq(issueRecoveryActions.id, hold.id));
  }

  /** The one notice that a saved request could not start (for a hand-over: no Retry is offered to the new owner). */
  const retryNotices = async (f: Handover) => (await db.select().from(issueComments).where(and(
    eq(issueComments.companyId, f.companyId), eq(issueComments.issueId, f.issueId),
    sql`${issueComments.body} like 'Couldn''t %Your message is saved%'`)))
    .map(comment => comment.body);
  const receiverRuns = (f: Handover) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    eq(heartbeatRuns.agentId, f.receiverId))).orderBy(asc(heartbeatRuns.createdAt));
  const receiverWakes = (f: Handover) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.receiverId)));

  // A chat's assignee cannot be reassigned (services/issues.ts: "Conversation identity is fixed"), so only a task is reachable.
  it("the receiver's queued run waits behind the sender's file hold instead of being refused, and runs once the files are saved", async () => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);

    await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ runId: queued.id, companyId: f.companyId,
      now: new Date(), expectedStatus: "queued" });

    const wakes = await receiverWakes(f);
    console.info("receiver after the gate", JSON.stringify({
      runs: (await receiverRuns(f)).map(run => ({ status: run.status, errorCode: run.errorCode, error: run.error })),
      wakes: wakes.map(wake => ({ status: wake.status, reason: wake.reason, executionWait: wake.payload?.executionWait })) }));
    // The hand-over is not lost and is not left to a later retry: its wake waits
    // behind the hold (saved, with the hand-over note) and is promoted when it clears.
    expect(wakes.filter(wake => wake.status === "skipped"), "the hand-over's wake must not be dropped").toEqual([]);
    expect(wakes.filter(wake => wake.status === "deferred_issue_execution"),
      "the hand-over's wake waits behind the sender's file hold").toHaveLength(1);

    // While the files are still being saved, a pass leaves it waiting: no run, and no "press Retry" notice.
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect((await receiverRuns(f)).filter(run => run.status !== "cancelled")).toEqual([]);
    expect(await retryNotices(f)).toEqual([]);

    // Once they are saved the hand-over runs, once, with its note.
    await saveFiles(f, hold);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const after = (await receiverRuns(f)).filter(run => run.id !== queued.id);
    console.info("receiver after the files are saved", JSON.stringify({
      runs: after.map(run => ({ status: run.status, errorCode: run.errorCode, wakeCommentIds: run.contextSnapshot?.wakeCommentIds })),
      wakes: (await receiverWakes(f)).map(wake => ({ status: wake.status, runId: wake.runId })) }));
    expect(after, "the hand-over gets exactly one run once the files are saved").toHaveLength(1);
    expect(after[0]).toMatchObject({ status: "queued" });
    expect(after[0]!.contextSnapshot?.wakeCommentIds ?? [after[0]!.contextSnapshot?.wakeCommentId]).toContain(f.commentId);
  }, 60_000);

  /** The hold's saving gives up for good (system recovery exhausted). */
  async function exhaust(hold: typeof issueRecoveryActions.$inferSelect) {
    const [current] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold.id));
    const state = readSystemRecovery(current!.evidence)!;
    await db.update(issueRecoveryActions).set({ evidence: { ...current!.evidence,
      systemRecovery: { ...state, state: "exhausted", revision: state.revision + 1 } } }).where(eq(issueRecoveryActions.id, hold.id));
  }
  const pass = () => heartbeat.resumeDeferredExecutionReceipts({});
  const refuseAtGate = async (f: Handover, runId: string) => createPostgresRunDispatchAdapter(db)
    .cancelStaleQueuedRun({ runId, companyId: f.companyId, now: new Date(), expectedStatus: "queued" });

  it.each([["saved", false], ["given up", true]])("a slow save: passes while saving, then the files are %s", async (_end, givesUp) => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    for (let i = 0; i < 3; i++) await pass();
    expect(await retryNotices(f), "no Retry advice while the files are still being saved").toEqual([]);
    expect((await receiverRuns(f)).filter(run => run.id !== queued.id)).toEqual([]);
    if (givesUp) await exhaust(hold); else await saveFiles(f, hold);
    for (let i = 0; i < 3; i++) await pass();
    const after = (await receiverRuns(f)).filter(run => run.id !== queued.id);
    if (givesUp) {
      const notices = await retryNotices(f);
      expect(notices, "told once that the request is kept").toHaveLength(1);
      // The new owner is not offered Retry for the previous agent's run: the notice does not point at it.
      expect(notices[0]).not.toMatch(/press Retry/);
      expect(after).toEqual([]);
    } else {
      expect(await retryNotices(f)).toEqual([]);
      expect(after, "the hand-over runs once").toHaveLength(1);
    }
  }, 60_000);

  it("a hold recorded before the hand-over's wake is queued: the hand-over runs once the files are saved", async () => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    await heartbeat.wakeup(f.receiverId, {
      source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: f.issueId, commentId: f.commentId, mutation: "update", interruptedRunId: f.senderRunId },
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: f.commentId, wakeCommentId: f.commentId,
        source: "issue.update", interruptedRunId: f.senderRunId },
    });
    for (let i = 0; i < 2; i++) await pass();
    expect(await retryNotices(f)).toEqual([]);
    const queuedEarly = (await receiverRuns(f)).filter(run => run.status === "queued");
    for (const run of queuedEarly) await refuseAtGate(f, run.id);
    await saveFiles(f, hold);
    for (let i = 0; i < 3; i++) await pass();
    expect((await receiverRuns(f)).filter(run => run.status === "queued"), "the hand-over runs once").toHaveLength(1);
  }, 60_000);

  it("a person's message to the new owner, refused at the gate behind the hold, waits and runs once the files are saved", async () => {
    const f = await seedHandover();
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Also add a heading to count.md.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, {
      source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] },
    });
    const [queued] = (await receiverRuns(f)).filter(run => run.status === "queued");
    expect(queued, "the message is admitted before the hold exists").toBeDefined();
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued!.id);
    expect((await receiverWakes(f)).map(wake => wake.status)).toEqual(["deferred_issue_execution"]);
    await saveFiles(f, hold);
    for (let i = 0; i < 3; i++) await pass();
    const after = (await receiverRuns(f)).filter(run => run.id !== queued!.id);
    expect(after, "the message runs once").toHaveLength(1);
    expect(after[0]!.contextSnapshot?.wakeCommentIds).toContain(messageId);
  }, 60_000);

  it("guard: a system wake no saved-receipt resumer re-admits keeps today's path (left to the stranded-work sweep)", async () => {
    const f = await seedHandover();
    await heartbeat.wakeup(f.receiverId, {
      source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      payload: { issueId: f.issueId }, requestedByActorType: "system",
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "automation", wakeReason: "issue_continuation_needed" },
    });
    const [queued] = (await receiverRuns(f)).filter(run => run.status === "queued");
    expect(queued).toBeDefined();
    await openFileHold(f);
    await refuseAtGate(f, queued!.id);
    expect((await receiverWakes(f)).map(wake => wake.status)).toEqual(["skipped"]);
  }, 60_000);

  /** A hand-over sent without a note: the issue update route's payload and context then carry no comment. */
  const queueCommentlessHandover = (f: Handover) => heartbeat.wakeup(f.receiverId, {
    source: "assignment", triggerDetail: "system", reason: "issue_assigned",
    payload: { issueId: f.issueId, mutation: "update", interruptedRunId: f.senderRunId },
    requestedByActorType: "user", requestedByActorId: f.userId,
    contextSnapshot: { issueId: f.issueId, source: "issue.update", interruptedRunId: f.senderRunId },
  });

  // A bare hand-over (no note) is not a person's message: no saved receipt waits for it, so nothing hides the task from
  // the stranded-work sweep, whose bounded retry starts the new owner once the files are saved.
  it.each([["queued before the hold", false], ["queued after the hold", true]])("a hand-over without a note, %s, is not parked: the sweep starts it once the files are saved", async (_order, holdFirst) => {
    const f = await seedHandover();
    let hold: typeof issueRecoveryActions.$inferSelect | undefined;
    if (holdFirst) hold = await openFileHold(f);
    await queueCommentlessHandover(f);
    if (!hold) hold = await openFileHold(f);
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    for (let i = 0; i < 2; i++) await pass();
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"),
      "no saved receipt parks a bare hand-over").toEqual([]);
    await saveFiles(f, hold);
    for (let i = 0; i < 2; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    expect((await receiverRuns(f)).filter(run => ["queued", "scheduled_retry"].includes(run.status)),
      "the new owner gets one run").toHaveLength(1);
    expect(await retryNotices(f)).toEqual([]);
  }, 60_000);

  const setWakeOnDemand = (f: Handover, on: boolean) => db.update(agents).set({
    runtimeConfig: { heartbeat: { wakeOnDemand: on, maxConcurrentRuns: 1 } } }).where(eq(agents.id, f.receiverId));

  it("a parked hand-over goes through ordinary admission: no run while the receiver is not woken on demand, one run once it is", async () => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    await setWakeOnDemand(f, false);
    await pass();
    await saveFiles(f, hold);
    for (let i = 0; i < 3; i++) await pass();
    expect((await receiverRuns(f)).filter(run => run.id !== queued.id),
      "a receiver that is not woken on demand gets no run from the parked hand-over").toEqual([]);
    await setWakeOnDemand(f, true);
    for (let i = 0; i < 3; i++) await pass();
    expect((await receiverRuns(f)).filter(run => run.id !== queued.id && run.status === "queued"),
      "once woken on demand again, the hand-over runs once").toHaveLength(1);
  }, 60_000);

  it("a parked hand-over whose wait a later refusal rewrote to another blocker still runs once both clear", async () => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    await saveFiles(f, hold);
    // An earlier run of the task still owns it: its environment lease is pending cleanup (no recovery hold).
    const earlierRunId = randomUUID(), finishedAt = new Date(Date.now() - 600_000);
    await db.insert(heartbeatRuns).values({ id: earlierRunId, companyId: f.companyId, agentId: f.senderId, invocationSource: "on_demand",
      status: "failed", contextSnapshot: { issueId: f.issueId }, createdAt: new Date(finishedAt.getTime() - 60_000),
      startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt, resultJson: { conversationContinuation: "continue_conversation_v1" } });
    const [lease] = await db.insert(environmentLeases).values({ companyId: f.companyId, issueId: f.issueId,
      heartbeatRunId: earlierRunId, status: "pending_cleanup", cleanupStatus: "failed" }).returning();
    await pass();
    const [rewritten] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
    expect(rewritten, "the hand-over is still saved").toBeDefined();
    expect((rewritten!.payload?.executionWait as { recoveryActionId?: string } | undefined)?.recoveryActionId ?? null,
      "admission refused it again behind the cleanup, which names no hold").not.toBe(hold.id);
    expect(await retryNotices(f), "the files were saved: nobody is told they could not be recovered").toEqual([]);
    await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() })
      .where(eq(environmentLeases.id, lease!.id));
    for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    const after = (await receiverRuns(f)).filter(run => run.id !== queued.id && ["queued", "scheduled_retry"].includes(run.status));
    expect(after, "the hand-over runs once both have cleared").toHaveLength(1);
    expect(after[0]!.contextSnapshot?.wakeCommentIds ?? [after[0]!.contextSnapshot?.wakeCommentId]).toContain(f.commentId);
  }, 60_000);

  it("a hand-over whose queue also carries another agent's comment is not parked on a comment it cannot deliver", async () => {
    const f = await seedHandover();
    await queueReceiverWake(f);
    // The sender comments on the task after the hand-over was queued; its wake coalesces into the receiver's queued run.
    const agentCommentId = randomUUID();
    await db.insert(issueComments).values({ id: agentCommentId, companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.senderId, body: "Handing over: count.md has 20 lines so far.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, {
      source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: agentCommentId }, requestedByActorType: "agent", requestedByActorId: f.senderId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: agentCommentId, wakeCommentId: agentCommentId, wakeCommentIds: [agentCommentId] },
    });
    const hold = await openFileHold(f);
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    await saveFiles(f, hold);
    for (let i = 0; i < 2; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    const after = (await receiverRuns(f)).filter(run => ["queued", "scheduled_retry"].includes(run.status));
    expect(after, "the receiver gets one run after the save").toHaveLength(1);
    expect(after[0]!.contextSnapshot?.wakeCommentIds ?? [after[0]!.contextSnapshot?.wakeCommentId],
      "that run delivers the board note").toContain(f.commentId);
  }, 60_000);

  it.each([["already delivered", true], ["not yet delivered", false]])("a person's answer to the sender's question about a note %s, given during recovery after a bare hand-over, runs once after the save", async (_source, delivered) => {
    const f = await seedHandover();
    if (delivered) {
      // The receiver's earlier turn on this task already received the note the question is about.
      const before = new Date(Date.now() - 350_000), past = new Date(Date.now() - 265_000);
      await db.update(issueComments).set({ createdAt: before, updatedAt: before }).where(eq(issueComments.id, f.commentId));
      await db.insert(heartbeatRuns).values({ companyId: f.companyId, issueId: f.issueId, nativeIssueId: f.issueId, agentId: f.receiverId,
        status: "succeeded", runtimeMode: "native", createdAt: past, startedAt: past, finishedAt: new Date(past.getTime() + 1000),
        contextSnapshot: { issueId: f.issueId, wakeCommentIds: [f.commentId], wakeCommentId: f.commentId } });
      expect((await deliveredQueuedCommentIds(db, { companyId: f.companyId, issueId: f.issueId, agentId: f.receiverId,
        commentIds: [f.commentId] })).has(f.commentId), "the note was delivered").toBe(true);
    }
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await queueCommentlessHandover(f);
    const hold = await openFileHold(f);
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const refused = new Set((await receiverRuns(f)).map(run => run.id));
    // The sender had asked the person a question on its note; the person answers it while the files are saved. The
    // answer wakes the task's owner exactly as question-response delivery does, with its one durable key.
    const [question] = await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", status: "answered", sourceCommentId: f.commentId, sourceRunId: f.senderRunId,
      resolvedByUserId: f.userId, resolvedAt: new Date(), payload: { version: 1, questions: [] } as never }).returning();
    const interaction = { issueId: f.issueId, interactionId: question!.id, interactionKind: "ask_user_questions",
      interactionStatus: "answered", sourceCommentId: f.commentId, sourceRunId: f.senderRunId, externalChatContinuation: false,
      wakeCommentId: f.commentId, wakeCommentIds: [f.commentId], mutation: "interaction" };
    await heartbeat.wakeup(f.receiverId, {
      source: "automation", triggerDetail: "system", reason: "issue_commented", payload: interaction,
      idempotencyKey: `question-response:${question!.id}`, allowRunCoalescing: true,
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { ...interaction, taskId: f.issueId, wakeReason: "issue_commented", source: "issue.interaction.respond" },
    });
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued" && !refused.has(run.id))) await refuseAtGate(f, run.id);
    // Saved-receipt passes while the files are still being saved.
    for (let i = 0; i < 3; i++) await pass();
    await saveFiles(f, hold);
    for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    const live = (await receiverRuns(f)).filter(run => ["queued", "scheduled_retry"].includes(run.status));
    expect(live, "the receiver runs once").toHaveLength(1);
    expect(live[0]!.contextSnapshot?.interactionId, "and that run delivers the answer").toBe(question!.id);
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "nothing is left saved").toEqual([]);
  }, 60_000);

  it("a person's answer with no source note, given during recovery after a bare hand-over, reaches the new owner once", async () => {
    const f = await seedHandover();
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await queueCommentlessHandover(f);
    const hold = await openFileHold(f);
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const refused = new Set((await receiverRuns(f)).map(run => run.id));
    // The sender asked a question in a run started without a comment, so the answer carries no source comment.
    const [question] = await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", status: "answered", sourceRunId: f.senderRunId, resolvedByUserId: f.userId, resolvedAt: new Date(),
      payload: { version: 1, questions: [] } as never }).returning();
    const interaction = { issueId: f.issueId, interactionId: question!.id, interactionKind: "ask_user_questions",
      interactionStatus: "answered", sourceCommentId: null, sourceRunId: f.senderRunId, externalChatContinuation: false,
      mutation: "interaction" };
    await heartbeat.wakeup(f.receiverId, {
      source: "automation", triggerDetail: "system", reason: "issue_commented", payload: interaction,
      idempotencyKey: `question-response:${question!.id}`, allowRunCoalescing: true,
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { ...interaction, taskId: f.issueId, wakeReason: "issue_commented", source: "issue.interaction.respond" },
    });
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued" && !refused.has(run.id))) await refuseAtGate(f, run.id);
    await saveFiles(f, hold);
    for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    const live = (await receiverRuns(f)).filter(run => ["queued", "scheduled_retry"].includes(run.status));
    expect(live, "the new owner runs once").toHaveLength(1);
    expect(live[0]!.contextSnapshot?.interactionId, "and that run delivers the answer").toBe(question!.id);
  }, 60_000);

  it.each([[true, true], [false, true], [true, false], [false, false]])("a follow-up parked with the hand-over and taken into the first turn (accepted=%s, recheck before the next comment=%s) is delivered once", async (accepted, recheckBeforeNext) => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f), hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    const { issueId, companyId, receiverId: agentId } = f;
    // A person's comment wakes the owner exactly as the comment route does.
    const comment = async (body: string) => {
      const [row] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: f.userId, body }).returning();
      const commentId = row!.id;
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId, commentId, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: f.userId,
        contextSnapshot: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId, wakeCommentId: commentId } });
      return commentId;
    };
    const follow = await comment("Second note before the save");
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "both are saved").toHaveLength(2);
    await saveFiles(f, hold);
    const recheck = () => heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await recheck();
    const [first] = (await receiverRuns(f)).filter(run => run.status === "queued");
    expect(first, "the hand-over runs").toBeDefined();
    // The native receiver takes the follow-up into its first turn.
    await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", runtimeModeResolvedAt: new Date(), nativeIssueId: issueId,
      startedAt: new Date() }).where(eq(heartbeatRuns.id, first!.id));
    await db.update(issues).set({ executionRunId: first!.id, status: "in_progress" }).where(eq(issues.id, issueId));
    expect(await claimFirstTurnQueuedInput(db, { companyId, issueId, agentId, runId: first!.id })).toContain("Second note before the save");
    if (accepted) await appendHeartbeatRunEvent(db, { companyId, agentId, runId: first!.id, eventType: "turn.accepted", stream: "system",
      level: "info", message: "turn accepted" });
    await db.update(heartbeatRuns).set({ status: accepted ? "succeeded" : "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first!.id));
    await db.update(agentWakeupRequests).set({ status: accepted ? "succeeded" : "failed", finishedAt: new Date() })
      .where(eq(agentWakeupRequests.id, first!.wakeupRequestId!));
    await db.update(issues).set({ executionRunId: null, executionAgentNameKey: null, executionLockedAt: null }).where(eq(issues.id, issueId));
    expect((await deliveredQueuedCommentIds(db, { companyId, issueId, agentId, commentIds: [follow] })).has(follow),
      "delivered only once the turn was accepted").toBe(accepted);
    if (recheckBeforeNext) await recheck();
    const fresh = await comment("Third note after the save");
    const inputs = (await receiverRuns(f)).filter(run => run.status === "queued")
      .flatMap(run => run.contextSnapshot?.wakeCommentIds ?? [run.contextSnapshot?.wakeCommentId]);
    expect(inputs.includes(follow), "the follow-up is delivered again only if its turn was not accepted").toBe(!accepted);
    if (accepted) expect(inputs, "the new comment runs").toContain(fresh);
  }, 60_000);

  it("a hand-over saved behind a hold recorded first, then waiting on a blocking task, keeps one saved request", async () => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    await heartbeat.wakeup(f.receiverId, {
      source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: f.issueId, commentId: f.commentId, mutation: "update", interruptedRunId: f.senderRunId },
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: f.commentId, wakeCommentId: f.commentId,
        source: "issue.update", interruptedRunId: f.senderRunId },
    });
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const refused = new Set((await receiverRuns(f)).map(run => run.id));
    const [blocking] = await db.insert(issues).values({ companyId: f.companyId, title: "Prerequisite", status: "todo" }).returning();
    await db.insert(issueRelations).values({ companyId: f.companyId, issueId: blocking!.id, relatedIssueId: f.issueId, type: "blocks" });
    await saveFiles(f, hold);
    await pass();
    const before = (await receiverWakes(f)).length;
    for (let i = 0; i < 3; i++) await pass();
    expect((await receiverWakes(f)).length, "rechecks update the saved request; they add no rows").toBe(before);
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "the hand-over is still saved").toHaveLength(1);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, blocking!.id));
    for (let i = 0; i < 3; i++) await pass();
    const after = (await receiverRuns(f)).filter(run => !refused.has(run.id) && ["queued", "scheduled_retry"].includes(run.status));
    expect(after, "the hand-over runs once the blocking task is done").toHaveLength(1);
    expect(after[0]!.contextSnapshot?.wakeCommentIds ?? [after[0]!.contextSnapshot?.wakeCommentId]).toContain(f.commentId);
  }, 60_000);

  it("a parked hand-over refused at the receiver's daily run limit keeps one saved request, then runs once the limit allows", async () => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    // While the files are saved, the receiver uses its last daily run on another task.
    const setDailyRuns = (max: number | null) => db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true,
      maxConcurrentRuns: 1, ...(max === null ? {} : { maxDailyRuns: max }) } } }).where(eq(agents.id, f.receiverId));
    await setDailyRuns(1);
    const [other] = await db.insert(issues).values({ companyId: f.companyId, title: "Other work", status: "todo" }).returning();
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.receiverId, invocationSource: "assignment",
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: other!.id } });
    await saveFiles(f, hold);
    await pass();
    const before = (await receiverWakes(f)).length;
    for (let i = 0; i < 3; i++) await pass();
    expect((await receiverWakes(f)).length, "rechecks update the saved request; they add no rows").toBe(before);
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "the hand-over is still saved").toHaveLength(1);
    await setDailyRuns(null);
    for (let i = 0; i < 3; i++) await pass();
    const after = (await receiverRuns(f)).filter(run => run.id !== queued.id && ["queued", "scheduled_retry"].includes(run.status)
      && run.contextSnapshot?.issueId === f.issueId);
    expect(after, "the hand-over runs once the limit allows").toHaveLength(1);
    expect(after[0]!.contextSnapshot?.wakeCommentIds ?? [after[0]!.contextSnapshot?.wakeCommentId]).toContain(f.commentId);
  }, 60_000);

  /** A linked person's direct message on the task's chat, accepted by the real chat channel service. */
  async function inboundChatMessage(f: Handover, service: ReturnType<typeof chatChannelService>) {
    const { companyId, userId, issueId, receiverId, commentId } = f;
    const provider = "slack", externalThreadId = "slack:DM:123";
    const [app] = await db.insert(toolApplications).values({ companyId, name: "Channel", type: "mcp_http" }).returning();
    const [conn] = await db.insert(toolConnections).values({ companyId, applicationId: app!.id, uid: randomUUID(), name: "Channel",
      transport: "rest_api" }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: conn!.id, provider, publicId: randomUUID(),
      assignedAgentId: receiverId, status: "active", allowDirectMessages: true }).returning();
    const [principal] = await db.insert(chatExternalPrincipals).values({ companyId, provider, providerAccountId: "local",
      externalId: "U101", kind: "user" }).returning();
    await db.insert(chatIdentityLinks).values({ companyId, endpointId: endpoint!.id, principalId: principal!.id,
      paperclipUserId: userId, status: "linked", confirmedAt: new Date() });
    const [conv] = await db.insert(chatConversations).values({ companyId, endpointId: endpoint!.id, issueId,
      externalConversationId: "DM", externalThreadId, externalLabel: "Test DM", state: "active", isDirectMessage: true }).returning();
    const [delivery] = await db.insert(chatDeliveries).values({ companyId, endpointId: endpoint!.id, conversationId: conv!.id,
      principalId: principal!.id, providerEventId: randomUUID(), deduplicationKey: randomUUID(), eventKind: "message", state: "processed",
      normalizedEvent: { message: { providerMessageId: "123", mentionedBot: true }, conversation: { externalThreadId },
        runtimeContext: { generation: 0, credentialFingerprint: credentialFingerprint([]) } } as never }).returning();
    await db.insert(chatMessageLinks).values({ companyId, endpointId: endpoint!.id, conversationId: conv!.id, deliveryId: delivery!.id,
      commentId, providerMessageId: "123", direction: "inbound" });
    const [action] = await db.insert(chatActions).values({ companyId, endpointId: endpoint!.id, conversationId: conv!.id,
      deliveryId: delivery!.id, principalId: principal!.id, kind: "inbound_wakeup", providerActionId: `inbound_wakeup:${delivery!.id}`,
      status: "issued", updatedAt: new Date(), payload: { version: 1, agentId: receiverId, issueId, commentId,
        sessionGeneration: conv!.sessionGeneration, requestedByActorType: "user", requestedByActorId: userId } as never }).returning();
    await service.processPendingDeliveries(1, delivery!.id, false);
    const [processed] = await db.select().from(chatActions).where(eq(chatActions.id, action!.id));
    const [wake] = await receiverWakes(f);
    expect({ action: processed!.status, chat: Boolean(wake?.idempotencyKey?.startsWith("chat-inbound:")) },
      "the chat message is accepted").toEqual({ action: "processed", chat: true });
  }

  // The task's chat is linked after it changed hands (a task bound to a channel cannot be reassigned).
  it.each([["saved behind a hold recorded first", true, false], ["refused at the gate", false, false],
    ["saved behind a hold recorded first, on a task cancelled before the files are saved", true, true],
    ["refused at the gate, on a task cancelled before the files are saved", false, true]])(
    "a linked person's chat message to the new owner, %s, runs once the files are saved unless the task is cancelled",
    async (_order, holdFirst, cancelled) => {
    const f = await seedHandover();
    const service = chatChannelService(db, { heartbeat, publicBaseUrl: "http://localhost:3100" });
    try {
      let hold: typeof issueRecoveryActions.$inferSelect | undefined;
      if (holdFirst) hold = await openFileHold(f);
      await inboundChatMessage(f, service);
      if (!hold) hold = await openFileHold(f);
      for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
      const refused = new Set((await receiverRuns(f)).map(run => run.id));
      if (cancelled) await issueService(db).updateForCompany(f.issueId, f.companyId, { status: "cancelled", actorUserId: f.userId });
      await saveFiles(f, hold);
      for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
      const live = (await receiverRuns(f)).filter(run => !refused.has(run.id) && ["queued", "scheduled_retry"].includes(run.status));
      if (cancelled) {
        // Cancelled withdraws it: the chat's own reauthorization never reopens the task, and nothing is left saved.
        expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status, "the task stays cancelled").toBe("cancelled");
        expect(live, "no run").toEqual([]);
        expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "nothing is left saved").toEqual([]);
        return;
      }
      expect(live, "the new owner runs once").toHaveLength(1);
      expect(live[0]!.contextSnapshot?.wakeCommentIds ?? [live[0]!.contextSnapshot?.wakeCommentId],
        "with the person's chat message").toContain(f.commentId);
    } finally { await service.shutdown(); }
  }, 60_000);

  it("a linked chat message parked behind a hold, on a task cancelled while the pass closes parked requests, never reopens it through its reauthorization", async () => {
    const f = await seedHandover();
    const service = chatChannelService(db, { heartbeat, publicBaseUrl: "http://localhost:3100" });
    try {
      await inboundChatMessage(f, service);
      const hold = await openFileHold(f);
      for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
      const [parked] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
      expect(parked?.payload?.parkedBehindRecoveryHoldId, "the chat message is parked behind the hold").toBe(hold.id);
      const refused = new Set((await receiverRuns(f)).map(run => run.id));
      await saveFiles(f, hold);
      // The pass's close-out waits on the task's lock, and the cancellation waits behind it: the close-out finds the task
      // open, then the cancellation commits before the chat's own reauthorization reaches the task.
      await lockQueue(f.issueId,
        () => heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: parked!.id, onError: error => { throw error; } }),
        () => issueService(db).updateForCompany(f.issueId, f.companyId, { status: "cancelled", actorUserId: f.userId }));
      for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status, "the task stays cancelled").toBe("cancelled");
      expect((await receiverRuns(f)).filter(run => !refused.has(run.id)), "no run").toEqual([]);
      expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "nothing is left saved").toEqual([]);
    } finally { await service.shutdown(); }
  }, 60_000);

  it("a linked chat message withdrawn by a cancellation stays withdrawn when a person reopens the task", async () => {
    const f = await seedHandover();
    const service = chatChannelService(db, { heartbeat, publicBaseUrl: "http://localhost:3100" });
    try {
      await inboundChatMessage(f, service);
      const hold = await openFileHold(f);
      for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
      const [saved] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
      expect(saved, "the chat message is saved").toBeDefined();
      const refused = new Set((await receiverRuns(f)).map(run => run.id));
      await issueService(db).updateForCompany(f.issueId, f.companyId, { status: "cancelled", actorUserId: f.userId });
      // A caller other than the recovery sweep reaches the chat's reauthorization first, and ignores its answer.
      await resumeDeferredChatWake(db, { companyId: f.companyId, issueId: f.issueId, requestId: saved!.id, agentId: f.receiverId });
      // A person reopens the task before any sweep: the cancellation no longer shows on it.
      await issueService(db).updateForCompany(f.issueId, f.companyId, { status: "todo", actorUserId: f.userId });
      await saveFiles(f, hold);
      for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
      const [after] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, saved!.id));
      expect(after, "the withdrawn message is settled").toMatchObject({ status: "skipped", error: "task_closed", runId: null });
      expect((await receiverRuns(f)).filter(run => !refused.has(run.id)
        && JSON.stringify(run.contextSnapshot ?? {}).includes(f.commentId)), "the old message never runs").toEqual([]);
    } finally { await service.shutdown(); }
  }, 60_000);

  it.each([["saved before the cancellation", false], ["saved after the cancellation", true]])(
    "a linked chat message without the parked marker, %s: withdrawn with the task, or it keeps the chat's reopen",
    async (_when, afterCancel) => {
    const f = await seedHandover();
    const service = chatChannelService(db, { heartbeat, publicBaseUrl: "http://localhost:3100" });
    try {
      await inboundChatMessage(f, service);
      const hold = await openFileHold(f);
      for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
      const [saved] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
      const { parkedBehindRecoveryHoldId: _marker, ...unmarked } = parseObject(saved!.payload);
      await db.update(agentWakeupRequests).set({ payload: unmarked }).where(eq(agentWakeupRequests.id, saved!.id));
      const refused = new Set((await receiverRuns(f)).map(run => run.id));
      await issueService(db).updateForCompany(f.issueId, f.companyId, { status: "cancelled", actorUserId: f.userId });
      // A message saved after the cancellation (its receipt is newer than the cancellation) is new input, not withdrawn.
      if (afterCancel) await db.update(agentWakeupRequests).set({ createdAt: new Date(Date.now() + 1000) }).where(eq(agentWakeupRequests.id, saved!.id));
      await saveFiles(f, hold);
      for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
      const status = (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status;
      const runs = (await receiverRuns(f)).filter(run => !refused.has(run.id) && ["queued", "running"].includes(run.status));
      if (!afterCancel) {
        expect(status, "the task stays cancelled").toBe("cancelled");
        expect(runs, "no run").toEqual([]);
        expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "nothing is left saved").toEqual([]);
        return;
      }
      expect(status, "the task is reopened").toBe("todo");
      expect(runs, "one run").toHaveLength(1);
      expect(runs[0]!.contextSnapshot?.wakeCommentIds ?? [runs[0]!.contextSnapshot?.wakeCommentId], "with the message").toContain(f.commentId);
    } finally { await service.shutdown(); }
  }, 60_000);

  it("a parked hand-over waiting on an unfinished blocking task keeps one saved request, then runs once", async () => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    // After it was parked, the task gets an unfinished blocking task.
    const [blocking] = await db.insert(issues).values({ companyId: f.companyId, title: "Prerequisite", status: "todo" }).returning();
    await db.insert(issueRelations).values({ companyId: f.companyId, issueId: blocking!.id, relatedIssueId: f.issueId, type: "blocks" });
    await saveFiles(f, hold);
    const before = (await receiverWakes(f)).length;
    for (let i = 0; i < 3; i++) await pass();
    const wakes = await receiverWakes(f);
    expect(wakes.length, "rechecks update the saved request; they add no rows").toBe(before);
    expect(wakes.filter(wake => wake.status === "deferred_issue_execution"), "the hand-over is still saved").toHaveLength(1);
    expect((await receiverRuns(f)).filter(run => run.id !== queued.id), "no run while the blocking task is open").toEqual([]);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, blocking!.id));
    for (let i = 0; i < 3; i++) await pass();
    const after = (await receiverRuns(f)).filter(run => run.id !== queued.id && ["queued", "scheduled_retry"].includes(run.status));
    expect(after, "the hand-over runs once the blocking task is done").toHaveLength(1);
    expect(after[0]!.contextSnapshot?.wakeCommentIds ?? [after[0]!.contextSnapshot?.wakeCommentId]).toContain(f.commentId);
  }, 60_000);

  it("a parked hand-over whose wait a declined confirmation removed still runs once, after a restart", async () => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    const [parked] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
    // During the slow save the request was held for a person's pending decision; the person declined it, which
    // releases every decision-held request of the task by removing its wait.
    await writeDeferredExecutionWait(db, { companyId: f.companyId, requestId: parked!.id, issueId: f.issueId },
      { reason: "decision_pending", message: "Waiting for your decision." }, { replace: true });
    await db.transaction(tx => releaseDecisionHeldExecution(tx, { companyId: f.companyId, issueId: f.issueId }));
    const [released] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked!.id));
    expect(released, "still saved").toMatchObject({ status: "deferred_issue_execution" });
    expect(released!.payload?.executionWait, "the decline removed its wait").toBeUndefined();
    await saveFiles(f, hold);
    // A restarted server: a new service over the same database.
    const restarted = heartbeatService(db);
    for (let i = 0; i < 3; i++) {
      await restarted.resumeDeferredExecutionReceipts({});
      await restarted.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    }
    const after = (await receiverRuns(f)).filter(run => run.id !== queued.id && ["queued", "scheduled_retry"].includes(run.status));
    expect(after, "the hand-over runs once").toHaveLength(1);
    expect(after[0]!.contextSnapshot?.wakeCommentIds ?? [after[0]!.contextSnapshot?.wakeCommentId]).toContain(f.commentId);
  }, 60_000);

  it("another agent's comment while the receiver runs does not join the parked request", async () => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    const [parked] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
    await saveFiles(f, hold);
    // Before the parked hand-over is picked up, the person's fresh message starts the receiver.
    const freshId = randomUUID();
    await db.insert(issueComments).values({ id: freshId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Also check the last line.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, {
      source: "on_demand", triggerDetail: "manual", reason: "issue_commented", payload: { issueId: f.issueId, commentId: freshId },
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: freshId, wakeCommentId: freshId, wakeCommentIds: [freshId] },
    });
    const [running] = (await receiverRuns(f)).filter(run => run.status === "queued");
    expect(running, "the fresh message queued a receiver run").toBeDefined();
    // Dispatch claims it: the run is live and owns the task's execution.
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date() }).where(eq(heartbeatRuns.id, running!.id));
    await db.update(issues).set({ executionRunId: running!.id, status: "in_progress" }).where(eq(issues.id, f.issueId));
    // The sender comments during that run and wakes the receiver.
    const agentCommentId = randomUUID();
    await db.insert(issueComments).values({ id: agentCommentId, companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.senderId, body: "Handing over: count.md has 20 lines so far.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, {
      source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: agentCommentId }, requestedByActorType: "agent", requestedByActorId: f.senderId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: agentCommentId, wakeCommentId: agentCommentId, wakeCommentIds: [agentCommentId] },
    });
    const [still] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked!.id));
    expect(queuedCommentIdsFromWakePayload(still!.payload), "the parked request keeps only the person's note")
      .toEqual([f.commentId]);
  }, 60_000);

  /** The production release of a finished run, with the host callbacks the heartbeat wires (on `on`, a transaction if given). */
  function releaseRun(on: typeof db = db) {
    const preparation = createHeartbeatRunPreparation(db), state = createHeartbeatRunState(db);
    type SeedInput = Parameters<typeof preparation.resolveResponsibleUserIdForRunSeed>[0];
    const issueLock = createPostgresWakeQueueAdapter(on, {
      // As the heartbeat wires it: the port widens the routine env to `unknown`; it always comes from getRoutineEnv below.
      resolveResponsibleUserId: async input => preparation.resolveResponsibleUserIdForRunSeed({ ...input, issueContext: input.issue,
        routineEnvContext: input.routineEnvContext as SeedInput["routineEnvContext"],
        source: input.source as SeedInput["source"], triggerDetail: input.triggerDetail as SeedInput["triggerDetail"] }),
      getRoutineEnv: async input => preparation.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
      resolveSessionBeforeForWakeup: async input => {
        const [agent] = await db.select().from(agents).where(and(eq(agents.id, input.agentId), eq(agents.companyId, input.companyId)));
        return agent ? state.resolveSessionBeforeForWakeup(agent, input.taskKey) : null;
      },
    });
    // Each release here suppresses immediate recovery, so no stranded-work escalation is reached.
    return createReleaseIssueExecution({ issueLock,
      recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined } });
  }

  /** Holds the task's lock until `start()` is waiting on it, then `next()` is waiting behind `start()` (real lock waits). */
  async function lockQueue(issueId: string, start: () => Promise<unknown>, next: () => Promise<unknown>) {
    let first: Promise<unknown> | undefined, second: Promise<unknown> | undefined;
    await db.transaction(async gate => {
      await gate.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
      const [{ pid }] = await gate.execute(sql`select pg_backend_pid() as pid`) as unknown as Array<{ pid: number }>;
      const waiterOn = async (holder: number) => {
        const deadline = Date.now() + 10_000;
        do {
          const [waiter] = await gate.execute(sql`select pid from pg_stat_activity where datname = current_database()
            and pid <> pg_backend_pid() and ${holder}::int = any(pg_blocking_pids(pid))`) as unknown as Array<{ pid: number }>;
          if (waiter) return waiter.pid;
          await gate.execute(sql`select pg_stat_clear_snapshot()`);
        } while (Date.now() < deadline);
        throw new Error("expected lock wait did not occur");
      };
      first = start();
      const firstPid = await waiterOn(pid);
      second = next();
      await waiterOn(firstPid);
    });
    await Promise.all([first, second]);
  }

  it.each([["completes the task without reading it", "done"],
    ["completes the task without reading it, the note it is about also new to the receiver", "done-unseen"],
    ["completes the task while a saved-input pass is between checking the task and admitting the answer", "done-between"],
    ["reads it and replies while a later message waits", "consumed"],
    ["reads it and replies, leaving the task waiting for review with no later message", "review"],
    ["reads it and replies, leaving the task waiting for review behind an unfinished blocking task", "review-blocked"],
    ["ends with the task in progress while another agent's later comment waits", "later-agent"],
    ["ends with the task in progress, and another agent comments before the answer is re-admitted", "later-agent-window"]])(
    "a parked answer about a note, after the hand-over run %s, is neither lost nor in the way", async (_how, scenario) => {
    const done = scenario.startsWith("done"), unseen = scenario === "done-unseen", between = scenario === "done-between";
    const review = scenario.startsWith("review"), blocked = scenario === "review-blocked", laterAgent = scenario === "later-agent";
    const laterWindow = scenario === "later-agent-window";
    const consumed = scenario === "consumed" || review, laterFile = scenario === "consumed";
    const f = await seedHandover();
    const { companyId, issueId, receiverId: agentId, userId } = f;
    // The receiver's earlier turn already received the note the sender's question is about.
    const earlier = randomUUID(), fileId = randomUUID(), before = new Date(Date.now() - 350_000), past = new Date(Date.now() - 265_000);
    await db.insert(issueComments).values({ id: earlier, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Earlier note: what colour?", createdAt: before, updatedAt: before });
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, issueId));
    const first = await queueReceiverWake(f);
    // The receiver's earlier turn received the note the question is about, or (unseen) did not.
    await db.insert(heartbeatRuns).values({ companyId, issueId, nativeIssueId: issueId, agentId, status: "succeeded", runtimeMode: "native",
      createdAt: past, startedAt: past, finishedAt: new Date(past.getTime() + 1000),
      contextSnapshot: unseen ? { issueId } : { issueId, wakeCommentIds: [earlier], wakeCommentId: earlier } });
    const hold = await openFileHold(f);
    await refuseAtGate(f, first.id);
    // The person answers the sender's question while the files are saved, exactly as question-response delivery wakes.
    const [question] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", status: "answered",
      sourceCommentId: earlier, sourceRunId: f.senderRunId, resolvedByUserId: userId, resolvedAt: new Date(), createdByAgentId: f.senderId,
      payload: { version: 1, questions: [{ id: "tone", prompt: "Which tone?", selectionMode: "single", required: true,
        options: [{ id: "green", label: "Green" }] }] } as never,
      result: { version: 1, answers: [{ questionId: "tone", optionIds: ["green"] }] } as never }).returning();
    const interaction = { issueId, interactionId: question!.id, interactionKind: "ask_user_questions", interactionStatus: "answered",
      sourceCommentId: earlier, sourceRunId: f.senderRunId, externalChatContinuation: false, wakeCommentId: earlier,
      wakeCommentIds: [earlier], mutation: "interaction" };
    const key = `question-response:${question!.id}`;
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: interaction,
      idempotencyKey: key, allowRunCoalescing: true, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { ...interaction, taskId: issueId, wakeReason: "issue_commented", source: "issue.interaction.respond" } });
    if (laterFile) {
      // A later message with a file, which the first turn does not take.
      await db.insert(issueComments).values({ id: fileId, companyId, issueId, authorType: "user", authorUserId: userId, body: "Read the attachment." });
      const [asset] = await db.insert(assets).values({ companyId, provider: "local_disk", objectKey: `${companyId}/sample`,
        originalFilename: "sample.png", contentType: "image/png", byteSize: 1, sha256: "0".repeat(64) }).returning();
      await db.insert(issueAttachments).values({ companyId, issueId, assetId: asset!.id, issueCommentId: fileId });
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId, commentId: fileId, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
        contextSnapshot: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId: fileId, wakeCommentId: fileId } });
    }
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution")).toHaveLength(laterFile ? 3 : 2);

    // The files are saved: the hand-over's note runs first, alone.
    await saveFiles(f, hold);
    await pass();
    const [handover] = (await receiverRuns(f)).filter(run => run.status === "queued");
    expect(handover!.contextSnapshot?.wakeCommentIds).toContain(f.commentId);
    expect(handover!.contextSnapshot?.interactionId).not.toBe(question!.id);
    // It starts and takes its first turn.
    await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", runtimeModeResolvedAt: new Date(), nativeIssueId: issueId,
      startedAt: new Date() }).where(eq(heartbeatRuns.id, handover!.id));
    await db.update(issues).set({ executionRunId: handover!.id, status: "in_progress" }).where(eq(issues.id, issueId));
    await db.update(agentWakeupRequests).set({ status: "claimed", claimedAt: new Date() }).where(eq(agentWakeupRequests.id, handover!.wakeupRequestId!));
    expect(await claimFirstTurnQueuedInput(db, { companyId, issueId, agentId, runId: handover!.id })).toBeNull();
    await appendHeartbeatRunEvent(db, { companyId, agentId, runId: handover!.id, eventType: "turn.accepted", stream: "system", level: "info",
      message: "turn accepted" });
    if (consumed) {
      // A pass while the run is live, then the receiver reads the answer (as GET /issues/:id/interactions records) and replies.
      await pass();
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      await recordInteractionResponseRead(db, { companyId, agentId, runId: handover!.id, issue: task!, interactions: [question!] });
      await db.insert(issueComments).values({ companyId, issueId, createdByRunId: handover!.id, authorAgentId: agentId, authorType: "agent",
        body: "I read the answer and will use green." });
    }
    let blocking: typeof issues.$inferSelect | undefined;
    if (blocked) {
      [blocking] = await db.insert(issues).values({ companyId, title: "Prerequisite", status: "todo" }).returning();
      await db.insert(issueRelations).values({ companyId, issueId: blocking!.id, relatedIssueId: issueId, type: "blocks" });
    }
    const laterId = randomUUID();
    /** Another agent's comment to the receiver, exactly as comment delivery wakes it. */
    const laterAgentComment = async () => {
      await db.insert(issueComments).values({ id: laterId, companyId, issueId, authorType: "agent", authorAgentId: f.senderId,
        body: "One later note." });
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId, commentId: laterId }, requestedByActorType: "agent", requestedByActorId: f.senderId,
        contextSnapshot: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId: laterId,
          wakeCommentId: laterId, wakeCommentIds: [laterId] } });
      expect((await receiverWakes(f)).some(wake => wake.status === "deferred_issue_execution" && wake.requestedByActorType === "agent"),
        "the later comment waits").toBe(true);
    };
    // Another agent comments while the receiver runs: its wake waits behind the run, after the parked answer.
    if (laterAgent) await laterAgentComment();
    const answer = () => receiverWakes(f).then(wakes => wakes.find(wake => wake.idempotencyKey === key)!);
    // The run ends: the task is done (without reading the answer), waits for review, or stays in progress.
    const end = async (on: typeof db) => {
      await on.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, handover!.id));
      await on.update(agentWakeupRequests).set({ status: "succeeded", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, handover!.wakeupRequestId!));
      await on.insert(nativeRunFinalizations).values({ companyId, issueId, runId: handover!.id, phase: "committed" });
      if (done) await on.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, issueId));
      if (review) await on.update(issues).set({ status: "in_review" }).where(eq(issues.id, issueId));
    };
    const release = (on: typeof db = db) => releaseRun(on)({ companyId, runId: handover!.id, now: new Date(), suppressImmediateRecovery: true });
    if (between) {
      // A saved-input pass for the answer finds the task still in progress; the run then commits Done and its release
      // before that pass admits the answer. Each waits on the task's lock in that order.
      const answerId = (await answer()).id;
      await lockQueue(issueId,
        () => heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: answerId, onError: error => { throw error; } }),
        () => db.transaction(async tx => {
          await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
          await end(tx as unknown as typeof db);
          await release(tx as unknown as typeof db);
        }));
    } else {
      await end(db);
      expect(Boolean(await readQueuedInteractionResponse(db, companyId, issueId, (await answer()).payload)), "the answer is owed").toBe(!consumed);
      await release();
    }
    // Another agent comments after the release, before any pass re-admits the parked answer: no run holds the task.
    if (laterWindow) await laterAgentComment();
    for (let i = 0; i < 3; i++) await pass();

    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const next = (await receiverRuns(f)).filter(run => run.status === "queued");
    if (review) {
      // Consuming the answer stands in for its continuation's checkout: no run, and no false review wait.
      expect(next, "no second run for an answer already read").toEqual([]);
      if (blocked) {
        expect((await task()).status, "a refused checkout leaves the task as it was").toBe("in_review");
        expect((await answer()).status, "and keeps the answer's receipt").toBe("deferred_issue_execution");
        // The blocking task finishes: the next pass settles it.
        await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, blocking!.id));
        await pass();
        expect((await receiverRuns(f)).filter(run => run.status === "queued"), "still no second run").toEqual([]);
      }
      expect((await task()).status, "the review wait is cleared").toBe("in_progress");
      expect((await answer()).status, "the consumed answer is settled").toBe("cancelled");
      expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "nothing is left saved").toEqual([]);
      return;
    }
    // Exactly one next run, and it passes the dispatch gate.
    expect(next, "one next run").toHaveLength(1);
    const gate = await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId, runId: next[0]!.id, now: new Date(),
      expectedStatus: "queued" });
    expect(gate.outcome, "and it can start").toBe("not_stale");
    if (laterFile) {
      expect(next[0]!.contextSnapshot?.wakeCommentIds, "the later message runs").toContain(fileId);
      expect((await answer()).status, "the consumed answer is settled").toBe("cancelled");
    } else {
      expect(next[0]!.contextSnapshot?.interactionId, "the unread answer runs first").toBe(question!.id);
      if (unseen) expect(next[0]!.contextSnapshot?.wakeCommentIds, "with the note it is about").toContain(earlier);
      expect((await task()).status, "the task is reopened to continue").toBe("in_progress");
    }
    const saved = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
    if ((laterAgent || laterWindow) && !(next[0]!.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(laterId)) {
      expect(saved.map(wake => queuedCommentIdsFromWakePayload(wake.payload)), "the later comment waits its turn").toEqual([[laterId]]);
    } else expect(saved, "nothing is left saved").toEqual([]);
  }, 60_000);

  it("a parked hand-over left with an earlier owner does not hold back the current owner's next message", async () => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    const [parked] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
    expect(parked, "the hand-over is parked").toBeDefined();
    // The files are saved and the hold is settled (cancelled); no pass has re-admitted the hand-over yet.
    await saveFiles(f, hold);
    const settledAt = new Date();
    await db.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled", resolvedAt: settledAt, updatedAt: settledAt,
      resolutionNote: "Cancelled." }).where(eq(issueRecoveryActions.id, hold.id));
    // The person hands the task on to a third agent, whose run is live when the person writes again.
    const thirdId = randomUUID(), runId = randomUUID(), messageId = randomUUID();
    await db.insert(agents).values({ id: thirdId, companyId: f.companyId, name: "Third", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, issueId: f.issueId, agentId: thirdId,
      status: "running", startedAt: new Date(), contextSnapshot: { issueId: f.issueId } });
    await db.update(issues).set({ assigneeAgentId: thirdId, status: "in_progress", executionRunId: runId }).where(eq(issues.id, f.issueId));
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Please also add a heading." });
    await heartbeat.wakeup(thirdId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } });
    // Its run ends; the release promotes its message, past the receiver's parked hand-over.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await releaseRun()({ companyId: f.companyId, runId, now: new Date(), suppressImmediateRecovery: true });
    const next = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.agentId, thirdId), eq(heartbeatRuns.status, "queued"))));
    expect(next.map(run => run.contextSnapshot?.wakeCommentIds), "the new owner's message runs").toEqual([[messageId]]);
  }, 60_000);

  it("a person's message parked behind a hold that is then cancelled runs once", async () => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Also add a heading to count.md.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, {
      source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] },
    });
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution")).toHaveLength(1);
    // Its files are saved, and the hold is then cancelled instead of resolved (as a superseding failure or an
    // operator records it); no other hold remains.
    await saveFiles(f, hold);
    const now = new Date();
    await db.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled", resolvedAt: now, updatedAt: now,
      resolutionNote: "Cancelled." }).where(eq(issueRecoveryActions.id, hold.id));
    expect(await getExecutionBlocker(db, f.companyId, f.issueId), "nothing else holds the task").toBeNull();
    for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    const runs = (await receiverRuns(f)).filter(run => run.status === "queued");
    expect(runs, "the message runs once").toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.wakeCommentIds).toContain(messageId);
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
  }, 60_000);

  it("a person's message parked behind a hold, on a task cancelled with it, is closed out and never runs", async () => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Also add a heading to count.md.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, {
      source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] },
    });
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const [parked] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
    expect(parked, "the message is parked").toBeDefined();
    const runsBefore = (await receiverRuns(f)).map(run => run.id);
    // The files are saved, then the task is cancelled, and its hold with it.
    await saveFiles(f, hold);
    const now = new Date();
    await db.update(issues).set({ status: "cancelled", cancelledAt: now }).where(eq(issues.id, f.issueId));
    await db.update(issueRecoveryActions).set({ status: "cancelled", outcome: "cancelled", resolvedAt: now, updatedAt: now })
      .where(eq(issueRecoveryActions.id, hold.id));
    for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    expect((await receiverRuns(f)).filter(run => !runsBefore.includes(run.id)), "no run on a cancelled task").toEqual([]);
    const [closed] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked!.id));
    expect(closed, "recorded as closed out").toMatchObject({ status: "cancelled", runId: null,
      error: "Deferred execution wake no longer applies to a terminal task" });
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status, "the task stays cancelled").toBe("cancelled");
  }, 60_000);

  it.each([["completed by the receiver's own run", "agent", "done", false], ["completed by a person after the message", "user", "done", false],
    ["cancelled by a person", "user", "cancelled", false], ["cancelled by a person while the receiver is paused", "user", "cancelled", true]] as const)(
    "a person's message parked behind a hold, on a task %s before the files are saved: done reopens it once, cancelled never revives it",
    async (_how, actorType, closed, paused) => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Also add a heading to count.md.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, {
      source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] },
    });
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const [parked] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
    expect(parked?.payload?.parkedBehindRecoveryHoldId, "the message is parked behind the hold").toBe(hold.id);
    // On the cancelled task, the sender's later comment to the receiver is saved behind the hold too.
    let agentWakeId: string | undefined;
    if (closed === "cancelled") {
      const commentId = randomUUID();
      await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId, authorType: "agent",
        authorAgentId: f.senderId, body: "Status from the sender.", createdAt: new Date() });
      await heartbeat.wakeup(f.receiverId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        payload: { issueId: f.issueId, commentId, mutation: "comment", interruptedRunId: f.senderRunId },
        requestedByActorType: "agent", requestedByActorId: f.senderId,
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } });
      for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
      agentWakeId = (await receiverWakes(f)).find(wake => wake.status === "deferred_issue_execution" && wake.requestedByActorType === "agent")?.id;
      expect(agentWakeId, "the sender's comment is saved behind the hold").toBeDefined();
    }
    // The receiver is paused (its saved input waits for the Resume), then the task is cancelled: no Resume is needed.
    if (paused) await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.receiverId));
    const runsBefore = (await receiverRuns(f)).map(run => run.id);
    // The task is closed through the task service, by the receiver or by a person.
    await issueService(db).updateForCompany(f.issueId, f.companyId, { status: closed,
      ...(actorType === "user" ? { actorUserId: f.userId } : { actorAgentId: f.receiverId }) });
    await saveFiles(f, hold);
    if (closed === "cancelled") {
      // The box is released and the recovery worker settles the hold.
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
        .where(eq(environmentLeases.id, f.leaseId));
      await settleUnrecoverableExecutions(db);
    }
    for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const runs = (await receiverRuns(f)).filter(run => !runsBefore.includes(run.id));
    expect((await db.select().from(issueComments).where(eq(issueComments.id, messageId))), "the message stays visible").toHaveLength(1);
    if (closed === "done") {
      // Done completes the work; it does not withdraw a message the receiver never read: it reopens the task and runs once.
      expect(task!.status, "the task is reopened").toBe("todo");
      expect(runs, "one run").toHaveLength(1);
      expect(runs[0]!.contextSnapshot?.wakeCommentIds, "with the message").toContain(messageId);
      const gate = await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId: f.companyId, runId: runs[0]!.id,
        now: new Date(), expectedStatus: "queued" });
      expect(gate.outcome, "and it can start").toBe("not_stale");
      return;
    }
    // Cancelled withdraws it: the task stays cancelled, nothing runs, and nothing is left saved.
    expect(task!.status, "the task stays cancelled").toBe("cancelled");
    expect(runs, "no run").toEqual([]);
    const [after] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked!.id));
    expect(after, "the request is closed out").toMatchObject({ status: "cancelled", runId: null,
      error: "Deferred execution wake no longer applies to a terminal task" });
    const [agentAfter] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, agentWakeId!));
    expect(agentAfter, "and so is the sender's comment").toMatchObject({ status: "cancelled", runId: null });
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "nothing is left saved").toEqual([]);
  }, 60_000);

  it("a parked hand-over discarded while the resumer waits for the task lock does not reopen the done task", async () => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    const [parked] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
    expect(parked, "the hand-over is parked").toBeDefined();
    await saveFiles(f, hold);
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.issueId));
    // A person discards the parked note: the discard holds the task lock while the resumer reaches for it.
    let release!: () => void, locked!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    const holding = new Promise<void>(resolve => { locked = resolve; });
    const discard = db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("update");
      locked();
      await gate;
      await tx.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date(), updatedAt: new Date(),
        error: "Queued message discarded before dispatch" }).where(eq(agentWakeupRequests.id, parked!.id));
    });
    await holding;
    const resumer = heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: parked!.id });
    await expect.poll(async () => Number((await db.execute(sql`select count(*)::int as waiting from pg_locks
      where not granted and locktype in ('transactionid', 'tuple')`))[0]?.waiting ?? 0), { timeout: 10_000, interval: 25 })
      .toBeGreaterThan(0);
    release();
    await discard;
    await resumer;
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status, "the task stays done").toBe("done");
    expect((await receiverRuns(f)).filter(run => run.status === "queued"), "no run").toEqual([]);
    // Nor does any later pass hand the discarded note on.
    for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe("done");
    const carriers = (await receiverRuns(f)).filter(run => ["queued", "scheduled_retry", "running"].includes(run.status)
      && JSON.stringify(run.contextSnapshot ?? {}).includes(f.commentId));
    expect(carriers, "no run or retry carries the discarded note").toEqual([]);
  }, 60_000);

  it.each([["while its files are still being saved", false], ["after its files are saved", true]])(
    "a parked hand-over note the person discards %s is never carried by a later run or retry", async (_when, savedFirst) => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    const [parked] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
    expect(parked, "the hand-over is parked").toBeDefined();
    if (savedFirst) await saveFiles(f, hold);
    // The person discards the parked note from the task's queue, through the board's discard use case.
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const references = issueReferenceService(db), externalObjects = externalObjectService(db, { enabled: async () => false });
    await createQueuedCommentQueue(db, {
      syncCommentReferences: (commentId, tx) => references.syncComment(commentId, tx),
      deleteCommentReferenceSource: (commentId, tx) => references.deleteCommentSource(commentId, tx),
      syncCommentExternalObjectsSafely: (commentId, tx) => externalObjects.syncCommentSafely(commentId, tx),
    }).discardQueuedComment({
      issue: { id: task!.id, companyId: task!.companyId, assigneeAgentId: task!.assigneeAgentId, executionRunId: task!.executionRunId ?? null },
      actor: { actorType: "user", actorId: f.userId, agentId: null, runId: null, agentApiKeyId: null }, commentId: f.commentId,
      queueId: parked!.id,
      now: new Date(), logActivity: true,
    });
    expect((await db.select().from(issueComments).where(eq(issueComments.id, f.commentId))), "the note is gone").toEqual([]);
    if (!savedFirst) await saveFiles(f, hold);
    for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    const later = (await receiverRuns(f)).filter(run => run.id !== queued.id);
    expect(later.filter(run => JSON.stringify(run.contextSnapshot ?? {}).includes(f.commentId)),
      "no later run or retry carries the discarded note").toEqual([]);
    // A run that continues the task builds its context without the discarded note, so it cannot fail for it and ask
    // for a Retry.
    for (const run of later.filter(run => ["queued", "scheduled_retry"].includes(run.status)))
      await expect(buildExecutionContinuation({ db, companyId: f.companyId, issueId: f.issueId, agentId: f.receiverId,
        context: run.contextSnapshot ?? {}, summary: null, exposeLowTrustRaw: false }), "its context builds").resolves.toBeDefined();
  }, 60_000);

  it.each([["after the parked hand-over is admitted", true], ["just before the parked hand-over is admitted", false]])(
    "a Retry pressed as the hold settles, %s, never starts a second run beside it", async (_when, admittedFirst) => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await refuseAtGate(f, queued.id);
    await saveFiles(f, hold);
    if (admittedFirst) await pass();
    // The person presses Retry on the run the page shows (the one the gate refused), as the task Retry route does.
    const receipt = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: f.userId,
      idempotencyKey: randomUUID(), observedRunId: queued.id });
    // Once the parked hand-over has its run, the page's run is no longer the task's latest: the Retry is stale.
    // Before, the Retry is accepted, and the hand-over waits behind its run.
    expect(receipt, admittedFirst ? "the Retry is stale" : "the Retry is accepted")
      .toMatchObject(admittedFirst ? { accepted: false, stale: true } : { accepted: true, stale: false });
    if (receipt.accepted && receipt.requestId) await heartbeat.resumeTaskRetry(f.companyId, receipt.requestId);
    for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    const live = (await receiverRuns(f)).filter(run => ["queued", "running", "scheduled_retry"].includes(run.status));
    expect(live, "one run").toHaveLength(1);
    // The hand-over is in that run, or saved for the turn after it: never lost, never a second run beside it.
    const carried = ((live[0]!.contextSnapshot?.wakeCommentIds ?? []) as string[]).includes(f.commentId);
    const waiting = (await receiverWakes(f)).some(wake => wake.status === "deferred_issue_execution"
      && queuedCommentIdsFromWakePayload(wake.payload).includes(f.commentId));
    expect(carried || waiting, "the hand-over runs in it or waits for the next turn").toBe(true);
  }, 60_000);

  it("a hold whose saving gives up does not leave the hand-over waiting silently", async () => {
    const f = await seedHandover();
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ runId: queued.id, companyId: f.companyId,
      now: new Date(), expectedStatus: "queued" });
    const [current] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold.id));
    const state = readSystemRecovery(current!.evidence)!;
    await db.update(issueRecoveryActions).set({ evidence: { ...current!.evidence,
      systemRecovery: { ...state, state: "exhausted", revision: state.revision + 1 } } }).where(eq(issueRecoveryActions.id, hold.id));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    // Not silent: the person is told once that the request is kept and Retry continues it.
    expect(await retryNotices(f)).toHaveLength(1);
    expect((await retryNotices(f))[0]).not.toMatch(/press Retry/);
    expect((await receiverRuns(f)).filter(run => run.status !== "cancelled")).toEqual([]);
  }, 60_000);
});
