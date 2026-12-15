import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, environments, heartbeatRuns, issueComments, issueRecoveryActions, issues, issueThreadInteractions,
  nativeRunFinalizations, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { parseObject } from "../adapters/utils.js";
import { queuedCommentIdsFromRunContext } from "../lib/queued-comment-context.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { adoptSystemRecovery } from "../services/system-recovery.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { PARKED_BEHIND_RECOVERY_HOLD_KEY } from "../services/deferred-execution-notifications.js";

// Another agent comments on a task while the previous owner's stopped native run
// still holds its files. The comment's wake to the task's owner is saved behind
// that hold. The hold then settles (the files are saved and the hold is
// resolved). A live task's leftover row, field for field. Real PostgreSQL, the
// production wake queue, file-hold producer and adoption, recovery settlement and
// the deferred-receipt and stranded-work passes.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("another agent's comment saved behind a stopped run's hold", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("settled-hold-agent-comment-");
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

  const receiverRuns = (f: Handover) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    eq(heartbeatRuns.agentId, f.receiverId))).orderBy(asc(heartbeatRuns.createdAt));
  const receiverWakes = (f: Handover) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.receiverId)));

  const pass = () => heartbeat.resumeDeferredExecutionReceipts({});
  const refuseAtGate = async (f: Handover, runId: string) => createPostgresRunDispatchAdapter(db)
    .cancelStaleQueuedRun({ runId, companyId: f.companyId, now: new Date(), expectedStatus: "queued" });

  /** Another agent's comment to the new owner, saved behind the hold: a live task's leftover wake, field for field. */
  async function savedAgentComment(f: Handover, reason = "issue_commented") {
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.senderId, body: "Status from the sender.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, { source: "automation", triggerDetail: "system", reason,
      payload: { issueId: f.issueId, commentId, mutation: "comment", interruptedRunId: f.senderRunId },
      requestedByActorType: "agent", requestedByActorId: f.senderId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: reason,
        commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } });
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const saved = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution" && wake.requestedByActorType === "agent");
    expect(saved, "the comment's wake is saved behind the hold").toHaveLength(1);
    expect(saved[0]).toMatchObject({ requestedByActorType: "agent", runId: null });
    expect(saved[0]!.payload?.executionWait).toMatchObject({ reason: "execution_recovery" });
    return { commentId, wakeId: saved[0]!.id };
  }
  /** The recovery worker settles the hold, then the deferred-receipt and stranded-work passes run a few times. */
  const settleAndPass = async (f: Handover) => {
    for (let i = 0; i < 3; i++) {
      await settleUnrecoverableExecutions(db); await pass();
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    }
  };

  /**
   * The gate now parks a person's own message behind another agent's stopped run as execution recovery, with the
   * parked marker (the hand-over fix). Stored data can still hold the earlier shape, "owner changed" with no marker:
   * the tests below that are about that shape seed it explicitly.
   */
  async function asStoredOwnerChanged(wake: typeof agentWakeupRequests.$inferSelect) {
    const payload = { ...parseObject(wake.payload) };
    delete payload[PARKED_BEHIND_RECOVERY_HOLD_KEY];
    payload.executionWait = { ...parseObject(payload.executionWait), reason: "source_unavailable",
      message: "The previous execution has not finished or its owner changed. Your message is saved." };
    const [stored] = await db.update(agentWakeupRequests).set({ payload }).where(eq(agentWakeupRequests.id, wake.id)).returning();
    return stored!;
  }

  it("another agent's comment saved behind the hold reaches the new owner once, after the files are saved", async () => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const { commentId, wakeId } = await savedAgentComment(f);
    await saveFiles(f, hold);
    // The save's cleanup then releases the sender's box.
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(eq(environmentLeases.id, f.leaseId));
    await settleAndPass(f);
    const [settled] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold.id));
    expect(settled!.status, "the hold settled").not.toMatch(/^(active|escalated)$/);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(wake!.status, "the saved comment is not left deferred once its hold settled").not.toBe("deferred_issue_execution");
    const runs = (await receiverRuns(f)).filter(run => run.status === "queued");
    expect(runs, "the new owner gets one run").toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.wakeCommentIds ?? [runs[0]!.contextSnapshot?.wakeCommentId]).toContain(commentId);
    await settleAndPass(f);
    expect((await receiverRuns(f)).filter(run => run.status === "queued"), "and only one").toHaveLength(1);
  }, 60_000);

  it("while the new owner's on-demand wakes are off, the release starts nothing; once they are on again, the comment runs once", async () => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const { commentId, wakeId } = await savedAgentComment(f);
    const setWakeOnDemand = (on: boolean) => db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: on, maxConcurrentRuns: 1 } } })
      .where(eq(agents.id, f.receiverId));
    // The comment was admitted; on-demand wakes are then turned off before the save completes.
    await setWakeOnDemand(false);
    const before = (await receiverRuns(f)).length;
    await saveFiles(f, hold);
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(eq(environmentLeases.id, f.leaseId));
    await settleUnrecoverableExecutions(db);
    // The worker's passes for the saved request, then the general passes.
    for (let i = 0; i < 3; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: wakeId });
    await settleAndPass(f);
    expect((await receiverRuns(f)).length, "no run, as ordinary admission would refuse it").toBe(before);
    const [waiting] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(waiting, "the comment stays saved").toMatchObject({ status: "deferred_issue_execution", runId: null });
    await setWakeOnDemand(true);
    for (let i = 0; i < 3; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: wakeId });
    await settleAndPass(f);
    const runs = (await receiverRuns(f)).slice(before);
    expect(runs, "it runs once").toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.wakeCommentIds ?? [runs[0]!.contextSnapshot?.wakeCommentId]).toContain(commentId);
  }, 60_000);

  it("a person's earlier saved message is never promoted by the release for the agent's comment behind it", async () => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    // The person writes to the new owner first; the other agent comments after.
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Also add a heading to count.md.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } }).catch(() => undefined);
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const [person] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution" && wake.requestedByActorType === "user");
    expect(person, "the person's message is saved").toBeDefined();
    const { wakeId } = await savedAgentComment(f);
    // The receiver stops being woken on demand; then the files are saved, the hold settles and the box is released.
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: false, maxConcurrentRuns: 1 } } }).where(eq(agents.id, f.receiverId));
    await saveFiles(f, hold);
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(eq(environmentLeases.id, f.leaseId));
    await settleUnrecoverableExecutions(db);
    const before = (await receiverRuns(f)).map(run => run.id);
    // The worker's pass for the agent's comment alone.
    for (let i = 0; i < 3; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: wakeId });
    const started = (await receiverRuns(f)).filter(run => !before.includes(run.id));
    expect(started.filter(run => JSON.stringify(run.contextSnapshot ?? {}).includes(messageId)),
      "no run carries the person's message").toEqual([]);
    expect(started.length, "at most the agent's comment starts").toBeLessThanOrEqual(1);
    const [personAfter] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, person!.id));
    expect(personAfter, "the person's message is not promoted outside its own path").toMatchObject({
      status: "deferred_issue_execution", runId: null });
    expect(wakeId).toBeDefined();
  }, 60_000);

  it.each([["cancelled", "agent"], ["cancelled", "general"], ["done", "agent"], ["done", "general"]] as const)(
    "a person's message a Pause saved, on a task %s meanwhile (%s pass first), is not started by the release; the agent's comment follows the drain's rule",
    async (closed, order) => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Also add a heading to count.md.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } }).catch(() => undefined);
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const [saved] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution" && wake.requestedByActorType === "user");
    const person = await asStoredOwnerChanged(saved!);
    expect(person!.payload?.executionWait).toMatchObject({ reason: "source_unavailable", recoveryActionId: hold.id });
    // Saved by a Pause and refused at Resume by the hold: the refusal replaced the reason and kept the Pause marks.
    await db.update(agentWakeupRequests).set({ payload: { ...person!.payload, executionWait: {
      ...parseObject(person!.payload?.executionWait), savedAtPauseStop: true, trigger: "pause_lifted" } } }).where(eq(agentWakeupRequests.id, person!.id));
    const { wakeId } = await savedAgentComment(f);
    // The board closes the task through the task service.
    await issueService(db).updateForCompany(f.issueId, f.companyId, { status: closed, actorUserId: f.userId });
    await saveFiles(f, hold);
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(eq(environmentLeases.id, f.leaseId));
    await settleUnrecoverableExecutions(db);
    const before = (await receiverRuns(f)).length;
    if (order === "agent") for (let i = 0; i < 3; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: wakeId });
    await settleAndPass(f);
    expect((await receiverRuns(f)).length, "no run on a closed task").toBe(before);
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe(closed);
    const [personAfter] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, person!.id));
    expect(personAfter, "the person's message is not started").toMatchObject({ status: "deferred_issue_execution", runId: null });
    const [agentAfter] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(agentAfter, "the agent's comment is closed out by the drain's rule").toMatchObject({ status: "cancelled", runId: null,
      error: "Deferred execution wake no longer applies to a terminal task" });
  }, 60_000);

  /** A person's message to the new owner saved behind the hold ("owner changed"), then the other agent's comment. */
  async function personThenAgent(f: Handover) {
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Also add a heading to count.md.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } }).catch(() => undefined);
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const [saved] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution" && wake.requestedByActorType === "user");
    const person = await asStoredOwnerChanged(saved!);
    expect(person.payload?.executionWait).toMatchObject({ reason: "source_unavailable" });
    return { messageId, person, ...await savedAgentComment(f) };
  }
  const settleHold = async (f: Handover, hold: typeof issueRecoveryActions.$inferSelect) => {
    await saveFiles(f, hold);
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(eq(environmentLeases.id, f.leaseId));
    await settleUnrecoverableExecutions(db);
  };
  const carries = (run: typeof heartbeatRuns.$inferSelect, id: string) => queuedCommentIdsFromRunContext(run.contextSnapshot).includes(id);

  it.each((["predates", "follows", "is a system stop, not"] as const).flatMap(bound =>
    (["agent", "hint", "general"] as const).map(order => [bound, order] as const)))(
    "the hint's own run: when the person's message %s a person's Stop of it (%s pass first), the release sends it only where that hint's resumer would",
    async (bound, order) => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const { messageId, person, wakeId } = await personThenAgent(f);
    // A later person's message waits on a different hold, of another run of the task that has since settled.
    const laterId = randomUUID();
    await db.insert(issueComments).values({ id: laterId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Please check these too." });
    const context = { issueId: f.issueId, taskId: f.issueId, commentId: laterId, wakeCommentId: laterId, wakeCommentIds: [laterId],
      source: "issue.comment", wakeReason: "issue_commented" };
    const [later] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.receiverId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: f.userId, payload: { issueId: f.issueId, commentId: laterId, _paperclipWakeContext: context,
        executionWait: { reason: "execution_recovery", recoveryActionId: hold.id } } }).returning();
    await settleHold(f, hold);
    const base = Date.now(), personAt = new Date(base - 6000);
    const stopAt = new Date(personAt.getTime() + (bound === "follows" ? -600 : 600));
    const otherRunId = randomUUID(), otherHoldId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: otherRunId, companyId: f.companyId, agentId: f.receiverId, issueId: f.issueId,
      contextSnapshot: { issueId: f.issueId }, status: "cancelled", runtimeMode: "legacy", invocationSource: "assignment",
      createdAt: new Date(base - 12_000), startedAt: new Date(base - 11_000), finishedAt: new Date(base - 5000),
      resultJson: { stopReason: "cancelled", cancellation: bound === "is a system stop, not"
        ? { source: "control_plane", initiator: { type: "system" }, expected: true, recordedAt: stopAt.toISOString(), reason: "Stop requested" }
        : { source: "operator", initiator: { type: "user", id: f.userId }, expected: true, recordedAt: stopAt.toISOString(), reason: "Stop requested" } } });
    await db.insert(issueRecoveryActions).values({ id: otherHoldId, companyId: f.companyId, sourceIssueId: f.issueId, kind: hold.kind,
      cause: hold.cause, fingerprint: randomUUID(), nextAction: "Recovery settled", status: "resolved", outcome: "restored",
      resolvedAt: new Date(), createdAt: new Date(base - 4800), evidence: { runId: otherRunId } });
    await db.update(agentWakeupRequests).set({ requestedAt: personAt }).where(eq(agentWakeupRequests.id, person.id));
    await db.update(agentWakeupRequests).set({ requestedAt: new Date(base - 3000) }).where(eq(agentWakeupRequests.id, wakeId));
    await db.update(agentWakeupRequests).set({ requestedAt: new Date(base - 1000), payload: { ...later!.payload,
      executionWait: { reason: "execution_recovery", recoveryActionId: otherHoldId } } }).where(eq(agentWakeupRequests.id, later!.id));
    const before = (await receiverRuns(f)).map(run => run.id);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId,
      requestId: order === "agent" ? wakeId : order === "hint" ? later!.id : undefined });
    const started = (await receiverRuns(f)).filter(run => !before.includes(run.id));
    const [personAfter] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, person.id));
    if (bound === "predates") {
      // Old input never undoes that Stop: the hint's resumer holds it back, and so does the release.
      expect(started.filter(run => carries(run, messageId)), "the person's message is not sent").toEqual([]);
      expect(personAfter).toMatchObject({ status: "deferred_issue_execution", runId: null });
    } else {
      expect(started, "one run").toHaveLength(1);
      expect(carries(started[0]!, messageId), "the person's message goes first").toBe(true);
    }
  }, 60_000);

  it("a person's message a Pause saved whose admission is refused at the release (its owner paused again) does not let the agent's comment run ahead; after the Resume it goes first, then the comment once",
    async () => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const { messageId, person, commentId, wakeId } = await personThenAgent(f);
    await db.update(agentWakeupRequests).set({ payload: { ...person.payload, executionWait: {
      ...parseObject(person.payload?.executionWait), savedAtPauseStop: true, trigger: "pause_lifted" } } }).where(eq(agentWakeupRequests.id, person.id));
    await settleHold(f, hold);
    const before = (await receiverRuns(f)).map(run => run.id);
    // The owner is paused again when the release comes: admission refuses the person's message and rewrites its wait.
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.receiverId));
    for (let i = 0; i < 3; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: wakeId });
    await settleAndPass(f);
    expect((await receiverRuns(f)).filter(run => !before.includes(run.id)), "nothing runs while paused").toEqual([]);
    const [refused] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, person.id));
    expect(refused, "the person's message stays saved").toMatchObject({ status: "deferred_issue_execution", runId: null });
    const [waiting] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(waiting, "the agent's comment waits").toMatchObject({ status: "deferred_issue_execution", runId: null });
    // Resumed: the worker visits the agent's comment first again.
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.receiverId));
    for (let i = 0; i < 3; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: wakeId });
    await settleAndPass(f);
    const [first, ...others] = (await receiverRuns(f)).filter(run => !before.includes(run.id));
    expect(others, "one run at a time").toEqual([]);
    expect(first && carries(first, messageId), "the person's message goes first").toBe(true);
    if (!carries(first!, commentId)) {
      await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, first!.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
      for (let i = 0; i < 3; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: wakeId });
      await settleAndPass(f);
    }
    const runs = (await receiverRuns(f)).filter(run => !before.includes(run.id));
    expect(runs.filter(run => carries(run, messageId)), "the person's message runs once").toHaveLength(1);
    expect(runs.filter(run => carries(run, commentId)), "then the agent's comment runs once").toHaveLength(1);
  }, 60_000);

  const shapes = ["no resumer", "a Pause saved it", "a later person's message waits on the resolved hold"] as const;
  it.each(shapes.flatMap(shape => (["agent", "person", "general"] as const).map(order => [shape, order] as const)))(
    "a person's earlier message waiting as 'owner changed' (%s; %s pass first): taken first only where a resumer takes it, never stranding the agent's comment",
    async (shape, order) => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    /** A person's message to the new owner, saved behind the hold as the gate saves it ("owner changed"). */
    const personMessage = async (body: string) => {
      const id = randomUUID();
      await db.insert(issueComments).values({ id, companyId: f.companyId, issueId: f.issueId, authorType: "user",
        authorUserId: f.userId, body, createdAt: new Date() });
      await heartbeat.wakeup(f.receiverId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        payload: { issueId: f.issueId, commentId: id }, requestedByActorType: "user", requestedByActorId: f.userId,
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: id, wakeCommentId: id, wakeCommentIds: [id] } }).catch(() => undefined);
      for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
      const [wake] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"
        && JSON.stringify(wake.payload ?? {}).includes(id));
      expect(wake, "the person's message is saved").toBeDefined();
      return { id, wake: wake! };
    };
    const setWait = async (wake: typeof agentWakeupRequests.$inferSelect, patch: Record<string, unknown>) => {
      const [current] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id));
      await db.update(agentWakeupRequests).set({ payload: { ...current!.payload,
        executionWait: { ...parseObject(current!.payload?.executionWait), ...patch } } }).where(eq(agentWakeupRequests.id, wake.id));
    };
    const { id: messageId, wake: parkedPerson } = await personMessage("Also add a heading to count.md.");
    const person = await asStoredOwnerChanged(parkedPerson);
    // Behind another agent's stopped run it waits as "owner changed", which no saved-request resumer selects by itself.
    expect(person.payload?.executionWait).toMatchObject({ reason: "source_unavailable", recoveryActionId: hold.id });
    // Saved by a Pause and refused at Resume by the hold: the refusal replaced the reason and kept the Pause marks.
    if (shape === "a Pause saved it") await setWait(person, { savedAtPauseStop: true, trigger: "pause_lifted" });
    const { commentId, wakeId } = await savedAgentComment(f);
    // A later person's message that waits on the hold itself: once the hold resolves, its resumer takes the owner's
    // oldest saved person message first.
    const later = shape === "a later person's message waits on the resolved hold" ? await personMessage("And a footer.") : null;
    if (later) await setWait(later.wake, { reason: "execution_recovery", recoveryActionId: hold.id });
    await saveFiles(f, hold);
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(eq(environmentLeases.id, f.leaseId));
    await settleUnrecoverableExecutions(db);
    const before = (await receiverRuns(f)).map(run => run.id);
    const passes = async () => {
      for (let i = 0; i < 3; i++) {
        if (order === "general") await pass();
        else await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: order === "agent" ? wakeId : person.id });
      }
      // Then the worker's passes for each saved request, and the general passes.
      for (const requestId of [person.id, wakeId, ...(later ? [later.wake.id] : [])])
        await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId });
      await settleAndPass(f);
    };
    const carried = (run: typeof heartbeatRuns.$inferSelect) => queuedCommentIdsFromRunContext(run.contextSnapshot);
    const started = () => receiverRuns(f).then(runs => runs.filter(run => !before.includes(run.id)));
    await passes();
    const [first, ...others] = await started();
    expect(first, "a run starts").toBeDefined();
    expect(others, "one run at a time").toEqual([]);
    if (shape === "no resumer") {
      // Nothing takes the person's message (its own resumer comes with the hand-over fix): the agent's comment runs alone.
      expect(carried(first!)).toContain(commentId);
      expect(JSON.stringify(first!.contextSnapshot ?? {}), "without the person's message").not.toContain(messageId);
      const [personAfter] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, person.id));
      expect(personAfter, "the person's message stays saved").toMatchObject({ status: "deferred_issue_execution", runId: null });
      return;
    }
    expect(carried(first!), "the person's message goes first").toContain(messageId);
    // Each run completes and releases the task; the queue moves on until nothing is saved.
    for (let i = 0; i < 3; i++) {
      const saved = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
      if (!saved.length) break;
      for (const run of (await started()).filter(run => ["queued", "running"].includes(run.status)))
        await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
      await passes();
    }
    const runs = await started();
    for (const [id, what] of [[messageId, "the person's message"], [commentId, "the agent's comment"],
      ...(later ? [[later.id, "the later message"]] : [])] as const)
      expect(runs.filter(run => carried(run).includes(id)), `${what} runs once`).toHaveLength(1);
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "nothing is left saved").toEqual([]);
  }, 60_000);

  it.each([["agent"], ["general"]] as const)(
    "a person's message parked behind the hold in the current shape (%s pass first) goes first through the release, then the agent's comment once",
    async order => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Also add a heading to count.md.", createdAt: new Date() });
    await heartbeat.wakeup(f.receiverId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } }).catch(() => undefined);
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const [person] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution" && wake.requestedByActorType === "user");
    // The gate parks the person's own message behind the other agent's hold, re-admissible by the resolved-hold resumer.
    expect(person!.payload?.executionWait).toMatchObject({ reason: "execution_recovery", recoveryActionId: hold.id });
    expect(person!.payload?.[PARKED_BEHIND_RECOVERY_HOLD_KEY]).toBe(hold.id);
    const { commentId, wakeId } = await savedAgentComment(f);
    await settleHold(f, hold);
    const before = (await receiverRuns(f)).map(run => run.id);
    const started = () => receiverRuns(f).then(runs => runs.filter(run => !before.includes(run.id)));
    const passes = async () => {
      for (let i = 0; i < 3; i++) {
        if (order === "general") await pass();
        else await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: wakeId });
      }
      await settleAndPass(f);
    };
    await passes();
    const [first, ...others] = await started();
    expect(others, "one run at a time").toEqual([]);
    expect(first && carries(first, messageId), "the person's message goes first").toBe(true);
    // Each run completes and releases the task; the queue moves on until nothing is saved.
    for (let i = 0; i < 3; i++) {
      if (!(await receiverWakes(f)).some(wake => wake.status === "deferred_issue_execution")) break;
      for (const run of (await started()).filter(run => ["queued", "running"].includes(run.status)))
        await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.issueId));
      await passes();
    }
    const runs = await started();
    expect(runs.filter(run => carries(run, messageId)), "the person's message runs once").toHaveLength(1);
    expect(runs.filter(run => carries(run, commentId)), "the agent's comment runs once").toHaveLength(1);
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "nothing is left saved").toEqual([]);
  }, 60_000);

  it("on a task done meanwhile, a saved comment that also carries a person's message follows the drain: the task reopens and it runs once", async () => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const { commentId, wakeId } = await savedAgentComment(f);
    // A person's message joined the same saved request (coalesced into it while it waited).
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Please also update the README.", createdAt: new Date() });
    const [saved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    const context = (saved!.payload?._paperclipWakeContext ?? {}) as Record<string, unknown>;
    await db.update(agentWakeupRequests).set({ payload: { ...saved!.payload, _paperclipWakeContext: { ...context,
      wakeCommentIds: [commentId, messageId], wakeCommentId: messageId } } }).where(eq(agentWakeupRequests.id, wakeId));
    await saveFiles(f, hold);
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(eq(environmentLeases.id, f.leaseId));
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.issueId));
    await settleAndPass(f);
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task!.status, "the person's message reopens the task, as the release drain does").not.toBe("done");
    const runs = (await receiverRuns(f)).filter(run => run.status === "queued");
    expect(runs, "one run").toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.wakeCommentIds).toContain(messageId);
  }, 60_000);

  it("a task closed before its files are saved does not close out the comment: reopened before the save, the comment still runs once", async () => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const { commentId, wakeId } = await savedAgentComment(f);
    // The task is closed while the copy-back is still pending: the hold's record may already read resolved, but its
    // recovery has not settled.
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, f.issueId));
    await settleAndPass(f);
    const [waiting] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(waiting!.status, "not closed out before recovery settles").toBe("deferred_issue_execution");
    // Reopened before the files are saved; then they are saved.
    await db.update(issues).set({ status: "todo", completedAt: null }).where(eq(issues.id, f.issueId));
    await saveFiles(f, hold);
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(eq(environmentLeases.id, f.leaseId));
    await settleAndPass(f);
    const runs = (await receiverRuns(f)).filter(run => run.status === "queued");
    expect(runs, "the comment runs once").toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.wakeCommentIds ?? [runs[0]!.contextSnapshot?.wakeCommentId]).toContain(commentId);
  }, 60_000);

  it.each([["agent"], ["general"]] as const)(
    "a person's answer about a note the owner already received, waiting as 'owner changed' (%s pass first), goes first before the agent's comment, then each runs once",
    async order => {
    const f = await seedHandover();
    const { companyId, issueId, receiverId: agentId, userId } = f;
    // The owner's earlier turn already received the note the sender's question is about.
    const earlier = randomUUID(), past = new Date(Date.now() - 265_000);
    await db.insert(issueComments).values({ id: earlier, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Earlier note: what colour?", createdAt: new Date(Date.now() - 350_000) });
    await db.insert(heartbeatRuns).values({ companyId, issueId, nativeIssueId: issueId, agentId, status: "succeeded", runtimeMode: "native",
      createdAt: past, startedAt: past, finishedAt: new Date(past.getTime() + 1000),
      contextSnapshot: { issueId, wakeCommentIds: [earlier], wakeCommentId: earlier } });
    const hold = await openFileHold(f);
    // The person answers the sender's question while the files are held, exactly as question-response delivery wakes.
    const [question] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", status: "answered",
      sourceCommentId: earlier, sourceRunId: f.senderRunId, resolvedByUserId: userId, resolvedAt: new Date(), createdByAgentId: f.senderId,
      payload: { version: 1, questions: [{ id: "tone", prompt: "Which tone?", selectionMode: "single", required: true,
        options: [{ id: "green", label: "Green" }] }] } as never,
      result: { version: 1, answers: [{ questionId: "tone", optionIds: ["green"] }] } as never }).returning();
    const interaction = { issueId, interactionId: question!.id, interactionKind: "ask_user_questions", interactionStatus: "answered",
      sourceCommentId: earlier, sourceRunId: f.senderRunId, externalChatContinuation: false, wakeCommentId: earlier,
      wakeCommentIds: [earlier], mutation: "interaction" };
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", payload: interaction,
      idempotencyKey: `question-response:${question!.id}`, allowRunCoalescing: true, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { ...interaction, taskId: issueId, wakeReason: "issue_commented", source: "issue.interaction.respond" } })
      .catch(() => undefined);
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const [parked] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"
      && wake.payload?.interactionId === question!.id);
    expect(parked, "the answer is saved").toBeDefined();
    // Stored in the earlier shape ("owner changed"), which no saved-request resumer selects by itself.
    const answer = await asStoredOwnerChanged(parked!);
    expect(answer.payload?.executionWait).toMatchObject({ reason: "source_unavailable", recoveryActionId: hold.id });
    const { commentId, wakeId } = await savedAgentComment(f);
    // A later person's message waits on the hold itself: once the hold resolves, its resumer takes the owner's oldest
    // owed request, the answer.
    const laterId = randomUUID();
    await db.insert(issueComments).values({ id: laterId, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "And a footer.", createdAt: new Date() });
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId, commentId: laterId }, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId: laterId, wakeCommentId: laterId, wakeCommentIds: [laterId] } }).catch(() => undefined);
    for (const run of (await receiverRuns(f)).filter(run => run.status === "queued")) await refuseAtGate(f, run.id);
    const [later] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"
      && JSON.stringify(wake.payload ?? {}).includes(laterId));
    expect(later, "the later message is saved").toBeDefined();
    await db.update(agentWakeupRequests).set({ payload: { ...later!.payload, executionWait: {
      ...parseObject(later!.payload?.executionWait), reason: "execution_recovery", recoveryActionId: hold.id } } })
      .where(eq(agentWakeupRequests.id, later!.id));
    await settleHold(f, hold);
    const before = (await receiverRuns(f)).map(run => run.id);
    const started = () => receiverRuns(f).then(runs => runs.filter(run => !before.includes(run.id)));
    const passes = async () => {
      for (let i = 0; i < 3; i++) {
        if (order === "general") await pass();
        else await heartbeat.resumeDeferredExecutionReceipts({ companyId, requestId: wakeId });
      }
      await settleAndPass(f);
    };
    const answered = (run: typeof heartbeatRuns.$inferSelect) => run.contextSnapshot?.interactionId === question!.id;
    await passes();
    const [first, ...others] = await started();
    expect(others, "one run at a time").toEqual([]);
    expect(first && { answer: answered(first), comment: carries(first, commentId) }, "the person's answer goes first")
      .toEqual({ answer: true, comment: false });
    // Each run completes and releases the task; the queue moves on until nothing is saved.
    for (let i = 0; i < 4; i++) {
      if (!(await receiverWakes(f)).some(wake => wake.status === "deferred_issue_execution")) break;
      for (const run of (await started()).filter(run => ["queued", "running"].includes(run.status)))
        await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));
      await passes();
    }
    const runs = await started();
    expect(runs.filter(answered), "the answer runs once").toHaveLength(1);
    expect(runs.filter(run => carries(run, commentId)), "the agent's comment runs once").toHaveLength(1);
    expect(runs.filter(run => carries(run, laterId)), "the later message runs once").toHaveLength(1);
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"), "nothing is left saved").toEqual([]);
  }, 60_000);

  it.each([["cancelled"], ["done"]])("another agent's comment saved behind the hold, on a task %s meanwhile, is closed out when the hold settles, not run", async closed => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const { wakeId } = await savedAgentComment(f);
    const before = (await receiverRuns(f)).length;
    await saveFiles(f, hold);
    await db.update(issues).set({ status: closed }).where(eq(issues.id, f.issueId));
    await settleAndPass(f);
    if (closed === "done") {
      // On a done task the drain decides, and it waits for the sender's box to be cleaned up.
      const [waiting] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
      expect(waiting, "kept for the drain while the cleanup is pending").toMatchObject({ status: "deferred_issue_execution", runId: null });
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
        .where(eq(environmentLeases.id, f.leaseId));
      await settleAndPass(f);
    }
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(wake, "recorded as closed out").toMatchObject({ status: "cancelled", runId: null,
      error: "Deferred execution wake no longer applies to a terminal task" });
    expect(wake!.finishedAt).not.toBeNull();
    expect((await receiverRuns(f)).length, "no run").toBe(before);
  }, 60_000);

  it.each([["a comment that reopens the task", "reopen"], ["a done onboarding task", "onboarding"]] as const)(
    "on %s, a saved wake the drain may still deliver is not closed out while the drain cannot see it yet", async (_what, kind) => {
    const f = await seedHandover();
    const hold = await openFileHold(f);
    const { commentId, wakeId } = await savedAgentComment(f, kind === "reopen" ? "issue_reopened_via_comment" : "issue_commented");
    const before = (await receiverRuns(f)).length;
    await saveFiles(f, hold);
    await db.update(issues).set({ status: "done", completedAt: new Date(),
      ...(kind === "onboarding" ? { originKind: "onboarding_first_task" } : {}) }).where(eq(issues.id, f.issueId));
    // The files are saved, so nothing holds the task; the sender's box is still being cleaned up, so the drain waits.
    await settleAndPass(f);
    const [waiting] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(waiting, "not closed out before the drain has judged it").toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect((await receiverRuns(f)).length, "nothing runs yet").toBe(before);
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success" })
      .where(eq(environmentLeases.id, f.leaseId));
    await settleAndPass(f);
    const [decided] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    expect(decided!.status, "the drain has decided it").not.toBe("deferred_issue_execution");
    if (kind === "reopen") {
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status, "the drain reopens the task").not.toBe("done");
      const runs = (await receiverRuns(f)).slice(before);
      expect(runs, "the comment runs once").toHaveLength(1);
      expect(runs[0]!.contextSnapshot?.wakeCommentIds ?? [runs[0]!.contextSnapshot?.wakeCommentId]).toContain(commentId);
    }
  }, 60_000);

});
