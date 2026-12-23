import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, environments, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations,
  workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { adoptSystemRecovery } from "../services/system-recovery.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { issueService } from "../services/issues.js";

// A Board hand-over while the previous agent's Stopped run is still saving its files (a system-owned
// recovery hold on the task). Paperclip's own behaviour, which this fork keeps: the dispatch gate refuses
// the new owner's run behind the hold and does not save it for later; the hand-over note stays on the
// task; the owner gets one scheduled retry, and once the files are saved the task is continued for its
// owner, once. A Cancel
// while the hold is open is not undone by the hold clearing.
// Real PostgreSQL, the production wake queue, file-hold producer and adoption, dispatch gate and sweep.
// Run admission is closed, so a run stays queued until the gate or a test calls it.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a Board hand-over that meets the previous agent's file hold", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("board-handover-hold-base-");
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
    await db.insert(companies).values({ id: companyId, name: "Hand-over", issuePrefix: `B${companyId.replaceAll("-", "").slice(0, 7)}`,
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

  const receiverRuns = (f: Handover) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    eq(heartbeatRuns.agentId, f.receiverId))).orderBy(asc(heartbeatRuns.createdAt));
  const receiverWakes = (f: Handover) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.receiverId)));
  const liveRuns = async (f: Handover, except: string) => (await receiverRuns(f))
    .filter(run => run.id !== except && ["queued", "running", "scheduled_retry"].includes(run.status));
  const taskStatus = async (f: Handover) => (await db.select({ status: issues.status }).from(issues)
    .where(eq(issues.id, f.issueId)))[0]!.status;

  /** The hand-over's wake for the new owner, as the issue update route queues it. */
  async function queueReceiverWake(f: Handover) {
    await heartbeat.wakeup(f.receiverId, {
      source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: f.issueId, commentId: f.commentId, mutation: "update", interruptedRunId: f.senderRunId },
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: f.commentId, wakeCommentId: f.commentId,
        source: "issue.update", interruptedRunId: f.senderRunId },
    });
    const runs = await receiverRuns(f);
    expect(runs, "the hand-over queues one run for the new owner before any hold exists").toHaveLength(1);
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
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ recoveryActionId: action!.id });
    return (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action!.id)))[0]!;
  }

  /** System recovery saved the Stopped run's files and completed. */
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

  /** The new owner's queued run reaches the dispatch gate while the files are still being saved. */
  async function refusedBehindHold(f: Handover) {
    const queued = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ runId: queued.id, companyId: f.companyId,
      now: new Date(), expectedStatus: "queued" });
    return { queued, hold };
  }

  /** The saved-request pass and the recovery sweep, as the scheduler runs them. */
  async function rounds(f: Handover, n = 3) {
    for (let i = 0; i < n; i++) {
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    }
  }

  const snapshot = async (f: Handover) => JSON.stringify({ task: await taskStatus(f),
    runs: (await receiverRuns(f)).map(run => [run.status, run.errorCode, run.invocationSource, run.contextSnapshot?.wakeReason ?? null]),
    wakes: (await receiverWakes(f)).map(wake => [wake.status, wake.reason, wake.error]) });

  it("the gate refuses the new owner's run behind the hold; the note stays; once the files are saved the task is continued for its owner, once", async () => {
    const f = await seedHandover();
    const { queued, hold } = await refusedBehindHold(f);
    const [refused] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, queued.id));
    expect(refused!.status, `the run is refused behind the hold: ${await snapshot(f)}`).toBe("cancelled");
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"),
      `nothing is saved for later: ${await snapshot(f)}`).toEqual([]);
    const [note] = await db.select().from(issueComments).where(eq(issueComments.id, f.commentId));
    expect(note?.body, "the hand-over note stays on the task").toContain("Board hand-over");

    // While the files are still being saved, nothing is dispatched: the refused run's owner gets one
    // scheduled retry (the bounded re-continuation), not a run that starts now.
    await rounds(f);
    const whileSaving = await liveRuns(f, queued.id);
    expect(whileSaving.filter(run => run.status !== "scheduled_retry"), `nothing is dispatched while the files are saving: ${await snapshot(f)}`)
      .toEqual([]);
    expect(whileSaving.length, `at most one scheduled continuation: ${await snapshot(f)}`).toBeLessThanOrEqual(1);

    // Once they are saved, the owner's one continuation comes due and now passes the gate: it would start.
    await saveFiles(f, hold);
    await rounds(f);
    expect(await liveRuns(f, queued.id), `one continuation is waiting: ${await snapshot(f)}`).toHaveLength(1);
    await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 15 * 60_000));
    const [continued, ...more] = await liveRuns(f, queued.id);
    expect(more, `exactly one continuation: ${await snapshot(f)}`).toEqual([]);
    expect(continued, `the continuation is queued for dispatch: ${await snapshot(f)}`).toMatchObject({ status: "queued" });
    expect(continued!.contextSnapshot?.issueId, "for this task").toBe(f.issueId);
    await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ runId: continued!.id, companyId: f.companyId,
      now: new Date(), expectedStatus: "queued" });
    const [gated] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, continued!.id));
    expect(gated!.status, `the gate lets the continuation start now that the files are saved: ${await snapshot(f)}`).toBe("queued");
    expect(await taskStatus(f)).not.toBe("cancelled");
  }, 60_000);

  it("a Cancel while the hold is open is not undone when the files are saved: nothing runs", async () => {
    const f = await seedHandover();
    const { queued, hold } = await refusedBehindHold(f);
    await issueService(db).updateForCompany(f.issueId, f.companyId, { status: "cancelled", actorUserId: f.userId });
    await rounds(f);
    await saveFiles(f, hold);
    await rounds(f);
    expect(await taskStatus(f), `the task stays cancelled: ${await snapshot(f)}`).toBe("cancelled");
    expect(await liveRuns(f, queued.id), `nothing runs: ${await snapshot(f)}`).toEqual([]);
    expect((await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution"),
      `nothing is left saved: ${await snapshot(f)}`).toEqual([]);
  }, 60_000);
});
