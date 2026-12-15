// test-budget:allow-standalone-db: fork-only caught RED: a cancelled parked note's marker and the retry that reads it
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, environments, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations,
  workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { adoptSystemRecovery, updateSystemRecovery } from "../services/system-recovery.js";
import { readSystemRecovery } from "../services/system-recovery-state.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { createQueuedCommentQueue } from "../modules/wake-queue/index.js";
import { issueReferenceService } from "../services/issue-references.js";
import { externalObjectService } from "../services/external-objects.js";
import { buildExecutionContinuation } from "../services/execution-continuation.js";

// A Board hand-over's note is parked behind the sender's file hold (its run was refused at the dispatch gate). The
// person then cancels the note from the comment (the board's comment cancel, `DELETE ...?mode=cancel`). The note's
// deletion and its cancellation's activity row (the discard marker a later retry reads) must commit together, and a
// retry must read that marker while it holds the task lock. Otherwise a retry made in between carries the deleted
// note, and its continuation fails with continuation_source_context_missing.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a parked hand-over note the person cancels from the comment", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("board-handover-cancel-comment-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
    // Lets a test hold a queued message's discard activity at its insert, as a slow or interrupted write would.
    await db.$client.unsafe(`create function test_hold_discard_activity() returns trigger as $$ begin
      if new.action in ('issue.comment_cancelled', 'issue.queued_comment_discarded') then
        perform pg_advisory_xact_lock(hashtext(new.entity_id)::bigint); end if; return new; end; $$ language plpgsql;
      create trigger test_hold_discard_activity before insert on activity_log
        for each row execute function test_hold_discard_activity()`);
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
    await db.insert(issues).values({ id: issueId, companyId, title: "Build count.md in five verified append steps",
      status: "todo", assigneeAgentId: receiverId, responsibleUserId: userId });
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Board hand-over: receiver, take this task when the sender is done.", createdAt: stoppedAt });
    const [environment] = await db.insert(environments).values({ name: `env-${senderRunId}`, driver: "sandbox" }).returning();
    const remoteCwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${senderRunId}`;
    // The sender's run, Stopped by the hand-over and acknowledged by its Runner, its remote workspace not yet saved.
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

  /** The hand-over's wake as the issue update route queues it. With `neighbourId`, its context also names an earlier
   * comment of the person's that stays on the task. */
  async function queueReceiverWake(f: Handover, neighbourId?: string) {
    if (neighbourId) await db.insert(issueComments).values({ id: neighbourId, companyId: f.companyId, issueId: f.issueId,
      authorType: "user", authorUserId: f.userId, body: "Earlier: keep the file name count.md.",
      createdAt: new Date(Date.now() - 60_000) });
    await heartbeat.wakeup(f.receiverId, {
      source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: f.issueId, commentId: f.commentId, mutation: "update", interruptedRunId: f.senderRunId },
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: f.commentId, wakeCommentId: f.commentId,
        source: "issue.update", interruptedRunId: f.senderRunId, ...(neighbourId ? { commentIds: [neighbourId] } : {}) },
    });
    const runs = await receiverRuns(f);
    expect(runs, "one queued receiver run").toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.wakeCommentIds).toEqual([f.commentId]);
    if (neighbourId) expect(runs[0]!.contextSnapshot?.commentIds, "the run also names the earlier comment").toEqual([neighbourId]);
    return runs[0]!;
  }

  /** The cancelled-workspace sweep records the Stopped run's files, and system recovery adopts the hold. */
  async function openFileHold(f: Handover) {
    const [sender] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.senderRunId));
    await preserveNativeFailedWorkspace(db, sender!, { allowPreterminal: true, requireCancelledStop: true });
    const [action] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, f.companyId),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${f.senderRunId}`));
    await adoptSystemRecovery(db, { companyId: f.companyId, issueId: f.issueId, runId: f.senderRunId, actionId: action!.id });
    return (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, action!.id)))[0]!;
  }

  /** System recovery saves the Stopped run's files and completes. */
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
    expect(await updateSystemRecovery(db, { companyId: f.companyId, issueId: f.issueId, runId: f.senderRunId, actionId: hold.id },
      state, { ...state, state: "complete", phase: "reconcile_effects", revision: state.revision + 1,
        preservationOperationIds: [copyback!.id] }), "the hold completes").toBeTruthy();
  }

  /** The person's comment cancel, through the real issue routes. */
  function cancelFromComment(f: Handover) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as any).actor = { type: "board", source: "local_implicit", userId: f.userId, companyIds: [f.companyId] };
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    return request(app).delete(`/api/issues/${f.issueId}/comments/${f.commentId}?mode=cancel`);
  }

  /** What another connection sees: the note, the discard marker, the parked wake. */
  async function observe(f: Handover, wakeId: string) {
    const notes = (await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.id, f.commentId))).length;
    const markers = (await db.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.entityType, "issue"), eq(activityLog.entityId, f.issueId),
      sql`${activityLog.action} in ('issue.queued_comment_discarded', 'issue.comment_cancelled')`,
      sql`${activityLog.details}->>'commentId' = ${f.commentId}`))).length;
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
    return { notes, markers, wake: wake?.status };
  }

  /** Waits until another connection waits on a lock this transaction holds. */
  type Tx = Parameters<Parameters<typeof db.transaction>[0]>[0];
  async function awaitBlocked(tx: Tx) {
    const [{ pid }] = (await tx.execute(sql`select pg_backend_pid() as pid`)) as unknown as Array<{ pid: number }>;
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      const waiting = (await tx.execute(sql`select pid from pg_stat_activity where datname = current_database()
        and pid <> pg_backend_pid() and ${pid}::int = any(pg_blocking_pids(pid))`)) as unknown as unknown[];
      if (waiting.length) return;
      await tx.execute(sql`select pg_stat_clear_snapshot()`);
      await new Promise(resolve => setTimeout(resolve, 20));
    }
    throw new Error("expected another connection to wait on this transaction's lock");
  }

  const sweep = async (f: Handover) => {
    for (let i = 0; i < 3; i++) await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
  };

  /** The hand-over parked behind the file hold, its files saved: the refused run and the parked wake. */
  async function parkedHandover(neighbourId?: string) {
    const f = await seedHandover();
    const refused = await queueReceiverWake(f, neighbourId);
    const hold = await openFileHold(f);
    const gate = await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId: f.companyId, runId: refused.id,
      expectedStatus: "queued", now: new Date() });
    expect(gate.outcome, "the dispatch gate refuses the run behind the hold").toBe("cancelled");
    await saveFiles(f, hold);
    const wakes = await receiverWakes(f);
    const [wake] = wakes.filter(row => row.status === "deferred_issue_execution");
    expect(wake, `the hand-over is parked: ${JSON.stringify(wakes.map(row => [row.status, row.reason, row.payload]))}`).toBeDefined();
    return { f, refused, wake: wake! };
  }

  /** The one retry of the refused run: it never carries the cancelled note, and its continuation builds. */
  async function expectOneCleanRetry(f: Handover, refusedRunId: string, neighbourId?: string) {
    const retries = (await receiverRuns(f)).filter(run => run.retryOfRunId === refusedRunId);
    expect(retries, "exactly one retry of the refused run").toHaveLength(1);
    const retry = retries[0]!;
    expect(JSON.stringify(retry.contextSnapshot ?? {}), "the retry does not carry the cancelled note").not.toContain(f.commentId);
    const continuation = await buildExecutionContinuation({ db, companyId: f.companyId, issueId: f.issueId, agentId: f.receiverId,
      context: retry.contextSnapshot ?? {}, runId: retry.id, summary: null, exposeLowTrustRaw: false });
    expect(continuation.originCommentIds).not.toContain(f.commentId);
    if (neighbourId) {
      expect(retry.contextSnapshot?.commentIds, "the earlier comment is kept").toEqual([neighbourId]);
      expect(continuation.originCommentIds, "the earlier comment is kept").toContain(neighbourId);
    }
    return retry;
  }

  it("the comment cancel deletes the note and records its cancellation in one commit", async () => {
    const { f, refused, wake } = await parkedHandover();
    let cancel: Promise<request.Response> | undefined;
    let between: Awaited<ReturnType<typeof observe>> | undefined;
    await db.transaction(async tx => {
      // Hold the cancellation's activity insert, as a slow write or a crash just before it would.
      await tx.execute(sql`select pg_advisory_xact_lock(hashtext(${f.issueId})::bigint)`);
      cancel = cancelFromComment(f).then(res => res);
      await awaitBlocked(tx);
      between = await observe(f, wake.id);
      // A recovery pass in that moment: if the note is gone without its marker, it retries the refused run.
      if (!between.notes && !between.markers) await sweep(f);
    }).catch(async error => { await Promise.allSettled([cancel]); throw error; });
    const res = await cancel!;
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    expect(between, "another connection sees the note and no marker, never the note gone without its marker")
      .toMatchObject({ notes: 1, markers: 0 });
    await sweep(f);
    expect(await observe(f, wake.id), "after the cancel: the note is gone, its one marker kept, the wake cancelled")
      .toEqual({ notes: 0, markers: 1, wake: "cancelled" });
    await expectOneCleanRetry(f, refused.id);
  }, 60_000);

  it("a retry waiting for the task lock while the note is discarded drops it and keeps the person's earlier comment", async () => {
    const neighbourId = randomUUID();
    const { f, refused, wake } = await parkedHandover(neighbourId);
    let retry: Promise<unknown> | undefined;
    await db.transaction(async tx => {
      const [task] = await tx.select().from(issues).where(eq(issues.id, f.issueId)).for("update");
      // The retry reads the queue before it takes the task lock, then waits for it.
      retry = heartbeat.scheduleBoundedRetry(refused.id);
      await awaitBlocked(tx);
      const references = issueReferenceService(tx as never), externalObjects = externalObjectService(tx as never, { enabled: async () => false });
      const discarded = await createQueuedCommentQueue(tx as never, {
        syncCommentReferences: (commentId, t) => references.syncComment(commentId, t),
        deleteCommentReferenceSource: (commentId, t) => references.deleteCommentSource(commentId, t),
        syncCommentExternalObjectsSafely: (commentId, t) => externalObjects.syncCommentSafely(commentId, t),
      }).discardQueuedComment({
        issue: { id: task!.id, companyId: task!.companyId, assigneeAgentId: task!.assigneeAgentId, executionRunId: task!.executionRunId ?? null },
        actor: { actorType: "user", actorId: f.userId, agentId: null, runId: null, agentApiKeyId: null },
        commentId: f.commentId, queueId: wake.id, now: new Date(), logActivity: true,
      });
      expect(discarded.deleted.id).toBe(f.commentId);
    }).catch(async error => { await Promise.allSettled([retry]); throw error; });
    await retry;
    expect(await observe(f, wake.id), "the note is gone with its marker, and its wake is cancelled")
      .toEqual({ notes: 0, markers: 1, wake: "cancelled" });
    await expectOneCleanRetry(f, refused.id, neighbourId);
  }, 60_000);

  it("control: the comment cancel, then a recovery pass, leaves one retry without the note; an unmarked missing comment still fails", async () => {
    const { f, refused, wake } = await parkedHandover();
    const res = await cancelFromComment(f);
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    await sweep(f);
    expect(await observe(f, wake.id)).toEqual({ notes: 0, markers: 1, wake: "cancelled" });
    const retry = await expectOneCleanRetry(f, refused.id);
    // A comment that is missing but was never discarded is still missing context: the continuation fails closed.
    const missingId = randomUUID();
    await db.insert(issueComments).values({ id: missingId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "A note that later disappears without a discard." });
    await db.delete(issueComments).where(eq(issueComments.id, missingId));
    await expect(buildExecutionContinuation({ db, companyId: f.companyId, issueId: f.issueId, agentId: f.receiverId,
      context: { ...(retry.contextSnapshot ?? {}), commentIds: [missingId] }, runId: retry.id, summary: null, exposeLowTrustRaw: false }))
      .rejects.toThrow("continuation_source_context_missing");
  }, 60_000);
});
