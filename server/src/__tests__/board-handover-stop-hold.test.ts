import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, environments, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { adoptSystemRecovery } from "../services/system-recovery.js";
import { readSystemRecovery } from "../services/system-recovery-state.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";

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

  async function seedHandover(options: { chat?: boolean } = {}) {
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
      status: "todo", assigneeAgentId: receiverId, responsibleUserId: userId,
      ...(options.chat ? { conversationAgentId: receiverId, conversationUserId: userId, conversationState: "active" } : {}) });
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

  const receiverRuns = (f: Handover) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
    eq(heartbeatRuns.agentId, f.receiverId))).orderBy(asc(heartbeatRuns.createdAt));
  const receiverWakes = (f: Handover) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.receiverId)));

  it.each([["a task", false], ["a chat", true]])("on %s, the receiver's queued run waits behind the sender's file hold instead of being refused", async (_kind, chat) => {
    const f = await seedHandover({ chat });
    const queued = await queueReceiverWake(f);
    await openFileHold(f);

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
  }, 60_000);
});
