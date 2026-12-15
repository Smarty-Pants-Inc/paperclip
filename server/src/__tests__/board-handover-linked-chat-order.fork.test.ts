// test-budget:allow-standalone-db: fork-only caught RED: a linked chat message overtook a hand-over parked behind a hold
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, asc, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, chatActions, chatConversations, chatDeliveries, chatEndpoints, chatExternalPrincipals,
  chatIdentityLinks, chatMessageLinks, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases,
  environments, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, toolApplications, toolConnections,
  workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { chatChannelService } from "../services/chat-channels.js";
import { credentialFingerprint } from "../services/chat-channels/credential-fingerprint.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { adoptSystemRecovery, updateSystemRecovery } from "../services/system-recovery.js";
import { readSystemRecovery } from "../services/system-recovery-state.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { PARKED_BEHIND_RECOVERY_HOLD_KEY } from "../services/deferred-execution-notifications.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { TERMINAL_TASK_DEFERRED_WAKE_REASON } from "../modules/wake-queue/index.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";

// A Board hand-over's note is refused at the dispatch gate behind the sender's file hold and parked for the new
// owner. The files are saved. Before the parked note is admitted again, the person sends another message on the
// task's linked chat. The chat message's receipt has an id but no row yet when admission orders it against the parked
// note. It must wait behind the parked note, not start a run ahead of it.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a linked chat message after a parked hand-over's hold clears", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("board-handover-linked-chat-order-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
    // Lets a test hold a linked chat message's receipt at its insert (inside its admission, which holds the task lock).
    await db.$client.unsafe(`create function test_hold_chat_receipt() returns trigger as $$ begin
      perform pg_advisory_xact_lock(hashtext('test-hold-chat-receipt:' || coalesce(new.payload->>'issueId', ''))::bigint);
      return new; end; $$ language plpgsql;
      create trigger test_hold_chat_receipt before insert on agent_wakeup_requests for each row
        when (new.idempotency_key like 'chat-inbound:%') execute function test_hold_chat_receipt();
      create function test_hold_cancel() returns trigger as $$ begin
      perform pg_advisory_xact_lock(hashtext('test-hold-cancel:' || new.id::text)::bigint);
      return new; end; $$ language plpgsql;
      create trigger test_hold_cancel before update on issues for each row
        when (new.status = 'cancelled' and old.status is distinct from 'cancelled') execute function test_hold_cancel()`);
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
        // A configured Pi model, so a run that starts gets past model selection to the task's continuation.
        adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol", piRpcThinkingLevel: "medium",
          sessionContinuity: "continuous" },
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
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.receiverId)))
    .orderBy(asc(agentWakeupRequests.requestedAt));
  const pass = () => heartbeat.resumeDeferredExecutionReceipts({});
  /** Waits until at least `n` connections wait on a lock (advisory, row or transaction). */
  async function awaitWaiters(n: number) {
    const deadline = Date.now() + 15_000;
    while (Date.now() < deadline) {
      const rows = (await db.execute(sql`select count(distinct l.pid)::int as n from pg_locks l join pg_stat_activity a on a.pid = l.pid
        where not l.granted and a.datname = current_database()`)) as unknown as Array<{ n: number }>;
      if ((rows[0]?.n ?? 0) >= n) return;
      await new Promise(resolve => setTimeout(resolve, 20));
    }
    throw new Error(`expected ${n} connections waiting on a lock`);
  }

  /** The hand-over's wake as the issue update route queues it. */
  async function queueReceiverWake(f: Handover) {
    await heartbeat.wakeup(f.receiverId, {
      source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId: f.issueId, commentId: f.commentId, mutation: "update", interruptedRunId: f.senderRunId },
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: f.commentId, wakeCommentId: f.commentId,
        source: "issue.update", interruptedRunId: f.senderRunId },
    });
    const runs = await receiverRuns(f);
    expect(runs, "the hand-over queues one receiver run").toHaveLength(1);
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

  /** The task's direct-message chat with the person, linked after the hand-over (a task bound to a channel cannot be
   * reassigned). */
  async function linkChat(f: Handover) {
    const { companyId, userId, issueId, receiverId } = f;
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
    const [conversation] = await db.insert(chatConversations).values({ companyId, endpointId: endpoint!.id, issueId,
      externalConversationId: "DM", externalThreadId, externalLabel: "Test DM", state: "active", isDirectMessage: true }).returning();
    return { endpoint: endpoint!, principal: principal!, conversation: conversation!, externalThreadId };
  }

  /** The person's message on the linked chat, accepted by the real chat channel service. */
  async function chatMessage(f: Handover, chat: Awaited<ReturnType<typeof linkChat>>,
    service: ReturnType<typeof chatChannelService>, body: string, expectAccepted = true) {
    const { companyId, userId, issueId, receiverId } = f;
    const commentId = randomUUID(), providerMessageId = String(Math.floor(Math.random() * 1e9));
    await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorType: "user", authorUserId: userId, body });
    const [delivery] = await db.insert(chatDeliveries).values({ companyId, endpointId: chat.endpoint.id,
      conversationId: chat.conversation.id, principalId: chat.principal.id, providerEventId: randomUUID(),
      deduplicationKey: randomUUID(), eventKind: "message", state: "processed",
      normalizedEvent: { message: { providerMessageId, mentionedBot: true }, conversation: { externalThreadId: chat.externalThreadId },
        runtimeContext: { generation: 0, credentialFingerprint: credentialFingerprint([]) } } as never }).returning();
    await db.insert(chatMessageLinks).values({ companyId, endpointId: chat.endpoint.id, conversationId: chat.conversation.id,
      deliveryId: delivery!.id, commentId, providerMessageId, direction: "inbound" });
    const [action] = await db.insert(chatActions).values({ companyId, endpointId: chat.endpoint.id,
      conversationId: chat.conversation.id, deliveryId: delivery!.id, principalId: chat.principal.id, kind: "inbound_wakeup",
      providerActionId: `inbound_wakeup:${delivery!.id}`, status: "issued", updatedAt: new Date(),
      payload: { version: 1, agentId: receiverId, issueId, commentId, sessionGeneration: chat.conversation.sessionGeneration,
        requestedByActorType: "user", requestedByActorId: userId } as never }).returning();
    await service.processPendingDeliveries(1, delivery!.id, false);
    const [processed] = await db.select().from(chatActions).where(eq(chatActions.id, action!.id));
    // The chat message's receipt takes the action's id: no wake row with that id existed before this admission.
    const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, action!.id));
    if (!expectAccepted) return { commentId, receipt: receipt ?? null, action: processed! };
    expect(processed!.status, `the chat message is accepted: ${JSON.stringify({ action: processed!.status,
      result: processed!.result, receipt: receipt ? [receipt.status, receipt.error] : null, task: await taskStatus(f) })}`).toBe("processed");
    expect(receipt?.idempotencyKey?.startsWith("chat-inbound:"), "the chat message's receipt is the action").toBe(true);
    return { commentId, receipt: receipt!, action: processed! };
  }

  /** The hand-over parked behind the hold, the hold cleared, the parked note not yet admitted again. */
  async function parkedAndCleared() {
    const f = await seedHandover();
    const refused = await queueReceiverWake(f);
    const hold = await openFileHold(f);
    await createPostgresRunDispatchAdapter(db).cancelStaleQueuedRun({ companyId: f.companyId, runId: refused.id,
      expectedStatus: "queued", now: new Date() });
    const [parked] = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
    expect(parked?.payload?.[PARKED_BEHIND_RECOVERY_HOLD_KEY], "the hand-over is parked behind the hold").toBeTruthy();
    await saveFiles(f, hold);
    return { f, refused, parked: parked! };
  }

  const carried = (run: typeof heartbeatRuns.$inferSelect) => (run.contextSnapshot?.wakeCommentIds as string[] | undefined)
    ?? [run.contextSnapshot?.wakeCommentId as string];

  /** No run has started without the parked hand-over: a later message never takes the turn before it. */
  async function expectNoRunAhead(f: Handover, refusedId: string, label: string) {
    const started = (await receiverRuns(f)).filter(run => run.id !== refusedId);
    expect(started.filter(run => !carried(run).includes(f.commentId)),
      `${label}: ${JSON.stringify(started.map(run => [run.status, carried(run).map(id => id === f.commentId ? "hand-over" : "later")]))}`)
      .toEqual([]);
  }

  /** Runs the passes, then: the parked hand-over had the next turn, and each message is in a run or still saved, once. */
  async function expectHandoverFirst(f: Handover, refusedId: string, chatCommentId: string) {
    for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
    const runs = (await receiverRuns(f)).filter(run => run.id !== refusedId);
    expect(runs.length, "a run starts for the saved requests").toBeGreaterThan(0);
    expect(carried(runs[0]!), "the first run after the hold carries the parked hand-over").toContain(f.commentId);
    const saved = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution")
      .flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload));
    for (const id of [f.commentId, chatCommentId]) {
      const inRuns = runs.filter(run => carried(run).includes(id)).length;
      expect(inRuns + saved.filter(savedId => savedId === id).length, `message ${id === f.commentId ? "hand-over" : "chat"} is in one run or saved, once`)
        .toBe(1);
    }
  }

  it("a second linked chat message waits behind the parked hand-over instead of starting first", async () => {
    const { f, refused } = await parkedAndCleared();
    const chat = await linkChat(f);
    const service = chatChannelService(db, { heartbeat, publicBaseUrl: "http://localhost:3100" });
    try {
      const message = await chatMessage(f, chat, service, "Also add a heading to count.md.");
      await expectNoRunAhead(f, refused.id, "no run starts for the chat message ahead of the parked hand-over");
      await expectHandoverFirst(f, refused.id, message.commentId);
    } finally { await service.shutdown(); }
  }, 60_000);

  it("a correction sent while the re-admitted hand-over waits for the busy receiver is saved behind the earlier linked message", async () => {
    const { f, refused } = await parkedAndCleared();
    const chat = await linkChat(f);
    const service = chatChannelService(db, { heartbeat, publicBaseUrl: "http://localhost:3100" });
    try {
      const first = await chatMessage(f, chat, service, "Also add a heading to count.md.");
      // The hand-over is admitted again; its run waits, not yet started. The first message waits behind it.
      const waiting = (await receiverRuns(f)).filter(run => run.id !== refused.id && run.status === "queued");
      expect(waiting.map(run => carried(run).map(id => id === f.commentId ? "hand-over" : "later")),
        "one run waits, carrying the hand-over alone").toEqual([["hand-over"]]);
      const [firstSaved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, first.receipt.id));
      expect(firstSaved, "the first message is saved, not yet delivered").toMatchObject({ status: "deferred_issue_execution", runId: null });
      // The same person sends a correction before that run starts.
      const correction = await chatMessage(f, chat, service, "Correction: call the heading Totals.");
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waiting[0]!.id));
      expect(carried(run!), "the correction does not join the waiting run ahead of the first message").not.toContain(correction.commentId);
      const runs = (await receiverRuns(f)).filter(row => row.id !== refused.id);
      const saved = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution")
        .flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload));
      // Neither message is in a run yet; each is saved once, the first one ahead of the correction.
      for (const [label, id] of [["first", first.commentId], ["correction", correction.commentId]] as const) {
        expect(runs.filter(row => carried(row).includes(id)), `the ${label} message is in no run yet`).toEqual([]);
        expect(saved.filter(savedId => savedId === id), `the ${label} message is saved once`).toHaveLength(1);
      }
      const order = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution")
        .sort((left, right) => left.requestedAt.getTime() - right.requestedAt.getTime() || left.id.localeCompare(right.id))
        .flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload));
      expect(order.indexOf(first.commentId), "the first message is ahead of the correction").toBeLessThan(order.indexOf(correction.commentId));
    } finally { await service.shutdown(); }
  }, 60_000);

  it("control: the person's ordinary comment (no receipt id) waits behind the parked hand-over", async () => {
    const { f, refused } = await parkedAndCleared();
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "Also add a heading to count.md." });
    await heartbeat.wakeup(f.receiverId, {
      source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId }, requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
        commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] },
    });
    await expectNoRunAhead(f, refused.id, "no run starts for the comment ahead of the parked hand-over");
    await expectHandoverFirst(f, refused.id, commentId);
  }, 60_000);

  // A linked message that waits behind the parked hand-over is saved WITHOUT the hold's marker (no blocker is current
  // when it arrives). A Cancel of the task then withdraws every saved request, that one included: no pass may reopen the
  // Cancelled task on its authority.
  const liveRuns = async (f: Handover, refusedId: string) => (await receiverRuns(f))
    .filter(run => run.id !== refusedId && ["queued", "running", "scheduled_retry"].includes(run.status));
  const taskStatus = async (f: Handover) => (await db.select({ status: issues.status }).from(issues).where(eq(issues.id, f.issueId)))[0]!.status;
  /** The person cancels the task on the board: the real issue update route, which also stops the task's runs. */
  const cancelTask = async (f: Handover) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as any).actor = { type: "board", source: "local_implicit", userId: f.userId, companyIds: [f.companyId] };
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    const res = await request(app).patch(`/api/issues/${f.issueId}`).send({ status: "cancelled" });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
  };

  it.each([["the per-request worker on the linked follower", "follower"], ["the general pass", "general"]] as const)(
    "a Cancel after an unmarked linked follower is saved behind the parked hand-over withdraws both; %s does not reopen the task",
    async (_label, worker) => {
    const { f, refused, parked } = await parkedAndCleared();
    const chat = await linkChat(f);
    const service = chatChannelService(db, { heartbeat, publicBaseUrl: "http://localhost:3100" });
    try {
      const follower = await chatMessage(f, chat, service, "Also add a heading to count.md.");
      const [saved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, follower.receipt!.id));
      expect({ status: saved!.status, marked: Boolean(saved!.payload?.[PARKED_BEHIND_RECOVERY_HOLD_KEY]) },
        "the linked follower waits behind the parked hand-over, without the hold's marker")
        .toEqual({ status: "deferred_issue_execution", marked: false });
      // Re-read both rows: the follower's arrival re-admits the parked hand-over (post-commit), so its run R may already be
      // queued before the Cancel. Record it; the end state below takes it through the dispatcher.
      const [parkedNow] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked.id));
      const preCancelRuns = await liveRuns(f, refused.id);
      expect({ parked: parkedNow!.status, marked: Boolean(parkedNow!.payload?.[PARKED_BEHIND_RECOVERY_HOLD_KEY]),
        runs: preCancelRuns.map(run => ({ status: run.status, carries: carried(run) })) },
        "before the Cancel: the hand-over re-admitted into exactly one queued run").toEqual({ parked: expect.any(String), marked: true,
        runs: [{ status: "queued", carries: [f.commentId] }] });
      const preCancelRunId = preCancelRuns[0]!.id;
      // The person cancels the task before either request is delivered.
      await cancelTask(f);
      // A run admitted before the Cancel (the follower's arrival re-admits the parked hand-over) is not stopped by the
      // board's Cancel (base: a run still waiting in line is not the task's active run). Let the real dispatcher take it:
      // its preparation must refuse the Cancelled task without provider work, and its release must close the follower.
      // The run captured before the Cancel is still queued after it (the Cancel stops only the task's active run).
      const [stillQueued] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, preCancelRunId));
      expect(stillQueued!.status, "the pre-Cancel run survives the board's Cancel, queued").toBe("queued");
      const queuedBefore = [preCancelRunId];
      resetProcessRunAdmissionForTests();
      try {
        await heartbeat.resumeQueuedRuns();
        await expect.poll(async () => (await liveRuns(f, refused.id)).filter(run => queuedBefore.includes(run.id)).length,
          { timeout: 30_000, interval: 250 }).toBe(0);
      } finally { closeProcessRunAdmission(); }
      for (let i = 0; i < 3; i++) {
        if (worker === "follower") await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: follower.receipt!.id });
        else await pass();
        await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      }
      const ended = (await receiverRuns(f)).filter(run => queuedBefore.includes(run.id));
      const waiting = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
      const live = await liveRuns(f, refused.id);
      const label = (id: string) => id === f.commentId ? "hand-over" : id === follower.commentId ? "follower" : "other";
      const [followerAfter] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, follower.receipt!.id));
      const observed = {
        task: await taskStatus(f), runs: live.length, waiting: waiting.length,
        ended: ended.map(run => [run.status, run.errorCode, carried(run).map(label), run.processPid ?? null]),
        follower: [followerAfter!.status, followerAfter!.error],
        stillWaiting: waiting.map(wake => [wake.id === parked.id ? "hand-over" : wake.id === follower.receipt!.id ? "follower" : "other",
          Boolean(wake.payload?.[PARKED_BEHIND_RECOVERY_HOLD_KEY])]),
        live: live.map(run => [run.status, carried(run).map(label)]),
      };
      expect({ task: observed.task, runs: observed.runs, waiting: observed.waiting },
        `the Cancel stands and withdraws both saved requests; observed ${JSON.stringify(observed)}`)
        .toEqual({ task: "cancelled", runs: 0, waiting: 0 });
      // The run admitted before the Cancel ends without provider work: its preparation reaches the task's continuation,
      // which refuses the Cancelled task before any environment, runner or provider step.
      const turns = queuedBefore.length ? await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
        .where(and(inArray(heartbeatRunEvents.runId, queuedBefore), sql`${heartbeatRunEvents.eventType} like 'turn.%'`)) : [];
      const leases = queuedBefore.length ? await db.select({ id: environmentLeases.id }).from(environmentLeases)
        .where(inArray(environmentLeases.heartbeatRunId, queuedBefore)) : [];
      expect({ ended: ended.map(run => ({ status: run.status, errorCode: run.errorCode, pid: run.processPid ?? null,
        processStartedAt: run.processStartedAt ?? null, nativeSession: run.nativeSessionId ?? null, runner: run.runnerInstanceId ?? null,
        providerWorkStarted: (run.resultJson?.executionRecovery as Record<string, unknown> | undefined)?.providerWorkStarted })),
        turns: turns.length, leases: leases.length },
        `the early run is refused at the continuation; observed ${JSON.stringify(observed)}`)
        .toEqual({ ended: queuedBefore.map(() => ({ status: "cancelled", errorCode: "continuation_task_ownership_changed", pid: null,
          processStartedAt: null, nativeSession: null, runner: null, providerWorkStarted: false })), turns: 0, leases: 0 });
      // The follower is closed out, never run and not left saved: either the release closes it as terminal-task input, or
      // the chat owner withdraws it as a closed task's source, whichever reaches it first.
      expect([{ status: "cancelled", error: TERMINAL_TASK_DEFERRED_WAKE_REASON }, { status: "skipped", error: "task_closed" }],
        `the follower is closed out; observed ${JSON.stringify(observed)}`)
        .toContainEqual({ status: followerAfter!.status, error: followerAfter!.error });
    } finally { await service.shutdown(); }
  }, 60_000);

  it("a Cancel that takes the task lock right after the follower's receipt, before the hand-over is re-admitted: nothing runs, the follower alone cannot revive the task, the Board's worker drains it", async () => {
    const { f, refused, parked } = await parkedAndCleared();
    const chat = await linkChat(f);
    const service = chatChannelService(db, { heartbeat, publicBaseUrl: "http://localhost:3100" });
    try {
      let followerSent: Promise<Awaited<ReturnType<typeof chatMessage>>> | undefined;
      let cancelled: Promise<void> | undefined;
      let releaseCancel!: () => void;
      const cancelGate = new Promise<void>(resolve => { releaseCancel = resolve; });
      let cancelHeld!: () => void;
      const cancelHolding = new Promise<void>(resolve => { cancelHeld = resolve; });
      // Holds the Cancel's status write (inside its transaction, with the task lock) until the test has looked.
      const holdCancel = db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtext(${`test-hold-cancel:${f.issueId}`})::bigint)`);
        cancelHeld();
        await cancelGate;
      });
      await cancelHolding;
      let beforeMutation: Record<string, unknown> | undefined;
      try {
        await db.transaction(async tx => {
          await tx.execute(sql`select pg_advisory_xact_lock(hashtext(${`test-hold-chat-receipt:${f.issueId}`})::bigint)`);
          // The follower's admission takes the task lock and waits at its receipt's insert.
          followerSent = chatMessage(f, chat, service, "Also add a heading to count.md.");
          await awaitWaiters(1);
          // The board's Cancel queues behind it on the task lock.
          cancelled = cancelTask(f);
          await awaitWaiters(2);
        });
        // The follower's admission commits; the Cancel takes the task lock and waits at its status write. (The follower's
        // own post-commit work may wait behind the Cancel on the task lock, so it is not awaited here.) Look immediately
        // before the write.
        const committedFollower = async () => (await db.select().from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, f.companyId), sql`${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'`,
          sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`)))[0];
        await expect.poll(async () => Boolean(await committedFollower()), { timeout: 15_000, interval: 20 }).toBe(true);
        await expect.poll(async () => Number(((await db.execute(sql`select count(*)::int as n from pg_locks l
          join pg_stat_activity a on a.pid = l.pid where not l.granted and l.locktype = 'advisory'
          and a.datname = current_database()`)) as unknown as Array<{ n: number }>)[0]?.n ?? 0), { timeout: 15_000, interval: 20 })
          .toBeGreaterThan(0);
        const [parkedBefore] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked.id));
        const followerBefore = await committedFollower();
        beforeMutation = { task: await taskStatus(f), live: (await liveRuns(f, refused.id)).length,
          board: [parkedBefore!.status, Boolean(parkedBefore!.payload?.[PARKED_BEHIND_RECOVERY_HOLD_KEY])],
          follower: [followerBefore!.status, Boolean(followerBefore!.payload?.[PARKED_BEHIND_RECOVERY_HOLD_KEY])] };
      } finally {
        releaseCancel();
        await holdCancel;
      }
      expect(beforeMutation, "immediately before the Cancel's write: the marked Board receipt and the unmarked follower both saved, nothing live")
        .toEqual({ task: "todo", live: 0, board: ["deferred_issue_execution", true], follower: ["deferred_issue_execution", false] });
      const follower = await followerSent!;
      await cancelled!;
      // Re-read both rows: nothing queued before (or by) the Cancel; the follower saved unmarked; the task cancelled.
      const [parkedNow] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked.id));
      const [followerNow] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, follower.receipt!.id));
      expect({ task: await taskStatus(f), live: (await liveRuns(f, refused.id)).length,
        follower: [followerNow!.status, Boolean(followerNow!.payload?.[PARKED_BEHIND_RECOVERY_HOLD_KEY])], parked: parkedNow!.status },
        "after the Cancel: no run, the follower saved without the marker").toMatchObject({ task: "cancelled", live: 0,
        follower: ["deferred_issue_execution", false] });
      // The follower alone cannot revive the task.
      for (let i = 0; i < 3; i++) await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: follower.receipt!.id });
      expect({ task: await taskStatus(f), live: (await liveRuns(f, refused.id)).length }, "the follower alone does not revive the task")
        .toEqual({ task: "cancelled", live: 0 });
      // The Board's own worker (the hand-over's request) closes it, with nothing started, before any general pass.
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: parked.id });
      const [boardAfter] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, parked.id));
      expect({ board: boardAfter!.status, task: await taskStatus(f), live: (await liveRuns(f, refused.id)).length },
        `after the Board's own worker: ${JSON.stringify([boardAfter!.status, boardAfter!.error])}`)
        .toEqual({ board: "cancelled", task: "cancelled", live: 0 });
      // Then the general pass and the stranded-work sweep leave nothing.
      for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
      const waiting = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution");
      expect({ task: await taskStatus(f), live: (await liveRuns(f, refused.id)).length, waiting: waiting.length },
        `drained: ${JSON.stringify(waiting.map(wake => [wake.id === parked.id ? "hand-over" : wake.id === follower.receipt!.id ? "follower" : "other", wake.reason]))}`)
        .toEqual({ task: "cancelled", live: 0, waiting: 0 });
    } finally { await service.shutdown(); }
  }, 60_000);

  it("with the receiver busy, a correction sent after the first linked message never runs before it", async () => {
    const { f, refused } = await parkedAndCleared();
    const chat = await linkChat(f);
    const service = chatChannelService(db, { heartbeat, publicBaseUrl: "http://localhost:3100" });
    try {
      // A waits behind the parked hand-over; the hand-over is re-admitted into a run that cannot start yet (admission is
      // closed here, as for a receiver busy with another run).
      const first = await chatMessage(f, chat, service, "Add a heading to count.md.");
      // The same person corrects it before anything is dispatched.
      const second = await chatMessage(f, chat, service, "Correction: make the heading level two.");
      for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
      const runs = (await receiverRuns(f)).filter(run => run.id !== refused.id && ["queued", "running", "scheduled_retry"].includes(run.status));
      const saved = (await receiverWakes(f)).filter(wake => wake.status === "deferred_issue_execution")
        .flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload));
      const label = (id: string) => id === f.commentId ? "hand-over" : id === first.commentId ? "A" : id === second.commentId ? "B" : "other";
      const observed = { runs: runs.map(run => carried(run).map(label)), saved: saved.map(label) };
      // B never rides in a run that does not carry A ahead of it.
      for (const run of runs) {
        const ids = carried(run);
        if (ids.includes(second.commentId)) expect(ids.includes(first.commentId) && ids.indexOf(first.commentId) < ids.indexOf(second.commentId),
          `the correction runs only after the first message; observed ${JSON.stringify(observed)}`).toBe(true);
      }
      // Each message is in exactly one place, run or saved.
      for (const id of [first.commentId, second.commentId])
        expect(runs.filter(run => carried(run).includes(id)).length + saved.filter(savedId => savedId === id).length,
          `${label(id)} once; observed ${JSON.stringify(observed)}`).toBe(1);
    } finally { await service.shutdown(); }
  }, 60_000);

  it("control: a new linked chat message after the Cancel is declined by its own authorization, as before; nothing runs", async () => {
    const { f, refused } = await parkedAndCleared();
    const chat = await linkChat(f);
    const service = chatChannelService(db, { heartbeat, publicBaseUrl: "http://localhost:3100" });
    try {
      await cancelTask(f);
      for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
      const message = await chatMessage(f, chat, service, "Please pick this up again.", false);
      expect({ action: message.action.status, code: (message.action.result as Record<string, unknown> | null)?.code, receipt: message.receipt },
        "the inbound wake's own authorization declines a Cancelled task").toEqual({ action: "failed",
        code: "inbound_wakeup_authorization_changed", receipt: null });
      for (let i = 0; i < 3; i++) { await pass(); await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId }); }
      expect({ task: await taskStatus(f), runs: (await liveRuns(f, refused.id)).filter(run => carried(run).includes(message.commentId)).length })
        .toEqual({ task: "cancelled", runs: 0 });
    } finally { await service.shutdown(); }
  }, 60_000);
});
