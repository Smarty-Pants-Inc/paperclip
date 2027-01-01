import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatActions, chatConversations, chatDeliveries, chatEndpoints, chatExternalPrincipals, companies,
  companyMemberships, createDb, heartbeatRuns, issueComments, issues, toolApplications, toolConnections } from "@paperclipai/db";
import { createInboundWakeups } from "../services/chat-channels/inbound/wakeups.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { prepareConversationTurn } from "../services/agent-conversations.js";
import { requeueNativePreDispatchInput } from "../services/native-runtime/native-predispatch-input.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { configureAgentLifecycle, createAgentLifecycle, createAgentLifecycleEffects } from "../services/agent-lifecycle.js";
import { applyAgentPolicyHoldsInTransaction } from "../modules/agent-lifecycle/index.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { createDurableChatWakeupRequest, registerDeferredChatWakeOwner } from "../services/durable-chat-wakeup.js";
import { settleProviderReturnedStopInput } from "../services/person-stop-before-turn.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";

// An agent HELD in "pausing": the Pause's Stop cannot prove its run stopped (the run's process is
// still alive), so the lifecycle worker retries the Pause, and every retry runs the pause's stop
// again (agent-lifecycle-driver.ts). A person's message that reaches the agent while it shows
// "Pausing" must not be cancelled by such a retry: it waits, and is sent once when the pause is
// lifted. Real PostgreSQL, the real lifecycle worker and driver, the production heartbeat queue.
// Run admission is closed, so an admitted run stays queued and is read from its row.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a message that reaches an agent while its Pause is still stopping", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const workers: ReturnType<typeof configureAgentLifecycle>[] = [];
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("pausing-keeps-new-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => {
    for (const work of workers) await work.stop();
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /** A task whose run is live, then a manual Pause whose first pass cannot prove the run stopped. */
  async function pausingAgent() {
    const companyId = randomUUID(), agentId = randomUUID(), userId = `user-${randomUUID()}`, otherUserId = `user-${randomUUID()}`;
    for (const id of [userId, otherUserId]) {
      await db.insert(authUsers).values({ id, name: "Person", email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    }
    await db.insert(companies).values({ id: companyId, name: "Pausing", issuePrefix: `K${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    for (const id of [userId, otherUserId]) {
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", lifecycleState: "ready",
      adapterType: "claude_local", adapterConfig: {},
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    const [task] = await db.insert(issues).values({ companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId }).returning();
    const startedAt = new Date(Date.now() - 60_000);
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", invocationSource: "on_demand",
      runtimeMode: "legacy", runtimeModeResolvedAt: startedAt, startedAt, processPid: process.pid, responsibleUserId: userId,
      runnerProfileJson: { adapterDispatch: { adapterType: "claude_local" } },
      contextSnapshot: { issueId: task!.id, taskId: task!.id } }).returning();
    await db.update(issues).set({ executionRunId: run!.id, executionLockedAt: startedAt }).where(eq(issues.id, task!.id));
    const lifecycle = createAgentLifecycle(db);
    const work = configureAgentLifecycle(db, createLifecycleDriver(db, {} as never));
    workers.push(work);
    // A wake saved before the Pause (an ordinary queued request of the person's, never started).
    const [early] = await db.insert(issueComments).values({ companyId, issueId: task!.id, authorType: "user", authorUserId: userId,
      body: "sent before the Pause", createdAt: new Date(Date.now() - 30_000) }).returning();
    const [earlyWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "queued", requestedByActorType: "user", requestedByActorId: userId,
      createdAt: new Date(Date.now() - 30_000), requestedAt: new Date(Date.now() - 30_000),
      payload: { issueId: task!.id, commentId: early!.id, _paperclipWakeContext: { issueId: task!.id, wakeCommentId: early!.id,
        wakeCommentIds: [early!.id], source: "issue.comment", wakeReason: "issue_commented" } } }).returning();
    await lifecycle.pauseAgent(agentId);
    await work.process(agentId);
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    expect(agent).toMatchObject({ lifecycleState: "pausing", status: "paused" });
    expect(agent!.lifecycleOperation).toMatchObject({ pendingReason: "run_process_alive" });
    return { companyId, agentId, userId, otherUserId, task: task!, run: run!, lifecycle, work, earlyWakeId: earlyWake!.id, earlyCommentId: early!.id };
  }
  type Held = Awaited<ReturnType<typeof pausingAgent>>;

  const current = async (f: Held) => (await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!;
  /** One lifecycle retry of the Pause: the worker's own host step for the still-pausing agent. */
  async function retryPass(f: Held) {
    const agent = await current(f);
    expect(agent.lifecycleState).toBe("pausing");
    expect(await createLifecycleDriver(db, {} as never).runHost(agent as never)).toEqual({ pending: "run_process_alive" });
  }
  const wake = async (id: string) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0]!;
  const runsAfterPause = async (f: Held) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
    .filter(run => run.id !== f.run.id);
  const runsCarrying = async (f: Held, commentId: string) => (await runsAfterPause(f)).filter(run => run.status !== "cancelled"
    && ((run.contextSnapshot as { wakeCommentIds?: unknown[] } | null)?.wakeCommentIds ?? []).includes(commentId));
  /** The run's process ends; the next lifecycle pass proves the stop and the agent is paused. */
  async function settlePause(f: Held) {
    await db.update(heartbeatRuns).set({ processPid: null,
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"executionCancellation":{"state":"acknowledged"}}'::jsonb` })
      .where(eq(heartbeatRuns.id, f.run.id));
    await db.update(agents).set({ lifecycleOperation: sql`${agents.lifecycleOperation} - 'retryAt'` }).where(eq(agents.id, f.agentId));
    await f.work.process(f.agentId);
    expect((await current(f)).lifecycleState).toBe("paused");
  }
  /** Resume: the lifecycle reaches ready (its ready step promotes the pause's saved work), then
   * stranded recovery and worker passes 30 s apart. */
  async function resume(f: Held) {
    await f.lifecycle.resumeAgent(f.agentId);
    await f.work.process(f.agentId);
    expect(await current(f)).toMatchObject({ lifecycleState: "ready" });
    for (let pass = 0; pass < 3; pass += 1) {
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    }
  }

  /** The run that took the earlier task message finishes (its outcome is outside this test), releasing the task. */
  async function finishTaskRuns(f: Held) {
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, f.companyId),
      sql`${heartbeatRuns.id} <> ${f.run.id}`, eq(heartbeatRuns.status, "queued")));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.task.id));
  }

  /** The chat's inbound owner, as the chat service registers it: it re-admits the saved receipt. */
  function chatOwner(f: Held, commentId: string) {
    return registerDeferredChatWakeOwner(db, async scope => {
      await chatIngress(f, scope.requestId, commentId, true);
    });
  }
  /** A person's chat message through the chat path's admission call (issue-assignment-wakeup.ts). */
  async function chatIngress(f: Held, actionId: string, commentId: string, resumeDeferred = false) {
    const request = createDurableChatWakeupRequest({ id: actionId, companyId: f.companyId, agentId: f.agentId, issueId: f.task.id,
      commentId, requestedByActorType: "user", requestedByActorId: f.userId, requestedAt: new Date(),
      ...(resumeDeferred ? { resumeDeferred: true as const } : {}), authorize: async () => {} });
    return heartbeat.wakeup(f.agentId, { source: "assignment", triggerDetail: "system", reason: "External chat message received",
      payload: { issueId: f.task.id, mutation: "chat_message_received", wakeCommentId: commentId },
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.task.id, taskId: f.task.id, wakeCommentId: commentId, commentId, source: "chat:telegram",
        wakeReason: "External chat message received" },
      durableChatRequest: request,
    }).catch(error => error);
  }

  it("keeps a chat message saved while the agent is pausing, and sends it once after the pause", async () => {
    const f = await pausingAgent();
    const [message] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.task.id, authorType: "user",
      authorUserId: f.userId, body: "chat: are you still there?" }).returning();
    // The chat's durable receipt, saved behind the task's run (its shape at admission), after the Pause began.
    const actionId = randomUUID();
    const { idempotencyKey } = createDurableChatWakeupRequest({ id: actionId, companyId: f.companyId, agentId: f.agentId,
      issueId: f.task.id, commentId: message!.id, requestedByActorType: "user", requestedByActorId: f.userId,
      requestedAt: new Date(), authorize: async () => {} });
    await db.insert(agentWakeupRequests).values({ id: actionId, idempotencyKey, companyId: f.companyId, agentId: f.agentId,
      source: "assignment", triggerDetail: "system", reason: "External chat message received", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: f.userId,
      payload: { issueId: f.task.id, mutation: "chat_message_received", wakeCommentId: message!.id,
        _paperclipWakeContext: { issueId: f.task.id, taskId: f.task.id, source: "chat:telegram", wakeReason: "External chat message received",
          commentId: message!.id, wakeCommentId: message!.id, wakeCommentIds: [message!.id] } } });

    await retryPass(f);
    const kept = await wake(actionId);
    expect(kept, "the pause's retry must not cancel a message that arrived while pausing").toMatchObject({
      status: "deferred_issue_execution", runId: null, error: null });
    // The person's wake saved before the Pause is kept as the Pause's own saved message.
    expect(await wake(f.earlyWakeId)).toMatchObject({ status: "deferred_issue_execution", payload: { executionWait: { trigger: "pause_lifted" } } });
    // The person sends it again (the chat path replays the same delivery): no second receipt.
    await chatIngress(f, actionId, message!.id);
    await retryPass(f);
    expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
      .filter(row => queuedCommentIdsFromWakePayload(row.payload).includes(message!.id))).toHaveLength(1);
    expect(await runsAfterPause(f), "no run starts while the agent is pausing").toEqual([]);

    const unregister = chatOwner(f, message!.id);
    try {
      await settlePause(f);
      await retryPass(f).catch(() => undefined);
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      expect(await runsAfterPause(f), "no run starts while the agent is paused").toEqual([]);
      expect((await wake(actionId)).status).toBe("deferred_issue_execution");
      await resume(f);
      await chatIngress(f, actionId, message!.id);
      await resume(f);
      // The person's message saved before the Pause took the task's next run; the chat message is still
      // owed behind it. That run finishes (its outcome is outside this test), releasing the task.
      expect(await runsCarrying(f, f.earlyCommentId)).toHaveLength(1);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, f.companyId),
        sql`${heartbeatRuns.id} <> ${f.run.id}`, eq(heartbeatRuns.status, "queued")));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.task.id));
      await resume(f);
      await chatIngress(f, actionId, message!.id);
      await resume(f);
    } finally { unregister(); }
    expect(await runsCarrying(f, message!.id), "the kept chat message is sent exactly once").toHaveLength(1);
  }, 120_000);

  it("keeps a chat message saved while the agent is pausing, and the production chat owner re-admits it once", async () => {
    const f = await pausingAgent();
    // The chat's own records: an endpoint on the agent, the task's conversation, a processed delivery and its
    // processed inbound_wakeup action, whose id is the durable receipt's id (chat-channels/inbound/wakeups.ts).
    const [application] = await db.insert(toolApplications).values({ companyId: f.companyId, name: "Telegram", type: "mcp_http" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId: f.companyId, applicationId: application!.id,
      uid: randomUUID(), name: "Telegram", transport: "rest_api" }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId: f.companyId, connectionId: connection!.id, provider: "telegram",
      publicId: randomUUID(), assignedAgentId: f.agentId, status: "active" }).returning();
    const [principal] = await db.insert(chatExternalPrincipals).values({ companyId: f.companyId, provider: "telegram",
      providerAccountId: "bot", externalId: "42", kind: "user" }).returning();
    const [conversation] = await db.insert(chatConversations).values({ companyId: f.companyId, endpointId: endpoint!.id,
      issueId: f.task.id, externalConversationId: "42", externalLabel: "Chat", state: "active" }).returning();
    const [message] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.task.id, authorType: "user",
      authorUserId: f.userId, body: "chat: still there?" }).returning();
    const [delivery] = await db.insert(chatDeliveries).values({ companyId: f.companyId, endpointId: endpoint!.id,
      conversationId: conversation!.id, principalId: principal!.id, providerEventId: randomUUID(), deduplicationKey: randomUUID(),
      eventKind: "message", state: "processed", normalizedEvent: {} }).returning();
    const [action] = await db.insert(chatActions).values({ companyId: f.companyId, endpointId: endpoint!.id,
      conversationId: conversation!.id, deliveryId: delivery!.id, principalId: principal!.id, kind: "inbound_wakeup",
      providerActionId: `inbound_wakeup:${delivery!.id}`, status: "processed", updatedAt: new Date(),
      payload: { version: 1, agentId: f.agentId, issueId: f.task.id, commentId: message!.id,
        sessionGeneration: conversation!.sessionGeneration, requestedByActorType: "user", requestedByActorId: f.userId } }).returning();
    const { idempotencyKey } = createDurableChatWakeupRequest({ id: action!.id, companyId: f.companyId, agentId: f.agentId,
      issueId: f.task.id, commentId: message!.id, requestedByActorType: "user", requestedByActorId: f.userId,
      requestedAt: action!.createdAt, authorize: async () => {} });
    await db.insert(agentWakeupRequests).values({ id: action!.id, idempotencyKey, companyId: f.companyId, agentId: f.agentId,
      source: "assignment", triggerDetail: "system", reason: "External chat message received", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: f.userId,
      payload: { issueId: f.task.id, mutation: "chat_message_received", wakeCommentId: message!.id,
        _paperclipWakeContext: { issueId: f.task.id, taskId: f.task.id, source: "chat:telegram", wakeReason: "External chat message received",
          commentId: message!.id, wakeCommentId: message!.id, wakeCommentIds: [message!.id] } } });
    // The production inbound owner; only its live chat authority (endpoint, principal, delivery) is this fixture's.
    const owner = createInboundWakeups(db, {
      authorizeInboundWakeup: async () => { throw new Error("unused"); },
      authorizeInboundWorkStart: async (tx, source) => {
        const [issue] = await tx.select().from(issues).where(eq(issues.id, f.task.id)).for("update");
        const [current] = await tx.select().from(chatDeliveries).where(eq(chatDeliveries.id, source.deliveryId!));
        return { issue: issue!, endpoint: endpoint!, conversation: conversation!, delivery: current!, resource: null };
      },
      attachmentOmissionDetail: () => null,
      isExternalActionAuthorizationChange: error =>
        (error as { details?: { code?: string } }).details?.code === "chat_action_authorization_changed",
      redactError: error => String(error), fetchImpl: async () => { throw new Error("unused"); }, heartbeat,
    } as Parameters<typeof createInboundWakeups>[1]);
    try {
      await retryPass(f);
      expect(await wake(action!.id), "the pause's retry must not cancel a message that arrived while pausing").toMatchObject({
        status: "deferred_issue_execution", runId: null, error: null });
      await retryPass(f);
      expect(await runsAfterPause(f), "no run starts while the agent is pausing").toEqual([]);
      await settlePause(f);
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
      expect(await runsAfterPause(f), "no run starts while the agent is paused").toEqual([]);
      await resume(f);
      // The person's message saved before the Pause takes the task's next run; the chat message is still owed behind it.
      expect(await runsCarrying(f, f.earlyCommentId)).toHaveLength(1);
      expect(await wake(action!.id)).toMatchObject({ status: "deferred_issue_execution", runId: null });
      await finishTaskRuns(f);
      await resume(f);
      expect(await runsCarrying(f, message!.id), "the production owner re-admits the kept chat message once").toHaveLength(1);
      await resume(f);
    } finally { owner.unregisterDeferredWakeOwner(); }
    expect(await runsCarrying(f, message!.id), "and never a second time").toHaveLength(1);
  }, 120_000);

  it("keeps a person's task message re-admitted while the agent is pausing, and still returns the stopper's text", async () => {
    const f = await pausingAgent();
    // A person's Stop on the still-running turn, pressed while the agent shows Pausing. Pi hands back
    // the stopper's own earlier message (back to the input box) and another person's message.
    const pressedAt = new Date();
    const [own] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.task.id, authorType: "user",
      authorUserId: f.userId, body: "the stopper's own text", createdAt: new Date(pressedAt.getTime() - 5_000) }).returning();
    const [other] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.task.id, authorType: "user",
      authorUserId: f.otherUserId, body: "another person's task message", createdAt: new Date(pressedAt.getTime() - 4_000) }).returning();
    await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
      || ${JSON.stringify({ personStop: { requestedAt: pressedAt.toISOString(), userId: f.userId } })}::jsonb` })
      .where(eq(heartbeatRuns.id, f.run.id));
    const handBack = async () => settleProviderReturnedStopInput(db,
      (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id)))[0]!, [own!.id, other!.id]);
    await handBack();
    const readmitted = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
      .filter(row => queuedCommentIdsFromWakePayload(row.payload).includes(other!.id));
    expect(readmitted).toHaveLength(1);

    await retryPass(f);
    expect(await wake(readmitted[0]!.id), "the pause's retry must not cancel a message that arrived while pausing").toMatchObject({
      status: "deferred_issue_execution", runId: null });
    expect(await wake(f.earlyWakeId)).toMatchObject({ status: "deferred_issue_execution", payload: { executionWait: { trigger: "pause_lifted" } } });
    // The Stop still returns the stopper's own text to their input box.
    const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    expect(JSON.stringify((stopped!.resultJson as { personStop?: unknown }).personStop)).toContain(own!.id);
    // The hand-back replays: no second wake for the same message.
    await handBack();
    await retryPass(f);
    expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
      .filter(row => queuedCommentIdsFromWakePayload(row.payload).includes(other!.id))).toHaveLength(1);
    expect(await runsAfterPause(f), "no run starts while the agent is pausing").toEqual([]);

    await settlePause(f);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(await runsAfterPause(f), "no run starts while the agent is paused").toEqual([]);
    await resume(f);
    await resume(f);
    expect(await runsCarrying(f, other!.id), "the kept task message is sent exactly once").toHaveLength(1);
    expect(await runsCarrying(f, own!.id), "the stopper's own text goes back to them, not to a run").toEqual([]);
  }, 120_000);

  it("keeps a person's queued task message that reached the agent while pausing as a saved message", async () => {
    const f = await pausingAgent();
    const [message] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.task.id, authorType: "user",
      authorUserId: f.userId, body: "queued while pausing" }).returning();
    const [queued] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "queued", requestedByActorType: "user", requestedByActorId: f.userId,
      idempotencyKey: `conversation-comment:${message!.id}`,
      payload: { issueId: f.task.id, commentId: message!.id, _paperclipWakeContext: { issueId: f.task.id,
        taskId: f.task.id, commentId: message!.id, wakeCommentId: message!.id, wakeCommentIds: [message!.id], source: "issue.comment",
        wakeReason: "issue_commented" } } }).returning();
    await retryPass(f);
    expect(await wake(queued!.id), "kept as the paused agent's saved message").toMatchObject({
      status: "deferred_issue_execution", runId: null, error: null,
      payload: { executionWait: { reason: "agent.not_invokable", trigger: "pause_lifted" } } });
    await retryPass(f);
    expect((await wake(queued!.id)).status).toBe("deferred_issue_execution");
    expect(await runsAfterPause(f)).toEqual([]);
    await settlePause(f);
    expect(await runsAfterPause(f)).toEqual([]);
    await resume(f);
    await resume(f);
    expect(await runsCarrying(f, message!.id), "the kept message is sent exactly once").toHaveLength(1);
  }, 120_000);

  /** A person's comment wake, queued with no run, written while the agent shows Pausing. */
  async function personCommentWake(f: Held, issueId: string | null, reason: string, extra: Record<string, unknown> = {}) {
    const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: issueId ?? f.task.id, authorType: "user",
      authorUserId: f.userId, body: `@Worker ${reason}` }).returning();
    const context = { ...(issueId ? { issueId, taskId: issueId } : {}), commentId: comment!.id, wakeCommentId: comment!.id,
      wakeCommentIds: [comment!.id], source: reason === "issue_comment_mentioned" ? "comment.mention" : "issue.comment", wakeReason: reason };
    const [row] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
      triggerDetail: "manual", reason, status: "queued", requestedByActorType: "user", requestedByActorId: f.userId,
      payload: { ...(issueId ? { issueId } : {}), commentId: comment!.id, _paperclipWakeContext: context, ...extra } }).returning();
    return { wakeId: row!.id, commentId: comment!.id };
  }
  /** Each wake ends cancelled by this stop, as such a wake made before the Pause, and stays so after two Resumes. */
  async function cancelledAsBefore(f: Held, wakes: { wakeId: string; commentId?: string }[]) {
    await retryPass(f);
    for (const { wakeId } of wakes) {
      const row = await wake(wakeId);
      expect(row, `handled as a wake made before the Pause: cancelled, not saved (${row.reason}${row.idempotencyKey ?? ""})`).toMatchObject({
        status: "cancelled", runId: null });
    }
    // The person's wake saved before the Pause is kept as the Pause's own saved message.
    expect(await wake(f.earlyWakeId)).toMatchObject({ status: "deferred_issue_execution", payload: { executionWait: { trigger: "pause_lifted" } } });
    await settlePause(f);
    await resume(f);
    await resume(f);
    for (const { wakeId, commentId } of wakes) {
      expect((await wake(wakeId)).status, "never left waiting after the pause lifts").toBe("cancelled");
      if (commentId) expect(await runsCarrying(f, commentId)).toEqual([]);
    }
  }

  it("cancels a person's mention on a task not assigned to the agent, and one naming no task, never leaving them waiting", async () => {
    const f = await pausingAgent();
    // Another task, not the agent's: a person mentions the agent there while it shows Pausing.
    const [elsewhere] = await db.insert(issues).values({ companyId: f.companyId, title: "Someone else's task", status: "todo",
      responsibleUserId: f.userId }).returning();
    const mention = await personCommentWake(f, elsewhere!.id, "issue_comment_mentioned");
    // A person's comment wake that names no task: the pause-lifted pass joins on the task, so it could never be sent.
    const noTask = await personCommentWake(f, null, "issue_commented");
    await cancelledAsBefore(f, [mention, noTask]);
    expect((await wake(mention.wakeId)).error).toBe("Agent lifecycle stop requested");
  }, 120_000);

  it("leaves a failed start's unread input for the next turn without making it a new request", async () => {
    const f = await pausingAgent();
    const { companyId, agentId, userId } = f;
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } }).where(eq(agents.id, agentId));
    const [chat] = await db.insert(issues).values({ companyId, title: "Notes", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    const issueId = chat!.id;
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Still waiting" }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      responsibleUserId: userId, status: "failed", errorCode: "setup_failed", finishedAt: new Date(),
      contextSnapshot: { issueId, wakeReason: "issue_commented", conversationSessionGeneration: chat!.conversationSessionGeneration,
        wakeCommentId: message!.id }, resultJson: { nativePreDispatchFailure: { version: 1, providerWorkStarted: false } } }).returning();
    await requeueNativePreDispatchInput(db, run!);
    const [saved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${run!.id}`));
    expect(saved).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: { preDispatchInputOnly: true } });
    await retryPass(f);
    await settlePause(f);
    await resume(f);
    expect(await wake(saved!.id)).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: saved!.payload });
    expect(await runsCarrying(f, message!.id)).toEqual([]);

    // The user changes chats instead of continuing this one. No future opening can take that receipt.
    const [reset] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "/new" }).returning();
    const [next] = await db.insert(heartbeatRuns).values({ companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      responsibleUserId: userId, status: "running", contextSnapshot: { issueId, wakeCommentId: reset!.id } }).returning();
    await db.update(issues).set({ executionRunId: next!.id }).where(eq(issues.id, issueId));
    expect((await prepareConversationTurn(db, next!)).reset).toBe(true);
    expect(await wake(saved!.id)).toMatchObject({ status: "cancelled", runId: null });
  }, 120_000);

  it("cancels a timer, an automation, another agent's hand-over with a wait, and a run's input-only receipt, as before", async () => {
    const f = await pausingAgent();
    const context = { issueId: f.task.id, taskId: f.task.id };
    const rows = await db.insert(agentWakeupRequests).values([
      { companyId: f.companyId, agentId: f.agentId, source: "timer", triggerDetail: "system", reason: "heartbeat_timer",
        status: "queued", requestedByActorType: "system", payload: { issueId: f.task.id, _paperclipWakeContext: context } },
      { companyId: f.companyId, agentId: f.agentId, source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved",
        status: "queued", requestedByActorType: "system", payload: { issueId: f.task.id, _paperclipWakeContext: context } },
      // Another agent's hand-over, saved with a wait of its own (behind the task's lock).
      { companyId: f.companyId, agentId: f.agentId, source: "assignment", triggerDetail: "system", reason: "issue_assigned",
        status: "deferred_issue_execution", requestedByActorType: "agent", requestedByActorId: randomUUID(),
        payload: { issueId: f.task.id, _paperclipWakeContext: { ...context, wakeReason: "issue_assigned" },
          executionWait: { reason: "issue_execution_locked", trigger: "lock_released", message: "Waiting for the task's run." } } },
    ]).returning({ id: agentWakeupRequests.id });
    // A person's comment the stopped run had already taken, saved again as its input only: not a new act of the person.
    const inputOnly = await personCommentWake(f, f.task.id, "issue_commented", { preDispatchInputOnly: true });
    await cancelledAsBefore(f, [...rows.map(row => ({ wakeId: row.id })), inputOnly]);
  }, 120_000);

  it("cancels a person's message written while an archived company's agent is pausing, as before", async () => {
    const f = await pausingAgent();
    // The company is archived while the agent is still stopping: an archived company never resumes.
    await db.update(companies).set({ status: "archived" }).where(eq(companies.id, f.companyId));
    await db.transaction(async tx => applyAgentPolicyHoldsInTransaction(tx as never, createAgentLifecycleEffects(), f.companyId, f.agentId,
      { companyStatus: "archived" }));
    expect(await current(f)).toMatchObject({ lifecycleState: "pausing" });
    expect((await current(f)).lifecycleHolds).toContain("company_archived");
    const message = await personCommentWake(f, f.task.id, "issue_commented");
    await retryPass(f);
    expect(await wake(message.wakeId), "an archived company's stop cancels it, not saved").toMatchObject({ status: "cancelled", runId: null });
    expect(await runsAfterPause(f)).toEqual([]);
  }, 120_000);
});
