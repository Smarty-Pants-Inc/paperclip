import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../services/agent-lifecycle.js";
import { budgetService, deliverBudgetEnforcement, flushBudgetEvaluationWork } from "../services/budgets.js";
import { costService } from "../services/costs.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { createDurableChatWakeupRequest, registerDeferredChatWakeOwner } from "../services/durable-chat-wakeup.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";

// A person's message saved for an agent BEFORE its Pause, still waiting (queued, or saved behind the
// task's run) when the Pause's stop runs. Whatever caused the pause (a budget hold, a manual Pause
// with another hold, a manual Pause alone), the message is the person's accepted work: the stop keeps
// it, and it is sent once when the pause lifts. A wake that is not a person's (a timer, an automation,
// another agent's hand-over) is cancelled as before. A budget hold comes through the product's hard
// stop: a cost over the agent's limit, the budget evaluation, then the budget Stop's delivery (its
// sweep of the agent's waiting wakes and runs). Real PostgreSQL, the real lifecycle worker and
// driver, the production heartbeat queue. Run admission is closed, so an admitted run stays queued.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a person's message saved before a Pause, through the lifecycle stop and the budget hard stop", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const workers: ReturnType<typeof configureAgentLifecycle>[] = [];
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("pause-keeps-person-any-");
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

  /** A task whose run is live, with a person's message and other wakes waiting for the agent. */
  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), peerId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Pause", issuePrefix: `G${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    for (const id of [agentId, peerId]) {
      await db.insert(agents).values({ id, companyId, name: id === agentId ? "Worker" : "Peer", role: "engineer", status: "idle",
        lifecycleState: "ready", adapterType: "claude_local", adapterConfig: {},
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    }
    const [task] = await db.insert(issues).values({ companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId }).returning();
    const startedAt = new Date(Date.now() - 60_000);
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", invocationSource: "on_demand",
      runtimeMode: "legacy", runtimeModeResolvedAt: startedAt, startedAt, processPid: process.pid, responsibleUserId: userId,
      runnerProfileJson: { adapterDispatch: { adapterType: "claude_local" } }, contextSnapshot: { issueId: task!.id, taskId: task!.id } }).returning();
    await db.update(issues).set({ executionRunId: run!.id, executionLockedAt: startedAt }).where(eq(issues.id, task!.id));
    const lifecycle = createAgentLifecycle(db);
    const work = configureAgentLifecycle(db, createLifecycleDriver(db, {} as never));
    workers.push(work);
    const comment = async (body: string, author: { userId?: string; agentId?: string }) => (await db.insert(issueComments).values({
      companyId, issueId: task!.id, authorType: author.userId ? "user" : "agent", authorUserId: author.userId ?? null,
      authorAgentId: author.agentId ?? null, body, createdAt: new Date(Date.now() - 20_000) }).returning())[0]!;
    const context = (commentId: string, extra: Record<string, unknown> = {}) => ({ issueId: task!.id, taskId: task!.id, commentId,
      wakeCommentId: commentId, wakeCommentIds: [commentId], ...extra });
    const before = new Date(Date.now() - 20_000);
    // The person's task message, queued and never started.
    const taskMessage = await comment("the person's task message", { userId });
    const [taskWake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "queued", requestedByActorType: "user", requestedByActorId: userId, createdAt: before, requestedAt: before,
      idempotencyKey: `conversation-comment:${taskMessage.id}`,
      payload: { issueId: task!.id, commentId: taskMessage.id,
        _paperclipWakeContext: context(taskMessage.id, { source: "issue.comment", wakeReason: "issue_commented" }) } }).returning();
    // The person's chat message: its durable receipt, saved behind the task's run.
    const chatMessage = await comment("the person's chat message", { userId });
    const chatId = randomUUID();
    const { idempotencyKey } = createDurableChatWakeupRequest({ id: chatId, companyId, agentId, issueId: task!.id,
      commentId: chatMessage.id, requestedByActorType: "user", requestedByActorId: userId, requestedAt: before, authorize: async () => {} });
    await db.insert(agentWakeupRequests).values({ id: chatId, idempotencyKey, companyId, agentId, source: "assignment",
      triggerDetail: "system", reason: "External chat message received", status: "deferred_issue_execution", createdAt: before,
      requestedAt: before, requestedByActorType: "user", requestedByActorId: userId,
      payload: { issueId: task!.id, mutation: "chat_message_received", wakeCommentId: chatMessage.id,
        _paperclipWakeContext: context(chatMessage.id, { source: "chat:telegram", wakeReason: "External chat message received" }) } });
    // Not a person's: a timer, an automation, and another agent's hand-over comment.
    const handOver = await comment("over to you", { agentId: peerId });
    const others = await db.insert(agentWakeupRequests).values([
      { companyId, agentId, source: "timer", triggerDetail: "system", reason: "heartbeat_timer", status: "queued",
        requestedByActorType: "system", createdAt: before, requestedAt: before, payload: {} },
      { companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_assigned", status: "queued",
        requestedByActorType: "system", createdAt: before, requestedAt: before, payload: { issueId: task!.id, mutation: "assignment",
          _paperclipWakeContext: { issueId: task!.id, taskId: task!.id, source: "issue.assignment" } } },
      { companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
        requestedByActorType: "agent", requestedByActorId: peerId, createdAt: before, requestedAt: before,
        payload: { issueId: task!.id, commentId: handOver.id, mutation: "comment",
          _paperclipWakeContext: context(handOver.id, { source: "issue.comment", wakeReason: "issue_commented" }) } },
    ]).returning();
    return { companyId, agentId, userId, task: task!, run: run!, lifecycle, work, taskMessage, taskWakeId: taskWake!.id,
      chatMessage, chatId, otherWakeIds: others.map(row => row.id) };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  const current = async (f: Fixture) => (await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!;
  const wake = async (id: string) => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0]!;
  const runsAfterPause = async (f: Fixture) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId)))
    .filter(run => run.id !== f.run.id);
  const runsCarrying = async (f: Fixture, commentId: string) => (await runsAfterPause(f)).filter(run => run.status !== "cancelled"
    && ((run.contextSnapshot as { wakeCommentIds?: unknown[] } | null)?.wakeCommentIds ?? []).includes(commentId));
  const wakesCarrying = async (f: Fixture, commentId: string) => (await db.select().from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.companyId, f.companyId))).filter(row => queuedCommentIdsFromWakePayload(row.payload).includes(commentId));

  /** The pause's first pass (it cannot prove the run stopped), then one lifecycle retry of it. */
  async function pauseHeld(f: Fixture) {
    await f.work.process(f.agentId);
    expect(await current(f)).toMatchObject({ lifecycleState: "pausing", status: "paused" });
    const agent = await current(f);
    expect(await createLifecycleDriver(db, {} as never).runHost(agent as never)).toEqual({ pending: "run_process_alive" });
  }
  async function settlePause(f: Fixture) {
    await db.update(heartbeatRuns).set({ processPid: null,
      resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"executionCancellation":{"state":"acknowledged"}}'::jsonb` })
      .where(eq(heartbeatRuns.id, f.run.id));
    await db.update(agents).set({ lifecycleOperation: sql`${agents.lifecycleOperation} - 'retryAt'` }).where(eq(agents.id, f.agentId));
    await f.work.process(f.agentId);
    expect((await current(f)).lifecycleState).toBe("paused");
  }
  /** Worker passes 30 s apart after the agent is ready again: stranded recovery and the saved-receipt pass. */
  async function passes(f: Fixture) {
    for (let pass = 0; pass < 3; pass += 1) {
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` })
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    }
  }
  /** A person's chat message through the chat path's admission call (issue-assignment-wakeup.ts). */
  async function chatIngress(f: Fixture, resumeDeferred = false) {
    const request = createDurableChatWakeupRequest({ id: f.chatId, companyId: f.companyId, agentId: f.agentId, issueId: f.task.id,
      commentId: f.chatMessage.id, requestedByActorType: "user", requestedByActorId: f.userId, requestedAt: new Date(),
      ...(resumeDeferred ? { resumeDeferred: true as const } : {}), authorize: async () => {} });
    return heartbeat.wakeup(f.agentId, { source: "assignment", triggerDetail: "system", reason: "External chat message received",
      payload: { issueId: f.task.id, mutation: "chat_message_received", wakeCommentId: f.chatMessage.id },
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.task.id, taskId: f.task.id, wakeCommentId: f.chatMessage.id, commentId: f.chatMessage.id,
        source: "chat:telegram", wakeReason: "External chat message received" },
      durableChatRequest: request,
    }).catch(error => error);
  }

  /** The agent's budget: a hard stop at one dollar, over its whole life. */
  async function budgetLimit(f: Fixture, amount = 100) {
    await budgetService(db).upsertPolicy(f.companyId, { scopeType: "agent", scopeId: f.agentId, amount, windowKind: "lifetime" }, null);
    await flushBudgetEvaluationWork(db, { companyId: f.companyId });
  }
  /** The product's budget hard stop: a cost over the limit, its evaluation, then the budget Stop's delivery. */
  async function budgetHardStop(f: Fixture) {
    await budgetLimit(f);
    await costService(db).createEvent(f.companyId, { agentId: f.agentId, provider: "fixture", model: "fixture", costCents: 120,
      occurredAt: new Date(), idempotencyKey: randomUUID() });
    await flushBudgetEvaluationWork(db, { companyId: f.companyId });
    expect((await current(f)).lifecycleHolds, "the hard stop holds the agent for its budget").toEqual(expect.arrayContaining(["budget"]));
    await deliverBudgetEnforcement(db, { cancelWorkForScope: heartbeat.cancelBudgetScopeWork }, f.companyId);
  }
  /** The budget is raised above the spend: the product's release of the budget hold. */
  async function budgetRaised(f: Fixture) {
    await budgetLimit(f, 100_000);
    expect((await current(f)).lifecycleHolds ?? [], "the budget hold is released").not.toContain("budget");
  }
  /** A person presses Resume while the budget hold stands, twice: nothing starts, the message still waits. */
  async function resumeTwiceWhileBudgetHeld(f: Fixture) {
    for (let attempt = 0; attempt < 2; attempt += 1) {
      await f.lifecycle.resumeAgent(f.agentId).catch(error => error);
      await f.work.process(f.agentId);
      expect((await current(f)).lifecycleHolds, "the budget hold still stands").toContain("budget");
      expect((await current(f)).lifecycleState).not.toBe("ready");
      await passes(f);
      expect(await runsAfterPause(f), "no run starts while the budget hold stands, however often Resume is pressed").toEqual([]);
      expect(await wake(f.taskWakeId), "the person's task message still waits").toMatchObject({
        status: "deferred_issue_execution", runId: null, error: null });
    }
  }

  async function expectKeptWhileHeld(f: Fixture, othersCancelledBy = "Agent lifecycle stop requested") {
    expect(await wake(f.taskWakeId), "the person's task message is kept, saved for the lifted pause").toMatchObject({
      status: "deferred_issue_execution", runId: null, error: null, payload: { executionWait: { trigger: "pause_lifted" } } });
    expect(await wake(f.chatId), "the person's chat message is kept").toMatchObject({
      status: "deferred_issue_execution", runId: null, error: null });
    for (const id of f.otherWakeIds) {
      expect(await wake(id), "a wake that is not a person's is cancelled as before").toMatchObject({
        status: "cancelled", error: othersCancelledBy });
    }
    // The person sends the chat message again (the chat path replays the same delivery): no second receipt.
    await chatIngress(f);
    expect(await wakesCarrying(f, f.chatMessage.id)).toHaveLength(1);
    expect(await wakesCarrying(f, f.taskMessage.id)).toHaveLength(1);
    expect(await runsAfterPause(f), "no run starts while the agent is pausing").toEqual([]);
  }
  /** The run that took the task message finishes (its outcome is outside this test), releasing the task. */
  async function finishTaskRuns(f: Fixture) {
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, f.companyId),
      sql`${heartbeatRuns.id} <> ${f.run.id}`, eq(heartbeatRuns.status, "queued")));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, f.task.id));
  }
  async function expectDeliveredOnce(f: Fixture) {
    expect(await runsCarrying(f, f.taskMessage.id), "the kept task message is sent exactly once").toHaveLength(1);
    // Each message keeps its own run: the chat message waits behind the task message's run, still owed.
    expect((await wakesCarrying(f, f.chatMessage.id)).filter(row => row.status !== "cancelled")).toHaveLength(1);
    await withChatOwner(f, async () => {
      await finishTaskRuns(f);
      await passes(f);
      await chatIngress(f);
      await passes(f);
    });
    expect(await runsCarrying(f, f.chatMessage.id), "the kept chat message is sent exactly once").toHaveLength(1);
    expect(await runsCarrying(f, f.taskMessage.id), "the task message is not sent again").toHaveLength(1);
  }
  /** A further Resume once the message was answered sends nothing again. */
  async function expectNothingOnFurtherResume(f: Fixture) {
    const before = (await runsAfterPause(f)).length;
    await withChatOwner(f, async () => {
      await f.lifecycle.resumeAgent(f.agentId).catch(error => error);
      await f.work.process(f.agentId);
      await passes(f);
    });
    expect(await runsAfterPause(f), "a further Resume starts nothing").toHaveLength(before);
    expect(await runsCarrying(f, f.taskMessage.id), "the task message is answered once").toHaveLength(1);
  }
  function withChatOwner<T>(f: Fixture, work: () => Promise<T>) {
    const unregister = registerDeferredChatWakeOwner(db, async () => { await chatIngress(f, true); });
    return work().finally(unregister);
  }

  it.each([
    ["a manual Pause", [] as string[]],
    ["a manual Pause with a budget hard stop right after it", ["budget"]],
  ])("keeps a person's earlier messages through %s, and sends each once after it lifts", async (_label, extraHolds) => {
    const f = await seed();
    await f.lifecycle.pauseAgent(f.agentId);
    await pauseHeld(f);
    await expectKeptWhileHeld(f);
    if (extraHolds.includes("budget")) {
      // The budget's hard stop lands after the Pause's stop saved the message.
      await budgetHardStop(f);
      expect((await current(f)).lifecycleHolds).toEqual(expect.arrayContaining(["budget", "manual"]));
      await expectKeptWhileHeld(f);
    }
    await withChatOwner(f, async () => {
      await settlePause(f);
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      expect(await runsAfterPause(f), "no run starts while the agent is paused").toEqual([]);
      await f.lifecycle.resumeAgent(f.agentId);
      if (extraHolds.includes("budget")) {
        await f.work.process(f.agentId);
        expect(await current(f)).toMatchObject({ lifecycleState: "paused" });
        await passes(f);
        expect(await runsAfterPause(f), "no run starts while the budget hold remains").toEqual([]);
        await resumeTwiceWhileBudgetHeld(f);
        await budgetRaised(f);
        await f.lifecycle.resumeAgent(f.agentId).catch(error => error);
      }
      await f.work.process(f.agentId);
      expect(await current(f)).toMatchObject({ lifecycleState: "ready" });
      await passes(f);
      await chatIngress(f);
      await passes(f);
    });
    await expectDeliveredOnce(f);
    await expectNothingOnFurtherResume(f);
  }, 120_000);

  it("keeps a person's earlier messages through a budget hard stop, and sends each once after the budget hold lifts", async () => {
    const f = await seed();
    await budgetHardStop(f);
    expect((await current(f)).lifecycleOperation).toMatchObject({ pauseCause: { holds: ["budget"] } });
    // The budget Stop's own sweep cancels every wake that is not a person's, as before.
    for (const id of f.otherWakeIds) {
      expect(await wake(id), "the budget Stop cancels a wake that is not a person's").toMatchObject({
        status: "cancelled", error: "Cancelled due to budget pause" });
    }
    await pauseHeld(f);
    await expectKeptWhileHeld(f, "Cancelled due to budget pause");
    await withChatOwner(f, async () => {
      await settlePause(f);
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      expect(await runsAfterPause(f), "no run starts while the agent is paused").toEqual([]);
      await resumeTwiceWhileBudgetHeld(f);
      await budgetRaised(f);
      await f.work.process(f.agentId);
      expect(await current(f)).toMatchObject({ lifecycleState: "ready" });
      await passes(f);
      await chatIngress(f);
      await passes(f);
    });
    await expectDeliveredOnce(f);
    await expectNothingOnFurtherResume(f);
  }, 120_000);

  // Its own resume after the lift (resumeQueuedCommentInterrupt) is not exercised here: only that the stop keeps it.
  it("keeps a person's Interrupt queue as it is through a manual Pause, saving a queued one, with no run while held", async () => {
    const f = await seed();
    const interruptWake = async (status: "queued" | "deferred_issue_execution") => {
      const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.task.id, authorType: "user",
        authorUserId: f.userId, body: `interrupt with this (${status})`, createdAt: new Date(Date.now() - 20_000) }).returning();
      const payload = { issueId: f.task.id, commentId: comment!.id,
        queuedCommentInterrupt: { actorId: f.userId, requestedAt: new Date(Date.now() - 20_000).toISOString() },
        _paperclipWakeContext: { issueId: f.task.id, taskId: f.task.id, commentId: comment!.id, wakeCommentId: comment!.id,
          wakeCommentIds: [comment!.id], source: "issue.comment", wakeReason: "issue_commented" } };
      const [row] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
        triggerDetail: "manual", reason: "issue_commented", status, requestedByActorType: "user", requestedByActorId: f.userId,
        createdAt: new Date(Date.now() - 20_000), requestedAt: new Date(Date.now() - 20_000), payload }).returning();
      return { id: row!.id, payload };
    };
    const saved = await interruptWake("deferred_issue_execution");
    const queued = await interruptWake("queued");
    await f.lifecycle.pauseAgent(f.agentId);
    await pauseHeld(f);
    for (const kept of [saved, queued]) {
      // Kept as it is: no pause wait is added, so the pause-lifted pass never sends it; its own resume does.
      const row = await wake(kept.id);
      expect(row, "the person's Interrupt queue is kept").toMatchObject({ status: "deferred_issue_execution", runId: null, error: null });
      expect(row.payload).toEqual(kept.payload);
    }
    for (const id of f.otherWakeIds) expect((await wake(id)).status, "not a person's: cancelled as before").toBe("cancelled");
    expect(await runsAfterPause(f), "no run starts while the agent is pausing").toEqual([]);
    await settlePause(f);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(await runsAfterPause(f), "no run starts while the agent is paused").toEqual([]);
    for (const kept of [saved, queued]) expect((await wake(kept.id)).status).toBe("deferred_issue_execution");
  }, 120_000);
});
