import { randomUUID } from "node:crypto";
import { and, asc, eq, isNull, sql } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, agentWakeupRequests, chatEndpoints, companies, heartbeatRuns, issues } from "@paperclipai/db";
import { extractWakeCommentIds, heartbeatService } from "../../services/heartbeat.js";
import { settleProviderReturnedStopInput } from "../../services/person-stop-before-turn.js";
import { queuedCommentIdsFromWakePayload as queuedIds, withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { createChatChannelHarness } from "./harness.js";
import { type TestDb, describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";

// A chat channel posts each inbound message as the Paperclip user its sender is linked to. When that same person presses
// Stop on the agent's turn, Pi hands back the message that was steered into it. It was never typed in their input box, so
// it must not go "back" there (where no run takes it): it waits again on its own chat receipt and the chat's own owner
// admits it, with the channel's live authorization (linked sender, endpoint, conversation), on a run of its own conversation.
describeEmbeddedPostgres("a person's Stop on a message their linked chat account sent", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });

  it("admits the handed-back message again with the channel's own authorization, in its own conversation", async () => {
    const fixture = await h.seedCompany();
    const { companyId, assignedAgentId: agentId } = fixture;
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    // UBOARD is linked to owner-user: the channel posts UBOARD's messages as owner-user.
    const slack = await h.configuredSlackEndpoint(fixture, { linkedBoardUser: true });
    await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, slack.endpoint.id));
    const deliver = (thread: ReturnType<typeof makeThread>["thread"], id: string, text: string, mentioned = false) => h.deliverMessage({
      callbacks: slack.callbacks, endpointId: slack.endpoint.id, thread, trigger: mentioned ? "mention" : "subscribed_message",
      message: makeMessage({ id, text, userId: "UBOARD", mentioned }) });
    const { thread } = makeThread({ channelId: "CSTOP", id: "slack:CSTOP:100.1", name: "report" });
    await deliver(thread, "100.1", "@maya write the report", true);
    const [conversation] = await h.readChatConversationsByEndpointId(slack.endpoint.id);
    const issueId = conversation!.issueId!;
    await db.update(agents).set({ adapterType: "paperclip_runner", status: "running",
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    // The agent's turn on the opening, running on Pi, holds the task.
    const [opening] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const startedAt = new Date(Date.now() - 60_000);
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId, status: "running",
      startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt, invocationSource: "assignment", responsibleUserId: "owner-user",
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId, taskId: issueId, chatConversationId: conversation!.id, wakeCommentIds: [opening!.payload?.wakeCommentId] } })
      .returning();
    await db.update(agentWakeupRequests).set({ status: "completed", runId: run!.id, finishedAt: new Date() }).where(eq(agentWakeupRequests.id, opening!.id));
    await db.update(issues).set({ status: "in_progress", executionRunId: run!.id, executionLockedAt: startedAt }).where(eq(issues.id, issueId));
    const heartbeat = heartbeatService(db);
    slack.wakeup.mockImplementation(heartbeat.wakeup);

    // The linked person writes again in the thread: the channel saves it on its own chat receipt, behind the running turn.
    await deliver(thread, "100.2", "Only the summary, please.");
    const message = (await h.readIssueCommentsByIssueId(issueId)).find(row => row.body.includes("Only the summary"))!;
    expect(message, "the channel posts it as the linked person").toMatchObject({ authorType: "user", authorUserId: "owner-user" });
    const receiptOf = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      sql`${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'`,
      sql`${agentWakeupRequests.payload}->>'wakeCommentId' = ${message.id}`)))[0]!;
    const receipt = await receiptOf();
    expect(receipt, "it waits on its chat receipt").toMatchObject({ status: "deferred_issue_execution", runId: null });
    // Another conversation of the same agent, by the same linked person, waits on its own task.
    const other = makeThread({ channelId: "CSTOP", id: "slack:CSTOP:300.1", name: "budget" }).thread;
    await deliver(other, "300.1", "@maya check the budget", true);
    const otherConversation = (await h.readChatConversationsByEndpointId(slack.endpoint.id)).find(row => row.id !== conversation!.id)!;
    expect(otherConversation.issueId).not.toBe(issueId);

    // The person steers the message into the running turn; the provider's ACK cancels its receipt and names it
    // (queued-comment-board-postgres.ts). Then the same person presses Stop, and Pi hands the message back.
    const pressedAt = new Date();
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: pressedAt }).where(eq(agentWakeupRequests.id, receipt.id));
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [message.id]: { status: "acknowledged",
      queueId: receipt.id, turnId: randomUUID(), acknowledgedAt: pressedAt.toISOString() } },
      personStop: { requestedAt: new Date(pressedAt.getTime() + 1).toISOString(), userId: "owner-user" } } }).where(eq(heartbeatRuns.id, run!.id));
    const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    await settleProviderReturnedStopInput(db, stopped!, [message.id]);

    const [settled] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    const result = settled!.resultJson as { personStop?: { returned?: string[] } };
    expect(result.personStop?.returned ?? [], "the linked account's message is not the person's typing").not.toContain(message.id);
    expect(await receiptOf(), "it waits again on its own chat receipt").toMatchObject({ id: receipt.id, status: "deferred_issue_execution",
      runId: null, payload: { steeredWakeReleasedFromRun: run!.id } });

    // The stopped run ends. The chat's own owner admits the message again with the channel's live authorization.
    await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));
    const runsOf = (taskId: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${taskId}`, sql`${heartbeatRuns.id} <> ${run!.id}::uuid`)).orderBy(asc(heartbeatRuns.createdAt));
    for (let pass = 0; pass < 2; pass += 1) {
      await heartbeat.reconcileStrandedAssignedIssues({ companyId });
      await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) }).where(eq(agentWakeupRequests.companyId, companyId));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    }
    const next = await runsOf(issueId);
    expect(next, "one run takes the handed-back message").toHaveLength(1);
    expect(extractWakeCommentIds(next[0]!.contextSnapshot)).toEqual([message.id]);
    expect(next[0]!.contextSnapshot, "in its own conversation, from the channel").toMatchObject({ chatConversationId: conversation!.id });
    expect(next[0]!.responsibleUserId).toBe("owner-user");
    expect(await receiptOf(), "admitted on its own chat receipt").toMatchObject({ id: receipt.id, runId: next[0]!.id });
    // The other conversation's request stays with its own task: none of it rides on this run.
    const otherComments = (await h.readIssueCommentsByIssueId(otherConversation.issueId!)).map(row => row.id);
    expect(extractWakeCommentIds(next[0]!.contextSnapshot).filter(id => otherComments.includes(id))).toEqual([]);
    for (const otherRun of await runsOf(otherConversation.issueId!)) {
      expect(otherRun.contextSnapshot).toMatchObject({ chatConversationId: otherConversation.id });
      expect(extractWakeCommentIds(otherRun.contextSnapshot)).not.toContain(message.id);
    }
    await heartbeat.drainActiveRunExecutions();
  }, 120_000);

  // Two messages in one thread, A then B, arrive behind the running turn: the channel merges B into A's waiting chat receipt
  // and marks B's own receipt coalesced into it. The person steers A, B or both, then presses Stop, and Pi hands back what
  // was steered. Each message must get a run of its own, A then B: B must not stay coalesced into A's receipt, which the
  // chat's owner admits with A alone.
  for (const steered of ["A", "B", "both"] as const) {
    it(`gives each merged message its own run when the person steered ${steered === "both" ? "both" : `only ${steered}`}`, async () => {
      const fixture = await h.seedCompany();
      const { companyId, assignedAgentId: agentId } = fixture;
      await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
      const slack = await h.configuredSlackEndpoint(fixture, { linkedBoardUser: true });
      await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, slack.endpoint.id));
      const deliver = (thread: ReturnType<typeof makeThread>["thread"], id: string, text: string, mentioned = false) => h.deliverMessage({
        callbacks: slack.callbacks, endpointId: slack.endpoint.id, thread, trigger: mentioned ? "mention" : "subscribed_message",
        message: makeMessage({ id, text, userId: "UBOARD", mentioned }) });
      const { thread } = makeThread({ channelId: "CMERGE", id: "slack:CMERGE:200.1", name: "notes" });
      await deliver(thread, "200.1", "@maya draft the notes", true);
      const [conversation] = await h.readChatConversationsByEndpointId(slack.endpoint.id);
      const issueId = conversation!.issueId!;
      await db.update(agents).set({ adapterType: "paperclip_runner", status: "running",
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
      const [opening] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
      const startedAt = new Date(Date.now() - 60_000);
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId, status: "running",
        startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt, invocationSource: "assignment", responsibleUserId: "owner-user",
        runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
        contextSnapshot: { issueId, taskId: issueId, chatConversationId: conversation!.id, wakeCommentIds: [opening!.payload?.wakeCommentId] } })
        .returning();
      await db.update(agentWakeupRequests).set({ status: "completed", runId: run!.id, finishedAt: new Date() }).where(eq(agentWakeupRequests.id, opening!.id));
      await db.update(issues).set({ status: "in_progress", executionRunId: run!.id, executionLockedAt: startedAt }).where(eq(issues.id, issueId));
      const heartbeat = heartbeatService(db);
      slack.wakeup.mockImplementation(heartbeat.wakeup);

      await deliver(thread, "200.2", "Use the March figures.");
      await deliver(thread, "200.3", "And add a summary line.");
      const comments = await h.readIssueCommentsByIssueId(issueId);
      const a = comments.find(row => row.body.includes("March figures"))!;
      const b = comments.find(row => row.body.includes("summary line"))!;
      const chatReceipts = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        sql`${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'`, sql`${agentWakeupRequests.id} <> ${opening!.id}::uuid`))
        .orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
      const [hostBefore, ownB] = await chatReceipts();
      // The channel merged them: A's receipt holds both, and B's own receipt is coalesced into it.
      expect(queuedIds(hostBefore!.payload)).toEqual([a.id, b.id]);
      expect(ownB).toMatchObject({ status: "coalesced", runId: null, payload: { coalescedIntoWakeupRequestId: hostBefore!.id } });

      // The person steers; the provider's ACK names the merged receipt. Steering both cancels it; steering one leaves the
      // other waiting on it. Then the same person presses Stop, and Pi hands back what was steered.
      const taken = steered === "A" ? [a.id] : steered === "B" ? [b.id] : [a.id, b.id];
      const pressedAt = new Date();
      const left = [a.id, b.id].filter(id => !taken.includes(id));
      await db.update(agentWakeupRequests).set(left.length ? { payload: withQueuedCommentIdsInWakePayload(hostBefore!.payload, left) }
        : { status: "cancelled", finishedAt: pressedAt }).where(eq(agentWakeupRequests.id, hostBefore!.id));
      await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: Object.fromEntries(taken.map(id => [id, {
        status: "acknowledged", queueId: hostBefore!.id, turnId: randomUUID(), acknowledgedAt: pressedAt.toISOString() }])),
        personStop: { requestedAt: new Date(pressedAt.getTime() + 1).toISOString(), userId: "owner-user" } } }).where(eq(heartbeatRuns.id, run!.id));
      const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
      await settleProviderReturnedStopInput(db, stopped!, taken);
      const [settled] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
      expect((settled!.resultJson as { personStop?: { returned?: string[] } }).personStop?.returned ?? [],
        "neither goes to the input box").toEqual([]);

      // The stopped run ends; the chat's own owner admits what waits.
      await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));
      const later = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, sql`${heartbeatRuns.id} <> ${run!.id}::uuid`))
        .orderBy(asc(heartbeatRuns.createdAt));
      const settle = async () => {
        for (let pass = 0; pass < 2; pass += 1) {
          await heartbeat.reconcileStrandedAssignedIssues({ companyId });
          await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) }).where(eq(agentWakeupRequests.companyId, companyId));
          await heartbeat.resumeDeferredExecutionReceipts({ companyId });
        }
      };
      await settle();
      const first = await later();
      expect(first, "A's run comes first").toHaveLength(1);
      expect(extractWakeCommentIds(first[0]!.contextSnapshot)).toEqual([a.id]);
      // A's run ends; B's turn comes, on its own chat receipt and in its own conversation.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first[0]!.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));
      await settle();
      const runs = await later();
      expect(runs.map(row => extractWakeCommentIds(row.contextSnapshot)), "B gets a run of its own, after A's").toEqual([[a.id], [b.id]]);
      expect(runs[1]!.contextSnapshot).toMatchObject({ chatConversationId: conversation!.id });
      expect(runs[1]!.responsibleUserId).toBe("owner-user");
      const [ownBAfter] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, ownB!.id));
      expect(ownBAfter, "B is admitted on its own chat receipt").toMatchObject({ runId: runs[1]!.id });
      await heartbeat.drainActiveRunExecutions();
    }, 120_000);
  }

  // Three merged messages: the person steers A and B, C still waits on A's receipt, and Pi hands back only B. B and C each
  // go back to their own receipts and get one run each; nothing is left pending for them on A's receipt.
  it("leaves no moved message pending on the old receipt when Pi hands back only part of what was steered", async () => {
    const fixture = await h.seedCompany();
    const { companyId, assignedAgentId: agentId } = fixture;
    await db.update(companies).set({ defaultResponsibleUserId: "owner-user" }).where(eq(companies.id, companyId));
    const slack = await h.configuredSlackEndpoint(fixture, { linkedBoardUser: true });
    await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, slack.endpoint.id));
    const deliver = (thread: ReturnType<typeof makeThread>["thread"], id: string, text: string, mentioned = false) => h.deliverMessage({
      callbacks: slack.callbacks, endpointId: slack.endpoint.id, thread, trigger: mentioned ? "mention" : "subscribed_message",
      message: makeMessage({ id, text, userId: "UBOARD", mentioned }) });
    const { thread } = makeThread({ channelId: "CPART", id: "slack:CPART:400.1", name: "plan" });
    await deliver(thread, "400.1", "@maya write the plan", true);
    const [conversation] = await h.readChatConversationsByEndpointId(slack.endpoint.id);
    const issueId = conversation!.issueId!;
    await db.update(agents).set({ adapterType: "paperclip_runner", status: "running",
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    const [opening] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
    const startedAt = new Date(Date.now() - 60_000);
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId, status: "running",
      startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt, invocationSource: "assignment", responsibleUserId: "owner-user",
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId, taskId: issueId, chatConversationId: conversation!.id, wakeCommentIds: [opening!.payload?.wakeCommentId] } })
      .returning();
    await db.update(agentWakeupRequests).set({ status: "completed", runId: run!.id, finishedAt: new Date() }).where(eq(agentWakeupRequests.id, opening!.id));
    await db.update(issues).set({ status: "in_progress", executionRunId: run!.id, executionLockedAt: startedAt }).where(eq(issues.id, issueId));
    const heartbeat = heartbeatService(db);
    slack.wakeup.mockImplementation(heartbeat.wakeup);

    await deliver(thread, "400.2", "Start with the goals.");
    await deliver(thread, "400.3", "Then the risks.");
    await deliver(thread, "400.4", "Keep it to one page.");
    const comments = await h.readIssueCommentsByIssueId(issueId);
    const [a, b, c] = ["the goals", "the risks", "one page"].map(text => comments.find(row => row.body.includes(text))!);
    const [host, ...own] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      sql`${agentWakeupRequests.idempotencyKey} like 'chat-inbound:%'`, sql`${agentWakeupRequests.id} <> ${opening!.id}::uuid`))
      .orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
    expect(queuedIds(host!.payload)).toEqual([a!.id, b!.id, c!.id]);
    expect(own.map(row => row.status)).toEqual(["coalesced", "coalesced"]);

    // A and B are steered out of the merged receipt; C still waits on it. Pi hands back only B.
    const pressedAt = new Date();
    await db.update(agentWakeupRequests).set({ payload: withQueuedCommentIdsInWakePayload(host!.payload, [c!.id]) })
      .where(eq(agentWakeupRequests.id, host!.id));
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: Object.fromEntries([a!.id, b!.id].map(id => [id, {
      status: "acknowledged", queueId: host!.id, turnId: randomUUID(), acknowledgedAt: pressedAt.toISOString() }])),
      personStop: { requestedAt: new Date(pressedAt.getTime() + 1).toISOString(), userId: "owner-user" } } }).where(eq(heartbeatRuns.id, run!.id));
    const [stopped] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id));
    await settleProviderReturnedStopInput(db, stopped!, [b!.id]);

    const pendingFor = async (commentId: string) => (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.status} in ('queued', 'deferred_issue_execution')`)))
      .filter(row => queuedIds(row.payload).includes(commentId)).map(row => row.id);
    expect(await pendingFor(b!.id), "B waits once, on its own receipt").toEqual([own[0]!.id]);
    expect(await pendingFor(c!.id), "C waits once, on its own receipt").toEqual([own[1]!.id]);

    await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));
    const later = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`, sql`${heartbeatRuns.id} <> ${run!.id}::uuid`))
      .orderBy(asc(heartbeatRuns.createdAt));
    const settle = async () => {
      for (let pass = 0; pass < 2; pass += 1) {
        await heartbeat.reconcileStrandedAssignedIssues({ companyId });
        await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) }).where(eq(agentWakeupRequests.companyId, companyId));
        await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      }
    };
    for (let turn = 0; turn < 3; turn += 1) {
      await settle();
      for (const row of await later()) if (row.status !== "succeeded") {
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, row.id));
        await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));
      }
    }
    expect((await later()).map(row => extractWakeCommentIds(row.contextSnapshot)), "B, then C, once each").toEqual([[b!.id], [c!.id]]);
    expect(await pendingFor(c!.id), "nothing is left pending for C").toEqual([]);
    expect(await pendingFor(b!.id), "nothing is left pending for B").toEqual([]);
    await heartbeat.drainActiveRunExecutions();
  }, 120_000);
});
