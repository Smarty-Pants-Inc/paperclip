// test-budget:allow-standalone-db: fork-only caught RED; the owning chat inbound suites are upstream files that fork cases may not extend
// Fork-only: a person's chat message is saved (deferred) for a task, and the task is then closed. The
// deferred-receipt recovery sweep, or a release outside it, then resumes the saved message through the
// production chat owner. A message saved before the person cancelled the task must leave it cancelled and
// start nothing; one that arrived after the cancel, or a task the agent marked done, still reopens as before.
// Embedded Postgres, the production inbound owner and the production sweep; only the owner's live chat
// authority is this fixture's, as in the other chat inbound suites.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatActions, chatConversations, chatDeliveries, chatEndpoints,
  chatExternalPrincipals, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues, toolApplications,
  toolConnections } from "@paperclipai/db";
import { createInboundWakeups } from "../services/chat-channels/inbound/wakeups.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createDurableChatWakeupRequest, resumeDeferredChatWake } from "../services/durable-chat-wakeup.js";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a saved chat message on a task the person closed", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("chat-reopen-after-close-");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
    // Runs are written, never started.
    closeProcessRunAdmission();
  }, 120_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /**
   * A task with a person's saved chat message, closed before or after the message (or left open), then
   * resumed: by the sweep, outside it (as releasing a run or a stopped run's cleanup does), or both in turn.
   */
  async function closeThenResume(input: { messageAgeMs: number; messageAfterClose: boolean; afterCloseMs?: number;
    closeAs?: "cancelled" | "done" | "todo"; closedByAgent?: boolean; withoutCloseStamp?: boolean;
    resume?: Array<"sweep" | "outside">; earlierMessageAgeMs?: number }) {
    const closeAs = input.closeAs ?? "cancelled";
    const companyId = randomUUID(), agentId = randomUUID(), userId = `user-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Person", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Chat", issuePrefix: `C${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", lifecycleState: "ready",
      adapterType: "claude_local", adapterConfig: {}, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } }, permissions: {} });
    const [task] = await db.insert(issues).values({ companyId, title: "Task", status: "blocked", assigneeAgentId: agentId,
      responsibleUserId: userId }).returning();
    // The task's last run ended; nothing holds the task's execution lock.
    const ended = new Date(Date.now() - 60_000);
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "failed", invocationSource: "assignment",
      runtimeMode: "legacy", runtimeModeResolvedAt: ended, startedAt: ended, finishedAt: ended, responsibleUserId: userId,
      runnerProfileJson: { adapterDispatch: { adapterType: "claude_local" } }, contextSnapshot: { issueId: task!.id, taskId: task!.id } });
    const [application] = await db.insert(toolApplications).values({ companyId, name: "Telegram", type: "mcp_http" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id,
      uid: randomUUID(), name: "Telegram", transport: "rest_api" }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: connection!.id, provider: "telegram",
      publicId: randomUUID(), assignedAgentId: agentId, status: "active" }).returning();
    const [principal] = await db.insert(chatExternalPrincipals).values({ companyId, provider: "telegram",
      providerAccountId: "bot", externalId: "42", kind: "user" }).returning();
    const [conversation] = await db.insert(chatConversations).values({ companyId, endpointId: endpoint!.id,
      issueId: task!.id, externalConversationId: "42", externalLabel: "Chat", state: "active" }).returning();

    // The person (or the assigned agent) closes the task, as a status change by that actor.
    const close = async () => {
      const closedTask = (await issueService(db).update(task!.id, { status: closeAs,
        ...(input.closedByAgent ? { actorAgentId: agentId } : { actorUserId: userId }) }))!;
      return closeAs === "done" ? closedTask.completedAt!.getTime() : closeAs === "cancelled" ? closedTask.cancelledAt!.getTime() : 0;
    };
    const closedAt = input.messageAfterClose ? await close() : 0;

    /** The chat's own records and its saved (deferred) receipt, as the chat inbound owner writes them. */
    const saveMessage = async (savedAt: Date, sweptAt: Date) => {
      const [message] = await db.insert(issueComments).values({ companyId, issueId: task!.id, authorType: "user",
        authorUserId: userId, body: "A message from the chat", createdAt: savedAt }).returning();
      const [delivery] = await db.insert(chatDeliveries).values({ companyId, endpointId: endpoint!.id,
        conversationId: conversation!.id, principalId: principal!.id, providerEventId: randomUUID(), deduplicationKey: randomUUID(),
        eventKind: "message", state: "processed", normalizedEvent: {} }).returning();
      const [action] = await db.insert(chatActions).values({ companyId, endpointId: endpoint!.id,
        conversationId: conversation!.id, deliveryId: delivery!.id, principalId: principal!.id, kind: "inbound_wakeup",
        providerActionId: `inbound_wakeup:${delivery!.id}`, status: "processed", createdAt: savedAt, updatedAt: savedAt,
        payload: { version: 1, agentId, issueId: task!.id, commentId: message!.id,
          sessionGeneration: conversation!.sessionGeneration, requestedByActorType: "user", requestedByActorId: userId } }).returning();
      const { idempotencyKey } = createDurableChatWakeupRequest({ id: action!.id, companyId, agentId,
        issueId: task!.id, commentId: message!.id, requestedByActorType: "user", requestedByActorId: userId,
        requestedAt: action!.createdAt, authorize: async () => {} });
      await db.insert(agentWakeupRequests).values({ id: action!.id, idempotencyKey, companyId, agentId,
        source: "assignment", triggerDetail: "system", reason: "External chat message received", status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: userId, createdAt: savedAt, requestedAt: savedAt, updatedAt: sweptAt,
        payload: { issueId: task!.id, mutation: "chat_message_received", wakeCommentId: message!.id,
          _paperclipWakeContext: { issueId: task!.id, taskId: task!.id, source: "chat:telegram", wakeReason: "External chat message received",
            commentId: message!.id, wakeCommentId: message!.id, wakeCommentIds: [message!.id] } } });
      return { messageId: message!.id, receiptId: action!.id };
    };
    // An earlier message from the same person, saved before the close. The sweep reaches the later
    // message first (it reaches older updates first); reached first, the earlier one is the case above.
    const earlier = input.earlierMessageAgeMs === undefined ? undefined
      : await saveMessage(new Date(Date.now() - input.earlierMessageAgeMs), new Date(Date.now() - 60_000));
    // A message after the close is saved afterCloseMs (default 1 ms) after it.
    const primary = await saveMessage(new Date(Math.max(Date.now() - input.messageAgeMs, closedAt + (input.afterCloseMs ?? 1))),
      new Date(Date.now() - 120_000));

    if (!input.messageAfterClose) await close();
    // A closed task with no close time, as rows written before those times were kept.
    if (input.withoutCloseStamp) await db.update(issues).set({ completedAt: null, cancelledAt: null }).where(eq(issues.id, task!.id));
    const [closed] = await db.select().from(issues).where(eq(issues.id, task!.id));
    expect(closed!.status).toBe(closeAs);

    // The production inbound owner; only its live chat authority is this fixture's.
    const owner = createInboundWakeups(db, {
      authorizeInboundWakeup: async () => { throw new Error("unused"); },
      authorizeInboundWorkStart: async (tx, source) => {
        const [issue] = await tx.select().from(issues).where(eq(issues.id, task!.id)).for("update");
        const [current] = await tx.select().from(chatDeliveries).where(eq(chatDeliveries.id, source.deliveryId!));
        return { issue: issue!, endpoint: endpoint!, conversation: conversation!, delivery: current!, resource: null };
      },
      attachmentOmissionDetail: () => null,
      isExternalActionAuthorizationChange: error =>
        (error as { details?: { code?: string } }).details?.code === "chat_action_authorization_changed",
      redactError: error => String(error), fetchImpl: async () => { throw new Error("unused"); }, heartbeat,
    } as Parameters<typeof createInboundWakeups>[1]);
    const receiptStatus = async (id: string) => (await db.select({ status: agentWakeupRequests.status })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.id, id)))[0]!.status;
    const receiptAfterEachStep: string[] = [];
    try {
      for (const step of input.resume ?? ["sweep"]) {
        if (step === "outside") await resumeDeferredChatWake(db, { companyId, agentId, issueId: task!.id, requestId: primary.receiptId });
        else await heartbeat.resumeDeferredExecutionReceipts({ companyId });
        receiptAfterEachStep.push(await receiptStatus(primary.receiptId));
      }
    } finally { owner.unregisterDeferredWakeOwner(); }

    const [after] = await db.select().from(issues).where(eq(issues.id, task!.id));
    const runs = await db.select({ id: heartbeatRuns.id, wakeCommentIds: sql<string[] | null>`${heartbeatRuns.contextSnapshot}->'wakeCommentIds'` })
      .from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${primary.messageId}`));
    return { status: after!.status, statusVersionDelta: after!.statusVersion - closed!.statusVersion,
      runsOnTheMessage: runs.length, receipt: receiptAfterEachStep.at(-1), receiptAfterEachStep,
      earlier: earlier && { messageId: earlier.messageId, receipt: await receiptStatus(earlier.receiptId),
        ridesTheRun: runs.some(run => run.wakeCommentIds?.includes(earlier.messageId) ?? false) } };
  }

  it("leaves the task cancelled when the message was saved before the person cancelled it", async () => {
    // Saved 54 min before the cancel: inside the reopen window, but older than the close.
    expect(await closeThenResume({ messageAgeMs: 54 * 60_000, messageAfterClose: false }))
      .toMatchObject({ status: "cancelled", statusVersionDelta: 0, runsOnTheMessage: 0, receipt: "skipped" });
  }, 120_000);

  it("leaves the task cancelled for a message saved a second before the cancel", async () => {
    expect(await closeThenResume({ messageAgeMs: 1_000, messageAfterClose: false }))
      .toMatchObject({ status: "cancelled", statusVersionDelta: 0, runsOnTheMessage: 0, receipt: "skipped" });
  }, 120_000);

  it("starts nothing outside the sweep for a message saved before the cancel, and the sweep then settles it", async () => {
    expect(await closeThenResume({ messageAgeMs: 54 * 60_000, messageAfterClose: false, resume: ["outside", "sweep"] }))
      .toMatchObject({ status: "cancelled", statusVersionDelta: 0, runsOnTheMessage: 0,
        receiptAfterEachStep: ["deferred_issue_execution", "skipped"] });
  }, 120_000);

  it("still runs an open task outside the sweep", async () => {
    expect(await closeThenResume({ messageAgeMs: 0, messageAfterClose: true, closeAs: "todo", resume: ["outside"] }))
      .toMatchObject({ status: "todo", statusVersionDelta: 0, runsOnTheMessage: 1, receipt: "queued" });
  }, 120_000);

  it("still reopens the task for a message that arrived after the person cancelled it", async () => {
    expect(await closeThenResume({ messageAgeMs: 0, messageAfterClose: true }))
      .toMatchObject({ status: "todo", statusVersionDelta: 1, runsOnTheMessage: 1 });
  }, 120_000);

  it("reopens the task for a message saved a second after the cancel", async () => {
    expect(await closeThenResume({ messageAgeMs: 0, messageAfterClose: true, afterCloseMs: 1_000 }))
      .toMatchObject({ status: "todo", statusVersionDelta: 1, runsOnTheMessage: 1 });
  }, 120_000);

  it("lets an earlier message saved before the cancel ride along when a later message reopens the task", async () => {
    // The later message reopens the task; the earlier one is read in the same run, not on its own.
    expect(await closeThenResume({ messageAgeMs: 0, messageAfterClose: true, earlierMessageAgeMs: 30 * 60_000 }))
      .toMatchObject({ status: "todo", statusVersionDelta: 1, runsOnTheMessage: 1,
        earlier: { receipt: "coalesced", ridesTheRun: true } });
  }, 120_000);

  it("still reopens and answers a task the agent marked done after the message was saved", async () => {
    // The agent finished first; the person's message was never read, so it reopens the task as before.
    expect(await closeThenResume({ messageAgeMs: 54 * 60_000, messageAfterClose: false, closeAs: "done", closedByAgent: true }))
      .toMatchObject({ status: "todo", statusVersionDelta: 1, runsOnTheMessage: 1 });
  }, 120_000);

  it("keeps the reopen window alone for a cancelled task with no cancel time", async () => {
    expect(await closeThenResume({ messageAgeMs: 54 * 60_000, messageAfterClose: false, withoutCloseStamp: true }))
      .toMatchObject({ status: "todo", statusVersionDelta: 1, runsOnTheMessage: 1 });
    expect(await closeThenResume({ messageAgeMs: 61 * 60_000, messageAfterClose: false, withoutCloseStamp: true }))
      .toMatchObject({ status: "cancelled", statusVersionDelta: 0, runsOnTheMessage: 0 });
  }, 120_000);

  it("leaves the task cancelled for a message older than the reopen window", async () => {
    expect(await closeThenResume({ messageAgeMs: 61 * 60_000, messageAfterClose: false }))
      .toMatchObject({ status: "cancelled", statusVersionDelta: 0, runsOnTheMessage: 0 });
  }, 120_000);
});
