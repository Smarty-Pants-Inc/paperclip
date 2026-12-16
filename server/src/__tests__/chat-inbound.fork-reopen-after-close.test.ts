// test-budget:allow-standalone-db: fork-only caught RED; the owning chat inbound suites are upstream files that fork cases may not extend
// Fork-only: a person's chat message is saved (deferred) for a task, and the same person closes the task.
// The deferred-receipt recovery sweep then resumes the saved message through the production chat owner.
// Only a message that arrived after the close may reopen the task; one saved before the close must leave
// it closed. Embedded Postgres, the production inbound owner and the production sweep; only the owner's
// live chat authority is this fixture's, as in the other chat inbound suites.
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
import { createDurableChatWakeupRequest } from "../services/durable-chat-wakeup.js";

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

  /** A task with a person's saved chat message; the person cancels it before or after the message; then one sweep. */
  async function closeThenSweep(input: { messageAgeMs: number; messageAfterClose: boolean }) {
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

    // The person closes the task, as a status change by that person.
    const cancel = () => issueService(db).update(task!.id, { status: "cancelled", actorUserId: userId });
    const cancelledAt = input.messageAfterClose ? (await cancel())!.cancelledAt!.getTime() : 0;

    // The chat's own records and its saved (deferred) receipt, as the chat inbound owner writes them.
    // A message after the close is saved at least 1 ms after it.
    const savedAt = new Date(Math.max(Date.now() - input.messageAgeMs, cancelledAt + 1));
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
      requestedByActorType: "user", requestedByActorId: userId, createdAt: savedAt, requestedAt: savedAt,
      updatedAt: new Date(Date.now() - 120_000),
      payload: { issueId: task!.id, mutation: "chat_message_received", wakeCommentId: message!.id,
        _paperclipWakeContext: { issueId: task!.id, taskId: task!.id, source: "chat:telegram", wakeReason: "External chat message received",
          commentId: message!.id, wakeCommentId: message!.id, wakeCommentIds: [message!.id] } } });

    if (!input.messageAfterClose) await cancel();
    const [closed] = await db.select().from(issues).where(eq(issues.id, task!.id));
    expect(closed!.status).toBe("cancelled");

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
    try {
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    } finally { owner.unregisterDeferredWakeOwner(); }

    const [after] = await db.select().from(issues).where(eq(issues.id, task!.id));
    const runs = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${message!.id}`));
    const [receipt] = await db.select({ status: agentWakeupRequests.status })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.id, action!.id));
    return { status: after!.status, statusVersionDelta: after!.statusVersion - closed!.statusVersion,
      runsOnTheMessage: runs.length, receipt: receipt!.status };
  }

  it("leaves the task cancelled when the message was saved before the person cancelled it", async () => {
    // Saved 54 min before the cancel: inside the reopen window, but older than the close.
    expect(await closeThenSweep({ messageAgeMs: 54 * 60_000, messageAfterClose: false }))
      .toMatchObject({ status: "cancelled", statusVersionDelta: 0, runsOnTheMessage: 0 });
  }, 120_000);

  it("still reopens the task for a message that arrived after the person cancelled it", async () => {
    expect(await closeThenSweep({ messageAgeMs: 0, messageAfterClose: true }))
      .toMatchObject({ status: "todo", statusVersionDelta: 1, runsOnTheMessage: 1 });
  }, 120_000);

  it("leaves the task cancelled for a message older than the reopen window", async () => {
    expect(await closeThenSweep({ messageAgeMs: 61 * 60_000, messageAfterClose: false }))
      .toMatchObject({ status: "cancelled", statusVersionDelta: 0, runsOnTheMessage: 0 });
  }, 120_000);
});
