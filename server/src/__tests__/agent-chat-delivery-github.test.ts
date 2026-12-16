import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, chatActions, chatConversations, chatDeliveries,
  chatEndpoints, chatExternalPrincipals, chatGitHubReviews, chatMessageLinks, companies, companyMemberships, createDb,
  heartbeatRuns, heartbeatRunEvents, issueAttachments, issueComments, issues, runIdentityContexts, toolApplications, toolConnections, assets,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createInboundWakeups } from "../services/chat-channels/inbound/wakeups.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { NativeSessionSteeringError } from "../services/native-runtime/native-session-executor.js";
import { chatWakeAuthorityDenied } from "../services/chat-channels/inbound/wakeup-authorization-error.js";
import { defaultGitHubReviewPolicy, type GitHubReviewEventContext } from "@paperclipai/shared";
import { resumeDeferredChatWake } from "../services/durable-chat-wakeup.js";

const steer = vi.hoisted(() => vi.fn());
vi.mock("../services/native-runtime/native-session-executor.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>(),
  steerNativeSession: steer,
}));

// An agent's own chat delivery default applies to a GitHub message into its chat too: 'queue' holds it for the next run;
// 'steer', 'interrupt' (which ends a reply only for a person's own message) and no default steer it, as before. Real
// Postgres through the inbound wake owner (createInboundWakeups); the provider's steer call is the stand-in the upstream
// GitHub steering suite uses (this fixture is copied from it).
describe("an agent's chat delivery default for a GitHub message", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let unregister: (() => void) | undefined;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("github-steering-");
    db = createDb(temporary.connectionString);
    db.$client.options.onnotice = () => {};
  });
  afterEach(async () => {
    unregister?.();
    await heartbeat?.drainActiveRunExecutions();
    await db.execute(sql`truncate companies cascade`);
    vi.clearAllMocks();
    steer.mockReset();
  });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function fixture(provider: "github" | "slack" = "github", chatDelivery?: string) {
    const companyId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Reviewer", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Review company", issuePrefix: "REV",
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "owner" });
    const [agent] = await db.insert(agents).values({ companyId, name: "Reviewer", adapterType: "paperclip_runner",
      status: "idle", runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true, ...(chatDelivery ? { chatDelivery } : {}) } } }).returning();
    const [application] = await db.insert(toolApplications).values({ companyId, name: "GitHub", type: "mcp_http" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application.id,
      uid: randomUUID(), name: "GitHub", transport: "rest_api" }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: connection.id, provider,
      publicId: randomUUID(), assignedAgentId: agent.id, status: "active" }).returning();
    const [principal] = await db.insert(chatExternalPrincipals).values({ companyId, provider,
      providerAccountId: "installation", externalId: "123", kind: "user" }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "PR review", status: "in_progress",
      assigneeAgentId: agent.id }).returning();
    const [conversation] = await db.insert(chatConversations).values({ companyId, endpointId: endpoint.id,
      issueId: issue.id, externalConversationId: "paperclipai/paperclip", externalThreadId: "github:paperclipai/paperclip:1",
      externalLabel: "PR #1", state: "active" }).returning();
    const [original, followup] = await db.insert(issueComments).values([
      { companyId, issueId: issue.id, authorUserId: userId, body: "Review this PR" },
      { companyId, issueId: issue.id, authorUserId: userId, body: "The PR has a new commit. Review the updated diff." },
    ]).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent.id, status: "running",
      runtimeMode: "native", nativeIssueId: issue.id, startedAt: new Date(),
      contextSnapshot: { issueId: issue.id, chatConversationId: conversation.id, wakeCommentId: original.id,
        wakeCommentIds: [original.id] } }).returning();
    await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, issue.id));
    await initializeRunIdentity(db, { companyId, runId: run.id, issueId: issue.id,
      responsibleUserId: userId, messageIds: [original.id], cause: "instruction" });
    const [delivery] = await db.insert(chatDeliveries).values({ companyId, endpointId: endpoint.id,
      conversationId: conversation.id, principalId: principal.id, providerEventId: randomUUID(),
      deduplicationKey: randomUUID(), eventKind: "message", state: "processed", normalizedEvent: {} }).returning();
    const [action] = await db.insert(chatActions).values({ companyId, endpointId: endpoint.id,
      conversationId: conversation.id, deliveryId: delivery.id, principalId: principal.id,
      kind: "inbound_wakeup", providerActionId: `inbound_wakeup:${delivery.id}`, status: "issued", updatedAt: new Date(),
      payload: { version: 1, agentId: agent.id, issueId: issue.id, commentId: followup.id,
        sessionGeneration: conversation.sessionGeneration, requestedByActorType: "user", requestedByActorId: userId } }).returning();
    heartbeat = heartbeatService(db);
    const errors: string[] = [];
    let authorizationCount = 0;
    const authorization = { denyAfterAdmission: false };
    const makeOwner = () => createInboundWakeups(db, {
      authorizeInboundWakeup: async () => { throw new Error("unused"); },
      authorizeInboundWorkStart: async (tx, source) => {
        authorizationCount += 1;
        if (authorization.denyAfterAdmission && authorizationCount > 2) throw chatWakeAuthorityDenied("runtime_fence");
        const [current] = await tx.select().from(issues).where(eq(issues.id, issue.id)).for("update");
        const [currentDelivery] = await tx.select().from(chatDeliveries).where(eq(chatDeliveries.id, source.deliveryId!));
        return { issue: current, endpoint, conversation, delivery: currentDelivery, resource: null };
      },
      attachmentOmissionDetail: () => null, isExternalActionAuthorizationChange: error =>
        (error as { details?: { code?: string } }).details?.code === "chat_action_authorization_changed",
      redactError: error => { errors.push(error instanceof Error ? error.stack! : String(error)); return String(error); },
      fetchImpl: async () => { throw new Error("unused"); }, heartbeat,
    });
    const restart = () => {
      unregister?.();
      const owner = makeOwner();
      unregister = owner.unregisterDeferredWakeOwner;
      return owner;
    };
    const owner = restart();
    steer.mockResolvedValue({ turnId: "review-turn" });
    return { companyId, issue, run, action, followup, owner, errors, original, authorization, delivery, endpoint, conversation, userId, restart };
  }

  it("'queue' holds a GitHub message for the agent's next run", async () => {
    const f = await fixture("github", "queue");
    await f.owner.processInboundWakeup(f.action.deliveryId!);
    const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.action.id));
    process.stdout.write(`GITHUB_QUEUE ${JSON.stringify({ steered: steer.mock.calls.length, status: receipt?.status })}\n`);
    expect(steer).not.toHaveBeenCalled();
    expect(receipt).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  it.each([undefined, "steer", "interrupt"])("steers a GitHub message with the default %s, as before", async chatDelivery => {
    const f = await fixture("github", chatDelivery);
    expect(await f.owner.processInboundWakeup(f.action.deliveryId!), f.errors.join("\n")).toBe(true);
    expect(steer).toHaveBeenCalledWith(expect.objectContaining({ runId: f.run.id, correlationId: f.followup.id }));
    const [receipt] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.action.id));
    expect(receipt).toMatchObject({ status: "coalesced", runId: f.run.id });
  });
});
