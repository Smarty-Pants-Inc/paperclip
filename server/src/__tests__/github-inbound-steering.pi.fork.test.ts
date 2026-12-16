// Ours (fork-only): GitHub inbound steering into a live Pi run keeps the update's saved wake until Pi has heard it.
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

describe("GitHub inbound steering", () => {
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

  async function fixture(provider: "github" | "slack" = "github") {
    const companyId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Reviewer", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Review company", issuePrefix: "REV",
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "owner" });
    const [agent] = await db.insert(agents).values({ companyId, name: "Reviewer", adapterType: "paperclip_runner",
      status: "idle", runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } }).returning();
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


  const piRun = (f: Awaited<ReturnType<typeof fixture>>) => db.update(heartbeatRuns)
    .set({ runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }).where(eq(heartbeatRuns.id, f.run.id));

  // Ours (fork-only): Pi's acknowledgement only says it queued the update. Its saved wake stays
  // deferred (marked as steered, so it is not started beside the live run) until a run has
  // Pi's userMessage entry for it; ordinary delivery then sends what Pi never heard.
  it("keeps a GitHub update's saved wake after Pi acknowledges it, and does not credit the run with it", async () => {
    const f = await fixture();
    await piRun(f);
    expect(await f.owner.processInboundWakeup(f.action.deliveryId!), f.errors.join("\n")).toBe(true);
    expect(steer).toHaveBeenCalledWith(expect.objectContaining({ runId: f.run.id,
      correlationId: f.followup.id, message: expect.stringContaining(f.followup.body) }));
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.action.id));
    expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(wake!.payload).toHaveProperty("githubSteering");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    expect((run!.resultJson as any).queuedSteeringAcknowledgements[f.followup.id]).toMatchObject({ status: "acknowledged", turnId: "review-turn" });
    // The live run did not take it as its own wake input: it is not heard yet.
    expect(run!.contextSnapshot?.wakeCommentIds).not.toContain(f.followup.id);
    const [identity] = await db.select().from(runIdentityContexts).where(eq(runIdentityContexts.id, run!.activeIdentityContextId!));
    expect(identity).toMatchObject({ status: "accepted", messageId: f.followup.id });
    // A replay of the same inbound update neither sends it again nor consumes the wake.
    await f.owner.processInboundWakeup(f.action.deliveryId!);
    expect(steer).toHaveBeenCalledTimes(1);
    const [again] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.action.id));
    expect(again).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId))).toHaveLength(1);
  });
});
