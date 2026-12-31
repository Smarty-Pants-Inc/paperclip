// Fork: a GitHub comment is sent into the running review, and its sender learns late that it could not send it. Real PostgreSQL, queue
// and inbound worker; only the live session is a stand-in.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, chatActions, chatConversations, chatDeliveries, chatEndpoints, chatExternalPrincipals, companies, companyMemberships, createDb, agentWakeupRequests, heartbeatRuns, issueComments, issues, nativeRunnerCheckpoints, runIdentityContexts, toolApplications, toolConnections } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createInboundWakeups } from "../services/chat-channels/inbound/wakeups.js";
import { initializeRunIdentity, rejectSteeredIdentity, reserveSteeredIdentity } from "../services/run-identity.js";
import { encryptNativeRunnerCheckpointParts } from "../services/native-runtime/native-runner-checkpoint.js";
import { NativeSessionSteeringError } from "../services/native-runtime/native-session-executor.js";
import { chatWakeAuthorityDenied } from "../services/chat-channels/inbound/wakeup-authorization-error.js";

const steer = vi.hoisted(() => vi.fn());
vi.mock("../services/native-runtime/native-session-executor.js", async importOriginal => ({
  ...await importOriginal<typeof import("../services/native-runtime/native-session-executor.js")>(),
  steerNativeSession: steer,
}));

describe("a GitHub comment whose first sender fails late", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let unregister: (() => void) | undefined;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "a".repeat(64));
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
  afterAll(async () => { vi.unstubAllEnvs(); await db?.$client.end(); await temporary?.cleanup(); });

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
    const makeOwner = (before?: () => Promise<void>) => createInboundWakeups(db, {
      authorizeInboundWakeup: async () => { throw new Error("unused"); },
      authorizeInboundWorkStart: async (tx, source) => {
        authorizationCount += 1;
        await before?.();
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
    return { companyId, issue, run, action, followup, owner, errors, original, authorization, delivery, endpoint, conversation, userId, restart, makeOwner };
  }

  it("leaves the place alone that the comment was given anew meanwhile", async () => {
    const f = await fixture();
    const place = async () => (await db.select().from(runIdentityContexts).where(and(eq(runIdentityContexts.runId, f.run.id), eq(runIdentityContexts.messageId, f.followup.id))))[0]!;
    let first: string | undefined;
    steer.mockImplementationOnce(async () => {
      // While this send hangs, the run's next owner gives the comment back and lets it in again. It is the same row.
      const reserved = await place();
      first = reserved.id;
      await rejectSteeredIdentity(db, reserved);
      await reserveSteeredIdentity(db, { companyId: f.companyId, runId: f.run.id, issueId: f.issue.id, messageId: f.followup.id });
      throw new NativeSessionSteeringError("steering_temporarily_unavailable", "The active native session is not attached.");
    });
    await f.owner.processInboundWakeup(f.action.deliveryId!);
    expect(steer).toHaveBeenCalledTimes(1);
    expect(await place()).toMatchObject({ id: first, status: "pending" });
  });

  /**
   * Two senders work on the same comment: the second one takes the action over when the first one has shown no progress for 60 seconds. Each
   * waits, with the comment's place in hand and before it writes down that it sends the comment, until it is told to `go` on.
   */
  async function twoSenders() {
    const f = await fixture();
    // The run's journal, as it is before the comment is sent.
    const journal = await encryptNativeRunnerCheckpointParts({ companyId: f.companyId, issueId: f.issue.id, runId: f.run.id }, new Map([
      ["header", JSON.stringify({ schema: "paperclip.runner.controller-checkpoint.v2", state: {} })],
      ["command:41", JSON.stringify({ controllerSeq: 41, type: "turn.start", status: "completed", payload: {}, result: null })]]));
    await db.insert(nativeRunnerCheckpoints).values(journal.map(({ part, material }) => ({ companyId: f.companyId, issueId: f.issue.id, runId: f.run.id, part, material })));
    const place = async () => (await db.select().from(runIdentityContexts).where(and(eq(runIdentityContexts.runId, f.run.id), eq(runIdentityContexts.messageId, f.followup.id))))[0]?.status;
    const wake = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, f.action.id)))[0]!;
    const sender = async () => {
      const second = await place() !== undefined;
      let asked = 0, waits = false, go!: () => void;
      const opened = new Promise<void>(resolve => { go = resolve; });
      if (second) await db.update(chatActions).set({ updatedAt: new Date(Date.now() - 61_000) }).where(eq(chatActions.id, f.action.id));
      const done = f.makeOwner(async () => {
        asked += 1;
        if (waits || (second ? asked < 2 : await place() === undefined)) return;
        waits = true;
        await opened;
      }).processInboundWakeup(f.action.deliveryId!);
      await expect.poll(() => waits, { timeout: 15_000 }).toBe(true);
      return { go, done };
    };
    // The model has the comment as soon as it is sent. Its answer comes when the test says so.
    let answers!: (answer: { turnId: string }) => void;
    const answer = new Promise<{ turnId: string }>(resolve => { answers = resolve; });
    steer.mockImplementation(() => answer);
    const sent = () => expect.poll(() => steer.mock.calls.length, { timeout: 15_000 }).toBe(1);
    const heardOnce = async (sending: Promise<unknown>) => {
      expect(await place(), "the comment is on its way").toBe("pending");
      answers({ turnId: "review-turn" });
      await sending;
      expect([await place(), (await wake()).status, (await wake()).runId, steer.mock.calls.length], "no later run gets the comment again")
        .toEqual(["accepted", "coalesced", f.run.id, 1]);
    };
    return { sender, sent, heardOnce, place, wake };
  }

  it("keeps its place when the sender that made it comes back after another one has sent it", async () => {
    const { sender, sent, heardOnce } = await twoSenders();
    const first = await sender(), second = await sender();
    second.go();
    await sent();
    first.go();
    await first.done;
    await heardOnce(second.done);
  });

  it("keeps its place when a second sender finds it on its way", async () => {
    const { sender, sent, heardOnce } = await twoSenders();
    const first = await sender(), second = await sender();
    first.go();
    await sent();
    second.go();
    await second.done;
    await heardOnce(first.done);
  });

  it("gives its place back when the sender that found it there could not send it", async () => {
    const { sender, sent, place, wake } = await twoSenders();
    const first = await sender(), second = await sender();
    steer.mockReset().mockRejectedValueOnce(new NativeSessionSteeringError("steering_temporarily_unavailable", "The active native session is not attached."));
    second.go();
    await sent();
    await second.done;
    first.go();
    await first.done;
    expect([await place(), (await wake()).status, steer.mock.calls.length], "it waits for the next run").toEqual(["rejected", "deferred_issue_execution", 1]);
  });
});
