// Ours (fork-only): a message steered into a live turn is masked with its issue's secret registry before it is sent,
// as a wake's own comment copy is (heartbeat/run-preparation.ts redactForIssue). Every steer reaches the provider through
// deliverSteeredMessage (queued-comment-steering.ts), which sent the text as is, so a value registered for the issue that
// a person pasted into a follow-up reached the provider whole: from the automatic steer, the Steer button and GitHub
// inbound steering alike. The copy is masked with every value registered for the issue's runs AND the live run, in both
// registries (paperclipSecretRedactions, and paperclipOutputSecretRedactions: the run's resolved environment secrets).
// When a registry cannot be read, nothing is sent and the message keeps its normal queued path.
// A follow-up with files is steered with a line for each file, masked as the text is. One whose files the live turn
// can't take keeps its queued wake, and the normal wake's file handoff.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { readUnreadSteeredMessages } from "../services/native-runtime/unread-steered-messages.js";
import { buildLowTrustSourceTrust } from "../services/source-trust.js";
import { createServer } from "node:http";
import { once } from "node:events";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { createPeerIpcService } from "../services/peer-ipc.js";
import { registerPeerRunControlHandler } from "../services/heartbeat/run-control.js";
import {
  agents, agentWakeupRequests, assets, authUsers, chatActions, chatConversations, chatDeliveries, chatEndpoints,
  chatExternalPrincipals, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueAttachments,
  issueComments, issues, nativeRunFinalizations, toolApplications, toolConnections,
} from "@paperclipai/db";

// Observe the actual copy received by the owning peer. With no live provider session the
// peer then refuses delivery, so the sender must retain the queued wake.
const sent: string[] = [];
const peerId = randomUUID();
const peer = createPeerIpcService({ localBootId: peerId });
const server = createServer((req, res) => { void peer.handleNodeRequest(req, res); });
const { steerCommittedQueuedComment } = await import("../modules/wake-queue/index.js");
const { deliverSteeredMessage } = await import("../services/queued-comment-steering.js");
const { NativeSessionSteeringError } = await import("../services/native-runtime/native-session-executor.js");
const { currentControllerBootId } = await import("../services/controller-process-identity.js");
const { createRunOutputSecretStore, createRunSecretRedactionRegistry } = await import("../services/run-secret-redaction.js");
const { heartbeatService } = await import("../services/heartbeat.js");
const { createInboundWakeups } = await import("../services/chat-channels/inbound/wakeups.js");
const { initializeRunIdentity } = await import("../services/run-identity.js");
const { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } = await import("./helpers/embedded-postgres.js");

const previousCrossProcess = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
const previousPeerSecret = process.env.PAPERCLIP_PEER_IPC_SECRET;
let unregister: (() => void) | undefined;
// A value registered for the task's run (an environment secret, say), and the follow-up a person pastes it into.
const SECRET = "QWRTXYZMNPKLHGVJQWRTXYZMNPKL";
// A value the run's environment resolved to: registered only in the run's OUTPUT registry, as execution configuration does.
const OUTPUT_ONLY = "ZXWVTSRQPNMLKJHGZXWVTSRQPN";
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a steered message and its issue's registered secrets", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    process.env.PAPERCLIP_PEER_IPC_SECRET = randomUUID();
    temporary = await startEmbeddedPostgresTestDatabase("steer-issue-secret-mask-");
    db = createDb(temporary.connectionString);
    db.$client.options.onnotice = () => {};
    unregister = registerPeerRunControlHandler(db, { peerIpc: peer, onLocalRunControl(message) {
      if (message.action === "steer") sent.push(message.message);
    } });
    server.listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("Test peer did not bind TCP");
    await peer.registerPeerEndpoint(db, {
      internalUrl: `http://127.0.0.1:${address.port}`, processRole: "worker", cohortId: "steer-test",
    });
  }, 120_000);
  afterAll(async () => {
    unregister?.();
    if (previousCrossProcess === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = previousCrossProcess;
    if (previousPeerSecret === undefined) delete process.env.PAPERCLIP_PEER_IPC_SECRET;
    else process.env.PAPERCLIP_PEER_IPC_SECRET = previousPeerSecret;
    await new Promise<void>(resolve => server.close(() => resolve()));
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });
  beforeEach(() => { sent.length = 0; });

  /** A chat run that already replied, a value registered for its issue, and a follow-up carrying it, saved mid-turn. */
  async function chat(input: { file?: { byteSize?: number; originalFilename?: string }; beforeReply?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID();
    const runCreatedAt = new Date(Date.now() - 300_000);
    const at = (ms: number) => new Date(runCreatedAt.getTime() + ms);
    await db.insert(companies).values({ id: companyId, name: "Steer", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    const openingId = randomUUID(), followUpId = randomUUID();
    await db.insert(issueComments).values({ id: openingId, companyId, issueId: issue!.id, authorType: "user",
      authorUserId: userId, body: "check the deploy", createdAt: at(-200) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issue!.id, controllerBootId: peerId, invocationSource: "on_demand", createdAt: runCreatedAt, startedAt: runCreatedAt,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: openingId, wakeCommentIds: [openingId] } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "executing",
      controllerBootId: currentControllerBootId(), controllerGeneration: 0, leaseExpiresAt: new Date(Date.now() + 600_000) });
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started",
      payload: { prpEvent: { turnId: "turn-1" } } });
    if (!input.beforeReply) await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "agent", authorAgentId: agentId,
      createdByRunId: runId, body: "Looking at it.", createdAt: at(10_000) });
    await createRunSecretRedactionRegistry(db).register(companyId, runId, SECRET);
    await db.insert(issueComments).values({ id: followUpId, companyId, issueId: issue!.id, authorType: "user",
      authorUserId: userId, body: `the log says token=${SECRET} failed`, createdAt: at(30_000) });
    if (input.file) {
      const [asset] = await db.insert(assets).values({ companyId, provider: "local_disk", objectKey: `steer/${followUpId}`,
        contentType: "text/plain", byteSize: 3, sha256: "0".repeat(64), ...input.file }).returning();
      await db.insert(issueAttachments).values({ companyId, issueId: issue!.id, assetId: asset!.id, issueCommentId: followUpId });
    }
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      requestedAt: at(30_000), idempotencyKey: `conversation-comment:${followUpId}`,
      payload: { issueId: issue!.id, commentId: followUpId, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id,
        source: "issue.comment", wakeReason: "issue_commented", commentId: followUpId, wakeCommentId: followUpId, wakeCommentIds: [followUpId] } } });
    const wakeStatus = async () => (await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${followUpId}`)))[0]?.status;
    return { companyId, runId, issueId: issue!.id, followUpId, wakeStatus, scope: { companyId, issueId: issue!.id, agentId } };
  }
  const attempt = (scope: { companyId: string; issueId: string; agentId: string }) =>
    steerCommittedQueuedComment(db, scope).then(() => "ok", (error: { code?: string }) => error.code ?? String(error));

  it("sends the combined instruction before the first reply, but a refusal credits neither message", async () => {
    const f = await chat({ beforeReply: true });
    expect(await attempt(f.scope)).toBe("steering_temporarily_unavailable");
    expect(sent).toHaveLength(1);
    expect(sent[0]).toContain("Answer it too, in the same reply");
    expect(sent[0]).not.toContain(SECRET);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run!.resultJson?.queuedSteeringAcknowledgements).toBeUndefined();
    expect(await f.wakeStatus()).toBe("deferred_issue_execution");
  });

  it("automatic steer: masks the registered value in the steered copy; the stored message is unchanged", async () => {
    const f = await chat();
    await attempt(f.scope);
    expect(sent).toHaveLength(1);
    expect({ unmasked: sent[0]!.includes(SECRET), keepsTheRest: sent[0]!.startsWith("the log says token=") })
      .toEqual({ unmasked: false, keepsTheRest: true });
    const [stored] = await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.id, f.followUpId));
    expect(stored?.body).toContain(SECRET);
  });

  it("automatic steer: masks a value registered only in the run's output registry (an environment secret)", async () => {
    const f = await chat();
    await createRunOutputSecretStore(db).registerAll(f.companyId, f.runId, [OUTPUT_ONLY]);
    await db.update(issueComments).set({ body: `env says ${OUTPUT_ONLY} and token=${SECRET}` }).where(eq(issueComments.id, f.followUpId));
    await attempt(f.scope);
    expect(sent).toHaveLength(1);
    expect({ outputOnly: sent[0]!.includes(OUTPUT_ONLY), issueValue: sent[0]!.includes(SECRET), keepsTheRest: sent[0]!.startsWith("env says ") })
      .toEqual({ outputOnly: false, issueValue: false, keepsTheRest: true });
  });

  it("automatic steer: sends nothing when the registry cannot be read; the message keeps its queued wake", async () => {
    const f = await chat();
    // A registry entry the product cannot read (no material): the read fails, it is never treated as empty.
    const [row] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await db.update(heartbeatRuns).set({ contextSnapshot: { ...(row!.context as Record<string, unknown>),
      paperclipOutputSecretRedactions: [{ fingerprintSha256: "0".repeat(64) }] } }).where(eq(heartbeatRuns.id, f.runId));
    await attempt(f.scope);
    expect({ sent: sent.length, unmasked: sent.some(text => text.includes(SECRET)), wake: await f.wakeStatus() })
      .toEqual({ sent: 0, unmasked: false, wake: "deferred_issue_execution" });
  });

  it("automatic steer: a follow-up with a file joins the reply, with its secret masked", async () => {
    const f = await chat({ file: { originalFilename: `log ${SECRET}.txt` } });
    const stored = () => db.select().from(issueComments).where(eq(issueComments.id, f.followUpId));
    const before = await stored();
    expect(before[0]!.body).toContain(SECRET);
    await attempt(f.scope);
    const [asset] = await db.select({ id: assets.id }).from(assets).where(eq(assets.companyId, f.companyId));
    expect(sent).toHaveLength(1);
    expect({ unmasked: sent[0]!.includes(SECRET), keepsTheRest: sent[0]!.startsWith("the log says token="),
      tool: sent[0]!.includes("download_artifact"), notForACommit: sent[0]!.includes("don't commit it, and take it out of the folder before you commit or propose a pull request"), file: sent[0]!.includes(`artifactId: ${asset!.id}, byteSize: 3,`) })
      .toEqual({ unmasked: false, keepsTheRest: true, tool: true, notForACommit: true, file: true });
    expect(await stored()).toEqual(before);
  });

  it("gives two pictures different destinations even when their first eight digits match", async () => {
    const f = await chat({ file: { originalFilename: "one.png" } });
    const [one] = await db.select().from(assets).where(eq(assets.companyId, f.companyId));
    const id = one!.id.slice(0, 8) + randomUUID().slice(8);
    await db.insert(assets).values({ id, companyId: f.companyId, provider: "local_disk", objectKey: `steer/${id}`,
      contentType: "image/png", originalFilename: "two.png", byteSize: 4, sha256: "1".repeat(64) });
    await db.insert(issueAttachments).values({ companyId: f.companyId, issueId: f.issueId, assetId: id, issueCommentId: f.followUpId });
    await attempt(f.scope);
    expect(sent).toHaveLength(1);
    const paths = [...sent[0]!.matchAll(/destination: ([^,]+)/g)].map(match => match[1]);
    expect(paths).toHaveLength(2);
    expect(new Set(paths).size).toBe(2);
  });

  it("on restart, never silently hands on just the words when the file tool is no longer available", async () => {
    const f = await chat({ file: { originalFilename: `log ${SECRET}.txt` } });
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.scope.agentId,
      seq: 2, eventType: "item.completed", sourceEventId: randomUUID(), payload: { prpEvent: { turnId: "turn-1",
        itemId: `turn-1:steer:${f.followUpId}`, payload: { kind: "steering_acknowledgement" } } } });
    const replay = async () => (await readUnreadSteeredMessages(db, f))[0]!.text;
    expect(await replay()).toContain("download_artifact");
    await db.update(issues).set({ workMode: "planning" }).where(eq(issues.id, f.issueId));
    const text = await replay();
    expect(text).not.toContain(SECRET);
    expect(text).not.toContain("download_artifact");
    expect(text).toContain("file");
  });

  // The next turn opens with these files, as before.
  it.each(["the secrets can't be read", "too large for the tool", "empty", "quarantined", "in a planning task", "for an agent without a work folder", "in a review"])(
    "automatic steer: a follow-up whose file the live turn can't take keeps its queued wake: %s", async why => {
      const f = await chat({ file: { byteSize: why === "too large for the tool" ? 10 * 1024 * 1024 + 1 : why === "empty" ? 0 : 3 } });
      if (why === "the secrets can't be read") await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"paperclipSecretRedactions":"not a registry"}'::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
      if (why === "quarantined") await db.update(issueComments).set({ sourceTrust: buildLowTrustSourceTrust({ issueId: f.issueId }) }).where(eq(issueComments.id, f.followUpId));
      if (why === "in a planning task") await db.update(issues).set({ workMode: "planning" }).where(eq(issues.id, f.issueId));
      if (why === "for an agent without a work folder") await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { provider: { kind: "cursor_cloud" } } } }).where(eq(heartbeatRuns.id, f.runId));
      if (why === "in a review") await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || '{"nativeReviewInteractionId":"review"}'::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
      await attempt(f.scope);
      expect({ sent: sent.length, wake: await f.wakeStatus() }).toEqual({ sent: 0, wake: "deferred_issue_execution" });
    });

  it("the funnel itself: deliverSteeredMessage masks with the run's issue registry, or refuses without sending", async () => {
    const f = await chat();
    const steer = () => deliverSteeredMessage(db, { companyId: f.companyId, runId: f.runId, messageId: randomUUID(),
      message: `again: ${SECRET}`, identity: null });
    await expect(steer()).rejects.toMatchObject({ code: "steering_temporarily_unavailable" });
    expect(sent.map(text => text.includes(SECRET))).toEqual([false]);
    const [row] = await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await db.update(heartbeatRuns).set({ contextSnapshot: { ...(row!.context as Record<string, unknown>),
      paperclipSecretRedactions: "not a registry" } }).where(eq(heartbeatRuns.id, f.runId));
    const refused = await steer().then(() => null, (error: unknown) => error);
    // A refusal that is certain (not a timeout): the caller keeps the message for its normal path.
    expect({ refused: refused instanceof NativeSessionSteeringError && refused.code !== "steering_timeout", sent: sent.length })
      .toEqual({ refused: true, sent: 1 });
  });

  it.each([undefined, "queue", "steer", "interrupt"])("GitHub review update follows the %s default and masks any steered copy", async chatDelivery => {
    const companyId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Reviewer", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Review company", issuePrefix: companyId.slice(0, 8),
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "owner" });
    const [agent] = await db.insert(agents).values({ companyId, name: "Reviewer", adapterType: "paperclip_runner",
      status: "idle", runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true, chatDelivery } } }).returning();
    const [application] = await db.insert(toolApplications).values({ companyId, name: "GitHub", type: "mcp_http" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id,
      uid: randomUUID(), name: "GitHub", transport: "rest_api" }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId, connectionId: connection!.id, provider: "github",
      publicId: randomUUID(), assignedAgentId: agent!.id, status: "active" }).returning();
    const [principal] = await db.insert(chatExternalPrincipals).values({ companyId, provider: "github",
      providerAccountId: "installation", externalId: "123", kind: "user" }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "PR review", status: "in_progress",
      assigneeAgentId: agent!.id }).returning();
    const [conversation] = await db.insert(chatConversations).values({ companyId, endpointId: endpoint!.id,
      issueId: issue!.id, externalConversationId: "paperclipai/paperclip", externalThreadId: `github:paperclipai/paperclip:${randomUUID()}`,
      externalLabel: "PR #1", state: "active" }).returning();
    const [original, followup] = await db.insert(issueComments).values([
      { companyId, issueId: issue!.id, authorUserId: userId, body: "Review this PR" },
      { companyId, issueId: issue!.id, authorUserId: userId, body: `New commit; CI printed token=${SECRET}` },
    ]).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent!.id, status: "running",
      runtimeMode: "native", nativeIssueId: issue!.id, controllerBootId: peerId, startedAt: new Date(),
      contextSnapshot: { issueId: issue!.id, chatConversationId: conversation!.id, wakeCommentId: original!.id,
        wakeCommentIds: [original!.id] } }).returning();
    await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, issue!.id));
    await initializeRunIdentity(db, { companyId, runId: run!.id, issueId: issue!.id,
      responsibleUserId: userId, messageIds: [original!.id], cause: "instruction" });
    await createRunSecretRedactionRegistry(db).register(companyId, run!.id, SECRET);
    const [delivery] = await db.insert(chatDeliveries).values({ companyId, endpointId: endpoint!.id,
      conversationId: conversation!.id, principalId: principal!.id, providerEventId: randomUUID(),
      deduplicationKey: randomUUID(), eventKind: "message", state: "processed", normalizedEvent: {} }).returning();
    await db.insert(chatActions).values({ companyId, endpointId: endpoint!.id,
      conversationId: conversation!.id, deliveryId: delivery!.id, principalId: principal!.id,
      kind: "inbound_wakeup", providerActionId: `inbound_wakeup:${delivery!.id}`, status: "issued", updatedAt: new Date(),
      payload: { version: 1, agentId: agent!.id, issueId: issue!.id, commentId: followup!.id,
        sessionGeneration: conversation!.sessionGeneration, requestedByActorType: "user", requestedByActorId: userId } });
    const heartbeat = heartbeatService(db);
    const errors: string[] = [];
    const owner = createInboundWakeups(db, {
      authorizeInboundWakeup: async () => { throw new Error("unused"); },
      authorizeInboundWorkStart: async (tx, source) => {
        const [current] = await tx.select().from(issues).where(eq(issues.id, issue!.id)).for("update");
        const [currentDelivery] = await tx.select().from(chatDeliveries).where(eq(chatDeliveries.id, source.deliveryId!));
        return { issue: current!, endpoint: endpoint!, conversation: conversation!, delivery: currentDelivery!, resource: null };
      },
      attachmentOmissionDetail: () => null, isExternalActionAuthorizationChange: () => false,
      redactError: error => { errors.push(error instanceof Error ? error.stack! : String(error)); return String(error); },
      fetchImpl: async () => { throw new Error("unused"); }, heartbeat,
    });
    try {
      expect(await owner.processInboundWakeup(delivery!.id), errors.join("\n")).toBe(true);
    } finally {
      owner.unregisterDeferredWakeOwner();
      await heartbeat.drainActiveRunExecutions();
    }
    if (chatDelivery === "queue") {
      expect(sent).toHaveLength(0);
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId));
      expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
      return;
    }
    expect(sent).toHaveLength(1);
    expect({ unmasked: sent[0]!.includes(SECRET), isTheUpdate: sent[0]!.includes("New commit; CI printed token=") })
      .toEqual({ unmasked: false, isTheUpdate: true });
    expect((await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId)))).length).toBe(1);
  });
});
