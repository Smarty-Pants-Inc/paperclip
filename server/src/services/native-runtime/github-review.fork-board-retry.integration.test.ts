import { randomUUID } from "node:crypto";
import { mkdir } from "node:fs/promises";
import { join } from "node:path";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { credentialFingerprint } from "../chat-channels/credential-fingerprint.js";
import type { InternalSetupState } from "../chat-channels/runtime-types.js";
import { resolvePaperclipInstanceRoot } from "../../home-paths.js";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import {
  agents, authUsers, chatActions, chatConversations, chatDeliveries, chatIdentityLinks, companyMemberships,
  chatMessageLinks, completionContracts, heartbeatRuns, issueComments, issues, nativeRunFinalizations, runIdentityContexts, statusDecisions,
} from "@paperclipai/db";
import { createChatChannelHarness } from "../../__tests__/chat-channels/harness.js";
import { createGitHubHarness } from "../../__tests__/chat-channels/github-harness.js";
import { createGitHubReviewHarness } from "../../__tests__/chat-channels/github-review-harness.js";
import { boardActor } from "../../__tests__/chat-channels/providers.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueRoutes } from "../../routes/issues.js";
import { githubAutomaticReviewEvent } from "../chat-github-events.js";
import { githubChatReviewService } from "../chat-github-reviews.js";
import { chatRunSourceMessageId } from "../chat-channels/run-origin.js";
import { resolveExternalChatResponseWaitAuthorization } from "./chat-attachment-reuse.js";
import { acceptSteeredIdentity, initializeRunIdentity, reserveSteeredIdentity } from "../run-identity.js";
import { heartbeatService } from "../heartbeat.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";

describe("GitHub review provenance across a board Retry", () => {
  const h = createChatChannelHarness();
  const gh = createGitHubHarness(h);
  const { reviewBotFixture } = createGitHubReviewHarness(h, gh);
  let db: typeof h.db;
  beforeAll(() => { db = h.db; });
  const userId = "owner-user";
  const head = "b".repeat(40);

  async function task(kind: "review" | "mention" | "missing" | "plain" | "cancelled" | "changed-app") {
    const bot = kind === "plain" ? null : await reviewBotFixture();
    const { companyId, assignedAgentId: agentId } = bot ?? await h.seedCompany();
    const issueId = randomUUID(), runId = randomUUID(), commentId = randomUUID();
    // Leave the real Retry queued so the test can drive identity initialization before any provider turn.
    await db.update(agents).set({ status: "running", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } } })
      .where(eq(agents.id, agentId));
    const [capacity] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: new Date() }).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: "Review", status: "blocked", assigneeAgentId: agentId,
      responsibleUserId: userId, originKind: bot ? "chat_channel" : "manual" });
    if (bot) {
      const endpointId = bot.endpoint.id, conversationId = randomUUID(), deliveryId = randomUUID();
      const [resource] = await bot.service.listResources(endpointId);
      await db.insert(chatConversations).values({ id: conversationId, companyId, endpointId, issueId, resourceId: resource!.id,
        externalConversationId: "paperclipai/paperclip", externalThreadId: "github:paperclipai/paperclip:5", externalLabel: "Review", state: "active" });
      const context = githubAutomaticReviewEvent({ action: "opened", repository: { id: 97531, full_name: "paperclipai/paperclip" },
        sender: { id: 42, login: "octocat" }, pull_request: { number: 5, title: "Review", body: "", draft: false,
          base: { sha: "a".repeat(40), ref: "main" }, head: { sha: head }, user: { id: 42, login: "octocat" }, labels: [] } }, deliveryId);
      await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorUserId: userId, body: "Review this change" });
      const [endpoint] = await h.readChatEndpointsById(endpointId);
      const [connection] = await h.readToolConnectionsById(endpoint!.connectionId);
      const runtimeContext = { generation: Number((endpoint!.setup as InternalSetupState).runtimeGeneration ?? 0),
        credentialFingerprint: credentialFingerprint(connection!.credentialSecretRefs ?? []) };
      await db.insert(chatDeliveries).values({ id: deliveryId, companyId, endpointId, conversationId, principalId: bot.principal.id,
        providerEventId: "github:paperclipai/paperclip:5:99101", deduplicationKey: deliveryId,
        eventKind: kind === "mention" ? "mention" : "message", state: "processed", processedAt: new Date(),
        normalizedEvent: { runtimeContext, message: { providerMessageId: "99101" },
          ...(kind === "mention" ? { githubManual: { event: "comment" } } : { githubAutomatic: { context } }),
          githubAuthority: { botExternalId: kind === "changed-app" ? "999999" : bot.endpoint.botExternalId },
          conversation: { externalThreadId: "github:paperclipai/paperclip:5" }, resource: { providerResourceId: "paperclipai/paperclip" } } });
      if (kind !== "missing") await db.insert(chatMessageLinks).values({ companyId, endpointId, conversationId, commentId,
        deliveryId, direction: "inbound", providerMessageId: "99101" });
      bot.setSupplementalProviderFetch(async input => String(input).endsWith("/repos/paperclipai/paperclip/pulls/5")
        ? Response.json({ number: 5, state: "open", head: { sha: head } }) : undefined);
    }
    const binding = { companyId, agentId, issueId };
    const read = (id: string) => githubChatReviewService(db, bot!.providerFetch)
      .execute({ ...binding, runId: id }, "read_pull_request", { section: "metadata" });
    // A continuation of an accepted message has its source through its parent, not a fresh inbound wake.
    const originalId = kind === "cancelled" ? runId : randomUUID();
    await db.insert(heartbeatRuns).values({ ...binding, id: originalId, status: "running", responsibleUserId: userId,
      contextSnapshot: { issueId, ...(bot && { source: "chat:github", wakeCommentId: commentId }) } });
    await initializeRunIdentity(db, { companyId, issueId, runId: originalId, responsibleUserId: userId,
      cause: "issue_commented", messageIds: bot ? [commentId] : [] });
    if (originalId !== runId) {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, originalId));
      await db.insert(heartbeatRuns).values({ ...binding, id: runId, status: "running", responsibleUserId: userId,
        contextSnapshot: { issueId, source: "issue.tree_resume" } });
      await initializeRunIdentity(db, { companyId, issueId, runId, responsibleUserId: userId, parentRunId: originalId, cause: "issue_tree_resumed" });
    }
    if (kind === "review" || kind === "cancelled" || kind === "mention") await expect(read(runId)).resolves.toMatchObject({ pull: { number: 5, head: { sha: head } } });
    await db.update(heartbeatRuns).set({ status: kind === "cancelled" ? "cancelled" : "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    const storage = createStorageService(createLocalDiskStorageProvider(join(resolvePaperclipInstanceRoot(), "storage", companyId)));
    const retry = (actorId = userId) => {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => { req.actor = boardActor(companyId, actorId); next(); });
      app.use("/api", issueRoutes(db, storage, { chatRunRetries: bot?.service }));
      app.use(errorHandler);
      return request(app).post(`/api/issues/${issueId}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: runId });
    };
    return { ...binding, runId, commentId, read, retry, bot, capacityId: capacity!.id };
  }

  async function retryTask(f: Awaited<ReturnType<typeof task>>) {
    const response = await f.retry().expect(202);
    expect(response.body).toMatchObject({ accepted: true, observedRunId: f.runId });
    expect(response.body.chatActionId).toBeUndefined();
    const [intent] = await h.readAgentWakeupRequestsById(response.body.requestId);
    expect(intent).toMatchObject({ status: "coalesced", runId: expect.any(String) });
    const [queued] = await h.readHeartbeatRunsById(intent!.runId!);
    expect(queued).toMatchObject({ status: "queued", contextSnapshot: { previousRunId: f.runId, taskRetryRequestId: intent!.id } });
    expect(queued!.contextSnapshot).not.toHaveProperty("wakeCommentId");
    // The suite's isolated test home is empty until the first native dispatch.
    const home = resolvePaperclipInstanceRoot();
    await mkdir(home, { recursive: true });
    let observed: string | undefined;
    let read: unknown;
    const heartbeat = heartbeatService(db, { beforeNativeRuntimeSelection: async id => {
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
      observed = id;
      if (f.bot) read = await f.read(id).catch(error => error);
      throw new Error("End probe before the provider starts");
    } });
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.capacityId));
    await db.update(agents).set({ status: "idle", adapterConfig: { provider: "codex", homeMode: "preconfigured", cwd: home } })
      .where(eq(agents.id, f.agentId));
    await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
    await heartbeat.drainActiveRunExecutions();
    const [run] = await h.readHeartbeatRunsById(queued!.id);
    expect(observed, run!.error ?? run!.status).toBe(run!.id);
    if (f.bot) expect(read).toMatchObject({ pull: { number: 5, head: { sha: head } } });
    return run!;
  }

  it.each(["review", "cancelled"] as const)("keeps the GitHub request through Retry and continuation without replaying it: %s", async kind => {
    const f = await task(kind);
    const retry = await retryTask(f);
    expect.soft(await chatRunSourceMessageId(db, retry, { provider: "github" })).toBe(f.commentId);
    await db.update(agents).set({ status: "running" }).where(eq(agents.id, f.agentId));
    const [next] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      status: "running", retryOfRunId: retry.id, contextSnapshot: { issueId: f.issueId } }).returning();
    await initializeRunIdentity(db, { companyId: f.companyId, issueId: f.issueId, runId: next!.id, responsibleUserId: userId, cause: "continuation" });
    await expect(f.read(next!.id)).resolves.toMatchObject({ pull: { number: 5, head: { sha: head } } });
    expect(await db.select().from(chatActions).where(and(eq(chatActions.companyId, f.companyId), eq(chatActions.kind, "failed_run_retry")))).toEqual([]);
    const { management, endpoint } = f.bot!;
    if (kind === "review") {
      const settings = await management.configuration(endpoint.id, userId);
      await management.saveConfiguration(endpoint.id, { expectedRevision: settings.revision,
        configuration: { ...settings.configuration, defaults: { ...settings.configuration.defaults, events: ["synchronize"] } } }, userId);
    } else {
      await db.update(chatIdentityLinks).set({ status: "revoked" }).where(eq(chatIdentityLinks.endpointId, endpoint.id));
    }
    await expect(f.read(next!.id)).rejects.toMatchObject({ status: 403 });
  });

  it.each(["missing", "changed-app"] as const)("directs an unbound review back to GitHub: %s", async kind => {
    const f = await task(kind);
    const response = await f.retry().expect(200);
    const refusal = { reason: "github_review_source_unavailable", message: expect.stringContaining("GitHub") };
    expect(response.body).toMatchObject({ accepted: false, refused: refusal, presentation: { canRetry: false, retryWait: refusal } });
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")))).toEqual([]);
  });

  it.each(["edited", "deleted"] as const)("refuses the original PR mention after it was %s on GitHub", async action => {
    const f = await task("mention");
    const { endpoint, service, webhookSecret } = f.bot!;
    const [source] = await h.readChatDeliveriesByEndpointId(endpoint.id);
    const webhook = gh.signedGitHubWebhookRequest({ event: "issue_comment", delivery: randomUUID(), webhookSecret,
      url: `https://paperclip.example/api/chat-webhooks/${endpoint.publicId}/github`,
      payload: { action, comment: { id: 99101, body: "Withdraw this request", updated_at: new Date().toISOString() },
        issue: { number: 5, pull_request: {} }, sender: { id: 42, login: "octocat" },
        repository: { id: 97531, name: "paperclip", full_name: "paperclipai/paperclip", owner: { id: 1357, login: "paperclipai" } } } });
    expect((await service.handleWebhook(endpoint.publicId, "github", webhook)).ok).toBe(true);
    await expect.poll(async () => (await h.readChatDeliveriesByEndpointId(endpoint.id)).find(row => row.id !== source!.id))
      .toMatchObject({ state: "processed", eventKind: action === "edited" ? "message_updated" : "message_deleted",
        normalizedEvent: { runtimeContext: source!.normalizedEvent.runtimeContext, message: { targetProviderEventId: source!.providerEventId } } });
    const response = await f.retry().expect(200);
    expect(response.body).toMatchObject({ accepted: false, refused: { reason: "github_review_source_unavailable" }, presentation: { canRetry: false } });
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")))).toEqual([]);
  });

  it("allows the responsible user's new click after another operator's Retry was declined", async () => {
    const f = await task("mention");
    const other = randomUUID(), now = new Date();
    await db.insert(authUsers).values({ id: other, name: "Operator", email: `${other}@example.test`, createdAt: now, updatedAt: now });
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: other, status: "active", membershipRole: "operator" });
    const first = await f.retry(other);
    expect.soft(first.body).toMatchObject({ accepted: false, refused: { reason: "github_review_requester_mismatch" }, presentation: { canRetry: true } });
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued")))).toEqual([]);
    const retry = await retryTask(f);
    expect(await chatRunSourceMessageId(db, retry, { provider: "github" })).toBe(f.commentId);
    expect(await h.readAgentWakeupRequestsById(first.body.requestId)).toMatchObject([{ status: "skipped", error: "task_retry_replaced" }]);
  });

  it("leaves non-channel board Retry independent of the previous run", async () => {
    const run = await retryTask(await task("plain"));
    expect(await chatRunSourceMessageId(db, run, { provider: "github" })).toBeNull();
  });

  it.each(["ordinary", "deep", "cross-task", "channel-cross-task", "reassigned"])("applies inherited wait revocation only to a channel task: %s", async kind => {
    const { companyId, assignedAgentId: agentId, replacementAgentId } = await h.seedCompany();
    const issueId = randomUUID(), runId = randomUUID(), contractId = randomUUID(), messageId = randomUUID();
    const channel = kind === "channel-cross-task", crossTask = kind === "cross-task" || channel;
    await db.insert(issues).values({ id: issueId, companyId, title: "Follow up", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId, workMode: "standard", originKind: channel ? "chat_channel" : "manual" });
    const priorIssue = crossTask ? randomUUID() : issueId;
    if (crossTask) await db.insert(issues).values({ id: priorIssue, companyId, title: "Earlier task", assigneeAgentId: agentId });
    const [previous] = await db.insert(heartbeatRuns).values({ companyId, agentId: kind === "reassigned" ? replacementAgentId : agentId,
      issueId: priorIssue, status: "running", responsibleUserId: userId, contextSnapshot: { issueId: priorIssue } }).returning();
    let parent = await initializeRunIdentity(db, { companyId, issueId: priorIssue, runId: previous!.id, responsibleUserId: userId, cause: "assignment" });
    if (crossTask) {
      const [note] = await db.insert(issueComments).values({ companyId, issueId: priorIssue, authorUserId: userId, body: "Earlier instruction" }).returning();
      const steering = await reserveSteeredIdentity(db, { companyId, issueId: priorIssue, runId: previous!.id, messageId: note!.id });
      await db.transaction(tx => acceptSteeredIdentity(tx, steering!));
      parent = steering!;
    }
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, previous!.id));
    if (kind === "deep" || crossTask) {
      const instructionId = randomUUID();
      await db.insert(issueComments).values({ id: instructionId, companyId, issueId, authorUserId: userId, body: "Check this task" });
      // The nearest board instruction is at depth 18. It adds one revision,
      // so after 50 more runs the previous task is reached at depth 52.
      for (let depth = 50; depth >= 1; depth--) {
        const [prior] = await db.insert(heartbeatRuns).values({ companyId, issueId, agentId, status: "succeeded", finishedAt: new Date() }).returning();
        parent = await initializeRunIdentity(db, { companyId, issueId, runId: prior!.id, responsibleUserId: userId,
          parentContextId: parent.id, cause: "issue_monitor_due", messageIds: depth === 18 ? [instructionId] : [] });
      }
      await db.update(runIdentityContexts).set({ github: { status: "absent" } }).where(eq(runIdentityContexts.id, parent.id));
    }
    await db.insert(issueComments).values({ id: messageId, companyId, issueId, authorType: "agent", authorAgentId: replacementAgentId, body: "Please check" });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "phase6-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "phase6-v1", objective: "Respond", criteria: [{ id: "objective", requirement: "Respond" }] },
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, responsibleUserId: userId, status: "running",
      runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: runId, runnerInstanceId: contractId,
      completionContractId: contractId, completionContractSha256: contractId, startedAt: new Date(),
      contextSnapshot: { issueId, source: "issue.comment", wakeReason: "issue_commented", wakeCommentId: messageId } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId, continuationIdentityContextId: parent.id }).where(eq(issues.id, issueId));
    await initializeRunIdentity(db, { companyId, issueId, runId, responsibleUserId: userId, messageIds: [messageId], parentContextId: parent.id, cause: "issue_commented" });
    if (crossTask) {
      const [run] = await h.readHeartbeatRunsById(runId);
      await expect(chatRunSourceMessageId(db, run!, { provider: "github" })).rejects.toThrow("Chat tools cannot be inherited by another task");
    }
    expect.soft(await resolveExternalChatResponseWaitAuthorization({ db, binding: { companyId, issueId, runId, agentId } }))
      .toBe(channel ? "revoked" : "not_applicable");
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, agentId, runId, sessionId: runId,
      completionContractId: contractId, completionContractSha256: contractId, sourceInstanceId: contractId, controlPlaneSourceInstanceId: randomUUID() });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: { companyId, issueId, agentId, runId, sessionId: runId }, sourceInstanceId: contractId });
    await port.completeRun({ callerResultId: randomUUID(), result: { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "yielded",
      continuation: { kind: "response_wake", summary: "Wait for input", idempotencyKey: `response:${runId}` } },
      terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "yielded", turnTerminalState: "completed", runTerminalState: "succeeded" } });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const [final] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(final).toMatchObject({ phase: "committed" });
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.id, final!.decisionId!));
    expect(decision?.reasonCode).toBe(channel ? "external_chat_response_wait_authorization_lost" : "response_wake_waiting_for_input");
  });
});
