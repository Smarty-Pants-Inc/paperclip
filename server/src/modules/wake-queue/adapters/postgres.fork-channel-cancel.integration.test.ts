import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, chatActions, chatConversations, chatDeliveries, chatEndpoints,
  chatExternalPrincipals, chatMessageLinks, companies, completionContracts,
  heartbeatRuns, issueComments, issueRecoveryActions,
  issues, nativeRunFinalizations, statusDecisions, toolApplications, toolConnections, workspaceOperations,
} from "@paperclipai/db";
import { createChatChannelHarness } from "../../../__tests__/chat-channels/harness.js";
import { createGitHubHarness } from "../../../__tests__/chat-channels/github-harness.js";
import { createGitHubReviewHarness } from "../../../__tests__/chat-channels/github-review-harness.js";
import { chatRunSourceMessageId } from "../../../services/chat-channels/run-origin.js";
import { githubChatReviewService } from "../../../services/chat-github-reviews.js";
import { initializeRunIdentity } from "../../../services/run-identity.js";
import { attentionService } from "../../../services/attention.js";
import { createDeliveryWorkCoordinator } from "../../../services/delivery-work-coordinator.js";
import { heartbeatService } from "../../../services/heartbeat.js";
import { githubAutomaticReviewEvent } from "../../../services/chat-github-events.js";
import { finalizeNativeRun } from "../../../services/native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../../../services/native-runtime/paperclip-control-plane-port.js";
import { readChatControlRecoveryStop } from "../../../services/chat-control-recovery-stop.js";
import { cancellationResultJson } from "../../../services/run-cancellation.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../../../services/execution-recovery-resolution.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../../vendor/paperclip-runner/testing.js";

describe("release after a native channel run ends", () => {
  const h = createChatChannelHarness();
  const { reviewBotFixture } = createGitHubReviewHarness(h, createGitHubHarness(h));
  let db: typeof h.db;
  let heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(() => {
    db = h.db;
    heartbeat = heartbeatService(db);
  });
  afterAll(async () => { await heartbeat?.drainActiveRunExecutions(); });

  async function complete(source: "review" | "message" | "automation" | "retry" | "unlinked" | "mixed",
    end: "cancelled" | "stop" | "failed" | "personStop" | "requested" | "detached" | "no checkpoint" | "partial checkpoint" = "cancelled",
    bot?: Awaited<ReturnType<typeof reviewBotFixture>>) {
    const { companyId, assignedAgentId: agentId } = bot ?? await h.seedCompany();
    const userId = "owner-user", issueId = randomUUID();
    const runId = randomUUID(), contractId = randomUUID(), wakeId = randomUUID(), commentId = randomUUID();
    const now = new Date();
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    const cut = end === "detached" || end === "no checkpoint" || end === "partial checkpoint";
    await db.update(agents).set({ status: "running", adapterType: cut ? "paperclip_runner" : "process",
      ...(cut && { adapterConfig: { provider: "pi_rpc", model: "example/model" } }),
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } } }).where(eq(agents.id, agentId));
    // Occupy the only dispatch slot with unrelated work so the real release leaves its successor queued.
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", startedAt: now });
    await db.insert(issues).values({ id: issueId, companyId, title: "Review", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId, workMode: "standard" });
    const actor = source === "automation" || source === "unlinked" ? "system" : "user";
    const principalId = bot?.principal.id ?? randomUUID();
    const actorId = source === "unlinked" ? principalId : userId;
    const conversationId = randomUUID();
    if (source !== "automation") {
      const endpointId = bot?.endpoint.id ?? randomUUID(), deliveryId = randomUUID();
      if (!bot) {
        const applicationId = randomUUID(), connectionId = randomUUID();
        await db.insert(toolApplications).values({ id: applicationId, companyId, name: "GitHub", type: "chat" });
        await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "GitHub", uid: connectionId,
          transport: "chat_sdk", connectionPurpose: "channel" });
        await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "github", publicId: endpointId,
          assignedAgentId: agentId, status: "active" });
        await db.insert(chatExternalPrincipals).values({ id: principalId, companyId, provider: "github", providerAccountId: "23", externalId: "42" });
      }
      const resource = bot && (await bot.service.listResources(endpointId))[0];
      await db.insert(chatConversations).values({ id: conversationId, companyId, endpointId, issueId, resourceId: resource?.id,
        externalConversationId: "paperclipai/paperclip", externalThreadId: "github:paperclipai/paperclip:5", externalLabel: "Review", state: "active" });
      await db.insert(issueComments).values({ id: commentId, companyId, issueId, authorUserId: actor === "user" ? userId : null, body: "Review this change" });
      const context = githubAutomaticReviewEvent({ action: "opened", repository: { id: 97531, full_name: "paperclipai/paperclip" },
        sender: { id: 42, login: "author" }, pull_request: { number: 5, title: "Review", body: "", draft: false,
          base: { sha: "a".repeat(40), ref: "main" }, head: { sha: "b".repeat(40) }, user: { id: 42, login: "author" }, labels: [] } }, deliveryId);
      expect(context).not.toBeNull();
      await db.insert(chatDeliveries).values({ id: deliveryId, companyId, endpointId, conversationId, principalId, providerEventId: deliveryId,
        deduplicationKey: deliveryId, eventKind: "message", state: "processed", processedAt: now,
        normalizedEvent: source === "message" || source === "unlinked" ? { githubManual: { event: "comment" } } : { githubAutomatic: { context } } });
      await db.insert(chatMessageLinks).values({ companyId, endpointId, conversationId, commentId, deliveryId,
        direction: "inbound", providerMessageId: deliveryId });
      await db.insert(chatActions).values({ id: wakeId, companyId, endpointId, conversationId, deliveryId, principalId,
        kind: source === "retry" ? "failed_run_retry" : "inbound_wakeup",
        providerActionId: `inbound_wakeup:${deliveryId}`, status: "processed", result: { runId, wakeupRequestId: wakeId },
        payload: { version: 1, issueId, agentId, commentId, sessionGeneration: 1, requestedByActorType: actor, requestedByActorId: actorId } });
      if (source === "mixed") {
        // A person's message can join an automatic review through same-turn steering.
        const next = randomUUID(), note = randomUUID(), receipt = randomUUID();
        await db.insert(issueComments).values({ id: note, companyId, issueId, authorUserId: userId, body: "Also check the docs" });
        await db.insert(chatDeliveries).values({ id: next, companyId, endpointId, conversationId, principalId, providerEventId: next,
          deduplicationKey: next, eventKind: "message", state: "processed", normalizedEvent: { githubManual: { event: "comment" } } });
        await db.insert(chatMessageLinks).values({ companyId, endpointId, conversationId, commentId: note, deliveryId: next,
          direction: "inbound", providerMessageId: next });
        await db.insert(chatActions).values({ id: receipt, companyId, endpointId, conversationId, deliveryId: next, principalId,
          kind: "inbound_wakeup", providerActionId: `inbound_wakeup:${next}`, status: "processed",
          payload: { version: 1, issueId, agentId, commentId: note, sessionGeneration: 1, requestedByActorType: actor, requestedByActorId: actorId } });
        await db.insert(agentWakeupRequests).values({ id: receipt, companyId, agentId, runId, status: "coalesced", source: "assignment",
          requestedByActorType: actor, requestedByActorId: actorId, payload: { issueId } });
      }
    }
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, status: "running",
      source: source === "automation" ? "automation" : "assignment", requestedByActorType: actor,
      requestedByActorId: source === "automation" ? null : actorId, payload: { issueId } });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "phase6-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "phase6-v1", objective: "Review", criteria: [{ id: "objective", requirement: "Review" }] },
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, responsibleUserId: userId,
      wakeupRequestId: wakeId, status: "running", runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: runId,
      ...(cut && { driverKind: "pi_rpc" }),
      runnerInstanceId: contractId, completionContractId: contractId, completionContractSha256: contractId, startedAt: now,
      contextSnapshot: { issueId, ...(source === "automation" ? {} : { source: "chat:github", chatConversationId: conversationId, wakeCommentId: commentId }) },
    });
    if (bot) await initializeRunIdentity(db, { companyId, runId, issueId, responsibleUserId: userId,
      messageIds: [commentId], cause: "issue_commented" });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    if (source !== "retry") await expect(readChatControlRecoveryStop(db, { companyId, issueId, agentId, sourceRunId: runId }))
      .resolves.toMatchObject({ kind: "clear" });
    const port = new PaperclipControlPlanePort(db, { companyId, issueId, agentId, runId, sessionId: runId,
      completionContractId: contractId, completionContractSha256: contractId, sourceInstanceId: contractId, controlPlaneSourceInstanceId: randomUUID() });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: { companyId, issueId, agentId, runId, sessionId: runId }, sourceInstanceId: contractId });
    await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, callerResultId: randomUUID(),
      terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, turnTerminalState: end === "failed" ? "failed" : cut ? "cancelled" : "interrupted",
        runTerminalState: end === "failed" ? "failed" : "cancelled" } });
    if (end !== "failed" && end !== "detached") {
      const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const resultJson = cancellationResultJson(current!, "cancelled", end === "stop"
        ? { cancelledByActorType: "user", cancelledByUserId: userId }
        : end === "personStop" ? { personStop: { requestedAt: now.toISOString(), userId } } : {}, "cancelled");
      expect(resultJson?.cancellation).toMatchObject(end === "stop" ? { source: "operator", expected: true }
        : { source: "unknown", expected: false, initiator: { type: "system" } });
      if (end === "requested") resultJson!.cancellation = { ...resultJson!.cancellation as object, expected: true };
      await db.update(heartbeatRuns).set({ resultJson, errorCode: "cancelled" }).where(eq(heartbeatRuns.id, runId));
    }
    if (end === "partial checkpoint") await db.update(heartbeatRuns).set({ runnerProfileJson: sql`
      coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) || ${JSON.stringify({ sessionCheckpoint: {
        identity: { companyId, issueId, agentId, runId, sessionId: runId }, sessionId: randomUUID(), driverKind: "pi_rpc",
      } })}::jsonb` }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    await db.insert(workspaceOperations).values({ companyId, heartbeatRunId: runId, issueId, phase: "workspace_finalize", status: "succeeded" });
    if (end === "failed") {
      // Live heartbeat dispatches the status retry immediately after finalization.
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    } else {
      const errors: unknown[] = [];
      const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
      try {
        await heartbeat.registerNativeResultCommitWork(coordinator, () => true).ready;
      } finally {
        await coordinator.stop();
      }
      expect(errors).toEqual([]);
    }
    const [final] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(final).toMatchObject({ phase: "committed" });
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.id, final!.decisionId!));
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    if (end !== "failed") expect(task?.checkoutRunId).toBeNull();
    await expect(db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.wakeupRequestId, wakeId)))
      .resolves.toEqual([{ id: runId }]);
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const cards = (await attentionService(db).list(companyId, { userId })).items.filter(item => item.sourceKind === "recovery_action");
    const successors = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
    return { companyId, agentId, issueId, runId, wakeId, commentId, decision, task, holds, cards, successors };
  }

  afterEach(() => { vi.unstubAllEnvs(); });
  it("a stored Pi checkpoint missing its provider id is held rather than treated as absent", async () => {
    vi.stubEnv("PAPERCLIP_PI_CUT_CONTINUATION", "on");
    const f = await complete("automation", "partial checkpoint");
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const successors = await db.select({ fresh: sql`${heartbeatRuns.contextSnapshot}->'forceFreshSession'` }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.retryOfRunId, f.runId)));
    expect.soft(successors).toEqual([]);
    expect(f.holds).toMatchObject([{ ownerType: "board" }]);
    expect(f.cards).toHaveLength(1);
  });

  it.each(["detached", "no checkpoint"] as const)("a finalizer with no saved Pi checkpoint: %s", async end => {
    vi.stubEnv("PAPERCLIP_PI_CUT_CONTINUATION", "on");
    const f = await complete("automation", end);
    expect(f.decision?.reasonCode).toBe("cancellation_run_only");
    const [source] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.runId)));
    expect(source?.status).toBe("cancelled");
    await settleUnrecoverableExecutions(db, new Date());
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    const successors = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.retryOfRunId, f.runId)));
    if (end === "detached") {
      expect(source?.resultJson?.cancellation).toBeUndefined();
      expect(source?.errorCode).toBeNull();
      expect(f.holds).toMatchObject([{ ownerType: "board" }]);
      expect(successors).toEqual([]);
    } else {
      expect(f.holds).toMatchObject([{ ownerType: "system" }]);
      expect(successors).toMatchObject([{ status: "queued", contextSnapshot: { forceFreshSession: true,
        crashStatusVersion: f.task!.statusVersion, piCutDecisionId: f.decision!.id } }]);
    }
  });

  it.each(["review", "automation"] as const)("continues an unexpected cancellation from %s", async source => {
    const f = await complete(source);
    expect(f.decision?.reasonCode).toBe("cancellation_run_only");
    expect.soft(f.holds.map(row => [row.kind, row.ownerType])).toEqual([]);
    expect.soft(f.cards).toHaveLength(0);
    expect.soft(f.task?.status).toBe("in_progress");
    expect(f.successors).toMatchObject([{ status: "queued", contextSnapshot: { retryOfRunId: f.runId } }]);
    const [successor] = f.successors;
    expect(successor!.wakeupRequestId).not.toBe(f.wakeId);
    expect(successor!.contextSnapshot).not.toHaveProperty("wakeCommentId");
    await expect(readChatControlRecoveryStop(db, { companyId: f.companyId, issueId: f.issueId,
      agentId: f.agentId, sourceRunId: successor!.id })).resolves.toMatchObject({ kind: "clear" });
  });

  it.each([true, false])("binds the successor's GitHub read to its retry lineage (linked: %s)", async linked => {
    const bot = await reviewBotFixture();
    const f = await complete("review", "cancelled", bot);
    expect(f.successors).toHaveLength(1);
    const [queued] = f.successors;
    // Start the actual queued successor. For the control remove both stored retry references
    // before dispatch; the same task and agent alone must not confer review authority.
    const snapshot = { ...queued!.contextSnapshot };
    if (!linked) delete snapshot.retryOfRunId;
    await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(),
      ...(!linked && { retryOfRunId: null, contextSnapshot: snapshot }) }).where(eq(heartbeatRuns.id, queued!.id));
    const session = { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: queued!.id };
    await initializeRunIdentity(db, { ...session, responsibleUserId: queued!.responsibleUserId, cause: "issue_continuation" });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, session.runId));
    const message = await chatRunSourceMessageId(db, run!, { provider: "github" });
    const head = "b".repeat(40);
    bot.setSupplementalProviderFetch(async input => String(input).endsWith("/repos/paperclipai/paperclip/pulls/5")
      ? Response.json({ number: 5, state: "open", head: { sha: head } }) : undefined);
    const read = () => githubChatReviewService(db, bot.providerFetch).execute(session, "read_pull_request", { section: "metadata" });
    if (linked) {
      expect.soft(message).toBe(f.commentId);
      await expect(read()).resolves.toMatchObject({ pull: { number: 5, head: { sha: head } } });
    } else {
      expect(message).toBeNull();
      await expect(read()).rejects.toMatchObject({ status: 403, message: expect.stringContaining("no active GitHub bot capability") });
    }
  });

  it("does not undo a person's Stop", async () => {
    const f = await complete("review", "stop");
    expect(f.successors).toHaveLength(0);
    expect(f.holds).toHaveLength(0);
    expect(f.cards).toHaveLength(0);
  });

  it.each(["personStop", "requested"] as const)("never continues with a recorded %s", async end => {
    expect((await complete("review", end)).successors).toHaveLength(0);
  });

  it.each(["message", "unlinked", "mixed", "retry"] as const)("keeps explicit chat recovery for %s", async source => {
    const f = await complete(source);
    expect(f.successors).toHaveLength(0);
    expect(f.holds).toMatchObject([{ kind: "stranded_assigned_issue", ownerType: "board" }]);
  });

  it("retains the failed-turn retry for a genuine failure", async () => {
    const f = await complete("review", "failed");
    expect(f.decision?.decisionJson.effects).toContainEqual(expect.objectContaining({ kind: "schedule_retry" }));
    expect(f.successors).toMatchObject([{ contextSnapshot: { nativeStatusRetry: { sourceRunId: f.runId } } }]);
    expect(f.holds).toHaveLength(0);
  });
});
