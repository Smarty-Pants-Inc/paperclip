import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issueThreadInteractions, issues,
} from "@paperclipai/db";
import { issueRoutes } from "../../routes/issues.js";
import { createReleaseIssueExecution } from "../../modules/wake-queue/application/use-cases.js";
import { createPostgresWakeQueueAdapter } from "../../modules/wake-queue/adapters/postgres.js";
import { nativeFinalReplyKey } from "../heartbeat-run-summary.js";
import { INTERACTION_RESPONSE_READ_EVENT } from "../queued-interaction-response.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "../../__tests__/helpers/route-test-harness.js";

// The prose setting lets a chat run post a final reply beside its own card. A final
// written before the card's answer was read must not use up the answer's only wake
// when it is saved after the read: only a final written after the read is a reply.
describeEmbeddedPostgres("prose beside a card: an older final saved after the read", () => {
  const ctx = useEmbeddedPostgres("paperclip-prose-late-final-");
  afterEach(() => { vi.unstubAllEnvs(); });

  it("an older final saved after the answer is read leaves the answer wake queued", async () => {
    vi.stubEnv("PAPERCLIP_CHAT_PROSE_BESIDE_CARD", "1");
    const { companyId, userId } = await seedCompanyWithBoardAccess(ctx.db, "Late final");
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await ctx.db.insert(agents).values({ id: agentId, companyId, name: "Chat runner", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).returning();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId, conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" });

    const now = Date.now();
    const startedAt = new Date(now - 60_000);
    const runnerInstanceId = randomUUID(), sessionId = randomUUID(), turnId = randomUUID();
    const steerId = randomUUID(), finalItemId = `${turnId}:m1:b1`;
    const olderFinalAt = new Date(startedAt.getTime() + 500);
    const steerAt = new Date(startedAt.getTime() + 1_000);
    const steerEnteredAt = new Date(startedAt.getTime() + 1_500);
    const ackAt = new Date(startedAt.getTime() + 2_000).toISOString();
    const resolvedAt = new Date(now - 5_000);
    const olderFinalText = "I checked both projects. The billing one owns this.";

    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId, invocationSource: "on_demand",
      startedAt, runtimeModeResolvedAt: startedAt, responsibleUserId: userId, nextEventSeq: 3,
      contextSnapshot: { issueId, taskId: issueId, conversationSessionGeneration: 1 },
      resultJson: { queuedSteeringAcknowledgements: { [steerId]: { status: "acknowledged", turnId, afterEventSeq: 1, acknowledgedAt: ackAt } } } });
    await ctx.db.update(issues).set({ executionRunId: runId, executionLockedAt: startedAt }).where(eq(issues.id, issueId));

    // The person's message steered into the live turn; its own wake was cancelled by the acknowledgement.
    await ctx.db.insert(issueComments).values({ id: steerId, companyId, issueId, authorUserId: userId, authorType: "user",
      body: "Also check the other project.", createdAt: steerAt, updatedAt: steerAt });
    await ctx.db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "cancelled", requestedByActorType: "user", requestedByActorId: userId,
      requestedAt: steerAt, idempotencyKey: `conversation-comment:${steerId}`,
      payload: { issueId, commentId: steerId, _paperclipWakeContext: { issueId, taskId: issueId, source: "issue.comment",
        wakeReason: "issue_commented", commentId: steerId, wakeCommentId: steerId, wakeCommentIds: [steerId] } } });
    const event = (seq: number, eventType: string, itemId: string, payload: Record<string, unknown>, createdAt: Date) => {
      const sourceEventId = `${runId}:${seq}`;
      return { companyId, runId, agentId, seq, eventType, stream: "system", level: "info", sourceEventId,
        sourceSeq: seq, sourceInstanceId: runnerInstanceId, protocolSchemaVersion: 1, createdAt,
        payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType, sourceKind: "runner",
          sourceEventId, runId, normalizedSessionId: sessionId, turnId, itemId,
          payload: { ...payload, item: { id: itemId, type: payload.kind, status: eventType === "item.started" ? "started" : "completed" } } } } };
    };
    await ctx.db.insert(heartbeatRunEvents).values([
      // The agent's final was written before the person's steered message entered the turn.
      event(1, "item.completed", finalItemId, { kind: "agentMessage", channel: "final", providerPhase: "final_answer",
        text: olderFinalText, answers: [] }, olderFinalAt) as never,
      // The provider received the steered message into the same turn.
      event(2, "item.started", `${turnId}:input:${steerId}`, { kind: "userMessage", text: "Also check the other project." }, steerEnteredAt) as never,
    ]);

    // The agent asks a question card; the person answers it, creating the answer's only wake.
    const steerCommentId = steerId;
    const [card] = await ctx.db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions",
      sourceRunId: runId, status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: agentId,
      resolvedByUserId: userId, resolvedAt, sourceCommentId: steerCommentId,
      payload: { version: 1, questions: [{ id: "project", prompt: "Which project owns it?", selectionMode: "single", required: true,
        options: [{ id: "billing", label: "Billing" }] }] },
      result: { version: 1, answers: [{ questionId: "project", optionIds: ["billing"] }] } }).returning();
    const interactionContext = { issueId, taskId: issueId, interactionId: card!.id, interactionKind: card!.kind,
      interactionStatus: card!.status, mutation: "interaction", sourceCommentId: steerCommentId, sourceRunId: runId,
      wakeCommentId: steerCommentId, wakeCommentIds: [steerCommentId], source: "issue.interaction.respond", wakeReason: "issue_commented" };
    const [answerWake] = await ctx.db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation",
      triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: userId, requestedAt: resolvedAt,
      idempotencyKey: `question-response:${card!.id}`,
      payload: { issueId, taskId: issueId, interactionId: card!.id, interactionKind: card!.kind, interactionStatus: card!.status,
        mutation: "interaction", sourceCommentId: steerCommentId, sourceRunId: runId, wakeCommentId: steerCommentId,
        wakeCommentIds: [steerCommentId], externalChatContinuation: false, _paperclipWakeContext: interactionContext } }).returning();

    // The agent reads the card's answer through the real interactions GET while the run is live.
    const agentActor = { type: "agent", source: "agent_jwt", agentId, companyId, runId };
    await request(routeApp(ctx.db, agentActor as never, issueRoutes)).get(`/api/issues/${issueId}/interactions`).expect(200);
    const readReceipt = async () => (await ctx.db.select().from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
      eq(heartbeatRunEvents.eventType, INTERACTION_RESPONSE_READ_EVENT)))).find(row =>
        (row.payload as { interactionId?: string }).interactionId === card!.id);
    await expect.poll(async () => Boolean(await readReceipt()), { timeout: 10_000 }).toBe(true);
    const readAt = (await readReceipt())!.createdAt;

    // THEN the older final is saved as the run's ordinary final reply, after the read.
    const savedAt = new Date(readAt.getTime() + 10);
    await ctx.db.insert(issueComments).values({ companyId, issueId, authorAgentId: agentId, authorType: "agent",
      createdByRunId: runId, body: olderFinalText, clientRequestId: nativeFinalReplyKey(runId, finalItemId),
      createdAt: savedAt, updatedAt: savedAt });
    const finishedAt = new Date(readAt.getTime() + 20);
    await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt, updatedAt: finishedAt })
      .where(eq(heartbeatRuns.id, runId));

    const release = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(ctx.db, {
        resolveResponsibleUserId: async () => userId,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      }),
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} } as never,
    });
    const result = await release({ companyId, runId, now: new Date(readAt.getTime() + 30) });

    const [savedWake] = await ctx.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, answerWake!.id));
    const owners = await ctx.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.wakeupRequestId, answerWake!.id));
    const waiting = (await ctx.db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status, payload: agentWakeupRequests.payload })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)))
      .filter(row => (row.status === "queued" || row.status === "deferred_issue_execution")
        && (row.payload as { issueId?: string }).issueId === issueId);
    expect({
      outcome: result.outcome.kind,
      wakeStatus: savedWake?.status,
      wakeError: savedWake?.error ?? null,
      ownerCount: owners.length,
      ownerMatches: savedWake?.runId === owners[0]?.id,
      waitingWakeIds: waiting.map(row => row.id),
    }).toEqual({
      outcome: "promoted",
      wakeStatus: "queued",
      wakeError: null,
      ownerCount: 1,
      ownerMatches: true,
      waitingWakeIds: [answerWake!.id],
    });
  }, 60_000);
});
