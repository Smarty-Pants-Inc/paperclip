import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueQuestionResponseDeliveries,
  issueThreadInteractions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { steerCommittedQueuedComment } from "../modules/wake-queue/index.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person answers a question card while the chat's NEXT turn is already live. The answer is saved as a deferred wake of that chat; it must be steered into the live turn, like a message, instead
// of waiting for the turn to end and running as its own turn. Under cross-process work (the split controller, the primary deployment) the automatic worker used to refuse every answer.
// With no live provider session in a database, an attempt that reaches the send ends in steering_temporarily_unavailable ("not attached"), which is how the tests see the answer WAS tried.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a card answer saved while the chat's turn is live", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-steer-card-answer-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", sourceRunId = randomUUID(), runId = randomUUID();
    const sessionId = randomUUID(), instanceId = randomUUID(), interactionId = randomUUID(), questionCommentId = randomUUID();
    const t0 = new Date(Date.now() - 900_000);
    const at = (seconds: number) => new Date(t0.getTime() + seconds * 1000);
    await db.insert(companies).values({ id: companyId, name: "Answer", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    // The turn that asked the question has ended; its comment carries the card.
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issue!.id,
      invocationSource: "on_demand", createdAt: at(0), startedAt: at(0), finishedAt: at(60), contextSnapshot: { issueId: issue!.id, taskId: issue!.id } });
    await db.insert(issueComments).values({ id: questionCommentId, companyId, issueId: issue!.id, authorType: "agent", authorAgentId: agentId, createdByRunId: sourceRunId,
      body: "Which one?", createdAt: at(50) });
    const [interaction] = await db.insert(issueThreadInteractions).values({ id: interactionId, companyId, issueId: issue!.id, kind: "ask_user_questions", status: "answered",
      continuationPolicy: "wake_assignee", sourceCommentId: questionCommentId, sourceRunId, createdByAgentId: agentId, resolvedByUserId: userId, resolvedAt: at(400),
      payload: { version: 1, questions: [{ id: "q1", prompt: "Which one?", selectionMode: "single", required: true, options: [{ id: "a", label: "A" }, { id: "b", label: "B" }] }] },
      result: { version: 1, answers: [{ questionId: "q1", optionIds: ["a"] }] }, createdAt: at(50), updatedAt: at(400) } as never).returning();
    // The next turn: live since before the answer was given.
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issue!.id, invocationSource: "on_demand",
      createdAt: at(300), startedAt: at(300), runnerInstanceId: instanceId, nativeSessionId: sessionId,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "executing",
      controllerBootId: currentControllerBootId(), controllerGeneration: 0, leaseExpiresAt: new Date(Date.now() + 600_000) });
    const run = { runId, companyId, agentId, instanceId, sessionId };
    const prp = (extra: Record<string, unknown>) => ({ prpEvent: { sourceKind: "runner", runId, normalizedSessionId: sessionId, turnId: "turn-1", ...extra } });
    await db.insert(heartbeatRunEvents).values({ ...run, seq: 1, eventType: "turn.submitted", sourceEventId: `${runId}:1`, sourceSeq: 1, sourceInstanceId: instanceId, createdAt: at(301),
      payload: prp({ payload: { text: "the opening" } }) } as never);
    await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 2, eventType: "turn.started", createdAt: at(302), payload: { prpEvent: { turnId: "turn-1" } } });
    const wakeId = randomUUID();
    await db.insert(issueQuestionResponseDeliveries).values({ companyId, issueId: issue!.id, interactionId, sourceRunId, correlationId: `question-response:${interactionId}`,
      payloadSha256: "x", status: "fallback_queued", deliveryMode: "wake_fallback" });
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(401), idempotencyKey: `question-response:${interactionId}`,
      payload: { issueId: issue!.id, interactionId, interactionKind: "ask_user_questions", interactionStatus: "answered", sourceCommentId: questionCommentId, sourceRunId,
        wakeCommentId: questionCommentId, wakeCommentIds: [questionCommentId], mutation: "interaction",
        _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, interactionId, interactionKind: "ask_user_questions", interactionStatus: "answered", mutation: "interaction",
          sourceCommentId: questionCommentId, sourceRunId, wakeCommentId: questionCommentId, wakeCommentIds: [questionCommentId], wakeReason: "issue_commented",
          source: "issue.interaction.respond" } } });
    return { scope: { companyId, issueId: issue!.id, agentId }, interactionId, wakeId, runId, issueId: issue!.id, interaction: interaction! };
  }

  const withFlag = async (flag: "true" | "false", run: () => Promise<void>) => {
    const before = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = flag;
    try { await run(); } finally { if (before === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK; else process.env.PAPERCLIP_CROSS_PROCESS_WORK = before; }
  };

  it.each([["cross-process work ON", "true"], ["cross-process work OFF", "false"]] as const)("the automatic worker picks the answer as the head, %s", async (_name, flag) => {
    await withFlag(flag, async () => {
      const f = await seed();
      const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
      const head = await findAutomaticSteeringHead(db, issue!, run! as never, true, "automatic");
      expect(head).toMatchObject({ queueId: f.wakeId, commentId: f.interactionId, answeredByUserId: "local-board" });
    });
  }, 60_000);

  it("the drain sends the answer into the live turn under cross-process work (it reaches the send)", async () => {
    await withFlag("true", async () => {
      const f = await seed();
      const refused = new Set<string>();
      const outcome = await steerCommittedQueuedComment(db, { ...f.scope, refused }).then(value => value === undefined ? "none" : value === "refused" ? "refused" : "sent",
        (error: { code?: string }) => `threw:${error.code ?? String(error)}`);
      expect(refused.has(f.interactionId), `outcome ${outcome}`).toBe(true);
    });
  }, 60_000);
});
