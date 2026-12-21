import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { readSteeredChatReplies } from "../services/native-runtime/native-steered-chat-replies.js";
import { unansweredHandedInputs } from "../services/conversation-owed-input.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// ALPHA opens the first turn; KIWI and MANGO were each steered with the note that asks for a
// combined answer (their ACKs carry combinedOpeningId ALPHA). Pi writes two finals: one after KIWI entered (answers [KIWI]),
// one after MANGO entered (answers [MANGO]). The finalizer's own reader turns them into continuous replies.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("two steered messages answered by two finals in the first turn", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-two-finals-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  it("credits the opening to the first reply that names a steer asking for the combined answer", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID(), sessionId = randomUUID();
    const t0 = new Date(Date.now() - 300_000), at = (ms: number) => new Date(t0.getTime() + ms);
    await db.insert(companies).values({ id: companyId, name: "Steer", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    const alphaId = randomUUID(), kiwiId = randomUUID(), mangoId = randomUUID();
    for (const [id, body, ms] of [[alphaId, "reply with ALPHA", -200], [kiwiId, "reply with KIWI", 2_000], [mangoId, "reply with MANGO", 3_000]] as const)
      await db.insert(issueComments).values({ id, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body, createdAt: at(ms) });
    const contextSnapshot = { issueId: issue!.id, taskId: issue!.id, wakeCommentId: alphaId, wakeCommentIds: [alphaId], conversationSessionGeneration: 0 };
    const acks = { [kiwiId]: { status: "acknowledged", turnId: "turn-1", afterEventSeq: 2, acknowledgedAt: at(2_100).toISOString(), combinedOpeningId: alphaId },
      [mangoId]: { status: "acknowledged", turnId: "turn-1", afterEventSeq: 5, acknowledgedAt: at(3_100).toISOString(), combinedOpeningId: alphaId } };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issue!.id,
      nativeSessionId: sessionId, invocationSource: "on_demand", createdAt: t0, startedAt: t0, contextSnapshot,
      resultJson: { queuedSteeringAcknowledgements: acks } });
    const prp = (seq: number, eventType: string, itemId: string | null, payload: Record<string, unknown>) => ({
      schema: "paperclip.prp.event.v2", schemaVersion: 2, sourceEventId: `${runId}:${seq}`, sourceKind: "runner", runId,
      normalizedSessionId: sessionId, turnId: "turn-1", eventType, ...(itemId ? { itemId } : {}),
      payload: { ...payload, ...(itemId ? { item: { id: itemId } } : {}) } });
    const row = (seq: number, eventType: string, itemId: string | null, payload: Record<string, unknown>) => ({
      companyId, runId, agentId, seq, eventType, sourceEventId: `${runId}:${seq}`, protocolSchemaVersion: 2,
      payload: { prpEvent: prp(seq, eventType, itemId, payload) } });
    const rows = [
      row(1, "turn.started", null, {}),
      row(2, "item.completed", "turn-1:input:opening", { kind: "userMessage" }),
      row(3, "item.completed", `turn-1:input:${kiwiId}`, { kind: "userMessage" }),
      row(4, "item.completed", "turn-1:m2:b0", { kind: "agentMessage", channel: "final", text: "ALPHA and KIWI", answers: [kiwiId] }),
      row(6, "item.completed", `turn-1:input:${mangoId}`, { kind: "userMessage" }),
      row(7, "item.completed", "turn-1:m3:b0", { kind: "agentMessage", channel: "final", text: "MANGO", answers: [mangoId] }),
    ];
    await db.insert(heartbeatRunEvents).values(rows);
    const finals = rows.filter(r => (r.payload.prpEvent.payload as { kind?: string }).kind === "agentMessage")
      .map(r => ({ seq: r.seq, sourceEventId: r.sourceEventId, protocolSchemaVersion: 2, payload: r.payload }));
    const replies = await readSteeredChatReplies(db, { companyId, issueId: issue!.id, agentId, userId, boundaryId: null, runId, sessionId,
      turnId: "turn-1", contextSnapshot, resultJson: { queuedSteeringAcknowledgements: acks }, terminalSourceEventId: `${runId}:7`,
      finals: finals as never, proposedItemIds: new Set(),
      responseInput: { resultJson: {}, nativeFinalAnswer: true, nativeConversationFinalResponse: true, conversationTurnFinished: true, runComments: [] } as never });
    const name = (id: string) => id === alphaId ? "ALPHA" : id === kiwiId ? "KIWI" : id === mangoId ? "MANGO" : id;
    const continuousReplies: Record<string, unknown> = {};
    for (const [index, reply] of (replies ?? []).entries()) {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "agent", authorAgentId: agentId,
        createdByRunId: runId, body: reply.text, clientRequestId: reply.key, createdAt: at(10_000 + index) }).returning();
      continuousReplies[reply.key] = { commentId: comment!.id, questionCommentIds: reply.questionCommentIds, sourceEventId: reply.sourceEventId };
    }
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: at(11_000), resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies })}::jsonb` })
      .where(eq(heartbeatRuns.id, runId));
    const owed = (await unansweredHandedInputs(db, companyId, issue!.id, [alphaId, kiwiId, mangoId])).map(name);
    expect({ replies: (replies ?? []).map(reply => reply.questionCommentIds.map(name)), owed })
      .toEqual({ replies: [["ALPHA", "KIWI"], ["MANGO"]], owed: [] });
  }, 120_000);
});
