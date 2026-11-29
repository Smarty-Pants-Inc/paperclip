import { randomUUID } from "node:crypto";
import { and, asc, eq, inArray } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  chatCompletionDeliveries, chatTaskHandoffs, issueThreadInteractions, issueQuestionResponseDeliveries, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createFullDatabaseResponseCapture, installDatabaseResponseCapture } from "../../__tests__/helpers/full-database-response-capture.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { publishContinuousNativeReply, recoverContinuousNativeReplies } from "./native-continuous-reply.js";
import { activityService } from "../activity.js";

const external = resolveExternalTestDatabaseUrl("PAPERCLIP_NATIVE_CONTINUOUS_REPLY_TEST_DATABASE_URL");
const support = external ? { supported: true } : await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("continuous native reply recovery projection", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    if (!external) temporary = await startEmbeddedPostgresTestDatabase("native-continuous-reply-");
    db = createDb(external ?? temporary!.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  // catch: BUGS-28 — a completion delivery was saved as a question comment (404 forever).
  it.each(["explicit", "acknowledged", "opening"])("keeps completion/interaction/unresolved inputs out of question comments (%s)", async mode => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), taskId = randomUUID();
    const runId = randomUUID(), sessionId = randomUUID(), commentId = randomUUID(), deliveryId = randomUUID();
    const interactionId = randomUUID(), responseId = randomUUID(), foreignCommentId = randomUUID(), unknownId = randomUUID();
    const otherCompanyId = randomUUID(), otherIssueId = randomUUID(), otherCompanyCommentId = randomUUID();
    await db.insert(companies).values([{ id: companyId, name: "BUGS-28", issuePrefix: companyId.slice(0, 8) },
      { id: otherCompanyId, name: "Other company", issuePrefix: otherCompanyId.slice(0, 8) }]);
    await db.insert(issues).values({ id: otherIssueId, companyId: otherCompanyId, title: "Private task" });
    await db.insert(issueComments).values({ id: otherCompanyCommentId, companyId: otherCompanyId, issueId: otherIssueId, body: "Private message" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } });
    await db.insert(issues).values([{ id: issueId, companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId },
      { id: taskId, companyId, title: "Completed child", status: "done", assigneeAgentId: agentId }]);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      nativeSessionId: sessionId, status: "succeeded", runtimeMode: "native", contextSnapshot: mode === "opening"
        ? { wakeCommentIds: [commentId], firstTurnQueuedInput: { schema: "paperclip.first-turn-queued-input.v1", runId,
          claimedAt: new Date().toISOString(), wakeupRequestIds: [],
          commentIds: [commentId, deliveryId, foreignCommentId, otherCompanyCommentId, unknownId], interactionIds: [interactionId, responseId] } } : {} });
    await db.insert(issueComments).values([{ id: commentId, companyId, issueId, body: "Person's message", authorType: "user" },
      { id: foreignCommentId, companyId, issueId: taskId, body: "Other task — never a chat question", authorType: "user" }]);
    await db.insert(chatTaskHandoffs).values({ companyId, taskId, conversationId: issueId, agentId, sessionGeneration: 0 });
    await db.insert(chatCompletionDeliveries).values({ id: deliveryId, companyId, taskId, statusVersion: 1,
      targetRunId: runId, status: "queued" });
    await db.insert(issueThreadInteractions).values({ id: interactionId, companyId, issueId, kind: "ask_user_questions",
      status: "answered", createdByAgentId: agentId,
      payload: { version: 1, questions: [{ id: "scope", prompt: "Use this scope?", selectionMode: "single", required: true,
        options: [{ id: "yes", label: "Yes" }] }] }, result: { version: 1, answers: [{ questionId: "scope", optionIds: ["yes"] }] } });
    await db.insert(issueQuestionResponseDeliveries).values({ id: responseId, companyId, issueId, interactionId,
      targetRunId: runId, correlationId: randomUUID(), payloadSha256: "a".repeat(64) });
    const ids = [commentId, deliveryId, interactionId, responseId, foreignCommentId, otherCompanyCommentId, unknownId, "opaque-not-a-uuid"];
    const oldReply = { questionCommentIds: [randomUUID()], commentId: foreignCommentId, normalizedText: "Old row remains intact" };
    const acknowledgements = Object.fromEntries(ids.map(id => [id, { status: "acknowledged", turnId: "held-turn",
      afterEventSeq: 1, acknowledgedAt: "2026-11-29T00:58:49Z" }]));
    await db.update(heartbeatRuns).set({ resultJson: { ...(mode !== "opening" ? { continuousReplies: { old: oldReply } } : {}),
      queuedSteeringAcknowledgements: acknowledgements } }).where(eq(heartbeatRuns.id, runId));
    const event = { eventType: "item.completed" as const, runId, normalizedSessionId: sessionId,
      itemId: "completion-report", sourceEventId: "completion-report-event", turnId: "held-turn",
      payload: { kind: "agentMessage", channel: "final", text: "The child finished; your message is also answered.",
        ...(mode === "explicit" ? { answers: ids } : {}) } };
    if (mode === "opening") {
      const [sealed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const firstTurn = sealed.contextSnapshot!.firstTurnQueuedInput as Record<string, unknown>;
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...sealed.contextSnapshot,
        firstTurnQueuedInput: { ...firstTurn, claimedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, runId));
    }
    await db.insert(heartbeatRunEvents).values([
      { companyId, agentId, runId, seq: 1, eventType: "turn.accepted" },
      { companyId, agentId, runId, seq: 2, eventType: "item.completed", payload: { prpEvent: event } },
    ]);
    const before = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq));
    const messagesBefore = await db.select().from(issueComments).where(inArray(issueComments.id,
      [commentId, foreignCommentId, otherCompanyCommentId])).orderBy(asc(issueComments.id));
    const publication = { db, cursor: 2, recoverTerminal: true, execution: { binding: { companyId, issueId, runId, agentId },
      provider: { kind: "pi_rpc" as const } }, event };
    await publishContinuousNativeReply(publication);
    await publishContinuousNativeReply(publication);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const reply = (run.resultJson!.continuousReplies as Record<string, Record<string, unknown>>)[event.itemId];
    console.info("b28-typed-reply", JSON.stringify({ mode, runId, deliveryId, commentId, reply }));
    expect(reply.questionCommentIds).toEqual([commentId]);
    expect(reply.completionDeliveryIds).toEqual([deliveryId]);
    expect(reply.interactionIds).toEqual([interactionId]);
    expect(reply.interactionDeliveryIds).toEqual([responseId]);
    expect(reply.unresolvedInputIds).toEqual(expect.arrayContaining([foreignCommentId, otherCompanyCommentId, unknownId, "opaque-not-a-uuid"]));
    expect(reply.unresolvedInputIds).toHaveLength(4);
    if (mode !== "opening") expect((run.resultJson!.continuousReplies as Record<string, unknown>).old).toEqual(oldReply);
    expect(run.resultJson!.queuedSteeringAcknowledgements).toEqual(acknowledgements);
    expect(await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq))).toEqual(before);
    expect(await db.select().from(issueComments).where(inArray(issueComments.id,
      [commentId, foreignCommentId, otherCompanyCommentId])).orderBy(asc(issueComments.id))).toEqual(messagesBefore);
    expect(await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.createdByRunId, runId)))
      .toEqual([{ body: event.payload.text }]);
    const [delivery] = await db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, deliveryId));
    // Preserve the existing completion owner's rule: only frozen completion
    // input or explicit delivery-id answers settle its outbox, not a generic ACK.
    expect(delivery).toMatchObject(mode === "explicit"
      ? { status: "delivered", responseCommentId: reply.commentId }
      : { status: "queued", responseCommentId: null });
    const [projected] = await activityService(db).runsForIssue(companyId, issueId, null, undefined, [runId], { skipLivenessBackfill: true });
    const projectedResult = projected.resultJson as Record<string, unknown>;
    expect(projectedResult.queuedSteeringAcknowledgements).toEqual({ [commentId]: acknowledgements[commentId] });
    expect(projectedResult.queuedCompletionAcknowledgements).toEqual({ [deliveryId]: acknowledgements[deliveryId] });
    expect(projectedResult.queuedInteractionAcknowledgements).toEqual({ [interactionId]: acknowledgements[interactionId] });
    expect(projectedResult.queuedInteractionDeliveryAcknowledgements).toEqual({ [responseId]: acknowledgements[responseId] });
    expect(projectedResult.queuedUnresolvedAcknowledgements).toEqual(Object.fromEntries(
      [foreignCommentId, otherCompanyCommentId, unknownId, "opaque-not-a-uuid"].map(id => [id, acknowledgements[id]])));
    const [afterProjection] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(afterProjection.resultJson).toEqual(run.resultJson); // Read-only; no old row repair.
    if (mode === "opening") {
      expect(projected.firstTurnCommentIds).toEqual([commentId]);
      expect(projected.firstTurnCompletionDeliveryIds).toEqual([deliveryId]);
      expect(projected.firstTurnInteractionIds).toEqual([interactionId]);
      expect(projected.firstTurnInteractionDeliveryIds).toEqual([responseId]);
      expect(projected.firstTurnUnresolvedInputIds).toEqual([foreignCommentId, otherCompanyCommentId, unknownId]);
    }
    // A second same-turn final which names the same inputs is a reference,
    // not a second message or a second consumption of any kind of input.
    await publishContinuousNativeReply({ ...publication, cursor: 3, event: { ...event, itemId: "same-report" } });
    expect(await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.createdByRunId, runId))).toHaveLength(1);
  });

  it("reads only final message items among many completed tool items and preserves ordered idempotent publication", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), sessionId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Reply projection", issuePrefix: "RP" });
    // Unset continuity is continuous for Pi, just like an explicit setting.
    await db.insert(agents).values({ id: agentId, companyId, name: "Pi", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Recover replies", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId,
      nativeSessionId: sessionId, status: "succeeded", runtimeMode: "native", contextSnapshot: {} });
    const bulk = "unread-tool-payload🙂".repeat(10_000);
    const completed = (seq: number, kind: string, channel: string, text: string) => ({ companyId, agentId, runId, seq,
      eventType: "item.completed", payload: { ignoredEnvelope: bulk, prpEvent: { runId, normalizedSessionId: sessionId,
        itemId: `item-${seq}`, sourceEventId: `source-${seq}`, turnId: "turn", ignoredEvent: bulk,
        payload: { kind, channel, text, answers: [], ignoredPayload: bulk } } } });
    await db.insert(heartbeatRunEvents).values([
      ...Array.from({ length: 64 }, (_, i) => completed(i + 1, "toolCall", "final", bulk)),
      completed(65, "agentMessage", "analysis", bulk),
      completed(66, "agentMessage", "unknown", bulk),
      completed(67, "agentMessage", "final", "First recovered reply."),
      completed(68, "assistant_message", "final", "Second recovered reply."),
    ]);
    const before = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq));
    const evidence: Array<Record<string, unknown>> = [];
    const now = Date.now();
    const capture = createFullDatabaseResponseCapture({ start: now - 100, end: now + 59_000 }, event => evidence.push(event));
    installDatabaseResponseCapture(db, { heartbeatRunEvents, heartbeatRuns }, capture);
    try {
      await recoverContinuousNativeReplies(db, { id: runId, companyId });
      await recoverContinuousNativeReplies(db, { id: runId, companyId });
    } finally { capture.flush(); }
    const reads = evidence.filter(event => event.event === "paperclip.test_db_response_capture.entry.v1" &&
      event.operation === "select" && event.table === "heartbeat_run_events");
    const rows = reads.reduce((sum, event) => sum + Number(event.rows), 0);
    const bytes = reads.reduce((sum, event) => sum + Number(event.responseValueBytes), 0);
    console.info("continuous-reply-projection", JSON.stringify({ seededRows: before.length,
      seededPayloadBytes: Buffer.byteLength(JSON.stringify(before)), selectedEventRows: rows, selectedEventBytes: bytes }));
    expect(rows).toBe(4); // Two final messages per replay, not 68 completed items.
    expect(bytes).toBeLessThan(10_000);
    expect(await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq))).toEqual(before);
    const comments = await db.select().from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId)))
      .orderBy(asc(issueComments.createdAt), asc(issueComments.id));
    expect(comments.map(comment => comment.body)).toEqual(["First recovered reply.", "Second recovered reply."]);
    const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(Object.keys(run.result?.continuousReplies as object)).toEqual(["item-67", "item-68"]);

    // Projection must not invent null for optional fields absent in older events.
    const optional = completed(69, "agentMessage", "final", "Optional receipt identity.");
    const { sourceEventId: _sourceEventId, ...withoutSource } = optional.payload.prpEvent;
    await db.insert(heartbeatRunEvents).values({ ...optional, payload: { prpEvent: withoutSource } });
    await recoverContinuousNativeReplies(db, { id: runId, companyId });
    const [replayed] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect((replayed.result?.continuousReplies as Record<string, unknown>)["item-69"]).not.toHaveProperty("sourceEventId");

    // Missing event session identity must not match a run whose session is null.
    const noSessionRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: noSessionRunId, companyId, agentId, nativeIssueId: issueId,
      nativeSessionId: null, status: "succeeded", runtimeMode: "native", contextSnapshot: {} });
    await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: noSessionRunId, seq: 1, eventType: "item.completed",
      payload: { prpEvent: { runId: noSessionRunId, itemId: "missing-session",
        payload: { kind: "agentMessage", channel: "final", text: "Must not publish without session identity." } } } });
    await recoverContinuousNativeReplies(db, { id: noSessionRunId, companyId });
    expect(await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.issueId, issueId)))
      .not.toContainEqual({ body: "Must not publish without session identity." });
  });
});
