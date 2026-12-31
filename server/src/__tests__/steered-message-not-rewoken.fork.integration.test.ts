import { randomUUID as id } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import {
  agents, agentWakeupRequests as wakes, authUsers, companies, companyMemberships, createDb,
  heartbeatRunEvents, heartbeatRuns as runs, issueComments, issues, issueThreadInteractions, type Db,
} from "@paperclipai/db";
import { selectPaperclipPromptSections } from "@paperclipai/adapter-utils/server-utils";
import { registerServerAdapter, unregisterServerAdapter } from "../adapters/index.js";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { nativeQuestionSourceCommentId } from "../services/native-runtime/native-question-source.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { heartbeatService, startTaskDrain, stopTaskDrain } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";

// A chat conversation has a live run A. A person's message M is posted while A is live and steered into A: the run
// reads it before asking its question card. The card is bound to M at creation. A ends. The person answers the card
// through the real route, and the answer starts run B. M was fresh input to A, so it must not also be B's wake comment
// or fresh input: the answer to the card is B's input. Without a steer (M posted after A ended), M stays fresh input
// to a run as today.
let database: EmbeddedPostgresTestDatabase;
let db: Db;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("steered-message-not-rewoken-");
  db = createDb(database.connectionString);
  // Keep admitted runs queued for inspection; this is the process task-drain control, not a test double.
  startTaskDrain({});
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => {
  stopTaskDrain();
  await heartbeatService(db).drainActiveRunExecutions().catch(() => undefined);
  await db?.$client.end({ timeout: 5 });
  await database?.cleanup();
});

const answerBody = { answers: [{ questionId: "q", optionIds: ["a"] }] };

async function seedLiveChat(word: string) {
  const companyId = id(), issueId = id(), agentId = id(), userId = id(), openingId = id(), replyId = id(), runId = id();
  const runnerInstanceId = id(), nativeSessionId = id();
  const runCreatedAt = new Date(Date.now() - 300_000);
  const at = (ms: number) => new Date(runCreatedAt.getTime() + ms);
  await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: at(-20_000), updatedAt: at(-20_000) });
  await db.insert(companies).values({ id: companyId, name: word, issuePrefix: word, defaultResponsibleUserId: userId });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", role: "engineer", status: "running", adapterType: "process",
    adapterConfig: { provider: "pi_rpc" } });
  const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: "Chat", status: "in_progress",
    assigneeAgentId: agentId, responsibleUserId: userId, conversationAgentId: agentId, conversationUserId: userId,
    conversationState: "active" }).returning();
  await db.insert(issueComments).values({ id: openingId, companyId, issueId, authorType: "user", authorUserId: userId,
    body: "start the task", createdAt: at(-10_000) });
  await db.insert(runs).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "running",
    runtimeMode: "native", invocationSource: "on_demand", createdAt: runCreatedAt, startedAt: runCreatedAt,
    runnerInstanceId, nativeSessionId, responsibleUserId: userId,
    runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
    contextSnapshot: { issueId, taskId: issueId, wakeCommentId: openingId, wakeCommentIds: [openingId] }, resultJson: {} });
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
  // The run already replied, so a later chat message may enter its live turn.
  await db.insert(issueComments).values({ id: replyId, companyId, issueId, authorType: "agent", authorAgentId: agentId,
    createdByRunId: runId, body: "Looking at it.", createdAt: at(10_000) });
  await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
  let seq = 0;
  const append = async (eventType: string, prpEvent: Record<string, unknown>) => {
    await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
      nativeSource: { sourceInstanceId: runnerInstanceId, sourceEventId: id(), sourceSeq: ++seq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
  };
  return { companyId, issueId, agentId, userId, runId, issue: issue!, at, append };
}

async function postPersonMessage(f: Awaited<ReturnType<typeof seedLiveChat>>, body: string, at: Date) {
  const messageId = id();
  await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
    authorUserId: f.userId, body, createdAt: at, updatedAt: at });
  const [wake] = await db.insert(wakes).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand",
    triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
    requestedByActorId: f.userId, requestedAt: at, idempotencyKey: `conversation-comment:${messageId}`,
    payload: { issueId: f.issueId, commentId: messageId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
      source: "issue.comment", wakeReason: "issue_commented", commentId: messageId, wakeCommentId: messageId,
      wakeCommentIds: [messageId] } } }).returning();
  return { messageId, wake: wake! };
}

// The card is made the way a native run makes it: the model's request_human_input tool call, through the run's own
// tool authority, which writes the card (with its source) and the run's receipt for it. callId is that tool call's id,
// the itemId of its dynamicToolCall item in the run's events.
async function askCard(f: Awaited<ReturnType<typeof seedLiveChat>>, sourceCommentId: string | null) {
  const authority = new PaperclipRunnerToolAuthority(db, { companyId: f.companyId, agentId: f.agentId,
    issueId: f.issueId, runId: f.runId });
  const args = {
    idempotencyKey: "question-1", interactionKind: "questions", title: "Which folder?", prompt: "Which folder?",
    continuationPolicy: "wake_assignee", payload: { questions: [{ id: "q", prompt: "Which folder?",
      selectionMode: "single", options: [{ id: "a", label: "Blue" }, { id: "b", label: "Other" }] }] },
  };
  const ask = (callId: string) => authority.execute({ tool: "request_human_input", callId, arguments: args });
  const created = await ask("call-ask") as { interaction: { id: string } };
  const [card] = await db.select().from(issueThreadInteractions)
    .where(eq(issueThreadInteractions.id, created.interaction.id));
  expect({ kind: card?.kind, sourceRunId: card?.sourceRunId, sourceCommentId: card?.sourceCommentId ?? null })
    .toEqual({ kind: "ask_user_questions", sourceRunId: f.runId, sourceCommentId });
  expect(card?.idempotencyKey).toBeTruthy();
  return { card: card!, cardKey: card!.idempotencyKey!, ask };
}

async function receiptOf(f: Awaited<ReturnType<typeof seedLiveChat>>, cardKey: string) {
  const [run] = await db.select().from(runs).where(eq(runs.id, f.runId));
  const result = (run!.resultJson ?? {}) as Record<string, unknown>;
  return ((result.semanticToolReceipts ?? {}) as Record<string, Record<string, unknown>>)[cardKey];
}

async function endRunA(f: Awaited<ReturnType<typeof seedLiveChat>>) {
  await db.update(runs).set({ status: "succeeded", finishedAt: new Date() }).where(eq(runs.id, f.runId));
  await db.update(issues).set({ executionRunId: null, conversationState: "waiting" }).where(eq(issues.id, f.issueId));
  await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.agentId));
}

async function answerThroughRoute(f: Awaited<ReturnType<typeof seedLiveChat>>, cardId: string) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", userId: f.userId, source: "local_implicit", isInstanceAdmin: true };
    next();
  });
  app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(tmpdir(), `steered-message-${f.companyId}`)))));
  app.use(errorHandler);
  const response = await request(app).post(`/api/issues/${f.issueId}/interactions/${cardId}/respond`).send(answerBody);
  expect(response.status, JSON.stringify(response.body)).toBe(200);
  return response.body;
}

async function answerWakeAndRun(f: Awaited<ReturnType<typeof seedLiveChat>>, cardId: string) {
  const [answerWake] = await db.select().from(wakes).where(and(eq(wakes.companyId, f.companyId),
    eq(wakes.idempotencyKey, `question-response:${cardId}`)));
  const wakePayload = (answerWake?.payload ?? {}) as Record<string, unknown>;
  const nested = (wakePayload._paperclipWakeContext ?? {}) as Record<string, unknown>;
  const [runB] = answerWake?.runId
    ? await db.select().from(runs).where(eq(runs.id, answerWake.runId))
    : answerWake ? await db.select().from(runs).where(and(eq(runs.companyId, f.companyId),
        eq(runs.issueId, f.issueId), eq(runs.wakeupRequestId, answerWake.id))).limit(1) : [];
  const context = (runB?.contextSnapshot ?? {}) as Record<string, unknown>;
  const contextWakeIds = Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : [];
  const contextWakeCommentId = (context.wakeCommentId ?? null) as string | null;
  const payloadWakeIds = Array.isArray(wakePayload.wakeCommentIds) ? wakePayload.wakeCommentIds : [];
  const payloadWakeCommentId = (wakePayload.wakeCommentId ?? null) as string | null;
  const nestedWakeIds = Array.isArray(nested.wakeCommentIds) ? nested.wakeCommentIds : [];
  const nestedWakeCommentId = (nested.wakeCommentId ?? null) as string | null;
  return { answerWake, wakePayload, runB, context, contextWakeIds, contextWakeCommentId,
    payloadWakeIds, payloadWakeCommentId, nestedWakeIds, nestedWakeCommentId };
}

describe("a message steered into the live run is not the next run's wake comment", () => {
  it("the card's answer starts the next run without re-waking the steered message", async () => {
    const f = await seedLiveChat("STEER");
    const message = "Please use the blue folder";
    await f.append("turn.started", { turnId: "turn-1" });
    const { messageId, wake: messageWake } = await postPersonMessage(f, message, f.at(30_000));

    // Run A's recorded steer outcome, in order: M's wake is spent, acknowledged for turn-1, and read as the user message.
    await db.update(wakes).set({ status: "cancelled", finishedAt: f.at(30_500) }).where(eq(wakes.id, messageWake.id));
    const [afterTurnStart] = await db.select().from(runs).where(eq(runs.id, f.runId));
    await db.update(runs).set({ resultJson: {
      queuedSteeringAcknowledgements: { [messageId]: { status: "acknowledged", queueId: messageWake.id,
        turnId: "turn-1", acknowledgedAt: f.at(30_500).toISOString(), afterEventSeq: afterTurnStart!.nextEventSeq - 1 } },
    } }).where(eq(runs.id, f.runId));
    await f.append("item.started", { itemId: `turn-1:input:${messageId}`, payload: { kind: "userMessage" } });
    await f.append("item.started", { itemId: "call-ask", payload: { kind: "dynamicToolCall" } });

    // The card is run A's own, made after the model read the steered message; its source is that message.
    const sourceCommentId = await nativeQuestionSourceCommentId(db, { companyId: f.companyId, issueId: f.issueId,
      agentId: f.agentId, runId: f.runId });
    expect(sourceCommentId).toBe(messageId);
    const { card, cardKey, ask } = await askCard(f, sourceCommentId);
    // The tool kept the call that made the card; a replay of the same question keeps the first call's id.
    expect((await receiptOf(f, cardKey))?.callId).toBe("call-ask");
    expect(await ask("call-replay")).toMatchObject({ interaction: { id: card.id } });
    expect((await receiptOf(f, cardKey))?.callId).toBe("call-ask");
    expect(await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.issueId, f.issueId))).toEqual([{ id: card.id }]);

    await endRunA(f);
    const answered = await answerThroughRoute(f, card.id);
    expect(answered).toMatchObject({ id: card.id, status: "answered" });
    const a = await answerWakeAndRun(f, card.id);
    process.stdout.write(`ANSWER_STARTED_B ${JSON.stringify({ wakeId: a.answerWake?.id ?? null, runB: a.runB?.id ?? null,
      wakeCommentId: a.contextWakeCommentId, wakeCommentIds: a.contextWakeIds, payloadWakeCommentId: a.payloadWakeCommentId,
      payloadWakeCommentIds: a.payloadWakeIds, nestedWakeCommentId: a.nestedWakeCommentId, nestedWakeIds: a.nestedWakeIds,
      interactionId: a.context.interactionId ?? null, interactionStatus: a.context.interactionStatus ?? null })}\n`);

    expect(a.answerWake).toBeTruthy();
    expect(a.runB).toBeTruthy();
    // The next run's wake comment is not M, and M is not in its fresh input; the card's answer is its input.
    expect({
      contextWakeCommentIdIsM: a.contextWakeCommentId === messageId,
      contextWakeIdsHaveM: a.contextWakeIds.includes(messageId),
      payloadWakeCommentIdIsM: a.payloadWakeCommentId === messageId,
      payloadWakeIdsHaveM: a.payloadWakeIds.includes(messageId),
      nestedWakeCommentIdIsM: a.nestedWakeCommentId === messageId,
      nestedWakeIdsHaveM: a.nestedWakeIds.includes(messageId),
      payloadInteractionId: a.wakePayload.interactionId ?? null,
      interactionId: a.context.interactionId ?? null,
      interactionStatus: a.context.interactionStatus ?? null,
    }).toEqual({
      contextWakeCommentIdIsM: false, contextWakeIdsHaveM: false,
      payloadWakeCommentIdIsM: false, payloadWakeIdsHaveM: false,
      nestedWakeCommentIdIsM: false, nestedWakeIdsHaveM: false,
      payloadInteractionId: card.id, interactionId: card.id, interactionStatus: "answered",
    });
    // After the answer, the card and the answer's run stay bound to M: only M's fresh-input role is gone.
    const [cardAfter] = await db.select({ sourceCommentId: issueThreadInteractions.sourceCommentId })
      .from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card.id));
    expect({
      cardSource: cardAfter?.sourceCommentId ?? null,
      payloadSource: a.wakePayload.sourceCommentId ?? null,
      contextSource: a.context.sourceCommentId ?? null,
    }).toEqual({ cardSource: messageId, payloadSource: messageId, contextSource: messageId });
  }, 90_000);

  it("negative: a steered message the run read only after it asked stays fresh input to the answer's run", async () => {
    const f = await seedLiveChat("LATE");
    await f.append("turn.started", { turnId: "turn-1" });
    const { messageId, wake: messageWake } = await postPersonMessage(f, "Also rename it", f.at(30_000));
    await db.update(wakes).set({ status: "cancelled", finishedAt: f.at(30_500) }).where(eq(wakes.id, messageWake.id));
    const [afterTurnStart] = await db.select().from(runs).where(eq(runs.id, f.runId));
    await db.update(runs).set({ resultJson: {
      queuedSteeringAcknowledgements: { [messageId]: { status: "acknowledged", queueId: messageWake.id,
        turnId: "turn-1", acknowledgedAt: f.at(30_500).toISOString(), afterEventSeq: afterTurnStart!.nextEventSeq - 1 } },
    } }).where(eq(runs.id, f.runId));
    // The model asked first; the steered message entered the turn only after the card's tool call.
    await f.append("item.started", { itemId: "call-ask", payload: { kind: "dynamicToolCall" } });
    await f.append("item.started", { itemId: `turn-1:input:${messageId}`, payload: { kind: "userMessage" } });
    const sourceCommentId = await nativeQuestionSourceCommentId(db, { companyId: f.companyId, issueId: f.issueId,
      agentId: f.agentId, runId: f.runId });
    expect(sourceCommentId).toBe(messageId);
    const { card } = await askCard(f, sourceCommentId);

    await endRunA(f);
    const answered = await answerThroughRoute(f, card.id);
    expect(answered).toMatchObject({ id: card.id, status: "answered" });
    const a = await answerWakeAndRun(f, card.id);
    process.stdout.write(`NEGATIVE_READ_AFTER_ASK ${JSON.stringify({ wakeCommentId: a.contextWakeCommentId,
      wakeCommentIds: a.contextWakeIds, payloadWakeCommentIds: a.payloadWakeIds, nestedWakeIds: a.nestedWakeIds,
      payloadSource: a.wakePayload.sourceCommentId ?? null })}\n`);
    // The card did not take M up, so M stays the answer run's fresh input, as before.
    expect({
      payloadWakeIdsHaveM: a.payloadWakeIds.includes(messageId),
      nestedWakeIdsHaveM: a.nestedWakeIds.includes(messageId),
      payloadSource: a.wakePayload.sourceCommentId ?? null,
    }).toEqual({ payloadWakeIdsHaveM: true, nestedWakeIdsHaveM: true, payloadSource: messageId });
    if (a.runB) expect(a.contextWakeIds).toContain(messageId);
  }, 90_000);

  it("a card whose receipt has no call id, as before this change, leaves the steered message fresh input", async () => {
    const f = await seedLiveChat("OLDRCPT");
    await f.append("turn.started", { turnId: "turn-1" });
    const { messageId, wake: messageWake } = await postPersonMessage(f, "Use the blue folder", f.at(30_000));
    await db.update(wakes).set({ status: "cancelled", finishedAt: f.at(30_500) }).where(eq(wakes.id, messageWake.id));
    const [afterTurnStart] = await db.select().from(runs).where(eq(runs.id, f.runId));
    await db.update(runs).set({ resultJson: {
      queuedSteeringAcknowledgements: { [messageId]: { status: "acknowledged", queueId: messageWake.id,
        turnId: "turn-1", acknowledgedAt: f.at(30_500).toISOString(), afterEventSeq: afterTurnStart!.nextEventSeq - 1 } },
    } }).where(eq(runs.id, f.runId));
    await f.append("item.started", { itemId: `turn-1:input:${messageId}`, payload: { kind: "userMessage" } });
    await f.append("item.started", { itemId: "call-ask", payload: { kind: "dynamicToolCall" } });
    const sourceCommentId = await nativeQuestionSourceCommentId(db, { companyId: f.companyId, issueId: f.issueId,
      agentId: f.agentId, runId: f.runId });
    const { card, cardKey } = await askCard(f, sourceCommentId);
    // The receipt as the tool wrote it before it kept the call id.
    const [run] = await db.select().from(runs).where(eq(runs.id, f.runId));
    const result = (run!.resultJson ?? {}) as Record<string, unknown>;
    const receipts = (result.semanticToolReceipts ?? {}) as Record<string, Record<string, unknown>>;
    const { callId: _dropped, ...older } = receipts[cardKey]!;
    await db.update(runs).set({ resultJson: { ...result, semanticToolReceipts: { ...receipts, [cardKey]: older } } })
      .where(eq(runs.id, f.runId));

    await endRunA(f);
    expect(await answerThroughRoute(f, card.id)).toMatchObject({ id: card.id, status: "answered" });
    const a = await answerWakeAndRun(f, card.id);
    expect({
      payloadWakeIdsHaveM: a.payloadWakeIds.includes(messageId),
      nestedWakeIdsHaveM: a.nestedWakeIds.includes(messageId),
      payloadSource: a.wakePayload.sourceCommentId ?? null,
    }).toEqual({ payloadWakeIdsHaveM: true, nestedWakeIdsHaveM: true, payloadSource: messageId });
    if (a.runB) expect(a.contextWakeIds).toContain(messageId);
  }, 90_000);

  it("control: without a steer, a message posted after the run ended stays fresh input", async () => {
    const f = await seedLiveChat("NOSTEER");
    await f.append("turn.started", { turnId: "turn-1" });
    await f.append("item.started", { itemId: "call-ask", payload: { kind: "dynamicToolCall" } });
    const sourceCommentId = await nativeQuestionSourceCommentId(db, { companyId: f.companyId, issueId: f.issueId,
      agentId: f.agentId, runId: f.runId });
    const { card } = await askCard(f, sourceCommentId);

    await endRunA(f);
    const { messageId, wake: messageWake } = await postPersonMessage(f, "Now finish the draft", new Date());

    const answered = await answerThroughRoute(f, card.id);
    expect(answered).toMatchObject({ id: card.id, status: "answered" });
    const a = await answerWakeAndRun(f, card.id);
    const [steeredRun] = await db.select().from(runs).where(eq(runs.id, f.runId));
    const ack = ((steeredRun!.resultJson ?? {}) as Record<string, unknown>).queuedSteeringAcknowledgements;
    const mItems = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, f.runId),
      eq(heartbeatRunEvents.eventType, "item.started")));
    const hasUserMessageForM = mItems.some((event) => {
      const itemId = ((event.payload as Record<string, unknown>)?.prpEvent as Record<string, unknown> | undefined)?.itemId;
      return itemId === `turn-1:input:${messageId}`;
    });
    const controlRuns = await db.select().from(runs).where(and(eq(runs.companyId, f.companyId), eq(runs.issueId, f.issueId)));
    const mRun = controlRuns.find((run) => {
      if (run.id === f.runId) return false;
      const context = (run.contextSnapshot ?? {}) as Record<string, unknown>;
      const ids = Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : [];
      return context.wakeCommentId === messageId || ids.includes(messageId);
    });
    const [mWake] = await db.select().from(wakes).where(eq(wakes.id, messageWake.id));
    const mWakePayload = (mWake?.payload ?? {}) as Record<string, unknown>;
    const mWakeIds = Array.isArray(mWakePayload.wakeCommentIds) ? mWakePayload.wakeCommentIds : [];
    const mInBWakeIds = a.contextWakeIds.includes(messageId) || a.payloadWakeIds.includes(messageId);
    const mOwnPendingWake = mWake?.status === "deferred_issue_execution" &&
      (mWakePayload.commentId === messageId || mWakePayload.wakeCommentId === messageId || mWakeIds.includes(messageId));
    const mRunContext = (mRun?.contextSnapshot ?? {}) as Record<string, unknown>;
    const mRunWakeIds = Array.isArray(mRunContext.wakeCommentIds) ? mRunContext.wakeCommentIds : [];
    process.stdout.write(`CONTROL_NO_STEER ${JSON.stringify({ cardId: card.id, messageId, wakeId: a.answerWake?.id ?? null,
      answerWakeStatus: a.answerWake?.status ?? null, runB: a.runB?.id ?? null, wakeCommentId: a.contextWakeCommentId,
      wakeCommentIds: a.contextWakeIds, payloadWakeCommentIds: a.payloadWakeIds,
      payloadInteractionId: a.wakePayload.interactionId ?? null, mInBWakeIds, mOwnPendingWake,
      mOwnRunId: mRun?.id ?? null, mOwnRunStatus: mRun?.status ?? null, mOwnRunWakeCommentId: mRunContext.wakeCommentId ?? null,
      mOwnRunWakeIds: mRunWakeIds, mWakeStatus: mWake?.status ?? null, mWakeCommentId: mWakePayload.wakeCommentId ?? null,
      mWakeCommentIds: mWakeIds, ack: ack ?? null, hasUserMessageForM })}\n`);

    expect(a.answerWake).toBeTruthy();
    expect(ack ?? null).toBeNull();
    expect(hasUserMessageForM).toBe(false);
    expect(a.wakePayload.interactionId).toBe(card.id);
    if (a.runB) expect(a.context.interactionId).toBe(card.id);
    expect(mInBWakeIds || mOwnPendingWake || Boolean(mRun)).toBe(true);
    // The run's reply beside the card has answered the card's own source, so the answer doesn't bring that message a second time.
    expect(card.sourceCommentId).toBeTruthy();
    expect({ payloadWakeIds: a.payloadWakeIds, payloadWakeCommentId: a.payloadWakeCommentId,
      nestedWakeIds: a.nestedWakeIds }).toEqual({ payloadWakeIds: [], payloadWakeCommentId: null, nestedWakeIds: [] });
    // The answer goes first, and the message then has a turn of its own. Both runs do their work here, with a stand-in for the agent program.
    const told: string[] = [];
    registerServerAdapter({ type: "steer_model", supportsLocalAgentJwt: false, execute: async ({ context, onMeta }) => {
      const { wakePrompt, taskContextNote } = selectPaperclipPromptSections(context, { resumedSession: false });
      const prompt = `${wakePrompt}\n\n${taskContextNote}`;
      told.push(prompt);
      await onMeta?.({ adapterType: "steer_model", command: "steer_model", prompt });
      return { exitCode: 0, signal: null, timedOut: false, provider: "test", model: "test", usageBasis: "per_run", usage: { inputTokens: 20, outputTokens: 2 } };
    }, testEnvironment: async () => ({ adapterType: "steer_model", status: "pass", checks: [], testedAt: new Date().toISOString() }) });
    stopTaskDrain();
    try {
      await db.update(agents).set({ adapterType: "steer_model" }).where(eq(agents.id, f.agentId));
      const heartbeat = heartbeatService(db);
      for (let round = 0; round < 3; round += 1) {
        await heartbeat.resumeQueuedRunsForAgent(f.companyId, f.agentId);
        await heartbeat.drainActiveRunExecutions();
      }
    } finally {
      startTaskDrain({});
      unregisterServerAdapter("steer_model");
    }
    expect(told.map((prompt) => [prompt.includes("Blue"), /New comments in order:[^]*Now finish the draft/.test(prompt)])).toEqual([[true, false], [false, true]]);
  }, 90_000);
});
