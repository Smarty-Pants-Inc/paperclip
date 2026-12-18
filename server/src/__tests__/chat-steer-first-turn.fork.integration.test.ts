import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import * as native from "../services/native-runtime/native-session-executor.js";
import { settleConversationTurn } from "../services/agent-conversations.js";
import { recordRunPresentationDecision } from "../services/heartbeat/run-completion.js";
import { steeredWakeReleaseWork } from "../services/steered-wake-release-work.js";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { readBoardQueuedComments, steerCommittedQueuedComment } from "../modules/wake-queue/index.js";
import { conversationOwedInputs, unansweredHandedInputs } from "../services/conversation-owed-input.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { steeredOpeningNote } from "../services/queued-comment-steering.js";
import { createKeyedTrailingThrottle, isToolCompletedEvent } from "../services/native-runtime/steering-retry-trigger.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Decided: a chat message saved while the run works is steered into its first turn.
// This file holds what the removal of the first-reply hold (chat-steer-before-first-reply.test.ts) needs besides it:
// (a) the steer is attempted when the message is SAVED, (b) a steer that had no active turn then is retried at the
// next tool boundary, (c) the steered text names the opening the run has not answered, and what the person sees when the
// run's one reply answers a steered message (shape 2).
// No database holds a live provider session, so a steer is observed at the point it is SENT (see `attempt`). The
// split-process mode (PAPERCLIP_CROSS_PROCESS_WORK) is used so that this process owns the run's steering.
process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a chat message steered into the run's first turn", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-first-turn-steer-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /** A chat run ALPHA woke, KIWI saved while it works (its wake deferred behind it), the run owned by this process. */
  async function seed(input: { chat?: boolean; activeTurn?: boolean; opening?: string[]; reply?: boolean } = {}) {
    const chat = input.chat ?? true;
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID();
    const runCreatedAt = new Date(Date.now() - 300_000);
    const at = (ms: number) => new Date(runCreatedAt.getTime() + ms);
    await db.insert(companies).values({ id: companyId, name: "Steer", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: chat ? "Chat" : "Task", status: "in_progress",
      assigneeAgentId: agentId, ...(chat ? { conversationAgentId: agentId, conversationUserId: userId,
        conversationState: "active" } : {}) }).returning();
    const alphaId = randomUUID(), kiwiId = randomUUID();
    await db.insert(issueComments).values({ id: alphaId, companyId, issueId: issue!.id, authorType: "user",
      authorUserId: userId, body: "reply with ALPHA", createdAt: at(-200) });
    const opening = [alphaId, ...(input.opening ?? [])];
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issue!.id, invocationSource: "on_demand", createdAt: runCreatedAt, startedAt: runCreatedAt,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: alphaId, wakeCommentIds: opening,
        conversationSessionGeneration: issue!.conversationSessionGeneration } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "executing",
      controllerBootId: currentControllerBootId(), controllerGeneration: 0, leaseExpiresAt: new Date(Date.now() + 600_000) });
    const startTurn = () => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started",
      payload: { prpEvent: { turnId: "turn-1" } } });
    if (input.activeTurn ?? true) await startTurn();
    if (input.reply) await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "agent",
      authorAgentId: agentId, createdByRunId: runId, body: "ALPHA-answer", createdAt: at(20_000) });
    await db.insert(issueComments).values({ id: kiwiId, companyId, issueId: issue!.id, authorType: "user",
      authorUserId: userId, body: "reply with KIWI", createdAt: at(30_000) });
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      requestedAt: at(30_000), idempotencyKey: `conversation-comment:${kiwiId}`,
      payload: { issueId: issue!.id, commentId: kiwiId, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id,
        source: "issue.comment", wakeReason: "issue_commented", commentId: kiwiId, wakeCommentId: kiwiId, wakeCommentIds: [kiwiId] } } });
    return { companyId, agentId, userId, runId, issueId: issue!.id, alphaId, kiwiId, startTurn, scope: { companyId, issueId: issue!.id, agentId } };
  }

  // The steering worker's own attempt (what reconsiderQueuedCommentSteering runs). With no live provider session in a
  // database, an attempt that gets as far as SENDING ends in steering_temporarily_unavailable ("not attached"); one the
  // queue holds, or that finds no active turn, returns without sending. This is the observable the REDs use.
  const attempt = (scope: { companyId: string; issueId: string; agentId: string }) =>
    steerCommittedQueuedComment(db, scope).then(() => "not_sent", (error: { code?: string }) => error.code ?? String(error));

  // (a) The message saved while the run works is sent into its first turn: the attempt the chat comment route makes
  // at the save (routes/issues.ts calls reconsiderQueuedCommentSteering, which runs this) reaches the send. Before
  // the removal of the first-reply hold the attempt returned without sending.
  it("sends the message saved mid-first-turn at its save (the first-reply hold is gone)", async () => {
    const f = await seed();
    expect(await attempt(f.scope)).toBe("steering_temporarily_unavailable");
  }, 60_000);

  it.each(["omitted", "empty", "opening", "follow-up", "follow-up with receipt", "follow-up after progress"])("after an opening reply, final attribution: %s", async attribution => {
    const f = await seed({ reply: true });
    const progress = attribution === "follow-up after progress";
    if (progress) {
      const [note] = await db.select().from(issueComments).where(eq(issueComments.createdByRunId, f.runId));
      await db.update(heartbeatRuns).set({ resultJson: { semanticToolReceipts: {
        note: { operationId: "report_progress", result: { commentId: note!.id } } } } }).where(eq(heartbeatRuns.id, f.runId));
    }
    // Substitute only the attached transport. The worker reserves the input and writes the ACK and wake cancellation.
    const transport = vi.spyOn(native, "steerNativeSession").mockResolvedValue({ turnId: "turn-1" });
    try {
      expect(await steerCommittedQueuedComment(db, f.scope)).toMatchObject({ turnId: "turn-1" });
      expect(transport.mock.calls[0]?.[0].message.includes("an earlier message you have not replied to yet")).toBe(progress);
    } finally { transport.mockRestore(); }
    const wakeStatus = async () => (await db.select().from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.companyId, f.companyId)))[0]!.status;
    expect(await wakeStatus()).toBe("cancelled");
    const named = attribution.startsWith("follow-up");
    const answers = attribution === "omitted" ? undefined : attribution === "empty" ? [] : [named ? f.kiwiId : f.alphaId];
    const sourceEventId = `${f.runId}:3`;
    const event = { companyId: f.companyId, runId: f.runId, agentId: f.agentId };
    await db.insert(heartbeatRunEvents).values([
      { ...event, seq: 2, eventType: "item.started", sourceEventId: `${f.runId}:2`,
        payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${f.kiwiId}`, payload: { kind: "userMessage" } } } },
      { ...event, seq: 3, eventType: "item.completed", sourceEventId,
        payload: { prpEvent: { turnId: "turn-1", itemId: "turn-1:final", payload: { kind: "agentMessage", channel: "final", answers } } } },
    ]);
    const [reply] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.agentId, createdByRunId: f.runId, body: named ? "KIWI" : "More about ALPHA", createdAt: new Date(Date.now() + 1) }).returning();
    const [run] = await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId)).returning();
    await recordRunPresentationDecision(db, { companyId: f.companyId, runId: f.runId, issueId: f.issueId,
      decision: { schema: "paperclip.run_presentation_decision.v1", resolverVersion: "1", chosenSource: "final_agent_message",
        sourceEventId, commentAction: "create", commentId: reply!.id, activityDisposition: "collapse", reasonCodes: [] } });
    if (attribution === "follow-up with receipt") {
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies: {
        final: { commentId: reply!.id, questionCommentIds: [f.kiwiId] } } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    }
    await settleConversationTurn(db, run!);
    const work = steeredWakeReleaseWork(db);
    const { rows } = await work.load({ companyId: f.companyId, runId: f.runId });
    await work.check(rows[0]!);
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const owed = (await conversationOwedInputs(db, f.companyId, [f.issueId])).get(f.issueId);
    // KIWI's later presentation must not replace ALPHA's earlier answer. A progress note isn't an answer.
    const pending = progress ? [f.alphaId] : named ? [] : [f.kiwiId];
    expect(owed?.commentId).toBe(pending.at(-1));
    if (progress) expect(owed?.deliveryOwner).toBe(false);
    expect(await unansweredHandedInputs(db, f.companyId, f.issueId, [f.alphaId, f.kiwiId])).toEqual(pending);
    expect({ state: issue!.conversationState, wake: await wakeStatus(), owed: owed?.commentId === f.kiwiId && owed.deliveryOwner })
      .toEqual(named ? { state: "waiting", wake: "cancelled", owed: false } : { state: "active", wake: "deferred_issue_execution", owed: true });
  }, 60_000);

  // B and C: the Pi driver drains EVERY steered id it holds into its next final, whatever that final's prose answers, so a
  // final that answers only C would carry answers [B, C] and retire B unanswered. While a message steered into this run is
  // unresolved (no reply receipt names it), the next message is not steered: it waits for its own turn (the release drain).
  it("does not steer a second message while an earlier steered one in the run is unanswered, and steers it once that one is", async () => {
    const f = await seed();
    const cId = randomUUID();
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: {
      [f.kiwiId]: { status: "acknowledged", turnId: "turn-1", queueId: randomUUID(), acknowledgedAt: new Date().toISOString(), afterEventSeq: 2 } } } })
      .where(eq(heartbeatRuns.id, f.runId));
    await db.delete(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'commentId' = ${f.kiwiId}`);
    await db.insert(issueComments).values({ id: cId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: "reply with CHERRY", createdAt: new Date(Date.now() - 100_000) });
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: f.userId,
      requestedAt: new Date(Date.now() - 100_000), idempotencyKey: `conversation-comment:${cId}`,
      payload: { issueId: f.issueId, commentId: cId, _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId,
        source: "issue.comment", wakeReason: "issue_commented", commentId: cId, wakeCommentId: cId, wakeCommentIds: [cId] } } });
    expect(await attempt(f.scope), "CHERRY waits while KIWI is unanswered").toBe("not_sent");
    // A reply receipt names KIWI (its answer was posted): CHERRY may now be steered.
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies: {
      "turn-1:final-1": { commentId: randomUUID(), questionCommentIds: [f.kiwiId] } } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    expect(await attempt(f.scope)).toBe("steering_temporarily_unavailable");
  }, 60_000);

  // Replay the provider ACK through the real worker. A single final may name either input, both, or neither.
  it.each(["KIWI", "ALPHA", "both", "omitted", "empty", "malformed", "progress"])(
    "only a named final retires an input when ALPHA opens and KIWI joins: %s", async attribution => {
      const f = await seed();
      const event = { companyId: f.companyId, runId: f.runId, agentId: f.agentId };
      await db.insert(heartbeatRunEvents).values({ ...event, seq: 2, eventType: "item.completed", sourceEventId: `ack-${f.kiwiId}`,
        payload: { prpEvent: { turnId: "turn-1", itemId: `item:steer:${f.kiwiId}`, payload: { kind: "steering_acknowledgement" } } } });
      expect(await steerCommittedQueuedComment(db, f.scope)).toMatchObject({ turnId: "turn-1" });
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
      expect(wake?.status).toBe("cancelled");
      const both = [f.alphaId, f.kiwiId];
      const answers = attribution === "omitted" ? undefined : attribution === "empty" ? [] : attribution === "malformed" ? f.kiwiId
        : attribution === "KIWI" ? [f.kiwiId] : attribution === "ALPHA" ? [f.alphaId] : both;
      const sourceEventId = `${f.runId}:4`;
      await db.insert(heartbeatRunEvents).values([
        { ...event, seq: 3, eventType: "item.started", sourceEventId: `${f.runId}:3`,
          payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${f.kiwiId}`, payload: { kind: "userMessage" } } } },
        { ...event, seq: 4, eventType: "item.completed", sourceEventId,
          payload: { prpEvent: { turnId: "turn-1", itemId: "turn-1:final", payload: { kind: "agentMessage", channel: "final", answers } } } },
      ]);
      const [reply] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
        authorAgentId: f.agentId, createdByRunId: f.runId, body: attribution, createdAt: new Date(Date.now() + 1) }).returning();
      const evidence = { presentationDecision: { chosenSource: "final_agent_message", commentId: reply!.id, sourceEventId },
        ...(attribution === "progress" ? { semanticToolReceipts: { r: { operationId: "report_progress", result: { commentId: reply!.id } } } } : {}) };
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(),
        resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(evidence)}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
      const expected = attribution === "KIWI" ? [f.alphaId] : attribution === "ALPHA" ? [f.kiwiId] : attribution === "both" ? [] : both;
      expect(await unansweredHandedInputs(db, f.companyId, f.issueId, both)).toEqual(expected);
      const visible = await conversationOwedInputs(db, f.companyId, [f.issueId]);
      expect(visible.get(f.issueId)?.commentId).toBe(expected.at(-1));
      if (attribution === "progress") {
        expect(await steeredOpeningNote(db, { companyId: f.companyId, runId: f.runId, messageId: f.kiwiId })).toContain("an earlier message");
      }
    }, 60_000);

  it("holds a second steer on the board and at delivery until a receipt names the first", async () => {
    const f = await seed();
    const first = randomUUID();
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: {
      [first]: { status: "acknowledged", turnId: "turn-1", queueId: randomUUID(), acknowledgedAt: new Date().toISOString(), afterEventSeq: 2 } } } })
      .where(eq(heartbeatRuns.id, f.runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const board = await readBoardQueuedComments({ executor: db, issue: issue!, activeRun: run!,
      actor: { actorType: "user", actorId: f.userId, agentId: null, runId: null, agentApiKeyId: null } });
    expect(board.entries.find(entry => entry.comment.id === f.kiwiId)?.automaticHold).toBe("next_run");
    expect(board.steeringDisposition).toBe("unsupported");
    expect(await attempt(f.scope)).toBe("not_sent");
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies: {
      "turn-1:final-1": { commentId: randomUUID(), questionCommentIds: [first] } } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    expect(await attempt(f.scope)).toBe("steering_temporarily_unavailable");
  }, 60_000);

  // (b) No active turn at the save: nothing is sent. Its turn starts; the next tool boundary retries and sends it.
  it("sends a steer that had no active turn at the save once a tool boundary retries it", async () => {
    const f = await seed({ activeTurn: false });
    expect(await attempt(f.scope)).toBe("not_sent");
    await f.startTurn();
    // A tool call that completes is a tool boundary of the live turn; an agent message is not.
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "agentMessage" } })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "steering_acknowledgement" } })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "turn.started", payload: {} })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "commandExecution" } })).toBe(true);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "builtinToolCall" } })).toBe(true);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "dynamicToolCall" } })).toBe(true);
    expect(await attempt(f.scope)).toBe("steering_temporarily_unavailable");
  }, 60_000);

  // The retry is throttled per issue: at most one run per window, never a lost one (the last call always runs).
  it("throttles the tool-boundary retry per issue and never drops the last call", async () => {
    const runs: string[] = [];
    const retry = createKeyedTrailingThrottle(150, key => { runs.push(key); });
    retry("a"); retry("a"); retry("a"); retry("b");
    expect(runs).toEqual(["a", "b"]);
    await new Promise(resolve => setTimeout(resolve, 260));
    expect(runs).toEqual(["a", "b", "a"]);
    await new Promise(resolve => setTimeout(resolve, 200));
    retry("a");
    expect(runs).toEqual(["a", "b", "a", "a"]);
  }, 60_000);

  // (c) The steered text names the opening the run has not answered.
  it("tells the agent an earlier message is unanswered, without quoting it", async () => {
    const f = await seed();
    const note = await steeredOpeningNote(db, { companyId: f.companyId, runId: f.runId, messageId: f.kiwiId });
    expect(note).toContain("not from the person");
    expect(note).toContain("an earlier message");
    expect(note).toContain("Answer it too, in the same reply");
    // The model already holds the opening in its conversation. The note never copies its text: a stored comment is
    // not masked the way the wake's own copy is, so quoting it could carry a registered secret to the model.
    expect(note).not.toContain("reply with ALPHA");
  }, 60_000);

  it("never carries any text of the opening, whatever it holds (a registered secret in a pasted log)", async () => {
    const f = await seed();
    const marker = "SECRET-MARKER-9f3a7c1e";
    await db.update(issueComments).set({ body: `build log: token=${marker} end` }).where(eq(issueComments.id, f.alphaId));
    const note = await steeredOpeningNote(db, { companyId: f.companyId, runId: f.runId, messageId: f.kiwiId });
    expect(note).not.toBeNull();
    expect(note).not.toContain(marker);
    expect(note).not.toContain("build log");
    // Two earlier messages are counted, not quoted.
    const second = randomUUID();
    await db.insert(issueComments).values({ id: second, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: f.userId, body: `second ${marker}`, createdAt: new Date(Date.now() - 250_000) });
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({
      wakeCommentIds: [f.alphaId, second] })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    const two = await steeredOpeningNote(db, { companyId: f.companyId, runId: f.runId, messageId: f.kiwiId });
    expect(two).toContain("2 earlier messages");
    expect(two).not.toContain(marker);
  }, 60_000);

  // A progress note is a status line, not a reply: it does not answer the opening, so the steered message still carries the reminder.
  it("still tells the agent the opening is unanswered after the run posted only a progress note", async () => {
    const f = await seed();
    const [note] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.agentId, createdByRunId: f.runId, body: "Still looking into it.", createdAt: new Date() }).returning();
    await db.update(heartbeatRuns).set({ resultJson: { semanticToolReceipts: { r1: { operationId: "report_progress", result: { commentId: note!.id } } } } })
      .where(eq(heartbeatRuns.id, f.runId));
    const text = await steeredOpeningNote(db, { companyId: f.companyId, runId: f.runId, messageId: f.kiwiId });
    expect(text).toContain("an earlier message");
  }, 60_000);

  it("adds no note when the run already replied, for a task, or when nothing but the message itself opened the turn", async () => {
    const replied = await seed({ reply: true });
    expect(await steeredOpeningNote(db, { companyId: replied.companyId, runId: replied.runId, messageId: replied.kiwiId })).toBeNull();
    const task = await seed({ chat: false });
    expect(await steeredOpeningNote(db, { companyId: task.companyId, runId: task.runId, messageId: task.kiwiId })).toBeNull();
    const own = await seed();
    expect(await steeredOpeningNote(db, { companyId: own.companyId, runId: own.runId, messageId: own.alphaId })).toBeNull();
  }, 60_000);

  // The combined reply names both inputs. Its prose or its timestamp alone is not evidence of that.
  it("shows nothing owed once the run's one reply follows the steered message (what the person sees)", async () => {
    const f = await seed();
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: {
      [f.kiwiId]: { status: "acknowledged", turnId: "turn-1", afterEventSeq: 2 } } } }).where(eq(heartbeatRuns.id, f.runId));
    const owedBefore = await conversationOwedInputs(db, f.companyId, [f.issueId]);
    expect(owedBefore.get(f.issueId)).toMatchObject({ commentId: f.kiwiId });
    const [reply] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.agentId, createdByRunId: f.runId, body: "KIWI-and-ALPHA-answer", createdAt: new Date() }).returning();
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies: {
      final: { commentId: reply!.id, questionCommentIds: [f.alphaId, f.kiwiId] } } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    const owedAfter = await conversationOwedInputs(db, f.companyId, [f.issueId]);
    process.stdout.write(`SHAPE2_OWED ${JSON.stringify({ before: owedBefore.get(f.issueId)?.commentId === f.kiwiId, after: owedAfter.size })}\n`);
    expect(owedAfter.size).toBe(0);
  }, 60_000);

  // The board offers what the locked action takes: while a steered message in the run is unanswered, a second message is not steered (the worker holds
  // it, and a person's Steer is refused), so the queue marks it for its own turn and offers no Steer.
  it("marks a message held behind an unanswered steered one for its own turn, and offers no Steer", async () => {
    const f = await seed();
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: {
      [randomUUID()]: { status: "acknowledged", turnId: "turn-1", queueId: randomUUID(), acknowledgedAt: new Date().toISOString(), afterEventSeq: 2 } } } })
      .where(eq(heartbeatRuns.id, f.runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const queue = await readBoardQueuedComments({ executor: db, issue: issue as never, activeRun: run as never,
      actor: { actorType: "user", actorId: f.userId, userId: f.userId } as never });
    const kiwi = queue.entries.find(entry => entry.comment.id === f.kiwiId);
    expect({ hold: kiwi?.automaticHold ?? null, steer: queue.steeringDisposition }).toEqual({ hold: "next_run", steer: "unsupported" });
  }, 60_000);


  // What a plain Send is shown as: in a chat, a message saved BEFORE the live run was created is not steered into it (it runs after this run); the messages saved after it are not held behind it.
  // The board read marks the held one (automaticHold), so the queue does not show it as joining the live reply.
  /** A chat run created at T that opened on ALPHA; OLD was saved before T and is queued (one wake), NEW after T (a second wake). */
  async function backlog() {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID();
    const created = new Date(Date.now() - 300_000);
    const at = (ms: number) => new Date(created.getTime() + ms);
    await db.insert(companies).values({ id: companyId, name: "Holds", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId,
      conversationUserId: userId, conversationState: "active" }).returning();
    const ids = { alpha: randomUUID(), old: randomUUID(), fresh: randomUUID() };
    await db.insert(issueComments).values([
      { id: ids.alpha, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "ALPHA", createdAt: at(-400) },
      { id: ids.old, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "OLD", createdAt: at(-200) },
      { id: ids.fresh, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "NEW", createdAt: at(60_000) },
    ]);
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issue!.id,
      invocationSource: "on_demand", createdAt: created, startedAt: created,
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: ids.alpha, wakeCommentIds: [ids.alpha] } }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    // One deferred wake queueing OLD then NEW (a person's messages queue behind the live run in one wake).
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(-200),
      payload: { issueId: issue!.id, commentId: ids.old, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment", wakeReason: "issue_commented",
        commentId: ids.old, wakeCommentId: ids.old, wakeCommentIds: [ids.old, ids.fresh] } } });
    const [freshIssue] = await db.select().from(issues).where(eq(issues.id, issue!.id));
    return { ids, run: run!, issue: freshIssue!, userId };
  }

  it("marks a message saved before the run was created as held for its own run, and not the one saved after it", async () => {
    const f = await backlog();
    const queue = await readBoardQueuedComments({ executor: db, issue: f.issue as never, activeRun: f.run as never,
      actor: { actorType: "user", actorId: f.userId, userId: f.userId } as never });
    const holds = Object.fromEntries(queue.entries.map(entry => [entry.comment.body, entry.automaticHold ?? null]));
    expect(holds).toEqual({ OLD: "next_run", NEW: null });
  }, 60_000);
});

// The tool boundary the steering retry waits for, on the event names the Runner really emits. Pi's Runner reports every tool call it ends (Bash, its builtins, Paperclip's dynamic tools and
// assigned MCP tools) as `tool.execution.completed` (packages/paperclip-runner/.../provider_events.rs, schema paperclip.tool.execution.v1), not as an `item.completed` of a tool kind.
describe("the tool boundary that retries a steer", () => {
  it("is a tool.execution.completed event, whatever the tool", () => {
    for (const payload of [{ toolKind: "bash" }, { toolKind: "builtin" }, { toolKind: "dynamic" }, { toolKind: "mcp" }, {}]) {
      expect(isToolCompletedEvent({ eventType: "tool.execution.completed", payload })).toBe(true);
    }
  });

  it("is not the start or the progress of a tool, nor a message", () => {
    expect(isToolCompletedEvent({ eventType: "tool.execution.started", payload: {} })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "tool.execution.progressed", payload: {} })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "agentMessage" } })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "userMessage" } })).toBe(false);
  });

  it("still counts a completed tool item of the item stream", () => {
    for (const kind of ["commandExecution", "builtinToolCall", "dynamicToolCall", "mcpToolCall", "fileChange"]) {
      expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind } })).toBe(true);
    }
  });
});
