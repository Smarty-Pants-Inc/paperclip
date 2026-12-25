import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { steerCommittedQueuedComment } from "../modules/wake-queue/index.js";
import { readBoardQueuedComments } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { conversationOwedInputs, unansweredHandedInputs } from "../services/conversation-owed-input.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { steeredOpeningNote } from "../services/queued-comment-steering.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Decided: a chat message saved while the run works is steered into its first turn.
// This file holds what the removal of the first-reply hold (chat-steer-before-first-reply.integration.test.ts) needs besides it:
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
  async function seed(input: { chat?: boolean; activeTurn?: boolean; opening?: string[]; reply?: boolean; kiwiAt?: number; wait?: Record<string, unknown> } = {}) {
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
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: alphaId, wakeCommentIds: opening } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "executing",
      controllerBootId: currentControllerBootId(), controllerGeneration: 0, leaseExpiresAt: new Date(Date.now() + 600_000) });
    const startTurn = () => db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started",
      payload: { prpEvent: { turnId: "turn-1" } } });
    if (input.activeTurn ?? true) await startTurn();
    const priorId = randomUUID();
    if (input.reply) await db.insert(issueComments).values({ id: priorId, companyId, issueId: issue!.id, authorType: "agent",
      authorAgentId: agentId, createdByRunId: runId, body: "ALPHA-answer", createdAt: at(10_000) });
    await db.insert(issueComments).values({ id: kiwiId, companyId, issueId: issue!.id, authorType: "user",
      authorUserId: userId, body: "reply with KIWI", createdAt: at(input.kiwiAt ?? 30_000) });
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      requestedAt: at(input.kiwiAt ?? 30_000), idempotencyKey: `conversation-comment:${kiwiId}`,
      payload: { ...(input.wait ? { executionWait: input.wait } : {}), issueId: issue!.id, commentId: kiwiId, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id,
        source: "issue.comment", wakeReason: "issue_commented", commentId: kiwiId, wakeCommentId: kiwiId, wakeCommentIds: [kiwiId] } } });
    return { companyId, agentId, userId, runId, issueId: issue!.id, alphaId, kiwiId, priorId, startTurn, scope: { companyId, issueId: issue!.id, agentId } };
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

  // Replay the provider ACK through the real worker. A single final may name either input, both, or neither.
  it.each(["KIWI", "ALPHA", "both", "omitted", "empty", "malformed", "progress",
    "prior answer", "prior answer with final receipt", "prior progress", "prior receipt excludes ALPHA"])(
    "ALPHA opens and KIWI joins: %s", async attribution => {
      const prior = attribution.startsWith("prior ");
      const f = await seed({ reply: prior });
      const event = { companyId: f.companyId, runId: f.runId, agentId: f.agentId };
      await db.insert(heartbeatRunEvents).values({ ...event, seq: 2, eventType: "item.completed", sourceEventId: `ack-${f.kiwiId}`,
        payload: { prpEvent: { turnId: "turn-1", itemId: `item:steer:${f.kiwiId}`, payload: { kind: "steering_acknowledgement" } } } });
      expect(await steerCommittedQueuedComment(db, f.scope)).toMatchObject({ turnId: "turn-1" });
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
      expect(wake?.status).toBe("cancelled");
      const both = [f.alphaId, f.kiwiId];
      const answers = attribution === "omitted" ? undefined : attribution === "empty" ? [] : attribution === "malformed" ? f.kiwiId
        : prior || attribution === "KIWI" ? [f.kiwiId] : attribution === "ALPHA" ? [f.alphaId] : both;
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
        ...(attribution === "progress" || attribution === "prior progress" ? { semanticToolReceipts: {
          r: { operationId: "report_progress", result: { commentId: prior ? f.priorId : reply!.id } } } } : {}),
        ...(attribution === "prior answer with final receipt" || attribution === "prior receipt excludes ALPHA" ? { continuousReplies: {
          final: { commentId: reply!.id, questionCommentIds: [f.kiwiId] },
          ...(attribution === "prior receipt excludes ALPHA" ? { earlier: { commentId: f.priorId, questionCommentIds: [] } } : {}),
        } } : {}) };
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(),
        resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify(evidence)}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
      const expected = attribution.startsWith("prior answer") || attribution === "both" ? []
        : prior || attribution === "KIWI" ? [f.alphaId] : attribution === "ALPHA" ? [f.kiwiId] : both;
      const visible = await conversationOwedInputs(db, f.companyId, [f.issueId]);
      expect(visible.get(f.issueId)?.commentId).toBe(expected.at(-1));
      expect(await unansweredHandedInputs(db, f.companyId, f.issueId, both)).toEqual(expected);
      if (attribution === "progress") {
        expect(await steeredOpeningNote(db, { companyId: f.companyId, runId: f.runId, messageId: f.kiwiId })).toContain("an earlier message");
      }
    }, 60_000);

  it("does not hold a second steer behind an unanswered first: the board offers it and the delivery sends it", async () => {
    const f = await seed();
    const first = randomUUID();
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: {
      [first]: { status: "acknowledged", turnId: "turn-1", queueId: randomUUID(), acknowledgedAt: new Date().toISOString(), afterEventSeq: 2 } } } })
      .where(eq(heartbeatRuns.id, f.runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const board = await readBoardQueuedComments({ executor: db, issue: issue!, activeRun: run!,
      actor: { actorType: "user", actorId: f.userId, agentId: null, runId: null, agentApiKeyId: null } });
    expect(board.entries.find(entry => entry.comment.id === f.kiwiId)?.automaticHold).toBeUndefined();
    expect(board.steeringDisposition).not.toBe("unsupported");
    expect(await attempt(f.scope)).toBe("steering_temporarily_unavailable");
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies: {
      "turn-1:final-1": { commentId: randomUUID(), questionCommentIds: [first] } } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    expect(await attempt(f.scope)).toBe("steering_temporarily_unavailable");
  }, 60_000);

  // A reply has just ended and is still being closed. The person sends two messages in a row: both are saved before the
  // next run exists, and only the first one opens it. The second follows the opening like one sent a moment later.
  const closing = { reason: "execution_recovery", message: "Waiting for execution recovery. Your message is saved." };
  it.each([["after the opening, before the run exists", -100, "steering_temporarily_unavailable", undefined],
    ["before the opening", -300, "not_sent", "next_run"]] as const)("a message saved %s", async (_when, kiwiAt, sent, hold) => {
    const f = await seed({ kiwiAt, wait: closing });
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const board = await readBoardQueuedComments({ executor: db, issue: issue!, activeRun: run!,
      actor: { actorType: "user", actorId: f.userId, agentId: null, runId: null, agentApiKeyId: null } });
    expect(board.entries.find(entry => entry.comment.id === f.kiwiId)?.automaticHold).toBe(hold);
    expect(await attempt(f.scope)).toBe(sent);
  }, 60_000);

  // "Answer this message now" names one message. The others keep their place until its reply is there.
  it("a message saved after an opening that the person had answered on its own waits for the next reply", async () => {
    const f = await seed({ kiwiAt: -100, wait: closing });
    await db.update(issueComments).set({ chatDeliveryIntent: { mode: "interrupt", runId: randomUUID(), revision: randomUUID(), state: "pending" } }).where(eq(issueComments.id, f.alphaId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const board = await readBoardQueuedComments({ executor: db, issue: issue!, activeRun: run!,
      actor: { actorType: "user", actorId: f.userId, agentId: null, runId: null, agentApiKeyId: null } });
    expect(board.entries.find(entry => entry.comment.id === f.kiwiId)?.automaticHold).toBe("next_run");
    expect(await attempt(f.scope)).toBe("not_sent");
  }, 60_000);

  it("the opening itself is not sent a second time when a waiting request still names it", async () => {
    const f = await seed({ kiwiAt: -100 });
    await db.update(agentWakeupRequests).set({ payload: sql`replace(${agentWakeupRequests.payload}::text, ${f.kiwiId}, ${f.alphaId})::jsonb` })
      .where(eq(agentWakeupRequests.companyId, f.companyId));
    expect(await attempt(f.scope)).toBe("not_sent");
  }, 60_000);

  it("a message saved after the opening waits when the run names no message of its own", async () => {
    const f = await seed({ kiwiAt: -100, wait: closing });
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, taskId: f.issueId } }).where(eq(heartbeatRuns.id, f.runId));
    expect(await attempt(f.scope)).toBe("not_sent");
  }, 60_000);

  // (b) No active turn at the save: nothing is sent. Its turn starts; the next tool boundary retries and sends it.
  it("sends a steer that had no active turn at the save once a tool boundary retries it", async () => {
    const f = await seed({ activeTurn: false });
    expect(await attempt(f.scope)).toBe("not_sent");
    await f.startTurn();
    const { createKeyedTrailingThrottle, isToolCompletedEvent } = await import("../services/native-runtime/steering-retry-trigger.js");
    // A tool call that completes is a tool boundary of the live turn; an agent message is not.
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "agentMessage" } })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "steering_acknowledgement" } })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "turn.started", payload: {} })).toBe(false);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "commandExecution" } })).toBe(true);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "builtinToolCall" } })).toBe(true);
    expect(isToolCompletedEvent({ eventType: "item.completed", payload: { kind: "dynamicToolCall" } })).toBe(true);
    // Two more events in the same window fold into one trailing attempt; another issue is independent.
    const runs: string[] = [];
    const trailing = Promise.withResolvers<string | undefined>();
    const retry = createKeyedTrailingThrottle(150, key => {
      runs.push(key);
      if (key === f.issueId && runs.length > 1) trailing.resolve(attempt(f.scope));
    });
    retry(f.issueId); retry(f.issueId); retry(f.issueId); retry("other");
    expect(runs).toEqual([f.issueId, "other"]);
    expect(await trailing.promise).toBe("steering_temporarily_unavailable");
    expect(runs).toEqual([f.issueId, "other", f.issueId]);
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
});
