import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, agentTaskSessions, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { unansweredHandedInputs } from "../services/conversation-owed-input.js";
import { settleConversationTurn } from "../services/agent-conversations.js";
import { mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person's message steered into a running chat turn is ACKNOWLEDGED by the provider, and the message's own wake is cancelled at the ACK. If the run then ends with no reply that
// COVERS the message (a reply the run saved AFTER the ACK in the same turn), nothing owns the message any more: no reply, and no wake. The run's end must leave exactly ONE live
// delivery for it (the wake released once, in the kept conversation); a covered message must leave none.
// Real PostgreSQL; the wake queue's own release (the drain that promotes the next deferred wake) is what runs.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a steered message whose run ends without a reply that covers it", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("steered-wake-kept-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /**
   * A chat run that opened on ALPHA, with KIWI steered into its turn: the ACK is recorded on the run and KIWI's wake is cancelled, as the ACK leaves them. `end` says how the run ended and
   * `reply` when (if at all) the run saved a reply relative to the ACK.
   */
  async function ended(input: { status: "succeeded" | "failed" | "cancelled"; reply?: "after_ack" | "before_ack" | "none"; waiting?: boolean;
    duringTool?: boolean; secondFinal?: boolean; receipt?: boolean; batch?: boolean; noNote?: boolean; laterTurn?: boolean;
    attribution?: "omitted" | "empty" | "malformed" | "opening" | "progress" | "other_turn" | "early_final" | "wrong_source" | "no_entry" | "steer_only" }) {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID();
    const t0 = new Date(Date.now() - 600_000);
    const at = (seconds: number) => new Date(t0.getTime() + seconds * 1000);
    await db.insert(companies).values({ id: companyId, name: "Steered", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    const alphaId = randomUUID(), kiwiId = randomUUID();
    await db.insert(issueComments).values({ id: alphaId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "ALPHA", createdAt: at(-30) });
    await db.insert(issueComments).values({ id: kiwiId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "KIWI", createdAt: at(30) });
    const ackAt = at(60);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: input.status, runtimeMode: "native", nativeIssueId: issue!.id,
      invocationSource: "on_demand", createdAt: t0, startedAt: t0, finishedAt: at(120),
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: alphaId, wakeCommentIds: input.batch ? [alphaId, randomUUID()] : [alphaId], conversationSessionGeneration: issue!.conversationSessionGeneration },
      resultJson: {} });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "committed" });
    if (input.duringTool) {
      const event = { companyId, runId, agentId };
      if (input.laterTurn) await db.insert(heartbeatRunEvents).values({ ...event, seq: 0, eventType: "turn.started",
        createdAt: t0, payload: { prpEvent: { turnId: "prior-turn" } } });
      const tool = { turnId: "turn-1", itemId: "call-1", payload: { kind: "builtinToolCall" } };
      await db.insert(heartbeatRunEvents).values([
        { ...event, seq: 1, eventType: "turn.started", createdAt: at(1), payload: { prpEvent: { turnId: "turn-1" } } },
        { ...event, seq: 2, eventType: "item.started", createdAt: at(2), payload: { prpEvent: {
          turnId: "turn-1", itemId: "turn-1:input:opening", payload: { kind: "userMessage" } } } },
        { ...event, seq: 3, eventType: "item.started", createdAt: at(5), payload: { prpEvent: tool } },
        { ...event, seq: 90, eventType: "item.completed", createdAt: at(55), payload: { prpEvent: tool } },
        { ...event, seq: 91, eventType: "item.completed", createdAt: ackAt, sourceEventId: `${runId}:ack`, payload: { prpEvent: {
          turnId: "turn-1", itemId: `turn-1:steer:${kiwiId}`, payload: { kind: "steering_acknowledgement" } } } },
      ]);
    }
    // KIWI's own wake, as the ACK leaves it.
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "cancelled", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(30), finishedAt: ackAt,
      idempotencyKey: `conversation-comment:${kiwiId}`,
      payload: { issueId: issue!.id, commentId: kiwiId, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
        wakeReason: "issue_commented", commentId: kiwiId, wakeCommentId: kiwiId, wakeCommentIds: [kiwiId] } } }).returning();
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [kiwiId]: { status: "acknowledged", queueId: wake!.id, turnId: "turn-1",
      acknowledgedAt: ackAt.toISOString(), afterEventSeq: 91,
      ...(input.duringTool && !input.noNote ? { combinedOpeningId: alphaId } : {}) } } } }).where(eq(heartbeatRuns.id, runId));
    if (input.reply && input.reply !== "none") {
      const [reply] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "agent", authorAgentId: agentId, createdByRunId: runId,
        body: input.attribution === "progress" ? "Still working" : input.duringTool ? "ALPHA and KIWI" : "an answer", createdAt: input.reply === "after_ack" ? at(90) : at(45) }).returning();
      const shape = input.attribution;
      const answers = shape === "omitted" ? undefined : shape === "empty" ? [] : shape === "malformed" ? kiwiId
        : shape === "opening" ? [alphaId] : shape === "steer_only" ? [kiwiId] : [alphaId, kiwiId];
      const sourceEventId = `${runId}:final`;
      if (shape !== "no_entry") await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 92,
        eventType: "item.started", sourceEventId: `${runId}:input`, createdAt: at(61),
        payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${kiwiId}`, payload: { kind: "userMessage" } } } });
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: shape === "early_final" ? 90 : 93,
        eventType: "item.completed", sourceEventId, createdAt: at(62),
        payload: { prpEvent: { turnId: shape === "other_turn" ? "turn-2" : "turn-1", itemId: "turn-1:final",
          payload: { kind: "agentMessage", channel: "final", answers } } } });
      if (input.secondFinal) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 89,
        eventType: "item.completed", sourceEventId: `${runId}:earlier`, createdAt: at(54), payload: { prpEvent: {
          turnId: "turn-1", itemId: "turn-1:earlier", payload: { kind: "agentMessage", channel: "final", answers: [] } } } });
      const evidence = { ...(input.receipt ? { continuousReplies: { final: { commentId: reply!.id, questionCommentIds: [kiwiId] } } } : {}),
        presentationDecision: { chosenSource: "final_agent_message", commentId: reply!.id,
        sourceEventId: shape === "wrong_source" ? `${runId}:other` : sourceEventId },
        ...(shape === "progress" ? { semanticToolReceipts: { r: { operationId: "report_progress", result: { commentId: reply!.id } } } } : {}) };
      await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify(evidence)}::jsonb` })
        .where(eq(heartbeatRuns.id, runId));
    }
    // The run ended 'waiting' on a card it made: the chat is parked, as the product leaves it.
    if (input.waiting) await db.update(issues).set({ status: "in_review", conversationState: "waiting" }).where(eq(issues.id, issue!.id));
    const release = createWakeQueue(db, {
      resolveResponsibleUserId: async () => userId,
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup: async () => (await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issue!.id)))[0]?.sessionDisplayId ?? null,
      wakeAdmissionHelpers: { filterZombieCoalesceTarget: async (_tx: unknown, run: unknown) => run as never,
        mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: async () => undefined, escalateStrandedRecoveryIssueInPlace: async () => undefined },
    } as never).releaseIssueExecution;
    const end = () => release({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
    /** What owns this question now: its live wake or a run started for it. */
    const deliveries = async (id = kiwiId) => {
      const wakes = await db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue!.id}`,
          sql`(${agentWakeupRequests.payload}->>'commentId' = ${id} or ${agentWakeupRequests.payload}->'_paperclipWakeContext'->'wakeCommentIds' ? ${id})`));
      const live = wakes.filter(row => ["queued", "deferred_issue_execution", "claimed"].includes(row.status));
      const startedRuns = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        sql`${heartbeatRuns.id} <> ${runId}`, sql`(${heartbeatRuns.contextSnapshot}->'wakeCommentIds' ? ${id} or ${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${id})`));
      return { live: live.length, runs: startedRuns.length, all: wakes.length, wakeId: wake!.id };
    };
    /** The chat's own settlement of the turn (what the run's end does for the conversation state). */
    const settle = async () => {
      const [row] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status, contextSnapshot: heartbeatRuns.contextSnapshot })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      await settleConversationTurn(db, row!);
      const [state] = await db.select({ status: issues.status, conversationState: issues.conversationState }).from(issues).where(eq(issues.id, issue!.id));
      return state!;
    };
    return { end, deliveries, settle, alphaId, kiwiId, runId, companyId, issueId: issue!.id };
  }

  // A promoted wake is consumed into the run started for it: count the run when there is one, else the live wake.
  const owners = (d: { live: number; runs: number }) => (d.runs > 0 ? d.runs : d.live);

  it.each(["succeeded", "failed", "cancelled"] as const)("a %s run with the message acknowledged and no reply leaves exactly one delivery for it", async status => {
    const f = await ended({ status, reply: "none" });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a run that ends waiting on its own card, with the message acknowledged and no reply, still leaves exactly one delivery for it", async () => {
    const f = await ended({ status: "succeeded", reply: "none", waiting: true });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a reply the run saved BEFORE the acknowledgement does not cover the message (it was written without seeing it)", async () => {
    const f = await ended({ status: "succeeded", reply: "before_ack" });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it.each(["omitted", "empty", "malformed", "opening", "progress", "other_turn", "early_final", "wrong_source", "no_entry"] as const)(
    "a later comment without exact final attribution (%s) leaves KIWI pending with one wake", async attribution => {
      const f = await ended({ status: "succeeded", reply: "after_ack", attribution });
      const state = await f.settle();
      await f.end();
      await f.end();
      expect({ state, owners: owners(await f.deliveries()) }).toMatchObject({
        state: { status: "in_progress", conversationState: "active" }, owners: 1,
      });
    }, 60_000);

  it("a presented final that names KIWI after its entry covers it without a second delivery", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack" });
    await f.end();
    expect(owners(await f.deliveries())).toBe(0);
  }, 60_000);

  it("the run's end releases the message ONCE: ending it again adds no delivery", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    await f.end();
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("does not replay ALPHA when KIWI arrives during a tool and the one combined final lists the steer", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack", attribution: "steer_only", duringTool: true });
    const state = await f.settle();
    const owed = await unansweredHandedInputs(db, f.companyId, f.issueId, [f.alphaId, f.kiwiId]);
    await f.end();
    await f.end();
    expect({ state, alpha: owners(await f.deliveries(f.alphaId)), kiwi: owners(await f.deliveries()), owed }).toEqual({
      state: { status: "in_review", conversationState: "waiting" }, alpha: 0, kiwi: 0, owed: [],
    });
  }, 60_000);

  it.each(["two finals", "exact receipt", "batch", "no combined instruction", "later turn", "failed", "cancelled"] as const)(
    "does not extend KIWI's credit to ALPHA for %s", async shape => {
    const f = await ended({ status: shape === "failed" || shape === "cancelled" ? shape : "succeeded",
      reply: "after_ack", attribution: "steer_only", duringTool: true, noNote: shape === "no combined instruction",
      laterTurn: shape === "later turn", secondFinal: shape === "two finals", receipt: shape === "exact receipt", batch: shape === "batch" });
    expect(await unansweredHandedInputs(db, f.companyId, f.issueId, [f.alphaId, f.kiwiId])).toEqual([f.alphaId]);
    await f.end();
    expect([owners(await f.deliveries(f.alphaId)), owners(await f.deliveries())]).toEqual([1, 0]);
  }, 60_000);

  it("a final naming only KIWI without an opening entry leaves the opening ALPHA actionable and does not redeliver KIWI", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack", attribution: "steer_only" });
    const state = await f.settle();
    await f.end();
    await f.end();
    expect({ state, alpha: owners(await f.deliveries(f.alphaId)), kiwi: owners(await f.deliveries()) }).toEqual({
      state: { status: "in_progress", conversationState: "active" }, alpha: 1, kiwi: 0,
    });
  }, 60_000);

  it("a final naming ALPHA and KIWI settles the chat to waiting", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack" });
    expect(await f.settle()).toMatchObject({ status: "in_review", conversationState: "waiting" });
    await f.end();
    expect(owners(await f.deliveries(f.alphaId))).toBe(0);
  }, 60_000);

  it("a reply saved before the acknowledgement leaves the steered message pending: the chat keeps working", async () => {
    const f = await ended({ status: "succeeded", reply: "before_ack" });
    expect(await f.settle()).toMatchObject({ status: "in_progress", conversationState: "active" });
  }, 60_000);
});
