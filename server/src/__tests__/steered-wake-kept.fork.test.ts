import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, agentTaskSessions, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { conversationOwedInputs } from "../services/conversation-owed-input.js";
import { steeredInputDeliveryRecords } from "../services/queued-comment-delivery.js";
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
  async function ended(input: { status: "succeeded" | "failed" | "cancelled"; reply?: "after_ack" | "before_ack" | "late_save_early_write" | "progress_note" | "failure_notice" | "none"; waiting?: boolean; second?: boolean; noEntryEvent?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "local-board", runId = randomUUID();
    const t0 = new Date(Date.now() - 600_000);
    const at = (seconds: number) => new Date(t0.getTime() + seconds * 1000);
    await db.insert(companies).values({ id: companyId, name: "Steered", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coordinator", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    const alphaId = randomUUID(), kiwiId = randomUUID();
    await db.insert(issueComments).values({ id: alphaId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "ALPHA", createdAt: at(-30) });
    await db.insert(issueComments).values({ id: kiwiId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "KIWI", createdAt: at(30), updatedAt: at(30) });
    // A second message sent while the run works merges into the SAME deferred wake as the first (one wake, two comment ids): both are steered in under that one queue id.
    const plumId = randomUUID();
    if (input.second) await db.insert(issueComments).values({ id: plumId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId, body: "PLUM", createdAt: at(35), updatedAt: at(35) });
    const ackAt = at(60);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: input.status, runtimeMode: "native", nativeIssueId: issue!.id,
      invocationSource: "on_demand", createdAt: t0, startedAt: t0, finishedAt: at(120),
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: alphaId, wakeCommentIds: [alphaId], conversationSessionGeneration: issue!.conversationSessionGeneration },
      resultJson: {} });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: issue!.id, phase: "committed" });
    // KIWI's own wake, as the ACK leaves it.
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
      status: "cancelled", requestedByActorType: "user", requestedByActorId: userId, requestedAt: at(30), finishedAt: ackAt,
      idempotencyKey: `conversation-comment:${kiwiId}`,
      payload: { issueId: issue!.id, commentId: input.second ? plumId : kiwiId, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id, source: "issue.comment",
        wakeReason: "issue_commented", commentId: kiwiId, wakeCommentId: input.second ? plumId : kiwiId, wakeCommentIds: input.second ? [plumId] : [kiwiId] } } }).returning();
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [kiwiId]: { status: "acknowledged", queueId: wake!.id, turnId: "turn-1",
      acknowledgedAt: ackAt.toISOString(), afterEventSeq: 91 },
      ...(input.second ? { [plumId]: { status: "acknowledged", queueId: wake!.id, turnId: "turn-1", acknowledgedAt: ackAt.toISOString(), afterEventSeq: 92 } } : {}) } } }).where(eq(heartbeatRuns.id, runId));
    // The run's own events, as the Pi driver writes them: the steered message ENTERS the turn (item.started, a userMessage item named '<turn>:input:<comment>'), and a final reply is an
    // agentMessage item.completed on the final channel. Their ORDER says which reply the model wrote after it read the message; the comment's save time does not.
    const event = (seq: number, eventType: string, payload: Record<string, unknown>, itemId: string, secondsAfterStart: number) => db.insert(heartbeatRunEvents).values({
      companyId, runId, agentId, seq, eventType, sourceEventId: `${runId}:${seq}`, createdAt: at(secondsAfterStart),
      payload: { prpEvent: { turnId: "turn-1", itemId, payload } } });
    await event(1, "turn.started", {}, "turn-1", 1);
    const entered = (seq: number) => event(seq, "item.started", { kind: "userMessage" }, `turn-1:input:${kiwiId}`, 61);
    const finalMessage = (seq: number) => event(seq, "item.completed", { kind: "agentMessage", channel: "final" }, "turn-1:final", 62);
    if (input.noEntryEvent) { if (input.reply === "after_ack") await finalMessage(2); }
    else if (input.reply === "after_ack") { await entered(2); await finalMessage(3); }
    else if (input.reply === "before_ack" || input.reply === "late_save_early_write") { await finalMessage(2); await entered(3); }
    else await entered(2);
    if (input.second) await event(9, "item.started", { kind: "userMessage" }, `turn-1:input:${plumId}`, 61);
    if (input.reply && input.reply !== "none") {
      const [saved] = await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "agent", authorAgentId: agentId, createdByRunId: runId,
        body: input.reply === "progress_note" ? "Still working on it." : input.reply === "failure_notice" ? "The Pi run failed before it completed." : "an answer", createdAt: input.reply === "before_ack" ? at(45) : at(90) }).returning();
      // A progress note is written through the report_progress receipt: a status line, not the answer.
      if (input.reply === "progress_note") await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ semanticToolReceipts: {
        r1: { operationId: "report_progress", result: { commentId: saved!.id } } } })}::jsonb` }).where(eq(heartbeatRuns.id, runId));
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
    /** Another run of the same company ends (its own release is what retries a failed one). */
    const endOther = async () => {
      const otherId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: otherId, companyId, agentId, status: "succeeded", runtimeMode: "native", invocationSource: "on_demand", startedAt: t0, finishedAt: at(130) });
      await release({ companyId, runId: otherId, now: new Date(), suppressImmediateRecovery: true });
    };
    /** What owns KIWI now: a live (not cancelled/skipped/failed) wake that names it, or a run that was started for it. */
    const deliveries = async (commentId = kiwiId) => {
      const wakes = await db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status }).from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue!.id}`,
          sql`(${agentWakeupRequests.payload}->>'commentId' = ${commentId} or ${agentWakeupRequests.payload}->'_paperclipWakeContext'->'wakeCommentIds' ? ${commentId})`));
      const live = wakes.filter(row => !["cancelled", "skipped", "failed"].includes(row.status));
      const startedRuns = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        sql`${heartbeatRuns.id} <> ${runId}`, sql`${heartbeatRuns.contextSnapshot}->'wakeCommentIds' ? ${commentId} or ${heartbeatRuns.contextSnapshot}->>'wakeCommentId' = ${commentId}`));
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
    return { end, endOther, deliveries, settle, kiwiId, plumId, runId, agentId, companyId, issueId: issue!.id };
  }

  // A promoted wake is consumed into the run started for it: count the run when there is one, else the live wake.
  const owners = (d: { live: number; runs: number }) => (d.runs > 0 ? d.runs : d.live);

  it("two messages steered in under ONE merged wake, the run ending succeeded without a reply: each message keeps exactly one delivery", async () => {
    const f = await ended({ status: "succeeded", reply: "none", second: true });
    await f.end();
    expect({ kiwi: owners(await f.deliveries(f.kiwiId)), plum: owners(await f.deliveries(f.plumId)) }).toEqual({ kiwi: 1, plum: 1 });
  }, 60_000);

  it("a release that failed is retried at the next run end, and its failure mark is dropped once it succeeds", async () => {
    const f = await ended({ status: "succeeded", reply: "none" });
    // The release at this run's end failed: only the failure mark was written, the wake is still cancelled.
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ steeredWakeReleaseFailure: { at: new Date().toISOString(), message: "connection reset" } })}::jsonb` })
      .where(eq(heartbeatRuns.id, f.runId));
    expect(owners(await f.deliveries())).toBe(0);
    // Another run of the company ends: the retry runs first.
    await f.endOther();
    expect(owners(await f.deliveries())).toBe(1);
    const [run] = await db.select({ resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run!.resultJson).not.toHaveProperty("steeredWakeReleaseFailure");
    expect(run!.resultJson).toHaveProperty("steeredWakeReleases");
  }, 60_000);

  it("two messages under one merged wake, the run's reply covering only the first: the second keeps its delivery", async () => {
    const f = await ended({ status: "succeeded", reply: "none", second: true });
    // The first message's exact reply receipt covers it; the second has none.
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies: { r1: { commentId: randomUUID(), questionCommentIds: [f.kiwiId] } } })}::jsonb` })
      .where(eq(heartbeatRuns.id, f.runId));
    await f.end();
    expect(owners(await f.deliveries(f.plumId))).toBe(1);
  }, 60_000);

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

  it("a final the model wrote BEFORE the message entered its turn does not cover it, even if the reply was saved after the acknowledgement", async () => {
    const f = await ended({ status: "succeeded", reply: "late_save_early_write" });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("after the release, no passive handback counts the message as delivered, and a chat restart still owes it", async () => {
    // A reply the run saved BEFORE the acknowledgement: the run received the message, but that reply does not answer it.
    const f = await ended({ status: "succeeded", reply: "before_ack" });
    const scope = { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, commentIds: [f.kiwiId] };
    expect((await steeredInputDeliveryRecords(db, scope)).length).toBe(1);
    expect((await conversationOwedInputs(db, f.companyId, [f.issueId])).get(f.issueId)?.commentId).toBeUndefined();
    await f.end();
    expect(await steeredInputDeliveryRecords(db, scope)).toEqual([]);
    expect((await conversationOwedInputs(db, f.companyId, [f.issueId])).get(f.issueId)?.commentId).toBe(f.kiwiId);
  }, 60_000);

  it("the server's own failure notice, saved after the acknowledgement, is not an answer: the message keeps one delivery", async () => {
    const f = await ended({ status: "failed", reply: "failure_notice" });
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ failureCause: "provider_process_killed" })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a message that never entered the turn is not covered by any reply of the run", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack", noEntryEvent: true });
    await f.end();
    expect(owners(await f.deliveries())).toBe(1);
  }, 60_000);

  it("a progress note saved after the acknowledgement is not an answer: the message keeps one delivery, with or without an entry event", async () => {
    for (const noEntryEvent of [false, true]) {
      const f = await ended({ status: "succeeded", reply: "progress_note", noEntryEvent });
      await f.end();
      expect(owners(await f.deliveries()), `noEntryEvent=${noEntryEvent}`).toBe(1);
    }
  }, 60_000);

  it("a progress note does not settle the chat: the steered message is still pending", async () => {
    const f = await ended({ status: "succeeded", reply: "progress_note" });
    expect(await f.settle()).toMatchObject({ status: "in_progress", conversationState: "active" });
  }, 60_000);

  it("a reply saved AFTER the acknowledgement covers it: no second delivery (never answered twice)", async () => {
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

  // The chat's state after the turn: a later message stays 'pending' (the chat keeps working) unless the run saved an exact reply to it. One reply saved AFTER the acknowledgement answers every
  // message acknowledged before it, so the chat waits for the person; a reply saved BEFORE the acknowledgement answers nothing new.
  it("one reply saved after the acknowledgement settles the chat to waiting: the steered message is not left pending", async () => {
    const f = await ended({ status: "succeeded", reply: "after_ack" });
    expect(await f.settle()).toMatchObject({ status: "in_review", conversationState: "waiting" });
  }, 60_000);

  it("a reply saved before the acknowledgement leaves the steered message pending: the chat keeps working", async () => {
    const f = await ended({ status: "succeeded", reply: "before_ack" });
    expect(await f.settle()).toMatchObject({ status: "in_progress", conversationState: "active" });
  }, 60_000);
});
