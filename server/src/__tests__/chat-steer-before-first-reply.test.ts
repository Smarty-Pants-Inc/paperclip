import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { createBoardQueuedCommentSteering, findAutomaticSteeringHead, readBoardQueuedComments } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { automaticSteeringInput } from "../modules/wake-queue/adapters/automatic-comment-steering.js";
import { createQueuedCommentQueue } from "../modules/wake-queue/index.js";
import { externalObjectService } from "../services/external-objects.js";
import { issueReferenceService } from "../services/issue-references.js";
import { FIRST_TURN_QUEUED_INPUT_KEY, FIRST_TURN_QUEUED_INPUT_SCHEMA } from "../services/native-runtime/first-turn-queued-input.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The recorded take (two fresh agents, no Pause): ALPHA wakes a run; KIWI is sent 17 s later, while the run is
// still starting. A chat's opening never batches later messages, so the opening was sealed without KIWI
// (first-turn receipt with no comments, 57 s after the run was created). KIWI was then steered into the turn 2 s
// after it started, the turn's one reply answered only KIWI, and that reply was recorded as satisfying the run
// ALPHA woke; the chat's owed-input read looks only at the newest message (KIWI, answered), so ALPHA got no reply
// and no further wake. The same holds for any message steered in before the run's first reply.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a chat message sent before the run's first reply", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("chat-startup-steer-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /** One chat (or task) whose run ALPHA woke (or, with `woken: false`, a run no message woke), its opening sealed
   * 57 s after the run was created, KIWI sent `kiwiAfterMs` after it, and the run's reply at `replyAfterMs`. */
  async function seed(input: { chat?: boolean; woken?: boolean; kiwiAfterMs: number; replyAfterMs?: number; laterAfterMs?: number }) {
    const chat = input.chat ?? true, woken = input.woken ?? true;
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
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      invocationSource: "on_demand", createdAt: runCreatedAt, startedAt: runCreatedAt,
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id,
        ...(woken ? { wakeCommentId: alphaId, wakeCommentIds: [alphaId] } : {}),
        [FIRST_TURN_QUEUED_INPUT_KEY]: { schema: FIRST_TURN_QUEUED_INPUT_SCHEMA, runId, wakeupRequestIds: [],
          commentIds: [], interactionIds: [], claimedAt: at(57_000).toISOString() } } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    if (input.replyAfterMs !== undefined) await db.insert(issueComments).values({ companyId, issueId: issue!.id,
      authorType: "agent", authorAgentId: agentId, createdByRunId: runId, body: "ALPHA-answer", createdAt: at(input.replyAfterMs) });
    await db.insert(issueComments).values({ id: kiwiId, companyId, issueId: issue!.id, authorType: "user",
      authorUserId: userId, body: "reply with KIWI", createdAt: at(input.kiwiAfterMs) });
    const laterId = randomUUID();
    if (input.laterAfterMs !== undefined) await db.insert(issueComments).values({ id: laterId, companyId, issueId: issue!.id,
      authorType: "user", authorUserId: userId, body: "and LATER", createdAt: at(input.laterAfterMs) });
    // Each message's wake waits behind the run, as chat admission saves it: one receipt per message, never coalesced.
    for (const [commentId, afterMs] of [[kiwiId, input.kiwiAfterMs], [laterId, input.laterAfterMs]] as const) {
      if (afterMs === undefined) continue;
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
        reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
        requestedAt: at(afterMs), idempotencyKey: `conversation-comment:${commentId}`,
        payload: { issueId: issue!.id, commentId, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id,
          source: "issue.comment", wakeReason: "issue_commented", commentId, wakeCommentId: commentId,
          wakeCommentIds: [commentId] } } });
    }
    const [current] = await db.select().from(issues).where(eq(issues.id, issue!.id));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return { issue: current!, run: run!, kiwiId, laterId };
  }
  const head = (f: Awaited<ReturnType<typeof seed>>) => findAutomaticSteeringHead(db, f.issue, f.run, false);

  // Held: it runs on its own after this run. The recorded timing first (17 s; the opening sealed at 57 s), then a
  // message between the seal and the turn's start, then one during the turn before any reply.
  it.each([17_000, 57_500, 70_000])("holds a chat message sent %i ms after the run was created, before its first reply",
    async kiwiAfterMs => {
      const f = await seed({ kiwiAfterMs });
      const found = await head(f);
      console.info("chat steer head before the first reply:", kiwiAfterMs, JSON.stringify(found));
      expect(found).toBeNull();
    }, 60_000);

  // What must still work: once the run has replied, a later message keeps its steer; a chat run no message woke
  // keeps today's line (the run's creation); a task's message keeps today's handling.
  it("still steers a chat message sent after the run's first reply", async () => {
    const f = await seed({ kiwiAfterMs: 90_000, replyAfterMs: 80_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);

  it("keeps a message sent before the first reply held after the reply", async () => {
    const f = await seed({ kiwiAfterMs: 70_000, replyAfterMs: 80_000 });
    expect(await head(f)).toBeNull();
  }, 60_000);

  it("keeps the line at the run's creation for a chat run that no message woke", async () => {
    const f = await seed({ woken: false, kiwiAfterMs: 17_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);

  // A person's Steer waits for the first reply too: steered in before it, the turn's one reply is credited to both
  // messages even when it answers only the steered one. The board mutation is driven as the Steer route drives it
  // (requireQueueHead). No live provider session exists here, so a Steer that passes the queue checks would then be
  // refused by delivery; what matters is which check refuses it.
  it("holds a person's Steer of a chat message the fence holds until the first reply, and refuses it automatically", async () => {
    const f = await seed({ kiwiAfterMs: 70_000 });
    const actor = { actorType: "user" as const, actorId: "local-board", agentId: null, runId: null, agentApiKeyId: null };
    const board = await readBoardQueuedComments({ executor: db, issue: f.issue, activeRun: f.run, actor });
    const input = { issue: f.issue, actor, queueId: board.queueId!, commentId: f.kiwiId, targetRunId: f.run.id,
      revision: board.revision };
    const code = (error: unknown) => (error as { code?: string; details?: { code?: string } }).code
      ?? (error as { details?: { code?: string } }).details?.code ?? String(error);
    const manualRefusal = await createBoardQueuedCommentSteering(db, { requireQueueHead: true })(input).then(() => null,
      (error: { message?: string }) => error);
    const manual = manualRefusal ? code(manualRefusal) : "accepted";
    const automatic = await createBoardQueuedCommentSteering(db, { requireQueueHead: true })({ ...input, automatic: true })
      .then(() => "accepted", code);
    // The background worker's own request (automatic-comment-steering.ts), with the options it sends, is refused at
    // the locked recheck too: it is automatic on every hop.
    const worker = await createBoardQueuedCommentSteering(db, { requireQueueHead: true, includeAnswersInQueueHead: true })(
      automaticSteeringInput(input)).then(() => "accepted", code);
    process.stdout.write(`STEER_HELD ${JSON.stringify({ manual, automatic, worker })}\n`);
    expect(worker).toBe("queued_comment_order_mismatch");
    // The person's Steer is refused by the first-reply hold under the queue lock, not by delivery.
    expect(manual).toBe("steering_temporarily_unavailable");
    expect(manualRefusal?.message).toBe("The agent has not replied yet. This message stays queued for its next turn.");
    expect(automatic).toBe("queued_comment_order_mismatch");
  }, 60_000);

  // The board read says so: a held message is not shown as joining this reply (a plain Send's optimistic
  // "Sending into this reply"), and a message after the first reply is not marked.
  it("marks the held message on the board read, and only that one", async () => {
    const actor = { actorType: "user" as const, actorId: "local-board", agentId: null, runId: null, agentApiKeyId: null };
    const held = await seed({ kiwiAfterMs: 70_000 });
    const heldBoard = await readBoardQueuedComments({ executor: db, issue: held.issue, activeRun: held.run, actor });
    process.stdout.write(`BOARD_HELD ${JSON.stringify(heldBoard.entries.map(entry => ({ id: entry.comment.id === held.kiwiId
      ? "KIWI" : entry.comment.id, automaticHold: entry.automaticHold ?? null })))}\n`);
    expect(heldBoard.entries.find(entry => entry.comment.id === held.kiwiId)).toMatchObject({ automaticHold: "next_run" });
    const after = await seed({ kiwiAfterMs: 90_000, replyAfterMs: 80_000 });
    const afterBoard = await readBoardQueuedComments({ executor: db, issue: after.issue, activeRun: after.run, actor });
    expect(afterBoard.entries.find(entry => entry.comment.id === after.kiwiId)?.automaticHold).toBeUndefined();
    // After the reply, a message queued behind the held one is not sent into the reply either: nothing overtakes
    // the held message. The board says so for both.
    const backlog = await seed({ kiwiAfterMs: 70_000, replyAfterMs: 80_000, laterAfterMs: 90_000 });
    expect(await findAutomaticSteeringHead(db, backlog.issue, backlog.run, false)).toBeNull();
    const backlogBoard = await readBoardQueuedComments({ executor: db, issue: backlog.issue, activeRun: backlog.run, actor });
    process.stdout.write(`BOARD_BACKLOG ${JSON.stringify(backlogBoard.entries.map(entry => ({ id: entry.comment.id === backlog.kiwiId
      ? "KIWI" : entry.comment.id === backlog.laterId ? "LATER" : entry.comment.id, automaticHold: entry.automaticHold ?? null })))}\n`);
    expect(backlogBoard.entries.find(entry => entry.comment.id === backlog.kiwiId)).toMatchObject({ automaticHold: "next_run" });
    expect(backlogBoard.entries.find(entry => entry.comment.id === backlog.laterId)).toMatchObject({ automaticHold: "behind_held" });
    // Parked input left out of the opening keeps its steer, so the board does not call it held either.
    const parked = await seed({ kiwiAfterMs: 70_000 });
    await db.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} || '{"preDispatchInputOnly": true}'::jsonb` })
      .where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${parked.kiwiId}`));
    const parkedBoard = await readBoardQueuedComments({ executor: db, issue: parked.issue, activeRun: parked.run, actor });
    expect(parkedBoard.entries.find(entry => entry.comment.id === parked.kiwiId)?.automaticHold).toBeUndefined();
    expect(await findAutomaticSteeringHead(db, parked.issue, parked.run, false)).toMatchObject({ commentId: parked.kiwiId });
  }, 60_000);

  // An edit of the held message answers with the queue the chat then shows. The route passes only the issue's four
  // queue fields, so the answer must still carry the hold (else the row says it joins this turn).
  it("keeps the hold on the queue an edit of the held message returns", async () => {
    const actor = { actorType: "user" as const, actorId: "local-board", agentId: null, runId: null, agentApiKeyId: null };
    const f = await seed({ kiwiAfterMs: 70_000 });
    const queues = createQueuedCommentQueue(db, {
      syncCommentReferences: (commentId, tx) => issueReferenceService(db).syncComment(commentId, tx),
      deleteCommentReferenceSource: (commentId, tx) => issueReferenceService(db).deleteCommentSource(commentId, tx),
      syncCommentExternalObjectsSafely: (commentId, tx) => externalObjectService(db, { enabled: false }).syncCommentSafely(commentId, tx),
    });
    const board = await readBoardQueuedComments({ executor: db, issue: f.issue, activeRun: f.run, actor });
    const { queue } = await queues.editQueuedComment({ issue: { id: f.issue.id, companyId: f.issue.companyId,
      assigneeAgentId: f.issue.assigneeAgentId, executionRunId: f.issue.executionRunId ?? null }, actor,
      commentId: f.kiwiId, queueId: board.queueId!, revision: board.revision, body: "reply with KIWI, edited", now: new Date() });
    process.stdout.write(`EDIT_HELD ${JSON.stringify({ revision: board.revision, entries: queue.entries.map(entry => ({ id: entry.comment.id ===
      f.kiwiId ? "KIWI" : entry.comment.id, body: entry.comment.body, automaticHold: entry.automaticHold ?? null })) })}\n`);
    expect(queue.entries.find(entry => entry.comment.id === f.kiwiId)).toMatchObject({
      comment: { body: "reply with KIWI, edited" }, automaticHold: "next_run" });
  }, 60_000);

  it("still steers a task's message sent while its run was starting", async () => {
    const f = await seed({ chat: false, kiwiAfterMs: 17_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);
});
