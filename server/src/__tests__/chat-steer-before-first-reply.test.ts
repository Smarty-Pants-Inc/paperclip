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
// and no further wake. The same holds for any message steered in before the run's first reply. Holding every
// follow-up until the first reply closed that, but it made every follow-up sent during the first reply wait for a
// second run, which breaks steering a follow-up into the answer being written. That hold is switched off
// (HOLD_UNTIL_FIRST_REPLY in queued-comment-board-postgres.ts); these cases pin the steering it restores.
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

  // The hold until the first reply is switched off: a follow-up sent while the run is starting or writing its
  // first reply is steered into that run again, as before the hold. The recorded timing first (17 s; the opening
  // sealed at 57 s), then a message between the seal and the turn's start, then one during the turn.
  it.each([17_000, 57_500, 70_000])("steers a chat follow-up sent %i ms after the run was created, before its first reply",
    async kiwiAfterMs => {
      const f = await seed({ kiwiAfterMs });
      const found = await head(f);
      console.info("chat steer head before the first reply:", kiwiAfterMs, JSON.stringify(found));
      expect(found).toMatchObject({ commentId: f.kiwiId });
    }, 60_000);

  it("still steers a chat message sent after the run's first reply", async () => {
    const f = await seed({ kiwiAfterMs: 90_000, replyAfterMs: 80_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);

  it("steers a follow-up sent before the first reply that is still queued after it", async () => {
    const f = await seed({ kiwiAfterMs: 70_000, replyAfterMs: 80_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);

  // What still holds: a chat message saved before the run was created (the line at the run's creation).
  it("still holds a chat message saved before the run was created", async () => {
    const f = await seed({ kiwiAfterMs: -100 });
    expect(await head(f)).toBeNull();
  }, 60_000);

  it("keeps the line at the run's creation for a chat run that no message woke", async () => {
    const f = await seed({ woken: false, kiwiAfterMs: 17_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);

  // The board mutation driven as the Steer route drives it (requireQueueHead), for a person's Steer, an automatic
  // send and the background worker's own request. No live provider session exists here, so a request that passes
  // every queue check is then refused by delivery: each one reaches delivery.
  it("lets every Steer of a follow-up during the first reply pass the queue checks", async () => {
    const f = await seed({ kiwiAfterMs: 70_000 });
    const actor = { actorType: "user" as const, actorId: "local-board", agentId: null, runId: null, agentApiKeyId: null };
    const board = await readBoardQueuedComments({ executor: db, issue: f.issue, activeRun: f.run, actor });
    const input = { issue: f.issue, actor, queueId: board.queueId!, commentId: f.kiwiId, targetRunId: f.run.id,
      revision: board.revision };
    const code = (error: unknown) => (error as { code?: string; details?: { code?: string } }).code
      ?? (error as { details?: { code?: string } }).details?.code ?? String(error);
    const manual = await createBoardQueuedCommentSteering(db, { requireQueueHead: true })(input).then(() => "accepted", code);
    const automatic = await createBoardQueuedCommentSteering(db, { requireQueueHead: true })({ ...input, automatic: true })
      .then(() => "accepted", code);
    const worker = await createBoardQueuedCommentSteering(db, { requireQueueHead: true, includeAnswersInQueueHead: true })(
      automaticSteeringInput(input)).then(() => "accepted", code);
    process.stdout.write(`STEER_OFF ${JSON.stringify({ manual, automatic, worker })}\n`);
    expect({ manual, automatic, worker }).toEqual({ manual: "steering_temporarily_unavailable",
      automatic: "steering_temporarily_unavailable", worker: "steering_temporarily_unavailable" });
  }, 60_000);

  // The board shows no hold: a follow-up during the first reply, one behind it, and an edit's answer carry no mark.
  it("marks nothing held on the board read or an edit's answer", async () => {
    const actor = { actorType: "user" as const, actorId: "local-board", agentId: null, runId: null, agentApiKeyId: null };
    const during = await seed({ kiwiAfterMs: 70_000 });
    const duringBoard = await readBoardQueuedComments({ executor: db, issue: during.issue, activeRun: during.run, actor });
    const backlog = await seed({ kiwiAfterMs: 70_000, replyAfterMs: 80_000, laterAfterMs: 90_000 });
    const backlogBoard = await readBoardQueuedComments({ executor: db, issue: backlog.issue, activeRun: backlog.run, actor });
    const queues = createQueuedCommentQueue(db, {
      syncCommentReferences: (commentId, tx) => issueReferenceService(db).syncComment(commentId, tx),
      deleteCommentReferenceSource: (commentId, tx) => issueReferenceService(db).deleteCommentSource(commentId, tx),
      syncCommentExternalObjectsSafely: (commentId, tx) => externalObjectService(db, { enabled: false }).syncCommentSafely(commentId, tx),
    });
    const { queue: edited } = await queues.editQueuedComment({ issue: { id: during.issue.id, companyId: during.issue.companyId,
      assigneeAgentId: during.issue.assigneeAgentId, executionRunId: during.issue.executionRunId ?? null }, actor,
      commentId: during.kiwiId, queueId: duringBoard.queueId!, revision: duringBoard.revision, body: "reply with KIWI, edited",
      now: new Date() });
    const marks = [...duringBoard.entries, ...backlogBoard.entries, ...edited.entries].map(entry => entry.automaticHold ?? null);
    process.stdout.write(`BOARD_OFF ${JSON.stringify(marks)}\n`);
    expect(backlogBoard.entries.map(entry => entry.comment.id)).toEqual([backlog.kiwiId, backlog.laterId]);
    expect(edited.entries.find(entry => entry.comment.id === during.kiwiId)?.comment.body).toBe("reply with KIWI, edited");
    expect(marks.every(mark => mark === null)).toBe(true);
    expect(await findAutomaticSteeringHead(db, backlog.issue, backlog.run, false)).toMatchObject({ commentId: backlog.kiwiId });
  }, 60_000);

  it("still steers a task's message sent while its run was starting", async () => {
    const f = await seed({ chat: false, kiwiAfterMs: 17_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);
});
