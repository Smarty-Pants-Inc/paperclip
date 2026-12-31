import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, externalObjectMentions, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { instanceSettingsService } from "../services/instance-settings.js";
import { INSTANCE_SETTINGS_CACHE_TTL_MS } from "../services/instance-settings-cache.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { createBoardQueuedCommentSteering, findAutomaticSteeringHead, readBoardQueuedComments } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { automaticSteeringInput } from "../modules/wake-queue/adapters/automatic-comment-steering.js";
import { createQueuedCommentQueue } from "../modules/wake-queue/index.js";
import { externalObjectService } from "../services/external-objects.js";
import { issueReferenceService } from "../services/issue-references.js";
import { FIRST_TURN_QUEUED_INPUT_KEY, FIRST_TURN_QUEUED_INPUT_SCHEMA } from "../services/native-runtime/first-turn-queued-input.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Decided: the chat first-reply hold comes out. A chat message saved
// after the run was created is steered into the run's first turn; only an opening with more than one input is held
// (D1). This file first held the message (RED for the removal); it now asserts the steer. The recorded take it was
// written for: (two fresh agents, no Pause): ALPHA wakes a run; KIWI is sent 17 s later, while the run is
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

  // Steered (was held): the recorded timing first (17 s; the opening sealed at 57 s), then a message between the
  // seal and the turn's start, then one during the turn before any reply.
  it.each([17_000, 57_500, 70_000])("steers a chat message sent %i ms after the run was created, before its first reply",
    async kiwiAfterMs => {
      const f = await seed({ kiwiAfterMs });
      const found = await head(f);
      console.info("chat steer head before the first reply:", kiwiAfterMs, JSON.stringify(found));
      expect(found).toMatchObject({ commentId: f.kiwiId });
    }, 60_000);

  // What must still work: once the run has replied, a later message keeps its steer; a chat run no message woke
  // keeps today's line (the run's creation); a task's message keeps today's handling.
  it("still steers a chat message sent after the run's first reply", async () => {
    const f = await seed({ kiwiAfterMs: 90_000, replyAfterMs: 80_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);

  it("steers a message sent before the first reply after the reply too (nothing is held for it)", async () => {
    const f = await seed({ kiwiAfterMs: 70_000, replyAfterMs: 80_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);

  // D1: an opening with more than one input is held, whether or not it carries a question: the reply publisher
  // cannot credit one opening final to several questions once a steer joins the turn: a reply that answered only the
  // steered message would leave the opening unanswered.
  it("holds a chat message while the opening has more than one input (a batch, no carried id)", async () => {
    const f = await seed({ kiwiAfterMs: 70_000 });
    const second = randomUUID();
    await db.insert(issueComments).values({ id: second, companyId: f.issue.companyId, issueId: f.issue.id, authorType: "user",
      authorUserId: "local-board", body: "and BETA", createdAt: new Date(f.run.createdAt.getTime() - 100) });
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({
      wakeCommentIds: [...(f.run.contextSnapshot as { wakeCommentIds: string[] }).wakeCommentIds, second] })}::jsonb` })
      .where(eq(heartbeatRuns.id, f.run.id));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    expect(await findAutomaticSteeringHead(db, f.issue, run!, false)).toBeNull();
  }, 60_000);

  it("holds a chat message while the first turn's receipt names more than one opening comment", async () => {
    const f = await seed({ kiwiAfterMs: 70_000 });
    const second = randomUUID();
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({
      [FIRST_TURN_QUEUED_INPUT_KEY]: { schema: FIRST_TURN_QUEUED_INPUT_SCHEMA, runId: f.run.id, wakeupRequestIds: [],
        commentIds: [(f.run.contextSnapshot as { wakeCommentId: string }).wakeCommentId, second], interactionIds: [],
        claimedAt: new Date().toISOString() } })}::jsonb` }).where(eq(heartbeatRuns.id, f.run.id));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.run.id));
    expect(await findAutomaticSteeringHead(db, f.issue, run!, false)).toBeNull();
  }, 60_000);

  it("keeps the line at the run's creation for a chat run that no message woke", async () => {
    const f = await seed({ woken: false, kiwiAfterMs: 17_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);

  // Neither an explicit nor an automatic Steer waits for the first reply.
  // The board mutation is driven as the Steer route drives it (requireQueueHead). No live provider session exists
  // here, so a Steer that passes the queue checks is then refused by delivery; what matters is which check refuses it.
  it("lets a person Steer a chat message, and the worker's automatic steer reaches delivery too", async () => {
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
    // The background worker's own request (automatic-comment-steering.ts), with the options it sends, is refused at
    // the locked recheck too: it is automatic on every hop.
    const worker = await createBoardQueuedCommentSteering(db, { requireQueueHead: true, includeAnswersInQueueHead: true })(
      automaticSteeringInput(input)).then(() => "accepted", code);
    process.stdout.write(`STEER_HELD ${JSON.stringify({ manual, automatic, worker })}\n`);
    // Every steer clears the queue checks and reaches delivery, which only the missing live session refuses
    // (before the removal the automatic ones were refused here with queued_comment_order_mismatch).
    expect(worker).toBe("steering_temporarily_unavailable");
    expect(manual).toBe("steering_temporarily_unavailable");
    expect(automatic).toBe("steering_temporarily_unavailable");
  }, 60_000);

  // The board no longer marks these messages for the next run.
  it("marks no chat message held on the board read (the first-reply hold is gone)", async () => {
    const actor = { actorType: "user" as const, actorId: "local-board", agentId: null, runId: null, agentApiKeyId: null };
    const held = await seed({ kiwiAfterMs: 70_000 });
    const heldBoard = await readBoardQueuedComments({ executor: db, issue: held.issue, activeRun: held.run, actor });
    process.stdout.write(`BOARD_HELD ${JSON.stringify(heldBoard.entries.map(entry => ({ id: entry.comment.id === held.kiwiId
      ? "KIWI" : entry.comment.id, automaticHold: entry.automaticHold ?? null })))}\n`);
    expect(heldBoard.entries.map(entry => [entry.comment.id, entry.automaticHold])).toContainEqual([held.kiwiId, undefined]);
    const after = await seed({ kiwiAfterMs: 90_000, replyAfterMs: 80_000 });
    const afterBoard = await readBoardQueuedComments({ executor: db, issue: after.issue, activeRun: after.run, actor });
    expect(afterBoard.entries.find(entry => entry.comment.id === after.kiwiId)?.automaticHold).toBeUndefined();
    // Neither message is held, and the earlier one is still first.
    const backlog = await seed({ kiwiAfterMs: 70_000, replyAfterMs: 80_000, laterAfterMs: 90_000 });
    expect(await findAutomaticSteeringHead(db, backlog.issue, backlog.run, false)).toMatchObject({ commentId: backlog.kiwiId });
    const backlogBoard = await readBoardQueuedComments({ executor: db, issue: backlog.issue, activeRun: backlog.run, actor });
    process.stdout.write(`BOARD_BACKLOG ${JSON.stringify(backlogBoard.entries.map(entry => ({ id: entry.comment.id === backlog.kiwiId
      ? "KIWI" : entry.comment.id === backlog.laterId ? "LATER" : entry.comment.id, automaticHold: entry.automaticHold ?? null })))}\n`);
    expect(backlogBoard.entries.map(entry => [entry.comment.id, entry.automaticHold])).toEqual([
      [backlog.kiwiId, undefined], [backlog.laterId, undefined],
    ]);
    // Parked input left out of the opening keeps its steer, so the board does not call it held either.
    const parked = await seed({ kiwiAfterMs: 70_000 });
    await db.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} || '{"preDispatchInputOnly": true}'::jsonb` })
      .where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${parked.kiwiId}`));
    const parkedBoard = await readBoardQueuedComments({ executor: db, issue: parked.issue, activeRun: parked.run, actor });
    expect(parkedBoard.entries.find(entry => entry.comment.id === parked.kiwiId)?.automaticHold).toBeUndefined();
    expect(await findAutomaticSteeringHead(db, parked.issue, parked.run, false)).toMatchObject({ commentId: parked.kiwiId });
  }, 60_000);

  it.each([
    { action: "edit", lock: "plugins" },
    { action: "edit", lock: "instance_settings" },
    { action: "discard", lock: "instance_settings" },
    { action: "edit", lock: null },
  ] as const)("commits a queued $action with a full pool (locked table: $lock)", async ({ action, lock }) => {
    const actor = { actorType: "user" as const, actorId: "local-board", agentId: null, runId: null, agentApiKeyId: null };
    const width = lock ? 1 : 2;
    const fixtures = await Promise.all(Array.from({ length: width }, async () => {
      const f = await seed({ kiwiAfterMs: 70_000 });
      const read = () => readBoardQueuedComments({ executor: db, issue: f.issue, activeRun: f.run, actor });
      const board = await read();
      return { read, input: { issue: f.issue, actor, commentId: f.kiwiId, queueId: board.queueId!, revision: board.revision,
        body: `reply with PEAR https://example.org/${f.kiwiId}`, now: new Date() } };
    }));
    await instanceSettingsService(db).updateExperimental({ enableExternalObjects: action === "edit" });
    const url = new URL(temporary.connectionString);
    if (lock) url.searchParams.set("lock_timeout", "100");
    const pool = createDb(url.toString(), { maxConnections: width });
    const settings = instanceSettingsService(pool);
    const pluginWorkerManager = createPluginWorkerManager();
    const references = issueReferenceService(pool);
    try {
      await Promise.all(fixtures.map(({ input, read }) => db.transaction(async blocker => {
        // Block only the optional read. The activity log also needs settings,
        // and inserting even an ordinary link can lock the referenced plugins table.
        if (lock) {
          await blocker.execute(sql`savepoint before_lock`);
          await blocker.execute(sql`lock table ${sql.identifier(lock)} in access exclusive mode`);
        }
        const links = externalObjectService(pool, {
          pluginWorkerManager,
          enabled: async connection => (await settings.getExperimental({ db: connection })).enableExternalObjects === true,
          detectors: lock === "plugins" ? [{ key: "release-after-plugin-lookup", async detect() {
            await blocker.execute(sql`rollback to before_lock`);
            return [];
          } }] : [],
        });
        const queues = createQueuedCommentQueue(pool, {
          syncCommentReferences: references.syncComment,
          deleteCommentReferenceSource: references.deleteCommentSource,
          syncCommentExternalObjectsSafely: await links.prepareCommentSync(),
        });
        if (lock === "instance_settings") await blocker.execute(sql`rollback to before_lock`);
        if (action === "discard") {
          await queues.discardQueuedComment({ ...input, logActivity: true });
          expect((await read()).entries).toEqual([]);
          expect(await db.select().from(issueComments).where(eq(issueComments.id, input.commentId))).toHaveLength(0);
          return;
        }
        const { queue } = await queues.editQueuedComment(input);
        for (const snapshot of [queue, await read()]) {
          expect(snapshot.entries).toMatchObject([{ comment: { id: input.commentId, body: input.body } }]);
        }
        const mentions = await db.select().from(externalObjectMentions).where(eq(externalObjectMentions.sourceRecordId, input.commentId));
        expect(mentions.map(row => row.providerKey)).toEqual(lock === "instance_settings" ? [] : ["url"]);
      })));
    } finally {
      await pool.$client.end({ timeout: 0 });
    }
  });

  // Her waiting message names /old. A second connection holds the settings table while its links are looked at. What the
  // server remembers of the link switch, on or off, is taken without a question, so nothing waits. If that memory is too old
  // the question fails: her edit or cancel is saved, the links stay. If the settings were just changed, the new value counts.
  it.each([
    { on: true, memory: "fresh", action: "edit", body: "PEAR https://example.org/new", asked: 0, left: ["https://example.org/new"] },
    { on: true, memory: "fresh", action: "edit", body: "PEAR", asked: 0, left: [] },
    { on: true, memory: "fresh", action: "discard", body: null, asked: 0, left: [] },
    { on: false, memory: "fresh", action: "edit", body: "PEAR https://example.org/new", asked: 0, left: ["https://example.org/old"] },
    { on: false, memory: "fresh", action: "discard", body: null, asked: 0, left: ["https://example.org/old"] },
    { on: true, memory: "too old", action: "edit", body: "PEAR", asked: 1, left: ["https://example.org/old"] },
    { on: true, memory: "too old", action: "discard", body: null, asked: 1, left: ["https://example.org/old"] },
    { on: false, memory: "overtaken", action: "edit", body: "PEAR https://example.org/new", asked: 1, left: ["https://example.org/new"] },
  ] as const)("asks for the link switch only without a memory of it (on: $on, memory: $memory, $action: $body)", async ({ on, memory, action, body, asked, left }) => {
    const actor = { actorType: "user" as const, actorId: "local-board", agentId: null, runId: null, agentApiKeyId: null };
    const f = await seed({ kiwiAfterMs: 70_000 });
    await db.update(issueComments).set({ body: "KIWI https://example.org/old" }).where(eq(issueComments.id, f.kiwiId));
    await externalObjectService(db, { github: false }).syncComment(f.kiwiId);
    const board = await readBoardQueuedComments({ executor: db, issue: f.issue, activeRun: f.run, actor });
    await instanceSettingsService(db).updateExperimental({ enableExternalObjects: on });
    const url = new URL(temporary.connectionString);
    url.searchParams.set("lock_timeout", "200");
    const pool = createDb(url.toString(), { maxConnections: 1 });
    const settings = instanceSettingsService(pool), references = issueReferenceService(pool);
    const links = externalObjectService(pool, { github: false,
      enabled: async connection => (await settings.getExperimental({ db: connection })).enableExternalObjects === true });
    const sent: string[] = [];
    // The clock stands still, so a slow machine can't make the memory too old.
    vi.useFakeTimers({ toFake: ["Date"] });
    try {
      expect((await settings.getExperimental()).enableExternalObjects).toBe(on);
      if (memory === "too old") vi.setSystemTime(Date.now() + INSTANCE_SETTINGS_CACHE_TTL_MS);
      if (memory === "overtaken") await instanceSettingsService(db).updateExperimental({ enableExternalObjects: true });
      const record = (_connection: number, query: string) => { sent.push(query); };
      const sync = await db.transaction(async other => {
        if (memory !== "overtaken") await other.execute(sql`lock table instance_settings in access exclusive mode`);
        pool.$client.options.debug = record;
        try { return await links.prepareCommentSync(); } finally { pool.$client.options.debug = false; }
      });
      const queues = createQueuedCommentQueue(pool, {
        syncCommentReferences: references.syncComment,
        deleteCommentReferenceSource: references.deleteCommentSource,
        syncCommentExternalObjectsSafely: async (id, tx) => {
          pool.$client.options.debug = record;
          try { await sync(id, tx); } finally { pool.$client.options.debug = false; }
        },
      });
      const input = { issue: f.issue, actor, commentId: f.kiwiId, queueId: board.queueId!, revision: board.revision, now: new Date() };
      if (body) await queues.editQueuedComment({ ...input, body });
      else await queues.discardQueuedComment({ ...input, logActivity: true });
      expect(sent.filter(query => query.includes('"instance_settings"'))).toHaveLength(asked);
      if (!on && memory === "fresh") expect(sent).toEqual([]);
      expect(await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.id, f.kiwiId))).toEqual(body ? [{ body }] : []);
      const mentions = await db.select().from(externalObjectMentions).where(eq(externalObjectMentions.sourceRecordId, f.kiwiId));
      expect(mentions.map(row => row.sanitizedDisplayUrl)).toEqual(left);
    } finally {
      vi.useRealTimers();
      await pool.$client.end({ timeout: 0 });
    }
  }, 60_000);

  // The edit response and the board read must agree.
  it("carries no hold on the queue an edit returns", async () => {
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
      comment: { body: "reply with KIWI, edited" } });
    expect(queue.entries.find(entry => entry.comment.id === f.kiwiId)?.automaticHold).toBeUndefined();
  }, 60_000);

  it("still steers a task's message sent while its run was starting", async () => {
    const f = await seed({ chat: false, kiwiAfterMs: 17_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);
});
