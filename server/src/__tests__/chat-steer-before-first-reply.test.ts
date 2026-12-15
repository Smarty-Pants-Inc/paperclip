import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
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
  async function seed(input: { chat?: boolean; woken?: boolean; kiwiAfterMs: number; replyAfterMs?: number }) {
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
    // KIWI's wake waits behind the run, as admission saves it.
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      requestedAt: at(input.kiwiAfterMs), idempotencyKey: `conversation-comment:${kiwiId}`,
      payload: { issueId: issue!.id, commentId: kiwiId, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id,
        source: "issue.comment", wakeReason: "issue_commented", commentId: kiwiId, wakeCommentId: kiwiId,
        wakeCommentIds: [kiwiId] } } });
    const [current] = await db.select().from(issues).where(eq(issues.id, issue!.id));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    return { issue: current!, run: run!, kiwiId };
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

  it("still steers a task's message sent while its run was starting", async () => {
    const f = await seed({ chat: false, kiwiAfterMs: 17_000 });
    expect(await head(f)).toMatchObject({ commentId: f.kiwiId });
  }, 60_000);
});
