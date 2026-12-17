import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { readBoardQueuedComments } from "../modules/wake-queue/index.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// What a plain Send is shown as: in a chat, a message saved BEFORE the live run was created is not steered into it (it runs after this run), and every message behind it waits too (nothing
// overtakes a held person message). The board read marks those entries (automaticHold), so the queue does not show them as joining the live reply.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("the queue's automatic holds in a chat", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("queued-holds-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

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

  it("marks a message saved before the run was created as held for the next run, and the one behind it as behind it", async () => {
    const f = await backlog();
    const queue = await readBoardQueuedComments({ executor: db, issue: f.issue as never, activeRun: f.run as never,
      actor: { actorType: "user", actorId: f.userId, userId: f.userId } as never });
    const holds = Object.fromEntries(queue.entries.map(entry => [entry.comment.body, entry.automaticHold ?? null]));
    process.stdout.write(`HOLDS ${JSON.stringify(holds)}\n`);
    expect(holds).toEqual({ OLD: "next_run", NEW: "behind_held" });
  }, 60_000);
});
