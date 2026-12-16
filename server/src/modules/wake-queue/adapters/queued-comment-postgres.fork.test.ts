import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import type { Db } from "@paperclipai/db";
import { activityLog, agentWakeupRequests, agents, companies, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "../../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../../__tests__/helpers/external-test-database.js";
import { createQueuedCommentSteeringAdapter } from "./queued-comment-board-postgres.js";
import { appendHeartbeatRunEventBatch } from "../../../services/heartbeat-run-events.js";

// Fork guard moved out of the upstream queued-comment-postgres.test.ts (merge of upstream
// 17da8365): the steering board and the agent permission check take the issue row
// FOR NO KEY UPDATE, so they cannot deadlock with a native run event append (seam 0324).
// Setup and fixtures are copied from that upstream test file.
const external = resolveExternalTestDatabaseUrl("PAPERCLIP_QUEUED_COMMENT_TEST_DATABASE_URL");
const embeddedPostgresSupport = external ? { supported: true, reason: undefined } : await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres queued-comment adapter fork tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

describeEmbeddedPostgres("queued-comment postgres adapter (fork lock guards)", () => {
  let db!: ReturnType<typeof createDb>;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    if (!external) tempDb = await startEmbeddedPostgresTestDatabase("paperclip-queued-comment-postgres-fork-");
    db = createDb(external ?? tempDb!.connectionString);
  }, 20_000);

  afterEach(async () => {
    // Deleted first: activity_log rows reference companies, agents, and
    // heartbeat_runs, and none of those foreign keys cascade.
    await db.delete(activityLog);
    await db.delete(issueComments);
    await db.delete(heartbeatRunEvents);
    await db.delete(heartbeatRuns);
    await db.delete(agentWakeupRequests);
    await db.delete(issues);
    await db.delete(agents);
    await db.delete(companies);
  });

  afterAll(async () => {
    await db?.$client.end();
    await tempDb?.cleanup();
  });

  async function seedCompany(): Promise<string> {
    const companyId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Paperclip",
      issuePrefix: `T${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
      defaultResponsibleUserId: "responsible-user",
    });
    return companyId;
  }

  async function seedAgent(input: { companyId: string; adapterType?: string }): Promise<string> {
    const agentId = randomUUID();
    await db.insert(agents).values({
      id: agentId,
      companyId: input.companyId,
      name: "CodexCoder",
      role: "engineer",
      status: "active",
      adapterType: input.adapterType ?? "codex_local",
      adapterConfig: {},
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      permissions: {},
    });
    return agentId;
  }

  async function seedIssue(input: { companyId: string; assigneeAgentId: string | null }): Promise<string> {
    const issueId = randomUUID();
    await db.insert(issues).values({
      id: issueId,
      companyId: input.companyId,
      title: "Queued-comment adapter fixture issue",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: input.assigneeAgentId,
    });
    return issueId;
  }

  async function seedComment(input: { companyId: string; issueId: string; authorUserId: string }): Promise<string> {
    const commentId = randomUUID();
    await db.insert(issueComments).values({
      id: commentId,
      companyId: input.companyId,
      issueId: input.issueId,
      authorUserId: input.authorUserId,
      body: "queued message",
    });
    return commentId;
  }

  async function seedDeferredWake(input: {
    companyId: string;
    agentId: string;
    issueId: string;
    commentIds: string[];
  }): Promise<string> {
    const id = randomUUID();
    await db.insert(agentWakeupRequests).values({
      id,
      companyId: input.companyId,
      agentId: input.agentId,
      source: "automation",
      reason: "issue_commented",
      status: "deferred_issue_execution",
      requestedByActorType: "user",
      payload: {
        issueId: input.issueId,
        _paperclipWakeContext: { wakeCommentIds: input.commentIds },
      },
    });
    return id;
  }

  it("commits native run events while the steering board and agent permission check hold the issue lock", async () => {
    // Regression: board ISSUE(UPDATE) -> RUN(UPDATE) opposed the event writer's
    // RUN(NO KEY UPDATE) -> ISSUE(KEY SHARE). Exercise both real lock sites.
    const companyId = await seedCompany();
    const agentId = await seedAgent({ companyId });
    const issueId = await seedIssue({ companyId, assigneeAgentId: agentId });
    const commentId = await seedComment({ companyId, issueId, authorUserId: "user-1" });
    await db.update(issueComments).set({ authorUserId: null, authorAgentId: agentId, authorType: "agent" })
      .where(eq(issueComments.id, commentId));
    const wakeId = await seedDeferredWake({ companyId, agentId, issueId, commentIds: [commentId] });
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native", contextSnapshot: { issueId } });
    let markLocked!: () => void, failLocked!: (error: unknown) => void, releaseBoard!: () => void;
    const locked = new Promise<void>((resolve, reject) => { markLocked = resolve; failLocked = reject; });
    const release = new Promise<void>(resolve => { releaseBoard = resolve; });
    let boardReleased = false;
    const board = createQueuedCommentSteeringAdapter(db).withLockedTarget({
      issue: { id: issueId, companyId }, queueId: wakeId, commentId, targetRunId: runId, revision: "fixture",
      actor: { actorType: "user", actorId: "user-1", agentId: null, runId: null, agentApiKeyId: null },
    }, async tx => {
      await tx.assertDeliveryAllowed(); // Must not upgrade the board's issue lock.
      markLocked();
      await release;
      boardReleased = true;
    });
    // Propagate startup errors rather than leaving the readiness wait hanging.
    void board.catch(failLocked);
    try {
      await locked;
      const receipts = await db.transaction(async tx => {
        await tx.execute(sql`set local lock_timeout = '750ms'`);
        await tx.execute(sql`set local statement_timeout = '3s'`);
        // Two native appends on an uncursored run take the fallback transaction;
        // the second run UPDATE rechecks the issue FK, as in the logged cycle.
        const sourceInstanceId = randomUUID();
        return appendHeartbeatRunEventBatch(tx as unknown as Db, [1, 2].map(sourceSeq => ({
          companyId, agentId, runId, eventType: "test.lock_compatibility",
          nativeSource: { sourceInstanceId, sourceEventId: randomUUID(), sourceSeq,
            protocolSchemaVersion: 1, canonicalPayload: { sourceSeq } },
        })));
      });
      expect(boardReleased).toBe(false);
      expect(receipts.map(receipt => receipt.disposition)).toEqual(["committed", "committed"]);
      expect(receipts.map(receipt => receipt.row.seq)).toEqual([1, 2]);
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]?.nextEventSeq).toBe(3);
    } finally {
      releaseBoard();
      await board;
    }
  });
});
