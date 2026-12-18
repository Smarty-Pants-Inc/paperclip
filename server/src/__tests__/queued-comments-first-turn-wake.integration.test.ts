import { randomUUID } from "node:crypto";
import request from "supertest";
import { eq } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, heartbeatRuns, issueComments, nativeRunFinalizations } from "@paperclipai/db";
import { claimFirstTurnQueuedInput } from "../services/native-runtime/first-turn-queued-input.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { createIssueQueuedCommentsHarness, type QueuedCommentsDb } from "./helpers/issue-queued-comments-harness.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

// The real route over a real database. GET /issues/:id/queued-comments reads the task's active run lazily, but the
// wake it shows must still skip a wake whose messages that run's first turn already took, so a later message stays
// visible and editable instead of being hidden behind the taken wake.
describeEmbeddedPostgres("queued comments after a first turn took the earlier wake", () => {
  const h = createIssueQueuedCommentsHarness("paperclip-queued-comments-first-turn-wake-");
  let db!: QueuedCommentsDb;
  beforeAll(() => { db = h.db; });

  it("shows the later message, not the wake the first turn took", async () => {
    const seeded = await h.seedQueue();
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, seeded.wakeId));
    await db.update(agentWakeupRequests).set({ payload: { ...wake!.payload,
      _paperclipWakeContext: { ...(wake!.payload?._paperclipWakeContext as Record<string, unknown>),
        issueId: seeded.issueId, wakeReason: "issue_commented" } } }).where(eq(agentWakeupRequests.id, seeded.wakeId));
    await db.update(heartbeatRuns).set({ responsibleUserId: "queue-owner", nativeIssueId: seeded.issueId })
      .where(eq(heartbeatRuns.id, seeded.runId));
    await db.insert(nativeRunFinalizations).values({ companyId: seeded.companyId,
      issueId: seeded.issueId, runId: seeded.runId, phase: "observed" });

    // The running run's first turn takes both messages of the earlier wake.
    const firstTurn = await claimFirstTurnQueuedInput(db, { companyId: seeded.companyId, runId: seeded.runId,
      issueId: seeded.issueId, agentId: seeded.agentId });
    expect(firstTurn).toContain("First queued message");

    // A later message waits in its own deferred wake behind the same run.
    const laterId = randomUUID();
    const later = new Date("2026-08-22T15:05:00.000Z");
    await db.insert(issueComments).values({ id: laterId, companyId: seeded.companyId, issueId: seeded.issueId,
      authorType: "user", authorUserId: "queue-owner", body: "Later queued message", createdAt: later, updatedAt: later });
    await db.insert(agentWakeupRequests).values({
      companyId: seeded.companyId,
      agentId: seeded.agentId,
      source: "issue_comment",
      reason: "Follow-up comments arrived during the active run",
      status: "deferred_issue_execution",
      requestedByActorType: "user",
      requestedByActorId: "queue-owner",
      createdAt: later,
      updatedAt: later,
      payload: {
        issueId: seeded.issueId,
        commentId: laterId,
        _paperclipWakeContext: { commentId: laterId, wakeCommentId: laterId, wakeCommentIds: [laterId],
          issueId: seeded.issueId, wakeReason: "issue_commented" },
      },
    });

    const queue = await request(h.app(seeded.companyId)).get(`/api/issues/${seeded.issueId}/queued-comments`).expect(200);
    expect(queue.body.entries.map((entry: { comment: { id: string } }) => entry.comment.id)).toEqual([laterId]);
  });
});
