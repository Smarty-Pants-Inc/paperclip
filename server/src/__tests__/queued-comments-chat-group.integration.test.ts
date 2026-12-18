import { randomUUID } from "node:crypto";
import request from "supertest";
import { eq } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { createIssueQueuedCommentsHarness, type QueuedCommentsDb } from "./helpers/issue-queued-comments-harness.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

// The real route over a real database. In an agent chat, several messages saved behind one running turn are
// queued as one group: the board read must answer with the group's revision and its messages in order, so a
// person can edit and reorder them. The group is built from the issue's conversation person and session
// generation, so the narrow issue read behind GET /issues/:id/queued-comments must carry both.
describeEmbeddedPostgres("queued messages of an agent chat group", () => {
  const h = createIssueQueuedCommentsHarness("paperclip-queued-comments-chat-group-");
  let db!: QueuedCommentsDb;
  beforeAll(() => { db = h.db; });

  it("answers with the chat group's revision and both messages in order", async () => {
    const seeded = await h.seedQueue();
    await db.delete(agentWakeupRequests).where(eq(agentWakeupRequests.id, seeded.wakeId));
    await db.update(issues).set({ conversationAgentId: seeded.agentId, conversationUserId: "queue-owner",
      conversationState: "active" }).where(eq(issues.id, seeded.issueId));
    // One saved message per wake, as an agent chat records them.
    for (const [index, commentId] of seeded.commentIds.entries()) {
      const at = new Date(`2026-08-22T15:0${index + 1}:00.000Z`);
      await db.insert(agentWakeupRequests).values({
        id: randomUUID(),
        companyId: seeded.companyId,
        agentId: seeded.agentId,
        source: "issue_comment",
        reason: "Follow-up comments arrived during the active run",
        status: "deferred_issue_execution",
        requestedByActorType: "user",
        requestedByActorId: "queue-owner",
        idempotencyKey: `conversation-comment:${commentId}`,
        createdAt: at,
        updatedAt: at,
        payload: {
          issueId: seeded.issueId,
          commentId,
          _paperclipWakeContext: { commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
            issueId: seeded.issueId, wakeReason: "issue_commented" },
        },
      });
    }

    const queue = await request(h.app(seeded.companyId)).get(`/api/issues/${seeded.issueId}/queued-comments`).expect(200);
    expect(queue.body.revision).toMatch(/^chat-dispatch:/);
    expect(queue.body.entries.map((entry: { comment: { id: string } }) => entry.comment.id)).toEqual(seeded.commentIds);
  });
});
