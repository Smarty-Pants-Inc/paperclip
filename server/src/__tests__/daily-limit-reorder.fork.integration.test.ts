import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import type { IssueQueuedCommentQueue } from "@paperclipai/shared";
import { describeEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { createIssueQueuedCommentsHarness } from "./helpers/issue-queued-comments-harness.js";

describeEmbeddedPostgres("queued conversation with a daily limit", () => {
  const h = createIssueQueuedCommentsHarness("daily-limit-order-");

  it("shows the held message after reorder without giving the wake ownership of it", async () => {
    const { companyId, agentId, issueId, commentIds } = await h.seedQueue();
    const heldId = randomUUID();
    await h.db.insert(issueComments).values({
      id: heldId, companyId, issueId, authorType: "user", authorUserId: "queue-owner",
      body: "Held at the daily limit", origin: "comment", clientRequestId: randomUUID(),
      createdAt: new Date("2026-08-22T15:04:00Z"), updatedAt: new Date("2026-08-22T15:04:00Z"),
    });
    await h.db.update(agents).set({ runtimeConfig: { heartbeat: { maxDailyRuns: 1 } } })
      .where(and(eq(agents.id, agentId), eq(agents.companyId, companyId)));
    await h.db.update(issues).set({
      conversationAgentId: agentId, conversationUserId: "queue-owner", conversationState: "active",
      originKind: "agent_conversation", originId: `agent:${agentId}:user:queue-owner`,
    }).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId)));
    await h.db.insert(heartbeatRuns).values({
      companyId, agentId, invocationSource: "assignment", triggerDetail: "daily limit test", status: "succeeded",
      startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId: randomUUID() },
    });
    const client = h.app(companyId);
    const path = `/api/issues/${issueId}/queued-comments`;
    const read = async (): Promise<IssueQueuedCommentQueue> => (await request(client).get(path).expect(200)).body;
    const initial = await read();
    expect(initial.entries.map(entry => entry.comment.id)).toEqual([...commentIds, heldId]);
    const ids = initial.entries.filter(entry => !entry.heldForLaterWake).map(entry => entry.comment.id);
    await request(client).put(`${path}/order`).send({ queueId: initial.queueId, revision: initial.revision,
      orderedCommentIds: [ids[1], ids[0], ...ids.slice(2)] }).expect(200);
    const current = await read();
    expect(current.entries.map(entry => entry.comment.id)).toEqual([commentIds[1], commentIds[0], heldId]);
    for (const queue of [initial, current]) {
      expect(queue.entries[2]).toMatchObject({ canEdit: false, canDiscard: false, heldForLaterWake: true });
    }
    const refused = await request(client).put(`${path}/order`).send({ queueId: current.queueId, revision: current.revision,
      orderedCommentIds: [commentIds[1], commentIds[0], heldId] }).expect(409);
    expect(refused.body.details.code).toBe("queued_comment_order_mismatch");
  });
});
