// test-budget:allow-standalone-db: the fork's comments-read case needs real agent and human HTTP sessions plus the delivery outbox.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { chatCompletionDeliveries, chatTaskHandoffs, heartbeatRunEvents, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { chatCompletionAlreadyReported, prepareChatCompletionTurn } from "../services/chat-completion-delivery.js";
import { issueService } from "../services/issues.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe("a chat turn reports a delegated task from its comments before the completion turn starts", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    server = await startRunnerApiTestServer({ humanSessions: true });
  }, 60_000);
  afterAll(async () => {
    await server?.close();
    vi.unstubAllEnvs();
  });

  it.each([
    ["comments", true],
    ["single", true],
    ["recent-comments", true],
    ["documents", true],
    ["reassigned while done", true],
    ["empty page", false],
    ["deleted only", false],
    ["missing comment", false],
    ["before done", false],
    ["no task link", false],
    ["linked progress only", false],
    ["linked progress and final", true],
    ["person", false],
    ["no pending delivery", false],
    ["another chat", false],
    ["another generation", false],
  ] as const)("%s: the completion is delivered by the right reply", async (read, alreadyReported) => {
    const { db } = server;
    const { companyId, agentId, issueId, runId, blockerId: taskId, responsibleUserId, authority } = await server.fixture({ conversation: true });
    const [task] = await db.update(issues).set({ status: "in_progress", statusVersion: 1, parentId: issueId, identifier: `TASK${taskId.slice(0, 6).toUpperCase()}-2` })
      .where(eq(issues.id, taskId)).returning();
    const conversationId = read === "another chat" ? (await db.insert(issues).values({ companyId, title: "Other chat",
      status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: randomUUID(),
      conversationState: "active" }).returning())[0].id : issueId;
    await db.insert(chatTaskHandoffs).values({ companyId, taskId, agentId, conversationId,
      sessionGeneration: read === "another generation" ? 1 : 0 });
    const [note] = await db.insert(issueComments).values({ companyId, issueId: taskId, body: "Draft ready.",
      deletedAt: read === "deleted only" ? new Date() : null }).returning();
    const deliveryId = randomUUID();
    async function finish() {
      await db.update(issues).set({ status: "done", completedAt: new Date(), statusVersion: 2 }).where(eq(issues.id, taskId));
      await db.insert(chatCompletionDeliveries).values({ companyId, taskId, id: deliveryId, statusVersion: 2,
        status: read === "no pending delivery" ? "delivered" : read === "reassigned while done" ? "queued" : "pending" });
      if (read === "reassigned while done") await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, taskId));
    }
    if (read !== "before done") await finish();

    const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId, responsibleUserId);
    const path = read === "single" ? `comments/${note.id}` : read === "missing comment" ? `comments/${randomUUID()}`
      : read === "empty page" ? `comments?order=asc&after=${note.id}`
      : read === "recent-comments" || read === "documents" ? read : "comments";
    const response = await fetch(`${server.apiUrl}/api/issues/${taskId}/${path}`, { headers: read === "person"
      ? { Cookie: await server.humanSession(responsibleUserId!) } : { Authorization: `Bearer ${token}` } });
    expect(response.status).toBe(read === "missing comment" ? 404 : 200);
    const result = await response.json();
    if (read === "empty page") expect(result).toEqual([]);
    else if (read === "deleted only") expect(result).toMatchObject([{ id: note.id, body: "" }]);
    else if (read !== "missing comment" && read !== "documents") expect(JSON.stringify(result)).toContain(note.body);
    if (read === "before done") await finish();

    if (read === "no pending delivery" || read === "another chat" || read === "another generation") {
      const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
      expect(events.filter(e => e.eventType === "chat_handoff.completed_read")).toEqual([]);
      return;
    }
    const service = issueService(db);
    const withProgress = read === "linked progress only" || read === "linked progress and final";
    if (withProgress) {
      try {
        expect(await authority.execute({ tool: "report_progress", callId: randomUUID(),
          arguments: { body: `Checking ${task.identifier}.`, idempotencyKey: randomUUID() } }))
          .toMatchObject({ commentId: expect.any(String) });
      } finally { authority.close(); }
    }
    const body = read === "no task link" || read === "linked progress only" ? "I checked the queue." : `The draft is ready: ${task.identifier}.`;
    const first = await service.addComment(issueId, body, { agentId, runId }, { completionReply: true });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));

    // A completion wake can already have been admitted when that first reply lands.
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", nativeIssueId: issueId,
      runtimeMode: "native", responsibleUserId, contextSnapshot: { issueId, conversationSessionGeneration: 0,
        wakeReason: "chat_task_completed", chatCompletionDeliveryIds: [deliveryId] } }).returning();
    await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, issueId));
    const turn = await prepareChatCompletionTurn(db, run);
    if (!chatCompletionAlreadyReported(turn)) {
      await service.addComment(issueId, `Completed: ${task.identifier}.`, { agentId, runId: run.id }, { completionReply: true });
    }
    const replies = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    expect(replies.map(reply => reply.body)).toHaveLength((alreadyReported ? 1 : 2) + Number(withProgress));
    const [settled] = await db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, deliveryId));
    expect(settled).toMatchObject({ status: "delivered", responseCommentId: alreadyReported ? first.id : replies.find(r => r.createdByRunId === run.id)?.id });
    if (read !== "documents") {
      const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
      expect(events.some(e => e.eventType === "child_task.read")).toBe(false);
      expect(events.filter(e => e.eventType === "chat_handoff.completed_read").map(e => e.payload))
        .toEqual(alreadyReported || read === "no task link" || withProgress ? [{ taskId, statusVersion: read === "reassigned while done" ? 3 : 2 }] : []);
    }
  });
});
