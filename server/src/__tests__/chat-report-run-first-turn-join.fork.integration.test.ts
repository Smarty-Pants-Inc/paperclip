import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, agents, authUsers, companies, companyMemberships, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { claimFirstTurnQueuedInput, readFirstTurnQueuedInputReceipt } from "../services/native-runtime/first-turn-queued-input.js";
import { deliveredQueuedCommentIds } from "../services/queued-comment-delivery.js";
import { conversationOwedInputs } from "../services/conversation-owed-input.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { createIssueQueuedCommentsHarness, type QueuedCommentsDb } from "./helpers/issue-queued-comments-harness.js";

// Fork: a person's chat runs one run at a time. When a task the chat started finishes, chat completion delivery
// queues a report run (chat_task_completed) in the conversation. A message the person sends before that run's
// first turn waits behind it as a deferred receipt and gets a run of its own after the report run ends: a whole
// extra run before the person is answered. The report run's first turn takes the person's message instead (the
// first-turn queued input every task run already has), and its answer counts for that message, so no second run.
// Real PostgreSQL, the real comment route and the real first-turn seal, delivery and owed-input reads. Cross-process
// work ON (as the person's server runs) is the primary arm, OFF the second.
const support = await getEmbeddedPostgresTestSupport();
const OWNER = "queue-owner";

describe.skipIf(!support.supported)("a chat's report run and the person's message sent before its first turn", () => {
  const h = createIssueQueuedCommentsHarness("paperclip-chat-report-first-turn-");
  let db!: QueuedCommentsDb;
  beforeAll(() => { db = h.db; });
  afterEach(() => { vi.unstubAllEnvs(); });

  async function chatWithQueuedReport() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), reportRunId = randomUUID();
    const deliveryId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Chat company", issuePrefix: "CHR", requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values({ id: OWNER, name: "Owner", email: "chat-report-owner@paperclip.test",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: OWNER, status: "active", membershipRole: "operator" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", role: "engineer", status: "running",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" }, runtimeConfig: {}, permissions: {} });
    // The report run, claimed and preparing: its first turn has not started (chat-completion-delivery.ts queues it so).
    await db.insert(heartbeatRuns).values({ id: reportRunId, companyId, agentId, invocationSource: "automation", triggerDetail: "system",
      status: "running", runtimeMode: "native", runtimeModeResolvedAt: new Date(), nativeIssueId: issueId, responsibleUserId: OWNER,
      startedAt: new Date(), contextSnapshot: { issueId, taskId: issueId, wakeReason: "chat_task_completed",
        chatCompletionDeliveryIds: [deliveryId], conversationSessionGeneration: 0 } });
    await db.insert(issues).values({ id: issueId, companyId, identifier: "CHR-1", title: "Chat", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: OWNER, conversationState: "active",
      executionRunId: reportRunId });
    return { companyId, agentId, issueId, reportRunId };
  }

  const send = async (f: Awaited<ReturnType<typeof chatWithQueuedReport>>, body: string) => {
    const response = await request(h.app(f.companyId, OWNER)).post(`/api/issues/${f.issueId}/comments`)
      .send({ body, clientRequestId: randomUUID() });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    return response.body.id as string;
  };
  const deferredWakes = (f: { companyId: string; issueId: string }) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")))
    .then(rows => rows.filter(row => (row.payload as { issueId?: string } | null)?.issueId === f.issueId));
  const runsOf = (f: { companyId: string }) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId));

  it.each([["ON", "true"], ["OFF", "false"]] as const)("the report run's first turn answers the message (cross-process work %s)", async (_arm, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    const f = await chatWithQueuedReport();
    const message = await send(f, "Also: what about the invoices?");
    // Today and wanted: the message waits as a deferred receipt behind the report run; no second run yet.
    expect((await deferredWakes(f)).length).toBe(1);
    expect((await runsOf(f)).map(run => run.id)).toEqual([f.reportRunId]);
    // The chat shows the message as going into the report run's first turn, as it shows a task's (presentation only).
    const waiting = await request(h.app(f.companyId, OWNER)).get(`/api/issues/${f.issueId}/queued-comments`);
    expect(waiting.status).toBe(200);
    expect(waiting.body.firstTurnCommentIds).toEqual([message]);

    // The executor seals the first turn's queued input right before turn.start (native-session-executor.ts).
    const firstTurn = await claimFirstTurnQueuedInput(db as never, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
      runId: f.reportRunId });
    expect(firstTurn ?? "").toContain("Also: what about the invoices?");
    const [report] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.reportRunId));
    expect(readFirstTurnQueuedInputReceipt(report!)?.commentIds).toEqual([message]);

    // The provider accepts the turn and the report run answers in the chat.
    await appendHeartbeatRunEvent(db as never, { companyId: f.companyId, runId: f.reportRunId, agentId: f.agentId,
      eventType: "turn.accepted", stream: "system", level: "info", message: "turn accepted" });
    await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: f.agentId,
      body: "The task is done. And the invoices are next.", createdByRunId: f.reportRunId });
    // Counted delivered and answered: promotion drops a delivered comment (wake-queue adapters/postgres.ts), so the
    // deferred receipt makes no second run, and the chat owes the person nothing.
    expect([...await deliveredQueuedCommentIds(db as never, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
      commentIds: [message] })]).toEqual([message]);
    expect((await conversationOwedInputs(db as never, f.companyId, [f.issueId])).has(f.issueId)).toBe(false);
    // One joined message does not make the report run's opening a carried batch: a later message is not held from
    // steering into its live turn (queued-comment-board-postgres.ts waitsForCarriedOpening, markAutomaticHolds).
    await send(f, "And one more thing");
    const queue = await request(h.app(f.companyId, OWNER)).get(`/api/issues/${f.issueId}/queued-comments`);
    expect(queue.status).toBe(200);
    expect(queue.body.steeringDisposition).not.toBe("unsupported");
  }, 120_000);

  it("a message sent while an ordinary (non-report) chat run prepares keeps its own run, as today", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const f = await chatWithQueuedReport();
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
      conversationSessionGeneration: 0 } }).where(eq(heartbeatRuns.id, f.reportRunId));
    await send(f, "Another thought");
    const firstTurn = await claimFirstTurnQueuedInput(db as never, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
      runId: f.reportRunId });
    expect(firstTurn ?? "").not.toContain("Another thought");
    expect((await deferredWakes(f)).length).toBe(1);
  }, 120_000);
});
