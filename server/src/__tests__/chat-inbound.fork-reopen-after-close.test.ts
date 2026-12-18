// Fork-only: a person's chat message is saved (deferred) because the task is held, and the same person then
// cancels the task on the board. The deferred-receipt recovery sweep resumes the saved message through the
// production chat inbound owner and its production authorization. A message saved before the cancel must leave the
// task cancelled and start nothing. Outside the sweep the production authorization already refuses a cancelled
// task. Embedded Postgres, the real chat delivery (GitHub provider, faked at fetch), the real issues route for the
// cancel, and the production sweep; the hold that saved the message is seeded as the recovery action it was.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, ne, sql } from "drizzle-orm";
import { beforeAll, describe, expect, it } from "vitest";
import { agentWakeupRequests, chatActions, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { resumeDeferredChatWake } from "../services/durable-chat-wakeup.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { type TestDb, boardActor, describeEmbeddedPostgres, makeMessage, makeThread } from "./chat-channels/providers.js";
import { createChatChannelHarness } from "./chat-channels/harness.js";
import { createGitHubHarness } from "./chat-channels/github-harness.js";
import { createGitHubReviewHarness } from "./chat-channels/github-review-harness.js";

describeEmbeddedPostgres("a saved chat message on a task the person then closed", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const rev = createGitHubReviewHarness(h, gh);

  /** A GitHub chat task whose last run failed and whose recovery action holds it. The person's next chat message is
   * saved behind that hold; then the person closes the task on the board (the issues route). */
  async function savedThenClosed(closeAs: "cancelled" | "done") {
    const f = await rev.reviewBotFixture();
    const heartbeat = heartbeatService(db);
    const thread = makeThread({ channelId: "paperclipai/paperclip", id: "github:paperclipai/paperclip:issue:427" }).thread;
    const say = (id: string, text: string) => h.deliverMessage({ callbacks: f.callbacks, endpointId: f.endpoint.id,
      provider: "github", thread, trigger: "mention",
      message: makeMessage({ id, text: `@${f.endpoint.botUsername} ${text}`, userId: "42", userName: "octocat", mentioned: true }) });
    await say("42701", "start this thread");
    const [conversation] = await h.readChatConversationsByEndpointId(f.endpoint.id);
    const issueId = conversation!.issueId!;
    // The task's last run failed, and its recovery action holds the task's next run.
    const ended = new Date(Date.now() - 60_000);
    const [failed] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.assignedAgentId,
      status: "failed", invocationSource: "assignment", runtimeMode: "native", issueId, nativeIssueId: issueId,
      startedAt: ended, finishedAt: ended, errorCode: "adapter_failed", contextSnapshot: { issueId, taskId: issueId } }).returning();
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "system", returnOwnerAgentId: f.assignedAgentId,
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${failed!.id}`,
      nextAction: "Recovering saved work…", maxAttempts: 3, evidence: { runId: failed!.id } });
    // The person's next message, through the real chat delivery and the real wake: saved behind the hold.
    f.wakeup.mockImplementation((agentId, options) => heartbeat.wakeup(agentId, { ...options, allowRunCoalescing: false }));
    closeProcessRunAdmission();
    const before = new Set((await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.companyId, f.companyId))).map(row => row.id));
    await say("42702", "please also check the migration");
    const saved = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
      .filter(row => !before.has(row.id));
    await expect.poll(async () => (await saved()).map(row => row.status), { timeout: 10_000 })
      .toContain("deferred_issue_execution");
    const receipt = (await saved()).find(row => row.status === "deferred_issue_execution")!;
    // The same person closes the task on the board.
    const board = express(); board.use(express.json());
    board.use((req, _res, next) => { req.actor = boardActor(f.companyId); next(); });
    board.use("/api", issueRoutes(db, h.createStorageService().storage, { chatRunRetries: f.service })); board.use(errorHandler);
    expect((await request(board).patch(`/api/issues/${issueId}`).send({ status: closeAs })).status).toBe(200);
    const [closed] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(closed!.status).toBe(closeAs);
    const runsAfter = () => db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, f.companyId), ne(heartbeatRuns.id, failed!.id),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
    const readReceipt = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, receipt.id)))[0]!;
    const state = async () => {
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      const wake = await readReceipt();
      return { status: task!.status, statusVersionDelta: task!.statusVersion - closed!.statusVersion,
        runs: (await runsAfter()).map(run => run.status), receipt: { status: wake.status, error: wake.error } };
    };
    const [source] = await db.select({ payload: chatActions.payload }).from(chatActions).where(eq(chatActions.id, receipt.id));
    const commentId = String(source!.payload.commentId);
    /** What the open task page lists as queued for this task, through the board's own route. */
    const queuedCommentIds = async () => {
      const response = await request(board).get(`/api/issues/${issueId}/queued-comments`);
      expect(response.status).toBe(200);
      return (response.body.entries as { comment: { id: string } }[]).map(entry => entry.comment.id);
    };
    return { f, heartbeat, issueId, receipt, readReceipt, state, commentId, queuedCommentIds, board };
  }

  it("the recovery sweep leaves the task cancelled when the message was saved before the person cancelled it", async () => {
    const s = await savedThenClosed("cancelled");
    try {
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      const after = await s.state();
      console.log("REOPEN-AFTER-CANCEL sweep", JSON.stringify(after));
      // The task stays cancelled at the same version, no run starts, and the saved message is settled as task_closed.
      expect(after).toEqual({ status: "cancelled", statusVersionDelta: 0, runs: [],
        receipt: { status: "skipped", error: "task_closed" } });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("the sweep tells the open task page when it settles the cancelled task's held message", async () => {
    const s = await savedThenClosed("cancelled");
    const updates: string[] = [];
    const unsubscribe = subscribeCompanyLiveEvents(s.f.companyId, event => {
      if (event.type === "issue.queued_comments.updated") updates.push(String(event.payload.issueId));
    });
    try {
      // The open task page lists the message as held until it is told otherwise.
      expect(await s.queuedCommentIds()).toContain(s.commentId);
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      expect((await s.state()).receipt).toEqual({ status: "skipped", error: "task_closed" });
      expect(await s.queuedCommentIds()).not.toContain(s.commentId);
      // The page refetches only on this event; without it the message stays shown as held.
      expect(updates).toContain(s.issueId);
    } finally { unsubscribe(); resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("control: outside the sweep, the production authorization already refuses the cancelled task", async () => {
    const s = await savedThenClosed("cancelled");
    try {
      // As releasing a run or a stopped run's cleanup resumes it: the owner's resume with no recovery sweep.
      const before = await s.readReceipt();
      const resumed = await resumeDeferredChatWake(db, { companyId: s.f.companyId, agentId: s.f.assignedAgentId,
        issueId: s.issueId, requestId: s.receipt.id }).then(value => ({ value }), (error: unknown) => ({ error }));
      const after = await s.state();
      console.log("REOPEN-AFTER-CANCEL outside", JSON.stringify({ after, resumed: "error" in resumed
        ? { error: String(resumed.error), details: (resumed.error as { details?: unknown }).details } : resumed }));
      // The work-start authorization refuses the cancelled task: the task's assignment no longer admits work.
      expect(resumed, "the specific refusal").toMatchObject({ error: { status: 403,
        details: { code: "chat_action_authorization_changed", authorityReason: "task_assignment" } } });
      expect(await s.readReceipt(), "the saved message is left exactly as it was").toEqual(before);
      expect(after).toEqual({ status: "cancelled", statusVersionDelta: 0, runs: [],
        receipt: { status: "deferred_issue_execution", error: before.error } });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);

  it("control: the sweep still reopens a task marked done after the message was saved, and queues a run", async () => {
    const s = await savedThenClosed("done");
    try {
      await s.heartbeat.resumeDeferredExecutionReceipts({ companyId: s.f.companyId });
      const after = await s.state();
      console.log("REOPEN-AFTER-CANCEL done", JSON.stringify(after));
      expect(after).toMatchObject({ status: "todo", statusVersionDelta: 1, runs: ["queued"], receipt: { status: "queued" } });
    } finally { resetProcessRunAdmissionForTests(); }
  }, 120_000);
});
