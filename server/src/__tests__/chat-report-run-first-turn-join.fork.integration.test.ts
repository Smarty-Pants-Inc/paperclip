import { randomUUID } from "node:crypto";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, agents, assets, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companies, companyMemberships,
  heartbeatRunEvents, heartbeatRuns, issueAttachments, issueComments, issueQuestionResponseDeliveries, issues } from "@paperclipai/db";
import { acknowledgeChatCompletionReply, chatCompletionDeliveryService, recordCompletedHandoffRead } from "../services/chat-completion-delivery.js";
import { findCommentaryBeforeOwnCard } from "../services/chat-prose-beside-card.js";
import { issueService } from "../services/issues.js";
import { resolveHeartbeatRunResponse } from "../services/heartbeat-run-summary.js";
import { deliverConversationComments, settleConversationTurn } from "../services/agent-conversations.js";
import { filterZombieCoalesceTarget, heartbeatService } from "../services/heartbeat.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { nativeQuestionSourceCommentId } from "../services/native-runtime/native-question-source.js";
import { projectNativeRuntimeRequest } from "../services/native-runtime/native-question-bridge.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { claimFirstTurnQueuedInput, readFirstTurnQueuedInputReceipt } from "../services/native-runtime/first-turn-queued-input.js";
import { deliveredQueuedCommentIds, firstTurnDeliveredCommentIds, recordTaskHistoryRead } from "../services/queued-comment-delivery.js";
import { conversationOwedInputs } from "../services/conversation-owed-input.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { findAutomaticSteeringHead } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { createHeartbeatRunPreparation, mergeCoalescedContextSnapshot, type WakeupOptions } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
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
    await db.insert(companies).values({ id: companyId, name: "Chat company", issuePrefix: `CH${companyId.slice(0, 6).toUpperCase()}`, requireBoardApprovalForNewAgents: false });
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
    await db.insert(issues).values({ id: issueId, companyId, identifier: `CH${companyId.slice(0, 6).toUpperCase()}-1`, title: "Chat", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: OWNER, conversationState: "active",
      executionRunId: reportRunId });
    // The finished task the report is about, and the queued completion delivery the report run answers.
    const taskId = randomUUID();
    await db.insert(issues).values({ id: taskId, companyId, identifier: `CH${companyId.slice(0, 6).toUpperCase()}-2`, title: "Task",
      status: "done", priority: "medium", assigneeAgentId: agentId });
    await db.insert(chatTaskHandoffs).values({ taskId, companyId, conversationId: issueId, agentId, sessionGeneration: 0 });
    await db.insert(chatCompletionDeliveries).values({ id: deliveryId, companyId, taskId, statusVersion: 1, status: "queued",
      targetRunId: reportRunId });
    return { companyId, agentId, issueId, reportRunId, deliveryId, taskId };
  }

  const send = async (f: Awaited<ReturnType<typeof chatWithQueuedReport>>, body: string, attachmentIds?: string[]) => {
    const response = await request(h.app(f.companyId, OWNER)).post(`/api/issues/${f.issueId}/comments`)
      .send({ body, clientRequestId: randomUUID(), attachmentIds });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    return response.body.id as string;
  };
  const deferredWakes = (f: { companyId: string; issueId: string }) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")))
    .then(rows => rows.filter(row => (row.payload as { issueId?: string } | null)?.issueId === f.issueId));
  type Chat = Awaited<ReturnType<typeof chatWithQueuedReport>>;
  const reportScope = (f: Chat) => and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.reportRunId));
  const chatScope = (f: Chat) => and(eq(issues.companyId, f.companyId), eq(issues.id, f.issueId));
  // The message the server would steer into the report's live turn next.
  const steeringHead = async (f: Chat) => {
    const [issue] = await db.select().from(issues).where(chatScope(f));
    const [report] = await db.select().from(heartbeatRuns).where(reportScope(f));
    return (await findAutomaticSteeringHead(db as never, issue!, report!, false))?.commentId ?? null;
  };
  const runsOf = (f: Chat) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, f.companyId));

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
    const [report] = await db.select().from(heartbeatRuns).where(reportScope(f));
    expect(readFirstTurnQueuedInputReceipt(report!)?.commentIds).toEqual([message]);

    // The provider accepts the turn and the report run answers in the chat.
    await appendHeartbeatRunEvent(db as never, { companyId: f.companyId, runId: f.reportRunId, agentId: f.agentId,
      eventType: "turn.accepted", stream: "system", level: "info", message: "turn accepted" });
    await reply(f, "The task is done. And the invoices are next.");
    // Counted delivered and answered: promotion drops a delivered comment (wake-queue adapters/postgres.ts), so the
    // deferred receipt makes no second run, and the chat owes the person nothing.
    expect([...await deliveredQueuedCommentIds(db as never, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
      commentIds: [message] })]).toEqual([message]);
    expect((await conversationOwedInputs(db as never, f.companyId, [f.issueId])).has(f.issueId)).toBe(false);
    // A later message can go into the report's live turn: each answer there is saved for what it answers.
    const later = await send(f, "And one more thing");
    expect(await steeringHead(f)).toBe(later);
  }, 120_000);

  // The real release drain that follows a run's end (wake-queue releaseIssueExecution): it promotes a deferred wake, or
  // cancels it when every message in it was already delivered.
  const releaseReportRun = (f: Chat) => {
    const prep = createHeartbeatRunPreparation(db);
    const state = createHeartbeatRunState(db);
    const unexpectedEscalation = async (): Promise<never> => { throw new Error("Unexpected stranded issue during release"); };
    return createWakeQueue(db, {
      resolveResponsibleUserId: input => prep.resolveResponsibleUserIdForRunSeed({ ...input, issueContext: input.issue,
        routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof prep.getRoutineEnvForExecutionIssue>>,
        source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"] }),
      getRoutineEnv: input => prep.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
      resolveSessionBeforeForWakeup: async input => {
        const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, input.companyId), eq(agents.id, input.agentId)));
        return state.resolveSessionBeforeForWakeup(agent!, input.taskKey);
      },
      wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot,
        shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: unexpectedEscalation, escalateStrandedRecoveryIssueInPlace: unexpectedEscalation },
    }).releaseIssueExecution({ companyId: f.companyId, runId: f.reportRunId, now: new Date(), suppressImmediateRecovery: true });
  };
  const seal = (f: Awaited<ReturnType<typeof chatWithQueuedReport>>) => claimFirstTurnQueuedInput(db as never,
    { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, runId: f.reportRunId });
  const sealed = async (f: Awaited<ReturnType<typeof chatWithQueuedReport>>) =>
    readFirstTurnQueuedInputReceipt((await db.select().from(heartbeatRuns).where(reportScope(f)))[0]!)?.commentIds;
  const accept = (f: Awaited<ReturnType<typeof chatWithQueuedReport>>) => appendHeartbeatRunEvent(db as never, { companyId: f.companyId,
    runId: f.reportRunId, agentId: f.agentId, eventType: "turn.accepted", stream: "system", level: "info", message: "turn accepted" });
  const endReport = (f: Awaited<ReturnType<typeof chatWithQueuedReport>>, status: "failed" | "succeeded") => db.update(heartbeatRuns)
    .set({ status, finishedAt: new Date(), ...(status === "failed" ? { errorCode: "adapter_failed", error: "provider failed" } : {}) })
    .where(reportScope(f));
  const assistantMessage = (f: Chat, text: string) => appendHeartbeatRunEvent(db, { companyId: f.companyId,
    runId: f.reportRunId, agentId: f.agentId, eventType: "item.completed", stream: "system", level: "info",
    payload: { prpEvent: { runId: f.reportRunId, payload: { kind: "agentMessage", channel: "final", text } } } });
  // The report run's final reply, saved and acknowledged on its completion delivery as the run finalizer does.
  const reply = async (f: Chat, body = "The task is done, and about your question: yes.") => {
    await assistantMessage(f, body);
    const [answer] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent",
      authorAgentId: f.agentId, body, createdByRunId: f.reportRunId }).returning();
    await acknowledgeChatCompletionReply(db as never, f.reportRunId, answer!.id);
    return answer!.id;
  };
  const progress = async (f: Chat, body: string) => {
    const tool = new PaperclipRunnerToolAuthority(db, { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: f.reportRunId });
    try {
      expect(await tool.execute({ tool: "report_progress", callId: randomUUID(), arguments: { body, idempotencyKey: randomUUID() } }))
        .toMatchObject({ commentId: expect.any(String) });
    } finally { tool.close(); }
  };
  it.each(["failed", "timed_out"] as const)("the text of a report turn that %s settles no report", async status => {
    const f = await chatWithQueuedReport();
    const [task] = await db.update(issues).set({ completedAt: new Date() })
      .where(and(eq(issues.companyId, f.companyId), eq(issues.id, f.taskId))).returning();
    // The turn read the finished task, noted that it was checking it, and then ended badly.
    await recordCompletedHandoffRead(db, { companyId: f.companyId, agentId: f.agentId, runId: f.reportRunId,
      task: { id: f.taskId, status: "done", statusVersion: 1 } });
    await db.update(heartbeatRuns).set({ status, finishedAt: new Date() }).where(reportScope(f));
    await reply(f, `I am checking ${task!.identifier}.`);
    const delivery = () => db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, f.deliveryId)).then(rows => rows[0]!);
    expect(await delivery()).toMatchObject({ status: "queued", responseCommentId: null });
    // The delivery's next passes try it again; they don't take the note for the report either.
    await chatCompletionDeliveryService(db, { wakeup: async () => null }).deliver(f.deliveryId);
    expect(await delivery()).toMatchObject({ status: "pending", responseCommentId: null });
  }, 60_000);

  const supersede = async (f: Chat) => {
    const svc = issueService(db);
    await svc.update(f.taskId, { status: "todo" });
    await expect(svc.addComment(f.issueId, "The task is done.", { agentId: f.agentId, runId: f.reportRunId },
      { authorizationReason: "paperclip_runner_protocol", completionReply: true })).rejects.toThrow("chat_completion_superseded");
  };
  // The runs, other than the report run, whose input carries the message.
  const runsTaking = async (f: Awaited<ReturnType<typeof chatWithQueuedReport>>, message: string) => (await runsOf(f))
    .filter(run => run.id !== f.reportRunId && JSON.stringify(run.contextSnapshot ?? {}).includes(message));
  const delivered = (f: Awaited<ReturnType<typeof chatWithQueuedReport>>, ids: string[]) => deliveredQueuedCommentIds(db as never,
    { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, commentIds: ids }).then(set => [...set].sort());

  it("a picture waits even when it is the only message as the chat starts its report on a finished task", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const f = await chatWithQueuedReport();
    const [asset] = await db.insert(assets).values({ companyId: f.companyId, provider: "local_disk", objectKey: randomUUID(),
      originalFilename: "march.png", contentType: "image/png", byteSize: 3, sha256: "0".repeat(64) }).returning();
    const [picture] = await db.insert(issueAttachments).values({ companyId: f.companyId, issueId: f.issueId, assetId: asset!.id }).returning();
    const message = await send(f, "What is wrong here?", [picture!.id]);
    const queue = await request(h.app(f.companyId, OWNER)).get(`/api/issues/${f.issueId}/queued-comments`).expect(200);
    expect(queue.body.entries.map((entry: { comment: { id: string } }) => entry.comment.id)).toEqual([message]);
    expect(queue.body.firstTurnCommentIds ?? []).toEqual([]);
    expect(await seal(f)).toBeNull();
    expect(await sealed(f)).toEqual([]);
    await accept(f);
    await reply(f, "The task is done.");
    await endReport(f, "succeeded");
    expect(await delivered(f, [message])).toEqual([]);
    expect((await conversationOwedInputs(db, f.companyId, [f.issueId])).get(f.issueId)?.commentId).toBe(message);
    await releaseReportRun(f);
    expect(await runsTaking(f, message)).toMatchObject([{ contextSnapshot: { wakeCommentIds: [message] } }]);
    const [linked] = await db.select().from(issueAttachments).where(eq(issueAttachments.id, picture!.id));
    expect(linked?.issueCommentId).toBe(message);
  }, 120_000);

  it.each([["ON", "true"], ["OFF", "false"]] as const)("a joined message keeps its wake, undelivered, when the report run fails after its turn was accepted (cross-process work %s)", async (_arm, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    const f = await chatWithQueuedReport();
    const message = await send(f, "Did the export include March?");
    await seal(f);
    expect(await sealed(f)).toEqual([message]);
    await accept(f);
    await progress(f, "Checking the export now...");
    await endReport(f, "failed");
    await releaseReportRun(f);
    // A failed chat run holds the chat (the release drain promotes nothing behind it), as for a message that never
    // joined. The joined message is in the same state as such a message: undelivered, owed, its wake still waiting,
    // so the chat's next drain gives it a run instead of cancelling it as already delivered.
    expect(await delivered(f, [message])).toEqual([]);
    expect((await deferredWakes(f)).some(wake => JSON.stringify(wake.payload).includes(message))).toBe(true);
    expect((await conversationOwedInputs(db as never, f.companyId, [f.issueId])).get(f.issueId)?.commentId).toBe(message);
  }, 120_000);

  it("a joined message gets its own run when the report run ends with its reply refused (no reply saved)", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const f = await chatWithQueuedReport();
    const message = await send(f, "Did the export include March?");
    await seal(f);
    await accept(f);
    await supersede(f);
    await endReport(f, "succeeded");
    await releaseReportRun(f);
    expect(await delivered(f, [message])).toEqual([]);
    expect(await runsTaking(f, message)).toHaveLength(1);
  }, 120_000);

  it("a joined message is answered once by the reply of a turn whose task was opened again meanwhile", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const f = await chatWithQueuedReport();
    const message = await send(f, "Did the export include March?");
    await seal(f);
    // The turn has begun with the report, and then the task is opened again.
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ chatCompletionUpdates: [{ id: f.taskId }] })}::jsonb` })
      .where(reportScope(f));
    await accept(f);
    await issueService(db).update(f.taskId, { status: "todo" });
    const body = "The task is done, and about your question: yes.";
    await assistantMessage(f, body);
    const answer = () => issueService(db).addComment(f.issueId, body, { agentId: f.agentId, runId: f.reportRunId },
      { authorizationReason: "paperclip_runner_protocol", completionReply: true });
    const posted = await answer();
    expect((await answer()).id, "asked again, it is the same answer").toBe(posted.id);
    await endReport(f, "succeeded");
    await releaseReportRun(f);
    expect(await delivered(f, [message])).toEqual([message]);
    expect(await runsTaking(f, message)).toEqual([]);
    expect((await conversationOwedInputs(db as never, f.companyId, [f.issueId])).has(f.issueId)).toBe(false);
    const shown = (await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).filter(comment => !comment.authorUserId);
    expect(shown.sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime()).map(comment => comment.authorType)).toEqual(["agent", "system"]);
    const [report] = await db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, f.deliveryId));
    expect(report).toMatchObject({ status: "superseded", responseCommentId: posted.id });
  }, 120_000);

  // A deleted task takes its report along, and only a report's receipt says that the turn's reply also answered the message.
  it.each(["the only", "one of two"] as const)("a joined message is answered once when %s reported task is deleted meanwhile", async which => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const f = await chatWithQueuedReport(), reports = [f.deliveryId];
    if (which === "one of two") {
      const taskId = randomUUID(), id = randomUUID();
      await db.insert(issues).values({ id: taskId, companyId: f.companyId, identifier: `CH${f.companyId.slice(0, 6).toUpperCase()}-3`, title: "Other task",
        status: "done", priority: "medium", assigneeAgentId: f.agentId });
      await db.insert(chatTaskHandoffs).values({ taskId, companyId: f.companyId, conversationId: f.issueId, agentId: f.agentId, sessionGeneration: 0 });
      await db.insert(chatCompletionDeliveries).values({ id, companyId: f.companyId, taskId, statusVersion: 1, status: "queued", targetRunId: f.reportRunId });
      reports.push(id);
    }
    const message = await send(f, "Did the export include March?");
    await seal(f);
    expect(await sealed(f)).toEqual([message]);
    await db.update(heartbeatRuns).set({ contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ chatCompletionDeliveryIds: reports,
      chatCompletionUpdates: reports.map(id => ({ id })) })}::jsonb` }).where(reportScope(f));
    await accept(f);
    await issueService(db).remove(f.taskId);
    const body = "The task is done, and about your question: yes.";
    await assistantMessage(f, body);
    const answers = await issueService(db).addComment(f.issueId, body, { agentId: f.agentId, runId: f.reportRunId },
      { authorizationReason: "paperclip_runner_protocol", completionReply: true }).then(() => 1, () => 0);
    await endReport(f, "succeeded");
    await releaseReportRun(f);
    expect(answers + (await runsTaking(f, message)).length, "one answer").toBe(1);
    expect(answers, "the turn's own answer stands while a report is left").toBe(which === "the only" ? 0 : 1);
    expect(await delivered(f, [message])).toEqual(which === "the only" ? [] : [message]);
    expect((await conversationOwedInputs(db as never, f.companyId, [f.issueId])).has(f.issueId)).toBe(which === "the only");
  }, 120_000);

  it.each([["ON", "true"], ["OFF", "false"]] as const)("a joined message gets its own run when the report run posts a progress note and its final reply is refused (cross-process work %s)", async (_arm, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    const f = await chatWithQueuedReport();
    const message = await send(f, "Did the export include March?");
    await seal(f);
    expect(await sealed(f)).toEqual([message]);
    await accept(f);
    // A progress note is never an answer (conversation-owed-input.ts): only the report run's final reply is.
    await progress(f, "Checking the export now...");
    await supersede(f);
    await endReport(f, "succeeded");
    await releaseReportRun(f);
    expect(await delivered(f, [message])).toEqual([]);
    expect(await runsTaking(f, message)).toHaveLength(1);
    expect((await conversationOwedInputs(db as never, f.companyId, [f.issueId])).get(f.issueId)?.commentId).toBe(message);
  }, 120_000);

  it.each([["ON", "true"], ["OFF", "false"]] as const)("a message sent after one joined the report run can go into its turn, and runs on its own when no reply there names it (cross-process work %s)", async (_arm, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    const f = await chatWithQueuedReport();
    const joined = await send(f, "Did the export include March?");
    await seal(f);
    expect(await sealed(f)).toEqual([joined]);
    await accept(f);
    const later = await send(f, "And April?");
    expect(await steeringHead(f)).toBe(later);
    // This turn never takes it: its reply answers the report and the joined message only.
    await reply(f);
    await endReport(f, "succeeded");
    await releaseReportRun(f);
    // The report's reply answers the joined message only; the later message gets the next run.
    expect(await delivered(f, [joined, later])).toEqual([joined]);
    expect(await runsTaking(f, joined)).toEqual([]);
    expect(await runsTaking(f, later)).toHaveLength(1);
  }, 120_000);

  it.each([["ON", "true"], ["OFF", "false"]] as const)("nothing sent behind a /new is steered into the report's turn (cross-process work %s)", async (_arm, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    const f = await chatWithQueuedReport();
    await accept(f);
    await send(f, "/new");
    await send(f, "Did the export include March?");
    // The /new waits for this turn to end, and what was written after it belongs to the new session.
    expect(await steeringHead(f)).toBeNull();
  }, 120_000);

  // Another person's message that already waits in the chat (the send route refuses one; a saved one can still be there).
  const sendAsOther = async (f: Chat, body: string) => {
    const id = randomUUID(), other = randomUUID();
    await db.insert(authUsers).values({ id: other, name: "Lee", email: `${other}@paperclip.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: other, status: "active", membershipRole: "operator" });
    await db.insert(issueComments).values({ id, companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: other, body });
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: other,
      idempotencyKey: `conversation-comment:${id}`, payload: { issueId: f.issueId, commentId: id, _paperclipWakeContext: {
        issueId: f.issueId, wakeReason: "issue_commented", wakeCommentId: id, wakeCommentIds: [id] } } });
    return id;
  };

  it("the report's turn takes nothing while another person's message waits before the chat person's", async () => {
    const f = await chatWithQueuedReport();
    await accept(f);
    await sendAsOther(f, "What about the rainfall?");
    await send(f, "Did the export include March?");
    expect(await steeringHead(f)).toBeNull();
  }, 60_000);

  it.each([["ON", "true"], ["OFF", "false"]] as const)("a message a stale report run did not take is not steered into it, and its steer is not counted delivered (cross-process work %s)", async (_arm, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    const f = await chatWithQueuedReport();
    // The person started a new session after the report run was queued: the report is stale, and takes nothing.
    await db.update(issues).set({ conversationSessionGeneration: 1 }).where(chatScope(f));
    const message = await send(f, "Did the export include March?");
    await seal(f);
    expect(await sealed(f) ?? []).toEqual([]);
    await accept(f);
    // The report belongs to the earlier session: the message is not steered into it.
    expect(await steeringHead(f)).toBeNull();
    // And if one had entered, entering alone proves nothing: no saved reply names the message.
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.reportRunId, agentId: f.agentId, seq: 100,
      eventType: "item.started", stream: "system", level: "info", sourceEventId: `${f.reportRunId}:100`, protocolSchemaVersion: 1,
      payload: { prpEvent: { schema: "paperclip.prp.event.v1", schemaVersion: 1, eventType: "item.started", sourceKind: "runner",
        sourceEventId: `${f.reportRunId}:100`, runId: f.reportRunId, turnId: "turn-1", itemId: `turn-1:input:${message}`,
        payload: { kind: "userMessage", text: "Did the export include March?" } } } });
    await reply(f, "The task is done.");
    await endReport(f, "succeeded");
    await releaseReportRun(f);
    expect(await delivered(f, [message])).toEqual([]);
    expect(await runsTaking(f, message)).toHaveLength(1);
  }, 120_000);

  // The report run read the chat's history and its accepted result cited the joined message, as a run
  // is told to do for a message that arrived while it worked. That is not the report's final reply.
  it.each([["ON", "true"], ["OFF", "false"]] as const)("a joined message the report run read and cited, with its final reply refused, gets its own run (cross-process work %s)", async (_arm, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    const f = await chatWithQueuedReport();
    const message = await send(f, "Check what we said earlier about March?");
    await seal(f);
    expect(await sealed(f)).toEqual([message]);
    await accept(f);
    const [saved] = await db.select().from(issueComments).where(and(eq(issueComments.companyId, f.companyId), eq(issueComments.id, message)));
    await recordTaskHistoryRead(db as never, { companyId: f.companyId, agentId: f.agentId, runId: f.reportRunId,
      comments: [{ id: message, updatedAt: saved!.updatedAt }] });
    await appendHeartbeatRunEvent(db as never, { companyId: f.companyId, runId: f.reportRunId, agentId: f.agentId,
      eventType: "run.result.accepted", stream: "system", level: "info", message: "result accepted",
      payload: { prpEvent: { payload: { result: { evidence: [{ ref: `comment:${message}` }] } } } } });
    // The task is reopened after the seal: the report's final reply is refused, and the run still succeeds.
    await supersede(f);
    await endReport(f, "succeeded");
    await releaseReportRun(f);
    expect(await delivered(f, [message])).toEqual([]);
    expect(await runsTaking(f, message)).toHaveLength(1);
  }, 120_000);

  // The report run prepared a file for its response (native-runner-file-handoff.ts posts "Prepared ...
  // for this response." as the run, not as its final reply), then its final reply was refused. That post answers
  // nothing: the chat still owes the person the joined message.
  it.each([["ON", "true"], ["OFF", "false"]] as const)("a joined message stays owed when the report run only prepared a file and its final reply was refused (cross-process work %s)", async (_arm, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    const f = await chatWithQueuedReport();
    const message = await send(f, "Can you send me the March export?");
    await seal(f);
    expect(await sealed(f)).toEqual([message]);
    await accept(f);
    await issueService(db as never).addComment(f.issueId, "Prepared March export.csv for this response.",
      { agentId: f.agentId, runId: f.reportRunId }, { authorizationReason: "paperclip_runner_protocol" });
    await supersede(f);
    await endReport(f, "succeeded");
    expect((await conversationOwedInputs(db as never, f.companyId, [f.issueId])).get(f.issueId)?.commentId).toBe(message);
    await releaseReportRun(f);
    expect(await delivered(f, [message])).toEqual([]);
    expect(await runsTaking(f, message)).toHaveLength(1);
    expect((await conversationOwedInputs(db as never, f.companyId, [f.issueId])).get(f.issueId)?.commentId).toBe(message);
  }, 120_000);

  it.each(["silent", "assistant", "semantic"] as const)("requires authored evidence for a delivered report summary (%s)", async source => {
    const f = await chatWithQueuedReport();
    const message = await send(f, "Did the export include March?");
    await seal(f);
    expect(await sealed(f)).toEqual([message]);
    await accept(f);
    // Same text in all three cases. Runner's default proposal cites an agent message even
    // when the provider ended without one. A real item or an authored result must still count.
    const summary = "Codex completed the requested work.";
    if (source === "assistant") await assistantMessage(f, summary);
    const nativeResult = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary,
      evidence: source === "semantic" ? [] : [{ ref: "provider:codex:agent-message" }] };
    await appendHeartbeatRunEvent(db, { companyId: f.companyId, runId: f.reportRunId, agentId: f.agentId,
      eventType: "run.result.accepted", stream: "system", level: "info", payload: { prpEvent: { payload: { result: nativeResult } } } });
    const response = resolveHeartbeatRunResponse({ nativeConversationFinalResponse: true, resultJson: { nativeResult } });
    expect(response.decision.chosenSource).toBe("semantic_result_summary");
    const comment = await issueService(db).addComment(f.issueId, response.text!, { agentId: f.agentId, runId: f.reportRunId },
      { authorizationReason: "paperclip_runner_protocol", completionReply: true });
    await db.update(heartbeatRuns).set({ resultJson: { nativeResult, presentationDecision: { ...response.decision, commentId: comment.id } } })
      .where(reportScope(f));
    await endReport(f, "succeeded");
    const answered = source !== "silent";
    expect.soft([...await firstTurnDeliveredCommentIds(db, { ...f, commentIds: [message] })]).toEqual(answered ? [message] : []);
    expect.soft((await conversationOwedInputs(db, f.companyId, [f.issueId])).has(f.issueId)).toBe(!answered);
    await releaseReportRun(f);
    expect.soft(await delivered(f, [message])).toEqual(answered ? [message] : []);
    expect(await runsTaking(f, message)).toHaveLength(answered ? 0 : 1);
  }, 60_000);

  it.each([true, false])("retry history alone cannot answer an opening in a report (report=%s)", async report => {
    const f = await chatWithQueuedReport();
    const message = await send(f, "Did the export include March?");
    await seal(f);
    await accept(f);
    await supersede(f);
    await endReport(f, "succeeded");
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, invocationSource: "automation",
      nativeIssueId: f.issueId, runtimeMode: "native", status: "succeeded", startedAt: new Date(), finishedAt: new Date(),
      retryOfRunId: f.reportRunId, contextSnapshot: { issueId: f.issueId, wakeReason: report ? "chat_task_completed" : "issue_commented",
        conversationSessionGeneration: 0, executionContinuation: { messages: [{ id: message }] } } });
    expect.soft(await delivered(f, [message])).toEqual(report ? [] : [message]);
    await releaseReportRun(f);
    expect(await runsTaking(f, message).then(runs => runs.filter(run => run.contextSnapshot?.wakeCommentId === message)))
      .toHaveLength(report ? 1 : 0);
  }, 60_000);

  it("a joined message the report run answered gets no second run, and a released message is not released again", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const f = await chatWithQueuedReport();
    const message = await send(f, "Did the export include March?");
    await seal(f);
    await accept(f);
    await reply(f);
    await endReport(f, "succeeded");
    await releaseReportRun(f);
    expect(await delivered(f, [message])).toEqual([message]);
    expect(await runsTaking(f, message)).toEqual([]);
    expect(await deferredWakes(f)).toEqual([]);
  }, 120_000);

  it.each([["ON", "true"], ["OFF", "false"]] as const)("two waiting messages: neither joins the report run's first turn, and each keeps its own run (cross-process work %s)", async (_arm, crossProcess) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess);
    const f = await chatWithQueuedReport();
    const first = await send(f, "Did the export include March?");
    const second = await send(f, "And April?");
    const view = await request(h.app(f.companyId, OWNER)).get(`/api/issues/${f.issueId}/queued-comments`);
    expect(view.body.firstTurnCommentIds ?? []).toEqual([]);
    const text = await seal(f);
    expect(text ?? "").not.toContain("March");
    expect(text ?? "").not.toContain("April");
    expect(await sealed(f)).toEqual([]);
    await accept(f);
    await reply(f);
    await endReport(f, "succeeded");
    await releaseReportRun(f);
    // Neither was delivered: the first message's wake gets the next run and the second waits behind it, as when no
    // report run is in the way.
    expect(await delivered(f, [first, second])).toEqual([]);
    expect(await runsTaking(f, first)).toHaveLength(1);
    expect((await deferredWakes(f)).some(wake => JSON.stringify(wake.payload).includes(second))).toBe(true);
  }, 120_000);

  it("keeps a targeted Interrupt in the promised first turn on an ordinary native task", async () => {
    const f = await h.seedQueue();
    const ids = f.commentIds;
    await db.update(heartbeatRuns).set({ responsibleUserId: OWNER, nativeIssueId: f.issueId })
      .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, f.runId)));
    await db.update(agentWakeupRequests).set({ reason: "issue_commented" })
      .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.id, f.wakeId)));
    const client = h.app(f.companyId, OWNER);
    const url = `/api/issues/${f.issueId}/queued-comments`;
    const queue = await request(client).get(url).expect(200);
    expect(queue.body.firstTurnCommentIds).toEqual(ids);
    const target = queue.body.entries[0].comment;
    const result = await request(client).post(`${url}/interrupt`).send({ queueId: f.wakeId, revision: queue.body.revision,
      target: { commentId: target.id, revision: target.updatedAt, targetRunId: f.runId } });
    expect(result.status, JSON.stringify(result.body)).toBe(200);
    const [saved] = await db.select().from(issueComments).where(and(eq(issueComments.companyId, f.companyId), eq(issueComments.id, target.id)));
    expect(saved!.chatDeliveryIntent?.mode).toBe("interrupt");
    expect(result.body.executionWait.reason).toBe("first_turn_pending");
    expect.soft(result.body.firstTurnCommentIds).toEqual(ids);
    const prompt = await claimFirstTurnQueuedInput(db, f);
    for (const id of ids) expect.soft(prompt).toContain(id);
  }, 60_000);

  it.each(["queue", "interrupt", "reset"] as const)("keeps %s outside the report in both preview and seal", async mode => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const f = await chatWithQueuedReport();
    let id: string;
    if (mode === "interrupt") {
      // Pause at the route's actual boundary: the comment and wake have committed, but planning
      // has not marked the wake with queuedCommentInterrupt yet.
      const saved = await issueService(db).addComment(f.issueId, "Stop and check March", { userId: OWNER }, {
        clientRequestId: randomUUID(), authorType: "user", chatDeliveryIntent: { mode, runId: f.reportRunId,
          revision: randomUUID(), state: "pending", submission: { status: "unresolved" } },
      });
      await deliverConversationComments(db, { id: f.issueId, companyId: f.companyId, conversationAgentId: f.agentId }, heartbeatService(db).wakeup);
      id = saved.id;
    } else {
      const response = await request(h.app(f.companyId, OWNER)).post(`/api/issues/${f.issueId}/comments`).send({
        body: mode === "queue" ? "After the report, check March" : "/new\n", clientRequestId: randomUUID(),
        ...(mode === "queue" ? { chatDelivery: { mode, runId: f.reportRunId } } : {}),
      });
      expect(response.status).toBe(201);
      if (mode === "queue") expect(response.body.chatDeliveryIntent).toMatchObject({ mode, state: "pending" });
      id = response.body.id;
    }
    const wakes = await deferredWakes(f);
    expect(wakes).toHaveLength(1);
    expect(wakes[0]!.payload?.queuedCommentInterrupt).toBeUndefined();
    const view = await request(h.app(f.companyId, OWNER)).get(`/api/issues/${f.issueId}/queued-comments`);
    expect(view.status).toBe(200);
    expect.soft(view.body.firstTurnCommentIds ?? []).toEqual([]);
    expect.soft(await seal(f)).toBeNull();
    expect.soft(await sealed(f)).toEqual([]);
    await accept(f);
    await reply(f);
    await endReport(f, "succeeded");
    await releaseReportRun(f);
    expect(await delivered(f, [id])).toEqual([]);
    expect(await runsTaking(f, id)).toHaveLength(1);
  }, 60_000);

  it.each([
    ["codex", "questions"], ["pi_rpc", "questions"], ["codex", "confirmation"], ["pi_rpc", "checkbox"],
    ["pi_rpc", "suggest_tasks"], ["codex", "ordinary"],
  ] as const)("a %s card-only response attributes only the joined opening (%s)", async (provider, mode) => {
    vi.stubEnv("PAPERCLIP_CHAT_PROSE_BESIDE_CARD", "0");
    const f = await chatWithQueuedReport();
    await db.update(agents).set({ adapterConfig: { provider } }).where(and(eq(agents.companyId, f.companyId), eq(agents.id, f.agentId)));
    const message = await send(f, "Export March, please");
    if (mode === "ordinary") await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId,
      wakeReason: "issue_commented", conversationSessionGeneration: 0, wakeCommentId: message } }).where(reportScope(f));
    await seal(f);
    expect(await sealed(f)).toEqual(mode === "ordinary" ? [] : [message]);
    await appendHeartbeatRunEvent(db, { companyId: f.companyId, runId: f.reportRunId, agentId: f.agentId,
      eventType: "turn.started", stream: "system", level: "info", payload: { prpEvent: { turnId: "turn-1" } } });
    await accept(f);
    const authority = new PaperclipRunnerToolAuthority(db, { ...f, runId: f.reportRunId });
    const options = [{ id: "csv", label: "CSV" }, { id: "pdf", label: "PDF" }];
    const answersOpening = mode !== "ordinary" && mode !== "suggest_tasks";
    try {
      const result = await authority.execute({ tool: "request_human_input", callId: randomUUID(), arguments: {
        interactionKind: mode === "ordinary" ? "confirmation" : mode, title: "March export", prompt: "Export March?",
        continuationPolicy: "wake_assignee", idempotencyKey: randomUUID(), payload: mode === "checkbox" ? { options }
          : mode === "questions" ? { questions: [{ id: "format", prompt: "Which format?", selectionMode: "single", options }] }
          : mode === "suggest_tasks" ? { tasks: [{ clientKey: "t1", title: "Check April" }] } : {},
      } });
      expect.soft(result).toMatchObject({ interaction: { sourceRunId: f.reportRunId, status: "pending",
        sourceCommentId: answersOpening ? message : null } });
    } finally { authority.close(); }
    if (mode === "ordinary") return;
    await endReport(f, "succeeded");
    const [report] = await db.select().from(heartbeatRuns).where(reportScope(f));
    expect(await settleConversationTurn(db, report!)).toBe(true);
    await releaseReportRun(f);
    expect.soft(await delivered(f, [message])).toEqual(answersOpening ? [message] : []);
    expect(await runsTaking(f, message)).toHaveLength(answersOpening ? 0 : 1);
  }, 60_000);

  it.each([true, false])("a live clarification is not a handoff when the report resumes (published=%s)", async published => {
    const f = await chatWithQueuedReport();
    await db.update(agents).set({ adapterConfig: { provider: "codex" } })
      .where(and(eq(agents.companyId, f.companyId), eq(agents.id, f.agentId)));
    const message = await send(f, "Export March, please");
    await seal(f);
    await accept(f);
    const runId = f.reportRunId, normalizedSessionId = randomUUID(), sourceInstanceId = randomUUID();
    const card = await projectNativeRuntimeRequest({ db, binding: { ...f, runId, normalizedSessionId, runnerSourceInstanceId: sourceInstanceId },
      event: { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceEventId: randomUUID(), sourceSeq: 1, priority: 0,
        sourceKind: "runner", sourceInstanceId, normalizedSessionId, runId, turnId: "turn-1", emittedAt: new Date().toISOString(),
        eventType: "runtime_request.created", payload: { request: { schema: "paperclip.runtime_request.v2", requestId: randomUUID(),
          requestKind: "runtime", type: "input", status: "pending", input: { schema: "paperclip.question_set.v1",
            questions: [{ id: "format", prompt: "Which format?", required: true, answerMode: "single_select",
              options: [{ id: "csv", label: "CSV" }, { id: "pdf", label: "PDF" }] }] } } } } });
    expect(card).toMatchObject({ continuationPolicy: "none", sourceCommentId: message, sourceRunId: runId });
    const answered = await issueThreadInteractionService(db).answerQuestions({ companyId: f.companyId, id: f.issueId }, card!.id,
      { answers: [{ questionId: "format", optionIds: ["csv"] }] }, { userId: OWNER });
    expect(answered.status).toBe("answered");
    // Persist the delivery receipt of request.resolve, not a new continuation wake. The
    // person answered the provider's clarification, not the other way around.
    const d = issueQuestionResponseDeliveries;
    expect(await db.update(d).set({ status: "delivered", deliveryMode: "steered", targetRunId: runId, acknowledgedAt: new Date() })
      .where(and(eq(d.companyId, f.companyId), eq(d.issueId, f.issueId), eq(d.interactionId, card!.id), eq(d.sourceRunId, runId)))
      .returning({ id: d.id })).toHaveLength(1);
    if (published) await reply(f, "Here is the March export in CSV.");
    else await supersede(f);
    await endReport(f, "succeeded");
    expect.soft([...await firstTurnDeliveredCommentIds(db, { ...f, commentIds: [message] })]).toEqual(published ? [message] : []);
    await releaseReportRun(f);
    expect.soft(await delivered(f, [message])).toEqual(published ? [message] : []);
    expect.soft(await runsTaking(f, message)).toHaveLength(published ? 0 : 1);
    expect((await conversationOwedInputs(db, f.companyId, [f.issueId])).get(f.issueId))
      .toEqual(published ? undefined : expect.objectContaining({ commentId: message, deliveryOwner: true }));
  }, 60_000);

  it.each([[true, false], [false, false], [true, true], [false, true]] as const)(
    "only a question card bound to the joined input prevents re-promotion (bound=%s, display prose=%s)", async (bound, display) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_CHAT_PROSE_BESIDE_CARD", display ? "1" : "0");
    const f = await chatWithQueuedReport();
    const message = await send(f, "Export March, please");
    await seal(f);
    expect(await sealed(f)).toEqual([message]);
    await accept(f);
    const sourceCommentId = await nativeQuestionSourceCommentId(db, { ...f, runId: f.reportRunId },
      { sourceEventId: randomUUID(), turnId: "turn-1" });
    expect(sourceCommentId).toBe(message);
    const card = await issueThreadInteractionService(db).create({ id: f.issueId, companyId: f.companyId }, {
      kind: "ask_user_questions", sourceRunId: f.reportRunId, ...(bound ? { sourceCommentId } : {}),
      continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "format", prompt: "Which format?",
        selectionMode: "single", options: [{ id: "csv", label: "CSV" }, { id: "pdf", label: "PDF" }] }] },
    }, { agentId: f.agentId, runId: f.reportRunId });
    expect(card).toMatchObject({ status: "pending", sourceCommentId: bound ? message : null });
    if (display) {
      const sessionId = randomUUID(), summary = "I am checking the format.";
      await appendHeartbeatRunEvent(db, { companyId: f.companyId, runId: f.reportRunId, agentId: f.agentId,
        eventType: "item.completed", stream: "system", level: "info", payload: { prpEvent: { runId: f.reportRunId,
          normalizedSessionId: sessionId, turnId: "turn-1", itemId: "note", payload: { kind: "agentMessage",
            channel: "progress", providerPhase: "commentary", text: summary } } } });
      const note = await findCommentaryBeforeOwnCard(db, { ...f, runId: f.reportRunId, sessionId, resultJson: {} });
      expect(note?.replyKey).toBeTruthy();
      const shown = await issueService(db).addComment(f.issueId, note!.text, { agentId: f.agentId, runId: f.reportRunId },
        { authorizationReason: "paperclip_runner_protocol", clientRequestId: note!.replyKey });
      // Even if a later result repeats the commentary and a stale acknowledgement points at
      // that row, it is a display comment. Only the exact card may consume this wake.
      await appendHeartbeatRunEvent(db, { companyId: f.companyId, runId: f.reportRunId, agentId: f.agentId,
        eventType: "run.result.accepted", stream: "system", level: "info", payload: { prpEvent: { payload: { result: {
          schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary, evidence: [],
        } } } } });
      await acknowledgeChatCompletionReply(db, f.reportRunId, shown.id);
    }
    await endReport(f, "succeeded");
    if (display && !bound) expect((await conversationOwedInputs(db, f.companyId, [f.issueId])).get(f.issueId)?.commentId).toBe(message);
    expect.soft([...await firstTurnDeliveredCommentIds(db, { ...f, commentIds: [message] })]).toEqual(bound ? [message] : []);
    await releaseReportRun(f);
    expect(await delivered(f, [message])).toEqual(bound ? [message] : []);
    expect(await runsTaking(f, message)).toHaveLength(bound ? 0 : 1);
  }, 60_000);

  it("a second message sent while the seal runs never joins with the first", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    for (let attempt = 0; attempt < 3; attempt++) {
      const f = await chatWithQueuedReport();
      const first = await send(f, "Did the export include March?");
      const [, second] = await Promise.all([seal(f), send(f, "And April?")]);
      const taken = await sealed(f) ?? [];
      expect(taken.length).toBeLessThanOrEqual(1);
      expect(taken).not.toContain(second);
      await accept(f);
      // Whatever joined, the second message is still waiting for a run and is not counted delivered.
      expect(await delivered(f, [second])).toEqual([]);
      expect((await deferredWakes(f)).some(wake => JSON.stringify(wake.payload).includes(second))).toBe(true);
      if (taken.length === 1) expect(taken).toEqual([first]);
    }
  }, 120_000);

  it("a message sent while an ordinary (non-report) chat run prepares keeps its own run, as today", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const f = await chatWithQueuedReport();
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_commented",
      conversationSessionGeneration: 0 } }).where(reportScope(f));
    await send(f, "Another thought");
    const firstTurn = await claimFirstTurnQueuedInput(db as never, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
      runId: f.reportRunId });
    expect(firstTurn ?? "").not.toContain("Another thought");
    expect((await deferredWakes(f)).length).toBe(1);
  }, 120_000);
});
