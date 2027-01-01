import { fork } from "node:child_process";
import { randomBytes, randomUUID as id } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq, getTableColumns, sql } from "drizzle-orm";
import {
  agents, agentWakeupRequests as wakes, authUsers, budgetReservations, channels, companies, companyMemberships, createDb,
  heartbeatRunEvents, heartbeatRuns as runs, issueComments, issueQuestionResponseDeliveries as deliveries, issues,
  issueThreadInteractions, issueTreeHoldMembers, issueTreeHolds, nativeRunFinalizations, type Db,
} from "@paperclipai/db";
import { DATABASE_WORK_CHANNEL, databaseWorkPending, subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { questionSetToAskUserQuestionsPayload, type AskUserQuestionsInteraction } from "@paperclipai/shared";
import type { PaperclipQuestionResponse, PaperclipQuestionSet } from "../vendor/paperclip-runner/index.js";
import { breakingDatabase, type Break } from "./helpers/breaking-database.fork.js";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createFreshIssueRunStore } from "../modules/wake-queue/adapters/postgres.js";
import { createQueuedCommentSteeringAdapter, findAutomaticSteeringHead, readBoardQueuedComments } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { deleteAgentDependencies } from "../services/agent-deletion.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { registerCrossProcessWorkTopic, startCrossProcessWork } from "../services/cross-process-work.js";
import { notifyDeferredWakesForIssue } from "../services/deferred-execution-notifications.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { buildExecutionContinuation } from "../services/execution-continuation.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";
import { HELD_ANSWER_PLACEHOLDER } from "../services/held-answer-reads.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { issueService } from "../services/issues.js";
import { claimFirstTurnQueuedInput } from "../services/native-runtime/first-turn-queued-input.js";
import { materializeNativeProviderCapacityRetry } from "../services/native-runtime/native-provider-capacity-retry.js";
import { invalidateNativeReplacementDiscovery, NATIVE_PRE_CLAIM_FAILURE_CODE, reconcileSafeNativeReplacements } from "../services/native-runtime/native-safe-replacement.js";
import { buildNativeSessionHandoff } from "../services/native-runtime/native-session-handoff.js";
import { returnQueuedStopInput, returnWakeComments, settleProviderReturnedStopInput } from "../services/person-stop-before-turn.js";
import { answerCustody, questionResponseDeliveryService, questionResponseDeliveryValues } from "../services/question-response-delivery.js";
import type { deliverNativeQuestionResponse } from "../services/native-runtime/native-question-bridge.js";
import { recordInteractionResponseRead, resultRevisionSql } from "../services/queued-interaction-response.js";
import { notifyQueuedRunDispatch } from "../services/run-dispatch-notifications.js";
import { requestTaskRetry } from "../services/task-retry.js";

let database: EmbeddedPostgresTestDatabase;
let db: Db;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("held-answers-");
  db = createDb(database.connectionString);
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => {
  // A Resume starts the runs it admits; let them settle before the database closes.
  await heartbeatService(db).drainActiveRunExecutions().catch(() => undefined);
  await db?.$client.end({ timeout: 5 });
  await database?.cleanup();
});

async function stopped(word: string, options: { chat?: boolean; unsteered?: boolean; text?: string } = {}) {
  const companyId = id(), issueId = id(), agentId = id(), userId = id(), interactionId = id(), runId = id();
  const earlier = new Date(Date.now() - 30_000);
  const scope = { companyId, issueId };
  await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
  await db.insert(companies).values({ id: companyId, name: word, issuePrefix: word, defaultResponsibleUserId: userId });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  const worker = async (workerId: string) => db.insert(agents).values({ id: workerId, companyId, name: workerId, role: "engineer", status: "idle", adapterType: "process" });
  await worker(agentId);
  const [task] = await db.insert(issues).values({ companyId, id: issueId, title: "Question", status: "in_progress", assigneeAgentId: agentId,
    responsibleUserId: userId, ...(options.chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" as const } : {}) }).returning();
  const [source] = await db.insert(runs).values({ ...scope, agentId, status: "succeeded", createdAt: earlier, finishedAt: earlier }).returning();
  const [card] = await db.insert(issueThreadInteractions).values({ ...scope, id: interactionId, createdByAgentId: agentId,
    kind: "ask_user_questions", status: "answered", sourceRunId: source.id, resolvedByUserId: userId, resolvedAt: earlier,
    payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [] }] },
    result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: options.text ?? word }], summaryMarkdown: `Which word? ${word}` } }).returning();
  const [answer] = await db.insert(wakes).values({ companyId, agentId, source: "automation", reason: "issue_commented",
    requestedByActorType: "user", requestedByActorId: userId, requestedAt: earlier,
    status: options.unsteered ? "deferred_issue_execution" : "cancelled", idempotencyKey: `question-response:${interactionId}`,
    payload: { issueId, interactionId, mutation: "interaction", interactionKind: "ask_user_questions", interactionStatus: "answered",
      _paperclipWakeContext: { issueId, interactionId, source: "issue.interaction.respond" } } }).returning();
  const pressedAt = new Date().toISOString();
  const [run] = await db.insert(runs).values({ ...scope, agentId, id: runId, runtimeMode: "native", nativeIssueId: issueId,
    status: "cancelled", contextSnapshot: { issueId }, resultJson: { personStop: { userId, requestedAt: pressedAt },
      queuedSteeringAcknowledgements: options.unsteered ? {} : { [interactionId]: { status: "acknowledged", queueId: answer.id } } } }).returning();
  await db.insert(deliveries).values({ ...questionResponseDeliveryValues(card as unknown as AskUserQuestionsInteraction),
    status: options.unsteered ? "fallback_queued" : "delivered", deliveryMode: options.unsteered ? "wake_fallback" : "steered", targetRunId: runId });
  if (options.unsteered) await db.transaction(tx => returnQueuedStopInput(tx, { ...scope, agentId, id: runId }, { userId, pressedAt }));
  else await settleProviderReturnedStopInput(db, run, [interactionId]);

  async function send(to = agentId, by = userId) {
    return db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
      const [comment] = await tx.insert(issueComments).values({ ...scope, authorType: "user", authorUserId: by, body: "Please continue" }).returning();
      const [wake] = await tx.insert(wakes).values({ companyId, agentId: to, source: "issue", reason: "issue_commented", status: "queued",
        requestedByActorType: "user", requestedByActorId: by, payload: { issueId, commentId: comment.id } }).returning();
      const store = createFreshIssueRunStore(tx, companyId);
      const admitted = await store.insertQueuedRun({ agentId: to, scopeKind: "issue", issueId, invocationSource: "issue", triggerDetail: "comment",
        responsibleUserId: userId, wakeupRequestId: wake.id, retryOfRunId: null, sessionIdBefore: null, continuationAttempt: 0,
        contextSnapshot: { issueId, wakeCommentId: comment.id, conversationSessionGeneration: task.conversationSessionGeneration } },
      { userId: by, commentId: comment.id });
      await store.bindReceipts({ wakeId: wake.id, runId: admitted.id });
      return admitted;
    });
  }
  async function start(target: string, to = agentId) {
    await db.update(issues).set({ executionRunId: target }).where(eq(issues.id, issueId));
    await db.update(runs).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId }).where(eq(runs.id, target));
    return claimFirstTurnQueuedInput(db, { ...scope, runId: target, agentId: to });
  }
  async function queue() {
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return readBoardQueuedComments({ executor: db, issue, activeRun: null,
      actor: { actorType: "user", actorId: userId, agentId: null, agentApiKeyId: null, runId: null } });
  }
  async function removeAgent() {
    await db.transaction(async tx => {
      await deleteAgentDependencies(tx as unknown as Db, companyId, agentId);
      await tx.delete(agents).where(eq(agents.id, agentId));
    });
  }
  const delivery = async () => (await db.select().from(deliveries).where(eq(deliveries.interactionId, interactionId)))[0];
  const reassign = (to: string | null) => issueService(db).update(issueId, { assigneeAgentId: to, assigneeUserId: to ? null : userId, actorUserId: userId });
  return { ...scope, agentId, userId, interactionId, send, start, queue, delivery, worker, reassign, removeAgent };
}

/** The lifted Pause's Resume of the messages the Pause saved: no new message, the real resume pass. Returns the run
 * the Resume admitted for the saved wake, and the answers that run's admission took. */
async function resumed(companyId: string, wakeKey: string) {
  await heartbeatService(db).resumeDeferredExecutionReceipts({ companyId });
  const [saved] = await db.select().from(wakes).where(and(eq(wakes.companyId, companyId), eq(wakes.idempotencyKey, wakeKey)));
  const [run] = saved?.runId ? await db.select().from(runs).where(eq(runs.id, saved.runId)) : [];
  const [admission] = run ? await db.select().from(wakes).where(eq(wakes.id, run.wakeupRequestId!)) : [];
  return run ? { runId: run.id, wake: admission, answers: (run.contextSnapshot?.stopHeldAnswerIds ?? []) as string[] } : null;
}

/** A run that an answer's fallback wake queued and that has not started. */
async function queuedByAnswer(word: string) {
  const companyId = id(), issueId = id(), agentId = id(), userId = id();
  const earlier = new Date(Date.now() - 30_000);
  await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
  await db.insert(companies).values({ id: companyId, name: word, issuePrefix: word, defaultResponsibleUserId: userId });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
  await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "idle", adapterType: "process" });
  await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
  const [asking] = await db.insert(runs).values({ companyId, agentId, issueId, status: "succeeded", createdAt: earlier, finishedAt: earlier }).returning();
  const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByAgentId: agentId,
    kind: "ask_user_questions", status: "answered", sourceRunId: asking.id, resolvedByUserId: userId, resolvedAt: earlier,
    payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [] }] },
    result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: word }], summaryMarkdown: `Which word? ${word}` } }).returning();
  await db.insert(deliveries).values({ ...questionResponseDeliveryValues(card as unknown as AskUserQuestionsInteraction),
    status: "fallback_queued", deliveryMode: "wake_fallback" });
  const [wake] = await db.insert(wakes).values({ companyId, agentId, source: "automation", reason: "issue_commented", status: "queued",
    requestedByActorType: "user", requestedByActorId: userId, requestedAt: earlier, idempotencyKey: `question-response:${card.id}`,
    payload: { issueId, interactionId: card.id, mutation: "interaction", interactionKind: "ask_user_questions", interactionStatus: "answered" } }).returning();
  const [run] = await db.insert(runs).values({ companyId, agentId, issueId, status: "queued", wakeupRequestId: wake.id,
    responsibleUserId: userId, contextSnapshot: { issueId, interactionId: card.id } }).returning();
  await db.update(wakes).set({ runId: run.id }).where(eq(wakes.id, wake.id));
  const hold = async () => {
    const [row] = await db.select().from(wakes).where(eq(wakes.id, wake.id));
    return { hold: row.status, reason: (row.payload?.executionWait as { reason?: string } | undefined)?.reason };
  };
  return { companyId, issueId, agentId, userId, wake, run, hold };
}

/** A run of the task (agentId's) is starting when the person writes again, so the message waits behind it. Reports
 * what that run's first turn took, then the opening of the message's own run once the starting run has finished. */
async function writeBehindStartingRun(f: { companyId: string; issueId: string; userId: string }, agentId: string, word: string,
  startingId?: string) {
  const { companyId, issueId, userId } = f;
  const runId = startingId ?? (await db.insert(runs).values({ companyId, agentId, issueId, contextSnapshot: { issueId } }).returning())[0].id;
  await db.update(runs).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId, responsibleUserId: userId }).where(eq(runs.id, runId));
  await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
  const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
    body: "Now finish the draft" }).returning();
  const [sent] = await db.insert(wakes).values({ companyId, agentId, status: "deferred_issue_execution", source: "issue",
    reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: message.id,
      _paperclipWakeContext: { issueId, wakeReason: "issue_commented", wakeCommentId: message.id, wakeCommentIds: [message.id] } } }).returning();
  const opening = (await claimFirstTurnQueuedInput(db, { companyId, issueId, runId, agentId })) ?? "";
  const took = { otherRunTookTheMessage: opening.includes(message.body), otherRunTookTheAnswer: opening.includes(word) };
  await db.update(runs).set({ status: "succeeded", finishedAt: new Date() }).where(eq(runs.id, runId));
  const own = await db.transaction(async tx => {
    const store = createFreshIssueRunStore(tx, companyId);
    const admitted = await store.insertQueuedRun({ agentId, scopeKind: "issue", issueId, invocationSource: "issue", triggerDetail: "comment",
      responsibleUserId: userId, wakeupRequestId: sent.id, retryOfRunId: null, sessionIdBefore: null, continuationAttempt: 0,
      contextSnapshot: { issueId, wakeCommentId: message.id } }, { userId, commentId: message.id });
    await store.bindReceipts({ wakeId: sent.id, runId: admitted.id });
    return admitted;
  });
  await db.update(issues).set({ executionRunId: own.id }).where(eq(issues.id, issueId));
  await db.update(runs).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId }).where(eq(runs.id, own.id));
  return { took, ownOpening: await claimFirstTurnQueuedInput(db, { companyId, issueId, runId: own.id, agentId }) };
}

describe("two held answers on one run", () => {
  /** One task, two answered cards, a different person each. One Stop saved both answers. */
  async function heldPair(olderCardFirst: boolean) {
    const companyId = id(), issueId = id(), agentId = id(), first = id(), second = id();
    const scope = { companyId, issueId };
    const ago = (seconds: number) => new Date(Date.now() - seconds * 1_000);
    const asked = ago(40), savedAt = ago(30);
    for (const userId of [first, second]) await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: asked, updatedAt: asked });
    await db.insert(companies).values({ id: companyId, name: "Pair", issuePrefix: `P${companyId.slice(0, 8)}`, defaultResponsibleUserId: first });
    for (const principalId of [first, second]) await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "idle", adapterType: "process" });
    const [task] = await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: first }).returning();
    const [asking] = await db.insert(runs).values({ ...scope, agentId, status: "succeeded", createdAt: asked, finishedAt: asked }).returning();
    const answered = { older: { userId: first, word: "OLDER-WORD", interactionId: id() }, newer: { userId: second, word: "NEWER-WORD", interactionId: id() } };
    for (const { userId, word, interactionId } of olderCardFirst ? [answered.older, answered.newer] : [answered.newer, answered.older]) {
      const [card] = await db.insert(issueThreadInteractions).values({ ...scope, id: interactionId, createdByAgentId: agentId,
        kind: "ask_user_questions", status: "answered", sourceRunId: asking.id, resolvedByUserId: userId, resolvedAt: asked,
        payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [] }] },
        result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: word }], summaryMarkdown: `Which word? ${word}` } }).returning();
      await db.insert(deliveries).values({ ...questionResponseDeliveryValues(card as unknown as AskUserQuestionsInteraction), status: "pending" });
    }
    const [saving] = await db.insert(runs).values({ ...scope, agentId, status: "cancelled", createdAt: asked, finishedAt: savedAt,
      contextSnapshot: { issueId }, resultJson: { personStop: { userId: first, requestedAt: savedAt.toISOString() } } }).returning();
    await db.transaction(tx => returnQueuedStopInput(tx, { ...scope, agentId, id: saving.id }, { userId: first, pressedAt: savedAt.toISOString() }));
    // A second run of the task, for the Stop that falls between the two people's messages.
    const [between] = await db.insert(runs).values({ ...scope, agentId, status: "queued", createdAt: asked, contextSnapshot: { issueId } }).returning();

    /** The person's message, admitted as their run. `at` is when they wrote it. */
    async function send(by: string, at = new Date()) {
      return db.transaction(async tx => {
        await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
        const [comment] = await tx.insert(issueComments).values({ ...scope, authorType: "user", authorUserId: by, body: "Please continue", createdAt: at }).returning();
        const [wake] = await tx.insert(wakes).values({ companyId, agentId, source: "issue", reason: "issue_commented", status: "queued",
          requestedByActorType: "user", requestedByActorId: by, requestedAt: at, payload: { issueId, commentId: comment.id } }).returning();
        const store = createFreshIssueRunStore(tx, companyId);
        const admitted = await store.insertQueuedRun({ agentId, scopeKind: "issue", issueId, invocationSource: "issue", triggerDetail: "comment",
          responsibleUserId: by, wakeupRequestId: wake.id, retryOfRunId: null, sessionIdBefore: null, continuationAttempt: 0,
          contextSnapshot: { issueId, wakeCommentId: comment.id, conversationSessionGeneration: task.conversationSessionGeneration } },
        { userId: by, commentId: comment.id });
        await store.bindReceipts({ wakeId: wake.id, runId: admitted.id });
        await tx.update(issues).set({ executionRunId: admitted.id }).where(eq(issues.id, issueId));
        return admitted;
      });
    }
    /** The first person's run fails before the provider starts: its bounded retry takes what their message reserved. */
    async function retried(runId: string) {
      await db.update(runs).set({ status: "failed", errorCode: "native_runner_process_exited", finishedAt: new Date(),
        resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(runs.id, runId));
      const scheduled = await heartbeatService(db).scheduleBoundedRetry(runId, { now: new Date() });
      if (scheduled.outcome !== "scheduled" || !scheduled.run) throw new Error("missing retry");
      return scheduled.run.id;
    }
    async function stopBetween() {
      const cancelled = await heartbeatService(db).cancelRun(between.id, "Cancelled by a user", {
        resultJson: { cancelledByActorType: "user", cancelledByUserId: first } });
      expect(cancelled?.status).toBe("cancelled");
    }
    /** The second person's Task Retry of the waiting run reserves their own saved answer on it. */
    async function pressRetry(runId: string) {
      const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: second, idempotencyKey: id(), observedRunId: runId });
      expect(receipt.accepted).toBe(true);
    }
    async function start(runId: string) {
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      await db.update(runs).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId }).where(eq(runs.id, runId));
      return (await claimFirstTurnQueuedInput(db, { ...scope, runId, agentId })) ?? "";
    }
    /** The provider accepts the turn that carried `opening`; then the run succeeds. */
    async function accepted(runId: string, opening: string) {
      const turnId = id(), sourceInstanceId = id();
      const text = JSON.stringify({ schema: "paperclip.native-model-envelope.v3", task: { prompt: opening } });
      for (const [sourceSeq, eventType, payload] of [[1, "turn.submitted", { text }], [2, "turn.accepted", {}]] as const) {
        const prpEvent = { turnId, payload };
        await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
          nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
      }
      await db.update(runs).set({ status: "succeeded", finishedAt: new Date() }).where(eq(runs.id, runId));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    }
    const delivery = async (which: keyof typeof answered) =>
      (await db.select().from(deliveries).where(eq(deliveries.interactionId, answered[which].interactionId)))[0];
    /** Both people's messages have reserved their answers on one waiting run. */
    async function bothReserved(stop: boolean) {
      const retry = await retried((await send(first, ago(20))).id);
      if (stop) await stopBetween();
      await pressRetry(retry);
      const [older, newer] = [await delivery("older"), await delivery("newer")];
      expect([older, newer]).toMatchObject([
        { status: "reserved", deliveryMode: "coalesced", targetRunId: retry },
        { status: "reserved", deliveryMode: "coalesced", targetRunId: retry },
      ]);
      expect(older.authorizingReceiptId).not.toBe(newer.authorizingReceiptId);
      return retry;
    }
    /** A linked channel message was steered into another turn. Stop gives it back to its original request. */
    async function returnChannelMessage() {
      const sentAt = ago(10), pressedAt = new Date();
      const [message] = await db.insert(issueComments).values({ ...scope, authorType: "user", authorUserId: second,
        body: "Earlier channel message", metadata: { version: 1, sourceChannel: "github", sections: [] }, createdAt: sentAt }).returning();
      const wakeId = id(), commentId = message.id;
      const [turn] = await db.insert(runs).values({ ...scope, agentId, status: "running", runtimeMode: "native",
        nativeIssueId: issueId, responsibleUserId: second, contextSnapshot: { issueId, wakeCommentIds: [commentId] },
        resultJson: { queuedSteeringAcknowledgements: { [commentId]: { status: "acknowledged", queueId: wakeId,
          turnId: id(), acknowledgedAt: sentAt.toISOString() } }, personStop: { userId: second, requestedAt: pressedAt.toISOString() } } }).returning();
      await db.insert(wakes).values({ id: wakeId, companyId, agentId, source: "issue", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: second, requestedAt: sentAt, idempotencyKey: `chat-inbound:${id()}`,
        status: "coalesced", runId: turn.id, payload: { issueId, commentId, _paperclipWakeContext: { wakeCommentIds: [commentId] } } });
      await db.update(issues).set({ executionRunId: turn.id }).where(eq(issues.id, issueId));
      await settleProviderReturnedStopInput(db, turn, [commentId]);
      const [stopped] = await db.update(runs).set({ status: "cancelled", finishedAt: pressedAt }).where(eq(runs.id, turn.id)).returning();
      expect(stopped.resultJson).toMatchObject({ personStopReadmitted: { [commentId]: wakeId } });
      return { wakeId, commentId };
    }
    return { first, second, companyId, issueId, agentId, send, retried, stopBetween, start, accepted, delivery, bothReserved, returnChannelMessage };
  }
  const times = (opening: string, word: string) => opening.split(word).length - 1;
  const saved = { status: "held", targetRunId: null, authorizingReceiptId: null };

  it.each([
    { cards: "older card first", olderCardFirst: true },
    { cards: "newer card first", olderCardFirst: false },
  ])("a Stop between their messages holds only the older one ($cards)", async ({ olderCardFirst }) => {
    const f = await heldPair(olderCardFirst);
    const run = await f.bothReserved(true);
    const opening = await f.start(run);
    expect({ older: times(opening, "OLDER-WORD"), newer: times(opening, "NEWER-WORD") }).toEqual({ older: 0, newer: 1 });
    expect(await f.delivery("older")).toMatchObject(saved);
    await f.accepted(run, opening);
    expect(await f.delivery("newer")).toMatchObject({ status: "delivered", targetRunId: run });
    const again = await f.start((await f.send(f.first)).id);
    expect({ older: times(again, "OLDER-WORD"), newer: times(again, "NEWER-WORD") }).toEqual({ older: 1, newer: 0 });
  });

  it("a returned channel message does not lift its author's Stop for an unrelated Retry", async () => {
    const f = await heldPair(true);
    const retry = await f.bothReserved(true);
    const { wakeId } = await f.returnChannelMessage();
    const reserved = await f.delivery("newer");
    expect(reserved.status).toBe("reserved");
    expect(reserved.authorizingReceiptId).not.toBe(wakeId);
    const opening = await f.start(retry);
    expect(opening).not.toContain("NEWER-WORD");
    await f.accepted(retry, opening);
    expect(await f.delivery("newer")).toMatchObject(saved);
    const next = (await f.send(f.second)).id;
    const sent = await f.start(next);
    expect(times(sent, "NEWER-WORD")).toBe(1);
    await f.accepted(next, sent);
    expect(await f.delivery("newer")).toMatchObject({ status: "delivered", targetRunId: next });
  });

  it("a returned channel message still carries its author's answer on its own request", async () => {
    const f = await heldPair(true);
    const { companyId, issueId, agentId, second } = f;
    const { wakeId, commentId } = await f.returnChannelMessage();
    const run = await db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
      const store = createFreshIssueRunStore(tx, companyId);
      const admitted = await store.insertQueuedRun({ agentId, scopeKind: "issue", issueId, invocationSource: "issue", triggerDetail: "comment",
        responsibleUserId: second, wakeupRequestId: wakeId, retryOfRunId: null, sessionIdBefore: null, continuationAttempt: 0,
        contextSnapshot: { issueId, wakeCommentId: commentId } }, { userId: second, commentId });
      await store.bindReceipts({ wakeId, runId: admitted.id });
      return admitted.id;
    });
    expect(await f.delivery("newer")).toMatchObject({ status: "reserved", authorizingReceiptId: wakeId, targetRunId: run });
    const opening = await f.start(run);
    expect(times(opening, "NEWER-WORD")).toBe(1);
    await f.accepted(run, opening);
    expect(await f.delivery("newer")).toMatchObject({ status: "delivered", targetRunId: run });
  });

  it("with no Stop between them both answers go once", async () => {
    const f = await heldPair(true);
    const opening = await f.start(await f.bothReserved(false));
    expect({ older: times(opening, "OLDER-WORD"), newer: times(opening, "NEWER-WORD") }).toEqual({ older: 1, newer: 1 });
  });

  it("an answer whose authorizing request is missing stays held, and the valid one beside it goes", async () => {
    const f = await heldPair(true);
    const run = await f.bothReserved(false);
    await db.update(deliveries).set({ authorizingReceiptId: id() }).where(eq(deliveries.id, (await f.delivery("older")).id));
    const opening = await f.start(run);
    expect({ older: times(opening, "OLDER-WORD"), newer: times(opening, "NEWER-WORD") }).toEqual({ older: 0, newer: 1 });
    expect(await f.delivery("older")).toMatchObject(saved);
  });

  it.each([
    { alone: "a Stop after their message", stop: true, missing: false },
    { alone: "a missing authorizing request", stop: false, missing: true },
  ])("one answer alone stays held: $alone", async ({ stop, missing }) => {
    const f = await heldPair(true);
    const run = await f.retried((await f.send(f.first, new Date(Date.now() - 20_000))).id);
    if (stop) await f.stopBetween();
    if (missing) await db.update(deliveries).set({ authorizingReceiptId: id() }).where(eq(deliveries.id, (await f.delivery("older")).id));
    expect(times(await f.start(run), "OLDER-WORD")).toBe(0);
    expect(await f.delivery("older")).toMatchObject(saved);
  });
});

describe("Stop-held question answers", () => {
  it.each([false, true])("5: bounded retry inherits only the unsealed Send (Stop retry: %s)", async stop => {
    const word = stop ? "SAGE" : "FIR";
    const f = await stopped(word);
    const first = await f.send();
    await db.update(issues).set({ executionRunId: first.id }).where(eq(issues.id, f.issueId));
    await db.update(runs).set({ status: "failed", errorCode: "native_runner_process_exited", finishedAt: new Date(),
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(runs.id, first.id));
    const heartbeat = heartbeatService(db);
    const scheduled = await heartbeat.scheduleBoundedRetry(first.id, { now: new Date() });
    expect(scheduled.outcome).toBe("scheduled");
    if (scheduled.outcome !== "scheduled" || !scheduled.run) throw new Error("missing retry");
    if (stop) {
      const cancelled = await heartbeat.cancelRun(scheduled.run.id, "Cancelled by a user", {
        resultJson: { cancelledByActorType: "user", cancelledByUserId: f.userId } });
      expect(cancelled?.status).toBe("cancelled");
      expect((await f.delivery()).status).toBe("held");
    }
    expect((await f.start(stop ? (await f.send()).id : scheduled.run.id))?.split(word)).toHaveLength(2);
  });

  it("a pre-provider resource wait's retry takes the Send's held answer", async () => {
    const f = await stopped("OSAGE");
    const first = await f.send();
    await db.update(issues).set({ executionRunId: first.id }).where(eq(issues.id, f.issueId));
    // A busy shared workspace defers the run before any provider work, as the scheduler records it.
    const now = new Date();
    await db.update(runs).set({ status: "cancelled", errorCode: "workspace_busy", finishedAt: now, resultJson: {
      executionRecovery: { kind: "workspace_wait", providerWorkStarted: false },
      cancellation: { source: "control_plane", expected: true, initiator: { type: "system" },
        reason: "Waiting for the shared project workspace", recordedAt: now.toISOString() } } }).where(eq(runs.id, first.id));
    const scheduled = await heartbeatService(db).scheduleBoundedRetry(first.id, { now, retryReason: "workspace_busy",
      wakeReason: "workspace_busy_retry", maxAttempts: 1, delayMs: 0 });
    expect(scheduled.outcome).toBe("scheduled");
    if (scheduled.outcome !== "scheduled" || !scheduled.run) throw new Error("missing retry");
    expect((await f.start(scheduled.run.id))?.split("OSAGE")).toHaveLength(2);
  });

  it.each([false, true])("5: capacity successor takes the undelivered reservation (Stop retry: %s)", async stop => {
    const f = await stopped(stop ? "SPARK" : "EMBER");
    const first = await f.send();
    await db.update(runs).set({ status: "failed", runtimeMode: "native", nativeIssueId: f.issueId }).where(eq(runs.id, first.id));
    const retry = await db.transaction(tx => materializeNativeProviderCapacityRetry({ ...f, tx: tx as unknown as Db, runId: first.id }));
    if (stop) {
      const result = await heartbeatService(db).cancelRun(retry!, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: f.userId } });
      expect(result?.status).toBe("cancelled");
      expect((await f.delivery()).status).toBe("held");
      expect((await f.start((await f.send()).id))?.match(/SPARK/g)).toHaveLength(1);
    } else {
      expect((await f.start(retry!))?.match(/EMBER/g)).toHaveLength(1);
      expect(await f.delivery()).toMatchObject({ status: "reserved", targetRunId: retry });
    }
  });

  it.each([
    { word: "ALDER", preClaim: false, stop: false }, { word: "OAK", preClaim: false, stop: true },
    { word: "CEDAR", preClaim: true, stop: false }, { word: "BIRCH", preClaim: true, stop: true },
  ])("5: safe replacement (pre-claim: $preClaim, Stop retry: $stop)", async ({ word, preClaim, stop }) => {
    const f = await stopped(word);
    const { companyId, agentId, issueId } = f;
    const first = await f.send();
    const workspace = await mkdtemp(join(tmpdir(), "answer-replacement-"));
    try {
      await db.update(agents).set({ adapterType: "paperclip_runner" }).where(eq(agents.id, agentId));
      await db.update(runs).set({ status: "failed", runtimeMode: "native", nativeIssueId: issueId,
        driverKind: preClaim ? "grok_bot_mcp" : "codex", runnerProfileJson: { recoveryEventInventoryVersion: 1,
          nativeExecutionInput: { schema: "paperclip.native-execution-input.v6", binding: { companyId, agentId, issueId, runId: first.id },
            provider: { kind: preClaim ? "grok_bot" : "codex" }, workspace: preClaim ? { access: "none", cwd: null } : { cwd: workspace } } },
      }).where(eq(runs.id, first.id));
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: first.id, phase: "terminal_failure", attempt: preClaim ? 0 : 1,
        failureCode: preClaim ? NATIVE_PRE_CLAIM_FAILURE_CODE : "native_provider_terminal_failed",
        failureDetail: { originalFailureCode: "fixture_checkpoint_unusable" } });
      invalidateNativeReplacementDiscovery(db);
      expect((await reconcileSafeNativeReplacements(db)).scheduled).toBe(1);
      const [retry] = await db.select().from(runs).where(eq(runs.retryOfRunId, first.id));
      expect(retry.status).toBe("scheduled_retry");
      if (stop) {
        const cancelled = await heartbeatService(db).cancelRun(retry.id, "Cancelled by a user", {
          resultJson: { cancelledByActorType: "user", cancelledByUserId: f.userId } });
        expect(cancelled?.status).toBe("cancelled");
        expect((await f.delivery()).status).toBe("held");
      }
      expect((await f.start(stop ? (await f.send()).id : retry.id))?.split(word)).toHaveLength(2);
    } finally {
      await rm(workspace, { recursive: true, force: true });
    }
  });

  it("5: exhausting configuration recovery without an execution claim keeps the answer", async () => {
    const f = await stopped("ROWAN");
    const first = await f.send();
    // Requeue cannot reacquire the task's lost execution claim. This is the
    // last allowed cleanup attempt; run the actual recovery/terminal writer.
    await db.update(runs).set({ status: "scheduled_retry", scheduledRetryAt: new Date(0),
      errorCode: "configuration_superseded", scheduledRetryReason: "configuration_superseded",
      resultJson: { configurationSupersession: { state: "cleanup_pending", recoveryAttempts: 2,
        controllerBootId: currentControllerBootId() } } }).where(eq(runs.id, first.id));
    await heartbeatService(db).promoteDueScheduledRetries(new Date());
    const [terminal] = await db.select().from(runs).where(eq(runs.id, first.id));
    expect(terminal.errorCode).toBe("configuration_incomplete");
    expect((await f.delivery()).status).toBe("held");
    expect((await f.start((await f.send()).id))?.match(/ROWAN/g)).toHaveLength(1);
  });

  it("6: a missing-comment successor cannot replay an accepted opening, even with copied context", async () => {
    const f = await stopped("FLINT");
    const first = await f.send();
    const opening = await f.start(first.id);
    const sourceInstanceId = id();
    async function recordTurn(eventType: string, sourceSeq: number, turnId: string, prompt?: string) {
      const prpEvent = { turnId, payload: prompt ? { text: JSON.stringify({ task: { prompt } }) } : {} };
      await appendHeartbeatRunEvent(db, { companyId: f.companyId, agentId: f.agentId, runId: first.id,
        eventType, payload: { prpEvent }, nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq,
          protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    }
    await recordTurn("turn.submitted", 1, "other-turn", "unrelated work");
    await recordTurn("turn.accepted", 2, "other-turn");
    expect((await f.delivery()).status).toBe("reserved");
    await recordTurn("turn.submitted", 3, "accepted-turn", `Please continue\n\n${opening}`);
    await recordTurn("turn.accepted", 4, "accepted-turn");
    const [finished] = await db.update(runs).set({ status: "succeeded" }).where(eq(runs.id, first.id)).returning();
    const [retry] = await db.insert(runs).values({ companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, retryOfRunId: first.id,
      responsibleUserId: f.userId, contextSnapshot: { ...finished.contextSnapshot, wakeReason: "missing_issue_comment", missingIssueCommentForRunId: first.id } }).returning();
    expect((await f.start(retry.id)) ?? "").not.toContain("FLINT");
    expect(await f.delivery()).toMatchObject({ status: "delivered", targetRunId: first.id, targetTurnId: "accepted-turn" });
    expect(opening?.match(/FLINT/g)).toHaveLength(1);
  });

  it("7: an Agent Chat opening carries the question and answer, not just ids", async () => {
    const f = await stopped("GROVE", { chat: true });
    const opening = await f.start((await f.send()).id);
    expect(opening).toContain("Which word?");
    expect(opening?.match(/GROVE/g)).toHaveLength(1);
  });

  it("7b: /new retires a prior session's held answer and fences custody by conversation generation", async () => {
    const { prepareConversationTurn } = await import("../services/agent-conversations.js");
    const f = await stopped("CHESTNUT", { chat: true });
    expect((await f.queue()).executionWait?.reason).toBe("person_stop_answer");
    // The person starts a fresh conversation session with /new.
    const [resetComment] = await db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId, body: "/new",
      createdAt: new Date(Date.now() - 10_000),
    }).returning();
    const [resetWake] = await db.insert(wakes).values({
      companyId: f.companyId, agentId: f.agentId, source: "issue", reason: "issue_commented", status: "queued",
      requestedByActorType: "user", requestedByActorId: f.userId, payload: { issueId: f.issueId, commentId: resetComment.id },
    }).returning();
    const resetRun = await db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, f.issueId)).for("update");
      const store = createFreshIssueRunStore(tx, f.companyId);
      const admitted = await store.insertQueuedRun({
        agentId: f.agentId, scopeKind: "issue", issueId: f.issueId, invocationSource: "issue", triggerDetail: "comment",
        responsibleUserId: f.userId, wakeupRequestId: resetWake.id, retryOfRunId: null, sessionIdBefore: null, continuationAttempt: 0,
        contextSnapshot: { issueId: f.issueId, wakeCommentId: resetComment.id, conversationSessionGeneration: 0 },
      }, { userId: f.userId, commentId: resetComment.id });
      await store.bindReceipts({ wakeId: resetWake.id, runId: admitted.id });
      return admitted;
    });
    const prepared = await prepareConversationTurn(db, resetRun);
    expect(prepared.reset).toBe(true);
    await db.update(runs).set({ status: "succeeded", finishedAt: new Date(), contextSnapshot: prepared.context }).where(eq(runs.id, resetRun.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    // Old held answer is retired and no longer shown as a saved hold in the new conversation.
    expect(await f.delivery()).toMatchObject({ status: "failed", lastErrorCode: "conversation_session_reset", targetRunId: null });
    expect((await f.queue()).executionWait).toBeUndefined();
    const { issueThreadInteractionService } = await import("../services/issue-thread-interactions.js");
    // Hydrate with a real option so listForIssue validates the schema end to end, and verify the card carries a plain notice.
    await db.update(issueThreadInteractions).set({
      payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single",
        options: [{ id: "word", label: "Write a word", freeText: true }] }] },
    }).where(eq(issueThreadInteractions.id, f.interactionId));
    const cardsAfterReset = await issueThreadInteractionService(db).listForIssue(f.issueId);
    const retiredCard = cardsAfterReset.find(card => card.id === f.interactionId);
    expect(retiredCard).toMatchObject({
      status: "answered",
      result: expect.objectContaining({
        reason: "Not sent: the conversation was restarted with /new.",
      }),
    });
    expect(JSON.stringify(retiredCard?.result)).toContain("CHESTNUT");
    // A plain Send in the new generation never replays the old session's held answer.
    const sendInCurrentGeneration = async (body: string) => db.transaction(async tx => {
      const [issue] = await tx.select().from(issues).where(eq(issues.id, f.issueId)).for("update");
      const [comment] = await tx.insert(issueComments).values({
        companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId, body,
      }).returning();
      const [wake] = await tx.insert(wakes).values({
        companyId: f.companyId, agentId: f.agentId, source: "issue", reason: "issue_commented", status: "queued",
        requestedByActorType: "user", requestedByActorId: f.userId, payload: { issueId: f.issueId, commentId: comment.id },
      }).returning();
      const store = createFreshIssueRunStore(tx, f.companyId);
      const admitted = await store.insertQueuedRun({
        agentId: f.agentId, scopeKind: "issue", issueId: f.issueId, invocationSource: "issue", triggerDetail: "comment",
        responsibleUserId: f.userId, wakeupRequestId: wake.id, retryOfRunId: null, sessionIdBefore: null, continuationAttempt: 0,
        contextSnapshot: { issueId: f.issueId, wakeCommentId: comment.id, conversationSessionGeneration: issue.conversationSessionGeneration },
      }, { userId: f.userId, commentId: comment.id });
      await store.bindReceipts({ wakeId: wake.id, runId: admitted.id });
      return admitted;
    });
    const afterReset = await sendInCurrentGeneration("Start fresh");
    expect(afterReset.contextSnapshot?.stopHeldAnswerIds).toBeUndefined();
    expect((await f.start(afterReset.id)) ?? "").not.toContain("CHESTNUT");
    await db.update(runs).set({ status: "succeeded", finishedAt: new Date() }).where(eq(runs.id, afterReset.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    // Control: a new question asked and held AFTER /new still delivers once in the new session.
    const [gen1Source] = await db.insert(runs).values({
      companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, status: "succeeded",
      contextSnapshot: { issueId: f.issueId, conversationSessionGeneration: 1 },
    }).returning();
    const afterBoundary = new Date(resetComment.createdAt.getTime() + 1_000);
    const [gen1Card] = await db.insert(issueThreadInteractions).values({
      companyId: f.companyId, issueId: f.issueId, createdByAgentId: f.agentId, kind: "ask_user_questions", status: "answered",
      sourceRunId: gen1Source.id, resolvedByUserId: f.userId, createdAt: afterBoundary, resolvedAt: afterBoundary,
      payload: { version: 1, questions: [{ id: "q", prompt: "New session word?", selectionMode: "single", options: [] }] },
      result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: "HEMLOCK" }], summaryMarkdown: "New session word? HEMLOCK" },
    }).returning();
    const [gen1StopRun] = await db.insert(runs).values({
      companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, runtimeMode: "native", nativeIssueId: f.issueId,
      status: "cancelled", contextSnapshot: { issueId: f.issueId, conversationSessionGeneration: 1 },
      resultJson: { personStop: { userId: f.userId, requestedAt: new Date(afterBoundary.getTime() + 1_000).toISOString() } },
    }).returning();
    await db.insert(deliveries).values({
      ...questionResponseDeliveryValues(gen1Card as unknown as AskUserQuestionsInteraction),
      status: "reserved", deliveryMode: "steered", targetRunId: gen1StopRun.id,
    });
    await settleProviderReturnedStopInput(db, gen1StopRun, [gen1Card.id]);
    const gen1Send = await sendInCurrentGeneration("Continue new session");
    const gen1Opening = await f.start(gen1Send.id);
    expect(gen1Opening).toContain("New session word?");
    expect(gen1Opening?.match(/HEMLOCK/g)).toHaveLength(1);
    // Defense-in-depth control: even if generation advances directly without resetConversation, reserve() refuses prior-generation holds.
    const f2 = await stopped("SASSAFRAS", { chat: true });
    await db.update(issues).set({ conversationSessionGeneration: 1 }).where(eq(issues.id, f2.issueId));
    expect((await f2.queue()).executionWait).toBeUndefined();
    const gen1Run2 = await db.transaction(async tx => {
      const [comment] = await tx.insert(issueComments).values({
        companyId: f2.companyId, issueId: f2.issueId, authorType: "user", authorUserId: f2.userId, body: "Fresh topic",
      }).returning();
      const [wake] = await tx.insert(wakes).values({
        companyId: f2.companyId, agentId: f2.agentId, source: "issue", reason: "issue_commented", status: "queued",
        requestedByActorType: "user", requestedByActorId: f2.userId, payload: { issueId: f2.issueId, commentId: comment.id },
      }).returning();
      const store = createFreshIssueRunStore(tx, f2.companyId);
      const admitted = await store.insertQueuedRun({
        agentId: f2.agentId, scopeKind: "issue", issueId: f2.issueId, invocationSource: "issue", triggerDetail: "comment",
        responsibleUserId: f2.userId, wakeupRequestId: wake.id, retryOfRunId: null, sessionIdBefore: null, continuationAttempt: 0,
        contextSnapshot: { issueId: f2.issueId, wakeCommentId: comment.id, conversationSessionGeneration: 1 },
      }, { userId: f2.userId, commentId: comment.id });
      await store.bindReceipts({ wakeId: wake.id, runId: admitted.id });
      return admitted;
    });
    expect(gen1Run2.contextSnapshot?.stopHeldAnswerIds).toBeUndefined();
    expect((await f2.start(gen1Run2.id)) ?? "").not.toContain("SASSAFRAS");
  });

  it("7c: an ordinary post-/new Chat Send through the real outbox stamps generation under the issue lock and delivers a new-session held answer", async () => {
    const { deliverConversationComments, prepareConversationTurn } = await import("../services/agent-conversations.js");
    const f = await stopped("BOXWOOD", { chat: true });
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, f.agentId));
    // Advance conversation session to generation 1 via /new.
    const [resetComment] = await db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId, body: "/new",
      createdAt: new Date(Date.now() - 10_000),
    }).returning();
    const [resetWake] = await db.insert(wakes).values({
      companyId: f.companyId, agentId: f.agentId, source: "issue", reason: "issue_commented", status: "queued",
      requestedByActorType: "user", requestedByActorId: f.userId, payload: { issueId: f.issueId, commentId: resetComment.id },
    }).returning();
    const [resetRun] = await db.insert(runs).values({
      companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, wakeupRequestId: resetWake.id, status: "running",
      responsibleUserId: f.userId, contextSnapshot: { issueId: f.issueId, wakeCommentId: resetComment.id, conversationSessionGeneration: 0 },
    }).returning();
    const prepared = await prepareConversationTurn(db, resetRun);
    expect(prepared.reset).toBe(true);
    await db.update(runs).set({ status: "succeeded", finishedAt: new Date(), contextSnapshot: prepared.context }).where(eq(runs.id, resetRun.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    // Ask and Stop-hold a brand new question in generation 1.
    const [gen1Source] = await db.insert(runs).values({
      companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, status: "succeeded",
      contextSnapshot: { issueId: f.issueId, conversationSessionGeneration: 1 },
    }).returning();
    const afterBoundary = new Date(resetComment.createdAt.getTime() + 1_000);
    const [gen1Card] = await db.insert(issueThreadInteractions).values({
      companyId: f.companyId, issueId: f.issueId, createdByAgentId: f.agentId, kind: "ask_user_questions", status: "answered",
      sourceRunId: gen1Source.id, resolvedByUserId: f.userId, createdAt: afterBoundary, resolvedAt: afterBoundary,
      payload: { version: 1, questions: [{ id: "q", prompt: "Post-reset word?", selectionMode: "single", options: [] }] },
      result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: "LINDEN" }], summaryMarkdown: "Post-reset word? LINDEN" },
    }).returning();
    const [gen1StopRun] = await db.insert(runs).values({
      companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, runtimeMode: "native", nativeIssueId: f.issueId,
      status: "cancelled", contextSnapshot: { issueId: f.issueId, conversationSessionGeneration: 1 },
      resultJson: { personStop: { userId: f.userId, requestedAt: new Date(afterBoundary.getTime() + 1_000).toISOString() } },
    }).returning();
    await db.insert(deliveries).values({
      ...questionResponseDeliveryValues(gen1Card as unknown as AskUserQuestionsInteraction),
      status: "reserved", deliveryMode: "steered", targetRunId: gen1StopRun.id,
    });
    await settleProviderReturnedStopInput(db, gen1StopRun, [gen1Card.id]);
    // Keep the agent's single concurrency slot busy on an unrelated task so the real outbox admits a queued run without spawning a process.
    await db.insert(runs).values({
      companyId: f.companyId, agentId: f.agentId, invocationSource: "automation", triggerDetail: "system",
      status: "running", startedAt: new Date(), contextSnapshot: { wakeReason: "test_busy_slot" },
    });
    // Ordinary Send in generation 1 delivered through the real conversation outbox (no hand-supplied conversationSessionGeneration).
    const [sentComment] = await db.insert(issueComments).values({
      companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId,
      origin: "comment", clientRequestId: id(), body: "Carry on in the new session",
    }).returning();
    const [chatIssue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(await deliverConversationComments(db, chatIssue, heartbeatService(db).wakeup)).toBe("delivered");
    const [admittedWake] = await db.select().from(wakes).where(and(eq(wakes.companyId, f.companyId),
      eq(wakes.idempotencyKey, `conversation-comment:${sentComment.id}`)));
    expect(admittedWake?.runId).toBeTruthy();
    const [admittedRun] = await db.select().from(runs).where(eq(runs.id, admittedWake!.runId!));
    expect(admittedRun.contextSnapshot?.conversationSessionGeneration).toBe(1);
    expect(admittedRun.contextSnapshot?.stopHeldAnswerIds).toEqual([gen1Card.id]);
    const opening = await f.start(admittedRun.id);
    expect(opening).toContain("Post-reset word?");
    expect(opening?.match(/LINDEN/g)).toHaveLength(1);
    expect(opening ?? "").not.toContain("BOXWOOD");
  });

  it("10: an answer follows the task through a person to another agent", async () => {
    const f = await stopped("JUNIPER");
    const next = id();
    await f.worker(next);
    await f.reassign(null);
    expect((await f.queue()).executionWait?.reason).toBe("person_stop_answer");
    await f.reassign(next);
    expect((await f.queue()).executionWait?.reason).toBe("person_stop_answer");
    expect((await f.start((await f.send(next)).id, next))?.match(/JUNIPER/g)).toHaveLength(1);
    // The purge refuses an agent that asked a question (as before this change); nothing is lost or detached.
    await expect(f.removeAgent()).rejects.toThrow();
    expect((await f.delivery()).status).toBe("reserved");
  });

  it("10: deleting the questioner is refused, and the card and its saved answer stay held", async () => {
    const f = await stopped("PINE");
    await expect(f.removeAgent()).rejects.toThrow();
    expect((await f.queue()).executionWait?.reason).toBe("person_stop_answer");
    const next = id();
    await f.worker(next);
    await f.reassign(next);
    expect((await f.start((await f.send(next)).id, next))?.match(/PINE/g)).toHaveLength(1);
  });

  it("8: an ambiguous dispatch stays visible across recovery and needs a new Send", async () => {
    const f = await stopped("HAZEL");
    const first = await f.send();
    expect(await f.start(first.id)).toContain("HAZEL");
    expect(await f.start(first.id)).toBeNull();
    expect((await f.delivery()).status).toBe("held");
    await db.update(runs).set({ status: "failed" }).where(eq(runs.id, first.id));
    const retry = await db.transaction(tx => materializeNativeProviderCapacityRetry({ ...f, tx: tx as unknown as Db, runId: first.id }));
    expect(await f.start(retry!)).toBeNull();
    expect((await f.start((await f.send()).id))?.match(/HAZEL/g)).toHaveLength(1);
  });

  it("10: reassignment revokes a queued run's reservation", async () => {
    const f = await stopped("LIME");
    const old = await f.send();
    const next = id();
    await f.worker(next);
    await f.reassign(next);
    expect(await f.start(old.id)).toBeNull();
    expect((await f.start((await f.send(next)).id, next))?.match(/LIME/g)).toHaveLength(1);
  });

  it("11: another person's message cannot take the answer", async () => {
    const f = await stopped("KESTREL");
    const other = id();
    await db.insert(authUsers).values({ id: other, name: "Other", email: `${other}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    expect(await f.start((await f.send(f.agentId, other)).id)).toBeNull();
    expect((await f.delivery()).status).toBe("held");
    expect(await f.start((await f.send()).id)).toContain("KESTREL");
  });

  it("a deliberate model correction Retry carries the answer even without comment coalescing", async () => {
    const f = await stopped("MOSS", { chat: true });
    const requestId = id();
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const retry = await db.transaction(async tx => {
      const sourceRunId = id();
      const taskRetry = { schema: "paperclip.task-retry.v1", generationId: requestId, actorId: f.userId, sourceRunId, strategy: "continue",
        modelCorrection: { model: "model", effort: "high", resolvedModel: "provider/model", sessionGeneration: issue.conversationSessionGeneration } };
      await tx.insert(wakes).values({ companyId: f.companyId, agentId: f.agentId, id: requestId, status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: f.userId, source: "on_demand", triggerDetail: "manual", reason: "task_retry",
        idempotencyKey: `task-retry:${requestId}`, payload: { issueId: f.issueId, taskRetry } });
      return createFreshIssueRunStore(tx, f.companyId).insertQueuedRun({ agentId: f.agentId, scopeKind: "issue", issueId: f.issueId,
        invocationSource: "on_demand", triggerDetail: "manual", responsibleUserId: f.userId, wakeupRequestId: requestId,
        retryOfRunId: null, sessionIdBefore: null, continuationAttempt: 0,
        contextSnapshot: { issueId: f.issueId, conversationSessionGeneration: issue.conversationSessionGeneration } },
      { userId: f.userId, retryId: requestId });
    });
    expect((await f.start(retry.id))?.match(/MOSS/g)).toHaveLength(1);
  });

  it.each([
    { word: "LARCH", chat: false, outcome: "read" }, { word: "BEECH", chat: true, outcome: "read" },
    { word: "ASH", chat: false, outcome: "refused" }, { word: "ELM", chat: true, outcome: "returned" },
  ])("12: steer the author's message with its answer ($word: $outcome)", async ({ word, chat, outcome }) => {
    const f = await stopped(word, { chat });
    const { companyId, issueId, agentId, userId } = f;
    const runId = id(), turnId = id(), sourceInstanceId = id();
    const [run] = await db.insert(runs).values({ companyId, agentId, issueId, id: runId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", responsibleUserId: userId, contextSnapshot: { issueId } }).returning();
    const [task] = await db.update(issues).set({ executionRunId: runId }).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId))).returning();
    let seq = 0;
    async function append(eventType: string, kind?: string, itemId?: string) {
      const prpEvent = { turnId, itemId, payload: { kind } };
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
        nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq: ++seq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    }
    await append("turn.accepted");
    await append("item.started", "userMessage", `${turnId}:input`);
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Send now" }).returning();
    const [wake] = await db.insert(wakes).values({ companyId, agentId, status: "deferred_issue_execution", source: "issue", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: message.id,
        _paperclipWakeContext: { issueId, wakeCommentId: message.id, wakeCommentIds: [message.id] } } }).returning();
    expect(await findAutomaticSteeringHead(db, task, run, true)).toMatchObject({ queueId: wake.id, commentId: message.id });
    const actor = { actorType: "user" as const, actorId: userId, agentId: null, agentApiKeyId: null, runId: null };
    const board = await readBoardQueuedComments({ executor: db, issue: task, activeRun: run, actor,
      queueState: { wake, state: "deferred", queueRun: null } });
    const input = { issue: task, actor, queueId: wake.id, revision: board.revision, targetRunId: runId, commentId: message.id };
    const adapter = createQueuedCommentSteeringAdapter(db, { noSessionRead: true });
    const text = await adapter.withLockedTarget(input, async (locked, tx, current) => {
      const queue = await locked.readPendingQueue();
      const entry = queue.entries.find(item => item.comment.id === message.id);
      if (!current || !entry) throw new Error("missing steering target");
      await locked.assertDeliveryAllowed();
      return answerCustody.steer(tx, { companyId, issueId, agentId, runId }, current, message.id, turnId, entry.comment.body);
    });
    expect(text).toContain(message.body);
    expect(text).toContain("Which word?");
    expect(text.split(word)).toHaveLength(2);
    if (outcome === "refused") {
      await adapter.withLockedTarget(input, (_locked, tx) => answerCustody.refuseSteer(tx, { companyId, issueId }, runId, message.id, turnId));
      const successor = await db.transaction(async tx => {
        const store = createFreshIssueRunStore(tx, companyId);
        const next = await store.insertQueuedRun({ agentId, issueId, scopeKind: "issue", invocationSource: "issue", triggerDetail: "comment",
          responsibleUserId: userId, wakeupRequestId: wake.id, retryOfRunId: null, continuationAttempt: 0, sessionIdBefore: null,
          contextSnapshot: { issueId, wakeCommentId: message.id } }, { userId, commentId: message.id });
        await store.bindReceipts({ wakeId: wake.id, runId: next.id });
        return next;
      });
      expect((await f.start(successor.id))?.split(word)).toHaveLength(2);
      return;
    }
    await append("item.completed", "steering_acknowledgement", `${turnId}:steer:${message.id}`);
    const accepted = await adapter.withLockedTarget(input, locked => locked.acceptAcknowledgement({ identity: null, turnId, remainingIds: [] }));
    expect(accepted).not.toBeNull();
    expect(await f.delivery()).toMatchObject({ status: "reserved", targetRunId: runId, targetTurnId: turnId });
    if (outcome === "returned") {
      const [stoppedRun] = await db.update(runs).set({ resultJson: { personStop: { userId, requestedAt: new Date().toISOString() } } })
        .where(eq(runs.id, runId)).returning();
      await settleProviderReturnedStopInput(db, stoppedRun, [message.id]);
      expect((await f.delivery()).status).toBe("held");
      expect((await f.start((await f.send()).id))?.split(word)).toHaveLength(2);
      return;
    }
    await append("item.started", "userMessage", `${turnId}:steered`);
    expect(await f.delivery()).toMatchObject({ status: "delivered", targetRunId: runId, targetTurnId: turnId });
    expect(await f.start((await f.send()).id)).toBeNull();
  });

  it.each([
    { word: "YARROW", errcode: "P0001", once: false, settled: false },
    { word: "COWSLIP", errcode: "40001", once: true, settled: true },
    { word: "SNOWDROP", errcode: "55P03", once: false, settled: false, refused: true },
    { word: "FOXGLOVE", errcode: "57014", once: false, settled: false, refused: true },
  ])("a settlement that fails never loses the provider's event; a retryable failure reaches the append's own retry ($errcode)", async ({ word, errcode, once, settled, refused }) => {
    const f = await stopped(word);
    const { companyId, issueId, agentId, userId } = f;
    const runId = id(), turnId = id(), sourceInstanceId = id();
    const [run] = await db.insert(runs).values({ companyId, agentId, issueId, id: runId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", responsibleUserId: userId, contextSnapshot: { issueId } }).returning();
    const [task] = await db.update(issues).set({ executionRunId: runId }).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId))).returning();
    let seq = 0;
    async function append(eventType: string, kind?: string, itemId?: string) {
      const prpEvent = { turnId, itemId, payload: { kind } };
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
        nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq: ++seq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    }
    await append("turn.accepted");
    await append("item.started", "userMessage", `${turnId}:input`);
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Send now" }).returning();
    const [wake] = await db.insert(wakes).values({ companyId, agentId, status: "deferred_issue_execution", source: "issue", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: message.id,
        _paperclipWakeContext: { issueId, wakeCommentId: message.id, wakeCommentIds: [message.id] } } }).returning();
    const actor = { actorType: "user" as const, actorId: userId, agentId: null, agentApiKeyId: null, runId: null };
    const board = await readBoardQueuedComments({ executor: db, issue: task, activeRun: run, actor,
      queueState: { wake, state: "deferred", queueRun: null } });
    const input = { issue: task, actor, queueId: wake.id, revision: board.revision, targetRunId: runId, commentId: message.id };
    const adapter = createQueuedCommentSteeringAdapter(db, { noSessionRead: true });
    await adapter.withLockedTarget(input, async (locked, tx, current) => {
      const queue = await locked.readPendingQueue();
      const entry = queue.entries.find(item => item.comment.id === message.id);
      if (!current || !entry) throw new Error("missing steering target");
      await locked.assertDeliveryAllowed();
      return answerCustody.steer(tx, { companyId, issueId, agentId, runId }, current, message.id, turnId, entry.comment.body);
    });
    await append("item.completed", "steering_acknowledgement", `${turnId}:steer:${message.id}`);
    await adapter.withLockedTarget(input, locked => locked.acceptAcknowledgement({ identity: null, turnId, remainingIds: [] }));
    expect(await f.delivery()).toMatchObject({ status: "reserved", targetRunId: runId });
    // A real database fault in the settlement: this table refuses to record a delivery (once, for a retryable code).
    await db.execute(sql`drop sequence if exists refuse_settlement_seq`);
    await db.execute(sql`create sequence refuse_settlement_seq`);
    await db.execute(sql.raw(`create or replace function refuse_settlement() returns trigger language plpgsql as $$ begin
      ${once ? "if nextval('refuse_settlement_seq') > 1 then return new; end if;" : ""}
      raise exception 'settlement_fault' using errcode = '${errcode}'; end $$`));
    await db.execute(sql`create trigger refuse_settlement before update on issue_question_response_deliveries
      for each row when (new.status = 'delivered') execute function refuse_settlement()`);
    try {
      // A lock that could not be taken or a query that was cancelled belongs to the caller, not to the settlement.
      if (refused) await expect(append("item.started", "userMessage", `${turnId}:steered`)).rejects.toThrow();
      else await append("item.started", "userMessage", `${turnId}:steered`);
    } finally {
      await db.execute(sql`drop trigger refuse_settlement on issue_question_response_deliveries`);
    }
    const stored = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, "item.started"),
      sql`${heartbeatRunEvents.payload}->'prpEvent'->>'itemId' = ${`${turnId}:steered`}`));
    expect(stored, refused ? "a refused append stores nothing; the caller redoes it" : "the provider's event is kept when its settlement fails")
      .toHaveLength(refused ? 0 : 1);
    expect(await f.delivery()).toMatchObject({ status: settled ? "delivered" : "reserved", targetRunId: runId });
  });

  it.each([
    { accepted: false, word: "SUMAC" }, { accepted: true, word: "LOCUST" },
  ])("Stop during the run its fallback started re-holds the answer only before the provider accepts it (accepted: $accepted)", async ({ accepted, word }) => {
    const companyId = id(), issueId = id(), agentId = id(), userId = id(), runId = id(), sourceInstanceId = id();
    const earlier = new Date(Date.now() - 30_000);
    await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
    await db.insert(companies).values({ id: companyId, name: word, issuePrefix: word, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "running", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    const [asking] = await db.insert(runs).values({ companyId, agentId, issueId, status: "succeeded", createdAt: earlier, finishedAt: earlier }).returning();
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByAgentId: agentId,
      kind: "ask_user_questions", status: "answered", sourceRunId: asking.id, resolvedByUserId: userId, resolvedAt: earlier,
      payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [] }] },
      result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: word }], summaryMarkdown: `Which word? ${word}` } }).returning();
    await db.insert(deliveries).values({ ...questionResponseDeliveryValues(card as unknown as AskUserQuestionsInteraction),
      status: "fallback_queued", deliveryMode: "wake_fallback" });
    // The answer's fallback wake started this run.
    const [run] = await db.insert(runs).values({ companyId, agentId, issueId, id: runId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", responsibleUserId: userId, startedAt: new Date(), contextSnapshot: { issueId, interactionId: card.id } }).returning();
    await db.insert(wakes).values({ companyId, agentId, source: "automation", reason: "issue_commented", status: "claimed", runId,
      requestedByActorType: "user", requestedByActorId: userId, requestedAt: earlier, idempotencyKey: `question-response:${card.id}`,
      payload: { issueId, interactionId: card.id, mutation: "interaction", interactionKind: "ask_user_questions", interactionStatus: "answered" } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    if (accepted) {
      // The provider accepted the run's opening turn, which carried the answer.
      const prpEvent = { turnId: id(), payload: {} };
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType: "turn.accepted", payload: { prpEvent },
        nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq: 1, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    }
    await db.transaction(tx => returnQueuedStopInput(tx, { id: run.id, companyId, agentId, issueId },
      { userId, pressedAt: new Date().toISOString() }));
    const [delivery] = await db.select().from(deliveries).where(eq(deliveries.interactionId, card.id));
    expect(delivery.status).toBe(accepted ? "delivered" : "held");
  });

  it("a Stop on the queued run an answer started holds that answer", async () => {
    const companyId = id(), issueId = id(), agentId = id(), userId = id();
    const earlier = new Date(Date.now() - 30_000);
    await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
    await db.insert(companies).values({ id: companyId, name: "Queued stop", issuePrefix: "QSTOP", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "idle", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    const [asking] = await db.insert(runs).values({ companyId, agentId, issueId, status: "succeeded", createdAt: earlier, finishedAt: earlier }).returning();
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByAgentId: agentId,
      kind: "ask_user_questions", status: "answered", sourceRunId: asking.id, resolvedByUserId: userId, resolvedAt: earlier,
      payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [] }] },
      result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: "BALSA" }], summaryMarkdown: "Which word? BALSA" } }).returning();
    await db.insert(deliveries).values({ ...questionResponseDeliveryValues(card as unknown as AskUserQuestionsInteraction),
      status: "fallback_queued", deliveryMode: "wake_fallback" });
    // The answer's fallback wake queued this run; it has not started.
    const runId = id();
    const [wake] = await db.insert(wakes).values({ companyId, agentId, source: "automation", reason: "issue_commented", status: "queued",
      requestedByActorType: "user", requestedByActorId: userId, requestedAt: earlier, idempotencyKey: `question-response:${card.id}`,
      payload: { issueId, interactionId: card.id, mutation: "interaction", interactionKind: "ask_user_questions", interactionStatus: "answered" } }).returning();
    const [run] = await db.insert(runs).values({ companyId, agentId, issueId, id: runId, status: "queued", wakeupRequestId: wake.id,
      responsibleUserId: userId, contextSnapshot: { issueId, interactionId: card.id } }).returning();
    await db.update(wakes).set({ runId }).where(eq(wakes.id, wake.id));
    // The person's Stop on that queued run, in the route's order: hand back what woke it, then cancel it.
    await returnWakeComments(db, run, { pressedAt: new Date().toISOString(), userId });
    await heartbeatService(db).cancelRun(runId, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } });
    const [delivery] = await db.select().from(deliveries).where(eq(deliveries.interactionId, card.id));
    expect(delivery.status).toBe("held");
    // The person's next Send carries it once.
    const next = await db.transaction(async tx => {
      const [comment] = await tx.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Continue" }).returning();
      const [sent] = await tx.insert(wakes).values({ companyId, agentId, source: "issue", reason: "issue_commented", status: "queued",
        requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: comment.id } }).returning();
      const store = createFreshIssueRunStore(tx, companyId);
      const admitted = await store.insertQueuedRun({ agentId, scopeKind: "issue", issueId, invocationSource: "issue", triggerDetail: "comment",
        responsibleUserId: userId, wakeupRequestId: sent.id, retryOfRunId: null, sessionIdBefore: null, continuationAttempt: 0,
        contextSnapshot: { issueId, wakeCommentId: comment.id } }, { userId, commentId: comment.id });
      await store.bindReceipts({ wakeId: sent.id, runId: admitted.id });
      return admitted;
    });
    await db.update(issues).set({ executionRunId: next.id }).where(eq(issues.id, issueId));
    await db.update(runs).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId }).where(eq(runs.id, next.id));
    expect((await claimFirstTurnQueuedInput(db, { companyId, issueId, runId: next.id, agentId }))?.split("BALSA")).toHaveLength(2);
  });

  it("cancelling the queued run an answer started keeps the answer's hold, so the author's message joins no other run without it", async () => {
    const f = await queuedByAnswer("ACACIA");
    // The person's Stop on that queued run, in the route's order: hold what woke it, then cancel the run.
    await returnWakeComments(db, f.run, { pressedAt: new Date().toISOString(), userId: f.userId });
    await heartbeatService(db).cancelRun(f.run.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: f.userId } });
    const hold = await f.hold();
    const after = await writeBehindStartingRun(f, f.agentId, "ACACIA");
    expect({ ...hold, ...after.took })
      .toEqual({ hold: "deferred_issue_execution", reason: "person_stop_answer", otherRunTookTheMessage: false, otherRunTookTheAnswer: false });
    // The message's own run brings the answer once.
    expect(after.ownOpening?.split("ACACIA")).toHaveLength(2);
  });

  it("the reassigned task's release of that queued run keeps the hold its refused Stop reopened", async () => {
    const f = await queuedByAnswer("CYPRESS");
    const { companyId, issueId, userId } = f;
    // The person's Stop holds the answer, then its cancellation finds the task busy and refuses ("Try Stop again").
    await returnWakeComments(db, f.run, { pressedAt: new Date().toISOString(), userId });
    let locked!: () => void, release!: () => void;
    const isLocked = new Promise<void>(resolve => { locked = resolve; });
    const busy = db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, issueId)).for("update");
      locked();
      await new Promise<void>(resolve => { release = resolve; });
    });
    await isLocked;
    await expect(heartbeatService(db).cancelRun(f.run.id, "Cancelled by a user", {
      resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } })).rejects.toThrow("The task is busy");
    release();
    await busy;
    // The task goes to another agent. That agent's only run slot is busy, so its wake's run stays queued.
    const next = id();
    await db.insert(agents).values({ id: next, companyId, name: next, role: "engineer", status: "idle", adapterType: "process",
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(runs).values({ companyId, agentId: next, invocationSource: "automation", triggerDetail: "system", status: "running",
      startedAt: new Date(), contextSnapshot: { wakeReason: "test_busy_slot" } });
    await issueService(db).update(issueId, { assigneeAgentId: next, assigneeUserId: null, actorUserId: userId });
    // The new assignee's first wake finds the old agent's queued run still on the task, binds it as the task's run and
    // waits behind it. The next wake releases that run (heartbeat/queue.ts, lock_released_on_reassignment).
    const wake = () => heartbeatService(db).wakeup(next, { source: "automation", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" }, requestedByActorType: "system" });
    expect(await wake()).toBeNull();
    const assigned = await wake();
    if (!assigned) throw new Error("the new assignee's wake made no run");
    const [released] = await db.select({ errorCode: runs.errorCode }).from(runs).where(eq(runs.id, f.run.id));
    const hold = await f.hold();
    const after = await writeBehindStartingRun(f, next, "CYPRESS", assigned.id);
    expect({ released: released.errorCode, ...hold, ...after.took }).toEqual({ released: "lock_released_on_reassignment",
      hold: "deferred_issue_execution", reason: "person_stop_answer", otherRunTookTheMessage: false, otherRunTookTheAnswer: false });
    expect(after.ownOpening?.split("CYPRESS")).toHaveLength(2);
  });

  it("a held answer reaches the next run with the person's exact text", async () => {
    const text = "Use TAMARACK:\n\n    const kept = 1;\n  two  spaces stay\n";
    const f = await stopped("TAMARACK", { text });
    expect(await f.start((await f.send()).id)).toContain(text.trimEnd());
  });

  it.each([
    { word: "BRIARREPLY", shown: "a reply", delivered: true }, { word: "CLOVERUSE", shown: "its token use", delivered: true },
    { word: "DOGWOODNONE", shown: "nothing", delivered: false }, { word: "GORSENOTICE", shown: "a system notice", delivered: false },
    { word: "HEATHERFAIL", shown: "a reply, then it failed", delivered: false },
  ])("a program outside the Runner that shows $shown: is the answer delivered? $delivered", async ({ word, shown, delivered }) => {
    const { createRunDispatch } = await import("../modules/run-dispatch/index.js");
    const f = await stopped(word);
    async function turn(proves: boolean) {
      const run = await f.send();
      await db.update(issues).set({ executionRunId: run.id, executionLockedAt: new Date() }).where(eq(issues.id, f.issueId));
      await db.update(runs).set({ status: "running", runtimeMode: "legacy", startedAt: new Date() }).where(eq(runs.id, run.id));
      const [reservation] = await db.insert(budgetReservations).values({ companyId: f.companyId, runId: run.id, agentId: f.agentId,
        amountCents: "100", state: "held" }).returning();
      let prompt = "";
      const gate = await createRunDispatch(db).dispatchResolvedInteractionIfCurrent({ companyId: f.companyId, runId: run.id,
        expectedStatus: "running", reservationId: reservation.id, now: new Date(), dispatch: async (_started, answers) => {
          prompt = `# Question\n\n${answers ?? ""}`;
          await appendHeartbeatRunEvent(db, { companyId: f.companyId, agentId: f.agentId, runId: run.id, eventType: "adapter.invoke",
            stream: "system", level: "info", message: "adapter invocation", payload: { adapterType: "kimi_local", prompt } });
        } });
      if (gate.dispatched) await gate.resultPromise;
      expect(gate.dispatched).toBe(true);
      if (proves && shown !== "its token use" && shown !== "nothing") await db.insert(issueComments).values({ companyId: f.companyId,
        issueId: f.issueId, authorType: "agent", authorAgentId: f.agentId, createdByRunId: run.id, body: "Done as you said.",
        ...(shown === "a system notice" ? { presentation: { kind: "system_notice", tone: "info", title: "Notice", density: "compact", detailsDefaultOpen: false } } : {}) });
      const [ended] = await db.update(runs).set({ status: shown.endsWith("failed") ? "failed" : "succeeded", finishedAt: new Date(),
        ...(proves && shown === "its token use" ? { usageJson: { inputTokens: 20 } } : {}) }).where(eq(runs.id, run.id)).returning();
      await db.transaction(tx => answerCustody.release(tx, ended));
      return prompt;
    }
    expect((await turn(true)).split(word)).toHaveLength(2);
    expect((await f.delivery()).status).toBe(delivered ? "delivered" : "held");
    // Without a proof the answer stays saved, and the person's next message brings it again.
    expect((await turn(false)).split(word)).toHaveLength(delivered ? 1 : 2);
  });

  it("a held answer that another run of the task already read and replied to is not sent again", async () => {
    const f = await stopped("PECAN");
    const readerId = id();
    await db.insert(runs).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, id: readerId, status: "running",
      startedAt: new Date(Date.now() - 1_000), contextSnapshot: { issueId: f.issueId } });
    const [card] = await db.select({ ...getTableColumns(issueThreadInteractions), resultSha256: resultRevisionSql(sql`${issueThreadInteractions.result}`) })
      .from(issueThreadInteractions).where(eq(issueThreadInteractions.id, f.interactionId));
    await recordInteractionResponseRead(db, { companyId: f.companyId, agentId: f.agentId, runId: readerId,
      issue: { id: f.issueId, companyId: f.companyId, assigneeAgentId: f.agentId }, interactions: [card] });
    await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "agent", authorAgentId: f.agentId,
      createdByRunId: readerId, body: "Using PECAN." });
    await db.update(runs).set({ status: "succeeded", finishedAt: new Date() }).where(eq(runs.id, readerId));
    expect(await f.start((await f.send()).id) ?? "").not.toContain("PECAN");
    expect((await f.delivery()).status).toBe("delivered");
  });

  it.each([
    { word: "TUPELO", completedFirst: false }, { word: "CATALPA", completedFirst: true },
  ])("a Pause hands back the answer with its unread message (turn completed first: $completedFirst)", async ({ word, completedFirst }) => {
    const f = await stopped(word);
    const { companyId, issueId, agentId, userId } = f;
    const runId = id(), turnId = id(), sourceInstanceId = id();
    const [run] = await db.insert(runs).values({ companyId, agentId, issueId, id: runId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", responsibleUserId: userId, contextSnapshot: { issueId } }).returning();
    const [task] = await db.update(issues).set({ executionRunId: runId }).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId))).returning();
    let seq = 0;
    async function append(eventType: string, payload: Record<string, unknown>, itemId?: string) {
      const prpEvent = { turnId, itemId, payload };
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
        nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq: ++seq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    }
    await append("turn.accepted", {});
    await append("item.started", { kind: "userMessage" }, `${turnId}:input`);
    // The person's message carries the held answer into the live turn.
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Go on" }).returning();
    const [wake] = await db.insert(wakes).values({ companyId, agentId, status: "deferred_issue_execution", source: "issue", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: message.id,
        _paperclipWakeContext: { issueId, wakeCommentId: message.id, wakeCommentIds: [message.id] } } }).returning();
    const actor = { actorType: "user" as const, actorId: userId, agentId: null, agentApiKeyId: null, runId: null };
    const board = await readBoardQueuedComments({ executor: db, issue: task, activeRun: run, actor, queueState: { wake, state: "deferred", queueRun: null } });
    const input = { issue: task, actor, queueId: wake.id, revision: board.revision, targetRunId: runId, commentId: message.id };
    const adapter = createQueuedCommentSteeringAdapter(db, { noSessionRead: true });
    const text = await adapter.withLockedTarget(input, async (locked, tx, current) => {
      const queue = await locked.readPendingQueue();
      const entry = queue.entries.find(item => item.comment.id === message.id);
      if (!current || !entry) throw new Error("missing steering target");
      await locked.assertDeliveryAllowed();
      return answerCustody.steer(tx, { companyId, issueId, agentId, runId }, current, message.id, turnId, entry.comment.body);
    });
    expect(text.split(word)).toHaveLength(2);
    await append("item.completed", { kind: "steering_acknowledgement" }, `${turnId}:steer:${message.id}`);
    await adapter.withLockedTarget(input, locked => locked.acceptAcknowledgement({ identity: null, turnId, remainingIds: [] }));
    expect((await f.delivery()).status).toBe("reserved");
    // A manual Pause interrupts the turn; Pi hands the unread message back.
    const [paused] = await db.update(runs).set({ resultJson: { ...run.resultJson, pauseTurnStop: { requestedAt: new Date().toISOString() } } })
      .where(eq(runs.id, runId)).returning();
    const handBack = async () => {
      await append("provider.notice.recorded", { category: "pi_stop_returned_input", details: [{ name: "returnedCommentIds", value: message.id }] });
      await settleProviderReturnedStopInput(db, paused, [message.id]);
    };
    if (!completedFirst) await handBack();
    await append("turn.completed", {});
    if (completedFirst) await handBack();
    // The answer was not read: it waits with the message for the Resume, and is never counted as delivered.
    expect((await f.delivery()).status).toBe("held");
    // The interrupted turn ends; the Resume (no new message) sends the message the Pause saved, with its answer.
    await db.update(runs).set({ status: "succeeded", finishedAt: new Date() }).where(eq(runs.id, runId));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    const resume = await resumed(companyId, `pause-returned:${runId}:${message.id}`);
    expect(resume?.answers).toEqual([f.interactionId]);
    expect(resume?.wake).toMatchObject({ requestedByActorType: "user", requestedByActorId: userId });
  });

  it("a Pause gives a directly steered answer back to its own wake, which the Resume sends", async () => {
    const companyId = id(), issueId = id(), agentId = id(), userId = id(), runId = id(), turnId = id(), sourceInstanceId = id();
    const earlier = new Date(Date.now() - 30_000);
    await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
    await db.insert(companies).values({ id: companyId, name: "Direct pause", issuePrefix: "DPAUSE", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "idle", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    const [asking] = await db.insert(runs).values({ companyId, agentId, issueId, status: "succeeded", createdAt: earlier, finishedAt: earlier }).returning();
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByAgentId: agentId,
      kind: "ask_user_questions", status: "answered", sourceRunId: asking.id, resolvedByUserId: userId, resolvedAt: earlier,
      payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [] }] },
      result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: "YAUPON" }], summaryMarkdown: "Which word? YAUPON" } }).returning();
    await db.insert(deliveries).values({ ...questionResponseDeliveryValues(card as unknown as AskUserQuestionsInteraction),
      status: "fallback_queued", deliveryMode: "wake_fallback" });
    // The answer's fallback wake waits behind a live run, which takes the answer directly.
    const [run] = await db.insert(runs).values({ companyId, agentId, issueId, id: runId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", responsibleUserId: userId, contextSnapshot: { issueId } }).returning();
    const [task] = await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId)).returning();
    const [wake] = await db.insert(wakes).values({ companyId, agentId, source: "automation", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      idempotencyKey: `question-response:${card.id}`, payload: { issueId, interactionId: card.id, mutation: "interaction",
        interactionKind: "ask_user_questions", interactionStatus: "answered",
        _paperclipWakeContext: { issueId, interactionId: card.id, source: "issue.interaction.respond", wakeReason: "issue_commented" } } }).returning();
    let seq = 0;
    async function append(eventType: string, payload: Record<string, unknown>, itemId?: string) {
      const prpEvent = { turnId, itemId, payload };
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
        nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq: ++seq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    }
    await append("turn.accepted", {});
    const actor = { actorType: "user" as const, actorId: userId, agentId: null, agentApiKeyId: null, runId: null };
    const board = await readBoardQueuedComments({ executor: db, issue: task, activeRun: run, actor, queueState: { wake, state: "deferred", queueRun: null } });
    const input = { issue: task, actor, queueId: wake.id, revision: board.revision, targetRunId: runId, commentId: card.id };
    const adapter = createQueuedCommentSteeringAdapter(db, { noSessionRead: true });
    await append("item.completed", { kind: "steering_acknowledgement" }, `${turnId}:steer:${card.id}`);
    expect(await adapter.withLockedTarget(input, locked => locked.acceptAcknowledgement({ identity: null, turnId, remainingIds: [] }))).not.toBeNull();
    const delivery = async () => (await db.select().from(deliveries).where(eq(deliveries.interactionId, card.id)))[0];
    expect(await delivery()).toMatchObject({ status: "reserved", deliveryMode: "steered", targetRunId: runId });
    // A manual Pause interrupts the turn before the agent reads it; Pi hands the answer back.
    const [paused] = await db.update(runs).set({ resultJson: { ...run.resultJson, pauseTurnStop: { requestedAt: new Date().toISOString() } } })
      .where(eq(runs.id, runId)).returning();
    await append("provider.notice.recorded", { category: "pi_stop_returned_input", details: [{ name: "returnedCommentIds", value: card.id }] });
    await settleProviderReturnedStopInput(db, paused, [card.id]);
    await append("turn.completed", {});
    // Not a Stop hold: the answer is its own wake's again, saved for the Resume.
    expect(await delivery()).toMatchObject({ status: "fallback_queued", heldAt: null });
    await db.update(runs).set({ status: "succeeded", finishedAt: new Date() }).where(eq(runs.id, runId));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    const resume = await resumed(companyId, `question-response:${card.id}`);
    expect(resume?.runId).toBeTruthy();
    expect(resume?.runId).not.toBe(runId);
  });

  it.each([
    { word: "REDWOOD", kind: "unsteered" as const, resumeActor: "user" as const },
    { word: "SEQUOIA", kind: "direct_steered" as const, resumeActor: "user" as const },
    { word: "DOGWOOD", kind: "carried_steered" as const, resumeActor: "user" as const },
    { word: "HAWTHORN", kind: "carried_steered" as const, resumeActor: "system" as const },
  ])("a split-mode Task Pause preserves an unread answer for Resume without a new Send ($kind, resume by $resumeActor)", async ({ word, kind, resumeActor }) => {
    const [
      { admitPersonStop, deliverOwnedPersonStops },
      { activeNativeExecutionRunIds },
      { resumePauseInterruptedWork },
      { pauseResumeWakeKey },
      { issueTreeControlService },
    ] = await Promise.all([
      import("../services/native-runtime/native-person-stop-delivery.js"),
      import("../services/native-runtime/native-active-runs.js"),
      import("../services/issue-tree-resume.js"),
      import("../services/issue-tree-resume.js"),
      import("../services/issue-tree-control.js"),
    ]);
    let companyId: string, issueId: string, agentId: string, userId: string, cardId: string;
    const runId = id(), turnId = id(), sourceInstanceId = id(), bootId = currentControllerBootId();
    const earlier = new Date(Date.now() - 30_000);
    if (kind === "carried_steered") {
      const f = await stopped(word);
      ({ companyId, issueId, agentId, userId, interactionId: cardId } = f);
      await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
    } else {
      companyId = id(); issueId = id(); agentId = id(); userId = id();
      await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
      await db.insert(companies).values({ id: companyId, name: word, issuePrefix: word, defaultResponsibleUserId: userId });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
      await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "idle", adapterType: "process",
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
      await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
      const [asking] = await db.insert(runs).values({ companyId, agentId, issueId, status: "succeeded", createdAt: earlier, finishedAt: earlier }).returning();
      const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, createdByAgentId: agentId,
        kind: "ask_user_questions", status: "answered", sourceRunId: asking.id, resolvedByUserId: userId, resolvedAt: earlier,
        payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [] }] },
        result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: word }], summaryMarkdown: `Which word? ${word}` } }).returning();
      cardId = card.id;
      await db.insert(deliveries).values({ ...questionResponseDeliveryValues(card as unknown as AskUserQuestionsInteraction),
        status: kind === "unsteered" ? "pending" : "fallback_queued",
        deliveryMode: kind === "unsteered" ? null : "wake_fallback" });
    }
    // Live Pi run with an active turn owned by this controller.
    const [run] = await db.insert(runs).values({ companyId, agentId, issueId, id: runId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", startedAt: new Date(Date.now() - 5_000), responsibleUserId: userId, contextSnapshot: { issueId },
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }).returning();
    const [task] = await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId)).returning();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "running", attempt: 1,
      controllerBootId: bootId, controllerGeneration: 1, leaseExpiresAt: new Date(Date.now() + 60_000) });
    let seq = 0;
    const append = (eventType: string, payload: Record<string, unknown>, itemId?: string) => {
      const prpEvent = { turnId, itemId, payload };
      return appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
        nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq: ++seq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    };
    await append("turn.accepted", {});
    await append("item.started", { kind: "userMessage" }, `${turnId}:input`);
    const returnedIds: string[] = [];
    const actor = { actorType: "user" as const, actorId: userId, agentId: null, agentApiKeyId: null, runId: null };
    if (kind === "unsteered") {
      await db.insert(wakes).values({ companyId, agentId, source: "automation", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
        idempotencyKey: `question-response:${cardId}`, payload: { issueId, interactionId: cardId, mutation: "interaction",
          interactionKind: "ask_user_questions", interactionStatus: "answered" } });
    } else if (kind === "direct_steered") {
      const [wake] = await db.insert(wakes).values({ companyId, agentId, source: "automation", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
        idempotencyKey: `question-response:${cardId}`, payload: { issueId, interactionId: cardId, mutation: "interaction",
          interactionKind: "ask_user_questions", interactionStatus: "answered",
          _paperclipWakeContext: { issueId, interactionId: cardId, source: "issue.interaction.respond", wakeReason: "issue_commented" } } }).returning();
      const board = await readBoardQueuedComments({ executor: db, issue: task, activeRun: run, actor, queueState: { wake, state: "deferred", queueRun: null } });
      const adapter = createQueuedCommentSteeringAdapter(db, { noSessionRead: true });
      await append("item.completed", { kind: "steering_acknowledgement" }, `${turnId}:steer:${cardId}`);
      expect(await adapter.withLockedTarget({ issue: task, actor, queueId: wake.id, revision: board.revision, targetRunId: runId, commentId: cardId },
        locked => locked.acceptAcknowledgement({ identity: null, turnId, remainingIds: [] }))).not.toBeNull();
      returnedIds.push(cardId);
    } else {
      const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Please proceed" }).returning();
      const [wake] = await db.insert(wakes).values({ companyId, agentId, status: "deferred_issue_execution", source: "issue", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: message.id,
          _paperclipWakeContext: { issueId, wakeCommentId: message.id, wakeCommentIds: [message.id] } } }).returning();
      const board = await readBoardQueuedComments({ executor: db, issue: task, activeRun: run, actor, queueState: { wake, state: "deferred", queueRun: null } });
      const adapter = createQueuedCommentSteeringAdapter(db, { noSessionRead: true });
      const text = await adapter.withLockedTarget({ issue: task, actor, queueId: wake.id, revision: board.revision, targetRunId: runId, commentId: message.id },
        async (locked, tx, current) => {
          const queue = await locked.readPendingQueue();
          const entry = queue.entries.find(item => item.comment.id === message.id);
          if (!current || !entry) throw new Error("missing steering target");
          await locked.assertDeliveryAllowed();
          return answerCustody.steer(tx, { companyId, issueId, agentId, runId }, current, message.id, turnId, entry.comment.body);
        });
      expect(text.split(word)).toHaveLength(2);
      await append("item.completed", { kind: "steering_acknowledgement" }, `${turnId}:steer:${message.id}`);
      expect(await adapter.withLockedTarget({ issue: task, actor, queueId: wake.id, revision: board.revision, targetRunId: runId, commentId: message.id },
        locked => locked.acceptAcknowledgement({ identity: null, turnId, remainingIds: [] }))).not.toBeNull();
      returnedIds.push(message.id);
    }
    // Create the subtree pause hold (matching routes/issue-tree-control.ts), mark treeHoldTurnStop, and run the split-mode routed Stop path.
    const pausedAt = new Date();
    const [hold] = await db.insert(issueTreeHolds).values({ companyId, rootIssueId: issueId, mode: "pause", status: "active",
      createdByActorType: "user", createdByUserId: userId, createdAt: pausedAt, updatedAt: pausedAt }).returning();
    await db.insert(issueTreeHoldMembers).values({ holdId: hold.id, companyId, issueId, issueTitle: "Question", issueStatus: "in_progress", activeRunId: runId, skipped: false });
    await issueTreeControlService(db).cancelUnclaimedWakeupsForTree(companyId, issueId, "Cancelled by subtree pause hold");
    const [marked] = await db.update(runs).set({
      resultJson: { ...(await db.select({ resultJson: runs.resultJson }).from(runs).where(eq(runs.id, runId)))[0].resultJson,
        treeHoldTurnStop: { holdId: hold.id, stoppedAt: pausedAt.toISOString() } },
    }).where(eq(runs.id, runId)).returning();
    const admitted = await admitPersonStop(db, marked, { pressedAt: new Date().toISOString(), userId, requestId: null });
    expect(admitted.kind).toBe("turn");
    await append("turn.interrupted", {});
    activeNativeExecutionRunIds.add(runId);
    try {
      await deliverOwnedPersonStops(db, [runId], bootId, new AbortController().signal);
    } finally {
      activeNativeExecutionRunIds.delete(runId);
    }
    if (returnedIds.length) {
      await append("provider.notice.recorded", { category: "pi_stop_returned_input",
        details: [{ name: "returnedCommentIds", value: returnedIds.join(",") }] });
      const [currentRun] = await db.select().from(runs).where(eq(runs.id, runId));
      await settleProviderReturnedStopInput(db, currentRun, returnedIds);
    }
    await append("turn.completed", {});
    const [finished] = await db.update(runs).set({ status: "succeeded", finishedAt: new Date() }).where(eq(runs.id, runId)).returning();
    await answerCustody.release(db, finished);
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    // Keep the agent's single concurrency slot busy on another task so Resume admits a queued run without spawning a process.
    await db.insert(runs).values({ companyId, agentId, invocationSource: "automation", triggerDetail: "system",
      status: "running", startedAt: new Date(), contextSnapshot: { wakeReason: "test_busy_slot" } });
    // Release the pause hold and run the real Resume dispatcher (either user-initiated or system sweep).
    await db.update(issueTreeHolds).set({ status: "released", releasedAt: new Date(), updatedAt: new Date(),
      releasedByActorType: "user", releasedByUserId: userId }).where(eq(issueTreeHolds.id, hold.id));
    await resumePauseInterruptedWork(db, {
      companyId, issueIds: [issueId], rootIssueId: issueId,
      actor: resumeActor === "system" ? { actorType: "system", actorId: "system" } : { actorType: "user", actorId: userId },
      wakeup: heartbeatService(db).wakeup,
    });
    const [resumeWake] = await db.select().from(wakes).where(and(eq(wakes.companyId, companyId),
      eq(wakes.idempotencyKey, pauseResumeWakeKey(runId))));
    expect(resumeWake?.runId).toBeTruthy();
    const [resumedRun] = await db.select().from(runs).where(eq(runs.id, resumeWake!.runId!));
    expect(resumedRun).toBeTruthy();
    const bootstrap = await buildExecutionContinuation({ db, companyId, issueId, agentId, runId: resumedRun.id,
      context: resumedRun.contextSnapshot ?? { issueId }, summary: null, exposeLowTrustRaw: false });
    await db.update(issues).set({ executionRunId: resumedRun.id }).where(eq(issues.id, issueId));
    await db.update(runs).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId }).where(eq(runs.id, resumedRun.id));
    const sealed = (await claimFirstTurnQueuedInput(db, { companyId, issueId, runId: resumedRun.id, agentId })) ?? "";
    const deliveryRow = async () => (await db.select().from(deliveries).where(eq(deliveries.interactionId, cardId)))[0];
    if (kind === "carried_steered") {
      // Carried answer arrives once via the resumed run's first-turn seal, and is not duplicated in bootstrap.
      expect(JSON.stringify(bootstrap.humanResponses)).not.toContain(word);
      expect(sealed.match(new RegExp(word, "g"))).toHaveLength(1);
      expect(await deliveryRow()).toMatchObject({ status: "reserved", targetRunId: resumedRun.id });
    } else {
      // Unsteered / direct-steered answer is NOT Stop-held: it arrives once in the resumed run's bootstrap (never masked).
      expect(JSON.stringify(bootstrap.humanResponses)).toContain(word);
      expect(JSON.stringify(bootstrap.interactionOutcomes)).not.toContain("Answered; arrives");
      expect(sealed).not.toContain(word);
      expect(await deliveryRow()).toMatchObject({ status: kind === "unsteered" ? "pending" : "fallback_queued", heldAt: null });
    }
  });

  it.each([
    { word: "IRONWOOD", stage: "queued" as const, resumePath: "tree_resume_service" as const },
    { word: "MULBERRY", stage: "preparing" as const, resumePath: "tree_resume_service" as const },
    { word: "POPLAR", stage: "queued" as const, resumePath: "release_route_wake_agents" as const },
  ])("a Task Pause before provider startup preserves a Send's held-answer authorization through Resume ($stage, $resumePath)", async ({ word, stage, resumePath }) => {
    const [{ default: express }, { default: request }, { issueTreeControlRoutes }, { errorHandler }, { resumePauseInterruptedWork }, { pauseResumeWakeKey }] = await Promise.all([
      import("express"),
      import("supertest"),
      import("../routes/issue-tree-control.js"),
      import("../middleware/index.js"),
      import("../services/issue-tree-resume.js"),
      import("../services/issue-tree-resume.js"),
    ]);
    const f = await stopped(word);
    await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, f.agentId));
    const sentRun = await f.send();
    await db.update(issues).set({ executionRunId: sentRun.id, executionLockedAt: new Date() }).where(eq(issues.id, f.issueId));
    if (stage === "preparing") {
      await db.update(runs).set({ status: "running", runtimeMode: "legacy", executionStage: "preparing", startedAt: new Date() })
        .where(eq(runs.id, sentRun.id));
    }
    expect(await f.delivery()).toMatchObject({ status: "reserved", deliveryMode: "coalesced", targetRunId: sentRun.id });
    // Create the subtree pause hold naming sentRun as activeRunId, then cancel sentRun before provider startup (as routes/issue-tree-control.ts:191-212 does when stopTaskPauseTurn returns false).
    const pausedAt = new Date();
    const [hold] = await db.insert(issueTreeHolds).values({
      companyId: f.companyId, rootIssueId: f.issueId, mode: "pause", status: "active",
      createdByActorType: "user", createdByUserId: f.userId, createdAt: pausedAt, updatedAt: pausedAt,
    }).returning();
    await db.insert(issueTreeHoldMembers).values({
      holdId: hold.id, companyId: f.companyId, issueId: f.issueId, issueTitle: "Question", issueStatus: "in_progress",
      activeRunId: sentRun.id, skipped: false,
    });
    const cancelled = await heartbeatService(db).cancelRun(sentRun.id, "Cancelled by a user's subtree pause", {
      resultJson: { cancelledByActorType: "user", cancelledByUserId: f.userId },
    });
    expect(cancelled?.status).toBe("cancelled");
    if (stage === "preparing" && cancelled) {
      const { settleCancelledLegacyPreparation } = await import("../services/legacy-execution-recovery.js");
      await settleCancelledLegacyPreparation(db, { run: cancelled, providerDispatchStarted: false });
    }
    expect((await f.delivery()).status).toBe("held");
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    // Keep the agent's single concurrency slot busy on another task so Resume admits a queued run without spawning a process.
    await db.insert(runs).values({
      companyId: f.companyId, agentId: f.agentId, invocationSource: "automation", triggerDetail: "system",
      status: "running", startedAt: new Date(), contextSnapshot: { wakeReason: "test_busy_slot" },
    });
    let resumedRunId: string | undefined;
    if (resumePath === "tree_resume_service") {
      await db.update(issueTreeHolds).set({
        status: "released", releasedAt: new Date(), updatedAt: new Date(),
        releasedByActorType: "user", releasedByUserId: f.userId,
      }).where(eq(issueTreeHolds.id, hold.id));
      await resumePauseInterruptedWork(db, {
        companyId: f.companyId, issueIds: [f.issueId], rootIssueId: f.issueId,
        actor: { actorType: "user", actorId: f.userId },
        wakeup: heartbeatService(db).wakeup,
      });
      const [resumeWake] = await db.select().from(wakes).where(and(eq(wakes.companyId, f.companyId),
        eq(wakes.idempotencyKey, pauseResumeWakeKey(sentRun.id))));
      resumedRunId = resumeWake?.runId ?? undefined;
    } else {
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        (req as unknown as { actor: unknown }).actor = {
          type: "board", userId: f.userId, companyIds: [f.companyId], source: "session",
          memberships: [{ companyId: f.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false,
        };
        next();
      });
      app.use("/api", issueTreeControlRoutes(db));
      app.use(errorHandler);
      const res = await request(app).post(`/api/issues/${f.issueId}/tree-holds/${hold.id}/release`).send({ metadata: { wakeAgents: true } });
      expect(res.status).toBe(200);
      const [admitted] = await db.select().from(runs).where(and(
        eq(runs.companyId, f.companyId), eq(runs.issueId, f.issueId), eq(runs.status, "queued"),
      ));
      resumedRunId = admitted?.id;
    }
    expect(resumedRunId).toBeTruthy();
    const [resumedRun] = await db.select().from(runs).where(eq(runs.id, resumedRunId!));
    expect(resumedRun.contextSnapshot?.stopHeldAnswerIds).toEqual([f.interactionId]);
    expect(await f.delivery()).toMatchObject({ status: "reserved", targetRunId: resumedRun.id });
    const opening = await f.start(resumedRun.id);
    expect(opening?.match(new RegExp(word, "g"))).toHaveLength(1);
  });

  it("overlapping Task Pauses released in either order resume the stopped message with its held answer (the pause that stopped that run, not the last one released)", async () => {
    const [{ default: express }, { default: request }, { issueTreeControlRoutes }, { errorHandler }] = await Promise.all([
      import("express"), import("supertest"), import("../routes/issue-tree-control.js"), import("../middleware/index.js"),
    ]);
    const releaseOrders = [{ word: "BALSAMFIR", firstReleased: "stopper" as const }, { word: "YEWTREE", firstReleased: "later" as const }];
    for (const { word, firstReleased } of releaseOrders) {
      const f = await stopped(word);
      await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } }).where(eq(agents.id, f.agentId));
      const sentRun = await f.send();
      await db.update(issues).set({ executionRunId: sentRun.id, executionLockedAt: new Date() }).where(eq(issues.id, f.issueId));
      const pausedAt = new Date();
      const hold = async (activeRunId: string | null, createdAt: Date) => {
        const [row] = await db.insert(issueTreeHolds).values({ companyId: f.companyId, rootIssueId: f.issueId, mode: "pause", status: "active",
          createdByActorType: "user", createdByUserId: f.userId, createdAt, updatedAt: createdAt }).returning();
        await db.insert(issueTreeHoldMembers).values({ holdId: row.id, companyId: f.companyId, issueId: f.issueId, issueTitle: "Question",
          issueStatus: "in_progress", activeRunId, skipped: false });
        return row;
      };
      // The first pause stops the run before provider startup; a second pause is placed over the same task afterwards.
      const stopper = await hold(sentRun.id, pausedAt);
      await heartbeatService(db).cancelRun(sentRun.id, "Cancelled by a user's subtree pause", {
        resultJson: { cancelledByActorType: "user", cancelledByUserId: f.userId } });
      expect((await f.delivery()).status).toBe("held");
      const later = await hold(null, new Date(Date.now() + 1_000));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
      await db.insert(runs).values({ companyId: f.companyId, agentId: f.agentId, invocationSource: "automation", triggerDetail: "system",
        status: "running", startedAt: new Date(), contextSnapshot: { wakeReason: "test_busy_slot" } });
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        (req as unknown as { actor: unknown }).actor = { type: "board", userId: f.userId, companyIds: [f.companyId], source: "session",
          memberships: [{ companyId: f.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false };
        next();
      });
      app.use("/api", issueTreeControlRoutes(db));
      app.use(errorHandler);
      const release = async (target: { id: string }) => {
        const res = await request(app).post(`/api/issues/${f.issueId}/tree-holds/${target.id}/release`).send({ metadata: { wakeAgents: true } });
        expect(res.status).toBe(200);
      };
      const [first, last] = firstReleased === "stopper" ? [stopper, later] : [later, stopper];
      await release(first);
      await release(last);
      const [admitted] = await db.select().from(runs).where(and(eq(runs.companyId, f.companyId), eq(runs.issueId, f.issueId), eq(runs.status, "queued")));
      expect(admitted, `${word}: the last release starts one resumed run`).toBeTruthy();
      expect(admitted.contextSnapshot?.stopHeldAnswerIds, `${word}: released ${firstReleased} first`).toEqual([f.interactionId]);
      expect(await f.delivery()).toMatchObject({ status: "reserved", targetRunId: admitted.id });
      expect((await f.start(admitted.id))?.match(new RegExp(word, "g"))).toHaveLength(1);
    }
  });

  it.each([
    { word: "WALNUT", completedFirst: false },
    { word: "PEARWOOD", completedFirst: true },
  ])("another authorized person's Stop readmits the author's carried message with its held answer intact (turn completed first: $completedFirst)", async ({ word, completedFirst }) => {
    const f = await stopped(word);
    const { companyId, issueId, agentId, userId: authorId } = f;
    const stopperId = id();
    await db.insert(authUsers).values({ id: stopperId, name: "Other Owner", email: `${stopperId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: stopperId, status: "active", membershipRole: "owner" });
    const runId = id(), turnId = id(), sourceInstanceId = id();
    const [run] = await db.insert(runs).values({ companyId, agentId, issueId, id: runId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", responsibleUserId: authorId, contextSnapshot: { issueId } }).returning();
    const [task] = await db.update(issues).set({ executionRunId: runId }).where(and(eq(issues.id, issueId), eq(issues.companyId, companyId))).returning();
    let seq = 0;
    const append = (eventType: string, payload: Record<string, unknown>, itemId?: string) => {
      const prpEvent = { turnId, itemId, payload };
      return appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
        nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq: ++seq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    };
    await append("turn.accepted", {});
    await append("item.started", { kind: "userMessage" }, `${turnId}:input`);
    // Author A sends a message at T1 >= T0 carrying A's held answer into the live turn.
    const messageAt = new Date();
    const [message] = await db.insert(issueComments).values({
      companyId, issueId, authorType: "user", authorUserId: authorId, body: "Keep going with my answer",
      createdAt: messageAt, updatedAt: messageAt,
    }).returning();
    const [wake] = await db.insert(wakes).values({
      companyId, agentId, status: "deferred_issue_execution", source: "issue", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: authorId, payload: { issueId, commentId: message.id,
        _paperclipWakeContext: { issueId, wakeCommentId: message.id, wakeCommentIds: [message.id] } },
    }).returning();
    const actor = { actorType: "user" as const, actorId: authorId, agentId: null, agentApiKeyId: null, runId: null };
    const board = await readBoardQueuedComments({ executor: db, issue: task, activeRun: run, actor, queueState: { wake, state: "deferred", queueRun: null } });
    const adapter = createQueuedCommentSteeringAdapter(db, { noSessionRead: true });
    const text = await adapter.withLockedTarget({ issue: task, actor, queueId: wake.id, revision: board.revision, targetRunId: runId, commentId: message.id },
      async (locked, tx, current) => {
        const queue = await locked.readPendingQueue();
        const entry = queue.entries.find(item => item.comment.id === message.id);
        if (!current || !entry) throw new Error("missing steering target");
        await locked.assertDeliveryAllowed();
        return answerCustody.steer(tx, { companyId, issueId, agentId, runId }, current, message.id, turnId, entry.comment.body);
      });
    expect(text.split(word)).toHaveLength(2);
    await append("item.completed", { kind: "steering_acknowledgement" }, `${turnId}:steer:${message.id}`);
    expect(await adapter.withLockedTarget({ issue: task, actor, queueId: wake.id, revision: board.revision, targetRunId: runId, commentId: message.id },
      locked => locked.acceptAcknowledgement({ identity: null, turnId, remainingIds: [] }))).not.toBeNull();
    // Another authorized person B presses Stop at T2 > T1 before Pi reads A's message.
    const pressedAt = new Date(messageAt.getTime() + 1_000).toISOString();
    const [stoppedByOther] = await db.update(runs).set({
      resultJson: { ...(await db.select({ resultJson: runs.resultJson }).from(runs).where(eq(runs.id, runId)))[0].resultJson,
        personStop: { userId: stopperId, requestedAt: pressedAt } },
    }).where(eq(runs.id, runId)).returning();
    if (completedFirst) await append("turn.completed", {});
    await append("provider.notice.recorded", { category: "pi_stop_returned_input", details: [{ name: "returnedCommentIds", value: message.id }] });
    await settleProviderReturnedStopInput(db, stoppedByOther, [message.id]);
    if (!completedFirst) await append("turn.completed", {});
    const [finished] = await db.update(runs).set({ status: "succeeded", finishedAt: new Date() }).where(eq(runs.id, runId)).returning();
    await answerCustody.release(db, finished);
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    // The readmitted wake for A's message promotes and MUST carry A's held answer once.
    const [readmittedWake] = await db.select().from(wakes).where(and(
      eq(wakes.companyId, companyId),
      eq(wakes.idempotencyKey, `person-stop-postpress:${runId}:${message.id}`),
    ));
    expect(readmittedWake).toMatchObject({ status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: authorId });
    const admitted = await db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
      const store = createFreshIssueRunStore(tx, companyId);
      const nextRun = await store.insertQueuedRun({
        agentId, scopeKind: "issue", issueId, invocationSource: "issue", triggerDetail: "comment",
        responsibleUserId: authorId, wakeupRequestId: readmittedWake!.id, retryOfRunId: null, sessionIdBefore: null, continuationAttempt: 0,
        contextSnapshot: { issueId, wakeCommentId: message.id },
      }, { userId: readmittedWake!.requestedByActorId!, commentId: message.id });
      await store.bindReceipts({ wakeId: readmittedWake!.id, runId: nextRun.id });
      return nextRun;
    });
    expect(admitted.contextSnapshot?.stopHeldAnswerIds).toEqual([f.interactionId]);
    const opening = await f.start(admitted.id);
    expect(opening?.match(new RegExp(word, "g"))).toHaveLength(1);
  });

  it("an answer deferred behind an unrelated queued run is not delivered to it, and a Stop holds it", async () => {
    const { issueThreadInteractionService } = await import("../services/issue-thread-interactions.js");
    const companyId = id(), issueId = id(), agentId = id(), userId = id(), queuedRunId = id();
    const earlier = new Date(Date.now() - 30_000);
    await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
    await db.insert(companies).values({ id: companyId, name: "Queued behind", issuePrefix: "QBEHIND", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "idle", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    const [asking] = await db.insert(runs).values({ companyId, agentId, issueId, status: "succeeded", createdAt: earlier, finishedAt: earlier,
      contextSnapshot: { issueId } }).returning();
    const cards = issueThreadInteractionService(db);
    const card = await cards.create({ id: issueId, companyId }, { kind: "ask_user_questions", continuationPolicy: "wake_assignee",
      sourceRunId: asking.id, payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", required: true,
        options: [{ id: "custom", label: "Write an answer", freeText: true }] }] } } as never, { agentId, runId: asking.id });
    // Another run of the task is already queued, holding the task, when the person answers.
    const [other] = await db.insert(wakes).values({ companyId, agentId, source: "issue", reason: "issue_commented", status: "queued",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId } }).returning();
    const [queued] = await db.insert(runs).values({ companyId, agentId, issueId, id: queuedRunId, status: "queued", wakeupRequestId: other.id,
      responsibleUserId: userId, contextSnapshot: { issueId } }).returning();
    await db.update(wakes).set({ runId: queuedRunId }).where(eq(wakes.id, other.id));
    await db.update(issues).set({ executionRunId: queuedRunId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    await cards.answerQuestions({ id: issueId, companyId, status: "in_progress" }, card.id,
      { answers: [{ questionId: "q", optionIds: [], otherText: "OCOTILLO" }] } as never, { userId });
    await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(card.id);
    const delivery = async () => (await db.select().from(deliveries).where(eq(deliveries.interactionId, card.id)))[0];
    const [answerWake] = await db.select().from(wakes).where(eq(wakes.idempotencyKey, `question-response:${card.id}`));
    // Its wake waits behind the queued run, bound to none: nothing has delivered it.
    if (!answerWake.runId) expect(await delivery()).toMatchObject({ status: "fallback_queued" });
    expect((await delivery()).status).not.toBe("delivered");
    // The person stops that queued run before it starts: the answer is held for their next message.
    await returnWakeComments(db, queued, { pressedAt: new Date().toISOString(), userId });
    await heartbeatService(db).cancelRun(queuedRunId, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } });
    expect((await delivery()).status).toBe("held");
  });

  it.each([
    { word: "SYCAMORE", mode: "bootstrap" as const },
    { word: "BUCKEYE", mode: "compact_resume_without_answer" as const },
  ])("an unrelated run's accepted opening settles a deferred answer only when the submitted opening carried it ($mode)", async ({ word, mode }) => {
    const [{ issueThreadInteractionService }, { buildNativeExecutionInput }, { nativeRuntimeContextFixture }] = await Promise.all([
      import("../services/issue-thread-interactions.js"),
      import("../services/native-runtime/native-execution-input.js"),
      import("../services/native-runtime/runtime-context.test-fixture.js"),
    ]);
    const companyId = id(), issueId = id(), agentId = id(), userId = id(), unrelatedRunId = id(), turnId = id(), sourceInstanceId = id();
    const earlier = new Date(Date.now() - 30_000);
    await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
    await db.insert(companies).values({ id: companyId, name: word, issuePrefix: word, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "idle", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    const [asking] = await db.insert(runs).values({ companyId, agentId, issueId, status: "succeeded", createdAt: earlier, finishedAt: earlier,
      contextSnapshot: { issueId } }).returning();
    const cards = issueThreadInteractionService(db);
    const card = await cards.create({ id: issueId, companyId }, { kind: "ask_user_questions", continuationPolicy: "wake_assignee",
      sourceRunId: asking.id, payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", required: true,
        options: [{ id: "custom", label: "Write an answer", freeText: true }] }] } } as never, { agentId, runId: asking.id });
    // An unrelated run is queued on the task when the person answers the question.
    const [otherWake] = await db.insert(wakes).values({ companyId, agentId, source: "issue", reason: "issue_commented", status: "queued",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId } }).returning();
    await db.insert(runs).values({ companyId, agentId, issueId, id: unrelatedRunId, status: "queued", wakeupRequestId: otherWake.id,
      responsibleUserId: userId, contextSnapshot: { issueId } });
    await db.update(wakes).set({ runId: unrelatedRunId }).where(eq(wakes.id, otherWake.id));
    await db.update(issues).set({ executionRunId: unrelatedRunId, executionLockedAt: new Date() }).where(eq(issues.id, issueId));
    await cards.answerQuestions({ id: issueId, companyId, status: "in_progress" }, card.id,
      { answers: [{ questionId: "q", optionIds: [], otherText: word }] } as never, { userId });
    await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(card.id);
    const delivery = async () => (await db.select().from(deliveries).where(eq(deliveries.interactionId, card.id)))[0];
    expect(await delivery()).toMatchObject({ status: "fallback_queued", targetRunId: null });
    // The unrelated run starts and builds its fresh execution continuation + native execution input.
    const continuation = await buildExecutionContinuation({ db, companyId, issueId, agentId, runId: unrelatedRunId,
      context: { issueId }, summary: null, exposeLowTrustRaw: false });
    expect(JSON.stringify(continuation.humanResponses)).toContain(word);
    const captured: { responses: Record<"bootstrap" | "resume", Record<string, string>> | null } = { responses: null };
    const executionInput = buildNativeExecutionInput({
      onOpeningHumanResponses: (_prompt, responses) => { captured.responses = responses; },
      companyId, runId: unrelatedRunId, agentId,
      issue: { id: issueId, identifier: `${word}-1`, title: "Question", description: null, workMode: "standard" },
      taskPrompt: "# Question",
      wakePayload: { reason: "issue_commented", issue: { id: issueId }, executionContinuation: continuation },
      workspace: { id: id(), cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: id(), provider: "pi_rpc", resumedSession: false, model: "gpt-5.6-sol",
      completionContract: { id: id(), sha256: `sha256:${"a".repeat(64)}`, schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Question", criteria: [{ id: "objective", requirement: "Respond" }] } },
      runtimeContext: nativeRuntimeContextFixture(),
    });
    expect(captured.responses?.bootstrap[card.id]).toBeTruthy();
    await db.update(runs).set({
      status: "running", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date(),
      contextSnapshot: { issueId, executionContinuation: continuation },
      runnerProfileJson: { nativeExecutionInput: executionInput, nativeOpeningHumanResponses: captured.responses },
    }).where(eq(runs.id, unrelatedRunId));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: unrelatedRunId, phase: "running", attempt: 1 });
    // Runner submits either the fresh bootstrap (carrying the answer) or a compact resume (without it), and the provider accepts.
    const submittedEnvelope = mode === "bootstrap"
      ? { schema: "paperclip.native-model-envelope.v3", task: { prompt: executionInput.task.prompt } }
      : { schema: "paperclip.native-continuation.v1", events: JSON.stringify({ messages: [{ body: "unrelated delta" }] }) };
    const append = (eventType: string, sourceSeq: number, payload: Record<string, unknown>) => appendHeartbeatRunEvent(db, {
      companyId, agentId, runId: unrelatedRunId, eventType, payload: { prpEvent: { turnId, payload } },
      nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq, protocolSchemaVersion: 1, canonicalPayload: { turnId, payload } },
    });
    await append("turn.submitted", 1, { text: JSON.stringify(submittedEnvelope) });
    await append("turn.accepted", 2, { providerTurnId: turnId });
    // Now the person presses Stop on the running unrelated turn, then sends a plain follow-up message.
    const pressedAt = new Date().toISOString();
    await db.transaction(tx => returnQueuedStopInput(tx, { companyId, issueId, agentId, id: unrelatedRunId }, { userId, pressedAt }));
    await heartbeatService(db).cancelRun(unrelatedRunId, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: userId, personStop: { userId, requestedAt: pressedAt } } });
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    const [followUpComment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Plain follow-up" }).returning();
    const [followUpWake] = await db.insert(wakes).values({ companyId, agentId, source: "issue", reason: "issue_commented", status: "queued",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: followUpComment.id } }).returning();
    const admitted = await db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, issueId)).for("update");
      const store = createFreshIssueRunStore(tx, companyId);
      const nextRun = await store.insertQueuedRun({ agentId, scopeKind: "issue", issueId, invocationSource: "issue", triggerDetail: "comment",
        responsibleUserId: userId, wakeupRequestId: followUpWake.id, retryOfRunId: null, sessionIdBefore: null, continuationAttempt: 0,
        contextSnapshot: { issueId, wakeCommentId: followUpComment.id } }, { userId, commentId: followUpComment.id });
      await store.bindReceipts({ wakeId: followUpWake.id, runId: nextRun.id });
      return nextRun;
    });
    await db.update(issues).set({ executionRunId: admitted.id }).where(eq(issues.id, issueId));
    await db.update(runs).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId }).where(eq(runs.id, admitted.id));
    const nextInput = await claimFirstTurnQueuedInput(db, { companyId, issueId, runId: admitted.id, agentId });
    const [answerWake] = await db.select().from(wakes).where(eq(wakes.idempotencyKey, `question-response:${card.id}`));
    if (mode === "bootstrap") {
      expect(await delivery()).toMatchObject({ status: "delivered", targetRunId: unrelatedRunId, heldAt: null });
      expect(answerWake).toMatchObject({ status: "coalesced", runId: unrelatedRunId });
      expect(nextInput ?? "").not.toContain(word);
    } else {
      expect(await delivery()).toMatchObject({ status: "reserved", targetRunId: admitted.id });
      expect(nextInput ?? "").toContain(word);
    }
  });

  it.each([
    { word: "JOJOBA", next: "stop" }, { word: "MANZANITA", next: "accept" },
  ])("an answer coalesced into a queued run is owed until that run's provider accepts it ($next)", async ({ word, next }) => {
    const { issueThreadInteractionService } = await import("../services/issue-thread-interactions.js");
    const companyId = id(), issueId = id(), agentId = id(), userId = id(), queuedRunId = id();
    const earlier = new Date(Date.now() - 30_000);
    await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
    await db.insert(companies).values({ id: companyId, name: word, issuePrefix: word, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "idle", adapterType: "process" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    const [asking] = await db.insert(runs).values({ companyId, agentId, issueId, status: "succeeded", createdAt: earlier, finishedAt: earlier,
      contextSnapshot: { issueId } }).returning();
    const cards = issueThreadInteractionService(db);
    const card = await cards.create({ id: issueId, companyId }, { kind: "ask_user_questions", continuationPolicy: "wake_assignee",
      sourceRunId: asking.id, payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", required: true,
        options: [{ id: "custom", label: "Write an answer", freeText: true }] }] } } as never, { agentId, runId: asking.id });
    await cards.answerQuestions({ id: issueId, companyId, status: "in_progress" }, card.id,
      { answers: [{ questionId: "q", optionIds: [], otherText: word }] } as never, { userId });
    // An earlier delivery attempt admitted the answer's wake into its own queued run, then stopped before recording it.
    const [answerWake] = await db.insert(wakes).values({ companyId, agentId, source: "automation", reason: "issue_commented", status: "queued",
      requestedByActorType: "user", requestedByActorId: userId, idempotencyKey: `question-response:${card.id}`,
      payload: { issueId, interactionId: card.id, mutation: "interaction", interactionKind: "ask_user_questions", interactionStatus: "answered" } }).returning();
    const [queued] = await db.insert(runs).values({ companyId, agentId, issueId, id: queuedRunId, status: "queued", wakeupRequestId: answerWake.id,
      responsibleUserId: userId, contextSnapshot: { issueId, interactionId: card.id } }).returning();
    await db.update(wakes).set({ runId: queuedRunId }).where(eq(wakes.id, answerWake.id));
    // The retried delivery finds that queued run and coalesces the answer into it.
    const outcome = await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(card.id);
    expect(outcome).toMatchObject({ mode: "coalesced", targetRunId: queuedRunId });
    // No extra wake: the answer still has exactly its one wake.
    expect(await db.select().from(wakes).where(eq(wakes.idempotencyKey, `question-response:${card.id}`))).toHaveLength(1);
    const delivery = async () => (await db.select().from(deliveries).where(eq(deliveries.interactionId, card.id)))[0];
    // Bound to that run, but owed until its provider accepts it.
    expect(await delivery()).toMatchObject({ status: "fallback_queued", targetRunId: queuedRunId });
    if (next === "stop") {
      await returnWakeComments(db, queued, { pressedAt: new Date().toISOString(), userId });
      await heartbeatService(db).cancelRun(queuedRunId, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: userId } });
      expect((await delivery()).status).toBe("held");
    } else {
      const prpEvent = { turnId: id(), payload: {} };
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId: queuedRunId, eventType: "turn.accepted", payload: { prpEvent },
        nativeSource: { sourceInstanceId: id(), sourceEventId: id(), sourceSeq: 1, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
      expect(await delivery()).toMatchObject({ status: "delivered", targetRunId: queuedRunId });
    }
  });

  it("13: a fresh handoff does not disclose an unadopted answer", async () => {
    const f = await stopped("MAPLE");
    const packet = await buildNativeSessionHandoff({ db, ...f, before: new Date(Date.now() + 1_000) });
    expect(packet).toContain("Answered; arrives");
    expect(packet).not.toContain("MAPLE");
    const bootstrap = await buildExecutionContinuation({ ...f, db, context: { issueId: f.issueId }, summary: null, exposeLowTrustRaw: false });
    expect(JSON.stringify(bootstrap)).not.toContain("MAPLE");
    expect(JSON.stringify(bootstrap.interactionOutcomes)).toContain("Answered; arrives");
  });

  it("an agent's read of the task's cards withholds a held answer; the person's own read keeps it", async () => {
    const f = await stopped("PLUM");
    // A card as the UI creates it: the read hydrates it against the question schema.
    await db.update(issueThreadInteractions).set({ payload: { version: 1, questions: [{ id: "q", prompt: "Which word?",
      selectionMode: "single", options: [{ id: "word", label: "A word", freeText: true }] }] } })
      .where(eq(issueThreadInteractions.id, f.interactionId));
    const { issueThreadInteractionService } = await import("../services/issue-thread-interactions.js");
    const agentRead = await issueThreadInteractionService(db).listForIssue(f.issueId, undefined, { withholdHeldAnswers: true });
    expect(JSON.stringify(agentRead)).not.toContain("PLUM");
    expect(JSON.stringify(agentRead)).toContain("Answered; arrives");
    expect(JSON.stringify(await issueThreadInteractionService(db).listForIssue(f.issueId))).toContain("PLUM");
  });

  it("a held answer's author: their queued message joins no live first turn, in the claim, the display and Interrupt alike", async () => {
    const f = await stopped("FIG");
    const { companyId, issueId, agentId, userId } = f;
    const { firstTurnQueuedCommentIds, queuedWakeJoinsFirstTurn } = await import("../services/native-runtime/first-turn-queued-input.js");
    const runId = id();
    await db.insert(runs).values({ companyId, agentId, issueId, id: runId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", responsibleUserId: userId, contextSnapshot: { issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Also check the notes" }).returning();
    const [wake] = await db.insert(wakes).values({ companyId, agentId, status: "deferred_issue_execution", source: "issue",
      reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, commentId: message.id,
        _paperclipWakeContext: { issueId, wakeReason: "issue_commented", wakeCommentId: message.id, wakeCommentIds: [message.id] } } }).returning();
    const [run] = await db.select().from(runs).where(eq(runs.id, runId));
    expect(await firstTurnQueuedCommentIds(db, { companyId, issueId, runId, wake })).toEqual([]);
    expect(await queuedWakeJoinsFirstTurn(db, { companyId, issueId, wake, run })).toBe(false);
    expect((await f.start(runId)) ?? "").not.toContain("Also check the notes");
  });

  it("15: Stop holds a queued answer even before steering acknowledgement", async () => {
    const f = await stopped("OPAL", { unsteered: true });
    expect((await f.queue()).executionWait?.reason).toBe("person_stop_answer");
    expect((await f.start((await f.send()).id))?.match(/OPAL/g)).toHaveLength(1);
  });
});

// One run holds two Stop-held answers, each authorized by its own person's act, and one Stop lies between the two
// acts: A's Send, then A's Stop on another run of the task, then a Retry (B's, or A's own). The run's first turn must
// take the later one and give the overtaken one back, whichever row the database hands out first.
describe("two stopped answers of one run with one Stop between them", () => {
  async function app(userId: string, companyId: string) {
    const [{ default: express }, { issueRoutes }, { agentRoutes }, { errorHandler }] = await Promise.all([
      import("express"), import("../routes/issues.js"), import("../routes/agents.js"), import("../middleware/index.js")]);
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = { type: "board", userId, companyIds: [companyId],
      source: "session", memberships: [{ companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false }; next(); });
    server.use("/api", issueRoutes(db, {} as never));
    server.use("/api", agentRoutes(db));
    server.use(errorHandler);
    return server;
  }

  it.each([
    { people: "two people", handedOutFirst: "overtaken", word: "WALNUTA" },
    { people: "two people", handedOutFirst: "later", word: "WALNUTB" },
    { people: "one person", handedOutFirst: "overtaken", word: "WALNUTC" },
    { people: "one person", handedOutFirst: "later", word: "WALNUTD" },
  ])("$people, the $handedOutFirst answer handed out first: the overtaken one is held again, the later one goes",
    async ({ people, handedOutFirst, word }) => {
    const { default: request } = await import("supertest");
    const f = await stopped(word); // A's first answer, held by A's Stop.
    const { companyId, issueId, agentId } = f, A = f.userId;
    const B = people === "two people" ? id() : A;
    if (B !== A) {
      await db.insert(authUsers).values({ id: B, name: "Second", email: `${B}@example.test`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: B, status: "active", membershipRole: "owner" });
    }
    const heartbeat = heartbeatService(db);
    // A's Send admits a run with the first answer; it fails before the provider, and its bounded retry inherits it.
    const sent = await f.send();
    await db.update(issues).set({ executionRunId: sent.id }).where(eq(issues.id, issueId));
    await db.update(runs).set({ status: "failed", errorCode: "native_runner_process_exited", finishedAt: new Date(),
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(runs.id, sent.id));
    const scheduled = await heartbeat.scheduleBoundedRetry(sent.id, { now: new Date() });
    if (scheduled.outcome !== "scheduled" || !scheduled.run) throw new Error("missing retry");
    const target = scheduled.run.id;

    // A second card, answered (as the answer's transaction leaves it), then A's Stop on another run of the task.
    const laterWord = `HAZEL${word}`, secondCard = id(), before = new Date();
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, id: secondCard, createdByAgentId: agentId,
      kind: "ask_user_questions", status: "answered", resolvedByUserId: B, resolvedAt: before,
      payload: { version: 1, questions: [{ id: "q", prompt: "Which second word?", selectionMode: "single", options: [] }] },
      result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: laterWord }], summaryMarkdown: laterWord } }).returning();
    await db.insert(deliveries).values(questionResponseDeliveryValues(card as unknown as AskUserQuestionsInteraction));
    const [other] = await db.insert(runs).values({ companyId, agentId, issueId, status: "running", responsibleUserId: A,
      createdAt: new Date(Date.now() - 20_000), startedAt: new Date(Date.now() - 20_000), contextSnapshot: { issueId } }).returning();
    await new Promise(resolve => setTimeout(resolve, 20));
    const stop = await request(await app(A, companyId)).post(`/api/heartbeat-runs/${other.id}/cancel`).send({});
    expect(stop.status, JSON.stringify(stop.body)).toBeLessThan(300);
    const second = async () => (await db.select().from(deliveries).where(eq(deliveries.interactionId, secondCard)))[0]!;
    expect(await second()).toMatchObject({ status: "held", answeringUserId: B });
    expect(await f.delivery()).toMatchObject({ status: "reserved", targetRunId: target });

    // The retry run is starting when its person presses Retry: the second answer joins the same run.
    await db.update(issues).set({ executionRunId: target }).where(eq(issues.id, issueId));
    await db.update(runs).set({ status: "running", runtimeMode: "native", nativeIssueId: issueId }).where(eq(runs.id, target));
    await new Promise(resolve => setTimeout(resolve, 20));
    const retry = await request(await app(B, companyId)).post(`/api/issues/${issueId}/retry`)
      .send({ idempotencyKey: id(), observedRunId: target });
    expect(retry.status, JSON.stringify(retry.body)).toBeLessThan(300);
    const first = await f.delivery(), later = await second();
    expect([first, later].map(row => [row.status, row.targetRunId])).toEqual([["reserved", target], ["reserved", target]]);
    expect(first.authorizingReceiptId).not.toBe(later.authorizingReceiptId);

    // The order the database hands the two rows out: rewrite both into the freed slots, the wanted one first and older
    // (the index a fuller table is read by goes by age).
    const firstId = handedOutFirst === "overtaken" ? f.interactionId : secondCard;
    const moved = await db.delete(deliveries).where(eq(deliveries.issueId, issueId)).returning();
    await db.execute(sql`vacuum issue_question_response_deliveries`);
    const oldest = Math.min(...moved.map(row => row.createdAt.getTime()));
    for (const row of moved.sort((a, b) => Number(b.interactionId === firstId) - Number(a.interactionId === firstId)))
      await db.insert(deliveries).values({ ...row, createdAt: new Date(oldest + (row.interactionId === firstId ? 0 : 1)) });
    // The same joins and conditions as returnOvertaken's one-row read: which row it gets.
    const [read] = await db.select({ interactionId: deliveries.interactionId }).from(deliveries)
      .innerJoin(wakes, and(eq(wakes.id, deliveries.authorizingReceiptId), eq(wakes.companyId, deliveries.companyId)))
      .innerJoin(runs, and(eq(runs.id, deliveries.targetRunId), eq(runs.companyId, deliveries.companyId)))
      .where(and(eq(deliveries.companyId, companyId), eq(deliveries.issueId, issueId), eq(deliveries.targetRunId, target),
        eq(deliveries.status, "reserved"), eq(deliveries.deliveryMode, "coalesced"), sql`${deliveries.heldAt} is not null`)).limit(1);
    expect(read!.interactionId, "the intended row is handed out first").toBe(firstId);

    const opening = await claimFirstTurnQueuedInput(db, { companyId, issueId, runId: target, agentId }) ?? "";
    expect({
      overtaken: { status: (await f.delivery()).status, sent: opening.split(word).length - 1 - (opening.split(laterWord).length - 1) },
      later: { status: (await second()).status, sent: opening.split(laterWord).length - 1 },
    }).toEqual({ overtaken: { status: "held", sent: 0 }, later: { status: "reserved", sent: 1 } });
  });
});

describe("an answer to the live source run's own question", () => {
  it("stays reserved while its native input request is only queued, never delivered and never a wake", async () => {
    const { issueThreadInteractionService } = await import("../services/issue-thread-interactions.js");
    const { parseSavedQuestionInteractionAnswers } = await import("../services/question-interaction-answers.js");
    const companyId = id(), issueId = id(), agentId = id(), userId = id(), runId = id();
    await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "QUEUED", issuePrefix: "QUEUED", defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Runner", role: "engineer", status: "running", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(runs).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      driverKind: "codex", status: "running", startedAt: new Date(), contextSnapshot: { issueId } });
    // The live run's own input request, in the Runner's question-set contract, saved as the task's card.
    const questionSet: PaperclipQuestionSet = { schema: "paperclip.question_set.v1",
      questions: [{ id: "word", prompt: "Which word?", required: true, answerMode: "text" }] };
    const cards = issueThreadInteractionService(db);
    const card = await cards.create({ id: issueId, companyId }, { kind: "ask_user_questions", continuationPolicy: "wake_assignee",
      sourceRunId: runId, payload: { ...questionSetToAskUserQuestionsPayload(questionSet), questionSet, runtimeRequestId: id() } },
    { agentId, runId });
    const answered = await cards.answerQuestions({ id: issueId, companyId, status: "in_progress" }, card.id,
      { answers: [{ questionId: "word", optionIds: [], otherText: "QUINCE" }] }, { userId });
    expect(answered.kind).toBe("ask_user_questions");
    // The only stand-in: the live run's Runner command target. Like the real resolver it answers the Runner's input
    // request with the response the question-set contract defines, and reports that the command was queued.
    const resolved: PaperclipQuestionResponse[] = [];
    const resolveNativeQuestion = async (interaction: AskUserQuestionsInteraction):
      ReturnType<typeof deliverNativeQuestionResponse> => {
      resolved.push(parseSavedQuestionInteractionAnswers(interaction.payload.questionSet!, interaction.result!.answers,
        interaction.payload.questions));
      return "queued";
    };
    const outcome = await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db), resolveNativeQuestion })
      .deliver(card.id);
    expect(JSON.stringify(resolved)).toContain("QUINCE");
    expect(outcome).toMatchObject({ status: "reserved", mode: "steered", targetRunId: runId });
    expect((await db.select().from(deliveries).where(eq(deliveries.interactionId, card.id)))[0])
      .toMatchObject({ status: "reserved", deliveryMode: "steered", targetRunId: runId });
    expect(await db.select().from(wakes).where(eq(wakes.companyId, companyId))).toEqual([]);
  });
});

describe("agent-facing reads of a held answer", () => {
  async function routes(actor: Record<string, unknown>) {
    const [{ default: express }, { issueRoutes }, { errorHandler }] = await Promise.all([
      import("express"), import("../routes/issues.js"), import("../middleware/index.js")]);
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = actor; next(); });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    return app;
  }
  async function held(word: string) {
    const f = await stopped(word);
    // A card as the UI creates it: the reads hydrate it against the question schema.
    await db.update(issueThreadInteractions).set({ payload: { version: 1, questions: [{ id: "q", prompt: "Which word?",
      selectionMode: "single", options: [{ id: "word", label: "A word", freeText: true }] }] } })
      .where(eq(issueThreadInteractions.id, f.interactionId));
    const agent = await routes({ type: "agent", agentId: f.agentId, companyId: f.companyId, runId: null, source: "agent_key" });
    const person = await routes({ type: "board", userId: f.userId, companyIds: [f.companyId], source: "session",
      memberships: [{ companyId: f.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false });
    return { ...f, agent, person };
  }

  it("keeps a stopped answer with the person when loading two tasks together", async () => {
    const { default: request } = await import("supertest");
    const f = await held("DAMSON");
    const other = id();
    await db.insert(issues).values({ companyId: f.companyId, id: other, title: "Another task", status: "in_progress",
      assigneeAgentId: f.agentId, responsibleUserId: f.userId });
    const visible = id();
    await db.insert(issueThreadInteractions).values({ id: visible, companyId: f.companyId, issueId: other,
      kind: "ask_user_questions", status: "answered", createdByAgentId: f.agentId, resolvedByUserId: f.userId, resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single",
        options: [{ id: "word", label: "A word", freeText: true }] }] },
      result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: "PEACH" }], summaryMarkdown: "Which word? PEACH" } });
    const otherTask = { ref: other, interactions: [{ id: visible, result: { answers: [{ otherText: "PEACH" }] } }] };
    const path = `/api/companies/${f.companyId}/issues/chat-bootstrap`;
    const ids = `${f.issueId},${other}`;
    const person = await request(f.person).get(path).query({ ids }).expect(200);
    expect(person.body.items).toMatchObject([{ ref: f.issueId, interactions: [{ id: f.interactionId }] }, otherTask]);
    expect(JSON.stringify(person.body.items[0].interactions)).toContain("DAMSON");
    const single = await request(f.agent).get(path).query({ ids: f.issueId }).expect(200);
    expect(single.body.items).toMatchObject([{ ref: f.issueId, interactions: [{ id: f.interactionId }] }]);
    expect(JSON.stringify(single.body)).not.toContain("DAMSON");
    const batch = await request(f.agent).get(path).query({ ids }).expect(200);
    expect(JSON.stringify(batch.body)).not.toContain("DAMSON");
    expect(batch.body.items).toMatchObject([{ ref: f.issueId, interactions: single.body.items[0].interactions }, otherTask]);
  });

  // The page loads the task's chat on the fast road: GET /companies/:companyId/issues/chat-bootstrap?ids=...
  // The route takes at most ten ids, so twelve tasks are refused whole for every reader.
  it.each([
    { word: "DAMSONONE", tasks: 1, status: 200 },
    { word: "DAMSONTWO", tasks: 2, status: 200 },
    { word: "DAMSONTEN", tasks: 10, status: 200 },
    { word: "DAMSONTWELVE", tasks: 12, status: 400 },
  ])("chat-bootstrap?ids with $tasks tasks keeps a stopped answer from every agent until it arrived", async ({ word, tasks, status }) => {
    const { default: request } = await import("supertest");
    const f = await held(word);
    // held() rewrote the card's question as the UI creates it: the delivery's digest follows, so a later Send can carry it.
    const [card] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, f.interactionId));
    await db.update(deliveries).set({ payloadSha256:
      questionResponseDeliveryValues(card as unknown as AskUserQuestionsInteraction).payloadSha256 })
      .where(eq(deliveries.interactionId, f.interactionId));
    const colleagueId = id();
    await f.worker(colleagueId);
    const colleague = await routes({ type: "agent", agentId: colleagueId, companyId: f.companyId, runId: null, source: "agent_key" });
    // The other tasks each carry an ordinary answered card that everybody may keep reading.
    const others: { ref: string; word: string }[] = [];
    for (let n = 1; n < tasks; n++) {
      const other = { ref: id(), word: `PEACH${n}END` };
      others.push(other);
      await db.insert(issues).values({ companyId: f.companyId, id: other.ref, title: `Other task ${n}`, status: "in_progress",
        assigneeAgentId: f.agentId, responsibleUserId: f.userId });
      await db.insert(issueThreadInteractions).values({ id: id(), companyId: f.companyId, issueId: other.ref,
        kind: "ask_user_questions", status: "answered", createdByAgentId: f.agentId, resolvedByUserId: f.userId, resolvedAt: new Date(),
        payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single",
          options: [{ id: "word", label: "A word", freeText: true }] }] },
        result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: other.word }], summaryMarkdown: `Which word? ${other.word}` } });
    }
    const ids = [f.issueId, ...others.map(other => other.ref)].join(",");
    const readers = { assigneeAgent: f.agent, otherAgent: colleague, person: f.person };
    async function read() {
      const seen: Record<string, unknown> = {};
      for (const [name, app] of Object.entries(readers)) {
        const res = await request(app).get(`/api/companies/${f.companyId}/issues/chat-bootstrap`).query({ ids });
        const whole = JSON.stringify(res.body);
        seen[name] = { status: res.status, items: res.body.items?.length ?? 0, readsStoppedWord: whole.includes(word),
          otherWordsRead: others.filter(other => whole.includes(other.word)).length };
      }
      return seen;
    }
    const expected = (agentsRead: boolean) => Object.fromEntries(Object.keys(readers).map(name => [name, {
      status, items: status === 200 ? tasks : 0, readsStoppedWord: status === 200 && (name === "person" || agentsRead),
      otherWordsRead: status === 200 ? tasks - 1 : 0 }]));
    const whileHeld = await read();
    expect((await f.delivery()).status).toBe("held");

    // The person's next message carries the answer, and the agent's provider accepts that turn.
    const next = await f.send();
    const opening = await f.start(next.id);
    expect(opening).toContain(word);
    const sourceInstanceId = id();
    for (const [sourceSeq, eventType, payload] of [
      [1, "turn.submitted", { text: JSON.stringify({ task: { prompt: `Please continue\n\n${opening}` } }) }],
      [2, "turn.accepted", {}],
    ] as const) {
      const prpEvent = { turnId: "next-turn", payload };
      await appendHeartbeatRunEvent(db, { companyId: f.companyId, agentId: f.agentId, runId: next.id, eventType,
        payload: { prpEvent }, nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq, protocolSchemaVersion: 1,
          canonicalPayload: prpEvent } });
    }
    expect((await f.delivery()).status).toBe("delivered");
    const afterArrival = await read();
    expect({ whileHeld, afterArrival }).toEqual({ whileHeld: expected(false), afterArrival: expected(true) });
  });

  it.each(["interactions", "chat-bootstrap", "queued-comments"])("GET /issues/:id/%s withholds it from the agent, not the person", async path => {
    const { default: request } = await import("supertest");
    const word = { "interactions": "MANGO", "chat-bootstrap": "PAPAYA", "queued-comments": "GUAVA" }[path]!;
    const f = await held(word);
    const agentRead = await request(f.agent).get(`/api/issues/${f.issueId}/${path}`);
    expect(agentRead.status).toBe(200);
    expect(JSON.stringify(agentRead.body)).not.toContain(word);
    const personRead = await request(f.person).get(`/api/issues/${f.issueId}/${path}`);
    expect(personRead.status).toBe(200);
    expect(JSON.stringify(personRead.body)).toContain(word);
  });

  // The agent's run asks, the person answers and presses Stop, and the agent asks for the same card again on each road.
  // The person's next message lifts the hold. A person has no reply of their own to repeat on /interactions: they read the list.
  const key = "same-card", prompt = "Which word?";
  const asked = { kind: "ask_user_questions", idempotencyKey: key, title: prompt, continuationPolicy: "wake_assignee",
    payload: { version: 1, questions: [{ id: "q1", prompt, selectionMode: "single", allowOther: true, options: [{ id: "word", label: "A word", freeText: true }] }] } };
  it.each([
    { road: "GET ?view=thread", word: "LYCHEEA", ask: "/interactions", get: "?view=thread", summary: true },
    { road: "GET of a task in a channel", word: "LYCHEEB", ask: "/interactions", get: "", channel: true, summary: true },
    { road: "POST /ask", word: "LYCHEEC", ask: "/ask", again: "/ask", body: { question: prompt, idempotencyKey: key }, summary: true },
    { road: "POST /ask without a stored summary", word: "LYCHEED", ask: "/ask", again: "/ask", body: { question: prompt, idempotencyKey: key } },
    { road: "POST /confirm", word: "LYCHEEE", ask: "/ask", again: "/confirm", body: { prompt, idempotencyKey: key }, summary: true },
    { road: "POST /confirm without a stored summary", word: "LYCHEEF", ask: "/ask", again: "/confirm", body: { prompt, idempotencyKey: key } },
    { road: "POST /interactions", word: "LYCHEEG", ask: "/interactions", again: "/interactions", body: asked, personGet: "/interactions" },
  ] as { road: string; word: string; ask: string; get?: string; channel?: boolean; again?: string; body?: object; summary?: boolean; personGet?: string }[])(
    "$road withholds a stopped answer from the agent, not the person, until it arrived", async ({ word, ask, get, channel, again, body, summary, personGet }) => {
    const [{ default: request }, { default: express }, { headlessChannelsSchemasRoutes }, { headlessQueuesEventsRoutes }, { errorHandler },
      { issueThreadInteractionService }] = await Promise.all([import("supertest"), import("express"), import("../routes/headless-channels-schemas.js"),
      import("../routes/headless-queues-events.js"), import("../middleware/index.js"), import("../services/issue-thread-interactions.js")]);
    // The routers in the order app.ts mounts them.
    async function app(actor: Record<string, unknown>) {
      const server = express();
      server.use(express.json());
      server.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = actor; next(); });
      server.use("/api", headlessChannelsSchemasRoutes(db));
      server.use("/api", headlessQueuesEventsRoutes(db));
      server.use(await routes(actor));
      server.use(errorHandler);
      return server;
    }
    const f = await stopped(word), answer = `ANSWER${word}`;
    const { companyId, issueId, agentId, userId } = f, scope = { companyId, issueId };
    // The task's own earlier card is not part of this case.
    await db.delete(deliveries).where(eq(deliveries.interactionId, f.interactionId));
    await db.delete(issueThreadInteractions).where(eq(issueThreadInteractions.id, f.interactionId));
    if (channel) {
      const [room] = await db.insert(channels).values({ companyId, path: "words" }).returning();
      await db.update(issues).set({ channelId: room!.id }).where(eq(issues.id, issueId));
    }
    const [asking] = await db.insert(runs).values({ ...scope, agentId, status: "running", responsibleUserId: userId, startedAt: new Date(),
      contextSnapshot: { issueId } }).returning();
    const agent = await app({ type: "agent", agentId, companyId, runId: asking!.id, source: "agent_key" });
    const person = await app({ type: "board", userId, companyIds: [companyId], source: "session",
      memberships: [{ companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false });
    const at = `/api/issues/${issueId}`;
    const made = await request(agent).post(`${at}${ask}`).send(ask === "/ask" ? { question: prompt, choices: ["A word"], idempotencyKey: key } : asked);
    expect(made.status, JSON.stringify(made.body)).toBeLessThan(300);
    const cardId = made.body.id as string;
    // The task waits for the person, as /ask leaves it.
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    await issueThreadInteractionService(db).answerQuestions({ ...scope, id: issueId }, cardId, { answers: [{ questionId: "q1", optionIds: [], otherText: answer }],
      ...(summary ? { summaryMarkdown: `${prompt} ${answer}` } : {}) }, { userId });

    async function read(reader: typeof agent, path = get) {
      const res = path === undefined ? await request(reader).post(`${at}${again}`).send(body) : await request(reader).get(`${at}${path}`);
      const cards = (Array.isArray(res.body) ? res.body : res.body.interactions ?? [res.body]) as { id: string; status: string }[];
      const card = cards.find(row => row.id === cardId), whole = JSON.stringify(res.body);
      return { http: res.status, card: card?.status, prompt: JSON.stringify(card ?? null).includes(prompt), answer: whole.includes(answer),
        placeholder: whole.includes(HELD_ANSWER_PLACEHOLDER) };
    }
    const http = again === "/interactions" ? 201 : 200;
    const open = { http, card: "answered", prompt: true, answer: true, placeholder: false };
    const beforeStop = await read(agent);

    const pressedAt = new Date().toISOString();
    await db.update(runs).set({ status: "cancelled", finishedAt: new Date(), resultJson: { personStop: { userId, requestedAt: pressedAt } } })
      .where(eq(runs.id, asking!.id));
    await db.transaction(tx => returnQueuedStopInput(tx, { ...scope, agentId, id: asking!.id }, { userId, pressedAt }));
    const delivery = async () => (await db.select().from(deliveries).where(eq(deliveries.interactionId, cardId)))[0]!.status;
    expect(await delivery()).toBe("held");
    const whileHeld = { agent: await read(agent), person: await read(person, personGet ?? get) };

    // The person's next message carries the answer, and the agent's provider accepts that turn.
    const next = await f.send(), opening = await f.start(next.id), sourceInstanceId = id();
    expect(opening).toContain(answer);
    for (const [sourceSeq, eventType, payload] of [
      [1, "turn.submitted", { text: JSON.stringify({ task: { prompt: opening } }) }], [2, "turn.accepted", {}]] as const) {
      const prpEvent = { turnId: "next-turn", payload };
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId: next.id, eventType, payload: { prpEvent },
        nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    }
    expect(await delivery()).toBe("delivered");
    expect({ beforeStop, whileHeld, afterArrival: await read(agent) }).toEqual({ beforeStop: open,
      whileHeld: { agent: { ...open, answer: false, placeholder: true }, person: { ...open, http: 200 } }, afterArrival: open });
  });
});

describe("registered secret redaction across held-answer sinks", () => {
  it("redacts a registered company secret typed in an answer across stored context_snapshot, steered message, and legacy prompt", async () => {
    const [
      { secretService },
      { createRunSecretRedactionRegistry },
      { REDACTED_EVENT_VALUE },
      { createRunDispatch },
    ] = await Promise.all([
      import("../services/secrets.js"),
      import("../services/run-secret-redaction.js"),
      import("../redaction.js"),
      import("../modules/run-dispatch/index.js"),
    ]);
    const previousMasterKey = process.env.PAPERCLIP_SECRETS_MASTER_KEY;
    process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("base64");
    try {
      const secretValue = `sk_live_answer_redaction_${id().replace(/-/g, "")}`;
      const answerText = `Use token ${secretValue} for staging deploy`;

      async function seedWithRegisteredSecret(prefix: string) {
        const f = await stopped(prefix, { text: answerText });
        // Register the secret through the real company secrets service, resolve it via runtime config resolution,
        // and register the resolved value in the real issue redaction registry on the task's asking run.
        const secretsSvc = secretService(db);
        const created = await secretsSvc.create(f.companyId, {
          name: "STAGING_DEPLOY_TOKEN",
          provider: "local_encrypted",
          value: secretValue,
        }, { userId: f.userId });
        await secretsSvc.createBinding({
          companyId: f.companyId,
          secretId: created.id,
          targetType: "agent",
          targetId: f.agentId,
          configPath: "env.STAGING_DEPLOY_TOKEN",
        });
        const [sourceRun] = await db.select({ id: runs.id }).from(runs).where(and(
          eq(runs.companyId, f.companyId), eq(runs.issueId, f.issueId), eq(runs.status, "succeeded"),
        ));
        await db.update(runs).set({ contextSnapshot: { issueId: f.issueId } }).where(eq(runs.id, sourceRun!.id));
        const resolved = await secretsSvc.resolveAdapterConfigForRuntime(
          f.companyId,
          { env: { STAGING_DEPLOY_TOKEN: { type: "secret_ref", secretId: created.id, version: "latest" } } },
          {
            consumerType: "agent",
            consumerId: f.agentId,
            actorType: "agent",
            actorId: f.agentId,
            responsibleUserId: f.userId,
            issueId: f.issueId,
            heartbeatRunId: sourceRun!.id,
          },
        );
        const resolvedSecret = String((resolved.config.env as Record<string, unknown>).STAGING_DEPLOY_TOKEN);
        expect(resolvedSecret).toBe(secretValue);
        await createRunSecretRedactionRegistry(db).register(f.companyId, sourceRun!.id, resolvedSecret);
        return f;
      }

      // Sink 1: heartbeat_runs.context_snapshot.firstTurnQueuedInput.answers (native first-turn seal).
      const nativeFixture = await seedWithRegisteredSecret("MIMOSA");
      const nativeRun = await nativeFixture.send();
      const nativeOpening = await nativeFixture.start(nativeRun.id);
      expect(nativeOpening).toBeTruthy();
      expect(nativeOpening!).not.toContain(secretValue);
      expect(nativeOpening!).toContain(REDACTED_EVENT_VALUE);
      expect(nativeOpening!).toContain("Use token ");
      expect(nativeOpening!).toContain(" for staging deploy");
      const [storedNativeRun] = await db.select({ contextSnapshot: runs.contextSnapshot })
        .from(runs).where(eq(runs.id, nativeRun.id));
      const storedReceiptJson = JSON.stringify(storedNativeRun?.contextSnapshot?.firstTurnQueuedInput);
      expect(storedReceiptJson).not.toContain(secretValue);
      expect(storedReceiptJson).toContain(REDACTED_EVENT_VALUE);
      expect(storedReceiptJson).toContain("Use token ");

      // Sink 2: steered provider message (question-response-delivery.ts steer).
      const steerFixture = await seedWithRegisteredSecret("SPICEBUSH");
      const liveRunId = id(), turnId = id(), sourceInstanceId = id();
      const [liveRun] = await db.insert(runs).values({
        companyId: steerFixture.companyId, agentId: steerFixture.agentId, issueId: steerFixture.issueId,
        id: liveRunId, nativeIssueId: steerFixture.issueId, runtimeMode: "native", status: "running",
        responsibleUserId: steerFixture.userId, contextSnapshot: { issueId: steerFixture.issueId },
      }).returning();
      const [liveTask] = await db.update(issues).set({ executionRunId: liveRunId })
        .where(eq(issues.id, steerFixture.issueId)).returning();
      const prpEvent = { turnId, payload: {} };
      await appendHeartbeatRunEvent(db, {
        companyId: steerFixture.companyId, agentId: steerFixture.agentId, runId: liveRunId, eventType: "turn.accepted",
        payload: { prpEvent }, nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq: 1, protocolSchemaVersion: 1, canonicalPayload: prpEvent },
      });
      const [steerComment] = await db.insert(issueComments).values({
        companyId: steerFixture.companyId, issueId: steerFixture.issueId, authorType: "user",
        authorUserId: steerFixture.userId, body: "Proceed with staging",
      }).returning();
      const [steerWake] = await db.insert(wakes).values({
        companyId: steerFixture.companyId, agentId: steerFixture.agentId, status: "deferred_issue_execution",
        source: "issue", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: steerFixture.userId,
        payload: { issueId: steerFixture.issueId, commentId: steerComment.id,
          _paperclipWakeContext: { issueId: steerFixture.issueId, wakeCommentId: steerComment.id, wakeCommentIds: [steerComment.id] } },
      }).returning();
      const actor = { actorType: "user" as const, actorId: steerFixture.userId, agentId: null, agentApiKeyId: null, runId: null };
      const board = await readBoardQueuedComments({
        executor: db, issue: liveTask, activeRun: liveRun, actor, queueState: { wake: steerWake, state: "deferred", queueRun: null },
      });
      const steerAdapter = createQueuedCommentSteeringAdapter(db, { noSessionRead: true });
      const steeredMessage = await steerAdapter.withLockedTarget(
        { issue: liveTask, actor, queueId: steerWake.id, revision: board.revision, targetRunId: liveRunId, commentId: steerComment.id },
        async (locked, tx, current) => {
          const queue = await locked.readPendingQueue();
          const entry = queue.entries.find(item => item.comment.id === steerComment.id);
          if (!current || !entry) throw new Error("missing steering target");
          await locked.assertDeliveryAllowed();
          return answerCustody.steer(
            tx, { companyId: steerFixture.companyId, issueId: steerFixture.issueId, agentId: steerFixture.agentId, runId: liveRunId },
            current, steerComment.id, turnId, entry.comment.body,
          );
        },
      );
      expect(steeredMessage).not.toContain(secretValue);
      expect(steeredMessage).toContain(REDACTED_EVENT_VALUE);
      expect(steeredMessage).toContain("Proceed with staging");
      expect(steeredMessage).toContain("Use token ");

      // Sink 3: legacy prompt (dispatchResolvedInteractionIfCurrent -> sealLegacyAnswers -> paperclipTaskMarkdownAssignment -> adapter.invoke).
      const legacyFixture = await seedWithRegisteredSecret("HORNBEAM");
      const legacyRun = await legacyFixture.send();
      await db.update(issues).set({ executionRunId: legacyRun.id, executionLockedAt: new Date() })
        .where(eq(issues.id, legacyFixture.issueId));
      await db.update(runs).set({ status: "running", runtimeMode: "legacy", startedAt: new Date() })
        .where(eq(runs.id, legacyRun.id));
      const [reservation] = await db.insert(budgetReservations).values({
        companyId: legacyFixture.companyId, runId: legacyRun.id, agentId: legacyFixture.agentId,
        amountCents: "100", state: "held",
      }).returning();
      let legacyPrompt: string | null = null;
      const dispatched = await createRunDispatch(db).dispatchResolvedInteractionIfCurrent({
        companyId: legacyFixture.companyId,
        runId: legacyRun.id,
        expectedStatus: "running",
        reservationId: reservation.id,
        now: new Date(),
        dispatch: async (_markStarted, answers) => {
          // Matches runtime-execution.ts:964-977 (paperclipTaskMarkdownAssignment) and run-output.ts:465 (adapter.invoke).
          legacyPrompt = `# Question\n\n${answers ?? ""}`;
          await appendHeartbeatRunEvent(db, {
            companyId: legacyFixture.companyId, agentId: legacyFixture.agentId, runId: legacyRun.id,
            eventType: "adapter.invoke", stream: "system", level: "info", message: "adapter invocation",
            payload: { adapterType: "process", prompt: legacyPrompt },
          });
          return { prompt: legacyPrompt };
        },
      });
      expect(dispatched.dispatched).toBe(true);
      if (dispatched.dispatched) await dispatched.resultPromise;
      const [storedLegacyRun] = await db.select({ contextSnapshot: runs.contextSnapshot })
        .from(runs).where(eq(runs.id, legacyRun.id));
      const storedLegacyReceiptJson = JSON.stringify(storedLegacyRun?.contextSnapshot?.firstTurnQueuedInput);
      expect(storedLegacyReceiptJson).not.toContain(secretValue);
      expect(storedLegacyReceiptJson).toContain(REDACTED_EVENT_VALUE);
      const [invokeEvent] = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
        eq(heartbeatRunEvents.companyId, legacyFixture.companyId),
        eq(heartbeatRunEvents.runId, legacyRun.id),
        eq(heartbeatRunEvents.eventType, "adapter.invoke"),
      ));
      const recordedLegacyPrompt = String(invokeEvent?.payload?.prompt ?? "");
      expect(recordedLegacyPrompt).not.toContain(secretValue);
      expect(recordedLegacyPrompt).toContain(REDACTED_EVENT_VALUE);
      expect(recordedLegacyPrompt).toContain("Use token ");
      expect(recordedLegacyPrompt).toContain(" for staging deploy");
    } finally {
      if (previousMasterKey === undefined) delete process.env.PAPERCLIP_SECRETS_MASTER_KEY;
      else process.env.PAPERCLIP_SECRETS_MASTER_KEY = previousMasterKey;
    }
  });
});

describe("an answer that the server lets go", () => {
  let outer: { database: EmbeddedPostgresTestDatabase; db: Db }, ends: Array<() => unknown> = [];
  // These servers start whatever waits, so they get a database of their own.
  beforeAll(async () => {
    outer = { database, db };
    database = await startEmbeddedPostgresTestDatabase("released-answers-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => { for (const end of ends.reverse()) await end(); ends = []; vi.unstubAllEnvs(); }, 60_000);
  afterAll(async () => {
    await db.$client.end({ timeout: 5 });
    await database.cleanup();
    ({ database, db } = outer);
  });

  /** A failed pass shows by its name: the error's own text can quote what it read. */
  const onError = (error: unknown, queue: string) => console.error(`${queue}: ${error instanceof Error ? error.name : typeof error}`);

  /** Who starts what waits: this process, or another server on the same database while this one only takes requests. As index.ts sets both up. */
  async function serverAtWork(where: "this server" | "another server") {
    if (where === "this server") {
      const heartbeat = heartbeatService(db), work = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError });
      ends.push(async () => { await work.stop(); await heartbeat.drainActiveRunExecutions(); });
      await Promise.all([heartbeat.registerRunDispatchWork(work, () => true), heartbeat.registerDeferredReceiptWork(work, () => true)].map(pass => pass.ready));
      return;
    }
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const work = createDeliveryWorkCoordinator({ owner: db, enabled: false, crossProcessQueues: true, canRun: () => false, onError });
    ends.push(() => work.stop(), registerCrossProcessWorkTopic(db, DELIVERY_QUEUES.queuedRunDispatch, { roles: ["controller"] }),
      await startCrossProcessWork(db, database.connectionString, () => false));
    const other = fork(join(import.meta.dirname, "fixtures/working-server.fork.ts"), { execArgv: ["--import", import.meta.resolve("tsx")],
      env: { ...process.env, WORKING_SERVER_DATABASE_URL: database.connectionString } });
    const gone = new Promise<void>(resolve => other.once("exit", () => resolve()));
    ends.push(async () => { if (other.connected) other.send("stop"); await gone; });
    await new Promise((resolve, reject) => { other.once("message", resolve); void gone.then(() => reject(new Error("The other server ended"))); });
  }

  /** This server's connections can break from here on. Returns how to lose the one that a step's COMMIT goes over. */
  async function onBreakingConnections() {
    const direct = db, breaking = await breakingDatabase(database.connectionString);
    db = createDb(breaking.url);
    ends.push(async () => { await db.$client.end({ timeout: 5 }); await breaking.stop(); db = direct; });
    return (when: Break, step: (tx: Db) => Promise<unknown>) => db.transaction(async tx => {
      await step(tx as unknown as Db);
      await breaking.breakAt(tx, when);
    });
  }

  /** An answer is with a live turn, and its own wake is still saved. Then a pause or the person's Stop ends that turn before the model has read
   * the answer. A pause is over again by now, unless it goes on. The answer comes back in one of two ways:
   * `handed back`: by the provider. The person had pressed Steer on it, and its receipt was written down after the run had ended.
   * `run ends`: with the end of the run. A message of the person waits on the same wake. */
  async function inTurn(word: string, comesBack: "handed back" | "run ends", endedBy: "pause" | "stop" | "pause that goes on" = "pause") {
    const companyId = id(), issueId = id(), agentId = id(), userId = id(), runId = id(), turnId = id(), sourceInstanceId = id();
    const earlier = new Date(Date.now() - 30_000), scope = { companyId, issueId }, handedBack = comesBack === "handed back";
    const ownTask = and(eq(issues.companyId, companyId), eq(issues.id, issueId)), ownRun = and(eq(runs.companyId, companyId), eq(runs.id, runId));
    await db.insert(authUsers).values({ id: userId, name: "Operator", email: `${userId}@example.test`, createdAt: earlier, updatedAt: earlier });
    await db.insert(companies).values({ id: companyId, name: word, issuePrefix: word, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: agentId, role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", ""] }, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Question", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId });
    const [asking] = await db.insert(runs).values({ ...scope, agentId, status: "succeeded", createdAt: earlier, finishedAt: earlier, contextSnapshot: { issueId } }).returning();
    const [card] = await db.insert(issueThreadInteractions).values({ ...scope, createdByAgentId: agentId, kind: "ask_user_questions", status: "answered",
      sourceRunId: asking.id, resolvedByUserId: userId, resolvedAt: earlier,
      payload: { version: 1, questions: [{ id: "q", prompt: "Which word?", selectionMode: "single", options: [{ id: "word", label: word }] }] },
      result: { version: 1, answers: [{ questionId: "q", optionIds: ["word"] }], summaryMarkdown: `Which word? ${word}` } }).returning();
    await db.insert(deliveries).values({ ...questionResponseDeliveryValues(card as unknown as AskUserQuestionsInteraction),
      status: "fallback_queued", deliveryMode: "wake_fallback" });
    const beside = handedBack ? [] : (await db.insert(issueComments).values({ ...scope, authorType: "user", authorUserId: userId, body: "And one more thing" })
      .returning()).map(message => message.id);
    const answered = { issueId, taskId: issueId, interactionId: card.id, mutation: "interaction", interactionKind: "ask_user_questions",
      interactionStatus: "answered", ...(beside.length ? { wakeCommentIds: beside } : {}) };
    const [wake] = await db.insert(wakes).values({ companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId, idempotencyKey: `question-response:${card.id}`,
      payload: { ...answered, sourceRunId: asking.id, _paperclipWakeContext: { ...answered, source: "issue.interaction.respond", wakeReason: "issue_commented" } } }).returning();
    const [run] = await db.insert(runs).values({ ...scope, agentId, id: runId, nativeIssueId: issueId, runtimeMode: "native", status: "running",
      startedAt: new Date(), responsibleUserId: userId, contextSnapshot: { issueId } }).returning();
    await db.insert(nativeRunFinalizations).values({ ...scope, runId, phase: "running", attempt: 1, controllerBootId: currentControllerBootId(), controllerGeneration: 1 });
    const [task] = await db.update(issues).set({ executionRunId: runId }).where(ownTask).returning();
    let seq = 0;
    const append = async (eventType: string, payload: Record<string, unknown>, itemId?: string) => {
      const prpEvent = { turnId, itemId, payload };
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId, eventType, payload: { prpEvent },
        nativeSource: { sourceInstanceId, sourceEventId: id(), sourceSeq: ++seq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } });
    };
    await append("turn.accepted", {});
    await append("item.completed", { kind: "steering_acknowledgement" }, `${turnId}:steer:${card.id}`);
    const actor = { actorType: "user" as const, actorId: userId, agentId: null, agentApiKeyId: null, runId: null };
    const queue = await readBoardQueuedComments({ executor: db, issue: task, activeRun: run, actor, queueState: { wake, state: "deferred", queueRun: null } });
    const input = { issue: task, actor, queueId: wake.id, revision: queue.revision, targetRunId: runId, commentId: card.id };
    const press = { attemptId: id(), reserved: true, state: "pending" as const, turnId, messageDigest: "", authority: { userId } as never, input };
    const requestedAt = new Date().toISOString(), goesOn = endedBy === "pause that goes on";
    const [hold] = await db.insert(issueTreeHolds).values({ companyId, rootIssueId: issueId, mode: "pause", status: goesOn ? "active" : "released",
      createdByActorType: "user", createdByUserId: userId, ...(goesOn ? {} : { releasedAt: new Date() }) }).returning();
    await db.insert(issueTreeHoldMembers).values({ holdId: hold.id, ...scope, issueTitle: "Question", issueStatus: "in_progress", activeRunId: runId, skipped: false });
    await db.update(runs).set({ resultJson: { ...(handedBack ? { nativeSteeringCommands: [press] } : {}),
      ...(endedBy === "stop" ? { personStop: { userId, requestedAt } } : handedBack && !goesOn ? { pauseTurnStop: { requestedAt } }
        : { personStop: { userId, requestedAt }, treeHoldTurnStop: { holdId: hold.id, stoppedAt: requestedAt } }) } }).where(ownRun);
    const taken = () => createQueuedCommentSteeringAdapter(db, handedBack ? { command: press } : { noSessionRead: true }).withLockedTarget(input,
      locked => locked.acceptAcknowledgement({ identity: null, turnId, remainingIds: beside }));
    const runEnds = (tx: Db = db, _messages: string[] = []) => tx.transaction(async tx => {
      const [ended] = await tx.update(runs).set({ status: "succeeded", finishedAt: new Date() }).where(ownRun).returning();
      await tx.update(nativeRunFinalizations).set({ phase: "committed" })
        .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
      await tx.update(issues).set({ executionRunId: null }).where(ownTask);
      await answerCustody.release(tx, ended!);
    });
    const providerHandsBack = async (tx: Db = db, messages: string[] = []) =>
      settleProviderReturnedStopInput(tx, (await tx.select().from(runs).where(ownRun))[0]!, [card.id, ...messages]);
    if (handedBack) await runEnds();
    await taken();
    const delivery = async (tx: Db = db) => (await tx.select().from(deliveries)
      .where(and(eq(deliveries.companyId, companyId), eq(deliveries.interactionId, card.id))))[0]!;
    const ownWake = async () => (await db.select().from(wakes).where(and(eq(wakes.companyId, companyId), eq(wakes.id, wake.id))))[0]!;
    expect(await delivery()).toMatchObject({ status: "reserved", heldAt: null, targetRunId: runId });
    expect(await ownWake()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    /** The task's runs that began after this one. */
    const begun = () => db.select().from(runs).where(and(eq(runs.companyId, companyId), sql`${runs.startedAt} is not null`, sql`${runs.id} <> ${runId}`));
    const answerBegan = (timeout = 10_000) => expect.poll(async () => (await begun()).filter(run => run.contextSnapshot?.interactionId === card.id).length, { timeout }).toBe(1);
    const nothingBegins = async () => {
      for (const until = Date.now() + 10_000; Date.now() < until; await new Promise(resolve => setTimeout(resolve, 250))) expect(await begun()).toEqual([]);
    };
    /** A message that the provider hands back beside the answer. */
    const message = async () => (await db.insert(issueComments).values({ ...scope, authorType: "user", authorUserId: userId, body: "And one more thing" })
      .returning()).map(comment => comment.id);
    return { ...scope, agentId, userId, message, holdId: hold.id, wakeId: wake.id, delivery, ownWake, answerBegan, nothingBegins, comeBack: handedBack ? providerHandsBack : runEnds };
  }

  it.each([
    { word: "ALMOND", comesBack: "handed back", where: "this server" },
    { word: "BRIAR", comesBack: "run ends", where: "this server" },
    { word: "CLOVER", comesBack: "handed back", where: "another server" },
    { word: "DAMSON", comesBack: "run ends", where: "another server" },
  ] as const)("starts its agent within seconds ($comesBack, $where)", async ({ word, comesBack, where }) => {
    await serverAtWork(where);
    const f = await inTurn(word, comesBack);
    await f.comeBack();
    expect(await f.delivery()).toMatchObject({ status: "fallback_queued", heldAt: null, targetRunId: null });
    await f.answerBegan();
    expect((await f.ownWake()).runId).toBeTruthy();
  }, 180_000);

  it.each([
    { word: "ELDER", comesBack: "run ends", where: "this server", undone: "by the server" },
    { word: "FENNEL", comesBack: "run ends", where: "another server", undone: "by the server" },
    { word: "FILBERT", comesBack: "handed back", where: "another server", undone: "by the server" },
    { word: "MACADAMIA", comesBack: "handed back", where: "this server", undone: "by the server" },
    { word: "MEDLAR", comesBack: "handed back", where: "this server", undone: "by PostgreSQL at the COMMIT" },
    { word: "NUTMEG", comesBack: "handed back", where: "this server", undone: "by the server, a message with it" },
    { word: "ROWAN", comesBack: "handed back", where: "this server", undone: "by a connection lost before the COMMIT" },
  ] as const)("signals nothing and starts nothing when its transaction is rolled back ($comesBack, $where, $undone)", async ({ word, comesBack, where, undone }) => {
    const losing = undone === "by a connection lost before the COMMIT" ? await onBreakingConnections() : null;
    await serverAtWork(where);
    const heard: string[] = [], listener = createDb(database.connectionString, { maxConnections: 1 });
    ends.push(() => listener.$client.end({ timeout: 5 }),
      subscribeDatabaseWork(db, DELIVERY_QUEUES.deferredExecutionReceipts, (_event, hints) => { heard.push(...hints ?? []); }));
    await listener.$client.listen(DATABASE_WORK_CHANNEL, payload => { heard.push(payload); });
    const f = await inTurn(word, comesBack), named = () => heard.filter(payload => payload.includes(f.wakeId));
    const messages = undone === "by the server, a message with it" ? await f.message() : [];
    if (undone === "by PostgreSQL at the COMMIT") {
      await db.execute(sql.raw(`create function refuse_commit() returns trigger language plpgsql as $$ begin raise exception 'refused at the commit'; end $$;
        create constraint trigger refuse_commit after update on issue_question_response_deliveries deferrable initially deferred for each row execute function refuse_commit()`));
      await expect(f.comeBack()).rejects.toMatchObject({ message: expect.stringContaining("refused at the commit") });
      await db.execute(sql.raw("drop function refuse_commit() cascade"));
    } else if (losing) {
      await expect(losing("before the COMMIT", tx => f.comeBack(tx))).rejects.toThrow();
    } else {
      await expect(db.transaction(async tx => {
        await f.comeBack(tx as unknown as Db, messages);
        expect(await f.delivery(tx as unknown as Db)).toMatchObject({ status: "fallback_queued" });
        throw new Error("The server took it back");
      })).rejects.toThrow("The server took it back");
    }
    await f.nothingBegins();
    expect(await f.delivery()).toMatchObject({ status: "reserved" });
    expect(named()).toEqual([]);
    if (where === "this server") expect(databaseWorkPending(db, DELIVERY_QUEUES.deferredExecutionReceipts)).toBe(false);
    // The same step, kept this time. A server that has just looked at this wake looks again after 30 seconds at most.
    await f.comeBack(db, messages);
    await f.answerBegan(45_000);
    expect(named()).not.toEqual([]);
  }, 180_000);

  it.each([
    { word: "OLIVE", comesBack: "handed back", beside: "alone" },
    { word: "PLUM", comesBack: "run ends", beside: "alone" },
    { word: "QUINCE", comesBack: "handed back", beside: "with a message" },
  ] as const)("starts its agent once when the COMMIT went through and only its reply was lost ($comesBack, $beside)", async ({ word, comesBack, beside }) => {
    const losing = await onBreakingConnections();
    await serverAtWork("this server");
    const f = await inTurn(word, comesBack), messages = beside === "with a message" ? await f.message() : [];
    await expect(losing("after the COMMIT", tx => f.comeBack(tx, messages))).rejects.toThrow();
    expect(await f.delivery()).toMatchObject({ status: "fallback_queued", heldAt: null, targetRunId: null });
    await f.answerBegan();
    expect((await f.ownWake()).runId).toBeTruthy();
    expect(databaseWorkPending(db, DELIVERY_QUEUES.deferredExecutionReceipts)).toBe(false);
    // The server was told that the step failed, so it takes it once more. That starts nothing else.
    if (comesBack === "handed back") await f.comeBack(db, messages);
    await new Promise(resolve => setTimeout(resolve, 5_000));
    await f.answerBegan();
  }, 180_000);

  it.each([
    { word: "GINGER", comesBack: "handed back", where: "this server" },
    { word: "HYSSOP", comesBack: "run ends", where: "another server" },
  ] as const)("stays held after a person's Stop, whatever is signalled ($comesBack, $where)", async ({ word, comesBack, where }) => {
    await serverAtWork(where);
    const f = await inTurn(word, comesBack, "stop");
    await f.comeBack();
    await db.transaction(async tx => {
      await notifyDeferredWakesForIssue(tx, f);
      await notifyQueuedRunDispatch(tx, f);
    });
    await f.nothingBegins();
    expect((await f.delivery()).status).toBe("held");
    expect(await f.ownWake()).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: { executionWait: { reason: "person_stop_answer" } } });
  }, 180_000);

  it.each([
    { word: "IRIS", comesBack: "handed back" },
    { word: "JASMINE", comesBack: "run ends" },
  ] as const)("keeps its wake while the task is still paused, and starts with the Resume ($comesBack)", async ({ word, comesBack }) => {
    await serverAtWork("this server");
    const f = await inTurn(word, comesBack, "pause that goes on");
    await f.comeBack();
    await f.nothingBegins();
    expect(await f.delivery()).toMatchObject({ status: "fallback_queued", heldAt: null });
    expect(await f.ownWake()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    await issueTreeControlService(db).releaseHold(f.companyId, f.issueId, f.holdId, { actor: { actorType: "user", actorId: f.userId, userId: f.userId } });
    await f.answerBegan(45_000);
  }, 180_000);
});
