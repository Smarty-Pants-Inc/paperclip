// Fork: the server went on in a saved conversation after a crash, and that start fell too, before its turn began.
import { and, asc, desc, eq, inArray, isNotNull, isNull, ne, notInArray, or, sql } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { agentWakeupRequests, chatActions, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { notStopHeldAnswer } from "../../lib/person-stop-answer-hold.js";
import { CRASH_START_WAIT, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext,
  withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { notifyDeferredWakesForIssue } from "../deferred-execution-notifications.js";
import { waitedRunActedForWriter } from "../native-local-process-stop.js";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";
import type { SavedDecision } from "../saved-receipt-authority.js";
import { PROVIDER_TURN_ACCEPTED_EVENT_TYPES } from "./provider-attempt-outcome.js";
import { ownStopHolds, personStopRecords, stoppedAt } from "./crash-start-stop.fork.js";
import { providerWorkedFor, runFellOpeningConversation } from "./fallen-start.fork.js";
import { NATIVE_CHECKPOINT_RESUME_REFUSED } from "./native-checkpoint-resume-stop.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";
import { personBlockedTaskDuringRun } from "./person-block.fork.js";

const RETURNED_TEXT = "The saved conversation could not be opened. Your message is saved, and it is answered next.";
const STOPPED_BY_OTHER_TEXT = "Somebody else stopped the last start. Your message is saved, and it is answered next.";

/** When a waiting message was said: what counts against a Stop, not when its request was saved. The newest of several. */
const saidAt = sql<string>`coalesce((select max(said.created_at) from issue_comments said where said.company_id = ${agentWakeupRequests.companyId}
  and (said.id::text = ${agentWakeupRequests.payload}->>'commentId' or ${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}' ? said.id::text)), ${agentWakeupRequests.requestedAt})`;

/**
 * Messages that waited for that start are still saved, and were in no turn: whatever became of it, they are answered: in the saved
 * conversation when that start left it as it was (returnedMessageKeepsConversation), else in a new one, or, when somebody else only stopped it,
 * wherever ordinary admission sends them.
 * What it carried itself is not saved: the message of the run that crashed first, and a Retry it was to answer. As long as the model cannot
 * have read them they come back to the queue, once, and go the same way, so nobody has to write or press again. A person's Stop holds back
 * their own words, and nobody else's. Called when the task is released, before anything new is let in.
 */
/** Loaded when it is asked: that file reads much of the server. */
const stoppersWordsAmong = async (...asked: Parameters<typeof import("../saved-receipt-authority.js").stoppersWordsAmong>) =>
  (await import("../saved-receipt-authority.js")).stoppersWordsAmong(...asked);

export async function returnInputOfFallenCrashStart(db: Db, scope: { id: string; companyId: string }): Promise<void> {
  const { companyId } = scope;
  const [start] = await db.select({ status: heartbeatRuns.status, sourceId: heartbeatRuns.retryOfRunId,
    issueId: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'issueId'`, actionId: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'recoveryActionId'`,
    keptAfter: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'crashStartKept'` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, scope.id)));
  // A message that had come back and went on in the saved conversation comes back once more, for a new one.
  const keptAfter = start?.keptAfter && isUuidLike(start.keptAfter) ? start.keptAfter : null;
  if (!start?.issueId || !keptAfter && (!start.sourceId || !start.actionId) || !["failed", "timed_out", "interrupted", "cancelled"].includes(start.status)) return;
  const issueId = start.issueId, sourceId = keptAfter ?? start.sourceId!, actionId = start.actionId ?? "";
  await db.transaction(async tx => {
    // The task before its runs, as everywhere.
    const [issue] = await tx.select({ ...decidedTaskFields, assigneeAgentId: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("no key update");
    const [run] = await tx.select({ agentId: heartbeatRuns.agentId, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, startedAt: heartbeatRuns.startedAt, createdAt: heartbeatRuns.createdAt, context: heartbeatRuns.contextSnapshot,
      returned: sql<boolean>`coalesce(${heartbeatRuns.resultJson}->'crashInputReturned' = 'true'::jsonb, false)`,
      resultJson: personStopRecords,
      dispatched: sql<boolean>`coalesce(${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb, false)` }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, scope.id))).for("update");
    const held = (by: string | null, at: Date) => ownStopHolds({ id: scope.id, resultJson: run!.resultJson }, by, at);
    if (!issue || !run || run.returned || run.status === "cancelled" && await stoppedAt({ id: scope.id, resultJson: run.resultJson }) === null || issue.assigneeAgentId !== run.agentId || ["done", "cancelled"].includes(issue.status)) return;
    const [own] = keptAfter ? [{ id: keptAfter }] : await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId), sql`${issueRecoveryActions.id}::text = ${actionId}`,
      eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), sql`${issueRecoveryActions.evidence}->>'continuationRunId' = ${scope.id}`,
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,session}' = 'kept'`)).limit(1);
    // Only the way to the conversation broke, for example because its sandbox did not show it whole: the server starts again by itself, in the
    // saved conversation, and takes this start's input along. What waits goes with that start.
    if (run.errorCode === "native_session_interrupted") return;
    // A turn that the provider took has the messages; what it did with them is the task's to say, and what still waits follows it as any other.
    const [accepted] = own ? await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
      eq(heartbeatRunEvents.runId, scope.id), or(inArray(heartbeatRunEvents.eventType, [...PROVIDER_TURN_ACCEPTED_EVENT_TYPES]), sql`${heartbeatRunEvents.eventType} like 'tool.%'`))).limit(1) : [];
    if (!own || accepted) return;

    const now = new Date();
    const executionWait = { reason: CRASH_START_WAIT, message: RETURNED_TEXT, expediteAt: now.getTime() };
    const { going, saved } = await waitingMessagesFollow(tx, { ...scope, issueId, agentId: run.agentId, resultJson: run.resultJson },
      run.status === "cancelled" ? { ...executionWait, message: STOPPED_BY_OTHER_TEXT } : executionWait, now);
    if (going) await notifyDeferredWakesForIssue(tx, { companyId, issueId });
    // Once the first turn is committed to go out, the model may have read what that start carried, also when no event of it was ever written:
    // then that is not sent a second time, and the task stands at the board with its Retry.
    if (run.dispatched) return;
    const owed: UnreadMessage[] = [];
    for (const comment of await unreadMessagesOf(tx, { companyId, issueId, agentId: run.agentId, context: run.context }, saved))
      if (!await held(comment.author, comment.createdAt)) owed.push(comment);
    // Neither run gave these messages to the model, so naming them proves no delivery (queued-comment-delivery.ts).
    await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"crashInputReturned":true}'::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, [scope.id, sourceId])));
    const answers: Wake[] = [];
    for (const answer of await unreadAnswersOf(tx, { ...scope, issueId, agentId: run.agentId }, [scope.id, sourceId])) if (!await held(answer.requestedByActorId, answer.requestedAt)) answers.push(answer);
    const back = await queueAgain(tx, { ...scope, issueId, agentId: run.agentId }, owed, answers, { crashStartReturned: scope.id, executionWait }, now);
    // Another agent's message that this start took in waits again as it did before.
    await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, finishedAt: null, updatedAt: now }).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.status, "coalesced"),
      eq(agentWakeupRequests.runId, scope.id), ne(agentWakeupRequests.requestedByActorType, "user"),
      sql`jsonb_array_length(coalesce(${agentWakeupRequests.payload}#>'{_paperclipWakeContext,wakeCommentIds}', '[]'::jsonb)) > 0`));
    const retries = await tx.select({ id: agentWakeupRequests.id, person: agentWakeupRequests.requestedByActorId, at: agentWakeupRequests.requestedAt }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.status, "coalesced"),
      eq(agentWakeupRequests.runId, scope.id), eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`${agentWakeupRequests.payload}->>'coalescedIntoFreshContinuationRun' = ${scope.id}`)).orderBy(asc(agentWakeupRequests.requestedAt)).limit(1);
    // One Retry is enough, and none is needed beside a message. A person whose own Retry fell sees that, and decides.
    const [retry] = back || run.context?.leavesWaitingMessages !== true ? [] : retries;
    if (retry && !await held(retry.person, retry.at) && !await personDecidedSince(tx, issue, run, retry.at)) await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, finishedAt: null, updatedAt: now,
      // It asks for what comes after this fall, as a new press would.
      requestedAt: now,
      payload: sql`jsonb_set(${agentWakeupRequests.payload} - 'coalescedIntoFreshContinuationRun', '{taskRetry,sourceRunId}', to_jsonb(${scope.id}::text))
        || ${JSON.stringify({ executionWait, crashStartReturned: scope.id })}::jsonb` }).where(eq(agentWakeupRequests.id, retry.id));
    if (back || retry) await notifyDeferredWakesForIssue(tx, { companyId, issueId });
  });
}

/**
 * A run that a message from a connected chat started, and that fell while the saved conversation opened. The server makes no start of its own on
 * such a task: only the chat's own request says who asks, and where the answer goes. So that request itself waits again, as it was. The chat's own
 * service looks at its rights once more and starts it (chat-channels/inbound/wakeups.ts). After the first fall it goes on in the saved
 * conversation, after the second in a new one, and with it goes what others wrote on the page meanwhile. A new conversation that falls
 * as well gives nothing back: then a person has to look.
 */
export async function returnChatInputOfFallenStart(db: Db, scope: { id: string; companyId: string }): Promise<void> {
  const { companyId } = scope;
  await db.transaction(async tx => {
    const [named] = await tx.select({ issueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, scope.id)));
    if (!named?.issueId) return;
    const issueId = named.issueId;
    const [issue] = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("no key update");
    const [run] = await tx.select({ agentId: heartbeatRuns.agentId, sessionId: heartbeatRuns.nativeSessionId, context: heartbeatRuns.contextSnapshot, resultJson: personStopRecords,
      dispatched: sql<boolean>`coalesce(${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb, false)` })
      .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, scope.id))).for("update");
    if (!issue || !run?.sessionId || run.dispatched || run.context?.forceFreshSession === true || issue.assigneeAgentId !== run.agentId || ["done", "cancelled"].includes(issue.status)) return;
    const requests = await chatRequestsOf(tx, { ...scope, agentId: run.agentId });
    if (!requests.length || !await runFellOpeningConversation(tx, { companyId, runId: scope.id })) return;
    const now = new Date(), again = await fellBefore(tx, { ...scope, issueId, agentId: run.agentId, sessionId: run.sessionId });
    const executionWait = { reason: CRASH_START_WAIT, message: RETURNED_TEXT, expediteAt: now.getTime() };
    let back = false;
    for (const request of requests) {
      if (await ownStopHolds({ id: scope.id, resultJson: run.resultJson }, request.person, request.at)) continue;
      await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, finishedAt: null, error: null, updatedAt: now,
        payload: { ...request.payload, crashStartReturned: scope.id, crashStartAnew: again, ...(again ? { executionWait } : {}) } }).where(eq(agentWakeupRequests.id, request.id));
      back = true;
    }
    if (!back) return;
    // That run gave them to nobody, so naming them proves no delivery (queued-comment-delivery.ts).
    await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"crashInputReturned":true}'::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, scope.id)));
    if (again) await waitingMessagesFollow(tx, { ...scope, issueId, agentId: run.agentId, resultJson: run.resultJson }, executionWait, now);
    await notifyDeferredWakesForIssue(tx, { companyId, issueId });
  });
}

/** The requests of connected chats that this run took in. Their messages never wait as messages of the page: that answer would stay on the page. */
async function chatRequestsOf(tx: Pick<Db, "select">, run: { id: string; companyId: string; agentId: string }) {
  return tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload, person: agentWakeupRequests.requestedByActorId, at: agentWakeupRequests.requestedAt })
    .from(agentWakeupRequests).innerJoin(chatActions, and(eq(chatActions.companyId, run.companyId), eq(chatActions.id, agentWakeupRequests.id), eq(chatActions.kind, "inbound_wakeup"),
      eq(chatActions.status, "processed"))).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
      eq(agentWakeupRequests.runId, run.id))).orderBy(asc(agentWakeupRequests.id));
}

/** What persons wrote on the page or answered, and what waits behind this start, goes its way now. `saved`: all messages that wait. */
async function waitingMessagesFollow(tx: Tx, run: { id: string; companyId: string; issueId: string; agentId: string; resultJson: Record<string, unknown> },
  executionWait: Record<string, unknown>, now: Date): Promise<{ going: boolean; saved: Set<string> }> {
  const { companyId, issueId } = run;
  // Not an answer that an earlier Stop of its author holds: it waits for that person's next message.
  const waiting = await tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload, person: agentWakeupRequests.requestedByActorId,
    type: agentWakeupRequests.requestedByActorType, key: agentWakeupRequests.idempotencyKey, at: saidAt }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId), notStopHeldAnswer,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  const saved = new Set(waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
  let going = false;
  for (const wake of waiting) {
    // Once: a message that is kept for another reason after this is not woken again and again.
    if (wake.type !== "user" || wake.key?.startsWith("chat-inbound:") || !queuedCommentIdsFromWakePayload(wake.payload).length && wake.payload?.mutation !== "interaction"
      || wake.payload?.crashStartReturned === run.id || await ownStopHolds(run, wake.person, new Date(wake.at))
      || await stoppersWordsAmong(tx as unknown as Db, run, issueId, wake.person, queuedCommentIdsFromWakePayload(wake.payload))) continue;
    // A later message can be promoted directly on release, without passing through fresh-issue-run.
    // Keep the history boundary on the waiting message itself for either road.
    await tx.update(agentWakeupRequests).set({ updatedAt: now, payload: { ...wake.payload, crashStartReturned: run.id,
      _paperclipWakeContext: { ...(wake.payload?._paperclipWakeContext as Record<string, unknown> | undefined), leavesWaitingMessages: true },
      executionWait } }).where(eq(agentWakeupRequests.id, wake.id));
    going = true;
  }
  return { going, saved };
}

/** Where a chat request that came back goes on: in the saved conversation once more ("kept"), in a new one ("anew"), or nowhere for now ("waits"), when
 * a person set the task aside since or stopped it. Null when it never came back, or when another run has taken the task further since: then it goes
 * on wherever that run left the task. */
export async function returnedChatConversation(db: Db, scope: { companyId: string; issueId: string; agentId: string; requestId: string }): Promise<{ after: string; conversation: "kept" | "anew" | "waits" } | null> {
  const { companyId, issueId, agentId } = scope;
  const [request] = await db.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload, requestedByActorId: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, scope.requestId)));
  const after = request?.payload?.crashStartReturned;
  if (typeof after !== "string") return null;
  const [latest] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
    eq(heartbeatRuns.nativeIssueId, issueId), isNotNull(heartbeatRuns.startedAt))).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (latest?.id !== after) return null;
  if (!await returnedMessageMayStart(db, { id: after, companyId }, issueId, request!)) return { after, conversation: "waits" };
  if (request!.payload!.crashStartAnew === true) return { after, conversation: "anew" };
  const { retrySessionDecision } = await import("./retry-keeps-session.js");
  const keeps = await retrySessionDecision(db, { companyId, issueId, agentId, adapterType: "paperclip_runner", sourceRunId: after, ownChatRequest: true });
  return { after, conversation: keeps === false ? "anew" : "kept" };
}

/** Whether the start before this one fell in the same way, in the same conversation. */
async function fellBefore(tx: Pick<Db, "select">, run: { id: string; companyId: string; issueId: string; agentId: string; sessionId: string }): Promise<boolean> {
  const [before] = await tx.select({ id: heartbeatRuns.id, sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.nativeIssueId, run.issueId), isNotNull(heartbeatRuns.nativeSessionId),
    sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) < (select fallen.created_at, fallen.id from heartbeat_runs fallen where fallen.company_id = ${run.companyId} and fallen.id = ${run.id})`))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  return before?.sessionId === run.sessionId && await runFellOpeningConversation(tx, { companyId: run.companyId, runId: before.id });
}

type Tx = Pick<Db, "select" | "insert" | "update">;
type Wake = typeof agentWakeupRequests.$inferSelect;
type UnreadMessage = { id: string; author: string | null; createdAt: Date };

/** What persons wrote and this run carried, as long as nobody has given it to the model and it does not wait already. */
async function unreadMessagesOf(tx: Tx, run: { companyId: string; issueId: string; agentId: string; context: Record<string, unknown> | null }, waiting: Set<string>): Promise<UnreadMessage[]> {
  const { companyId, issueId } = run;
  const named = [...new Set([...queuedCommentIdsFromRunContext(run.context), run.context?.wakeCommentId])]
    .filter((id): id is string => typeof id === "string" && isUuidLike(id) && !waiting.has(id));
  if (!named.length) return [];
  const delivered = await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId: run.agentId, commentIds: named });
  return (await tx.select({ id: issueComments.id, author: issueComments.authorUserId, createdAt: issueComments.createdAt })
    .from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, named),
      eq(issueComments.authorType, "user"), sql`nullif(trim(${issueComments.authorUserId}), '') is not null`,
      isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt)))
    .orderBy(asc(issueComments.createdAt), asc(issueComments.id))).filter(comment => !delivered.has(comment.id));
}

/** The answers to cards that these runs carried, as long as no run has taken them in and none waits already. Such an answer is no message: the
 * request that started the run is all there is of it. */
async function unreadAnswersOf(tx: Tx, scope: { companyId: string; issueId: string; agentId: string }, runIds: string[]): Promise<Wake[]> {
  const { readQueuedInteractionResponse } = await import("../queued-interaction-response.js");
  const wakes = await tx.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, scope.companyId), eq(agentWakeupRequests.agentId, scope.agentId),
    eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`, sql`${agentWakeupRequests.payload}->>'mutation' = 'interaction'`,
    or(inArray(agentWakeupRequests.runId, runIds), eq(agentWakeupRequests.status, "deferred_issue_execution")))).orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
  const known = new Set(wakes.filter(wake => wake.status === "deferred_issue_execution").map(wake => wake.payload?.interactionId)), answers: Wake[] = [];
  for (const wake of wakes) {
    if (known.has(wake.payload?.interactionId) || wake.idempotencyKey?.startsWith("chat-inbound:") || queuedCommentIdsFromWakePayload(wake.payload).length) continue;
    known.add(wake.payload?.interactionId);
    // Another server can have taken a run over whose turn had begun, and fallen as it opened the conversation again. That turn has the answer.
    if (wake.runId && await providerWorkedFor(tx, { companyId: scope.companyId, runId: wake.runId })) continue;
    if ((await readQueuedInteractionResponse(tx as unknown as Db, scope.companyId, scope.issueId, wake.payload))?.comment.authorUserId === wake.requestedByActorId) answers.push(wake);
  }
  return answers;
}

/** Saves these messages again: a request for each author, so that nobody's words go in another person's name. And each answer to a card, as it was
 * given. Whether there was any. */
async function queueAgain(tx: Tx, run: { id: string; companyId: string; issueId: string; agentId: string }, messages: UnreadMessage[], answers: Wake[],
  marks: Record<string, unknown>, now: Date): Promise<boolean> {
  const { companyId, issueId } = run, authors = [...new Set(messages.map(comment => comment.author!))];
  for (const author of authors) {
    const own = messages.filter(comment => comment.author === author), ids = own.map(comment => comment.id);
    // Like an existing waiting message above, a new receipt can go straight from release into its own turn.
    const context = withQueuedCommentIdsInRunContext({ issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", leavesWaitingMessages: true }, ids);
    await tx.insert(agentWakeupRequests).values({ companyId, agentId: run.agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: author,
      requestedAt: own[0]!.createdAt, updatedAt: now, idempotencyKey: `crash-start-returned:${run.id}:${ids[0]}`,
      payload: withQueuedCommentIdsInWakePayload({ issueId, commentId: ids.at(-1), mutation: "comment", ...marks, _paperclipWakeContext: context }, ids) });
  }
  for (const { source, triggerDetail, reason, requestedByActorType, requestedByActorId, requestedAt, payload } of answers) {
    // Without what the start that fell was told about its conversation.
    const { _paperclipWakeContext: before, executionWait: _wait, crashStartReturned: _returned, interactionOrigin, mutation, ...card } = payload ?? {};
    await tx.insert(agentWakeupRequests).values({ companyId, agentId: run.agentId, source, triggerDetail, reason, status: "deferred_issue_execution", requestedByActorType, requestedByActorId,
      requestedAt, updatedAt: now, idempotencyKey: `crash-start-returned:${run.id}:${String(card.interactionId)}`, payload: { ...card, mutation, ...(interactionOrigin ? { interactionOrigin } : {}), ...marks,
        _paperclipWakeContext: { ...card, taskId: issueId, source: (before as { source?: unknown } | undefined)?.source ?? "issue.interaction", wakeReason: "issue_commented", leavesWaitingMessages: true } } });
  }
  return authors.length + answers.length > 0;
}

/** A person stopped the start that the server still owed after this fall. That holds back their own words, and nobody else's: what the fallen
 * run carried for other persons was never read, and no start is left that brings it. It waits again, as a message does that was written after
 * the fall, and goes the same way. The caller holds the task and has ended the start. */
export async function returnOthersInputOfStoppedFall(db: Db, scope: { id: string; companyId: string; issueId: string }, holdId: string, stopper: string | null, now: Date): Promise<void> {
  const { companyId, issueId } = scope;
  const [run] = await db.select({ agentId: heartbeatRuns.agentId, context: heartbeatRuns.contextSnapshot, resultJson: personStopRecords,
    settled: sql<boolean>`coalesce(${heartbeatRuns.resultJson}->'crashInputReturned' = 'true'::jsonb or ${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb, false)` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, scope.id))).for("update");
  if (!run || run.settled || !await runFellOpeningConversation(db, { companyId, runId: scope.id })) return;
  // The task has another agent now: that one reads the messages in the task, and nothing goes back to this one.
  const [task] = await db.select({ agentId: issues.assigneeAgentId }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (task?.agentId !== run.agentId) return;
  const waiting = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
    eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  const owed: UnreadMessage[] = [], chats = await chatRequestsOf(db, { ...scope, agentId: run.agentId });
  for (const comment of await unreadMessagesOf(db, { ...scope, agentId: run.agentId, context: run.context }, new Set([...waiting, ...chats].flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)))))
    if (comment.author !== stopper && !await ownStopHolds({ id: scope.id, resultJson: run.resultJson }, comment.author, comment.createdAt)) owed.push(comment);
  const answers: Wake[] = [];
  for (const answer of await unreadAnswersOf(db, { ...scope, agentId: run.agentId }, [scope.id]))
    if (answer.requestedByActorId !== stopper && !await ownStopHolds({ id: scope.id, resultJson: run.resultJson }, answer.requestedByActorId, answer.requestedAt)) answers.push(answer);
  if (!owed.length && !answers.length) return;
  // That run gave them to nobody, so naming them proves no delivery (queued-comment-delivery.ts).
  await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"crashInputReturned":true}'::jsonb` })
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, scope.id)));
  await queueAgain(db, { ...scope, agentId: run.agentId }, owed, answers, { executionWait: { reason: CRASH_START_WAIT, message: STOPPED_BY_OTHER_TEXT, recoveryActionId: holdId, expediteAt: now.getTime() } }, now);
  await notifyDeferredWakesForIssue(db, { companyId, issueId });
}

/** Whether this request came back in that way and has had no turn since. Only it names the hold beside this reason. */
export function waitsAfterStoppedStart(wake: Pick<Wake, "payload">): boolean {
  const wait = wake.payload?.executionWait as { reason?: unknown; recoveryActionId?: unknown } | undefined;
  return wait?.reason === CRASH_START_WAIT && typeof wait.recoveryActionId === "string";
}

const decidedTaskFields = { id: issues.id, companyId: issues.companyId, status: issues.status, blockedTransitionAt: issues.blockedTransitionAt };
/** Whether a message starts now that waited for a start which a person's Stop then ended, also one that came back with that Stop. The Stop is the
 * word of the person who pressed it: it does not start again what a person had set aside before, and gives nothing back to an agent that does not
 * have the task any more. The message stays saved, and starts when the task goes on. `runId` is the run whose start was owed. */
export async function mayStartAfterStoppedStart(db: Pick<Db, "select">, scope: { companyId: string; issueId: string; runId: unknown }, wake: { id: string }): Promise<boolean> {
  const { companyId, issueId, runId } = scope;
  if (typeof runId !== "string" || !isUuidLike(runId)) return true;
  const [found] = await db.select({ task: decidedTaskFields, assignee: issues.assigneeAgentId, agentId: heartbeatRuns.agentId, run: { startedAt: heartbeatRuns.startedAt, createdAt: heartbeatRuns.createdAt } })
    .from(issues).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (!found) return true;
  const [said] = await db.select({ at: saidAt }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id));
  // A closed task is not opened again from here either. When the answer to another message closed it, the end of that turn goes on with the next one.
  return found.assignee === found.agentId && !["done", "cancelled"].includes(found.task.status) && !await personDecidedSince(db, found.task, found.run, said ? new Date(said.at) : new Date(0));
}

/** Whether a person set the task aside while that start opened, after `at`. What was said before that does not start by itself. */
async function personDecidedSince(db: Pick<Db, "select">, task: Parameters<typeof personBlockedTaskDuringRun>[1], run: Parameters<typeof personBlockedTaskDuringRun>[2], at: Date): Promise<boolean> {
  return task.status === "backlog" || !(task.blockedTransitionAt && at > task.blockedTransitionAt) && await personBlockedTaskDuringRun(db, task, run);
}

/** Whether this request is a person's answer to a card that waited for the server's own start, and that start fell or was stopped. An answer has no
 * message of its own: the card itself says who gave it, and that no run has it yet. */
export async function answerCameBack(db: Db, issueId: string, wake: Pick<typeof agentWakeupRequests.$inferSelect, "companyId" | "runId" | "requestedByActorType" | "requestedByActorId" | "payload">): Promise<boolean> {
  const wait = wake.payload?.executionWait as { reason?: unknown } | undefined;
  if (wake.runId || wake.requestedByActorType !== "user" || !wake.requestedByActorId || wake.payload?.mutation !== "interaction" || wake.payload.queuedCommentInterrupt
    || queuedCommentIdsFromWakePayload(wake.payload).length || typeof wake.payload.crashStartReturned !== "string" && wait?.reason !== CRASH_START_WAIT) return false;
  const answer = await (await import("../queued-interaction-response.js")).readQueuedInteractionResponse(db, wake.companyId, issueId, wake.payload);
  return answer?.comment.authorUserId === wake.requestedByActorId;
}

/** The fallen start blocked the task. A message starts on a blocked task, an answer to a card does not: so this ends that block, and only that one,
 * for the run that brings the answer. `task` is as it was before that run was admitted. The run's context when the block was ended. */
export async function liftBlockForReturnedAnswer(db: Db, task: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status">,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "wakeupRequestId" | "contextSnapshot">): Promise<Record<string, unknown> | null> {
  const fallenId = run.contextSnapshot?.previousRunId;
  if (task.status !== "blocked" || !run.wakeupRequestId || typeof fallenId !== "string" || !isUuidLike(fallenId)) return null;
  const now = async () => (await db.select().from(issues).where(and(eq(issues.companyId, task.companyId), eq(issues.id, task.id))))[0]!;
  const [held] = await db.select({ action: issueRecoveryActions, source: { id: heartbeatRuns.id, finishedAt: heartbeatRuns.finishedAt } }).from(issueRecoveryActions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.id, fallenId))).where(and(eq(issueRecoveryActions.companyId, task.companyId),
      eq(issueRecoveryActions.sourceIssueId, task.id), eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), sql`${issueRecoveryActions.evidence}->>'runId' = ${fallenId}`)).limit(1);
  if (held) await (await import("../interruption-block-release.js")).liftInterruptionBlock(db, await now(), [held.action], [held.source], run.id);
  const { status, statusVersion, lastStatusDecisionId } = await now();
  if (status !== "todo") return null;
  const saved: SavedDecision = { wakeId: run.wakeupRequestId, sourceRunId: fallenId, kind: "answer", status, statusVersion, lastStatusDecisionId, liftedForAnswer: true,
    wait: { reason: "execution_recovery", ...(held ? { recoveryActionId: held.action.id } : {}), message: "The task changed before the turn could start. Your answer is saved." } };
  const [bound] = await db.update(heartbeatRuns).set({ contextSnapshot: sql`jsonb_set(${heartbeatRuns.contextSnapshot}, '{savedPersonDecision}', ${JSON.stringify(saved)}::jsonb)` })
    .where(and(eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.status, "queued"))).returning({ context: heartbeatRuns.contextSnapshot });
  return bound?.context ?? null;
}

/** Whether a message that came back in this way starts now. Its run's hold is with the board then, which is no reason to keep it: it goes on
 * in a new conversation. Its author's Stop, a person's "blocked" or Backlog, the end of the task and another agent are. The server's own "blocked", when
 * it could not save files, names its automatic recovery. */
export async function returnedMessageMayStart(db: Db, run: { id: string; companyId: string }, issueId: string,
  wake: { id: string; payload: unknown; requestedByActorId: string | null }): Promise<boolean> {
  if ((wake.payload as { crashStartReturned?: unknown } | null)?.crashStartReturned !== run.id) return false;
  const [open] = await db.select({ resultJson: personStopRecords, task: decidedTaskFields, run: { startedAt: heartbeatRuns.startedAt, createdAt: heartbeatRuns.createdAt } }).from(issues).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issues.companyId),
    eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.agentId, issues.assigneeAgentId))).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId),
    notInArray(issues.status, ["done", "cancelled"]),
    sql`not exists (select 1 from issue_recovery_actions decided where decided.company_id = ${run.companyId} and decided.source_issue_id = ${issueId}
      and decided.status = 'resolved' and decided.outcome = 'blocked' and decided.evidence->'automaticRecovery' is null
      and decided.resolved_at >= ${heartbeatRuns.createdAt})`)).limit(1);
  const [said] = open ? await db.select({ at: saidAt }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake.id)) : [];
  const at = said ? new Date(said.at) : new Date(0);
  return !!open && !await personDecidedSince(db, open.task, open.run, at) && !await ownStopHolds({ id: run.id, resultJson: open.resultJson }, wake.requestedByActorId, at)
    && !await stoppersWordsAmong(db, run, issueId, wake.requestedByActorId, queuedCommentIdsFromWakePayload(wake.payload as Record<string, unknown>));
}

/** Whether a message that came back after this fallen start goes on in the saved conversation: it is from the person that start acted for, the
 * start fell while the conversation opened, no turn, event or result of it exists, and a Retry would keep that conversation too. Once: when
 * the start that the message then gets falls as well, a new conversation answers it. */
export async function returnedMessageKeepsConversation(db: Db, run: { id: string; companyId: string; agentId: string }, issueId: string,
  from: { personId: string | null | undefined; byPerson: boolean; commentId: string | null }): Promise<boolean> {
  const [fallen] = await db.select({ kept: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'crashStartKept'` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.agentId, run.agentId)));
  if (!fallen || fallen.kept !== null || !await waitedRunActedForWriter(db, { companyId: run.companyId, runId: run.id, ...from })
    || !await runFellOpeningConversation(db, { companyId: run.companyId, runId: run.id })) return false;
  // Loaded when it is asked: this file is read early, and that one reads much of the server.
  const { retryKeepsSession } = await import("./retry-keeps-session.js");
  return retryKeepsSession(db, { companyId: run.companyId, issueId, agentId: run.agentId, adapterType: "paperclip_runner", sourceRunId: run.id });
}

/** A start can fall by itself in the very moment in which a person stops it. The run then says that it fell, and after a Stop the server starts
 * nothing by itself. The next message of the person whom that start acted for goes on in the saved conversation, with the same proofs and as
 * often as one that came back: once. */
export async function messageAfterStoppedFallKeepsConversation(db: Db, run: { id: string; companyId: string; agentId: string }, issueId: string,
  from: Parameters<typeof returnedMessageKeepsConversation>[3]): Promise<boolean> {
  const [stopped] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id),
    eq(heartbeatRuns.status, "failed"), sql`${heartbeatRuns.resultJson}->'personStop' is not null`));
  return stopped !== undefined && returnedMessageKeepsConversation(db, run, issueId, from);
}

/** The message or Retry that came back has been answered in a new conversation, by a run that ended well. The fallen start's hold asks a person for
 * nothing then, but nothing else ends it: the task goes on in that newer run. What that start carried itself and may have shown to the model
 * is still the person's to decide: then the hold stays. So does a hold of the same run with another cause, such as files that are not saved. */
export async function settleAnsweredCrashStarts(db: Db, now: Date): Promise<void> {
  // The provider fell again, or the saved conversation could not be resumed.
  const causes = [NATIVE_PROVIDER_CRASH_HOLD_CAUSE, NATIVE_CHECKPOINT_RESUME_REFUSED];
  const open = and(eq(issueRecoveryActions.status, "active"), eq(issueRecoveryActions.kind, "active_run_watchdog"),
    eq(issueRecoveryActions.ownerType, "board"), inArray(issueRecoveryActions.cause, causes));
  // In steps, from the few open holds on: as one statement the database can choose to read every run once for each hold.
  const holds = await db.select({ id: issueRecoveryActions.id, companyId: issueRecoveryActions.companyId, issueId: issueRecoveryActions.sourceIssueId,
    agentId: issueRecoveryActions.returnOwnerAgentId, runId: sql<string>`${issueRecoveryActions.evidence}->>'runId'` }).from(issueRecoveryActions).where(open);
  const runIds = holds.map(hold => hold.runId).filter(isUuidLike);
  const fallen = new Set(runIds.length ? (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(inArray(heartbeatRuns.id, runIds),
    sql`(${heartbeatRuns.resultJson}->'crashInputReturned' = 'true'::jsonb or ${heartbeatRuns.contextSnapshot}->>'wakeCommentId' is null
      and jsonb_array_length(coalesce(${heartbeatRuns.contextSnapshot}->'wakeCommentIds', '[]'::jsonb)) = 0)`))).map(run => run.id) : []);
  const answerable = holds.filter(hold => hold.agentId && fallen.has(hold.runId));
  if (!answerable.length) return;
  const returnedOf = sql<string>`${agentWakeupRequests.payload}->>'crashStartReturned'`, taskOf = sql<string>`${agentWakeupRequests.payload}->>'issueId'`;
  const back = await db.select({ companyId: agentWakeupRequests.companyId, agentId: agentWakeupRequests.agentId, issueId: taskOf, returnedOf, runId: agentWakeupRequests.runId })
    .from(agentWakeupRequests).where(and(inArray(agentWakeupRequests.companyId, [...new Set(answerable.map(hold => hold.companyId))]),
      inArray(taskOf, answerable.map(hold => hold.issueId)), inArray(returnedOf, answerable.map(hold => hold.runId)), isNotNull(agentWakeupRequests.runId)));
  const answers = new Map(back.length ? (await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId }).from(heartbeatRuns)
    .where(and(inArray(heartbeatRuns.id, back.map(wake => wake.runId!)), eq(heartbeatRuns.status, "succeeded")))).map(run => [run.id, run.companyId]) : []);
  const answered = answerable.filter(hold => back.some(wake => wake.companyId === hold.companyId && wake.agentId === hold.agentId && wake.issueId === hold.issueId
    && wake.returnedOf === hold.runId && answers.get(wake.runId!) === hold.companyId));
  if (answered.length) await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: now, updatedAt: now,
    resolutionNote: "The message was answered in a new conversation." }).where(and(open, inArray(issueRecoveryActions.id, answered.map(hold => hold.id))));
}
