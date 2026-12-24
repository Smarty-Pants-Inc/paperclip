// Fork: the server went on in a saved conversation after a crash, and that start fell too, before its turn began.
import { and, asc, eq, inArray, isNotNull, isNull, ne, notInArray, or, sql } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { CRASH_START_WAIT, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext,
  withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { notifyDeferredWakesForIssue } from "../deferred-execution-notifications.js";
import { waitedRunActedForWriter } from "../native-local-process-stop.js";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";
import { PROVIDER_TURN_ACCEPTED_EVENT_TYPES } from "./provider-attempt-outcome.js";
import { ownStopHolds, personStopRecords, stoppedAt } from "./crash-start-stop.fork.js";
import { runFellOpeningConversation } from "./fallen-start.fork.js";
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
    const waiting = await tx.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload, person: agentWakeupRequests.requestedByActorId,
      type: agentWakeupRequests.requestedByActorType, key: agentWakeupRequests.idempotencyKey, at: saidAt }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, run.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
    const saved = new Set(waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
    let going = false;
    for (const wake of waiting) {
      // Once: a message that is kept for another reason after this is not woken again and again.
      if (wake.type !== "user" || wake.key?.startsWith("chat-inbound:") || !queuedCommentIdsFromWakePayload(wake.payload).length
        || wake.payload?.crashStartReturned === scope.id || await held(wake.person, new Date(wake.at))
        || await stoppersWordsAmong(tx as unknown as Db, scope, issueId, wake.person, queuedCommentIdsFromWakePayload(wake.payload))) continue;
      await tx.update(agentWakeupRequests).set({ updatedAt: now, payload: { ...wake.payload, crashStartReturned: scope.id,
        executionWait: run.status === "cancelled" ? { ...executionWait, message: STOPPED_BY_OTHER_TEXT } : executionWait } }).where(eq(agentWakeupRequests.id, wake.id));
      going = true;
    }
    if (going) await notifyDeferredWakesForIssue(tx, { companyId, issueId });
    // Once the first turn is committed to go out, the model may have read what that start carried, also when no event of it was ever written:
    // then that is not sent a second time, and the task stands at the board with its Retry.
    if (run.dispatched) return;
    const named = [...new Set([...queuedCommentIdsFromRunContext(run.context), run.context?.wakeCommentId])]
      .filter((id): id is string => typeof id === "string" && isUuidLike(id) && !saved.has(id));
    const delivered = await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId: run.agentId, commentIds: named });
    const comments = named.length ? await tx.select({ id: issueComments.id, author: issueComments.authorUserId, createdAt: issueComments.createdAt })
      .from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, named),
        eq(issueComments.authorType, "user"), sql`nullif(trim(${issueComments.authorUserId}), '') is not null`,
        isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt)))
      .orderBy(asc(issueComments.createdAt), asc(issueComments.id)) : [];
    const owed: typeof comments = [];
    for (const comment of comments) if (!delivered.has(comment.id) && !await held(comment.author, comment.createdAt)) owed.push(comment);
    // Neither run gave these messages to the model, so naming them proves no delivery (queued-comment-delivery.ts).
    await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"crashInputReturned":true}'::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, [scope.id, sourceId])));
    const authors = [...new Set(owed.map(comment => comment.author!))];
    for (const author of authors) {
      const own = owed.filter(comment => comment.author === author), ids = own.map(comment => comment.id);
      const context = withQueuedCommentIdsInRunContext({ issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented" }, ids);
      await tx.insert(agentWakeupRequests).values({ companyId, agentId: run.agentId, source: "automation", triggerDetail: "system",
        reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: author,
        requestedAt: own[0]!.createdAt, updatedAt: now, idempotencyKey: `crash-start-returned:${scope.id}:${ids[0]}`,
        payload: withQueuedCommentIdsInWakePayload({ issueId, commentId: ids.at(-1), mutation: "comment", crashStartReturned: scope.id, _paperclipWakeContext: context, executionWait }, ids) });
    }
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
    const [retry] = authors.length || run.context?.leavesWaitingMessages !== true ? [] : retries;
    if (retry && !await held(retry.person, retry.at) && !await personDecidedSince(tx, issue, run, retry.at)) await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, finishedAt: null, updatedAt: now,
      // It asks for what comes after this fall, as a new press would.
      requestedAt: now,
      payload: sql`jsonb_set(${agentWakeupRequests.payload} - 'coalescedIntoFreshContinuationRun', '{taskRetry,sourceRunId}', to_jsonb(${scope.id}::text))
        || ${JSON.stringify({ executionWait, crashStartReturned: scope.id })}::jsonb` }).where(eq(agentWakeupRequests.id, retry.id));
    if (authors.length || retry) await notifyDeferredWakesForIssue(tx, { companyId, issueId });
  });
}

const decidedTaskFields = { id: issues.id, companyId: issues.companyId, status: issues.status, blockedTransitionAt: issues.blockedTransitionAt };
/** Whether a person set the task aside while that start opened, after `at`. What was said before that does not start by itself. */
async function personDecidedSince(db: Pick<Db, "select">, task: Parameters<typeof personBlockedTaskDuringRun>[1], run: Parameters<typeof personBlockedTaskDuringRun>[2], at: Date): Promise<boolean> {
  return task.status === "backlog" || !(task.blockedTransitionAt && at > task.blockedTransitionAt) && await personBlockedTaskDuringRun(db, task, run);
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
