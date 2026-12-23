// Fork: the server went on in a saved conversation after a crash, and that start fell too, before its turn began.
import { and, asc, eq, inArray, isNull, ne, notInArray, sql } from "drizzle-orm";
import { isUuidLike } from "@paperclipai/shared";
import { agentWakeupRequests, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { CRASH_START_WAIT, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext,
  withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { notifyDeferredWakesForIssue } from "../deferred-execution-notifications.js";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";
import { personStopRecords, stoppedAt } from "./crash-start-stop.fork.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";

const RETURNED_TEXT = "The saved conversation could not be opened again. Your message is saved, and it is answered in a new conversation.";

/**
 * Messages that waited for that start are still saved. What it carried itself is not: the message of the run that crashed first, and a
 * Retry it was to answer. The model never read them, and the task stands at the board. They come back to the queue, once, and are answered
 * in a new conversation, so nobody has to write or press again. Called when the task is released, before anything new is let in.
 */
export async function returnInputOfFallenCrashStart(db: Db, scope: { id: string; companyId: string }): Promise<void> {
  const { companyId } = scope;
  const [start] = await db.select({ status: heartbeatRuns.status, sourceId: heartbeatRuns.retryOfRunId,
    issueId: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'issueId'`, actionId: sql<string | null>`${heartbeatRuns.contextSnapshot}->>'recoveryActionId'` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, scope.id)));
  if (!start?.sourceId || !start.issueId || !start.actionId || !["failed", "timed_out", "interrupted"].includes(start.status)) return;
  const { sourceId, issueId, actionId } = { ...start, sourceId: start.sourceId, issueId: start.issueId, actionId: start.actionId };
  await db.transaction(async tx => {
    // The task before its runs, as everywhere.
    const [issue] = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("no key update");
    const [run] = await tx.select({ agentId: heartbeatRuns.agentId, status: heartbeatRuns.status, context: heartbeatRuns.contextSnapshot,
      returned: sql<boolean>`coalesce(${heartbeatRuns.resultJson}->'crashInputReturned' = 'true'::jsonb, false)`,
      resultJson: personStopRecords,
      dispatched: sql<boolean>`coalesce(${heartbeatRuns.resultJson}->'firstTurnDispatchCommitted' = 'true'::jsonb, false)` }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, scope.id))).for("update");
    // Once the first turn is committed to go out, the model may have read it, also when no event of it was ever written: then nothing is
    // sent a second time, and the task stands at the board with its Retry. After a person's Stop their messages are back in the input box, and nobody else's start by themselves.
    if (!issue || !run || run.returned || run.dispatched || await stoppedAt({ id: scope.id, resultJson: run.resultJson }) !== null || issue.assigneeAgentId !== run.agentId || ["done", "cancelled"].includes(issue.status)) return;
    const [own] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      eq(issueRecoveryActions.sourceIssueId, issueId), sql`${issueRecoveryActions.id}::text = ${actionId}`,
      eq(issueRecoveryActions.cause, NATIVE_PROVIDER_CRASH_HOLD_CAUSE), sql`${issueRecoveryActions.evidence}->>'continuationRunId' = ${scope.id}`,
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,session}' = 'kept'`)).limit(1);
    // A turn that began has the messages; what it did with them is the task's to say.
    const [began] = own ? await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId),
      eq(heartbeatRunEvents.runId, scope.id), sql`(${heartbeatRunEvents.eventType} like 'turn.%' or ${heartbeatRunEvents.eventType} like 'tool.%')`)).limit(1) : [];
    if (!own || began) return;

    const waiting = await tx.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, run.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
    const saved = new Set(waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
    const named = [...new Set([...queuedCommentIdsFromRunContext(run.context), run.context?.wakeCommentId])]
      .filter((id): id is string => typeof id === "string" && isUuidLike(id) && !saved.has(id));
    const delivered = await deliveredQueuedCommentIds(tx, { companyId, issueId, agentId: run.agentId, commentIds: named });
    const comments = named.length ? await tx.select({ id: issueComments.id, author: issueComments.authorUserId, createdAt: issueComments.createdAt })
      .from(issueComments).where(and(eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, named),
        eq(issueComments.authorType, "user"), sql`nullif(trim(${issueComments.authorUserId}), '') is not null`,
        isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt)))
      .orderBy(asc(issueComments.createdAt), asc(issueComments.id)) : [];
    const owed = comments.filter(comment => !delivered.has(comment.id));
    // Neither run gave these messages to the model, so naming them proves no delivery (queued-comment-delivery.ts).
    await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"crashInputReturned":true}'::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, [scope.id, sourceId])));
    const now = new Date();
    const executionWait = { reason: CRASH_START_WAIT, message: RETURNED_TEXT, expediteAt: now.getTime() };
    const authors = [...new Set(owed.map(comment => comment.author!))];
    for (const author of authors) {
      const own = owed.filter(comment => comment.author === author), ids = own.map(comment => comment.id);
      const context = withQueuedCommentIdsInRunContext({ issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented",
        // The fallen start is named, so the page says that the conversation could not be continued, and not that somebody asked for a new one.
        forceFreshSession: true, previousRunId: scope.id }, ids);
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
    const retries = await tx.select({ id: agentWakeupRequests.id, person: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, run.agentId), eq(agentWakeupRequests.status, "coalesced"),
      eq(agentWakeupRequests.runId, scope.id), eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`${agentWakeupRequests.payload}->>'coalescedIntoFreshContinuationRun' = ${scope.id}`)).orderBy(asc(agentWakeupRequests.requestedAt)).limit(1);
    // One Retry is enough, and none is needed beside a message. A person whose own Retry fell sees that, and decides.
    const [retry] = authors.length || run.context?.leavesWaitingMessages !== true ? [] : retries;
    if (retry) await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null, finishedAt: null, updatedAt: now,
      // It asks for what comes after this fall, as a new press would.
      requestedAt: now,
      payload: sql`jsonb_set(${agentWakeupRequests.payload} - 'coalescedIntoFreshContinuationRun', '{taskRetry,sourceRunId}', to_jsonb(${scope.id}::text))
        || ${JSON.stringify({ executionWait })}::jsonb` }).where(eq(agentWakeupRequests.id, retry.id));
    if (authors.length || retry) await notifyDeferredWakesForIssue(tx, { companyId, issueId });
  });
}

/** Whether a message that came back in this way starts now. Its run's hold is with the board then, which is no reason to keep it: it goes on
 * in a new conversation. A person's Stop, a person's "blocked", the end of the task and another agent are. The server's own "blocked", when
 * it could not save files, names its automatic recovery. */
export async function returnedMessageMayStart(db: Db, run: { id: string; companyId: string }, issueId: string, payload: unknown): Promise<boolean> {
  if ((payload as { crashStartReturned?: unknown } | null)?.crashStartReturned !== run.id) return false;
  const [open] = await db.select({ resultJson: personStopRecords }).from(issues).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issues.companyId),
    eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.agentId, issues.assigneeAgentId))).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId),
    notInArray(issues.status, ["done", "cancelled"]),
    sql`not exists (select 1 from issue_recovery_actions decided where decided.company_id = ${run.companyId} and decided.source_issue_id = ${issueId}
      and decided.status = 'resolved' and decided.outcome = 'blocked' and decided.evidence->'automaticRecovery' is null
      and decided.resolved_at >= ${heartbeatRuns.createdAt})`)).limit(1);
  return !!open && await stoppedAt({ id: run.id, resultJson: open.resultJson }) === null;
}

/** The message that came back has been answered in a new conversation, by a run that ended well. The fallen start's hold asks a person for
 * nothing then, but nothing else ends it: the task goes on in that newer run. */
export async function settleAnsweredCrashStarts(db: Db, now: Date): Promise<void> {
  await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: now, updatedAt: now,
    resolutionNote: "The message was answered in a new conversation." }).where(and(eq(issueRecoveryActions.status, "active"),
    eq(issueRecoveryActions.kind, "active_run_watchdog"), eq(issueRecoveryActions.ownerType, "board"),
    sql`exists (select 1 from ${agentWakeupRequests} back join ${heartbeatRuns} answer on answer.id = back.run_id and answer.company_id = back.company_id
      where back.company_id = ${issueRecoveryActions.companyId} and back.agent_id = ${issueRecoveryActions.returnOwnerAgentId}
        and back.payload->>'issueId' = ${issueRecoveryActions.sourceIssueId}::text
        and back.payload->>'crashStartReturned' = ${issueRecoveryActions.evidence}->>'runId' and answer.status = 'succeeded')`));
}
