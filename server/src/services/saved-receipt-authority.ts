import { and, eq, gte, inArray, isNull, or, sql, type SQL, type SQLWrapper, ne } from "drizzle-orm";
import { latestPress, micros, stopPress } from "./person-stop-clock.js";
import { alias } from "drizzle-orm/pg-core";
import { agentWakeupRequests, heartbeatRuns, issueComments, issueRecoveryActions, issues, type Db, agents, statusDecisions } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInRunContext, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";
import { isUuidLike } from "@paperclipai/shared";
import { parseObject } from "../adapters/utils.js";
import { agentBlockingQuestionState } from "./blocked-question-answer.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { isHeartbeatWakeOnDemandEnabled } from "./heartbeat-policy.js";
import { dependencyCheckoutVersion, settledDependencyDecision } from "./issue-dependency-wakeups.js";
import { hasCurrentDependencyBlock } from "./last-blocker-removal.fork.js";
import { endedBeforeStartingWorkSql } from "./fresh-continuation-eligibility.js";
import { stoppedTurnNeverEnded } from "./native-runtime/ended-turn-unsaved.fork.js";
import { effectivePersonStopPresses } from "./native-runtime/native-person-stop-delivery.js";
import { committedResultSql, committedSupersededSavePredicate, saveHoldSql } from "./native-runtime/saved-work-under-way.fork.js";
import { messageWaitForPersonDecision } from "./native-runtime/person-block.fork.js";
import { personStopOutcome } from "./person-stop-result.js";
import { recordedUserStop, userStopBoundaryAt } from "./run-cancellation.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

/** Board cancellation happens while the task still looks open. Restore only
 * inside the status write, never in that gap, and only this close's own run. */
export async function restoreTerminalizedPromotion(tx: Db, companyId: string, issueId: string, runId: string, stopId: string) {
  const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.id, runId), eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.errorCode, "issue_terminalized"),
    sql`${heartbeatRuns.resultJson}->>'issueMutationStopId' = ${stopId}`)).for("no key update");
  if (run && await restoreClosedStopPromotion(tx, run, new Date())) {
    await tx.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || '{"savedReceiptReturned":true}'::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.id)));
  }
}

/** A board Stop promoted this waiting comment, but the person closed the
 * task before dispatch. Put the same receipt back under its original owner.
 * This is not permission to reopen: only the ordinary queue may consume it. */
export async function restoreClosedStopPromotion(tx: Db, run: typeof heartbeatRuns.$inferSelect, now: Date) {
  const issueId = run.contextSnapshot?.issueId;
  // A board close cancels an opening *before* writing its status. Native
  // selection can charge setup, but only the first-turn fence admits input.
  const closing = run.errorCode === "issue_terminalized" && run.runtimeMode === "native"
    && run.resultJson?.terminalizationStopConfirmed === true && typeof run.resultJson.issueMutationStopId === "string";
  if (typeof issueId !== "string" || run.status !== "cancelled" || !run.wakeupRequestId
      || run.resultJson?.firstTurnDispatchCommitted || (!closing && (parseObject(run.usageJson?.budgetDispatch).handedOffAt
        || !["continuation_task_ownership_changed", "issue_terminal_status"].includes(run.errorCode ?? "")))) return null;
  const [saved] = await tx.update(agentWakeupRequests).set({
    status: "deferred_issue_execution", reason: "issue_execution_deferred", runId: null,
    claimedAt: null, finishedAt: null, error: null, updatedAt: now,
  }).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
    inArray(agentWakeupRequests.status, closing ? ["cancelled"] : ["queued", "claimed"]), eq(agentWakeupRequests.reason, "issue_execution_promoted"),
    eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`exists (select 1 from issues i join heartbeat_runs prior on prior.company_id = i.company_id and prior.native_issue_id = i.id
      where i.company_id = ${run.companyId} and i.id = ${issueId} and i.status in ('done','cancelled')
        and i.assignee_agent_id = ${run.agentId} and i.assignee_user_id is null and prior.agent_id = i.assignee_agent_id
        and prior.id::text = ${agentWakeupRequests.payload}->>'promotedAfterPersonStopRunId'
        and prior.result_json->'personStop' is not null)`)).returning({ id: agentWakeupRequests.id });
  return saved?.id ?? null;
}

type Wake = typeof agentWakeupRequests.$inferSelect;
type Run = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot" | "wakeupRequestId">;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "statusVersion" | "lastStatusDecisionId" |
  "assigneeAgentId" | "executionRunId" | "checkoutRunId">;
export type SavedDecision = Pick<Task, "status" | "statusVersion" | "lastStatusDecisionId"> & {
  wakeId: string; sourceRunId: string | null; kind: "answer" | "comment" | "dependency" | "recorded";
  wait?: Record<string, unknown>;
  liftedForAnswer?: true;
  originalReason?: string | null;
  explicitRetryRunId?: string;
  explicitRetryAt?: string;
};

/** A copied context on a different request is not authority to release this one. */
export function savedDecision(run: Pick<Run, "contextSnapshot" | "wakeupRequestId">): SavedDecision | null {
  const person = run.contextSnapshot?.savedPersonDecision as SavedDecision | undefined;
  if (person && run.wakeupRequestId && person.wakeId === run.wakeupRequestId) return person;
  // Fork: a recorded recovery uses the same locked claim, checkout and dispatch
  // checks as saved input, but is consumed rather than handed back on refusal.
  const recorded = run.contextSnapshot?.recordedContinuationDecision as SavedDecision | undefined;
  if (recorded?.kind === "recorded" && run.wakeupRequestId && recorded.wakeId === run.wakeupRequestId) return recorded;
  const dependency = settledDependencyDecision(run);
  return dependency ? { ...dependency, kind: "dependency" } : null;
}

export async function heldPersonDecision(tx: Db, task: Task, wake: Wake): Promise<SavedDecision | null> {
  const wait = parseObject(wake.payload?.executionWait);
  const holdId = wait.recoveryActionId;
  if (typeof holdId !== "string" || wait.reason !== "execution_recovery" || wake.requestedByActorType !== "user") return null;
  const [source] = await tx.select({ id: heartbeatRuns.id, finishedAt: heartbeatRuns.finishedAt,
    named: sql<boolean>`${issueRecoveryActions.evidence} ?| array['runId', 'sourceRunId']` })
    .from(issueRecoveryActions).leftJoin(heartbeatRuns, and(
      eq(heartbeatRuns.companyId, wake.companyId), eq(boundRunIssueIdSql(), task.id),
      eq(heartbeatRuns.id, canonicalExecutionUuid(sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')`)),
    )).where(and(eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
      eq(issueRecoveryActions.id, canonicalExecutionUuid(sql`${holdId}::text`)),
      or(eq(issueRecoveryActions.status, "resolved"), and(eq(heartbeatRuns.agentId, wake.agentId),
        committedSupersededSavePredicate())))).for("share", { of: issueRecoveryActions });
  // A legacy comment can predate any run. Never treat a missing named
  // source, or a typed answer, as that legacy case.
  if (!source || (!source.finishedAt && (source.named || wake.payload?.interactionId || !wake.payload?.commentId))) return null;
  return { wakeId: wake.id, sourceRunId: source.id, kind: wake.payload?.interactionId ? "answer" : "comment", wait,
    originalReason: wake.reason, ...await returnedPersonRetry(tx, task.id, wake),
    status: task.status, statusVersion: task.statusVersion, lastStatusDecisionId: task.lastStatusDecisionId };
}

/**
 * Fork: a person's message that waited behind the hold of a failed save, on a task that a run's own decision has closed since. The awaited result is
 * committed; it was given without the message, and so was the answer of a turn for what a person did before it (acts-during-save.fork.ts). Somebody
 * who closed the task before or afterwards, or a Stop, has the last word. An agent that nobody may wake on demand is not woken here either: the
 * message stays saved, as in the ordinary admission, and goes on once that is allowed again. Behind any other hold a message waits as before.
 */
export async function waitedForCommittedResult(tx: Db, task: Task, wake: Wake, decision: SavedDecision): Promise<boolean> {
  if (task.status !== "done" || decision.kind !== "comment" || !decision.sourceRunId || !task.lastStatusDecisionId ||
      task.assigneeAgentId !== wake.agentId) return false;
  const [hold] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id), saveHoldSql, committedResultSql,
    eq(issueRecoveryActions.id, canonicalExecutionUuid(sql`${decision.wait?.recoveryActionId ?? null}::text`))));
  const [closed] = hold ? await tx.select({ id: statusDecisions.id }).from(statusDecisions).where(and(
    eq(statusDecisions.companyId, task.companyId), eq(statusDecisions.issueId, task.id), eq(statusDecisions.id, task.lastStatusDecisionId),
    eq(statusDecisions.applicationState, "applied"), eq(statusDecisions.toStatus, "done"), ne(statusDecisions.fromStatus, "done"),
    // A board reopen and close keeps the decision ID but advances the version, even if its clock is behind.
    sql`${statusDecisions.decisionJson}->'projectedStatusVersion' = to_jsonb(${task.statusVersion}::int)`)) : [];
  if (!closed) return false;
  const [agent] = await tx.select({ runtimeConfig: agents.runtimeConfig }).from(agents).where(and(eq(agents.companyId, task.companyId), eq(agents.id, wake.agentId)));
  return !!agent && isHeartbeatWakeOnDemandEnabled(agent) && await savedInputFollowsStops(tx, task, wake.agentId, wake.requestedAt, decision.sourceRunId);
}

/** A returned wait is only a pointer. Verify the exact unstarted attempt and
 * its successful Retry, never a timestamp or Retry id from incoming payload. */
export async function returnedPersonRetry(tx: Db, issueId: string, wake: Wake) {
  const wait = parseObject(wake.payload?.executionWait);
  if (typeof wait.returnedRunId !== "string" || typeof wait.recoveryActionId !== "string" ||
      wait.reason !== "execution_recovery" || wake.requestedByActorType !== "user") return;
  const attempt = alias(heartbeatRuns, "returned_attempt");
  const [retry] = await tx.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('wakeReason', ${heartbeatRuns.contextSnapshot}->'wakeReason',
      'taskRetryRequestId', ${heartbeatRuns.contextSnapshot}->'taskRetryRequestId')` })
    .from(attempt).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, wake.companyId), eq(heartbeatRuns.agentId, wake.agentId),
      eq(boundRunIssueIdSql(), issueId), eq(heartbeatRuns.status, "succeeded"),
      eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${attempt.contextSnapshot}#>>'{savedPersonDecision,explicitRetryRunId}'`))))
    .where(and(eq(attempt.companyId, wake.companyId), eq(attempt.agentId, wake.agentId), eq(attempt.wakeupRequestId, wake.id),
      eq(attempt.id, canonicalExecutionUuid(sql`${wait.returnedRunId}::text`)), eq(attempt.status, "cancelled"),
      sql`${attempt.resultJson}->'savedReceiptReturned' = 'true'::jsonb and ${attempt.contextSnapshot}->>'issueId' = ${issueId}
        and ${attempt.contextSnapshot}#>>'{savedPersonDecision,wakeId}' = ${wake.id}
        and ${attempt.contextSnapshot}#>>'{savedPersonDecision,wait,recoveryActionId}' = ${wait.recoveryActionId}`));
  const at = retry && await explicitRetryAt(tx, retry, issueId);
  if (at) return { explicitRetryRunId: retry.id, explicitRetryAt: at };
}

// Fork: a board or agent move between runnable columns creates no wake. Carry authority
// one version at a time, never across a park, reassignment or new decision.
function recordedPosition(task: Task, checkedOut: boolean) {
  const evidence = issueRecoveryActions.evidence;
  const stamp = sql`coalesce(${evidence}#>'{freshContinuation,runnableMove}', ${evidence}#>'{freshContinuation,releasedDecision}')`;
  const matches = (status: string, statusVersion: number) =>
    sql`${stamp} = ${JSON.stringify({ status, statusVersion, lastStatusDecisionId: task.lastStatusDecisionId })}::jsonb`;
  return or(matches(task.status, task.statusVersion),
    checkedOut && task.status === "in_progress" ? matches("todo", task.statusVersion - 1) : undefined);
}

export async function carryRecordedRestart(tx: Db, task: Task, status: string) {
  if (!task.assigneeAgentId || !(task.status === "todo" && status === "in_progress" ||
      task.status === "in_progress" && status === "todo")) return false;
  const evidence = issueRecoveryActions.evidence;
  const move = { status, statusVersion: task.statusVersion + 1, lastStatusDecisionId: task.lastStatusDecisionId };
  const [carried] = await tx.update(issueRecoveryActions)
    .set({ evidence: sql`jsonb_set(${evidence}, '{freshContinuation,runnableMove}', ${JSON.stringify(move)}::jsonb)` })
    .where(and(eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
      eq(issueRecoveryActions.returnOwnerAgentId, task.assigneeAgentId), eq(issueRecoveryActions.status, "resolved"),
      sql`${evidence}#>>'{freshContinuation,delivery}' = 'recorded'`,
      recordedPosition(task, !!task.executionRunId && task.checkoutRunId === task.executionRunId),
      sql`((${evidence}->>'continuationDelivery' = 'pending' and ${task.executionRunId}::uuid is null)
        or exists (select 1 from ${heartbeatRuns} r where r.company_id = ${task.companyId}
          and r.context_snapshot#>>'{recordedContinuationDecision,wait,recoveryActionId}' = ${issueRecoveryActions.id}::text
          and r.agent_id = ${task.assigneeAgentId} and r.status in ('queued','scheduled_retry','running')
          and r.id = coalesce(${task.executionRunId}::uuid, ${canonicalExecutionUuid(sql`${evidence}->>'continuationRunId'`)})
          and r.result_json->>'firstTurnDispatchCommitted' is distinct from 'true'
          and (r.runtime_mode = 'native' or r.usage_json#>>'{budgetDispatch,handedOffAt}' is null)))`))
    .returning({ id: issueRecoveryActions.id });
  return !!carried && !!task.executionRunId;
}

/** The caller owns the task lock. A board resolution can leave both the status
 * and its version unchanged. A later run cannot erase an earlier Stop. */
export async function savedReceiptCurrent(tx: Db, task: Task, agentId: string, decision: SavedDecision,
  runId?: string, requireExecution = false): Promise<boolean> {
  if (task.assigneeAgentId !== agentId || ["done", "cancelled", "backlog"].includes(task.status) ||
      task.lastStatusDecisionId !== decision.lastStatusDecisionId) return false;
  if (requireExecution && task.executionRunId !== runId) return false;
  const checkedOut = !!runId && task.checkoutRunId === runId && task.status === "in_progress";
  if (task.status !== (checkedOut ? "in_progress" : decision.status) ||
      task.statusVersion !== (checkedOut ? dependencyCheckoutVersion(decision) : decision.statusVersion)) {
    if (decision.kind !== "recorded" || !["todo", "in_progress"].includes(task.status)) return false;
    const [moved] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
      eq(issueRecoveryActions.id, canonicalExecutionUuid(sql`${decision.wait?.recoveryActionId ?? null}::text`)),
      recordedPosition(task, checkedOut)));
    if (!moved) return false;
  }
  const [wake] = await tx.select({ requestedAt: agentWakeupRequests.requestedAt, payload: agentWakeupRequests.payload, person: agentWakeupRequests.requestedByActorId })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.id, decision.wakeId),
      eq(agentWakeupRequests.companyId, task.companyId), eq(agentWakeupRequests.agentId, agentId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`,
      runId ? and(eq(agentWakeupRequests.runId, runId), inArray(agentWakeupRequests.status, ["queued", "claimed"]))
        : and(isNull(agentWakeupRequests.runId), eq(agentWakeupRequests.status, "deferred_issue_execution"))));
  if (!wake) return false;
  const cutoff = decision.explicitRetryAt ? new Date(decision.explicitRetryAt) : wake.requestedAt;
  if (decision.kind === "dependency" || task.status === "blocked") {
    const [veto] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
      or(sql`${issueRecoveryActions.id}::text = ${decision.wait?.recoveryActionId ?? null}`,
        sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId') = ${decision.sourceRunId}`,
        task.status === "blocked" ? gte(issueRecoveryActions.resolvedAt, wake.requestedAt) : undefined),
    )).limit(1);
    if (veto) return false;
  }
  // A refusal while a stopped turn's sandbox is being put away can give the message a named wait.
  // Its author's own Stop still decides, just as on the first try and for a message returned after a crash.
  // So it does for a message that had waited behind a turn somebody else stopped: that Stop let it start (promotedAfterPersonStopRunId).
  const by = typeof wake.payload?.crashStartReturned === "string" || typeof wake.payload?.promotedAfterPersonStopRunId === "string" || (decision.kind === "comment" && decision.sourceRunId &&
    await stoppedTurnNeverEnded(tx, { companyId: task.companyId, runId: decision.sourceRunId })) ? wake.person : undefined;
  if (!await savedInputFollowsStops(tx, task, agentId, cutoff, decision.sourceRunId, by, queuedCommentIdsFromWakePayload(wake.payload))) return false;
  if (decision.kind === "dependency" || decision.kind === "recorded") {
    const { listIssueDependencyReadinessMap } = await import("./issues.js");
    return (await listIssueDependencyReadinessMap(tx, task.companyId, [task.id])).get(task.id)?.isDependencyReady === true;
  }
  if (task.status !== "blocked") return true;
  // Fork: a failed save blocks the task, and so can the result that was given without this message. Neither is an answer to it: only a person
  // who blocked the task later holds it back.
  if (decision.kind === "comment" && (await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id), saveHoldSql,
    eq(issueRecoveryActions.id, canonicalExecutionUuid(sql`${decision.wait?.recoveryActionId ?? null}::text`))))).length)
    return !await messageWaitForPersonDecision(tx, { companyId: task.companyId, issueId: task.id }, wake.requestedAt);
  return Boolean((decision.kind === "answer" && await agentBlockingQuestionState(tx, {
    companyId: task.companyId, issueId: task.id, agentId, context: wake.payload,
  })) || await hasCurrentDependencyBlock(tx, task.companyId, task.id));
}

// Fork: a saved answer awaiting an earlier run's files must also respect a
// Stop on an intervening run even when that run left no recovery hold.
export async function savedInputFollowsStops(tx: Db, task: Pick<Task, "companyId" | "id">, agentId: string,
  cutoff: Date, sourceRunId?: string | null, by?: string | null, commentIds: string[] = [], except?: SQL): Promise<boolean> {
  const stops = await tx.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt,
    resultJson: sql<Record<string, unknown>>`jsonb_build_object('cancellation', ${heartbeatRuns.resultJson}->'cancellation',
      'personStop', ${heartbeatRuns.resultJson}->'personStop', 'personStopHeld', ${heartbeatRuns.resultJson}->'personStopHeld',
      'personStopPresses', ${heartbeatRuns.resultJson}->'personStopPresses', 'personStopAttempts', ${heartbeatRuns.resultJson}->'personStopAttempts')` }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, task.companyId), eq(boundRunIssueIdSql(), task.id),
    eq(heartbeatRuns.agentId, agentId),
    or(sourceRunId ? eq(heartbeatRuns.id, sourceRunId) : undefined,
      gte(heartbeatRuns.finishedAt, cutoff), isNull(heartbeatRuns.finishedAt)),
    sql`${heartbeatRuns.resultJson} ?| array['cancellation', 'personStop']`, except && sql`(${except}) is not true`,
  ));
  for (const run of stops) {
    // Fork: "answer this message now" ends a reply for the message that was chosen. It is no Stop for the others: they keep their place.
    if (recordedUserStop(run)?.source === "queued_message" && !run.resultJson.personStop) continue;
    // Fork: with `by`, a Stop holds back only the words of the person who pressed it.
    const own = by ? personStopPressedAt(run, by) : null, stopper = recordedUserStop(run)?.initiator.id ?? parseObject(run.resultJson.personStop).userId;
    if (own !== null && Number.isFinite(own)) { if (cutoff.getTime() > own) continue; return false; }
    if (by && own === null && typeof stopper === "string" && stopper !== by
        && !await stoppersWordsAmong(tx, { id: run.id, companyId: task.companyId }, task.id, by, commentIds)) continue;
    if (recordedUserStop(run) && (!run.finishedAt || cutoff <= userStopBoundaryAt(run)!)) return false;
    if (!personStopOutcome(run.resultJson)) continue;
    const pressed = stopPress(run.resultJson);
    if (typeof pressed !== "string" || !(cutoff.getTime() > Date.parse(pressed))) return false;
  }
  return true;
}

/** Fork: when a person last pressed Stop on this run, however the run then ended. A Stop during the end of a run can leave only this mark, without
 * a cancellation (see recordedUserStop). The mark keeps the first press, so the presses themselves are read; one that missed does not count.
 * A press without a readable time stops every message: null means no Stop, NaN means an unknown time. With `by`, only that person's own
 * presses count: a Stop holds back the words of the person who pressed it, and nobody else's. */
export function personStopPressedAt(run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "resultJson">, by?: string | null): number | null {
  const others = (press: { userId?: string | null }) => Boolean(by && press.userId && press.userId !== by);
  const all = effectivePersonStopPresses(run), presses = all.filter(press => !others(press)).map(press => Date.parse(press.pressedAt));
  if (all.length && !presses.length) return null;
  if (presses.length) return Math.max(...presses);
  const mark = parseObject(run.resultJson?.personStop);
  if (others(mark as { userId?: string | null })) return null;
  return personStopOutcome(run.resultJson) && parseObject(mark.interrupt).state !== "no_turn" ? Date.parse(stopPress(run.resultJson) ?? "") : null;
}

/** Fork: whether words that somebody else said before their own Stop of this run stand among these messages. Input of several people goes as a
 * whole: somebody else's Stop does not hold back the person it is asked for, but the stopper's own older words may not go along. */
export async function stoppersWordsAmong(db: Db, run: { id: string; companyId: string }, issueId: string, userId: string | null, commentIds: string[]): Promise<boolean> {
  const ids = commentIds.filter(isUuidLike);
  if (ids.length < 2) return false;
  const marks = sql.join(["personStop", "personStopHeld", "personStopPresses", "personStopAttempts", "cancelledByUserId"].map(key => sql`${key}::text, ${heartbeatRuns.resultJson}->${key}`), sql`, `);
  const rows = await db.select({ at: issueComments.createdAt, author: issueComments.authorUserId, result: sql<Record<string, unknown>>`jsonb_strip_nulls(jsonb_build_object(${marks}))` })
    .from(issueComments).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id))).where(and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), inArray(issueComments.id, ids), isNull(issueComments.deletedAt)));
  return rows.some(({ at, author, result }) => {
    if (!author || author === userId) return false;
    const pressedAt = personStopPressedAt({ id: run.id, resultJson: result }, author);
    // Without a recorded press only the name of who stopped it is known, and no time to compare with.
    return pressedAt !== null ? !(at.getTime() > pressedAt) : result.cancelledByUserId === author;
  });
}

/** Fork: whether a Stop of this run holds a person's message back. Only their own last press can: "free" after it, or when only somebody else
 * pressed; "held" before it. Null when the run doesn't tell who pressed, or there is no such message: then the run's own boundary decides.
 * The run is read here: a caller can hold a shortened row without the presses. */
export async function ownStopOnMessage(db: Db, run: { id: string; companyId: string }, issueId: string, userId: string, commentId: string, commentIds: string[] = []): Promise<"free" | "held" | null> {
  const marks = sql.join(["personStop", "personStopHeld", "personStopPresses", "personStopAttempts", "cancelledByUserId"].map(key => sql`${key}::text, ${heartbeatRuns.resultJson}->${key}`), sql`, `);
  const [found] = await db.select({ at: issueComments.createdAt, precise: sql<string>`(extract(epoch from ${issueComments.createdAt}) * 1000000)::bigint::text`, body: issueComments.body, result: sql<Record<string, unknown>>`jsonb_strip_nulls(jsonb_build_object(${marks}))` })
    .from(issueComments).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id))).where(and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), sql`${issueComments.id}::text = ${commentId}`,
      eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, userId), isNull(issueComments.deletedAt), isNull(issueComments.createdByRunId)));
  if (!found?.body.trim()) return null;
  const stop = { id: run.id, resultJson: found.result }, own = personStopPressedAt(stop, userId);
  if (own !== null) {
    const at = latestPress(...effectivePersonStopPresses(stop).filter(p => !p.userId || p.userId === userId).map(p => p.pressedAt));
    return Number(found.precise) > (at && Date.parse(at) === own ? micros(at) : own * 1000) ? "free" : "held";
  }
  const stopper = found.result.cancelledByUserId;
  if (stopper === userId || personStopPressedAt(stop) === null && !stopper) return null;
  return await stoppersWordsAmong(db, run, issueId, userId, commentIds) ? null : "free";
}

/** Fork: no hold of this run was ended with "blocked", nor any hold of the task since the message. The server's own evidence of a blocked
 * recovery can be absent then: a person decided it. Takes SQL for the company, the task, the run (as text) and the message's time. */
export function noBlockedDecisionSql(input: { companyId: SQLWrapper | string; issueId: SQLWrapper | string; runId: SQLWrapper | string; messageAt: SQLWrapper }) {
  return sql`not exists (select 1 from issue_recovery_actions decided where decided.company_id = ${input.companyId} and decided.source_issue_id = ${input.issueId}
    and decided.status = 'resolved' and decided.outcome = 'blocked'
    and (coalesce(decided.evidence->>'runId', decided.evidence->>'sourceRunId') = ${input.runId} or decided.resolved_at >= ${input.messageAt}))`;
}

/** Both the immediate look and the pass leave the message to a later run that did work.
 * Use the indexed column first and read the large context only where that column is absent. */
export function noNewerTaskRunSql(source: SQLWrapper, issueId: SQLWrapper) {
  const later = sql`newer.company_id = ${source}.company_id and newer.created_at >= ${source}.created_at
    and (newer.created_at, newer.id) > (${source}.created_at, ${source}.id) and not ${endedBeforeStartingWorkSql("newer")}`;
  return sql`not exists (select 1 from heartbeat_runs newer where ${later} and newer.native_issue_id = ${issueId})
    and not exists (select 1 from heartbeat_runs newer where ${later} and newer.native_issue_id is null
      and newer.context_snapshot->>'issueId' = ${issueId}::text)`;
}

/** Fork: this run's hold ended with its work restored, so a message that waited behind the run may start by itself: it came after its
 * author's own Stop, if they pressed one, and nobody has decided "blocked". The Stop is read here: the run that the caller holds can be a shortened row without it. */
export async function messageMayFollowSettledHold(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "status" | "resultJson">,
  issueId: string, commentId: string, commentIds: string[] = []): Promise<boolean> {
  if (run.status === "cancelled" || recordedUserStop(run)) return false;
  const stopMarks = sql.join(["personStop", "personStopHeld", "personStopPresses", "personStopAttempts"].map(key => sql`${key}::text, ${heartbeatRuns.resultJson}->${key}`), sql`, `);
  const [found] = await db.select({ at: issueComments.createdAt, author: issueComments.authorUserId, stop: sql<Record<string, unknown>>`jsonb_strip_nulls(jsonb_build_object(${stopMarks}))` })
    .from(issueRecoveryActions).innerJoin(issueComments, and(
      eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), sql`${issueComments.id}::text = ${commentId}`))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)))
    .where(and(eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId') = ${run.id}`,
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "restored"),
      sql`${issueRecoveryActions.evidence}->'freshContinuation' is null and ${issueRecoveryActions.evidence}->>'coalescedIntoRecoveryActionId' is null`,
      noNewerTaskRunSql(heartbeatRuns, issueRecoveryActions.sourceIssueId),
      noBlockedDecisionSql({ companyId: run.companyId, issueId, runId: run.id, messageAt: issueComments.createdAt }))).limit(1);
  const pressedAt = found ? personStopPressedAt({ id: run.id, resultJson: found.stop }, found.author) : null;
  return Boolean(found && (pressedAt === null || found.at.getTime() > pressedAt)) && !await stoppersWordsAmong(db, run, issueId, found!.author, commentIds);
}

// Fork: an owner reply can supersede a hand-back, not a later Stop or completion.
export async function savedReplyStillWanted(tx: Db, task: Pick<Task, "companyId" | "id" | "status">,
  agentId: string, sourceRunId: string | null, cutoff: Date): Promise<boolean> {
  return !["done", "cancelled", "backlog"].includes(task.status) && savedInputFollowsStops(tx, task, agentId, cutoff, sourceRunId);
}

/** Only the successful run of an actual person Retry can resume older input.
 * Never use the release time: another Stop since the click still wins. */
export async function explicitRetryAt(tx: Db, run: Omit<Run, "wakeupRequestId">, issueId: string) {
  const requestId = run.contextSnapshot?.taskRetryRequestId;
  if (typeof requestId !== "string" || run.contextSnapshot?.wakeReason !== "task_retry") return undefined;
  const [receipt] = await tx.select({ at: agentWakeupRequests.requestedAt }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.reason, "task_retry"),
    eq(agentWakeupRequests.requestedByActorType, "user"), eq(agentWakeupRequests.status, "coalesced"),
    sql`${agentWakeupRequests.id}::text = ${requestId} and ${agentWakeupRequests.payload}->>'issueId' = ${issueId}
      and ${agentWakeupRequests.payload}#>>'{taskRetry,generationId}' = ${requestId}
      and ${agentWakeupRequests.payload}#>>'{taskRetry,actorId}' = ${agentWakeupRequests.requestedByActorId}
      and ${agentWakeupRequests.payload}#>>'{taskRetry,initiatedBy}' is null`,
  ));
  return receipt?.at.toISOString();
}

export async function savedRunCurrent(tx: Db, run: Run, stage: "claim" | "checkout" | "dispatch") {
  const decision = savedDecision(run);
  if (!decision) return true;
  const [task] = await tx.select({ id: issues.id, companyId: issues.companyId, status: issues.status, statusVersion: issues.statusVersion,
    lastStatusDecisionId: issues.lastStatusDecisionId, assigneeAgentId: issues.assigneeAgentId,
    executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId }).from(issues).where(and(
    eq(issues.companyId, run.companyId), eq(issues.id, String(run.contextSnapshot?.issueId)))).for("update");
  return !!task && await savedReceiptCurrent(tx, task, run.agentId, decision, run.id, stage !== "claim");
}

/** Only the run still bound to this receipt can hand it back. Never restore
 * input from a previous provider attempt on a re-dispatched run. */
export async function restoreSavedReceipt(tx: Db, run: typeof heartbeatRuns.$inferSelect, now: Date) {
  const promoted = await restoreClosedStopPromotion(tx, run, now);
  if (promoted) return promoted;
  const decision = savedDecision(run);
  if (!decision || run.resultJson?.firstTurnDispatchCommitted || parseObject(run.usageJson?.budgetDispatch).handedOffAt) return null;
  if (decision.kind === "recorded") {
    // Fork: consume the automatic wake. Only return real, joined user messages
    // to the original hold, on their own receipts and under their own authors.
    const ids = queuedCommentIdsFromRunContext(run.contextSnapshot);
    const issueId = String(run.contextSnapshot?.issueId);
    if (!ids.length || !decision.wait?.recoveryActionId) return null;
    const joined = await tx.select({ wake: agentWakeupRequests, commentId: issueComments.id })
      .from(agentWakeupRequests).innerJoin(issueComments, and(
        eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId),
        eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, agentWakeupRequests.requestedByActorId),
        isNull(issueComments.deletedAt), inArray(issueComments.id, ids),
        sql`${issueComments.id}::text = ${agentWakeupRequests.payload}->>'commentId'`))
      .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
        eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.status, "coalesced"),
        eq(agentWakeupRequests.reason, "issue_execution_same_name"), eq(agentWakeupRequests.requestedByActorType, "user"),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`)).for("update", { of: agentWakeupRequests });
    for (const { wake, commentId } of joined) {
      const context = withQueuedCommentIdsInRunContext({ issueId, taskId: issueId, source: "issue.comment",
        wakeReason: "issue_commented" }, [commentId]);
      await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", reason: "issue_commented",
        runId: null, claimedAt: null, finishedAt: null, updatedAt: now,
        payload: withQueuedCommentIdsInWakePayload({ ...wake.payload, executionWait: decision.wait,
          _paperclipWakeContext: context }, [commentId]),
      }).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, wake.id)));
    }
    return joined[0]?.wake.id ?? null;
  }
  // Retain only this run's own checkout transition. A later board edit must
  // not become a fresh grant just because we are returning the wake.
  const [owned] = decision.kind === "dependency" ? await tx.select({ version: issues.statusVersion }).from(issues).where(and(
    eq(issues.companyId, run.companyId), eq(issues.id, String(run.contextSnapshot?.issueId)),
    eq(issues.checkoutRunId, run.id), eq(issues.executionRunId, run.id), eq(issues.status, "in_progress"),
    eq(issues.assigneeAgentId, run.agentId), eq(issues.statusVersion, dependencyCheckoutVersion(decision)),
    sql`${issues.lastStatusDecisionId} is not distinct from ${decision.lastStatusDecisionId}`,
  )) : [];
  const issueId = String(run.contextSnapshot?.issueId);
  const recheck = owned && (await (await import("./issues.js")).listIssueDependencyReadinessMap(tx, run.companyId,
    [issueId])).get(issueId)?.isDependencyReady === false;
  const [saved] = await tx.update(agentWakeupRequests).set({ status: "deferred_issue_execution", runId: null,
    claimedAt: null, finishedAt: null, updatedAt: now, error: null,
    ...(decision.kind === "dependency" ? { reason: "issue_execution_deferred",
      ...(recheck ? { payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{dependencyWait}', ${JSON.stringify({
        runId: decision.sourceRunId, statusVersion: owned.version, lastStatusDecisionId: decision.lastStatusDecisionId,
      })}::jsonb)` } : {}),
    } : {
      reason: decision.originalReason,
      payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{executionWait}', ${JSON.stringify(decision.explicitRetryRunId
        ? { ...decision.wait, returnedRunId: run.id } : decision.wait)}::jsonb)`,
    }),
  }).where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.id, decision.wakeId), eq(agentWakeupRequests.runId, run.id),
    inArray(agentWakeupRequests.status, ["queued", "claimed"]))).returning({ id: agentWakeupRequests.id });
  return saved?.id ?? null;
}
