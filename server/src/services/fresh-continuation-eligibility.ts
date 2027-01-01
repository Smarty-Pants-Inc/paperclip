import { and, asc, eq, inArray, isNotNull, isNull, or, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, approvals, chatActions, chatConversations, chatDeliveries, heartbeatRuns, issueApprovals, issueComments, issueRecoveryActions, issueRelations, issueThreadInteractions, issues, statusDecisions,
  type Db } from "@paperclipai/db";
import { preDispatchResourceWaitSql, type HeartbeatRunSqlAlias } from "./pre-dispatch-execution-evidence.js";
import { EXECUTION_RECONCILIATION_CAUSES } from "@paperclipai/shared";
import { PERMANENT_SOURCE_RETRY_CLASSES, UNVERIFIABLE_SOURCE_CODES } from "./system-recovery-state.js";
import { RESTART_CLASS_FAILURE_CODES, SETUP_FAILURE_CODES, continuationCauseIsSystemOwnedSql, continuesAutomaticallySql,
  recoveryRunSql } from "./continuation-cause.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { noProviderTurnWork } from "./execution-blocker.js";
import { FAILED_BEFORE_PROVIDER_TURN_SCHEMA, NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE } from "./native-runtime/failed-before-provider-turn.js";
import { holdOwnsBlockedStatus } from "./recovery-hold-blocked-status.js";
import { isPersonOwnWakeSql } from "./person-own-wake.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * The backlog pass continues a held record only when it is a recent
 * interruption: its source run ended within BACKLOG_CONTINUATION_MAX_AGE_MS
 * and ended with a restart, deploy, lease, process-loss or recovery-refusal
 * code. A configuration or provider failure, or anything older, stays exactly
 * as it is for a person's Retry: re-running last week's failures is not
 * "an interruption is invisible". Fresh interruptions reach the fallback
 * through restart recovery and the disposition pass, not through this list.
 */
export const BACKLOG_CONTINUATION_MAX_AGE_MS = 24 * 60 * 60_000;
export const BACKLOG_CONTINUATION_SOURCE_CODES = RESTART_CLASS_FAILURE_CODES;
type BlockFacts = { holds: Array<typeof issueRecoveryActions.$inferSelect>;
  issue: Pick<typeof issues.$inferSelect, "id" | "status" | "statusVersion" | "lastStatusDecisionId" | "blockedTransitionAt">;
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "finishedAt"> };

export function failureOwnsBlock(holds: BlockFacts["holds"], issue: BlockFacts["issue"], run: BlockFacts["run"]) {
  const receipts = holds.filter(hold => hold.evidence.nativeFailureBlock !== undefined || hold.evidence.legacyCancellationBlock !== undefined
    || hold.evidence.nativeBootstrapFailureBlock !== undefined);
  return (receipts.length ? receipts : holds).some(hold => holdOwnsBlockedStatus(hold, issue, run))
    || receipts.some(hold => [hold.evidence.legacyCancellationBlock, hold.evidence.nativeBootstrapFailureBlock]
      .some(block => object(block).runId === run.id && object(block).statusVersion === Number(issue.statusVersion)))
    || (!holds.length && issue.lastStatusDecisionId === null && issue.blockedTransitionAt !== null && run.finishedAt !== null
      && issue.blockedTransitionAt.getTime() >= run.finishedAt.getTime() - 1_000);
}

/** Holds the disposition pass (unresolvedExecutionDispositions) handles itself, whatever their age. */
export function liveDispositionHoldSql() {
  return and(sql`${issueRecoveryActions.status} in ('active', 'escalated')`, eq(issueRecoveryActions.kind, "active_run_watchdog"))!;
}

export const cancelledAtDispatch = (alias: HeartbeatRunSqlAlias) => sql.raw(`coalesce(${alias}.status = 'cancelled' and ${alias}.started_at is null
  and ${alias}.error_code = 'execution_reconciliation_required', false)`);

/** Runs that were cancelled before starting provider work (dispatch refusal or pre-dispatch resource wait). */
export const endedBeforeStartingWorkSql = (alias: HeartbeatRunSqlAlias): SQL =>
  sql`(${cancelledAtDispatch(alias)} or ${preDispatchResourceWaitSql(alias)})`;
// The issue id is a uuid (a column or a task's id), so each link is compared on
// its own indexed column; a cast of the column would scan every run's context.
export const runOfTask = (alias: "newer" | "held", issueId: SQL) => sql`(${sql.raw(alias)}.native_issue_id = ${issueId}::uuid
  or ${sql.raw(alias)}.issue_id = ${issueId}::uuid or ${sql.raw(alias)}.context_snapshot->>'issueId' = ${issueId}::text)`;

const sqlList = (values: readonly string[]) => sql.join(values.map(value => sql`${value}`), sql`, `);

// Fork: the push that stopped the review necessarily arrived BEFORE its finish.
// Select the independent inbound receipt, not just any later message on the task.
// The inbound owner still checks live permissions before admitting the new run.
export function supersedingReviewWakeSql(issueId: SQL, lock = false) {
  // Fork: only a pre-Stop delivery can witness Stop. Count even withdrawn
  // witnesses for older servers, but keep later pushes in the live snapshot.
  // Fork: a repeated old head and a steer without an acknowledgement can
  // still dispatch. Include them in the batch but never use them to start it.
  const candidates = sql`select wake.id, newer.created_at, wake.requested_at <= source.finished_at as witness,
      newer.normalized_event#>>'{githubAutomatic,context,headSha}' as head,
      not (wake.payload ? 'githubSteering') and newer.normalized_event#>>'{githubAutomatic,context,headSha}'
        <> prior.normalized_event#>>'{githubAutomatic,context,headSha}' as independent,
      wake.status = 'deferred_issue_execution' and wake.run_id is null
      and replacement.status = 'processed' and newer.state = 'processed' as live
    from ${agentWakeupRequests} wake
    join ${chatActions} replacement on replacement.company_id = wake.company_id and replacement.id = wake.id
    join ${chatConversations} conversation on conversation.company_id = wake.company_id and conversation.id = replacement.conversation_id
    join ${chatActions} original on original.company_id = wake.company_id and original.conversation_id = conversation.id
      and original.endpoint_id = replacement.endpoint_id
    join ${chatDeliveries} newer on newer.company_id = wake.company_id and newer.id = replacement.delivery_id
      and newer.conversation_id = conversation.id and newer.endpoint_id = conversation.endpoint_id
    join ${chatDeliveries} prior on prior.company_id = wake.company_id and prior.id = original.delivery_id
      and prior.conversation_id = conversation.id and prior.endpoint_id = conversation.endpoint_id
    where source.status = 'cancelled' and source.error_code = 'github_review_superseded'
      and source.runtime_mode = 'native' and source.native_issue_id = ${issueId}::uuid
      and source.runner_profile_json#>>'{remoteWorkspace,state}' = 'prepared'
      and source.result_json->'cancellation' @> '{"expected":true,"source":"control_plane","initiator":{"type":"system"}}'::jsonb
      and original.id = source.wakeup_request_id and original.kind = 'inbound_wakeup' and original.status = 'processed'
      and wake.company_id = source.company_id and wake.agent_id = source.agent_id and wake.requested_by_actor_type = 'user'
      and wake.requested_by_actor_id = replacement.payload->>'requestedByActorId'
      and wake.payload->>'issueId' = ${issueId}::text
      and replacement.kind = 'inbound_wakeup'
      and replacement.payload->>'agentId' = source.agent_id::text and replacement.payload->>'issueId' = ${issueId}::text
      and replacement.payload->>'commentId' = wake.payload->>'wakeCommentId'
      and conversation.issue_id = ${issueId}::uuid and conversation.endpoint_id = replacement.endpoint_id
      and replacement.payload->>'sessionGeneration' = conversation.session_generation::text
      and original.payload->>'sessionGeneration' = conversation.session_generation::text
      and newer.created_at > prior.created_at
      and newer.normalized_event#>>'{githubAutomatic,context,repositoryId}' = prior.normalized_event#>>'{githubAutomatic,context,repositoryId}'
      and newer.normalized_event#>>'{githubAutomatic,context,pullNumber}' = prior.normalized_event#>>'{githubAutomatic,context,pullNumber}'
    ${lock ? sql`order by wake.id for update of wake` : sql``}`;
  return sql`select id, siblings from (
      select candidates.*, count(*) filter (where witness) over () as choices,
        jsonb_agg(jsonb_build_object('id', id, 'head', head, 'independent', independent)) filter (where live)
          over (order by created_at, id rows between unbounded preceding and unbounded following) as siblings
      from (${candidates}) candidates
    ) reviews where witness and live and independent and case when source.result_json ? 'supersedingReviewWakeId'
      then id::text = source.result_json->>'supersedingReviewWakeId' else choices = 1 end`;
}

export function interruptionEligibility(input: { now: Date; companyId: SQL; issueId: SQL; sourceRunId: SQL; heldReview?: boolean }) {
  const since = sql`${new Date(input.now.getTime() - BACKLOG_CONTINUATION_MAX_AGE_MS).toISOString()}::timestamptz`;
  const source = (condition: SQL) => sql`exists (select 1 from ${heartbeatRuns} source where source.company_id = ${input.companyId}
    and source.id = ${sourceRunKey(input.sourceRunId)} and ${condition})`;
  const refusedLater = sql`held.company_id = source.company_id and held.id <> source.id and ${runOfTask("held", input.issueId)}
    and (held.created_at, held.id) > (source.created_at, source.id) and ${cancelledAtDispatch("held")}`;
  // Fork: a Retry bound to a saved chat request asks for that request, which has its own admission and stop proof. It is
  // no order to continue beside a run that may still be alive.
  // A turn that broke ends only when the server notices it. What a person wrote meanwhile waits unheard as well, so it counts from
  // the turn's start. After a Stop only a later message is a new order.
  const personAsked = source(sql`(exists (select 1 from ${agentWakeupRequests} retry where retry.company_id = source.company_id
      and retry.status = 'deferred_issue_execution' and retry.reason = 'task_retry' and retry.requested_by_actor_type = 'user'
      and not (coalesce(retry.payload->'taskRetry', '{}'::jsonb) ? 'queuedChatRequestId')
      and retry.run_id is null and retry.payload->>'issueId' = ${input.issueId}::text and retry.requested_at > source.finished_at)
    or exists (select 1 from ${heartbeatRuns} held where ${refusedLater}
      and held.context_snapshot->>'wakeReason' = 'task_retry' and held.finished_at > ${since})
    or exists (select 1 from ${agentWakeupRequests} person_wake where person_wake.company_id = source.company_id
      and person_wake.status = 'deferred_issue_execution' and person_wake.payload->>'issueId' = ${input.issueId}::text
      and person_wake.requested_at > case when source.status = 'cancelled' then source.finished_at
        else coalesce(source.started_at, source.created_at) end
      and not (coalesce(person_wake.payload->'taskRetry', '{}'::jsonb) ? 'queuedChatRequestId')
      and ${isPersonOwnWakeSql({ id: sql`person_wake.id`, companyId: sql`person_wake.company_id`,
        requestedByActorType: sql`person_wake.requested_by_actor_type`, payload: sql`person_wake.payload`,
        idempotencyKey: sql`person_wake.idempotency_key` })}))`);
  const systemRetriedSource = sql`(${continuationCauseIsSystemOwnedSql("source")}
    and coalesce(source.context_snapshot->>'wakeReason', '') <> 'task_retry' and not coalesce(source.context_snapshot ? 'explicitUserContinuation', false)
    and exists (select 1 from ${heartbeatRuns} held where ${refusedLater} and ${recoveryRunSql("held")}))`;
  // Saved-work recovery proved the run's unsaved files are permanently gone
  // (`source_unavailable`, use another strategy). The only way on is a fresh
  // run in a new workspace, which is exactly what Retry would do: a person
  // adds nothing, so the system takes that step itself (needed-retry is 0%).
  // Uncast keys, so the (company, task, evidence runId) index serves the lookup.
  const savedFilesLost = sql`exists (select 1 from ${issueRecoveryActions} lost where lost.company_id = source.company_id
    and lost.source_issue_id = ${input.issueId}
    and (lost.evidence->>'runId' = source.id::text or (lost.evidence->>'runId' is null and lost.evidence->>'sourceRunId' = source.id::text))
    and lost.evidence#>>'{systemRecovery,state}' = 'exhausted'
    and lost.evidence#>>'{systemRecovery,failure,code}' in (${sqlList(UNVERIFIABLE_SOURCE_CODES)})
    and lost.evidence#>>'{systemRecovery,failure,retryClass}' in (${sqlList(PERMANENT_SOURCE_RETRY_CLASSES)}))`;
  const setupFailedAfterWork = sql`(coalesce(source.result_json#>>'{executionRecovery,providerWorkStarted}', '') <> 'false'
    and source.error_code in (${sqlList(SETUP_FAILURE_CODES)})
    and exists (select 1 from ${issueRecoveryActions} saved where saved.company_id = source.company_id
      and saved.source_issue_id = ${input.issueId}
      and (saved.evidence->>'runId' = source.id::text or (saved.evidence->>'runId' is null and saved.evidence->>'sourceRunId' = source.id::text))
      and saved.evidence ?| array['workspaceRestoreRecovery', 'workspaceRestoreFailure', 'systemRecovery']
      and coalesce(saved.evidence#>>'{systemRecovery,state}', '') <> 'exhausted'))`;
  // Fork: only the held worker revalidates the superseding receipt under lock.
  const heldReview = input.heldReview
    ? sql`or (source.error_code = 'github_review_superseded' and exists (${supersedingReviewWakeSql(input.issueId)}))` : sql``;
  const recent = source(sql`(${continuesAutomaticallySql("source")} or ${systemRetriedSource}
      or (${continuationCauseIsSystemOwnedSql("source")} and (${savedFilesLost} or ${setupFailedAfterWork} ${heldReview})))
    and greatest(source.finished_at, (select max(held.finished_at) from ${heartbeatRuns} held where ${refusedLater})) > ${since}`);
  return { recent, personAsked };
}

// Fork: the end of a dependency can resume only the applied, agent-owned
// dependency decision. A trip through Backlog leaves the old id but changes
// the projected version. An edge alone is never authority to clear Blocked.
export async function dependencyOwnsBlock(tx: Db, issue: typeof issues.$inferSelect) {
  if (!issue.lastStatusDecisionId || !issue.blockedTransitionAt ||
      object(issue.unblockDescriptor?.owner).agentId !== issue.assigneeAgentId) return false;
  const [decision] = await tx.select({ id: statusDecisions.id }).from(statusDecisions).where(and(
    eq(statusDecisions.companyId, issue.companyId), eq(statusDecisions.issueId, issue.id),
    eq(statusDecisions.id, issue.lastStatusDecisionId), eq(statusDecisions.applicationState, "applied"),
    eq(statusDecisions.reasonCode, "durable_dependency_blocker_bound"), eq(statusDecisions.toStatus, "blocked"),
    sql`${statusDecisions.decisionJson}->>'projectedStatusVersion' = ${String(issue.statusVersion)}`));
  return Boolean(decision);
}

// Fork: the indexed listing and the locked decision use the same boundary.
// A delayed sweep, a stale receipt, or a later edit to a closed blocker is not input.
function blockerEndedAfterHold() {
  return sql<boolean>`exists (select 1 from ${issueRelations} edge
    join ${issues} blocker on blocker.company_id = edge.company_id and blocker.id = edge.issue_id
    where edge.company_id = ${issues.companyId} and edge.related_issue_id = ${issues.id} and edge.type = 'blocks'
      and blocker.status = 'done' and blocker.completed_at
        > greatest(${issueRecoveryActions.resolvedAt}, ${issues.blockedTransitionAt}, edge.created_at)
      and not exists (select 1 from ${issueRelations} pending join ${issues} other
        on other.id = pending.issue_id and other.company_id = pending.company_id
        where pending.company_id = edge.company_id and pending.related_issue_id = edge.related_issue_id
          and pending.type = 'blocks' and other.status <> 'done'))`;
}

function savedHoldWake(at: SQL, kind: "comment" | "answer") {
  const own = isPersonOwnWakeSql({ id: sql`${agentWakeupRequests.id}`, companyId: sql`${agentWakeupRequests.companyId}`,
    requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`, payload: sql`${agentWakeupRequests.payload}`,
    idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}` });
  const start = sql`(select coalesce(failed.started_at, failed.created_at) from ${heartbeatRuns} failed
    where failed.company_id = ${issues.companyId} and failed.id = ${sourceRunKey(heldRunIdSql())})`;
  return and(eq(agentWakeupRequests.companyId, issues.companyId), eq(agentWakeupRequests.agentId, issues.assigneeAgentId),
    sql`${agentWakeupRequests.status} = 'deferred_issue_execution'`, isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issues.id}::text`,
    sql`${agentWakeupRequests.payload}#>>'{executionWait,recoveryActionId}' = ${issueRecoveryActions.id}::text`,
    // Both the person's act and its receipt must be newer than the failed start.
    // Agent comments and rewritten messages retain the resolution boundary.
    kind === "answer" ? own : undefined,
    sql`least(${agentWakeupRequests.requestedAt}, ${at}) >
      ${kind === "answer" ? start : sql`case when ${own} then ${start} else ${issueRecoveryActions.resolvedAt} end`}`,
    sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`,
    sql`${agentWakeupRequests.payload}->'queuedCommentInterrupt' is null`,
    sql`${agentWakeupRequests.payload}->>'preDispatchInputOnly' is distinct from 'true'`,
    sql`${agentWakeupRequests.reason} = 'issue_commented'`);
}

function savedHoldComment() {
  return and(savedHoldWake(sql`${issueComments.createdAt}`, "comment"),
    sql`(${agentWakeupRequests.requestedByActorType} <> 'agent'
      or ${agentWakeupRequests.payload}#>>'{executionWait,reason}' = 'execution_recovery')`,
    eq(issueComments.companyId, issues.companyId), eq(issueComments.issueId, issues.id),
    eq(issueComments.id, canonicalExecutionUuid(sql`${agentWakeupRequests.payload}->>'commentId'`)),
    isNull(issueComments.deletedAt),
    sql`((${agentWakeupRequests.requestedByActorType} = 'user' and ${issueComments.authorType} = 'user'
      and ${issueComments.authorUserId} = ${agentWakeupRequests.requestedByActorId})
      or (${agentWakeupRequests.requestedByActorType} = 'agent' and ${issueComments.authorType} = 'agent'
      and ${issueComments.authorAgentId}::text = ${agentWakeupRequests.requestedByActorId}))`)!;
}

// The durable response and its wake must agree, both here and when pinning a writer.
export function matchesSavedAnswer() {
  return and(eq(issueThreadInteractions.resolvedByUserId, agentWakeupRequests.requestedByActorId),
    or(isNull(issueThreadInteractions.addresseeUserId), eq(issueThreadInteractions.addresseeUserId, agentWakeupRequests.requestedByActorId)),
    sql`${issueThreadInteractions.id}::text = ${agentWakeupRequests.payload}->>'interactionId'
      and ${issueThreadInteractions.kind} = ${agentWakeupRequests.payload}->>'interactionKind'
      and ${issueThreadInteractions.status} = ${agentWakeupRequests.payload}->>'interactionStatus'`);
}

function savedHoldAnswer() {
  return and(savedHoldWake(sql`${issueThreadInteractions.resolvedAt}`, "answer"), matchesSavedAnswer(),
    eq(issueThreadInteractions.companyId, issues.companyId), eq(issueThreadInteractions.issueId, issues.id),
    eq(issueThreadInteractions.kind, "ask_user_questions"), eq(issueThreadInteractions.status, "answered"),
    isNotNull(issueThreadInteractions.resolvedAt),
    sql`${agentWakeupRequests.idempotencyKey} = 'question-response:' || ${issueThreadInteractions.id}::text`)!;
}

// Fork: repeat the listing's checks under the issue and action locks.
export async function readSetupHoldInput(tx: Db, hold: typeof issueRecoveryActions.$inferSelect) {
  const scope = and(eq(issueRecoveryActions.companyId, hold.companyId), eq(issueRecoveryActions.id, hold.id),
    eq(issues.id, hold.sourceIssueId), eq(issues.companyId, hold.companyId));
  const [end] = await tx.select({ ended: blockerEndedAfterHold() }).from(issueRecoveryActions)
    .innerJoin(issues, eq(issues.id, issueRecoveryActions.sourceIssueId)).where(scope);
  const messages = await tx.select({ wakeId: agentWakeupRequests.id, id: issueComments.id,
    actor: issueComments.authorType, author: issueComments.authorUserId, createdAt: issueComments.createdAt,
    payload: agentWakeupRequests.payload })
    .from(issueRecoveryActions).innerJoin(issues, eq(issues.id, issueRecoveryActions.sourceIssueId))
    .innerJoin(agentWakeupRequests, eq(agentWakeupRequests.companyId, issues.companyId))
    .innerJoin(issueComments, savedHoldComment()).where(scope)
    .orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id)).for("update", { of: agentWakeupRequests });
  const answers = await tx.select({ wakeId: agentWakeupRequests.id, at: issueThreadInteractions.resolvedAt })
    .from(issueRecoveryActions).innerJoin(issues, eq(issues.id, issueRecoveryActions.sourceIssueId))
    .innerJoin(agentWakeupRequests, eq(agentWakeupRequests.companyId, issues.companyId))
    .innerJoin(issueThreadInteractions, savedHoldAnswer()).where(scope).for("update", { of: agentWakeupRequests });
  return { messages, answers, blockerEnded: end?.ended === true };
}

function resolvedSetupHoldSql() {
  return sql`(${issueRecoveryActions.cause} = 'native_continuation_requires_reconciliation'
    and ${issueRecoveryActions.status} = 'resolved' and ${issueRecoveryActions.outcome} = 'blocked'
    and ${issueRecoveryActions.resolvedAt} is not null
    and ${issueRecoveryActions.evidence}#>>'{automaticRecovery,replay}' = 'blocked'
    and exists (select 1 from ${heartbeatRuns} source where source.company_id = ${issues.companyId}
      and source.id = ${sourceRunKey(heldRunIdSql())} and source.runtime_mode = 'native'
      and (source.error_code = ${NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE}
        or (source.runner_profile_json#>>'{failedBeforeProviderTurn,schema}' = ${FAILED_BEFORE_PROVIDER_TURN_SCHEMA}
          and source.runner_profile_json#>>'{failedBeforeProviderTurn,cause}' = ${NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE}
          and source.runner_profile_json#>>'{failedBeforeProviderTurn,proof,source}' = 'runner_ledger'
          and source.runner_profile_json#>'{failedBeforeProviderTurn,proof,noProviderTurn}' = 'true'::jsonb
          and jsonb_typeof(source.runner_profile_json#>'{failedBeforeProviderTurn,proof,provenAt}') = 'string'))
      and ${noProviderTurnWork(sql`source.company_id`, sql`source.id`)}))`;
}

/** Fork: an answered turn's own save, spent by a provider outage (spentProviderSave), with a person's saved input behind it, whenever that
 * was written. With nobody waiting the hold is in no list: its files stay for a Retry. Neither is one whose task already went on. */
function spentSaveAwaitedSql() {
  const evidence = issueRecoveryActions.evidence;
  // Probe the source-run index for the decision on this hold. Older holds
  // can lack runId; the nested decision must still name this exact run.
  const runId = heldRunIdSql();
  return sql`coalesce(${issueRecoveryActions.cause} = 'native_workspace_sync_out_retry_exhausted'
    and ${evidence}#>>'{systemRecovery,state}' = 'exhausted'
    and ${evidence}#>>'{systemRecovery,failure,retryClass}' = 'retry_transient'
    and ${evidence}#>>'{systemRecovery,failure,code}' in ('export_interrupted', 'provider_unavailable')
    and ${evidence}#>>'{systemRecovery,freshAttemptRunId}' is null
    and exists (select 1 from ${agentWakeupRequests} asked where asked.company_id = ${issueRecoveryActions.companyId}
      and asked.status = 'deferred_issue_execution' and asked.requested_by_actor_type = 'user'
      and asked.payload->>'issueId' = ${issueRecoveryActions.sourceIssueId}::text)
    and exists (select 1 from ${heartbeatRuns} writer where writer.company_id = ${issueRecoveryActions.companyId}
      and writer.id = ${sourceRunKey(heldRunIdSql())} and writer.native_issue_id = ${issueRecoveryActions.sourceIssueId}
      and writer.runner_profile_json#>>'{remoteWorkspace,state}' = 'prepared')
    and not exists (select 1 from ${issueRecoveryActions} gone_on where gone_on.company_id = ${issueRecoveryActions.companyId}
      and gone_on.source_issue_id = ${issueRecoveryActions.sourceIssueId}
      and (gone_on.evidence->>'runId' = ${runId} or gone_on.evidence->>'runId' is null)
      and gone_on.evidence#>>'{freshContinuation,sourceRunId}' = ${runId}), false)`;
}

/** The backlog pass's eligibility: the one predicate its listing and its deadline query share. */
export function recentInterruptionSourceSql(now: Date) {
  const { recent, personAsked } = interruptionEligibility({ now, companyId: sql`${issueRecoveryActions.companyId}`,
    issueId: sql`${issueRecoveryActions.sourceIssueId}`,
    sourceRunId: heldRunIdSql(), heldReview: true });
  // An explicit Retry still has to follow resolution.
  return sql`(case when ${resolvedSetupHoldSql()} then (
    ${blockerEndedAfterHold()}
    or exists (select 1 from ${agentWakeupRequests}, ${issueThreadInteractions} where ${savedHoldAnswer()})
    or exists (select 1 from ${agentWakeupRequests}, ${issueComments} where ${savedHoldComment()}
      and (${issues.status} <> 'blocked' or ${issues.blockedTransitionAt} < ${issueRecoveryActions.resolvedAt}
        or ${agentWakeupRequests.requestedByActorType} = 'user'))
    or exists (select 1 from ${agentWakeupRequests} retry where retry.company_id = ${issues.companyId}
      and retry.agent_id = ${issues.assigneeAgentId} and retry.payload->>'issueId' = ${issues.id}::text
      and retry.status = 'deferred_issue_execution' and retry.run_id is null and retry.reason = 'task_retry'
      and retry.requested_by_actor_type = 'user' and retry.requested_at > ${issueRecoveryActions.resolvedAt}
      and retry.payload#>>'{taskRetry,sourceRunId}' = ${heldRunIdSql()}
      and retry.payload#>>'{taskRetry,initiatedBy}' is null))
    else ${recent} or ${personAsked} or ${spentSaveAwaitedSql()} end)`;
}

export async function runsAwaitingSystemContinuation(db: Db, companyId: string, issueIds: string[], runIds: string[],
  now = new Date()): Promise<Set<string>> {
  if (!issueIds.length || !runIds.length) return new Set();
  const rows = await db.select({ issueId: issueRecoveryActions.sourceIssueId, runId: sql<string>`${heldRunIdSql()}` })
    .from(issueRecoveryActions).innerJoin(issues, and(eq(issues.id, issueRecoveryActions.sourceIssueId),
      eq(issues.companyId, issueRecoveryActions.companyId)))
    .where(and(eq(issueRecoveryActions.companyId, companyId), inArray(issueRecoveryActions.sourceIssueId, issueIds),
      inArray(heldRunIdSql(), runIds), heldExecutionWhere(), interruptionEligibility({ now,
        companyId: sql`${issueRecoveryActions.companyId}`, issueId: sql`${issueRecoveryActions.sourceIssueId}`,
        sourceRunId: heldRunIdSql() }).recent,
      sql`coalesce(${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}', 'exact_recovery_pending') = 'exact_recovery_pending'`,
      sql`not exists (select 1 from ${issueThreadInteractions} question where question.company_id = ${issueRecoveryActions.companyId}
        and question.issue_id = ${issueRecoveryActions.sourceIssueId} and question.status = 'pending')`,
      sql`not exists (select 1 from ${issueApprovals} link join ${approvals} approval on approval.id = link.approval_id
        and approval.company_id = link.company_id where link.company_id = ${issueRecoveryActions.companyId}
        and link.issue_id = ${issueRecoveryActions.sourceIssueId} and approval.status in ('pending', 'revision_requested'))`));
  if (!rows.length) return new Set();
  const candidateIssueIds = [...new Set(rows.map(row => row.issueId))];
  const candidateRunIds = [...new Set(rows.map(row => row.runId))];
  const runKeys = candidateRunIds.filter(id => /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(id));
  if (!runKeys.length) return new Set();
  const [issueRows, runRows, holdRows] = await Promise.all([
    db.select().from(issues).where(and(eq(issues.companyId, companyId), inArray(issues.id, candidateIssueIds))),
    db.select({ id: heartbeatRuns.id, finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, runKeys))),
    db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId),
      inArray(issueRecoveryActions.sourceIssueId, candidateIssueIds), inArray(heldRunIdSql(), candidateRunIds))),
  ]);
  return new Set(rows.filter(row => {
    const issue = issueRows.find(candidate => candidate.id === row.issueId);
    const run = runRows.find(candidate => candidate.id === row.runId);
    if (!issue || !run) return false;
    if (issue.status !== "blocked") return true;
    const holds = holdRows.filter(hold => hold.sourceIssueId === row.issueId
      && (hold.evidence.runId === row.runId || hold.evidence.sourceRunId === row.runId));
    return failureOwnsBlock(holds, issue, run);
  }).map(row => `${row.issueId}:${row.runId}`));
}

/** Held reconciliation records of a task's latest unfinished run (joined to its task). */
/** R53: a run's own export hold resting on its workspace's Git state, with a person's deferred Retry
 * of that run. The fallback continues it only on that Retry's refused save (gitStateRetryReceipt). */
export function gitStateRetryHoldSql() {
  return and(eq(issueRecoveryActions.cause, "native_workspace_sync_out_retry_exhausted"),
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'exhausted'`,
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,failure,retryClass}' = 'user_action_required'`,
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,failure,cause,label}' in ('git_operation_in_progress', 'git_object_missing', 'git_repository_unreadable', 'unsupported_git_setting')`,
    sql`exists (select 1 from ${agentWakeupRequests} retry where retry.company_id = ${issueRecoveryActions.companyId}
      and retry.reason = 'task_retry' and retry.status = 'deferred_issue_execution' and retry.requested_by_actor_type = 'user'
      and retry.run_id is null and retry.payload->>'issueId' = ${issueRecoveryActions.sourceIssueId}::text
      and retry.payload#>>'{taskRetry,sourceRunId}' = ${issueRecoveryActions.evidence}->>'runId')`)!;
}

export function heldExecutionWhere(options: { includeActive?: boolean } = {}) {
  const noNewerRunFor = (issueMatch: SQL) => sql`not exists (select 1 from ${heartbeatRuns} newer
    where newer.company_id = source.company_id and newer.id <> source.id
      and ${issueMatch}
      and not ${endedBeforeStartingWorkSql("newer")}
      and (newer.status in ('queued', 'running', 'scheduled_retry') or (newer.created_at, newer.id) > (source.created_at, source.id)))`;
  return and(
      or(inArray(issueRecoveryActions.cause, [...EXECUTION_RECONCILIATION_CAUSES]), gitStateRetryHoldSql(), spentSaveAwaitedSql()),
      sql`${issueRecoveryActions.evidence}->'executionReconciliation' is null`,
      sql`${issueRecoveryActions.evidence}->'freshContinuation' is null`,
      sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId') is not null`,
      // Explicit predicate matching issue_recovery_actions_held_fresh_continuation_idx
      // so PostgreSQL always proves partial-index eligibility before joining issues.
      sql`(${issueRecoveryActions.status} in ('active', 'escalated')
        or ${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = 'blocked'
        or ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('scheduled', 'running', 'awaiting_evidence'))`,
      or(
        sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = 'blocked'`,
        and(sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
          sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('complete', 'exhausted')`),
        options.includeActive ? and(sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
          eq(issueRecoveryActions.kind, "active_run_watchdog")) : undefined,
        // Saved-work recovery still under way: checked so its bound is reached
        // (exact recovery keeps its first chance inside the fallback).
        sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('scheduled', 'running', 'awaiting_evidence')`,
      ),
      isNull(issueRecoveryActions.ownerUserId),
      sql`${issues.status} not in ('done', 'cancelled')`,
      sql`${issues.assigneeAgentId} is not null`,
      // Only the task's latest run, unfinished and still its assignee's: split
      // the cross-column OR into separate NOT EXISTS arms so each hits its own
      // (company_id, issue_id / native_issue_id / context_snapshot->>'issueId') index.
      sql`exists (select 1 from ${heartbeatRuns} source where source.company_id = ${issueRecoveryActions.companyId}
        and source.id = ${sourceRunKey(heldRunIdSql())}
        and source.status in ('failed', 'timed_out', 'interrupted', 'cancelled') and source.finished_at is not null
        and source.agent_id = ${issues.assigneeAgentId}
        and ${noNewerRunFor(sql`newer.native_issue_id = ${issues.id}`)}
        and ${noNewerRunFor(sql`newer.issue_id = ${issues.id}`)}
        and ${noNewerRunFor(sql`newer.context_snapshot->>'issueId' = ${issues.id}::text`)})`,
  )!;
}

export const heldRunIdSql = () => sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')`;
/** The recorded run id as the run's key: the same match as `id::text = text`, but an index lookup. */
export const sourceRunKey = (runId: SQL) => canonicalExecutionUuid(sql`(${runId})::text`);

/** Evidence key for the last check that did not continue (and when to check again). */
export const FRESH_CONTINUATION_CHECK_KEY = "freshContinuationCheck" as const;
/** Reason returned once consecutive non-progressing fresh continuations hit the circuit-breaker cap. */
export const FRESH_CONTINUATION_LIMIT_REACHED_REASON = "fresh_continuation_limit_reached" as const;

export async function rearmLimitReachedFreshContinuationChecks(
  tx: Db,
  input: { companyId: string; issueId: string },
  now = new Date(),
) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionDisposition);
  const rearmMatch = sql`(${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,reason}' = ${FRESH_CONTINUATION_LIMIT_REACHED_REASON} AND ${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}' IS NULL)`;
  const resolveMatch = sql`(${issueRecoveryActions.cause} = ${FRESH_CONTINUATION_LIMIT_REACHED_REASON} AND ${issueRecoveryActions.status} IN ('active', 'escalated'))`;
  const nowIso = now.toISOString();
  await tx.execute(sql`
    UPDATE ${issueRecoveryActions}
    SET
      evidence = CASE WHEN ${rearmMatch}
        THEN jsonb_set(${issueRecoveryActions.evidence}, '{freshContinuationCheck,nextCheckAt}', to_jsonb(${now.getTime()}::bigint))
        ELSE ${issueRecoveryActions.evidence}
      END,
      status = CASE WHEN ${resolveMatch} THEN 'resolved' ELSE ${issueRecoveryActions.status} END,
      outcome = CASE WHEN ${resolveMatch} THEN 'restored' ELSE ${issueRecoveryActions.outcome} END,
      resolved_at = CASE WHEN ${resolveMatch} THEN ${nowIso}::timestamptz ELSE ${issueRecoveryActions.resolvedAt} END,
      updated_at = CASE WHEN ${resolveMatch} THEN ${nowIso}::timestamptz ELSE ${issueRecoveryActions.updatedAt} END,
      resolution_note = CASE WHEN ${resolveMatch} THEN 'resumed_after_human_input' ELSE ${issueRecoveryActions.resolutionNote} END
    WHERE ${issueRecoveryActions.companyId} = ${input.companyId}
      AND ${issueRecoveryActions.sourceIssueId} = ${input.issueId}
      AND (${rearmMatch} OR ${resolveMatch})
  `);
}

/** Not yet checked, or due for another check (including capped holds re-armed by newer human input). */
export function freshContinuationCheckDue(now: Date) {
  return sql`(${issueRecoveryActions.evidence}->${FRESH_CONTINUATION_CHECK_KEY} is null
    or coalesce((${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}')::bigint, 9223372036854775807) <= ${now.getTime()}
    or (${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,reason}' = ${FRESH_CONTINUATION_LIMIT_REACHED_REASON}
      and ${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}' is null
      and (exists (select 1 from ${agentWakeupRequests} w where w.company_id = ${issueRecoveryActions.companyId}
          and w.requested_by_actor_type = 'user' and w.status <> 'cancelled'
          and w.payload->>'issueId' = ${issueRecoveryActions.sourceIssueId}::text
          and extract(epoch from w.requested_at) * 1000 > coalesce((${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,checkedAt}')::bigint, 0))
        or exists (select 1 from ${issueComments} c where c.company_id = ${issueRecoveryActions.companyId}
          and c.issue_id = ${issueRecoveryActions.sourceIssueId} and c.author_type = 'user' and c.deleted_at is null
          and extract(epoch from greatest(c.created_at, c.updated_at)) * 1000 > coalesce((${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,checkedAt}')::bigint, 0)))))`;
}
