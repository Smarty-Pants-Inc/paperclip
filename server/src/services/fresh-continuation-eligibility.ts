import { and, eq, gt, inArray, isNull, ne, or, sql, type SQL } from "drizzle-orm";
import { activityLog, agentWakeupRequests, approvals, chatActions, chatConversations, chatDeliveries, heartbeatRuns, issueApprovals, issueComments, issueRecoveryActions, issueRelations, issueThreadInteractions, issues,
  type Db } from "@paperclipai/db";
import { preDispatchResourceWaitSql, type HeartbeatRunSqlAlias } from "./pre-dispatch-execution-evidence.js";
import { EXECUTION_RECONCILIATION_CAUSES } from "@paperclipai/shared";
import { PERMANENT_SOURCE_RETRY_CLASSES, UNVERIFIABLE_SOURCE_CODES } from "./system-recovery-state.js";
import { RESTART_CLASS_FAILURE_CODES, SETUP_FAILURE_CODES, continuationCauseIsSystemOwnedSql, continuesAutomaticallySql,
  recoveryRunSql } from "./continuation-cause.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { holdOwnsBlockedStatus } from "./recovery-hold-blocked-status.js";
import { isPersonOwnWakeSql } from "./person-own-wake.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * The backlog pass continues a held record only when it is a recent
 * interruption: its source run ended within BACKLOG_CONTINUATION_MAX_AGE_MS
 * and ended with a restart, deploy, lease, process-loss or recovery-refusal
 * code. A dependency finished after a native failure is new work.
 * A configuration or provider failure, or anything else older, stays exactly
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

// A failed run's receipt may have landed on a sibling (even closed) action.
// Use it only as evidence of the block, never as another action to settle.
export async function failureStillOwnsBlock(db: Db, holds: BlockFacts["holds"], issue: typeof issues.$inferSelect,
  run: typeof heartbeatRuns.$inferSelect, blockers: string[]) {
  const original = failureOwnsBlock(holds, issue, run);
  if (run.runtimeMode !== "native") return original;
  // Keep the exact-version checks for the other receipt families unchanged.
  if (original && holds.some(h => h.evidence.workspaceFinalizationBlock !== undefined ||
      h.evidence.nativeBootstrapFailureBlock !== undefined || h.evidence.legacyCancellationBlock !== undefined)) return true;
  if (issue.unblockDescriptor) return false;
  const receipts = await db.select({ version: sql<unknown>`${issueRecoveryActions.evidence}#>'{nativeFailureBlock,statusVersion}'` })
    .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, issue.companyId),
      eq(issueRecoveryActions.sourceIssueId, issue.id), sql`${issueRecoveryActions.evidence}#>>'{nativeFailureBlock,runId}' = ${run.id}`));
  if (!receipts.length) return original;
  const versions = new Set(receipts.map(r => r.version).filter(v => typeof v === "number" && Number.isSafeInteger(v) && v >= 0));
  if (versions.has(issue.statusVersion)) return true;
  if (!blockers.length || !versions.size || !Number.isSafeInteger(issue.statusVersion) || !run.finishedAt) return false;
  // An edited list is a hand-off only if it names work that was still open when the run failed.
  const [handedOff] = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, issue.companyId),
    inArray(issues.id, blockers), or(ne(issues.status, "done"), gt(issues.completedAt, run.finishedAt)))).limit(1);
  if (!handedOff) return false;

  // Walk versions, not timestamps: simultaneous edits can share a clock tick.
  const edits = await db.select({ details: activityLog.details, actor: activityLog.actorType, agent: activityLog.agentId })
    .from(activityLog).where(and(eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"),
      eq(activityLog.entityId, issue.id), eq(activityLog.action, "issue.updated"),
      sql`${activityLog.details}#>'{changes,statusVersion}' is not null`));
  const byVersion = new Map<number, typeof edits[number] | null>();
  for (const edit of edits) {
    const { to } = object(object(edit.details?.changes).statusVersion);
    if (typeof to === "number") byVersion.set(to, byVersion.has(to) ? null : edit);
  }
  for (let version = issue.statusVersion; !versions.has(version); version--) {
    const edit = byVersion.get(version);
    if (!edit?.details) return false;
    const { status, blockedByIssueIds: ids, unblockDescriptor } = edit.details;
    const changes = object(edit.details.changes);
    if (object(changes.statusVersion).from !== version - 1 || changes.status || changes.assigneeAgentId ||
        changes.assigneeUserId || changes.unblockDescriptor || unblockDescriptor || (status !== undefined && status !== "blocked"))
      return false;
    // A removal can be intermediate. Children and /dependencies can then
    // change the locked task's links without changing its status version.
    if (Array.isArray(ids) && (ids.length || status === undefined)) continue;
    if (ids !== undefined || changes.blockedByIssueIds || status !== "blocked" ||
        edit.actor !== "agent" || edit.agent !== run.agentId) return false;
  }
  return true;
}

// Only a dependency completed after the failure can refresh an old interruption. The
// link's own date says nothing: saving the list writes every link anew. This is a
// candidate filter; the receipt, history and readiness are rechecked under the task lock.
function completedHandoff(companyId: SQL, issueId: SQL, sourceId: SQL, checkedVersion?: SQL) {
  return sql`exists (select 1 from ${issues} task
    join ${heartbeatRuns} failed on failed.company_id = task.company_id and failed.id = ${sourceRunKey(sourceId)}
    join ${issueRecoveryActions} note on note.company_id = task.company_id and note.source_issue_id = task.id
    where task.company_id = ${companyId} and task.id = ${issueId} and task.status = 'blocked'
      ${checkedVersion ? sql`and ${checkedVersion} is distinct from to_jsonb(task.status_version)` : sql``}
      and task.unblock_descriptor is null and note.evidence#>>'{nativeFailureBlock,runId}' = ${sourceId}::text
      and jsonb_typeof(note.evidence#>'{nativeFailureBlock,statusVersion}') = 'number'
      and note.evidence#>'{nativeFailureBlock,statusVersion}' <= to_jsonb(task.status_version)
      and (select bool_and(blocker.status = 'done') and bool_or(blocker.completed_at > failed.finished_at)
        from ${issueRelations} edge
        join ${issues} blocker on blocker.company_id = task.company_id and blocker.id = edge.issue_id
        where edge.company_id = task.company_id and edge.related_issue_id = task.id and edge.type = 'blocks'))`;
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

export function interruptionEligibility(input: { now: Date; companyId: SQL; issueId: SQL; sourceRunId: SQL; heldReview?: boolean; handoff?: boolean }) {
  const since = sql`${new Date(input.now.getTime() - BACKLOG_CONTINUATION_MAX_AGE_MS).toISOString()}::timestamptz`;
  const source = (condition: SQL) => sql`exists (select 1 from ${heartbeatRuns} source where source.company_id = ${input.companyId}
    and source.id = ${sourceRunKey(input.sourceRunId)} and ${condition})`;
  const refusedLater = sql`held.company_id = source.company_id and held.id <> source.id and ${runOfTask("held", input.issueId)}
    and (held.created_at, held.id) > (source.created_at, source.id) and ${cancelledAtDispatch("held")}`;
  const personAsked = source(sql`(exists (select 1 from ${agentWakeupRequests} retry where retry.company_id = source.company_id
      and retry.status = 'deferred_issue_execution' and retry.reason = 'task_retry' and retry.requested_by_actor_type = 'user'
      and retry.run_id is null and retry.payload->>'issueId' = ${input.issueId}::text and retry.requested_at > source.finished_at)
    or exists (select 1 from ${heartbeatRuns} held where ${refusedLater}
      and held.context_snapshot->>'wakeReason' = 'task_retry' and held.finished_at > ${since})
    or exists (select 1 from ${agentWakeupRequests} person_wake where person_wake.company_id = source.company_id
      and person_wake.status = 'deferred_issue_execution' and person_wake.payload->>'issueId' = ${input.issueId}::text
      and person_wake.requested_at > source.finished_at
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
  const handoff = input.handoff
    ? sql`or (source.runtime_mode = 'native' and ${completedHandoff(sql`source.company_id`, input.issueId, sql`source.id`)})` : sql``;
  const recent = source(sql`(${continuesAutomaticallySql("source")} or ${systemRetriedSource}
      or (${continuationCauseIsSystemOwnedSql("source")} and (${savedFilesLost} or ${setupFailedAfterWork} ${heldReview})))
    and (greatest(source.finished_at, (select max(held.finished_at) from ${heartbeatRuns} held where ${refusedLater})) > ${since}
      ${handoff})`);
  return { recent, personAsked };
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
    sourceRunId: heldRunIdSql(), heldReview: true, handoff: true });
  return sql`(${recent} or ${personAsked} or ${spentSaveAwaitedSql()})`;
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
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,failure,cause,label}' in ('git_operation_in_progress', 'unsupported_git_setting')`,
    sql`exists (select 1 from ${agentWakeupRequests} retry where retry.company_id = ${issueRecoveryActions.companyId}
      and retry.reason = 'task_retry' and retry.status = 'deferred_issue_execution' and retry.requested_by_actor_type = 'user'
      and retry.run_id is null and retry.payload->>'issueId' = ${issueRecoveryActions.sourceIssueId}::text
      and retry.payload#>>'{taskRetry,sourceRunId}' = ${issueRecoveryActions.evidence}->>'runId')`)!;
}

export function heldExecutionWhere(options: { includeActive?: boolean } = {}) {
  return and(
      or(inArray(issueRecoveryActions.cause, [...EXECUTION_RECONCILIATION_CAUSES]), gitStateRetryHoldSql(), spentSaveAwaitedSql()),
      sql`${issueRecoveryActions.evidence}->'executionReconciliation' is null`,
      sql`${issueRecoveryActions.evidence}->'freshContinuation' is null`,
      sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId') is not null`,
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
      // Only the task's latest run, unfinished and still its assignee's: other
      sql`exists (select 1 from ${heartbeatRuns} source where source.company_id = ${issueRecoveryActions.companyId}
        and source.id = ${sourceRunKey(heldRunIdSql())}
        and source.status in ('failed', 'timed_out', 'interrupted', 'cancelled') and source.finished_at is not null
        and source.agent_id = ${issues.assigneeAgentId}
        and not exists (select 1 from ${heartbeatRuns} newer where newer.company_id = source.company_id and newer.id <> source.id
          and (newer.native_issue_id = ${issues.id} or newer.issue_id = ${issues.id} or newer.context_snapshot->>'issueId' = ${issues.id}::text)
          and not ${endedBeforeStartingWorkSql("newer")}
          and (newer.status in ('queued', 'running', 'scheduled_retry') or (newer.created_at, newer.id) > (source.created_at, source.id))))`,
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
    or ((${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}' = 'dependency_wait'
        or ${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,reason}' = 'blocked_by_another_decision')
      and ${completedHandoff(sql`${issueRecoveryActions.companyId}`, sql`${issueRecoveryActions.sourceIssueId}`, heldRunIdSql(),
        sql`${issueRecoveryActions.evidence}#>'{freshContinuationCheck,checkedBlockVersion}'`)})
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
