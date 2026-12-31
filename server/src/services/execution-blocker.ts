import { isPreDispatchReviewWait } from "./pre-dispatch-review-wait.js";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { preDispatchExecutionWaitRecoveryActionPredicate } from "./pre-dispatch-execution-wait.js";
import { effectiveReconciliationHoldPredicate } from "./pre-dispatch-execution-evidence.js";
import {
  classifyCandidateAction,
  isOwnNativeResume,
  legacyShutdownBeforeDispatchExclusionSql,
  neverStartedDispatchCancellationExclusionSql,
  restoreHoldCandidateSql,
  verifyCandidateRecoveryActions,
} from "./execution-blocker-candidates.js";
export { restoreHoldCandidateSql };
import {
  blockerBoundaryCommentsStatement,
  blockerChatBindingsStatements,
  blockerExportLeasesStatement,
  blockerIssuesStatements,
  blockerNativeRunsStatement,
  blockerResetCommentsStatement,
  blockerRunsStatements,
  blockerSavedCommentsStatement,
  blockerWakeupsStatements,
  cancelledNativeFinalizationsStatement,
  candidateRecoveryActionsStatements,
  type BlockerAction,
  type BlockerIssue,
  type BlockerRun,
} from "./execution-blocker-queries.js";
import { and, not, or, sql, type SQL } from "drizzle-orm";
import { conversationRecoveryActionPredicate, getConversationOwnershipBlocker, listConversationOwnershipBlockers } from "./conversation-continuation.js";
import { agentWakeupRequests, environmentLeases, heartbeatRunEvents, heartbeatRuns, issues, issueRecoveryActions, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults, statusDecisions, workspaceOperations, type Db } from "@paperclipai/db";
import { canContinueCancelledRun, readRunCancellation, userStopBoundaryAt } from "./run-cancellation.js";
import { cancelledNativeStartupRunIds } from "./cancelled-native-startup.js";
import { heldRetryOffersRetry, resolveHeldTaskRetryRefusals } from "./task-retry-eligibility.js";
import { readRunFailureCause, withoutSqlStatementText, type ExecutionBlocker } from "@paperclipai/shared";
import { hasRequiredWorkspaceRecovery, LEGACY_WORKSPACE_RECOVERY_SCHEMA, nativeRunHasNoWorkspaceAccess } from "./workspace-restore-recovery-state.js";
import { NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES, unreconciledNativeExportPredicate } from "./native-runtime/native-workspace-reconstruction.js";
import {
  ABANDONED_WORKSPACE_FILES_PARKED_KEY,
  hasRecoveredCleanupStopReceipt,
  hasRemoteTerminationReceipt,
  hasStoppedEphemeralPluginTaskCleanupReceipt,
  remoteExecutionHasStopped,
} from "./remote-execution-termination.js";
import { inUuidArray } from "../database-id-filter.js";
import { readNativeWorkspaceSyncReference } from "./native-runtime/native-workspace-sync.js";
import { completedWorkspaceRecoveryCondition, recoveredWorkMessage, savedWorkOffersRetry, verifiedWorkspaceRepairRunIds, workspaceRecoveryDisplay } from "./workspace-recovery-receipt.js";
import { heldRecoveryStopAt } from "./held-recovery-stop-at.js";
import { readSystemRecovery, SYSTEM_RECOVERY_WINDOW_MS } from "./system-recovery-state.js";
import { nativeManualAdmissionHoldMatches, nativeManualAdmissionHoldsExecution } from "./native-runtime/native-runner-ownership.js";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "./native-local-process-stop.js";
import { NATIVE_CLEANUP_SETTLING_MESSAGE, NATIVE_SESSION_CLEANUP_QUARANTINED } from "./native-runtime/completed-turn-cleanup.js";
import { EXECUTION_FINALIZATION_DEADLINE_EXCEEDED, EXECUTION_FINALIZATION_DEADLINE_MESSAGE } from "./execution-control-deadline.js";
import { NATIVE_HUMAN_SELF_HANDOFF_KEY } from "./native-runtime/native-human-self-handoff.js";
import { AGENT_LIFECYCLE_STOP_REASON, AGENT_PAUSE_STOP_REASON, isCompanyEmergencyStop, isManualOnlyPauseStop, isRunCutByPause } from "./governance-pause-stop.js";
import { withoutSupersededLostFilesHolds } from "./superseded-lost-files-hold.js";

const sqlStringList = (values: readonly string[]) =>
  sql.join(values.map((value) => sql.raw(`'${value.replaceAll("'", "''")}'`)), sql`, `);
const sqlStringLiteral = (value: string) => sql.raw(`'${value.replaceAll("'", "''")}'`);

/** Appended when the person can retry the stopped run on this task. */
export const EXECUTION_BLOCKER_PERSON_RETRY_ACTION =
  "A person can use Retry on this task, or send it a new message, to continue once the previous execution has stopped. Agents cannot retry it for them.";

/** SQL predicate for environment leases whose runtime or cleanup ownership has not settled. */
function uncleanedEnvironmentLeaseCondition() {
  return sql`((${environmentLeases.releasedAt} IS NULL AND NOT COALESCE(
      ${environmentLeases.status} = 'retained' AND ${environmentLeases.leasePolicy} = 'reuse_by_environment'
        AND ${environmentLeases.cleanupStatus} = 'success', false))
    OR ${environmentLeases.status} IN ('active', 'pending_cleanup') OR ${environmentLeases.cleanupStatus} = 'failed'
    OR COALESCE(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') <> 'false'
    OR (${heartbeatRuns.runtimeMode} = 'native' AND NOT COALESCE(
      (${environmentLeases.status} IN ('released', 'expired', 'failed')
        AND ${environmentLeases.releasedAt} IS NOT NULL AND (${environmentLeases.cleanupStatus} = 'success'
          OR (${environmentLeases.cleanupStatus} IS NULL AND (
            (${environmentLeases.provider} = 'local' AND ${environmentLeases.providerLeaseId} IS NULL)
            OR (${environmentLeases.provider} = 'ssh' AND ${environmentLeases.metadata}->>'driver' = 'ssh'
              AND ${environmentLeases.providerLeaseId} LIKE 'ssh://%')))))
      OR (${environmentLeases.status} = 'retained' AND ${environmentLeases.leasePolicy} = 'reuse_by_environment'
        AND ${environmentLeases.cleanupStatus} = 'success'), false)))`;
}

/** A native run whose turn or workspace is still being finished, on the run row that the query reads. */
function nativeTurnPendingSql(companyId: string, except: SQL = sql``): SQL {
  return sql`(EXISTS (SELECT 1 FROM ${nativeRunFinalizations}
      WHERE ${nativeRunFinalizations.companyId} = ${companyId} AND ${nativeRunFinalizations.runId} = ${heartbeatRuns.id}
        AND (${nativeRunFinalizations.leaseOwner} IS NOT NULL
          OR ${nativeRunFinalizations.phase} NOT IN ('committed', 'applied', 'terminal_failure'))
        ${except})
    OR ${heartbeatRuns.runnerProfileJson}->>'nativeWorkspaceFinalizationOwner' IS NOT NULL)`;
}

/** The run's turn has ended and nobody is finishing it. Its result need not be committed. A turn whose recovery gave up
 * without a result has not ended until its execution is proven stopped, the same hold as in `pendingRunCleanupRunIds`. Here
 * a confirmed stop is a proof also when a later run had taken the sandbox over: a Retry asks this only to leave it. */
export async function nativeTurnEnded(db: Db, companyId: string, runId: string): Promise<boolean> {
  return await nativeTurnState(db, companyId, runId) === "ended";
}

/** `gave_up`: nobody finishes that turn any more, and its execution is not proven stopped. */
export async function nativeTurnState(db: Db, companyId: string, runId: string): Promise<"ended" | "gave_up" | "pending"> {
  const rows = await db.execute<{ ended: boolean }>(sql`SELECT (NOT ${nativeTurnPendingSql(companyId)}
      AND EXISTS (SELECT 1 FROM ${nativeRunFinalizations} WHERE ${nativeRunFinalizations.companyId} = ${companyId}
        AND ${nativeRunFinalizations.runId} = ${heartbeatRuns.id})) AS ended
    FROM ${heartbeatRuns} WHERE ${heartbeatRuns.companyId} = ${companyId} AND ${heartbeatRuns.id} = ${runId}`);
  if (rows[0]?.ended !== true) return "pending";
  return !await nativeManualAdmissionHoldsExecution(db, { companyId, runId })
    || await remoteExecutionHasStopped(db, companyId, runId, { acceptStopped: true }) ? "ended" : "gave_up";
}

/**
 * Batched cleanup-pending check for predecessor runs in one company. Preserves the
 * `hasPendingRunCleanup` predicate in one fixed-arity SQL pass without `SELECT *`.
 */
export async function pendingRunCleanupRunIds(
  db: Db, companyId: string, runIds: readonly string[],
  options?: { ignoreHeldReusableLease?: boolean; ignoreUnconfirmedStop?: boolean },
): Promise<Set<string>> {
  const uniqueIds = [...new Set(runIds)], pending = new Set<string>();
  if (uniqueIds.length === 0) return pending;

  type ProjectedLease = {
    id: string; companyId: string; heartbeatRunId: string | null; leasePolicy: string; status: string;
    releasedAt: unknown; cleanupStatus: string | null; provider: string | null; providerLeaseId: string | null;
    metadata: Record<string, unknown> | null;
  };
  type ProjectedManualHoldOwner = Parameters<typeof nativeManualAdmissionHoldMatches>[1];

  // The queue's claim of a continuation of a succeeded run leaves out the lease that run kept
  // retained for reuse (see hasPendingRunCleanup), and nothing else.
  const uncleanedLeaseSql = options?.ignoreHeldReusableLease
    ? sql`(${uncleanedEnvironmentLeaseCondition()} AND NOT (${environmentLeases.releasedAt} IS NULL
      AND ${environmentLeases.status} = 'retained' AND ${environmentLeases.leasePolicy} = 'reuse_by_environment'
      AND COALESCE(${environmentLeases.cleanupStatus}, 'success') = 'success'
      AND COALESCE(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') = 'false'))`
    : options?.ignoreUnconfirmedStop
      ? sql`(${uncleanedEnvironmentLeaseCondition()} AND NOT (${environmentLeases.status} = 'pending_cleanup' AND ${environmentLeases.leasePolicy} = 'reuse_by_environment'))`
    : uncleanedEnvironmentLeaseCondition();
  const directPendingSql = nativeTurnPendingSql(companyId,
    options?.ignoreHeldReusableLease ? sql`AND NOT ${recordedFinalizationErrorOnlyCondition()}` : sql``);
  const manualHoldWhereSql = sql`${heartbeatRuns.runtimeMode} = 'native'
    AND ${nativeRunFinalizations.companyId} = ${heartbeatRuns.companyId} AND ${nativeRunFinalizations.runId} = ${heartbeatRuns.id}
    AND ${nativeRunFinalizations.issueId} = ${heartbeatRuns.nativeIssueId} AND ${nativeRunFinalizations.phase} = 'terminal_failure'
    AND ${nativeRunFinalizations.failureCode} IN ('native_restart_recovery_blocked', 'native_retry_cancelled')
    AND ${nativeRunFinalizations.resultId} IS NULL`;
  const leaseExistsSql = sql`EXISTS (SELECT 1 FROM ${environmentLeases}
    WHERE ${environmentLeases.companyId} = ${companyId} AND ${environmentLeases.heartbeatRunId} = ${heartbeatRuns.id} AND ${uncleanedLeaseSql})`;

  // Missing or clean predecessor rows return 0 rows (invariants 3 and 7).
  const rows = await db.execute<{
    id: string; directPending: boolean; uncleanedLeases: ProjectedLease[]; manualHold: ProjectedManualHoldOwner | null;
  }>(sql`
    SELECT ${heartbeatRuns.id} AS id, (${directPendingSql}) AS "directPending",
      COALESCE((SELECT jsonb_agg(jsonb_build_object(
          'id', ${environmentLeases.id}, 'companyId', ${environmentLeases.companyId},
          'heartbeatRunId', ${environmentLeases.heartbeatRunId}, 'leasePolicy', ${environmentLeases.leasePolicy},
          'status', ${environmentLeases.status}, 'releasedAt', ${environmentLeases.releasedAt},
          'cleanupStatus', ${environmentLeases.cleanupStatus}, 'provider', ${environmentLeases.provider},
          'providerLeaseId', ${environmentLeases.providerLeaseId},
          'metadata', jsonb_strip_nulls(jsonb_build_object(
            'workspaceRecoveryCleanup', ${environmentLeases.metadata}->'workspaceRecoveryCleanup',
            ${ABANDONED_WORKSPACE_FILES_PARKED_KEY}::text, ${environmentLeases.metadata}->${ABANDONED_WORKSPACE_FILES_PARKED_KEY}::text,
            'runnerTaskLease', ${environmentLeases.metadata}->'runnerTaskLease',
            'runnerTaskExecutionStopped', ${environmentLeases.metadata}->'runnerTaskExecutionStopped',
            'remoteExecutionTermination', ${environmentLeases.metadata}->'remoteExecutionTermination'))))
        FROM ${environmentLeases} WHERE ${environmentLeases.companyId} = ${companyId}
          AND ${environmentLeases.heartbeatRunId} = ${heartbeatRuns.id} AND ${uncleanedLeaseSql}), '[]'::jsonb) AS "uncleanedLeases",
      (SELECT jsonb_build_object(
          'runId', ${nativeRunFinalizations.runId}, 'companyId', ${nativeRunFinalizations.companyId},
          'issueId', ${nativeRunFinalizations.issueId}, 'phase', ${nativeRunFinalizations.phase},
          'resultId', ${nativeRunFinalizations.resultId}, 'failureCode', ${nativeRunFinalizations.failureCode},
          'failureDetail', jsonb_build_object('systemRecovery', ${nativeRunFinalizations.failureDetail}->'systemRecovery'))
        FROM ${nativeRunFinalizations} WHERE ${manualHoldWhereSql} LIMIT 1) AS "manualHold"
    FROM ${heartbeatRuns} WHERE ${heartbeatRuns.companyId} = ${companyId} AND ${inUuidArray(heartbeatRuns.id, uniqueIds)}
      AND (${directPendingSql} OR ${leaseExistsSql} OR EXISTS (SELECT 1 FROM ${nativeRunFinalizations} WHERE ${manualHoldWhereSql}))`);

  const manualHoldChecks: string[] = [];
  for (const row of rows) {
    if (row.directPending) { pending.add(row.id); continue; }
    const hasBlockingLease = (row.uncleanedLeases ?? []).some(
      (lease) => !(hasRecoveredCleanupStopReceipt(lease) || hasStoppedEphemeralPluginTaskCleanupReceipt(lease)),
    );
    if (hasBlockingLease) pending.add(row.id);
    else if (row.manualHold && nativeManualAdmissionHoldMatches({ companyId, runId: row.id }, row.manualHold)) manualHoldChecks.push(row.id);
  }
  if (manualHoldChecks.length > 0) {
    const stillHeld = await Promise.all(manualHoldChecks.map(async (id) => (await remoteExecutionHasStopped(db, companyId, id)) ? null : id));
    for (const runId of stillHeld) if (runId) pending.add(runId);
  }
  return pending;
}

/**
 * A finished run's finalization that only waits for a new action path: its
 * status decision is applied and records the finalization error the row
 * carries, its workspace finalize succeeded, and no finalizer holds it. The
 * continuation of that run is the action path it waits for, so holding the
 * continuation on this row strands both (each waits for the other).
 */
function recordedFinalizationErrorOnlyCondition(): SQL {
  return sql`(${nativeRunFinalizations.phase} = 'retryable_failure'
    AND ${nativeRunFinalizations.leaseOwner} IS NULL
    AND ${nativeRunFinalizations.failureCode} IS NOT NULL
    AND ${nativeRunFinalizations.failureCode} <> 'workspace_finalization_failed'
    AND EXISTS (SELECT 1 FROM ${statusDecisions}
      WHERE ${statusDecisions.id} = ${nativeRunFinalizations.decisionId}
        AND ${statusDecisions.companyId} = ${nativeRunFinalizations.companyId}
        AND ${statusDecisions.issueId} = ${nativeRunFinalizations.issueId}
        AND ${statusDecisions.runId} = ${nativeRunFinalizations.runId}
        AND ${statusDecisions.applicationState} = 'applied'
        AND ${statusDecisions.decisionJson}->'effects' @> jsonb_build_array(jsonb_build_object(
          'kind', 'record_finalization_error', 'cause', ${nativeRunFinalizations.failureCode}::text)))
    AND EXISTS (SELECT 1 FROM ${workspaceOperations}
      WHERE ${workspaceOperations.companyId} = ${nativeRunFinalizations.companyId}
        AND ${workspaceOperations.issueId} = ${nativeRunFinalizations.issueId}
        AND ${workspaceOperations.heartbeatRunId} = ${nativeRunFinalizations.runId}
        AND ${workspaceOperations.phase} = 'workspace_finalize' AND ${workspaceOperations.status} = 'succeeded'))`;
}

/**
 * `ignoreHeldReusableLease` is for one caller, the queue's claim of a run that
 * continues a SUCCEEDED run which is not the task's execution owner. It leaves
 * out one kind of lease row and nothing else: a `reuse_by_environment` lease
 * the run kept as `retained` (not released) with no cleanup pending, failed or
 * in flight. The task's next run can take that box over. An `active` lease
 * still holds: the next run never takes over another run's active lease, and
 * the run's own settlement releases it. Every other hold stays: the
 * manual-admission hold, the finalization owner, an owned or open finalization
 * row (except one that only records a finalization error and waits for this
 * continuation, see recordedFinalizationErrorOnlyCondition), and any lease in
 * `pending_cleanup`, with a pending or failed cleanup, or with a cleanup in flight.
 * Fork: `ignoreUnconfirmedStop` leaves out a reusable sandbox whose stop was ordered and isn't confirmed: nobody gets it until it is.
 */
export async function hasPendingRunCleanup(db: Db, companyId: string, runId: string, options?: {
  ignoreHeldReusableLease?: boolean; ignoreUnconfirmedStop?: boolean;
}): Promise<boolean> {
  return (await pendingRunCleanupRunIds(db, companyId, [runId], options)).has(runId);
}

const restoreHoldCausesSql = sql.join(
  NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES.map((cause) => sql.raw(`'${cause.replaceAll("'", "''")}'`)),
  sql`, `,
);
const legacyWorkspaceRecoverySchemaSql = sql.raw(`'${LEGACY_WORKSPACE_RECOVERY_SCHEMA.replaceAll("'", "''")}'`);

/** Resolved recovery bookkeeping can still carry an effective no-replay hold. */
export function executionBlockerPredicate() {
  return and(
    not(conversationRecoveryActionPredicate()!),
    not(preDispatchExecutionWaitRecoveryActionPredicate()),
    not(legacyShutdownBeforeDispatchExclusionSql()),
    not(neverStartedDispatchCancellationExclusionSql()),
    or(unreconciledNativeExportPredicate(), effectiveReconciliationHoldPredicate()),
  );
}

export function nativeExecutionRecoveryActionPredicate() {
  return sql`exists (select 1 from ${heartbeatRuns}
    where ${heartbeatRuns.companyId} = ${issueRecoveryActions.companyId}
      and ${heartbeatRuns.id} = ${canonicalExecutionUuid(sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')`)}
      and ${heartbeatRuns.runtimeMode} = 'native')`;
}

// Exact runner startup lifecycle events (event-v3 schema): they open no turn.
// Every other runner-sourced event counts as provider work, so a new, unlisted
// or turn-scoped event (for example workspace.diff.recorded or a session goal)
// keeps the hold (fail closed). Server-side records without a source event
// (spans, process identity, lifecycle) count only when they name turn or
// provider work.
export const PROVIDER_STARTUP_EVENT_TYPES = ["harness.starting", "harness.ready", "harness.diagnostic", "harness.exited",
  "session.starting", "session.started", "session.resuming", "session.resumed", "session.reconciled", "session.updated",
  "session.capabilities.updated", "session.closed", "session.failed", "workspace.ready", "runtime.phase.changed",
  "runtime.activity.recorded", "provider.notice.recorded", "auth.credentials.updated", "run.attached", "run.detached",
  "mcp_app.discovered", "mcp_app.initializing", "mcp_app.ready", "mcp_app.resource.resolved",
  "mcp_app.host_context.changed", "mcp_app.teardown", "mcp_app.failed"] as const;
const SERVER_TURN_WORK_EVENT_PREFIXES = ["turn.", "item.", "tool.", "semantic_tool.", "run.result."] as const;
const SERVER_TURN_WORK_EVENT_TYPES = ["provider.event", "provider.rpc_result"] as const;

const anyPrefix = (eventType: SQL, prefixes: readonly string[]) =>
  sql.join(prefixes.map(prefix => sql`starts_with(${eventType}, ${sqlStringLiteral(prefix)})`), sql` or `);
const anyType = (eventType: SQL, types: readonly string[]) =>
  sql`${eventType} in (${sqlStringList(types)})`;

/** SQL truth for an event row (alias columns) that may prove provider turn work. */
export function providerTurnWorkEventCondition(eventType: SQL, sourceEventId: SQL) {
  return sql`((${sourceEventId} is not null and not ${anyType(eventType, PROVIDER_STARTUP_EVENT_TYPES)})
    or ${anyType(eventType, SERVER_TURN_WORK_EVENT_TYPES)} or ${anyPrefix(eventType, SERVER_TURN_WORK_EVENT_PREFIXES)})`;
}

/**
 * A person's manual Pause (and no other hold, as isManualOnlyPauseStop) that
 * stopped the run while it was still being prepared. The executor had no
 * startup or session to stop, so its acknowledgement names no provider handle;
 * preparation then settled without handing off to native execution, no Runner
 * process was ever requested, no controller ever claimed the run, and its
 * leases are settled. The Pause saved the run's unsent input for the Resume
 * (native-predispatch-input.ts).
 */
function manualPauseBeforeRunnerCondition() {
  const pause = sql`stopped.result_json->'pauseStop'`;
  return sql`(stopped.result_json->'nativeCancellation'->'dispatched' = 'false'::jsonb
    and stopped.result_json#>>'{startupCancellation,requestedAt}' is not null
    and stopped.result_json#>>'{cancellation,source}' = 'control_plane'
    and stopped.result_json#>>'{cancellation,initiator,type}' = 'system'
    and stopped.result_json#>'{cancellation,expected}' = 'true'::jsonb
    and ((stopped.result_json#>>'{cancellation,reason}' = ${AGENT_PAUSE_STOP_REASON} and not coalesce(${pause} ? 'holds', false))
      or (stopped.result_json#>>'{cancellation,reason}' in (${AGENT_PAUSE_STOP_REASON}, ${AGENT_LIFECYCLE_STOP_REASON})
        and ${pause}->'holds' = '["manual"]'::jsonb and ${pause}->>'companyPauseReason' is null))
    and stopped.result_json->'personStop' is null and stopped.result_json->'cancelledByActorType' is null
    and jsonb_typeof(stopped.result_json->'startupPreparationSettledAt') = 'string'
    and stopped.process_pid is null and stopped.process_group_id is null and stopped.process_started_at is null
    and stopped.session_id_after is null
    and not exists (select 1 from ${heartbeatRunEvents} runner
      where runner.company_id = stopped.company_id and runner.run_id = stopped.id
        and runner.event_type in (${PROCESS_START_REQUESTED}, ${PROCESS_IDENTITY_RECORDED}))
    and not exists (select 1 from ${nativeRunFinalizations} coordinator
      where coordinator.company_id = stopped.company_id and coordinator.run_id = stopped.id
        and (coordinator.attempt > 0 or coordinator.controller_generation > 0 or coordinator.controller_boot_id is not null
          or coordinator.lease_owner is not null or coordinator.result_id is not null))
    and ${stoppedRunLeasesSettledCondition()})`;
}

// Fork: the same conservative check applies to a completed failure hold.
// A result or provider event can survive even when turn.accepted did not.
export function noProviderTurnWork(companyId: SQL, runId: SQL) {
  return sql`(not exists (select 1 from ${heartbeatRunEvents} work
      where work.company_id = ${companyId} and work.run_id = ${runId}
        and ${providerTurnWorkEventCondition(sql`work.event_type`, sql`work.source_event_id`)})
    and not exists (select 1 from ${nativeRunResults} result
      where result.company_id = ${companyId} and result.run_id = ${runId}))`;
}

/**
 * A Stop that the native startup owner fenced before it published a provider
 * handle proves that no provider turn ran, and so does a manual Pause that
 * landed before any Runner started. The run's own durable record must
 * agree: no turn, tool or provider event and no native result. `stopped` is
 * the SQL alias of the stopped run.
 */
export function stoppedBeforeProviderTurnCondition() {
  return sql`(stopped.status = 'cancelled' and stopped.runtime_mode = 'native'
    and stopped.result_json->'nativeCancellation'->>'schema' = 'paperclip.native-cancellation.v1'
    and stopped.result_json->'nativeCancellation'->>'runId' = stopped.id::text
    and stopped.result_json->'nativeCancellation'->>'scope' = 'run'
    and stopped.result_json->'nativeCancellation'->>'dispatchState' = 'acknowledged'
    and (stopped.result_json->'nativeCancellation'->'beforeProviderTurn' = 'true'::jsonb or ${manualPauseBeforeRunnerCondition()})
    and ${noProviderTurnWork(sql`stopped.company_id`, sql`stopped.id`)})`;
}

export function interruptedPreparationBeforeProviderWorkCondition() {
  // Emergency STOP cancels rather than interrupts. The preparer records its unwind and
  // clears its lease before requesting a full save. Only that first folder qualifies;
  // the common checks below still require the matching copyback and no execution.
  const emergency = sql`(stopped.status = 'cancelled' and stopped.execution_stage = 'settled'
    and stopped.controller_lease_expires_at is null
    and stopped.result_json#>'{startupCancellation,beforeNativeSelection}' = 'true'::jsonb
    and jsonb_typeof(stopped.result_json->'startupPreparationSettledAt') = 'string'
    and stopped.result_json#>>'{cancellation,source}' = 'control_plane'
    and stopped.result_json#>>'{cancellation,initiator,type}' = 'system'
    and stopped.result_json#>'{cancellation,expected}' = 'true'::jsonb
    and (stopped.error_code = 'company_emergency_stop' or
      (stopped.result_json#>>'{cancellation,reason}' = ${AGENT_LIFECYCLE_STOP_REASON}
        and stopped.result_json#>>'{pauseStop,companyPauseReason}' = 'emergency_stop'))
    and not (stopped.result_json ?| array['personStop', 'personStopHeld', 'cancelledByActorType', 'cancelledByUserId', 'firstTurnDispatchCommitted'])
    and stopped.usage_json#>'{budgetDispatch,handedOffAt}' is null
    and not exists (select 1 from ${nativeRunnerCheckpoints} checkpoint
      where checkpoint.company_id = stopped.company_id and checkpoint.run_id = stopped.id)
    and stopped.runner_profile_json->'nativeWorkspaceSync' is null
    and stopped.runner_profile_json#>>'{remoteWorkspace,schema}' = 'paperclip.remote-workspace-run.v1'
    and stopped.runner_profile_json#>>'{remoteWorkspace,state}' = 'saved'
    and stopped.runner_profile_json#>'{remoteWorkspace,epoch}' = '1'::jsonb
    and exists (select 1 from ${environmentLeases} box where box.company_id = stopped.company_id
      and box.heartbeat_run_id = stopped.id and box.issue_id = ${issueRecoveryActions.sourceIssueId}
      and box.metadata->>'driver' = 'sandbox' and box.provider <> 'local'
      and box.id::text = stopped.runner_profile_json#>>'{remoteWorkspace,leaseId}'
      and box.provider_lease_id = stopped.runner_profile_json#>>'{remoteWorkspace,providerLeaseId}'))`;
  return sql`(stopped.runtime_mode = 'legacy' and stopped.runtime_mode_resolved_at is null
    and stopped.runner_profile_json#>>'{adapterDispatch,adapterType}' = 'paperclip_runner'
    and stopped.runner_profile_json->'nativeExecutionInput' is null
    and stopped.process_pid is null and stopped.process_group_id is null and stopped.process_started_at is null
    and stopped.session_id_after is null and stopped.native_issue_id is null and stopped.native_session_id is null
    and (stopped.controller_lease_expires_at is null or stopped.controller_lease_expires_at <= now())
    and (stopped.runner_profile_json->'remoteWorkspace' is null or exists (
      select 1 from jsonb_array_elements_text(case when jsonb_typeof(${issueRecoveryActions.evidence}#>'{systemRecovery,preservationOperationIds}') = 'array'
        then ${issueRecoveryActions.evidence}#>'{systemRecovery,preservationOperationIds}' else '[]'::jsonb end) saved(id)
      join ${workspaceOperations} op on op.id = ${canonicalExecutionUuid(sql`saved.id`)}
      where op.company_id = stopped.company_id and op.heartbeat_run_id = stopped.id and op.status = 'succeeded'
        and op.metadata->>'snapshotId' = stopped.runner_profile_json#>>'{remoteWorkspace,snapshotId}'
        and (stopped.status = 'interrupted' or (op.metadata->>'storage' = 'remote_workspace'
          and op.metadata->>'leaseId' = stopped.runner_profile_json#>>'{remoteWorkspace,leaseId}'
          and op.metadata->>'providerLeaseId' = stopped.runner_profile_json#>>'{remoteWorkspace,providerLeaseId}'))))
    and coalesce(stopped.result_json#>'{executionRecovery,providerWorkStarted}', 'false'::jsonb) = 'false'::jsonb
    and (${emergency} or (stopped.status = 'interrupted' and stopped.execution_stage = 'preparing'
      and case when stopped.result_json->'cancellation' is null then stopped.error_code = 'server_shutdown_interrupted'
        else stopped.result_json#>>'{cancellation,initiator,type}' = 'system'
          and coalesce(stopped.result_json#>>'{cancellation,source}', '') <> 'operator'
          and (stopped.result_json#>>'{cancellation,source}' = 'shutdown'
            or stopped.result_json#>'{cancellation,expected}' = 'false'::jsonb) end))
    and not exists (select 1 from ${heartbeatRunEvents} work
      where work.company_id = stopped.company_id and work.run_id = stopped.id
        and (work.source_event_id is not null
          or work.event_type in ('adapter.invoke', ${sqlStringLiteral(PROCESS_START_REQUESTED)}, ${sqlStringLiteral(PROCESS_IDENTITY_RECORDED)})
          or (stopped.status = 'cancelled' and work.event_type in ('harness.ready', 'session.started', 'session.resumed', 'session.updated'))
          or ${providerTurnWorkEventCondition(sql`work.event_type`, sql`work.source_event_id`)}))
    and not exists (select 1 from ${nativeRunFinalizations} coordinator
      where coordinator.company_id = stopped.company_id and coordinator.run_id = stopped.id)
    and not exists (select 1 from ${nativeRunResults} result
      where result.company_id = stopped.company_id and result.run_id = stopped.id)
    and ${stoppedRunLeasesSettledCondition()})`;
}

/** Every environment lease of the stopped run is released, its cleanup
 * succeeded, and a remote lease carries this run's termination receipt. */
function stoppedRunLeasesSettledCondition() {
  return sql`not exists (select 1 from ${environmentLeases} lease
      where lease.company_id = stopped.company_id and lease.heartbeat_run_id = stopped.id
        and not coalesce(lease.released_at is not null and lease.cleanup_status = 'success'
          and lease.status in ('released', 'expired', 'failed')
          and coalesce(lease.metadata->>'pendingCleanupInFlight', 'false') = 'false'
          and (lease.provider = 'local' or (
            lease.metadata#>>'{remoteExecutionTermination,schema}' = 'paperclip.remote-termination.v1'
            and lease.metadata#>>'{remoteExecutionTermination,companyId}' = lease.company_id::text
            and lease.metadata#>>'{remoteExecutionTermination,runId}' = stopped.id::text
            and lease.metadata#>>'{remoteExecutionTermination,leaseId}' = lease.id::text
            and lease.metadata#>>'{remoteExecutionTermination,provider}' = lease.provider
            and lease.metadata#>>'{remoteExecutionTermination,providerLeaseId}' = lease.provider_lease_id
            and lease.metadata#>>'{remoteExecutionTermination,state}' in ('stopped', 'destroyed'))), false))`;
}

export function restoreHoldReleasedForCurrentOwnerPredicate() {
  const sourceRunId = sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')`;
  const sourceRunUuid = canonicalExecutionUuid(sourceRunId);
  // JSON reads are NULL for other holds. Callers negate this predicate, so it
  // must be strictly true or false: NOT NULL would hide unrelated blockers.
  return sql`coalesce((${and(
    sql`${issueRecoveryActions.evidence}->'workspaceRestoreRecovery'->>'schema' = ${legacyWorkspaceRecoverySchemaSql}`,
    sql`coalesce(${issueRecoveryActions.evidence}->>'workspaceRestoreFailure', '') <> 'restore_unsafe_archive'`,
    sql`exists (select 1 from ${heartbeatRuns} stopped
      join ${issues} task on task.company_id = stopped.company_id and task.id = ${issueRecoveryActions.sourceIssueId}
      where stopped.company_id = ${issueRecoveryActions.companyId}
        and stopped.id = ${sourceRunUuid}
        and stopped.status in ('failed', 'timed_out', 'interrupted', 'cancelled')
        and stopped.finished_at is not null
        and ((task.assignee_agent_id is not null
          and ((task.assignee_agent_id <> stopped.agent_id
            and not coalesce(task.status = 'in_review'
              and task.execution_state->>'status' = 'pending'
              and task.execution_state->'currentParticipant'->>'type' = 'agent'
              and task.execution_state->'currentParticipant'->>'agentId' = stopped.agent_id::text, false))
            or ${stoppedBeforeProviderTurnCondition()} or ${interruptedPreparationBeforeProviderWorkCondition()}))
          -- The stopped run handed this task to the person who owns it now
          -- (its own recorded hand-off). Its remaining outcomes were never
          -- that person's work; once its files are saved, the hold releases.
          or (task.assignee_agent_id is null and task.assignee_user_id is not null
            and jsonb_typeof(stopped.result_json->'${sql.raw(NATIVE_HUMAN_SELF_HANDOFF_KEY)}') = 'object'
            and stopped.result_json->'${sql.raw(NATIVE_HUMAN_SELF_HANDOFF_KEY)}'->>'issueId' = task.id::text
            and stopped.result_json->'${sql.raw(NATIVE_HUMAN_SELF_HANDOFF_KEY)}'->>'assigneeUserId' = task.assignee_user_id)))`,
    // Copyback put the files back into the task workspace that the new owner
    // reuses. A snapshot-only save needs an explicit fresh-workspace request
    // to attach it, so requiring `phase = 'workspace_recovery'` on each unique
    // preservation operation ID proves both completion and copyback-only phase
    // using the `(company_id, heartbeat_run_id, started_at)` index.
    completedWorkspaceRecoveryCondition(sourceRunId, { copybackOnly: true }),
  )}), false)`;
}

/**
 * The coordinator's own scheduled resume of one native run: the active action
 * that its failure wrote for that run and whose wake policy resumes that same
 * run. It is the authority for that resume, not a hold against it. A saved
 * governed wait whose shutdown confirmation is still pending records a
 * reconciliation cause here, and its same-run resume is what settles it.
 * Strictly true or false, because callers negate it.
 */
const NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSE_SET: ReadonlySet<string> = new Set(
  NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSES,
);

/**
 * Strict superset pre-filter aligned with `restoreHoldPredicate()`.
 * Kept beside `restoreHoldPredicate()` so adding a restore-hold branch cannot drift.
 */
export function isRestoreHoldCandidateRecoveryAction(row: {
  cause: string;
  workspaceRestoreFailure: string | null;
  workspaceRestoreRecoverySchema: string | null;
}): boolean {
  return (
    NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSE_SET.has(row.cause) ||
    row.workspaceRestoreFailure === "restore_unsafe_archive" ||
    row.workspaceRestoreRecoverySchema === LEGACY_WORKSPACE_RECOVERY_SCHEMA
  );
}

export function restoreHoldPredicate() {
  return or(
    unreconciledNativeExportPredicate(),
    sql`${issueRecoveryActions.evidence}->>'workspaceRestoreFailure' = 'restore_unsafe_archive'`,
    sql`${issueRecoveryActions.evidence}->'workspaceRestoreRecovery'->>'schema' = ${legacyWorkspaceRecoverySchemaSql}`,
  );
}

type BlockerChatBinding = {
  state: string;
  endpointStatus: string | null;
  connectionStatus: string | null;
  connectionEnabled: boolean | null;
};

const GUID_RE = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;

function isGuid(value: unknown): value is string {
  return typeof value === "string" && GUID_RE.test(value);
}

/** The notice and the button must both wait for a live save, even if its first attempt overruns the window. */
export function holdRecoveryInFlight(action: Pick<BlockerAction, "createdAt" | "evidence">, now = Date.now()) {
  const recovery = readSystemRecovery(action.evidence);
  const withinWindow = now < action.createdAt.getTime() + SYSTEM_RECOVERY_WINDOW_MS;
  if (!recovery) return action.evidence.workspaceRestoreRecovery != null && withinWindow;
  if (!["scheduled", "running", "awaiting_evidence"].includes(recovery.state)) return false;
  const active = action.evidence.systemRecoveryActiveAt;
  if (recovery.state === "running" && typeof active === "number" && active > now - 45_000) return true;
  return recovery.deadlineAt !== null ? now < recovery.deadlineAt : withinWindow;
}

// Retry is new intent, not proof of a reusable workspace. Never relax the repair check itself.
function pausedChatCanStartFresh(action: BlockerAction, runId: string) {
  const e = action.evidence, recovery = readSystemRecovery(e);
  return action.cause === "native_continuation_requires_reconciliation" && e.runId === runId
    && e.workspaceRestoreFailure === "restore_failed" && hasRequiredWorkspaceRecovery(e)
    && !e.workspaceOwnerRecovery && !e.sshWorkspaceRepair && !holdRecoveryInFlight(action)
    && (e.systemRecovery == null || (recovery?.sourceRunId === runId && !recovery.freshAttemptRunId
      && !recovery.nextAttemptAt && recovery.failure?.retryClass !== "recheck_evidence"));
}

function mayHaveCompletedRestoreRelease(action: BlockerAction): boolean {
  const ev = action.evidence;
  if (ev.workspaceRestoreFailure === "restore_unsafe_archive") return false;
  const wrr = ev.workspaceRestoreRecovery as Record<string, unknown> | null | undefined;
  if (!wrr || typeof wrr !== "object" || wrr.schema !== LEGACY_WORKSPACE_RECOVERY_SCHEMA) return false;
  const sr = ev.systemRecovery as Record<string, unknown> | null | undefined;
  if (!sr || typeof sr !== "object" || sr.schema !== "paperclip.system-recovery.v1" || sr.state !== "complete") return false;
  if (sr.policyVersion !== 1 && sr.policyVersion !== "1") return false;
  if (!Array.isArray(sr.preservationOperationIds) || sr.preservationOperationIds.length === 0) return false;
  const wr = ev.workspaceRecovery as Record<string, unknown> | null | undefined;
  if (!wr || typeof wr !== "object" || wr.schema !== "paperclip.workspace-recovery.v1" || wr.status !== "recovered") return false;
  const sourceRunId = ev.runId ?? ev.sourceRunId;
  if (!isGuid(sourceRunId)) return false;
  return sr.sourceRunId === sourceRunId && wr.runId === sourceRunId;
}

function classifyBlockerCandidate(action: BlockerAction) {
  const meta = classifyCandidateAction(action);
  if (!meta.needsRestoreReleaseCheck || mayHaveCompletedRestoreRelease(action)) return meta;
  return {
    ...meta,
    needsRestoreReleaseCheck: false,
    needsSqlVerification: meta.isExportCause || meta.isLegacyReconciliation,
  };
}

async function listExecutionOwnershipBlockers(
  db: Db,
  companyId: string,
  issueIds: readonly string[],
): Promise<Map<string, ExecutionBlocker>> {
  const ownership = await listConversationOwnershipBlockers(db, companyId, issueIds);
  const result = new Map<string, ExecutionBlocker>();
  for (const [issueId, blocker] of ownership) {
    result.set(issueId, { ...blocker, recoveryActionId: null });
  }
  return result;
}

async function canRetryStoppedRunIds(db: Db, companyId: string, runs: readonly BlockerRun[]): Promise<Set<string>> {
  const retryable = new Set<string>();
  const cancelledCandidates: BlockerRun[] = [];
  for (const run of runs) {
    if (run.errorCode === "native_session_cleanup_quarantined") continue;
    if (["failed", "timed_out"].includes(run.status) || canContinueCancelledRun(run)) { retryable.add(run.id); continue; }
    if (run.status === "cancelled" && run.finishedAt && !run.processPid && !run.processGroupId && !run.processStartedAt && !run.sessionIdAfter) {
      cancelledCandidates.push(run);
    }
  }
  if (!cancelledCandidates.length) return retryable;
  const coordinators = await cancelledNativeFinalizationsStatement(db).execute({
    companyId,
    runIds: [...new Set(cancelledCandidates.map((run) => run.id))],
  });
  const coordinatorByRun = new Map(coordinators.map((row) => [row.runId, row]));
  for (const runId of await cancelledNativeStartupRunIds(db, companyId, cancelledCandidates, coordinatorByRun)) {
    retryable.add(runId);
  }
  return retryable;
}

/** An instruction to use Retry inside a clause: "press Retry", "then retry the task", "Retry to ...". */
const RETRY_INSTRUCTION = /\b(?:press|use|click|choose|select|then)\s+retry\b|\bretry\s+to\b/i;
const capitalized = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);

/**
 * Retry advice belongs only beside an offered Retry. Without one, each clause that advises Retry is removed, and the
 * facts around it stay: what already happened ("Retry restored ..."), each outcome after a semicolon, and any other
 * route ("Retry, or your next message, tries ..." keeps "Your next message tries ..."). A sentence with no Retry in it is
 * kept word for word.
 */
function withoutRetryAdvice(text: string): string {
  if (!/retry/i.test(text)) return text;
  const source = text.split(EXECUTION_BLOCKER_PERSON_RETRY_ACTION).join(" ").replace(/\s+/g, " ").trim();
  return source.split(/(?<=[.!?…])\s+/u).flatMap((sentence) => {
    if (!/\bretry\b/i.test(sentence)) return [sentence];
    return sentence.split(/(?<=;)\s*/u).map((part) => {
      const clause = part.trim().replace(/;$/u, ".");
      // What a Retry already did, or a fact about Retry itself, stays; so does a header such as "Retry-After".
      if (/^retry(?:-|\s+\w+ed\b|\s+(?:is|was|isn't|wasn't)\b)/i.test(clause)) return clause;
      const alternative = /^retry,?\s+or\s+(.+?)(?:,\s+(.+))?$/i.exec(clause);
      if (alternative) return capitalized(alternative[2] ? `${alternative[1]} ${alternative[2]}` : alternative[1]);
      if (/^retry\b/i.test(clause)) return "";
      const instruction = RETRY_INSTRUCTION.exec(clause);
      if (!instruction) return capitalized(clause);
      const fact = clause.slice(0, instruction.index).replace(/(?:,?\s*\b(?:or|and|alternatively|then))?[,;\s]*$/iu, "").trim();
      // A lone word left before the instruction ("You") is not a fact.
      return /\s/u.test(fact) ? capitalized(/[.!?…]$/u.test(fact) ? fact : `${fact}.`) : "";
    }).filter(Boolean);
  }).join(" ");
}

const OVERDUE_RECOVERY_MESSAGE = "Still recovering saved work; this is taking longer than expected.";

/** A stop time still ahead is shown; one already past is never shown as a promise: the recovery is named as overdue. */
function recoveryStop(stopAt: number | null): { waitUntil: string } | { message: string; overdue: true } | Record<string, never> {
  if (stopAt === null || !Number.isFinite(stopAt) || Math.abs(stopAt) > 8.64e15) return {};
  return stopAt > Date.now() ? { waitUntil: new Date(stopAt).toISOString() } : { message: OVERDUE_RECOVERY_MESSAGE, overdue: true };
}

/** The saved-work recovery generation a retry window belongs to: a person's later request starts another. */
function recoveryGeneration(evidence: Record<string, unknown>): { generationId: string } | Record<string, never> {
  const recovery = evidence.systemRecovery;
  const generationId = recovery && typeof recovery === "object" ? (recovery as Record<string, unknown>).generationId : undefined;
  return typeof generationId === "string" && generationId ? { generationId } : {};
}

type StartAfterStop = "running" | "message" | "planned";
const AUTOMATIC_MESSAGE_WAITS = new Set(["execution_recovery", "execution_settling", "controller_settling",
  "cleanup_pending", "remote_cleanup", "local_cleanup", "process_running"]);

// The queue sets executionRunId only at claim. Read the assignee's starts together, even before that lock exists.
async function startsAfterStop(db: Db, companyId: string, issueIds: string[], waitingWakeIds: string[]) {
  if (!issueIds.length) return new Map<string, StartAfterStop>();
  const rows = await db.execute<{ id: string; start: StartAfterStop | null }>(sql`
    select ${issues.id}, coalesce(
      (select case when r.status = 'running' then 'running'
          when r.context_snapshot->>'wakeCommentId' is not null then 'message' else 'planned' end
       from ${heartbeatRuns} r
       where r.company_id = ${issues.companyId} and r.agent_id = ${issues.assigneeAgentId}
         and r.status in ('queued', 'running', 'scheduled_retry')
         and coalesce(r.native_issue_id::text, r.issue_id::text, r.context_snapshot->>'issueId') = ${issues.id}::text
         and (${issues.conversationAgentId} is null or r.context_snapshot->>'conversationSessionGeneration' is null
           or r.context_snapshot->>'conversationSessionGeneration' = ${issues.conversationSessionGeneration}::text)
       order by (r.status = 'running') desc, r.created_at desc limit 1),
      (select case when w.status = 'deferred_issue_execution' or w.payload->>'commentId' is not null then 'message' else 'planned' end
       from ${agentWakeupRequests} w
       where w.company_id = ${issues.companyId} and w.agent_id = ${issues.assigneeAgentId}
         and w.payload->>'issueId' = ${issues.id}::text and w.run_id is null
         and coalesce(w.payload->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb
         and (w.status = 'queued' or (w.status = 'deferred_issue_execution' and w.requested_by_actor_type = 'user'
           and ${inUuidArray(sql`w.id`, waitingWakeIds)})) limit 1)
    ) as start from ${issues} where ${issues.companyId} = ${companyId} and ${inUuidArray(issues.id, issueIds)}`);
  return new Map(rows.map(row => [row.id, row.start] as const));
}

function projectExecutionBlocker(input: {
  action: BlockerAction; restoreHold: BlockerAction | undefined; conversation: BlockerIssue | undefined;
  run: BlockerRun | undefined; runId: string | null; withoutWorkspace: boolean; workspaceRepairRequired: boolean;
  workspaceRecoveryState: ExecutionBlocker["workspaceRecovery"]; canReconstructWorkspace: boolean;
  reconstructionPending: boolean; savedMessageCount: number; parkedWakeCount: number; eligibleContinuation: boolean; startAfterStop: StartAfterStop | null | undefined;
  recoveredFailure: boolean; canRetry: boolean; chatBinding: BlockerChatBinding | undefined; heldRefusal: string | undefined;
}): ExecutionBlocker {
  const {
    action, restoreHold, conversation, run, runId, withoutWorkspace, workspaceRepairRequired,
    workspaceRecoveryState, canReconstructWorkspace, reconstructionPending, savedMessageCount, parkedWakeCount,
    eligibleContinuation, recoveredFailure, canRetry, chatBinding, heldRefusal,
  } = input;
  const cancellation = run ? readRunCancellation(run.resultJson) : null;
  const runError = run && canRetry && isPreDispatchReviewWait(run)
    ? "Waiting for review; this continuation never started."
    : run?.errorCode === NATIVE_SESSION_CLEANUP_QUARANTINED ? NATIVE_CLEANUP_SETTLING_MESSAGE
    : run?.errorCode === EXECUTION_FINALIZATION_DEADLINE_EXCEEDED ? EXECUTION_FINALIZATION_DEADLINE_MESSAGE
    : cancellation?.reason ?? (run?.status === "cancelled"
      ? "Execution was cancelled; its source was not recorded."
      : run?.error ? withoutSqlStatementText(run.error, readRunFailureCause(run.resultJson)) : run?.error);
  const retryOffered = canRetry && (!chatBinding || recoveredFailure) && heldRetryOffersRetry(heldRefusal);
  const freshRetry = retryOffered && workspaceRepairRequired && run?.status === "cancelled"
    ? "To start a new turn, press Retry. The latest files may be missing in the new workspace." : null;
  const recoveryState = workspaceRecoveryState?.status === "recovered"
    ? { ...workspaceRecoveryState, message: freshRetry ?? recoveredWorkMessage(run?.status, retryOffered) }
    : workspaceRecoveryState && { ...workspaceRecoveryState, canRetry: workspaceRecoveryState.canRetry && retryOffered,
      ...(workspaceRecoveryState.status === "queued" || workspaceRecoveryState.status === "recovering"
        ? { ...recoveryStop(heldRecoveryStopAt(action.evidence)), ...recoveryGeneration(action.evidence) } : {}) };
  const workspaceRecovery = recoveryState && !recoveryState.canRetry && !retryOffered
    ? { ...recoveryState, message: withoutRetryAdvice(recoveryState.message) } : recoveryState;
  let nextAction = action.status === "active" && action.cause === EXECUTION_FINALIZATION_DEADLINE_EXCEEDED
    ? EXECUTION_FINALIZATION_DEADLINE_MESSAGE : action.nextAction;
  if (retryOffered && !eligibleContinuation) nextAction += ` ${EXECUTION_BLOCKER_PERSON_RETRY_ACTION}`;
  if (chatBinding && !restoreHold) {
    if (chatBinding.state === "endpoint_removed" || !chatBinding.endpointStatus || chatBinding.endpointStatus === "archived") {
      nextAction = "This chat connection was removed. Inspect the stopped run and create a new task to continue the work.";
    } else if (chatBinding.state === "unavailable" || !["active", "verifying"].includes(chatBinding.endpointStatus) ||
        chatBinding.connectionStatus !== "active" || !chatBinding.connectionEnabled) {
      nextAction = "This chat connection is unavailable. Restore access in Apps or create a new task to continue the work.";
    } else {
      nextAction = "Send a new chat message to continue this conversation.";
    }
  } else if (!restoreHold && run?.status === "cancelled" && !eligibleContinuation && !canRetry && action.cause === "legacy_execution_requires_reconciliation") {
    if (input.startAfterStop === "running") nextAction = "The agent is working on this task.";
    else if (input.startAfterStop === "message") nextAction = "A message is waiting. The agent starts as soon as it can.";
    else if (input.startAfterStop === "planned") nextAction = "The task continues as soon as it can.";
    else nextAction += " Inspect the run before sending a new message to request continuation.";
  }
  if (withoutWorkspace && (restoreHold || run?.status === "cancelled") && !run?.resultJson?.externalWorkspaceInspection) {
    nextAction = run?.driverKind === "grok_bot_mcp"
      ? "Inspect this Bot in Grok Bot, then clear the recovery hold and verify the connection in the agent's Runtime settings before assigning more work."
      : "Inspect the stopped work in the external agent and its connection before requesting continuation.";
  }
  if (run?.resultJson?.externalWorkspaceInspection && !restoreHold) {
    nextAction = "Verify the Grok connection, then send a new message to continue. The stopped work will not be replayed.";
  }
  const shownAction = freshRetry ?? workspaceRecovery?.message ?? (reconstructionPending ? "Continuation from saved sources is queued and waiting for execution checks." : nextAction);
  const baseNextAction = retryOffered ? shownAction : withoutRetryAdvice(shownAction);
  const parkedWakeNote = parkedWakeCount > 0
    ? ` ${parkedWakeCount} saved ${parkedWakeCount === 1 ? "wake is" : "wakes are"} waiting for this task.` : "";
  return {
    recoveryActionId: action.id, runId, agentId: run?.agentId ?? null, cause: action.cause,
    nextAction: `${baseNextAction}${parkedWakeNote}`,
    ...(workspaceRecovery ? { workspaceRecovery } : {}),
    runStatus: run?.status ?? null, runError: (runError && !retryOffered ? withoutRetryAdvice(runError) : runError)?.slice(0, 1024) ?? null,
    canContinue: eligibleContinuation && !chatBinding, canRetry: retryOffered,
    ...(restoreHold ? { workspaceRepairRequired, canRecordWorkspaceRepair: workspaceRepairRequired && hasRequiredWorkspaceRecovery(action.evidence) } : {}),
    // A stopped SSH writer's unsaved files stay on its host for an operator. The task shows that repair, before and
    // after a follow-up, and no recorded file repair settles it here.
    ...(!restoreHold && action.evidence.sshWorkspaceRepair ? { workspaceRepairRequired: true, canRecordWorkspaceRepair: false } : {}),
    savedMessageCount,
    ...(canReconstructWorkspace ? { canReconstructWorkspace, workspaceRecoveryStatusVersion: conversation!.statusVersion } : {}),
    ...(reconstructionPending ? { workspaceReconstructionPending: true } : {}),
  };
}

export async function getExecutionOwnershipBlocker(db: Db, companyId: string, issueId: string): Promise<ExecutionBlocker | null> {
  const ownership = await getConversationOwnershipBlocker(db, companyId, issueId);
  return ownership ? { ...ownership, recoveryActionId: null } : null;
}

export type ListExecutionBlockersOptions = {
  /** Pre-fetched locked issues keyed by issueId. */
  lockedIssues?: ReadonlyMap<string, BlockerIssue>;
  /** Optional per-issue conversation reset comment IDs (e.g. for `/new` commands). */
  conversationResetCommentIds?: ReadonlyMap<string, string>;
  /** The native run being dispatched; its own scheduled resume does not block it. */
  resumingNativeRunId?: string | null;
  recoveryHoldOnly?: boolean;
  /** Only evaluate issues carrying an active restore hold (skipping fallback non-restore-hold action lookups). */
  restoreHoldsOnly?: boolean;
};

/**
 * Batched execution-blocker resolution for a set of issues in one company.
 * Shares the exact predicates and pure projection with `getExecutionBlocker` so
 * list views and single-task checks stay in 100% parity with O(1) DB waves.
 */
export async function listExecutionBlockersForIssues(
  db: Db,
  companyId: string,
  issueIds: readonly string[],
  options?: ListExecutionBlockersOptions,
): Promise<Map<string, ExecutionBlocker | null>> {
  const uniqueIds = issueIds.length <= 1 ? [...issueIds] : [...new Set(issueIds)];
  const result = new Map<string, ExecutionBlocker | null>(uniqueIds.map((id) => [id, null]));
  if (!uniqueIds.length) return result;

  const loadCandidateRecoveryActions = (restoreOnly: boolean) => {
    if (uniqueIds.length === 1) {
      return candidateRecoveryActionsStatements(db, restoreOnly ? "single_restore" : "single_all").execute({
        companyId,
        issueId: uniqueIds[0]!,
      });
    }
    return candidateRecoveryActionsStatements(db, restoreOnly ? "multi_restore" : "multi_all").execute({
      companyId,
      issueIds: uniqueIds,
    });
  };
  const loadIssues = (ids: readonly string[]) => {
    const missing = ids.filter((id) => { const l = options?.lockedIssues?.get(id); return !(l && l.id === id && l.companyId === companyId); });
    if (!missing.length) return Promise.resolve([] as BlockerIssue[]);
    return missing.length === 1
      ? blockerIssuesStatements(db, "single").execute({ companyId, issueId: missing[0]! })
      : blockerIssuesStatements(db, "multi").execute({ companyId, issueIds: missing });
  };
  const loadWakeups = (ids: readonly string[]) => {
    if (!ids.length) return Promise.resolve([] as Awaited<ReturnType<ReturnType<typeof blockerWakeupsStatements>["execute"]>>);
    return ids.length === 1
      ? blockerWakeupsStatements(db, "single").execute({ companyId, issueId: ids[0]! })
      : blockerWakeupsStatements(db, "multi").execute({ companyId, issueIds: [...ids] });
  };
  const loadRuns = (runIds: readonly string[]) => {
    if (!runIds.length) return Promise.resolve([] as BlockerRun[]);
    return runIds.length === 1
      ? blockerRunsStatements(db, "single").execute({ companyId, runId: runIds[0]! })
      : blockerRunsStatements(db, "multi").execute({ companyId, runIds: [...runIds] });
  };
  const loadChatBindings = (ids: readonly string[]) => {
    if (!ids.length) return Promise.resolve([] as Awaited<ReturnType<ReturnType<typeof blockerChatBindingsStatements>["execute"]>>);
    return ids.length === 1
      ? blockerChatBindingsStatements(db, "single").execute({ companyId, issueId: ids[0]! })
      : blockerChatBindingsStatements(db, "multi").execute({ companyId, issueIds: [...ids] });
  };

  const conversationByIssue = new Map<string, BlockerIssue>();
  if (options?.lockedIssues?.size) {
    for (const id of uniqueIds) {
      const locked = options.lockedIssues.get(id);
      if (locked && locked.id === id && locked.companyId === companyId) conversationByIssue.set(id, locked);
    }
  }

  let restoreHoldByIssue: Map<string, BlockerAction>;
  let actionByIssue: Map<string, BlockerAction>;
  let runById: Map<string, BlockerRun>;
  let wakeupRows: Awaited<ReturnType<typeof loadWakeups>>;
  let chatBindingRows: Awaited<ReturnType<typeof loadChatBindings>>;

  if (options?.restoreHoldsOnly) {
    const candidateActions = await withoutSupersededLostFilesHolds(db, companyId, await loadCandidateRecoveryActions(true));
    if (!candidateActions.length) return result;
    const entries = candidateActions.map((action) => ({ action, meta: classifyBlockerCandidate(action) }));
    const toVerify = entries.filter((entry) => entry.meta.needsSqlVerification);
    const candidateIssueIdSet = new Set<string>();
    const candidateRunIdSet = new Set<string>();
    for (const entry of entries) {
      candidateIssueIdSet.add(entry.action.sourceIssueId);
      const candidateRunId = entry.action.evidence.runId ?? entry.action.evidence.sourceRunId;
      if (isGuid(candidateRunId)) candidateRunIdSet.add(candidateRunId);
    }
    const candidateIssueIds = [...candidateIssueIdSet];
    const [verifiedRows, issueRows, ownershipByIssue, runRows, fetchedWakeups, fetchedChatBindings] = await Promise.all([
      toVerify.length
        ? verifyCandidateRecoveryActions(db, companyId, toVerify, restoreHoldReleasedForCurrentOwnerPredicate)
        : Promise.resolve([] as Array<{ id: string }>),
      loadIssues(candidateIssueIds),
      options.recoveryHoldOnly ? Promise.resolve(new Map<string, ExecutionBlocker>()) : listExecutionOwnershipBlockers(db, companyId, candidateIssueIds),
      loadRuns([...candidateRunIdSet]),
      loadWakeups(candidateIssueIds),
      loadChatBindings(candidateIssueIds),
    ]);
    const sqlVerifiedIds = new Set(verifiedRows.map((row) => row.id));
    restoreHoldByIssue = new Map();
    const restoreHoldRows: BlockerAction[] = [];
    for (const entry of entries) {
      const id = entry.action.sourceIssueId;
      if (restoreHoldByIssue.has(id)) continue;
      if (!entry.meta.needsSqlVerification || sqlVerifiedIds.has(entry.action.id)) {
        restoreHoldByIssue.set(id, entry.action);
        restoreHoldRows.push(entry.action);
      }
    }
    if (!restoreHoldRows.length) return result;
    for (const row of issueRows) conversationByIssue.set(row.id, row);
    actionByIssue = new Map();
    for (const row of restoreHoldRows) {
      const ownership = ownershipByIssue.get(row.sourceIssueId);
      if (ownership) result.set(row.sourceIssueId, ownership);
      else actionByIssue.set(row.sourceIssueId, row);
    }
    runById = new Map(runRows.map((row) => [row.id, row]));
    wakeupRows = fetchedWakeups;
    chatBindingRows = fetchedChatBindings;
  } else {
    const [candidateActions, ownershipByIssue] = await Promise.all([
      loadCandidateRecoveryActions(false).then((actions) => withoutSupersededLostFilesHolds(db, companyId, actions)),
      options?.recoveryHoldOnly ? Promise.resolve(new Map<string, ExecutionBlocker>()) : listExecutionOwnershipBlockers(db, companyId, uniqueIds),
    ]);

    if (!candidateActions.length) {
      if (!ownershipByIssue.size) return result;
      const ownedResetCandidateIds = options?.conversationResetCommentIds?.size
        ? [...ownershipByIssue.keys()].filter((id) => options.conversationResetCommentIds!.has(id))
        : [];
      if (ownedResetCandidateIds.length) {
        for (const row of await loadIssues(ownedResetCandidateIds)) conversationByIssue.set(row.id, row);
      }
      const ownedResetPairs = ownedResetCandidateIds.flatMap((id) => {
        const commentId = options?.conversationResetCommentIds?.get(id);
        return conversationByIssue.get(id)?.conversationAgentId && commentId ? [{ issueId: id, commentId }] : [];
      });
      const resetComments = ownedResetPairs.length
        ? await blockerResetCommentsStatement(db).execute({
            companyId,
            issueIds: [...new Set(ownedResetPairs.map((p) => p.issueId))],
            commentIds: [...new Set(ownedResetPairs.map((p) => p.commentId))],
          })
        : [];
      const resetCommentByKey = new Map(resetComments.map((c) => [`${c.issueId}:${c.id}`, c]));
      const resetIssueIds = new Set(ownedResetPairs.flatMap((p) => {
        const cmd = resetCommentByKey.get(`${p.issueId}:${p.commentId}`);
        return cmd?.authorUserId && !cmd.deletedAt && cmd.body.trim() === "/new" ? [p.issueId] : [];
      }));
      for (const [id, ownership] of ownershipByIssue) {
        if (!resetIssueIds.has(id)) result.set(id, ownership);
      }
      return result;
    }

    const candidatesByIssue = new Map<string, Array<{ action: BlockerAction; meta: ReturnType<typeof classifyBlockerCandidate> }>>();
    const toVerify: Array<{ action: BlockerAction; meta: ReturnType<typeof classifyBlockerCandidate> }> = [];
    for (const action of candidateActions) {
      const id = action.sourceIssueId;
      if (ownershipByIssue.has(id) && !options?.conversationResetCommentIds?.has(id)) continue;
      const entry = { action, meta: classifyBlockerCandidate(action) };
      const list = candidatesByIssue.get(id) ?? [];
      list.push(entry);
      candidatesByIssue.set(id, list);
      if (entry.meta.needsSqlVerification) toVerify.push(entry);
    }

    const neededIssueIdSet = new Set<string>(candidatesByIssue.keys());
    if (options?.conversationResetCommentIds?.size) {
      for (const id of ownershipByIssue.keys()) {
        if (options.conversationResetCommentIds.has(id)) neededIssueIdSet.add(id);
      }
    }
    const [verifiedRows, issueRows] = await Promise.all([
      verifyCandidateRecoveryActions(db, companyId, toVerify, restoreHoldReleasedForCurrentOwnerPredicate),
      loadIssues([...neededIssueIdSet]),
    ]);
    for (const row of issueRows) conversationByIssue.set(row.id, row);

    const resetPairs = [...neededIssueIdSet].flatMap((id) => {
      const commentId = options?.conversationResetCommentIds?.get(id);
      return conversationByIssue.get(id)?.conversationAgentId && commentId ? [{ issueId: id, commentId }] : [];
    });
    const boundaryPairs = [...candidatesByIssue.keys()].flatMap((id) => {
      const conv = conversationByIssue.get(id);
      return !ownershipByIssue.has(id) && conv?.conversationAgentId && conv.conversationBoundaryCommentId
        ? [{ issueId: id, commentId: conv.conversationBoundaryCommentId }] : [];
    });

    const [resetComments, boundaryComments] = await Promise.all([
      resetPairs.length
        ? blockerResetCommentsStatement(db).execute({
            companyId,
            issueIds: [...new Set(resetPairs.map((p) => p.issueId))],
            commentIds: [...new Set(resetPairs.map((p) => p.commentId))],
          })
        : [],
      boundaryPairs.length
        ? blockerBoundaryCommentsStatement(db).execute({
            companyId,
            issueIds: [...new Set(boundaryPairs.map((p) => p.issueId))],
            commentIds: [...new Set(boundaryPairs.map((p) => p.commentId))],
          })
        : [],
    ]);

    const sqlVerifiedIds = new Set(verifiedRows.map((row) => row.id));
    restoreHoldByIssue = new Map();
    for (const [id, entries] of candidatesByIssue) {
      for (const entry of entries) {
        if (!entry.meta.isRestoreHold) continue;
        if (!entry.meta.needsSqlVerification || sqlVerifiedIds.has(entry.action.id)) {
          restoreHoldByIssue.set(id, entry.action);
          break;
        }
      }
    }

    const resetCommentByKey = new Map(resetComments.map((c) => [`${c.issueId}:${c.id}`, c]));
    const boundaryByKey = new Map(boundaryComments.map((c) => [`${c.issueId}:${c.id}`, c.createdAt]));
    const resetIssueIds = new Set(resetPairs.flatMap((p) => {
      if (restoreHoldByIssue.has(p.issueId)) return [];
      const cmd = resetCommentByKey.get(`${p.issueId}:${p.commentId}`);
      return cmd?.authorUserId && !cmd.deletedAt && cmd.body.trim() === "/new" ? [p.issueId] : [];
    }));

    actionByIssue = new Map();
    const boundedChecks: Array<{ issueId: string; boundaryCreatedAt: Date; actions: BlockerAction[] }> = [];
    const preBoundaryRunIds = new Set<string>();
    for (const id of uniqueIds) {
      if (resetIssueIds.has(id)) continue;
      const ownership = ownershipByIssue.get(id);
      if (ownership) { result.set(id, ownership); continue; }
      const hold = restoreHoldByIssue.get(id);
      if (hold) { actionByIssue.set(id, hold); continue; }
      const entries = candidatesByIssue.get(id);
      if (!entries) continue;
      const verifiedActions = entries
        .filter((e) => (!e.meta.needsSqlVerification || sqlVerifiedIds.has(e.action.id)) && !isOwnNativeResume(e.action, options?.resumingNativeRunId))
        .map((e) => e.action);
      if (!verifiedActions.length) continue;
      const conv = conversationByIssue.get(id);
      const boundaryCreatedAt = conv?.conversationAgentId && conv.conversationBoundaryCommentId ? boundaryByKey.get(`${id}:${conv.conversationBoundaryCommentId}`) : undefined;
      if (!boundaryCreatedAt || verifiedActions[0]!.createdAt > boundaryCreatedAt) {
        actionByIssue.set(id, verifiedActions[0]!);
      } else {
        const prefix: BlockerAction[] = [];
        for (const action of verifiedActions) {
          prefix.push(action);
          if (action.createdAt > boundaryCreatedAt) break;
          const runId = action.evidence.runId ?? action.evidence.sourceRunId;
          if (isGuid(runId)) preBoundaryRunIds.add(runId);
        }
        boundedChecks.push({ issueId: id, boundaryCreatedAt, actions: prefix });
      }
    }

    if (boundedChecks.length) {
      const nativeRunRows = preBoundaryRunIds.size
        ? await blockerNativeRunsStatement(db).execute({
            companyId,
            runIds: [...preBoundaryRunIds],
          })
        : [];
      const nativeRunIds = new Set(nativeRunRows.map((row) => row.id));
      for (const check of boundedChecks) {
        for (const action of check.actions) {
          const runId = action.evidence.runId ?? action.evidence.sourceRunId;
          if (action.createdAt > check.boundaryCreatedAt || (isGuid(runId) && nativeRunIds.has(runId))) {
            actionByIssue.set(check.issueId, action);
            break;
          }
        }
      }
    }

    const fallbackActionIds = [...actionByIssue.keys()];
    if (!fallbackActionIds.length) return result;
    const actionRunIdSet = new Set<string>();
    for (const action of actionByIssue.values()) {
      const candidateRunId = action.evidence.runId ?? action.evidence.sourceRunId;
      if (isGuid(candidateRunId)) actionRunIdSet.add(candidateRunId);
    }
    const [runRows, fetchedWakeups, fetchedChatBindings] = await Promise.all([
      loadRuns([...actionRunIdSet]),
      loadWakeups(fallbackActionIds),
      loadChatBindings(fallbackActionIds),
    ]);
    runById = new Map(runRows.map((row) => [row.id, row]));
    wakeupRows = fetchedWakeups;
    chatBindingRows = fetchedChatBindings;
  }

  const actionIssueIds = [...actionByIssue.keys()];
  if (!actionIssueIds.length) return result;
  const knownActionsById = new Map<string, BlockerAction>();
  for (const action of actionByIssue.values()) knownActionsById.set(action.id, action);
  const savedIdsByIssue = new Map<string, Set<string>>();
  const wakeupsByIssue = new Map<string, typeof wakeupRows>();
  const parkedWakeCountByIssue = new Map<string, number>();
  const allSavedCommentIdSet = new Set<string>();
  for (const entry of wakeupRows) {
    const action = actionByIssue.get(entry.issueId);
    if (!action) continue;
    // A saved automatic wake without a comment isn't part of savedMessageCount.
    // Name it only on the settled hold it actually waits for.
    if (action.status === "resolved" && entry.executionWaitReason === "execution_recovery"
        && entry.recoveryActionId === action.id && entry.runId === null && entry.requestedByActorType !== "user"
        && !entry.commentId && !entry.wakeCommentId && !(Array.isArray(entry.wakeCommentIds) && entry.wakeCommentIds.length)) {
      parkedWakeCountByIssue.set(entry.issueId, (parkedWakeCountByIssue.get(entry.issueId) ?? 0) + 1);
    }
    const list = wakeupsByIssue.get(entry.issueId) ?? [];
    list.push(entry);
    wakeupsByIssue.set(entry.issueId, list);
    let set = savedIdsByIssue.get(entry.issueId);
    if (Array.isArray(entry.wakeCommentIds)) {
      for (const id of entry.wakeCommentIds) {
        if (!isGuid(id)) continue;
        if (!set) { set = new Set<string>(); savedIdsByIssue.set(entry.issueId, set); }
        set.add(id);
        allSavedCommentIdSet.add(id);
      }
    }
    if (isGuid(entry.commentId)) {
      if (!set) { set = new Set<string>(); savedIdsByIssue.set(entry.issueId, set); }
      set.add(entry.commentId);
      allSavedCommentIdSet.add(entry.commentId);
    }
    if (isGuid(entry.wakeCommentId)) {
      if (!set) { set = new Set<string>(); savedIdsByIssue.set(entry.issueId, set); }
      set.add(entry.wakeCommentId);
      allSavedCommentIdSet.add(entry.wakeCommentId);
    }
  }

  const runsNeedingRepairMap = new Map<string, BlockerRun>();
  const exportLeaseIdSet = new Set<string>();
  const retryableRunCandidatesMap = new Map<string, BlockerRun>();
  const heldRefusalCandidates = new Map<string, { sourceRunId: string; reason: string }>();

  const issueContexts = actionIssueIds.map((issueId) => {
    const action = actionByIssue.get(issueId)!;
    const restoreHold = restoreHoldByIssue.get(issueId);
    const conversation = conversationByIssue.get(issueId);
    const rawRunId = action.evidence.runId ?? action.evidence.sourceRunId;
    const runId = isGuid(rawRunId) ? rawRunId : null;
    const run = runId ? runById.get(runId) : undefined;
    const withoutWorkspace = Boolean(run?.driverKind === "grok_bot_mcp" && nativeRunHasNoWorkspaceAccess(run));
    const exportSource = NATIVE_WORKSPACE_EXPORT_RECOVERY_CAUSE_SET.has(action.cause)
      ? readNativeWorkspaceSyncReference(run?.runnerProfileJson?.nativeWorkspaceSync) : null;
    const workspaceRecoveryState = workspaceRecoveryDisplay(action.evidence, runId);
    if (restoreHold && !withoutWorkspace && run) runsNeedingRepairMap.set(run.id, run);
    if (exportSource && isGuid(exportSource.leaseId)) exportLeaseIdSet.add(exportSource.leaseId);
    const ownerCanRetry = Boolean(run && conversation?.assigneeAgentId === run.agentId && !["done", "cancelled"].includes(conversation.status));
    // The chat owner's task Retry asks for a new turn with the parked input, not a replay of the cancelled run.
    const pausedChat = Boolean(restoreHold && action.status === "resolved" && action.outcome === "blocked"
      && (workspaceRecoveryState?.status === "recovered" || action.evidence.workspaceRecovery == null)
      && run?.runtimeMode === "native" && run.startedAt && run.finishedAt
      && run.nativeIssueId === issueId && conversation?.conversationAgentId === run.agentId && !withoutWorkspace
      && run.errorCode !== NATIVE_SESSION_CLEANUP_QUARANTINED && isManualOnlyPauseStop(run) && isRunCutByPause(run) && !isCompanyEmergencyStop(run)
      && savedIdsByIssue.has(issueId));
    if (ownerCanRetry && run && (!restoreHold || pausedChat || (workspaceRecoveryState != null && (run.status === "failed" || run.status === "timed_out")))) {
      if (!pausedChat) retryableRunCandidatesMap.set(run.id, run);
      if (run.errorCode !== "native_session_cleanup_quarantined") {
        let latest: (typeof wakeupRows)[number] | undefined;
        for (const wake of wakeupsByIssue.get(issueId) ?? []) {
          if (wake.reason !== "task_retry" || wake.runId !== null || wake.executionWaitReason === null) continue;
          if (!latest || wake.requestedAt > latest.requestedAt || (wake.requestedAt.getTime() === latest.requestedAt.getTime() && wake.id > latest.id)) latest = wake;
        }
        if (latest?.executionWaitReason && latest.taskRetrySourceRunId) {
          heldRefusalCandidates.set(issueId, { sourceRunId: latest.taskRetrySourceRunId, reason: latest.executionWaitReason });
        }
      }
    }
    return { issueId, action, restoreHold, conversation, runId, run, withoutWorkspace, exportSource, workspaceRecoveryState, pausedChat };
  });

  const exportLeaseIds = [...exportLeaseIdSet];
  const savedIssueIds = [...savedIdsByIssue.keys()];
  const allSavedCommentIds = [...allSavedCommentIdSet];

  // A board hold (a paused subtree containing the task) refuses Retry by code (task-retry): never offer it here.
  // The hold may sit on any ancestor (a task created under a held parent is held too, though not a member).
  const { issueTreeControlService } = await import("./issue-tree-control.js");
  const [verifiedRepairRunIds, exportLeaseRows, savedCommentRows, retryableRunIds, heldRefusalByIssue, heldIssueIds] = await Promise.all([
    verifiedWorkspaceRepairRunIds(db, companyId, [...runsNeedingRepairMap.values()], knownActionsById),
    exportLeaseIds.length
      ? blockerExportLeasesStatement(db).execute({ companyId, leaseIds: exportLeaseIds })
      : [],
    allSavedCommentIds.length
      ? blockerSavedCommentsStatement(db).execute({
          companyId,
          issueIds: savedIssueIds,
          commentIds: allSavedCommentIds,
          issueIdTexts: savedIssueIds,
        })
      : [],
    canRetryStoppedRunIds(db, companyId, [...retryableRunCandidatesMap.values()]),
    heldRefusalCandidates.size ? resolveHeldTaskRetryRefusals(db, companyId, heldRefusalCandidates) : Promise.resolve(new Map<string, string>()),
    issueTreeControlService(db).listActivePauseHeldIssueIds(companyId, actionIssueIds),
  ]);

  const exportLeasesById = new Map(exportLeaseRows.map((lease) => [lease.id, lease]));
  const savedCountByIssue = new Map<string, number>();
  for (const row of savedCommentRows) {
    if (savedIdsByIssue.get(row.issueId)?.has(row.id)) savedCountByIssue.set(row.issueId, (savedCountByIssue.get(row.issueId) ?? 0) + 1);
  }

  // Saved input alone is not a start. Only count a person's still-unread follow-up waiting for the Stop to settle.
  const stoppedIds: string[] = [], waitingWakeIds: string[] = [];
  const unread = new Set(savedCommentRows.map(row => `${row.issueId}:${row.id}`));
  for (const { issueId, action, restoreHold, run, conversation } of issueContexts) {
    if (restoreHold || action.evidence.sshWorkspaceRepair || run?.status !== "cancelled" || action.cause !== "legacy_execution_requires_reconciliation"
        || conversation?.assigneeAgentId !== run.agentId || heldIssueIds.has(issueId) || ["done", "cancelled"].includes(conversation.status)) continue;
    stoppedIds.push(issueId);
    const stop = userStopBoundaryAt(run);
    if (!stop || !savedCountByIssue.has(issueId)) continue;
    for (const wake of wakeupsByIssue.get(issueId) ?? []) {
      if (wake.requestedAt <= stop || (wake.executionWaitReason !== null && !AUTOMATIC_MESSAGE_WAITS.has(wake.executionWaitReason))) continue;
      const ids = Array.isArray(wake.wakeCommentIds) ? wake.wakeCommentIds : [];
      if ([wake.commentId, wake.wakeCommentId, ...ids].some(id => isGuid(id) && unread.has(`${issueId}:${id}`))) waitingWakeIds.push(wake.id);
    }
  }
  const starts = await startsAfterStop(db, companyId, stoppedIds, waitingWakeIds);

  const chatBindingByIssue = new Map<string, BlockerChatBinding>();
  for (const row of chatBindingRows) {
    if (!chatBindingByIssue.has(row.issueId)) {
      chatBindingByIssue.set(row.issueId, { state: row.state, endpointStatus: row.endpointStatus, connectionStatus: row.connectionStatus, connectionEnabled: row.connectionEnabled });
    }
  }

  for (const ctx of issueContexts) {
    const workspaceRepairRequired = Boolean(ctx.restoreHold && !ctx.withoutWorkspace && (!ctx.run || !verifiedRepairRunIds.has(ctx.run.id)));
    const leaseCandidate = ctx.exportSource && ctx.run ? exportLeasesById.get(ctx.exportSource.leaseId) : undefined;
    const exportLease = leaseCandidate && ctx.run && ctx.exportSource && leaseCandidate.heartbeatRunId === ctx.run.id
      && leaseCandidate.providerLeaseId === ctx.exportSource.providerLeaseId ? leaseCandidate : undefined;
    const canReconstructWorkspace = Boolean(exportLease && hasRemoteTerminationReceipt(exportLease)
      && (exportLease.metadata?.remoteExecutionTermination as { state?: string } | undefined)?.state === "destroyed"
      && !ctx.action.evidence.executionReconciliation && ctx.conversation && ["blocked", "in_progress"].includes(ctx.conversation.status)
      && !ctx.conversation.executionRunId && !ctx.conversation.checkoutRunId && ctx.conversation.assigneeAgentId === ctx.run?.agentId);
    const reconstructionPending = Boolean(
      (ctx.action.evidence.executionReconciliation as { workspaceReconstruction?: unknown } | undefined)?.workspaceReconstruction
      && ctx.action.evidence.continuationDelivery === "pending");
    const eligibleContinuation = Boolean(!ctx.restoreHold && ctx.run && ctx.conversation?.assigneeAgentId === ctx.run.agentId
      && !["done", "cancelled"].includes(ctx.conversation.status) && canContinueCancelledRun(ctx.run));
    // The cancelled run named its own opening. Its exact hand-back still counts before the first notice exists.
    const retryPausedChat = ctx.pausedChat && (savedCountByIssue.has(ctx.issueId) || isGuid(ctx.action.evidence.savedPersonWakeNoticeCommentId)
      || wakeupsByIssue.get(ctx.issueId)?.some(w => !w.runId && w.pauseKey === `continuous-unanswered:${ctx.runId}`))
      && (workspaceRepairRequired ? pausedChatCanStartFresh(ctx.action, ctx.run!.id) : ctx.workspaceRecoveryState?.status === "recovered");
    const recoveredFailure = retryPausedChat || Boolean(ctx.restoreHold && savedWorkOffersRetry(ctx.workspaceRecoveryState, ctx.run?.status, workspaceRepairRequired, ctx.action.evidence));
    const canRetryCandidate = Boolean((!ctx.restoreHold || recoveredFailure) && ctx.run && ctx.conversation?.assigneeAgentId === ctx.run.agentId
      && !["done", "cancelled"].includes(ctx.conversation.status) && !heldIssueIds.has(ctx.issueId)
      // R53: after a refused Git-state Retry restored the saved files, only a message continues.
      && ctx.action.evidence.gitStateRestored === undefined);
    const canRetry = canRetryCandidate && (retryPausedChat || Boolean(ctx.run && retryableRunIds.has(ctx.run.id)));
    const heldRefusal = canRetry ? heldRefusalByIssue.get(ctx.issueId) : undefined;
    result.set(ctx.issueId, projectExecutionBlocker({
      action: ctx.action, restoreHold: ctx.restoreHold, conversation: ctx.conversation, run: ctx.run, runId: ctx.runId,
      withoutWorkspace: ctx.withoutWorkspace, workspaceRepairRequired,
      workspaceRecoveryState: ctx.workspaceRecoveryState, canReconstructWorkspace,
      reconstructionPending, savedMessageCount: savedCountByIssue.get(ctx.issueId) ?? 0,
      parkedWakeCount: parkedWakeCountByIssue.get(ctx.issueId) ?? 0,
      eligibleContinuation, recoveredFailure, startAfterStop: starts.get(ctx.issueId),
      canRetry, chatBinding: eligibleContinuation || canRetry ? chatBindingByIssue.get(ctx.issueId) : undefined, heldRefusal,
    }));
  }
  return result;
}

export async function getExecutionBlocker(db: Db, companyId: string, issueId: string, options?: {
  conversationResetCommentId?: string | null;
  /** The current issue row held under this transaction's issue lock. */
  lockedIssue?: BlockerIssue;
  /** The native run being dispatched; its own scheduled resume does not block it. */
  resumingNativeRunId?: string | null;
  recoveryHoldOnly?: boolean;
}): Promise<ExecutionBlocker | null> {
  const lockedIssues = options?.lockedIssue && options.lockedIssue.id === issueId && options.lockedIssue.companyId === companyId
    ? new Map([[issueId, options.lockedIssue]]) : undefined;
  const conversationResetCommentIds = options?.conversationResetCommentId
    ? new Map([[issueId, options.conversationResetCommentId]]) : undefined;
  const blockers = await listExecutionBlockersForIssues(db, companyId, [issueId], {
    lockedIssues, conversationResetCommentIds, resumingNativeRunId: options?.resumingNativeRunId, recoveryHoldOnly: options?.recoveryHoldOnly,
  });
  return blockers.get(issueId) ?? null;
}
