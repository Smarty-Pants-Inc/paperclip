import { and, eq, inArray, isNotNull, isNull, or, sql, type SQL } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, nativeRunFinalizations, nativeRunResults, nativeRunnerCheckpoints } from "@paperclipai/db";
import { PROCESS_IDENTITY_RECORDED, PROCESS_START_REQUESTED } from "./native-local-process-stop.js";
import { LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "./workspace-restore-recovery-state.js";
import { REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE } from "./remote-workspace-writer-pending.js";
import { readRunCancellation } from "./run-cancellation.js";
import { EXECUTION_RECONCILIATION_CAUSES } from "@paperclipai/shared";

export type HeartbeatRunSqlAlias = "newer" | "held" | "heartbeat_runs" | "lr" | "r";

export const PRE_DISPATCH_RESOURCE_WAIT_SPECS = [
  { kind: "workspace_wait", errorCodes: ["workspace_busy"] },
  { kind: "agent_directory_wait", errorCodes: ["agent_directory_busy"] },
  { kind: "ai_connection_wait", errorCodes: ["ai_connection_busy", "ai_connection_pool_exhausted", "provider_limit_wait"] },
] as const;

export function isPreDispatchResourceWait(run: Pick<typeof heartbeatRuns.$inferSelect,
  "runtimeMode" | "status" | "errorCode" | "resultJson">): boolean {
  const evidence = run.resultJson?.executionRecovery as Record<string, unknown> | undefined;
  return run.runtimeMode === "legacy" && run.status === "cancelled" && evidence?.providerWorkStarted === false &&
    PRE_DISPATCH_RESOURCE_WAIT_SPECS.some(spec =>
      evidence.kind === spec.kind && (spec.errorCodes as readonly string[]).includes(run.errorCode ?? ""));
}

function typedResourceWaitSql(alias: HeartbeatRunSqlAlias | "waiter"): SQL {
  const specSql = PRE_DISPATCH_RESOURCE_WAIT_SPECS.map(spec => {
    const codes = spec.errorCodes.map(code => `'${code}'`).join(", ");
    return `(${alias}.error_code in (${codes}) and ${alias}.result_json#>>'{executionRecovery,kind}' = '${spec.kind}')`;
  }).join(" or ");
  return sql.raw(`coalesce(
    ${alias}.status = 'cancelled'
    and ${alias}.result_json#>'{executionRecovery,providerWorkStarted}' = 'false'::jsonb
    and (${specSql}),
    false
  )`);
}

/** SQL twin of `isPreDispatchResourceWait` for run-superseding and continuation lookups. */
export function preDispatchResourceWaitSql(alias: HeartbeatRunSqlAlias): SQL {
  return sql`(${sql.raw(alias)}.runtime_mode = 'legacy' and ${typedResourceWaitSql(alias)})`;
}

function noDispatchEvidence(alias: HeartbeatRunSqlAlias | "waiter" | "prior") {
  const r = sql.identifier(alias);
  return sql`${r}.process_pid is null and ${r}.process_group_id is null and ${r}.process_started_at is null
    and ${r}.session_id_after is null and ${r}.result_json->'firstTurnDispatchCommitted' is null
    and ${r}.runner_profile_json->'sessionCheckpoint' is null
    and ${r}.usage_json#>'{budgetDispatch,handedOffAt}' is null
    and not exists (select 1 from ${nativeRunnerCheckpoints} where ${nativeRunnerCheckpoints.companyId} = ${r}.company_id and ${nativeRunnerCheckpoints.runId} = ${r}.id)
    and not exists (select 1 from ${nativeRunResults} where ${nativeRunResults.companyId} = ${r}.company_id and ${nativeRunResults.runId} = ${r}.id)
    and not exists (select 1 from ${heartbeatRunEvents} where ${heartbeatRunEvents.companyId} = ${r}.company_id and ${heartbeatRunEvents.runId} = ${r}.id
      and (${executionStartedEventPredicate()} or ${heartbeatRunEvents.eventType} in ('turn.completed', 'turn.failed')
        or ${heartbeatRunEvents.eventType} like 'item.%'))`;
}

function cancelledByResourceGate(alias: "heartbeat_runs" | "waiter") {
  const r = sql.identifier(alias);
  return sql`${typedResourceWaitSql(alias)} and ${r}.finished_at is not null
    and ${r}.result_json#>>'{cancellation,source}' = 'control_plane'
    and ${r}.result_json#>>'{cancellation,initiator,type}' = 'system'
    and ${r}.result_json#>'{cancellation,expected}' = 'true'::jsonb`;
}

/** After the holder cutoff the same gate refuses setup instead of parking
 * again. Prove the link to this writer before discounting that failure. */
export function refusedWorkspaceWaitSql(alias: HeartbeatRunSqlAlias, writerId: SQL) {
  const r = sql.identifier(alias);
  return sql`coalesce(${r}.status = 'failed' and ${r}.error_code = 'setup_failed'
    and ${r}.error = ${REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE}
    and ${r}.result_json#>>'{executionRecovery,kind}' = 'bootstrap'
    and ${r}.result_json#>'{executionRecovery,providerWorkStarted}' = 'false'::jsonb
    and ${r}.scheduled_retry_reason = 'workspace_busy' and ${noDispatchEvidence(alias)}
    and exists (select 1 from heartbeat_runs waiter where waiter.id = ${r}.retry_of_run_id
      and waiter.company_id = ${r}.company_id and waiter.agent_id = ${r}.agent_id and waiter.issue_id = ${r}.issue_id
      and waiter.error_code = 'workspace_busy' and waiter.result_json#>>'{workspaceBusy,holderRunId}' = ${writerId}::text
      and ${cancelledByResourceGate("waiter")} and ${noDispatchEvidence("waiter")}), false)`;
}

/** A workspace waiter is not evidence that the writer was replaced. This is
 * not permission to take the task lock: only a still parked retry may lend it. */
export function waitsBeforeNativeRetrySql(source: { id: string; agentId: string }, issueId: string, ownerId: string | null) {
  const r = heartbeatRuns;
  return sql`coalesce(${r.agentId} = ${source.agentId} and ${r.issueId} = ${issueId}
    and (${r.nativeIssueId} is null or ${r.nativeIssueId} = ${issueId}) and (
    (${r.runtimeMode} = 'native' and ${cancelledByResourceGate("heartbeat_runs")})
    or (${r.id} = ${ownerId} and ${r.status} in ('scheduled_retry', 'queued', 'running')
      and ${r.resultJson}->'startupCancellation' is null
      and ${r.runnerProfileJson}->'remoteWorkspace' is null
      and ${r.runnerProfileJson}->'nativeWorkspaceSync' is null
      and ${r.scheduledRetryReason} in ('workspace_busy', 'transient_failure') and exists (
        -- Follow only the two bounded transient backoffs. Never trust inherited
        -- context alone or walk through a predecessor that reached dispatch.
        with recursive chain(parent_id, reason, depth) as (
          select ${r.retryOfRunId}, ${r.scheduledRetryReason}, 0
          union all
          select prior.retry_of_run_id, prior.scheduled_retry_reason, chain.depth + 1
          from chain join heartbeat_runs prior on prior.id = chain.parent_id
          where chain.reason = 'transient_failure' and chain.depth < 2
            and prior.company_id = ${r.companyId} and prior.agent_id = ${r.agentId} and prior.issue_id = ${r.issueId}
            and prior.status = 'cancelled' and prior.error_code = 'execution_reconciliation_required'
            and prior.started_at is null and prior.finished_at is not null and ${noDispatchEvidence("prior")}
        )
        select 1 from chain join heartbeat_runs waiter on waiter.id = chain.parent_id
        where chain.reason = 'workspace_busy' and waiter.company_id = ${r.companyId}
          and waiter.agent_id = ${r.agentId} and waiter.issue_id = ${r.issueId}
          and waiter.error_code = 'workspace_busy' and waiter.result_json#>>'{workspaceBusy,holderRunId}' = ${source.id}
          and ${cancelledByResourceGate("waiter")} and ${noDispatchEvidence("waiter")}))
    ) and ${noDispatchEvidence("heartbeat_runs")}, false)`;
}

export function isAgentDirectoryPreparationWait(run: Pick<typeof heartbeatRuns.$inferSelect,
  "runtimeMode" | "status" | "errorCode" | "resultJson">): boolean {
  const evidence = run.resultJson?.executionRecovery as Record<string, unknown> | undefined;
  const cancellation = run.resultJson?.cancellation as Record<string, unknown> | undefined;
  return run.runtimeMode === "legacy" && run.status === "cancelled" && run.errorCode === "agent_directory_busy"
    && evidence?.kind === "agent_directory_wait" && evidence.providerWorkStarted === false
    && cancellation?.source === "control_plane" && cancellation.expected === true;
}

/** Fork: the same for a run that found the task's folder still held. */
export function isWorkspacePreparationWait(run: Pick<typeof heartbeatRuns.$inferSelect,
  "runtimeMode" | "status" | "errorCode" | "resultJson">): boolean {
  const cancellation = run.resultJson?.cancellation as Record<string, unknown> | undefined;
  return run.errorCode === "workspace_busy" && isPreDispatchResourceWait(run) && cancellation?.source === "control_plane" && cancellation.expected === true;
}

export function agentDirectoryPreparationWaitPredicate() {
  return sql`(${heartbeatRuns.runtimeMode} = 'legacy' and ${heartbeatRuns.status} = 'cancelled'
    and ${heartbeatRuns.errorCode} = 'agent_directory_busy'
    and ${heartbeatRuns.resultJson}#>>'{executionRecovery,kind}' = 'agent_directory_wait'
    and ${heartbeatRuns.resultJson}#>'{executionRecovery,providerWorkStarted}' = 'false'::jsonb
    and ${heartbeatRuns.resultJson}#>>'{cancellation,source}' = 'control_plane'
    and ${heartbeatRuns.resultJson}#>'{cancellation,expected}' = 'true'::jsonb)`;
}

/** The control plane cancels a run that is still waiting, for example a
 * scheduled retry superseded by a task change. This row check only selects a
 * candidate cheaply; `unclaimedControlPlaneCancellationPredicate` (with the
 * chain rule) plus `noRetainedExecutionPredicate` is the proof. */
export function isUnclaimedControlPlaneCancellationCandidate(run: Pick<typeof heartbeatRuns.$inferSelect,
  "runtimeMode" | "status" | "errorCode" | "resultJson">): boolean {
  const cancellation = readRunCancellation(run.resultJson);
  return run.runtimeMode === "legacy" && run.status === "cancelled" && run.errorCode === "cancelled" &&
    cancellation?.source === "control_plane" && cancellation.expected && cancellation.initiator.type === "system";
}

/** A retry continues its chain, so its own missing execution evidence is not
 * enough. Terminalization records a reconciliation hold on any predecessor
 * whose outcome is unknown, and the scheduler refuses to retry such a run.
 * The chain is settled when the predecessor exists and carries no such hold
 * that is still effective or was superseded. A row with retry metadata whose
 * predecessor was deleted fails closed. Workspace-wait retries keep their own
 * proof (`isCancelledNativeStartup`). */
export function settledRetryPredecessorPredicate() {
  return sql`(case when ${heartbeatRuns.retryOfRunId} is null
    then ${heartbeatRuns.scheduledRetryAttempt} = 0 and ${heartbeatRuns.scheduledRetryReason} is null
    else coalesce(${heartbeatRuns.scheduledRetryReason}, '') <> 'workspace_busy'
      and exists (select 1 from heartbeat_runs predecessor
        where predecessor.company_id = ${heartbeatRuns.companyId} and predecessor.id = ${heartbeatRuns.retryOfRunId}
          and predecessor.agent_id = ${heartbeatRuns.agentId} and predecessor.finished_at is not null)
      and not exists (select 1 from ${issueRecoveryActions}
        where ${issueRecoveryActions.companyId} = ${heartbeatRuns.companyId}
          and coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId')
            = ${heartbeatRuns.retryOfRunId}::text
          and (${effectiveReconciliationHoldPredicate()}
            -- A newer hold superseded this one; the predecessor's obligation was not settled.
            or (${inArray(issueRecoveryActions.cause, [...EXECUTION_RECONCILIATION_CAUSES])}
              and ${issueRecoveryActions.status} = 'cancelled' and ${issueRecoveryActions.outcome} = 'cancelled')))
    end)`;
}

const executionReconciliationCausesSql = sql.join(
  EXECUTION_RECONCILIATION_CAUSES.map((cause) => sql.raw(`'${cause.replaceAll("'", "''")}'`)),
  sql`, `,
);

/** A reconciliation hold that still blocks execution: open, or resolved with
 * automatic replay blocked. Shared by the task blocker and the retry-chain proof. */
export function effectiveReconciliationHoldPredicate() {
  return and(
    sql`${issueRecoveryActions.cause} in (${executionReconciliationCausesSql})`,
    or(
      sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
      sql`${issueRecoveryActions.evidence}->'automaticRecovery'->>'replay' = 'blocked'`,
    ),
  )!;
}

/** SQL proof for `isUnclaimedControlPlaneCancellationCandidate`. Callers add
 * `noRetainedExecutionPredicate` for the run's own execution evidence. */
export function unclaimedControlPlaneCancellationPredicate() {
  return sql`(${heartbeatRuns.errorCode} = 'cancelled'
    and ${heartbeatRuns.resultJson}#>>'{cancellation,source}' = 'control_plane'
    and ${heartbeatRuns.resultJson}#>'{cancellation,expected}' = 'true'::jsonb
    and ${heartbeatRuns.resultJson}#>>'{cancellation,initiator,type}' = 'system'
    and ${settledRetryPredecessorPredicate()})`;
}

/** Evidence of a provider turn, not just a request to start its process. Keep
 * the checkpoint and event checks: a later failure may replace result_json. */
export function nativeTurnWorkSql(alias: "heartbeat_runs" | "answer_run"): SQL<boolean> {
  const run = sql.identifier(alias);
  return sql<boolean>`coalesce(${run}.result_json->'firstTurnDispatchCommitted' = 'true'::jsonb, false)
    or ${run}.runner_profile_json#>>'{sessionCheckpoint,activeTurnId}' is not null
    or ${run}.runner_profile_json#>>'{sessionCheckpoint,semanticResult}' is not null
    or ${run}.runner_profile_json#>>'{sessionCheckpoint,terminal}' is not null
    or coalesce(${run}.runner_profile_json#>>'{sessionCheckpoint,terminalTurns}', '[]') <> '[]'
    or coalesce(${run}.runner_profile_json#>>'{sessionCheckpoint,pendingRuntimeRequests}', '[]') <> '[]'
    -- Keep these probes correlated: otherwise a long chat can make Postgres
    -- hash the whole event history instead of looking up the candidate run.
    or exists (select 1 from native_run_results r where r.company_id = ${run}.company_id and r.run_id = ${run}.id offset 0)
    or exists (select 1 from heartbeat_run_events e where e.company_id = ${run}.company_id and e.run_id = ${run}.id
      and (e.event_type like 'turn.%' or e.event_type like 'tool.%' or e.event_type like 'item.%'
        or e.event_type in ('provider.event', 'provider.rpc_result')) offset 0)`;
}

export function executionStartedEventPredicate() {
  return or(isNotNull(heartbeatRunEvents.sourceEventId), inArray(heartbeatRunEvents.eventType,
    ["adapter.invoke", PROCESS_START_REQUESTED, PROCESS_IDENTITY_RECORDED, "harness.ready", "session.started",
      "session.resumed", "session.updated", "turn.started", "provider.event", "provider.rpc_result", "tool.execution.started"]));
}

/** Fork: the claim on the run is still the one the server's own retry (native-finalization-reconciler.ts, ":resume:") took before
 * it is prepared. An executor that takes it over counts the attempt in the same write, and refuses to under a recorded Stop. Any
 * trace of a Runner on the run says no. The caller has committed the Stop's intent, or holds the coordinator's lock. */
export function retryStillPreparedCondition() {
  return sql`(coalesce(${nativeRunFinalizations.attempt} = 0 and ${nativeRunFinalizations.leaseOwner} like '%:resume:%', false)
    and not exists (select 1 from ${heartbeatRunEvents} where ${and(eq(heartbeatRunEvents.companyId, nativeRunFinalizations.companyId),
      eq(heartbeatRunEvents.runId, nativeRunFinalizations.runId), executionStartedEventPredicate())})
    and not exists (select 1 from ${nativeRunnerCheckpoints} where ${nativeRunnerCheckpoints.companyId} = ${nativeRunFinalizations.companyId}
      and ${nativeRunnerCheckpoints.runId} = ${nativeRunFinalizations.runId}))`;
}

/** Both dispatch cancellation policies require this same retained-evidence
 * proof. Each caller still owns its terminal status and admission receipt. */
export function noRetainedExecutionPredicate() {
  return and(
    isNull(heartbeatRuns.startedAt), isNull(heartbeatRuns.runtimeModeResolvedAt),
    isNull(heartbeatRuns.processPid), isNull(heartbeatRuns.processGroupId), isNull(heartbeatRuns.processStartedAt),
    isNull(heartbeatRuns.nativeIssueId), isNull(heartbeatRuns.nativeSessionId), isNull(heartbeatRuns.sessionIdAfter),
    isNull(heartbeatRuns.controllerBootId), isNull(heartbeatRuns.controllerLeaseExpiresAt), isNull(heartbeatRuns.executionStage),
    sql`coalesce(${heartbeatRuns.resultJson}->>'workspaceRestoreFailure', '') <> 'restore_unsafe_archive'`,
    sql`coalesce(${heartbeatRuns.resultJson}->'workspaceRestoreRecovery'->>'schema', '') <> ${LEGACY_WORKSPACE_RECOVERY_SCHEMA}`,
    sql`not (coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) ?| array[
      'nativeExecutionInput', 'nativeWorkspaceSync', 'remoteWorkspace', 'nativeWorkspaceFinalizationOwner', 'sessionCheckpoint'])`,
    sql`not exists (select 1 from ${nativeRunFinalizations}
      where ${nativeRunFinalizations.companyId} = ${heartbeatRuns.companyId} and ${nativeRunFinalizations.runId} = ${heartbeatRuns.id})`,
    sql`not exists (select 1 from ${environmentLeases}
      where ${environmentLeases.companyId} = ${heartbeatRuns.companyId} and ${environmentLeases.heartbeatRunId} = ${heartbeatRuns.id})`,
    sql`not exists (select 1 from ${heartbeatRunEvents}
      where ${and(eq(heartbeatRunEvents.companyId, heartbeatRuns.companyId),
        eq(heartbeatRunEvents.runId, heartbeatRuns.id), executionStartedEventPredicate())})`,
  );
}
