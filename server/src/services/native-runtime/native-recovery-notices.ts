import { and, asc, eq, gt, inArray, isNotNull, isNull, not, or, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, issues, issueRecoveryActions, nativeRunFinalizations, nativeRunResults, statusDecisionEffects, statusDecisions, workspaceOperations, type Db } from "@paperclipai/db";
import { textAsUuid } from "../../database-id-filter.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import type { NativeRecoveryNoticeScope } from "../native-recovery-notice-notifications.js";
import { preparedStatements } from "../prepared-statements.js";
import { restoreOwnedNativeFailureBlock } from "../recovery-hold-blocked-status.js";
import { completedWorkspaceRecoveryCondition } from "../workspace-recovery-receipt.js";
import { pendingNativeStatusEffectsCondition } from "./native-pending-effect-work.js";
import { pendingNativeRunProjectionCondition } from "./native-run-projection.js";
import { nativeRunnerOwnershipNotHeldCondition } from "./native-runner-ownership.js";
import { notifyDeferredWakesForIssue } from "../deferred-execution-notifications.js";
import { NATIVE_NO_REPLAY_HOLD_CAUSE } from "../workspace-recovery-fallback-discovery.js";

type PendingRecoveryNoticeShape = `${0 | 1}:${0 | 1}:${0 | 1}:${0 | 1}`;

function supportsPreparedStatements(db: Pick<Db, "select">): boolean {
  return typeof (db as { transaction?: unknown }).transaction === "function" && "_" in db;
}

const workspaceExportFailureCauses = ["native_workspace_sync_out_unrecoverable", "native_workspace_sync_out_retry_exhausted"];

function recoveredWorkspaceFinalizationNotice(runId: string | typeof nativeRunFinalizations.runId) {
  return and(
    eq(issueRecoveryActions.cause, "workspace_finalization_failed"),
    sql`exists (select 1 from ${workspaceOperations} op
      where op.company_id = ${issueRecoveryActions.companyId}
        and op.issue_id = ${issueRecoveryActions.sourceIssueId}
        and op.heartbeat_run_id::text = ${runId}::text
        and op.phase = 'workspace_finalize'
        and op.status = 'succeeded')`,
  );
}

function recoveredExportNotice(runId: string | typeof nativeRunFinalizations.runId) {
  return and(
    inArray(issueRecoveryActions.cause, workspaceExportFailureCauses),
    completedWorkspaceRecoveryCondition(runId),
  );
}

function completedExportRetryNotice(runId: string | typeof nativeRunFinalizations.runId) {
  return and(
    inArray(issueRecoveryActions.cause, workspaceExportFailureCauses),
    sql`${issueRecoveryActions.wakePolicy}->>'kind' = 'resume_native_run'`,
    sql`${issueRecoveryActions.wakePolicy}->>'runId' = ${runId}::text`,
    sql`exists (select 1 from ${heartbeatRuns} retry_run
      join ${nativeRunFinalizations} retry_final on retry_final.company_id = retry_run.company_id
        and retry_final.run_id = retry_run.id and retry_final.issue_id = retry_run.native_issue_id
      join ${nativeRunResults} retry_result on retry_result.company_id = retry_run.company_id
        and retry_result.run_id = retry_run.id and retry_result.issue_id = retry_run.native_issue_id
        and retry_result.id = retry_final.result_id and retry_result.schema_status = 'accepted'
        and retry_result.completion_contract_id = retry_run.completion_contract_id
      join ${environmentLeases} retry_lease on retry_lease.company_id = retry_run.company_id
        and retry_lease.heartbeat_run_id = retry_run.id and retry_lease.issue_id = retry_run.native_issue_id
        and retry_lease.id::text = ${issueRecoveryActions.evidence}#>>'{workspaceExportRetry,leaseId}'
      where retry_run.company_id = ${issueRecoveryActions.companyId}
        and retry_run.native_issue_id = ${issueRecoveryActions.sourceIssueId} and retry_run.id::text = ${runId}::text
        and retry_run.runtime_mode = 'native' and retry_run.status in ('succeeded', 'failed', 'cancelled', 'interrupted', 'timed_out')
        and retry_run.native_phase = 'committed' and retry_final.phase = 'committed'
        and ${issueRecoveryActions.evidence}#>>'{workspaceExportRetry,runId}' = retry_run.id::text
        and ${issueRecoveryActions.evidence}#>>'{workspaceExportRetry,resultId}' = retry_result.id::text
        and ${issueRecoveryActions.evidence}#>>'{workspaceExportRetry,status}' = 'queued'
        and ${issueRecoveryActions.evidence}#>>'{workspaceExportRetry,requestId}' ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
        and retry_run.result_json->'workspaceExportRetry' = ${issueRecoveryActions.evidence}->'workspaceExportRetry'
        and retry_run.runner_profile_json#>>'{nativeWorkspaceSync,schema}' in
          ('paperclip.native-workspace-sync/v1', 'paperclip.native-workspace-sync/v2', 'paperclip.native-workspace-sync/v3')
        and retry_run.runner_profile_json#>>'{nativeWorkspaceSync,state}' = 'finalized'
        and retry_run.runner_profile_json#>>'{nativeWorkspaceSync,finalHostSha256}' ~ '^[0-9a-f]{64}$'
        and retry_run.runner_profile_json#>>'{nativeWorkspaceSync,leaseId}' = retry_lease.id::text
        and retry_run.runner_profile_json#>>'{nativeWorkspaceSync,providerLeaseId}' = retry_lease.provider_lease_id
        and coalesce(retry_run.runner_profile_json->'nativeWorkspaceFinalizationOwner', 'null'::jsonb) = 'null'::jsonb
        and exists (select 1 from ${workspaceOperations} op where op.company_id = retry_run.company_id
          and op.issue_id = retry_run.native_issue_id and op.heartbeat_run_id = retry_run.id
          and op.phase = 'workspace_finalize' and op.status = 'succeeded'
          and op.metadata->>'owningService' = 'native_workspace_finalizer'
          and op.metadata#>>'{workspaceSync,schema}' = retry_run.runner_profile_json#>>'{nativeWorkspaceSync,schema}'
          and op.metadata#>>'{workspaceSync,workspaceId}' = retry_run.runner_profile_json#>>'{nativeWorkspaceSync,workspaceId}'
          and op.metadata#>>'{workspaceSync,leaseId}' = retry_lease.id::text))`,
  );
}

// A lost monitor has no resume policy. Match the action that this run's decision actually created.
function lostMonitorNotice(runId: string | typeof nativeRunFinalizations.runId) {
  return sql`(${issueRecoveryActions.cause} = 'monitor_wait_authority_lost' and exists (
    select 1 from ${statusDecisions} d join ${statusDecisionEffects} e on e.decision_id = d.id
    join ${issues} task on task.id = d.issue_id
    where d.company_id = ${issueRecoveryActions.companyId} and d.issue_id = ${issueRecoveryActions.sourceIssueId}
      and d.run_id = ${runId} and d.id::text = ${issueRecoveryActions.evidence}->>'decisionId'
      and task.conversation_agent_id is null and task.work_mode = 'standard'
      and d.reason_code = 'monitor_wait_authority_lost' and e.effect_kind = 'record_finalization_error'
      and e.target_type = 'issue_recovery_action' and e.target_id = ${issueRecoveryActions.id}::text))`;
}

function matchingNotice(runId: string | typeof nativeRunFinalizations.runId) {
  return and(
    sql`${issueRecoveryActions.kind} = 'active_run_watchdog'`,
    sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
    sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}::text`,
    or(and(not(inArray(issueRecoveryActions.cause, workspaceExportFailureCauses)),
      sql`${issueRecoveryActions.wakePolicy}->>'kind' = 'resume_native_run'`),
      // Escalation removes the wake. Only the finalizer's own failure evidence
      // can replace it; other watchdogs (especially workspace exports) stay open.
      and(isNull(issueRecoveryActions.wakePolicy),
        sql`jsonb_typeof(${issueRecoveryActions.evidence}->'coordinatorAttempt') = 'number'`,
        or(eq(issueRecoveryActions.cause, "native_finalization_retry_exhausted"),
          and(eq(issueRecoveryActions.status, "escalated"),
            inArray(issueRecoveryActions.cause, ["side_effect_planning_failed", "status_cas_exhausted", "native_finalization_invalid"]),
            sql`${issueRecoveryActions.evidence}->>'originalFailureCode' = ${issueRecoveryActions.cause}`))),
      eq(issueRecoveryActions.cause, "native_workspace_finalization_owner_unverified"),
      lostMonitorNotice(runId), recoveredWorkspaceFinalizationNotice(runId),
      recoveredExportNotice(runId), completedExportRetryNotice(runId)),
  );
}

/**
 * Fork: a person's message that comes between two tries of the file recovery writes a second hold for the same ended run: its files
 * are kept, and nothing is run again. Once the files are recovered and the run's own result is committed, nothing is left to
 * decide about that run. The hold would keep the message waiting for good, and ask the person to send one.
 */
function noReplayHoldOfRecoveredRun(runId: string) {
  // As the server writes it down. One that was cancelled or ended otherwise since keeps that.
  return and(eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
    eq(issueRecoveryActions.cause, NATIVE_NO_REPLAY_HOLD_CAUSE), sql`${issueRecoveryActions.evidence}->>'runId' = ${runId}`,
    sql`${issueRecoveryActions.evidence}#>>'{automaticRecovery,policy}' = 'preserve_without_replay_v1'`,
    sql`${issueRecoveryActions.evidence}#>>'{automaticRecovery,replay}' = 'blocked'`,
    sql`${issueRecoveryActions.evidence}->'filesNotPutBack' = 'true'::jsonb`, completedWorkspaceRecoveryCondition(runId));
}

/** The caller holds the committed coordinator, the task and the run. */
async function settleNoReplayHolds(tx: Db, scope: { companyId: string; issueId: string; runId: string }): Promise<boolean> {
  const now = new Date();
  const settled = await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: now, updatedAt: now,
    nextAction: "Saved work recovered.", resolutionNote: "The run's files were recovered and its result is committed.",
    wakePolicy: null, monitorPolicy: null, evidence: sql`${issueRecoveryActions.evidence} - 'automaticRecovery'`,
  }).where(and(eq(issueRecoveryActions.companyId, scope.companyId), eq(issueRecoveryActions.sourceIssueId, scope.issueId),
    noReplayHoldOfRecoveredRun(scope.runId))).returning({ id: issueRecoveryActions.id });
  return settled.length > 0;
}

function matchingNoticePredicateForJoin(runId: typeof nativeRunFinalizations.runId) {
  return or(
    and(
      sql`${issueRecoveryActions.cause} not in ('native_workspace_sync_out_unrecoverable', 'native_workspace_sync_out_retry_exhausted')`,
      sql`${issueRecoveryActions.wakePolicy}->>'kind' = 'resume_native_run'`,
    ),
    sql`${issueRecoveryActions.cause} = 'native_workspace_finalization_owner_unverified'`,
    lostMonitorNotice(runId), recoveredWorkspaceFinalizationNotice(runId),
    recoveredExportNotice(runId),
    completedExportRetryNotice(runId),
  );
}

// Drive from `issue_recovery_actions` using literal `status in ('active', 'escalated')`
// so PostgreSQL scans the tiny unique partial index `issue_recovery_actions_active_source_uq`
// instead of scanning every historical `committed` row in `native_run_finalizations`.
const pendingNativeRecoveryNoticeStatements = preparedStatements((db: Db, shape: PendingRecoveryNoticeShape) => {
  const [hasCompany, hasIssue, hasRun, hasAfter] = shape.split(":").map((flag) => flag === "1");
  return db
    .select({
      id: nativeRunFinalizations.runId,
      companyId: nativeRunFinalizations.companyId,
      issueId: nativeRunFinalizations.issueId,
    })
    .from(issueRecoveryActions)
    .innerJoin(nativeRunFinalizations, and(
      eq(nativeRunFinalizations.companyId, issueRecoveryActions.companyId),
      eq(nativeRunFinalizations.issueId, issueRecoveryActions.sourceIssueId),
      eq(nativeRunFinalizations.runId, textAsUuid(sql`${issueRecoveryActions.evidence}->>'runId'`)),
    ))
    .innerJoin(heartbeatRuns, and(
      eq(heartbeatRuns.id, nativeRunFinalizations.runId),
      eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId),
      eq(heartbeatRuns.nativeIssueId, nativeRunFinalizations.issueId),
    ))
    .innerJoin(issues, and(
      eq(issues.id, nativeRunFinalizations.issueId),
      eq(issues.companyId, nativeRunFinalizations.companyId),
    ))
    .innerJoin(nativeRunResults, and(
      eq(nativeRunResults.id, nativeRunFinalizations.resultId),
      eq(nativeRunResults.companyId, nativeRunFinalizations.companyId),
      eq(nativeRunResults.issueId, nativeRunFinalizations.issueId),
      eq(nativeRunResults.runId, nativeRunFinalizations.runId),
      sql`${nativeRunResults.schemaStatus} = 'accepted'`,
    ))
    .where(and(
      sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
      sql`${issueRecoveryActions.kind} = 'active_run_watchdog'`,
      hasCompany ? eq(issueRecoveryActions.companyId, sql.placeholder("companyId")) : undefined,
      hasIssue ? eq(issueRecoveryActions.sourceIssueId, sql.placeholder("issueId")) : undefined,
      hasRun ? eq(nativeRunFinalizations.runId, sql.placeholder("runId")) : undefined,
      hasAfter ? gt(nativeRunFinalizations.runId, sql.placeholder("after")) : undefined,
      sql`${nativeRunFinalizations.phase} = 'committed'`,
      isNotNull(nativeRunFinalizations.resultId),
      sql`${heartbeatRuns.runtimeMode} = 'native'`,
      nativeRunnerOwnershipNotHeldCondition(),
      matchingNoticePredicateForJoin(nativeRunFinalizations.runId),
      not(pendingNativeStatusEffectsCondition(db)),
      not(pendingNativeRunProjectionCondition(db)),
    ))
    .orderBy(asc(nativeRunFinalizations.runId))
    .limit(100)
    .prepare(`pending_native_recovery_notices_${shape.replaceAll(":", "_")}`);
});

export function pendingNativeRecoveryNotices(db: Db, scope?: NativeRecoveryNoticeScope, after?: string) {
  if (supportsPreparedStatements(db)) {
    const shape: PendingRecoveryNoticeShape = `${scope ? 1 : 0}:${scope?.issueId ? 1 : 0}:${scope?.runId ? 1 : 0}:${after ? 1 : 0}`;
    const params: Record<string, string> = {};
    if (scope) {
      params.companyId = scope.companyId;
      if (scope.issueId) params.issueId = scope.issueId;
      if (scope.runId) params.runId = scope.runId;
    }
    if (after) params.after = after;
    return pendingNativeRecoveryNoticeStatements(db, shape).execute(params);
  }
  return db
    .select({
      id: nativeRunFinalizations.runId,
      companyId: nativeRunFinalizations.companyId,
      issueId: nativeRunFinalizations.issueId,
    })
    .from(issueRecoveryActions)
    .innerJoin(nativeRunFinalizations, and(
      eq(nativeRunFinalizations.companyId, issueRecoveryActions.companyId),
      eq(nativeRunFinalizations.issueId, issueRecoveryActions.sourceIssueId),
      eq(nativeRunFinalizations.runId, textAsUuid(sql`${issueRecoveryActions.evidence}->>'runId'`)),
    ))
    .innerJoin(heartbeatRuns, and(
      eq(heartbeatRuns.id, nativeRunFinalizations.runId),
      eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId),
      eq(heartbeatRuns.nativeIssueId, nativeRunFinalizations.issueId),
    ))
    .innerJoin(issues, and(
      eq(issues.id, nativeRunFinalizations.issueId),
      eq(issues.companyId, nativeRunFinalizations.companyId),
    ))
    .innerJoin(nativeRunResults, and(
      eq(nativeRunResults.id, nativeRunFinalizations.resultId),
      eq(nativeRunResults.companyId, nativeRunFinalizations.companyId),
      eq(nativeRunResults.issueId, nativeRunFinalizations.issueId),
      eq(nativeRunResults.runId, nativeRunFinalizations.runId),
      sql`${nativeRunResults.schemaStatus} = 'accepted'`,
    ))
    .where(and(
      sql`${issueRecoveryActions.status} in ('active', 'escalated')`,
      sql`${issueRecoveryActions.kind} = 'active_run_watchdog'`,
      scope ? eq(issueRecoveryActions.companyId, scope.companyId) : undefined,
      scope?.issueId ? eq(issueRecoveryActions.sourceIssueId, scope.issueId) : undefined,
      scope?.runId ? eq(nativeRunFinalizations.runId, scope.runId) : undefined,
      after ? gt(nativeRunFinalizations.runId, after) : undefined,
      sql`${nativeRunFinalizations.phase} = 'committed'`,
      isNotNull(nativeRunFinalizations.resultId),
      sql`${heartbeatRuns.runtimeMode} = 'native'`,
      nativeRunnerOwnershipNotHeldCondition(),
      matchingNoticePredicateForJoin(nativeRunFinalizations.runId),
      not(pendingNativeStatusEffectsCondition(db)),
      not(pendingNativeRunProjectionCondition(db)),
    ))
    .orderBy(asc(nativeRunFinalizations.runId))
    .limit(100);
}



export async function resolveCommittedNativeRecoveryNotices(db: Db,
  scope: { companyId: string; issueId: string; runId: string }, onlyWhenSettled = false) {
  const [pending] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, scope.companyId), eq(issueRecoveryActions.sourceIssueId, scope.issueId),
    or(matchingNotice(scope.runId), noReplayHoldOfRecoveredRun(scope.runId)))).limit(1);
  if (!pending) return;
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;


    const [coordinator] = await tx.select({ phase: nativeRunFinalizations.phase, resultId: nativeRunFinalizations.resultId })
      .from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, scope.companyId),
        eq(nativeRunFinalizations.issueId, scope.issueId), eq(nativeRunFinalizations.runId, scope.runId))).for("update");
    if (!coordinator || coordinator.phase !== "committed" || !coordinator.resultId) return;
    const [issue] = await tx.select({
      id: issues.id,
      status: issues.status,
      statusVersion: issues.statusVersion,
      lastStatusDecisionId: issues.lastStatusDecisionId,
      blockedTransitionAt: issues.blockedTransitionAt,
      assigneeAgentId: issues.assigneeAgentId,
      assigneeUserId: issues.assigneeUserId,
      executionRunId: issues.executionRunId,
      checkoutRunId: issues.checkoutRunId,
      unblockDescriptor: issues.unblockDescriptor,
    }).from(issues).where(and(
      eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId))).for("update");
    if (!issue) return;
    const [run] = await tx.select({
      id: heartbeatRuns.id,
      agentId: heartbeatRuns.agentId,
      finishedAt: heartbeatRuns.finishedAt,
      resultJson: heartbeatRuns.resultJson,
    }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.companyId, scope.companyId),
      eq(heartbeatRuns.nativeIssueId, scope.issueId), eq(heartbeatRuns.runtimeMode, "native"),
      nativeRunnerOwnershipNotHeldCondition())).for("update");
    if (!run) return;
    const settled = await settleNoReplayHolds(tx, scope);
    const actions = await tx.select({
      id: issueRecoveryActions.id,
      cause: issueRecoveryActions.cause,
      evidence: issueRecoveryActions.evidence,
      createdAt: issueRecoveryActions.createdAt,
      exportSettled: sql<boolean>`coalesce(${or(
        recoveredWorkspaceFinalizationNotice(scope.runId),
        recoveredExportNotice(scope.runId),
        completedExportRetryNotice(scope.runId),
      )}, false)`,
    }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, scope.companyId), eq(issueRecoveryActions.sourceIssueId, scope.issueId),
      matchingNotice(scope.runId))).for("update");
    // What waited behind a settled hold goes on now, not at the queue's next regular look.
    if (settled || actions.length) await notifyDeferredWakesForIssue(tx, scope);
    if ((onlyWhenSettled || actions.some(action => action.exportSettled)) && !(await pendingNativeRecoveryNotices(tx, scope)).length) return;
    for (const action of actions) await issueRecoveryActionService(tx).resolveActiveForIssue({
      companyId: scope.companyId, sourceIssueId: scope.issueId, actionId: action.id,
      status: "resolved", outcome: "restored",
      resolutionNote: "The accepted native result and workspace finalization committed successfully; this run needs no further finalization retry.",
    });
    await restoreOwnedNativeFailureBlock(tx, {
      scope,
      actions,
      issue,
      run,
      resultId: coordinator.resultId,
    });
  });
}
