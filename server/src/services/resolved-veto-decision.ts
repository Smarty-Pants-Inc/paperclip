import { and, asc, eq, inArray, or, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests as wakes, executionWorkspaces, heartbeatRuns, issueRecoveryActions as actions,
  issues, personStopReceipts, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { adapterExecutionControls } from "./adapter-execution-control.js";
import { logActivity } from "./activity-log.js";
import { getExecutionBlocker, pendingRunCleanupRunIds } from "./execution-blocker.js";
import { endedBeforeStartingWorkSql, runOfTask, sourceRunKey } from "./fresh-continuation-eligibility.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-runtime/native-terminal-hold.js";
import { humanGateEvidencePredicate } from "./recovery/human-gate-evidence.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { hasRequiredWorkspaceRecovery } from "./workspace-restore-recovery-state.js";

type Hold = typeof actions.$inferSelect;
type Task = typeof issues.$inferSelect;
type Run = typeof heartbeatRuns.$inferSelect;

// A usage ledger may already exist during setup. A typed resource wait is
// not an ambiguous cancellation; equally, proven work is a real successor.
function ambiguousCancellation(alias: "held" | "heartbeat_runs") {
  const r = sql.raw(alias);
  return sql<boolean>`(${r}.status = 'cancelled' and ${r}.error_code in ('workspace_busy', 'cancelled')
    and ${r}.started_at is not null and ${r}.finished_at is not null
    and ${r}.result_json#>'{executionRecovery,providerWorkStarted}' is null)`;
}

// Only a late receipt naming this exact veto is evidence of stranded work.
// A skipped sweep is a diagnostic, never a request to deliver.
function lateReceipt(since: SQL = sql`${actions.resolvedAt}`) {
  return and(eq(wakes.companyId, actions.companyId), eq(wakes.agentId, issues.assigneeAgentId),
    sql`${wakes.payload}->>'issueId' = ${actions.sourceIssueId}::text and ${wakes.runId} is null
      and ${wakes.requestedAt} >= ${since}
      and ${wakes.payload}#>>'{executionWait,reason}' = 'execution_recovery'
      and ${wakes.payload}#>>'{executionWait,recoveryActionId}' = ${actions.id}::text
      and ((${wakes.status} = 'skipped' and ${wakes.reason} = 'execution_reconciliation_required' and ${wakes.requestedByActorType} = 'system')
        or (${wakes.status} = 'deferred_issue_execution' and (
          (${wakes.requestedByActorType} = 'agent' and ${wakes.reason} = 'issue_commented') or
          (${wakes.requestedByActorType} = 'system' and ${wakes.reason} = 'issue_blockers_resolved'
            and ${wakes.requestedByActorId} like 'native-status-wake-dispatch:%'))))`)!;
}

/** Discovery and locked recheck share this condition. It grants a decision
 * only, never permission to run, to settle a wake or to clear a block.
 * A completed save on a reconciliation hold cannot authorize the same-session
 * resume reserved for a dedicated system-owned provider crash hold. */
export function terminalVetoSql() {
  const e = actions.evidence;
  return sql<boolean>`(${actions.status} = 'resolved' and ${actions.outcome} = 'blocked'
    and ${actions.kind} = 'active_run_watchdog' and ${actions.cause} = 'native_continuation_requires_reconciliation'
    and ${actions.ownerUserId} is null and not ${humanGateEvidencePredicate(e)}
    and not (${e} ?| array['freshContinuation', 'priorDisposition'])
    and (${e}->>'continuationDelivery' is null or ${e}->>'continuationDelivery' = 'invalidated')
    and ${e}#>>'{automaticRecovery,policy}' = 'preserve_without_replay_v1'
    and ${e}#>>'{automaticRecovery,replay}' = 'blocked' and ${e}#>>'{automaticRecovery,actionOutcome}' = 'unknown'
    and ${e}#>>'{automaticRecovery,runId}' = ${e}->>'runId'
    and coalesce(${e}->>'sourceRunId', ${e}->>'runId') = ${e}->>'runId'
    and ${issues.status} in ('in_progress','todo','blocked')
    and exists (select 1 from ${heartbeatRuns} source where source.company_id = ${actions.companyId}
      and source.id = ${sourceRunKey(sql`${e}->>'runId'`)} and source.native_issue_id = ${actions.sourceIssueId}
      and source.agent_id = ${issues.assigneeAgentId} and source.runtime_mode = 'native' and source.finished_at is not null
      and source.status in ('failed','timed_out','interrupted','cancelled')
      and ((${e}#>>'{systemRecovery,state}' = 'exhausted'
        and ${e}#>>'{retainedSourceFallbackCheck,reason}' = 'workspace_authority_changed'
        and ${e}#>>'{retainedSourceFallbackCheck,generationId}' = ${e}#>>'{systemRecovery,generationId}'
        and ${e}#>'{retainedSourceFallbackCheck,nextCheckAt}' = 'null'::jsonb)
      or (${e}#>>'{systemRecovery,state}' = 'complete' and (source.error_code = ${NATIVE_PROVIDER_CRASH_HOLD_CAUSE}
        or exists (select 1 from ${heartbeatRuns} held
          where held.company_id = source.company_id and held.agent_id = source.agent_id
            and ${runOfTask("held", sql`${issues.id}`)} and (held.created_at, held.id) > (source.created_at, source.id)
            and ${ambiguousCancellation("held")}))))))`;
}

/** The backlog and its deadline must agree. A final refusal is not an
 * automatic candidate even in the interval before a new receipt arrives. */
export function decisionOrContinuationSql(ordinary: SQL) {
  // Both branches imply the held-fresh-continuation index predicate. Keep it
  // outside CASE so PostgreSQL can prove that even for a generic plan.
  const e = actions.evidence;
  return and(sql`${e}->'executionReconciliation' is null and ${e}->'freshContinuation' is null
    and ${actions.ownerUserId} is null and (${actions.status} in ('active', 'escalated')
      or ${e}->'automaticRecovery'->>'replay' = 'blocked'
      or ${e}#>>'{systemRecovery,state}' in ('scheduled', 'running', 'awaiting_evidence'))`,
    sql`case when ${terminalVetoSql()} then exists (select 1 from ${wakes} where ${lateReceipt()}) else ${ordinary} end`)!;
}

// Admission asks the fallback *before* writing the first system receipt. A
// missing receipt here may veto that start, but cannot create a board card.
export async function decisionReceipts(tx: Db, companyId: string, issueId: string, holdIds: string[]) {
  return tx.selectDistinct({ id: actions.id, reason: wakes.reason }).from(actions).innerJoin(issues,
    and(eq(issues.companyId, actions.companyId), eq(issues.id, actions.sourceIssueId)))
    .leftJoin(wakes, lateReceipt()).where(and(eq(actions.companyId, companyId), eq(actions.sourceIssueId, issueId),
      inArray(actions.id, holdIds), terminalVetoSql()));
}

/** The caller holds the task, coordinator, source and action locks. Never
 * transfer a decision from another owner or an unfinished cleanup. */
export async function canReturnVeto(tx: Db, issue: Task, run: Run, hold: Hold, now: Date) {
  const { companyId } = issue;
  const save = readSystemRecovery(hold.evidence);
  if (save?.sourceRunId !== run.id || (hold.returnOwnerAgentId !== run.agentId && !(hold.returnOwnerAgentId === null
    && hold.fingerprint === `native-workspace:${run.id}` && hasRequiredWorkspaceRecovery(hold.evidence)))) return false;
  const [other] = await tx.select({ id: actions.id }).from(actions).where(and(eq(actions.companyId, companyId),
    eq(actions.sourceIssueId, issue.id), inArray(actions.status, ["active", "escalated"]))).limit(1);
  if (other) return false;
  const blocker = await getExecutionBlocker(tx, companyId, issue.id, { lockedIssue: issue });
  if (blocker?.recoveryActionId !== hold.id || blocker.runId !== run.id) return false;
  const ref = run.runnerProfileJson?.remoteWorkspace;
  if (ref) {
    const parsed = remoteWorkspaceRunReferenceSchema.safeParse(ref);
    if (!parsed.success || parsed.data.workspaceId !== issue.executionWorkspaceId) return false;
    const [workspace] = await tx.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
      .where(and(eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, parsed.data.workspaceId))).for("update");
    const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
    if (!authority || (authority.writerRunId && authority.writerRunId !== run.id)) return false;
    // This exact generation's final workspace_authority_changed can itself
    // be caused by a newer epoch. Describe that refusal; never use the files.
    if (authority.epoch !== parsed.data.epoch && !(save.state === "exhausted"
      && authority.epoch > parsed.data.epoch && !authority.writerRunId)) return false;
  }
  const attempts = await tx.select({ run: heartbeatRuns, ambiguous: ambiguousCancellation("heartbeat_runs"),
    refused: endedBeforeStartingWorkSql("heartbeat_runs") }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    or(eq(heartbeatRuns.issueId, issue.id), eq(heartbeatRuns.nativeIssueId, issue.id), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue.id}`),
    or(inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
      sql`(${heartbeatRuns.createdAt}, ${heartbeatRuns.id}) > (${run.createdAt.toISOString()}::timestamptz, ${run.id}::uuid)`)))
    .orderBy(asc(heartbeatRuns.id));
  if (attempts.some(a => !a.run.finishedAt || a.run.agentId !== run.agentId || (!a.ambiguous && !a.refused))) return false;
  const ids = [run.id, ...attempts.map(a => a.run.id)];
  const { hasRequestedStopMark } = await import("./explicit-native-continuation.js");
  if ([run, ...attempts.map(a => a.run)].some(r => hasRequestedStopMark(r) || adapterExecutionControls.has(r.id)
    || (r.controllerLeaseExpiresAt && r.controllerLeaseExpiresAt > now))) return false;
  const [stop] = await tx.select({ id: personStopReceipts.runId }).from(personStopReceipts).where(inArray(personStopReceipts.runId, ids)).limit(1);
  return !stop && !(await pendingRunCleanupRunIds(tx, companyId, ids)).size;
}

const crashCause = "The provider process crashed before the task finished.";

function decisionText(cause: string, reasons: string[]) {
  const attention = (reasons.includes("issue_commented") ? " An agent message is waiting." : "")
    + (reasons.includes("issue_blockers_resolved") ? " A dependency was resolved." : "");
  return `${cause}${attention} Check the run, agent messages and completed child reports. Decide whether to continue the task or keep it on hold.`;
}

// Admission can hand off on the first receipt before saving the second one.
// Under the same task lock, update only our still-pending text, never the decision.
export async function refreshCrashDecision(tx: Db, companyId: string, issueId: string, actionId: string) {
  const pending = and(eq(actions.companyId, companyId), eq(actions.sourceIssueId, issueId), eq(actions.id, actionId),
    eq(actions.status, "active"), eq(actions.ownerType, "board"), eq(actions.cause, "native_continuation_requires_reconciliation"),
    sql`${actions.evidence}#>>'{freshContinuationCheck,reason}' = 'board_decision_pending'`);
  const rows = await tx.selectDistinct({ reason: wakes.reason }).from(actions).innerJoin(issues,
    and(eq(issues.companyId, actions.companyId), eq(issues.id, actions.sourceIssueId), eq(issues.assigneeAgentId, actions.returnOwnerAgentId)))
    .innerJoin(wakes, lateReceipt(sql`(${actions.evidence}#>>'{priorDisposition,resolvedAt}')::timestamptz`))
    .where(and(pending, inArray(wakes.reason, ["issue_commented", "issue_blockers_resolved"])));
  if (!rows.length) return;
  const reasons = rows.map(row => row.reason!);
  const previous = [decisionText(crashCause, [])];
  if (reasons.length === 2) previous.push(...reasons.map(reason => decisionText(crashCause, [reason])));
  const [changed] = await tx.update(actions).set({ nextAction: decisionText(crashCause, reasons), updatedAt: new Date() })
    .where(and(pending, inArray(actions.nextAction, previous))).returning({ id: actions.id });
  if (changed) await notifyStatusCardIssueChange(tx, companyId);
}

export async function returnVetoToBoard(tx: Db, hold: Hold, run: Pick<Run, "agentId" | "errorCode">, reasons: string[], now: Date) {
  const [reason, cause] = readSystemRecovery(hold.evidence)?.state === "exhausted"
    ? ["workspace_authority_changed", "The workspace changed before the files could be saved."]
    : run.errorCode === NATIVE_PROVIDER_CRASH_HOLD_CAUSE
      ? [NATIVE_PROVIDER_CRASH_HOLD_CAUSE, crashCause]
      : ["later_run_cancelled", "A later attempt stopped without a confirmed result."];
  await tx.update(actions).set({ status: "active", ownerType: "board", ownerAgentId: null, ownerUserId: null,
    returnOwnerAgentId: run.agentId, resolvedAt: null, outcome: null, resolutionNote: null, updatedAt: now,
    nextAction: decisionText(cause, reasons),
    evidence: { ...hold.evidence, priorDisposition: { status: hold.status, outcome: hold.outcome, ownerType: hold.ownerType,
      resolvedAt: hold.resolvedAt, resolutionNote: hold.resolutionNote, nextAction: hold.nextAction,
      automaticRecovery: hold.evidence.automaticRecovery, freshContinuationCheck: hold.evidence.freshContinuationCheck },
      // Task Retry already knows how to rearm this kind for a new, verified intent.
      freshContinuationCheck: { kind: "person_owned", reason: "board_decision_pending", checks: 1, checkedAt: now.getTime(), nextCheckAt: null } },
  }).where(and(eq(actions.companyId, hold.companyId), eq(actions.id, hold.id)));
  await notifyStatusCardIssueChange(tx, hold.companyId);
  await logActivity(tx, { companyId: hold.companyId, actorType: "system", actorId: "execution-recovery",
    action: "issue.execution_recovery_handed_off", entityType: "issue", entityId: hold.sourceIssueId,
    details: { recoveryActionId: hold.id, kind: hold.kind, ownerType: "board", cause: hold.cause, reason } });
}
