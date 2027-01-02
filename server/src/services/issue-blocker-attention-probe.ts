import { and, eq, inArray, or, sql, type SQL } from "drizzle-orm";
import { ASSIGNMENT_REFUSALS, REFUSED_ASSIGNMENT_POLICY } from "./project-access-denial.js";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issueRelations, issues, type Db } from "@paperclipai/db";
import { systemHeldNativeTerminalHoldCondition } from "./native-runtime/native-terminal-hold.js";
import type { providerHoldRuns } from "./attention-provider-limits.js";
import { canonicalExecutionUuid } from "./execution-identity.js";

export type BlockedRootProbeRow = {
  id: string;
  has_blocker_edge: boolean;
  has_active_work: boolean;
  has_open_recovery: boolean;
};

export type BlockerHoldRuns = Awaited<ReturnType<typeof providerHoldRuns>>;

// Fork: these are candidates, not live-work proofs. A resolved save can be board-owned after
// exhaustion. An adopted export is still active. Neither may bypass the source and time checks.
function savingFiles() {
  const { status, outcome, cause, ownerType, evidence } = issueRecoveryActions;
  const state = sql`${evidence}#>>'{systemRecovery,state}'`;
  const activeSave = sql`(${ownerType} = 'system' and ${state} in ('scheduled', 'running', 'awaiting_evidence'))`;
  const undecided = sql`(${evidence}->'executionReconciliation' is null and ${evidence}->'freshContinuation' is null
    and ${evidence}->'retainedSourceFallback' is null)`;
  // Between two rounds of stop checks the system keeps the hold. The reader below checks that a round is left.
  const stopCheckWait = sql`(${ownerType} = 'system' and ${state} = 'exhausted' and ${undecided}
    and ${evidence}#>>'{systemRecovery,failure,code}' = 'agent_stop_unconfirmed')`;
  const adoptedExport = sql`(${status} = 'active' and (${activeSave} or ${stopCheckWait})
    and ${cause} in ('native_workspace_sync_out_unrecoverable', 'native_workspace_sync_out_retry_exhausted', 'native_continuation_requires_reconciliation'))`;
  const afterSave = sql`(${undecided} and (
      (${ownerType} = 'system' and ${state} = 'complete' and ${evidence} ? 'freshContinuationCheck')
      or (${ownerType} in ('system', 'board') and ${state} = 'exhausted'
        and (${evidence} ? 'freshContinuationCheck' or ${evidence}#>>'{systemRecovery,failure,code}' = 'agent_stop_unconfirmed'))))`;
  const retainedFiles = sql`(${status} = 'resolved' and ${outcome} = 'blocked'
    and ${evidence}->'workspaceRestoreRecovery'->>'schema' = 'paperclip.workspace-restore-recovery.v1'
    and ${evidence}#>>'{automaticRecovery,policy}' = 'preserve_without_replay_v1'
    and ${evidence}#>>'{automaticRecovery,replay}' = 'blocked'
    and ${evidence}#>>'{automaticRecovery,runId}' = ${evidence}->>'runId'
    and (${activeSave} or ${afterSave}))`;
  return sql<boolean>`(${evidence} ? 'systemRecovery' and ${evidence}->'siblingWorkspaceRecovery' is null
    and ${evidence}#>>'{systemRecovery,schema}' = 'paperclip.system-recovery.v1'
    and ${evidence}#>>'{systemRecovery,sourceRunId}' = ${evidence}->>'runId'
    and (${adoptedExport} or ${retainedFiles}))`;
}

export function blockerHoldCondition() {
  return sql<boolean>`(${issueRecoveryActions.status} in ('active', 'escalated') or ${savingFiles()})`;
}

/** Only fetch runs for file holds in this graph. Use the sweep's source and
 * start bound: a scheduled save may have no attempt and no deadline. */
export async function pendingFileSaveIssueIds(db: Db, companyId: string, actionIds: string[]) {
  // The recovery services themselves import the issue reader.
  const { savedWorkRecoveryPending, SAVED_WORK_RECOVERY_START_BOUND_MS } = await import("./recovery/assigned-work-invariant.js");
  const { isExhaustedStopProofWait, readSystemRecovery, stopProofRearmsSpent } = await import("./system-recovery-state.js");
  const { terminalWorkspaceRunStates, workspaceRecoverySourceEligible } = await import("./workspace-recovery-source.js");
  const { evidence } = issueRecoveryActions;
  const now = new Date();
  const nowMs = now.getTime();
  const rows = await db.select({ issueId: issueRecoveryActions.sourceIssueId, actionId: issueRecoveryActions.id,
    runId: heartbeatRuns.id, sourceFinishedAt: heartbeatRuns.finishedAt,
    systemRecovery: sql<unknown>`${evidence}->'systemRecovery'`,
    stopProofRecovery: sql<unknown>`${evidence}->'stopProofRecovery'`,
    activeAt: sql<unknown>`${evidence}->'systemRecoveryActiveAt'`,
    checkKind: sql<string | null>`${evidence}#>>'{freshContinuationCheck,kind}'`,
    checkAt: sql<unknown>`case when coalesce(${evidence}#>>'{freshContinuationCheck,sourceRunId}', ${evidence}->>'runId') = ${evidence}->>'runId'
      then ${evidence}#>'{freshContinuationCheck,nextCheckAt}' end`,
  }).from(issueRecoveryActions).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
    eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${evidence}->>'runId'`))))
    // The old run can still owe files after reassignment, but it cannot do the new owner's work.
    .innerJoin(issues, and(eq(issues.companyId, issueRecoveryActions.companyId),
      eq(issues.id, issueRecoveryActions.sourceIssueId), eq(issues.assigneeAgentId, heartbeatRuns.agentId)))
    .where(and(eq(issueRecoveryActions.companyId, companyId), inArray(issueRecoveryActions.id, actionIds),
      savingFiles(), inArray(heartbeatRuns.status, terminalWorkspaceRunStates), workspaceRecoverySourceEligible()));
  const backedOff: { issueId: string; runId: string }[] = [];
  const saving = rows.filter(row => {
    const recovery = readSystemRecovery(row);
    if (!recovery) return false;
    const check = row.checkKind === "exact_recovery_pending" && typeof row.checkAt === "number" && Number.isSafeInteger(row.checkAt)
      ? row.checkAt : null;
    if (recovery.state === "exhausted") {
      // A pending same-source check is work in its own right, even after the last re-arm.
      // Between checks only an unconfirmed stop with remaining attempts can cover the hold.
      return (check !== null && check > nowMs)
        || (row.checkKind !== "person_owned" && isExhaustedStopProofWait(recovery) && !stopProofRearmsSpent(row));
    }
    if (recovery.state === "complete") {
      // Fork: a completed save's hourly back-off covers only until it is due.
      // It neither extends the save budget nor gets the exact-recovery start window.
      if (row.checkKind === "backoff") {
        const due = typeof row.checkAt === "string" && /^\d+$/.test(row.checkAt) ? Number(row.checkAt) : row.checkAt;
        if (typeof due === "number" && Number.isSafeInteger(due) && due > nowMs) backedOff.push(row);
        return false;
      }
      // The save ended. Give only its due continuation the ordinary start window, measured from due time.
      return check !== null && check <= nowMs && nowMs - check < SAVED_WORK_RECOVERY_START_BOUND_MS;
    }
    if (recovery.state === "awaiting_evidence" && recovery.deadlineAt === null) return false;
    // The disposition worker can keep checking an idle save. Its checks are not save progress.
    const inTime = savedWorkRecoveryPending({ ...row, state: recovery.state, nextAttemptAt: recovery.nextAttemptAt,
      activeAt: typeof row.activeAt === "number" && Number.isFinite(row.activeAt) ? row.activeAt : null }, now);
    // Past its deadline this save gets no further try. One that is running may still end. Otherwise the scheduled check can go on
    // without these files, under the same terms as after a back-off.
    if (recovery.state !== "running" && recovery.deadlineAt !== null && recovery.deadlineAt <= nowMs) {
      if (inTime) backedOff.push(row);
      return false;
    }
    return inTime;
  }).map(row => row.issueId);
  return backedOff.length ? [...saving, ...await failureOwnedBlocks(db, companyId, backedOff)] : saving;
}

/** Fork: the scheduled check continues a task only while the run's failure still owns its Blocked status. A person or another
 * decision can block the task anew meanwhile. That block is not the check's to lift, so it must show. The check asks the same. */
async function failureOwnedBlocks(db: Db, companyId: string, waiting: { issueId: string; runId: string }[]) {
  const { failureOwnsBlock } = await import("./fresh-continuation-eligibility.js");
  const { holdOwnsBlockedStatus } = await import("./recovery-hold-blocked-status.js");
  const { evidence } = issueRecoveryActions;
  const ofRun = sql<boolean>`coalesce(${evidence}->>'runId' = ${heartbeatRuns.id}::text or ${evidence}->>'sourceRunId' = ${heartbeatRuns.id}::text, false)`;
  // The run notes its block on the hold that is open then. That can be the hold of the run before it.
  const notesBlock = sql<boolean>`coalesce(${evidence}#>>'{nativeFailureBlock,runId}' = ${heartbeatRuns.id}::text, false)`;
  const rows = await db.select({ run: { id: heartbeatRuns.id, finishedAt: heartbeatRuns.finishedAt, errorCode: heartbeatRuns.errorCode },
    issue: { id: issues.id, status: issues.status, statusVersion: issues.statusVersion, lastStatusDecisionId: issues.lastStatusDecisionId,
      blockedTransitionAt: issues.blockedTransitionAt }, hold: issueRecoveryActions, ofRun, notesBlock,
  }).from(issueRecoveryActions).innerJoin(issues, and(eq(issues.companyId, companyId), eq(issues.id, issueRecoveryActions.sourceIssueId)))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, waiting.map(row => row.runId)), or(ofRun, notesBlock)))
    // The tasks' ids let the index on company and source task serve this.
    .where(and(eq(issueRecoveryActions.companyId, companyId), inArray(issueRecoveryActions.sourceIssueId, waiting.map(row => row.issueId))));
  return waiting.filter(({ issueId, runId }) => {
    const about = rows.filter(row => row.issue.id === issueId && row.run.id === runId), holds = about.filter(row => row.ofRun).map(row => row.hold);
    // The check decides for the run as a whole and writes that on one of its holds. Only its newest word counts.
    const checks = holds.map(hold => hold.evidence.freshContinuationCheck as { kind?: unknown; checkedAt?: unknown } | undefined);
    const newest = checks.reduce((a, b) => Number(b?.checkedAt ?? 0) > Number(a?.checkedAt ?? 0) ? b : a, undefined);
    return about.length > 0 && newest?.kind !== "person_owned" && (failureOwnsBlock(holds, about[0]!.issue, about[0]!.run)
      || about.some(row => row.notesBlock && holdOwnsBlockedStatus(row.hold, row.issue, row.run)));
  }).map(row => row.issueId);
}

// The summary projection and the direct probe need only existence. The graph
// reads the actual owner and checks provider resumption before counting a hold.
export function hasOpenRecovery(companyId: SQL, issueId: SQL) {
  return sql<boolean>`exists (select 1 from ${issueRecoveryActions} where ${issueRecoveryActions.companyId} = ${companyId}
    and ${issueRecoveryActions.sourceIssueId} = ${issueId} and ${blockerHoldCondition()})`;
}

export function blockerHoldFields() {
  return {
    systemHeld: sql<boolean>`coalesce(${systemHeldNativeTerminalHoldCondition()}, false)`,
    fileHold: sql<boolean>`coalesce(${savingFiles()}, false)`,
    // The correction runs on the maker's originating task, not this blocked one.
    makerHeld: sql<boolean>`coalesce(${and(
      eq(issueRecoveryActions.kind, "stranded_assigned_issue"), eq(issueRecoveryActions.status, "active"),
      eq(issueRecoveryActions.ownerType, "agent"), inArray(issueRecoveryActions.cause, [...ASSIGNMENT_REFUSALS]),
      sql`${issueRecoveryActions.evidence}->>'routingPolicy' = ${REFUSED_ASSIGNMENT_POLICY}`,
    )}, false)`,
    providerRunId: sql<string | null>`case when ${issueRecoveryActions.cause} = 'native_provider_usage_limit'
      then ${issueRecoveryActions.evidence}->>'runId' end`,
  };
}

export function blockerHoldCoverage(row: {
  sourceIssueId: string; ownerType: string; ownerUserId: string | null; systemHeld: boolean; makerHeld: boolean; providerRunId: string | null;
}, runs: BlockerHoldRuns) {
  const run = row.providerRunId && runs.get(row.providerRunId);
  if (run && run.taskId === row.sourceIssueId && run.resumed) return "resumed";
  return row.systemHeld || row.makerHeld || row.ownerType === "board" || (row.ownerType === "user" && row.ownerUserId)
    ? "covered" : "other";
}

/** Canonical explicit-blocker candidate predicate shared between the probe and BFS. */
export function explicitBlockerCandidateCondition(tableAlias?: "bi") {
  if (tableAlias) {
    return sql`(${sql.raw(tableAlias)}.status <> 'done' or ${sql.raw(tableAlias)}.execution_workspace_id is not null)`;
  }
  return sql`(${issues.status} <> 'done' or ${issues.executionWorkspaceId} is not null)`;
}

/** Canonical open non-hidden child-blocker predicate shared between the probe and BFS. */
export function openChildBlockerCondition(tableAlias?: "child") {
  if (tableAlias) {
    return sql`${sql.raw(tableAlias)}.hidden_at is null and ${sql.raw(tableAlias)}.status not in ('done', 'cancelled')`;
  }
  return sql`${issues.hiddenAt} is null and ${issues.status} not in ('done', 'cancelled')`;
}

/** Canonical live heartbeat-run status predicate shared between the probe and evidence queries. */
export function activeBlockerRunStatusCondition() {
  return sql`${heartbeatRuns.status} in ('queued', 'running')`;
}

/** Canonical active wake status predicate shared between the probe and evidence queries. */
export function blockerAttentionActiveWakeStatusCondition() {
  return sql`${agentWakeupRequests.status} in ('queued', 'deferred_issue_execution')`;
}

/** A deferred receipt without a run saves input; the task's own dependency
 * may still prevent it from dispatching. Linked wakes need a live run. */
export function liveBlockerWakeCondition() {
  return sql`${blockerAttentionActiveWakeStatusCondition()} and (
    (${agentWakeupRequests.runId} is null and ${agentWakeupRequests.status} = 'queued')
    or ${activeBlockerRunStatusCondition()})`;
}

/** In-memory form of liveBlockerWakeCondition for the preloaded attention lane. */
export function liveBlockerWake(row: { status: string; runId: string | null }, liveRunIds: ReadonlySet<string>) {
  return row.runId === null ? row.status === "queued"
    : (row.status === "queued" || row.status === "deferred_issue_execution") && liveRunIds.has(row.runId);
}

/**
 * Pre-probe for blocked roots when `listBlockerAttention` is
 * called without preloaded company-wide run/wake facts. Identifies which
 * blocked roots actually have an unresolved explicit `blocks` relation (or a
 * `done` blocker with an execution workspace that may still be pending
 * finalize) or an open non-hidden child task. Bare roots with an open hold
 * use the same coverage decision as the graph, without walking any edges.
 */
export async function probeBlockedRootsFastPath(
  dbOrTx: { execute: <T>(query: ReturnType<typeof sql>) => Promise<T[]> },
  companyId: string,
  roots: ReadonlyArray<{ id: string; executionRunId?: string | null; hasOpenRecovery?: boolean }>,
): Promise<Map<string, BlockedRootProbeRow>> {
  if (roots.length === 0) return new Map();
  const rootIds = roots.map((root) => root.id);
  const executionRunIds = roots.map((root) => root.executionRunId ?? "");
  const openRecovery = roots.every(root => root.hasOpenRecovery !== undefined)
    ? sql`p.id = any(${sql.param(roots.filter(root => root.hasOpenRecovery).map(root => root.id))}::uuid[])`
    : hasOpenRecovery(sql`${companyId}`, sql`p.id`);
  const rows = await dbOrTx.execute<BlockedRootProbeRow>(sql`
    with blocked_roots as (
      select
        root.id,
        nullif(root.execution_run_id, '')::uuid as execution_run_id
      from unnest(
        ${sql.param(rootIds)}::uuid[],
        ${sql.param(executionRunIds)}::text[]
      ) as root(id, execution_run_id)
    ), probed as (
      select
        b.id,
        b.execution_run_id,
        (
          exists (
            select 1
            from ${issueRelations}
            inner join ${issues} as bi on bi.id = ${issueRelations.issueId}
            where ${issueRelations.companyId} = ${companyId}
              and ${issueRelations.type} = 'blocks'
              and ${issueRelations.relatedIssueId} = b.id
              and bi.company_id = ${companyId}
              and ${explicitBlockerCandidateCondition("bi")}
          )
          or exists (
            select 1
            from ${issues} as child
            where child.company_id = ${companyId}
              and child.parent_id = b.id
              and ${openChildBlockerCondition("child")}
          )
        ) as has_blocker_edge
      from blocked_roots b
    )
    select
      p.id,
      p.has_blocker_edge,
      case
        when p.has_blocker_edge then false
        else (
          (
            p.execution_run_id is not null
            and exists (
              select 1
              from ${heartbeatRuns}
              where ${heartbeatRuns.companyId} = ${companyId}
                and ${heartbeatRuns.id} = p.execution_run_id
                and ${activeBlockerRunStatusCondition()}
            )
          )
          or exists (
            select 1
            from ${agentWakeupRequests}
            left join ${heartbeatRuns}
              on ${heartbeatRuns.id} = ${agentWakeupRequests.runId}
              and ${heartbeatRuns.companyId} = ${companyId}
            where ${agentWakeupRequests.companyId} = ${companyId}
              and ${liveBlockerWakeCondition()}
              and (${agentWakeupRequests.payload} ->> 'issueId') = p.id::text
          )
        )
      end as has_active_work,
      case when p.has_blocker_edge then false else ${openRecovery} end as has_open_recovery
    from probed p
  `);
  return new Map(rows.map(row => [row.id, row]));
}
