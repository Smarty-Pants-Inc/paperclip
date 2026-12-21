import { and, eq, inArray, sql, type SQL } from "drizzle-orm";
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

/** A fresh continuation that has not yet reached its next check is the
 * system's own pending work for that same source run. A passed check or a
 * fallback that gave up belongs to the board. */
function freshContinuationPending(nowMs = Date.now()) {
  const { evidence } = issueRecoveryActions;
  return sql<boolean>`(${evidence}#>>'{freshContinuationCheck,kind}' = 'exact_recovery_pending'
    and case when coalesce(${evidence}#>>'{freshContinuationCheck,nextCheckAt}', '') ~ '^[0-9]+$'
      then (${evidence}#>>'{freshContinuationCheck,nextCheckAt}')::bigint else 0 end > ${nowMs}::bigint
    and coalesce(${evidence}#>>'{freshContinuationCheck,sourceRunId}', ${evidence}->>'runId') = ${evidence}->>'runId')`;
}

/** A resolved no-replay decision can still owe a file save. Only the system's
 * current adoption of that same source covers the task, not the historical
 * decision itself or an exhausted generation returned to the board. A save
 * awaiting stop proof is still the system's own active recovery until its
 * deadline; the sweep applies the start bound. An exhausted save whose fresh
 * continuation still has a pending check stays with the system until it gives
 * up or hands off. */
function savingFiles(nowMs = Date.now()) {
  const { status, outcome, ownerType, evidence } = issueRecoveryActions;
  return sql<boolean>`(${status} = 'resolved' and ${outcome} = 'blocked' and ${ownerType} = 'system'
    and ${evidence} ? 'systemRecovery' and ${evidence}->'siblingWorkspaceRecovery' is null
    and ${evidence}->'workspaceRestoreRecovery'->>'schema' = 'paperclip.workspace-restore-recovery.v1'
    and ${evidence}#>>'{automaticRecovery,policy}' = 'preserve_without_replay_v1'
    and ${evidence}#>>'{automaticRecovery,replay}' = 'blocked'
    and ${evidence}#>>'{automaticRecovery,runId}' = ${evidence}->>'runId'
    and ${evidence}#>>'{systemRecovery,schema}' = 'paperclip.system-recovery.v1'
    and ${evidence}#>>'{systemRecovery,sourceRunId}' = ${evidence}->>'runId'
    and (${evidence}#>>'{systemRecovery,state}' in ('scheduled', 'running')
      or (${evidence}#>>'{systemRecovery,state}' = 'awaiting_evidence'
        and case when jsonb_typeof(${evidence}#>'{systemRecovery,deadlineAt}') = 'number'
          then (${evidence}#>>'{systemRecovery,deadlineAt}')::bigint else 0 end > ${nowMs}::bigint)
      or (${evidence}#>>'{systemRecovery,state}' = 'exhausted' and ${freshContinuationPending(nowMs)})))`;
}

export function blockerHoldCondition() {
  return sql<boolean>`(${issueRecoveryActions.status} in ('active', 'escalated') or ${savingFiles()})`;
}

/** Only fetch runs for file holds in this graph. Use the sweep's source and
 * start bound: a scheduled save may have no attempt and no deadline. */
export async function pendingFileSaveIssueIds(db: Db, companyId: string, actionIds: string[]) {
  // The recovery services themselves import the issue reader.
  const { savedWorkRecoveryPending } = await import("./recovery/assigned-work-invariant.js");
  const { terminalWorkspaceRunStates, workspaceRecoverySourceEligible } = await import("./workspace-recovery-source.js");
  const { evidence } = issueRecoveryActions;
  const now = new Date();
  const nowMs = now.getTime();
  const rows = await db.select({ issueId: issueRecoveryActions.sourceIssueId, actionId: issueRecoveryActions.id,
    runId: heartbeatRuns.id, sourceFinishedAt: heartbeatRuns.finishedAt,
    state: sql<"scheduled" | "running" | "awaiting_evidence">`${evidence}#>>'{systemRecovery,state}'`,
    nextAttemptAt: sql<unknown>`${evidence}#>'{systemRecovery,nextAttemptAt}'`,
    activeAt: sql<unknown>`${evidence}->'systemRecoveryActiveAt'`,
    freshContinuationPending: freshContinuationPending(nowMs),
  }).from(issueRecoveryActions).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
    eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${evidence}->>'runId'`))))
    // The old run can still owe files after reassignment, but it cannot do the new owner's work.
    .innerJoin(issues, and(eq(issues.companyId, issueRecoveryActions.companyId),
      eq(issues.id, issueRecoveryActions.sourceIssueId), eq(issues.assigneeAgentId, heartbeatRuns.agentId)))
    .where(and(eq(issueRecoveryActions.companyId, companyId), inArray(issueRecoveryActions.id, actionIds),
      savingFiles(nowMs), inArray(heartbeatRuns.status, terminalWorkspaceRunStates), workspaceRecoverySourceEligible()));
  const epoch = (value: unknown) => typeof value === "number" && Number.isFinite(value) ? value : null;
  return rows.filter(row => row.freshContinuationPending
      || savedWorkRecoveryPending({ ...row, activeAt: epoch(row.activeAt), nextAttemptAt: epoch(row.nextAttemptAt) }, now))
    .map(row => row.issueId);
}

// The summary projection and the direct probe need only existence. The graph
// reads the actual owner and checks provider resumption before counting a hold.
export function hasOpenRecovery(companyId: SQL, issueId: SQL) {
  return sql<boolean>`exists (select 1 from ${issueRecoveryActions} where ${issueRecoveryActions.companyId} = ${companyId}
    and ${issueRecoveryActions.sourceIssueId} = ${issueId} and ${blockerHoldCondition()})`;
}

export function blockerHoldFields() {
  return {
    systemHeld: sql<boolean>`coalesce(${systemHeldNativeTerminalHoldCondition()} or ${savingFiles()}, false)`,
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
