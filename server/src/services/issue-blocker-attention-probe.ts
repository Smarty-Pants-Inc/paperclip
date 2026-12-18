import { and, eq, inArray, or, sql } from "drizzle-orm";
import { ASSIGNMENT_REFUSALS, REFUSED_ASSIGNMENT_POLICY } from "./project-access-denial.js";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issueRelations, issues } from "@paperclipai/db";
import { systemHeldNativeTerminalHoldCondition } from "./native-runtime/native-terminal-hold.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

/** An assignment refusal already has its own route: a maker wake or one final
 * recovery card. Do not add a second request to unblock the same task. */
export function recoveryCoversBlock() {
  return or(systemHeldNativeTerminalHoldCondition(), and(
    eq(issueRecoveryActions.kind, "stranded_assigned_issue"), eq(issueRecoveryActions.status, "active"),
    inArray(issueRecoveryActions.cause, [...ASSIGNMENT_REFUSALS]),
    sql`${issueRecoveryActions.evidence}->>'routingPolicy' = ${REFUSED_ASSIGNMENT_POLICY}`,
  ));
}

export type BlockedRootProbeRow = {
  id: string;
  has_blocker_edge: boolean;
  has_active_work: boolean;
};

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

/**
 * Pre-probe for blocked roots when `listBlockerAttention` is
 * called without preloaded company-wide run/wake facts. Identifies which
 * blocked roots actually have an unresolved explicit `blocks` relation (or a
 * `done` blocker with an execution workspace that may still be pending
 * finalize) or an open non-hidden child task. Roots with no edges only depend
 * on whether the root has a live run, an active wake or a system-held native
 * recovery or assignment refusal. Limit the hold lookup to matching failures.
 */
export async function probeBlockedRootsFastPath(
  dbOrTx: { execute: <T>(query: ReturnType<typeof sql>) => Promise<T[]> },
  companyId: string,
  roots: ReadonlyArray<{ id: string; executionRunId?: string | null }>,
): Promise<Map<string, BlockedRootProbeRow>> {
  if (roots.length === 0) return new Map();
  const rootIds = roots.map((root) => root.id);
  const executionRunIds = roots.map((root) => root.executionRunId ?? "");
  const rows = await dbOrTx.execute<BlockedRootProbeRow & { possible_hold: boolean }>(sql`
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
              and ${blockerAttentionActiveWakeStatusCondition()}
              and (${agentWakeupRequests.runId} is null or ${activeBlockerRunStatusCondition()})
              and (${agentWakeupRequests.payload} ->> 'issueId') = p.id::text
          )
        )
      end as has_active_work,
      not p.has_blocker_edge and exists (
        select 1 from ${heartbeatRuns}
        where ${heartbeatRuns.companyId} = ${companyId}
          and ${boundRunIssueIdSql()} = p.id::text
          and (${heartbeatRuns.runtimeMode} = 'native' or ${inArray(heartbeatRuns.errorCode, [...ASSIGNMENT_REFUSALS])})
          and ${heartbeatRuns.status} in ('failed', 'timed_out', 'interrupted', 'cancelled')
      ) as possible_hold
    from probed p
  `);
  const candidates = rows.filter(row => row.possible_hold && !row.has_active_work).map(row => row.id);
  const byId = new Map(rows.map(row => [row.id, row]));
  if (candidates.length) {
    const held = await dbOrTx.execute<{ id: string }>(sql`
      select ${issueRecoveryActions.sourceIssueId} as id from ${issueRecoveryActions}
      where ${issueRecoveryActions.companyId} = ${companyId}
        and ${issueRecoveryActions.sourceIssueId} = any(${sql.param(candidates)}::uuid[])
        and ${recoveryCoversBlock()}
    `);
    for (const row of held) byId.get(row.id)!.has_active_work = true;
  }
  return byId;
}
