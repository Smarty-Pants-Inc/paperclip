import { and, eq, inArray, sql } from "drizzle-orm";
import { agents, authUsers, issues, issueTreeHolds, type Db } from "@paperclipai/db";

/** Why Retry is refused on a held task. The API's 409 and the page carry the same words. */
export const TASK_RETRY_HELD_CODE = "task_retry_held";

/** A board hold: a paused subtree containing the task (issue_tree_holds mode "pause"), such as a custody hold.
 * Agent, project and company pauses are not holds here: a Retry under them saves files and never runs the agent. */
export type TaskRetryHold = { kind: "tree_hold"; holdId: string; rootIssueId: string; rootIdentifier: string | null;
  ownTask: boolean; reason: string | null; placedBy: string | null };

const clip = (text: string | null | undefined) => {
  const trimmed = text?.trim();
  return trimmed ? (trimmed.length > 200 ? `${trimmed.slice(0, 199)}…` : trimmed) : null;
};

/** One sentence naming the hold, who placed it and why, and the way on. A hold
 * placed on another task (a parent) is named only generically: its reason, placer
 * and identifier belong to that task, which this task's reader may not see. */
export function taskRetryHoldMessage(hold: TaskRetryHold): string {
  if (!hold.ownTask) return "Retry is unavailable. This task is under a hold on a parent task. Release that hold to retry.";
  const reason = clip(hold.reason);
  return `Retry is unavailable. This task is on hold${hold.placedBy ? `, placed by ${hold.placedBy}` : ""}`
    + `${reason ? ` (reason: ${reason})` : ""}. Release the hold to retry.`;
}

/** The hold details this task's reader may see: a parent's hold keeps only its ids. */
export function visibleTaskRetryHold(hold: TaskRetryHold): TaskRetryHold {
  return hold.ownTask ? hold : { ...hold, rootIdentifier: null, reason: null, placedBy: null };
}

/** Names of the people or agents who placed these tree holds. */
export async function treeHoldPlacers(db: Db, companyId: string, holdIds: readonly string[]) {
  if (!holdIds.length) return new Map<string, string | null>();
  const holds = await db.select({ id: issueTreeHolds.id, actorType: issueTreeHolds.createdByActorType,
    userId: issueTreeHolds.createdByUserId, agentId: issueTreeHolds.createdByAgentId })
    .from(issueTreeHolds).where(and(eq(issueTreeHolds.companyId, companyId), inArray(issueTreeHolds.id, [...holdIds])));
  const userIds = [...new Set(holds.flatMap(hold => hold.userId ? [hold.userId] : []))];
  const agentIds = [...new Set(holds.flatMap(hold => hold.agentId ? [hold.agentId] : []))];
  const [users, agentRows] = await Promise.all([
    userIds.length ? db.select({ id: authUsers.id, name: authUsers.name }).from(authUsers).where(inArray(authUsers.id, userIds)) : [],
    agentIds.length ? db.select({ id: agents.id, name: agents.name }).from(agents)
      .where(and(eq(agents.companyId, companyId), inArray(agents.id, agentIds))) : [],
  ]);
  const userName = new Map(users.map(user => [user.id, user.name]));
  const agentName = new Map(agentRows.map(agent => [agent.id, agent.name]));
  return new Map(holds.map(hold => [hold.id, hold.userId ? (userName.get(hold.userId) || "a board user")
    : hold.agentId ? (agentName.get(hold.agentId) ? `the agent ${agentName.get(hold.agentId)}` : "an agent")
    : hold.actorType === "system" ? "Paperclip" : null]));
}

/** A person's plain Retry may park under a single manual pause only when there is
 * nothing to recover. Check the entire history, not just the last failed attempt.
 * Unknown evidence (including a missing bootstrap proof) keeps the refusal. The
 * pause itself remains in force in the wake queue. Never classify reason text. */
export async function personRetryHolds(db: Db, companyId: string, issueIds: string[], anyActivePauseHold?: boolean) {
  const { issueTreeControlService } = await import("./issue-tree-control.js");
  const holds = await issueTreeControlService(db).listActivePauseHoldGates(companyId, issueIds, { anyActivePauseHold });
  const candidates = [...holds.values()].filter(gate => gate.singleBoardPause).map(gate => gate.issueId);
  const parkable = new Set<string>();
  if (!candidates.length) return { holds, parkable };
  const safe = await db.execute<{ id: string }>(sql`
    select i.id from issues i
    join agents a on a.company_id = i.company_id and a.id = i.assignee_agent_id
    join heartbeat_runs r on r.company_id = i.company_id and
      (r.issue_id = i.id or r.native_issue_id = i.id or r.context_snapshot->>'issueId' = i.id::text)
    where i.company_id = ${companyId} and i.id = any(${sql.param(candidates)}::uuid[])
      and a.adapter_type = 'process' and i.conversation_agent_id is null and i.origin_kind <> 'chat_channel'
      and i.execution_workspace_id is null and i.project_workspace_id is null
      and i.execution_run_id is null and i.checkout_run_id is null
      and not exists (select 1 from issue_recovery_actions x where x.company_id = i.company_id
        and (x.source_issue_id = i.id or x.recovery_issue_id = i.id))
      and not exists (select 1 from native_run_finalizations f where f.company_id = i.company_id and f.issue_id = i.id)
      and not exists (select 1 from agent_task_sessions s where s.company_id = i.company_id and s.task_key = i.id::text)
      and not exists (select 1 from native_harness_backups b where b.company_id = i.company_id and b.issue_id = i.id)
      and not exists (select 1 from execution_workspaces w where w.company_id = i.company_id and w.source_issue_id = i.id)
      and not exists (select 1 from environment_leases l where l.company_id = i.company_id and l.issue_id = i.id)
      and not exists (select 1 from chat_conversations c where c.company_id = i.company_id and c.issue_id = i.id)
    group by i.id
    having count(*) = 1 and bool_and((r.issue_id = i.id and r.agent_id = i.assignee_agent_id and r.runtime_mode = 'legacy'
      and r.status = 'failed' and r.finished_at is not null and r.error_code in ('process_failed','setup_failed')
      and r.native_issue_id is null and r.native_session_id is null
      and r.session_id_before is null and r.session_id_after is null and r.runner_instance_id is null
      and r.completion_contract_id is null and r.process_started_at is null and r.process_pid is null
      and r.driver_kind is null and r.native_phase is null and r.retry_of_run_id is null
      and r.external_run_id is null and r.process_group_id is null and r.last_output_seq = 0
      and r.stdout_excerpt is null and r.stderr_excerpt is null and r.last_output_at is null
      and r.exit_code is null and r.signal is null
      and (r.usage_json is null or r.usage_json = '{}'::jsonb or (r.error_code = 'setup_failed'
        and jsonb_typeof(r.usage_json->'ledgerScope') = 'object' and r.usage_json - 'ledgerScope' = '{}'::jsonb))
      and (r.runner_profile_json is null or r.runner_profile_json = '{"adapterDispatch":{"adapterType":"process"}}'::jsonb)
      and case when jsonb_typeof(r.result_json->'executionRecovery') = 'object' then
        (r.result_json->'executionRecovery') - 'preparationSettledAt' = '{"kind":"bootstrap","providerWorkStarted":false}'::jsonb
        and (not (r.result_json ? 'stopReason') or r.result_json->>'stopReason' = 'adapter_failed')
        and (not (r.result_json ? 'failureCause') or (r.error_code = 'setup_failed'
          and jsonb_typeof(r.result_json->'failureCause') = 'string'))
        and r.result_json - array['executionRecovery','effectiveTimeoutSec','stopReason','timeoutConfigured',
          'timeoutFired','timeoutSource','failureCause'] = '{}'::jsonb
      else false end
      and r.context_snapshot->>'issueId' = i.id::text
      and not (r.context_snapshot ?| array['executionWorkspaceId','executionWorkspace','workspaceId','sessionId',
        'conversationSessionGeneration','chatActionId','taskRetryRequestId'])
      and not exists (select 1 from environment_leases l where l.company_id = i.company_id and l.heartbeat_run_id = r.id)
    ) is true)`);
  for (const row of safe) {
    holds.delete(row.id);
    parkable.add(row.id);
  }
  return { holds, parkable };
}

/** Automatic callers, including quota fallback, always respect the full hold. */
export async function readTaskRetryHold(db: Db, issue: { id: string; companyId: string }): Promise<TaskRetryHold | null> {
  return (await taskRetryAdmission(db, issue, false)).hold;
}

export async function taskRetryAdmission(db: Db, issue: { id: string; companyId: string }, personRetry: boolean):
  Promise<{ hold: TaskRetryHold | null; parked: boolean }> {
  const { issueTreeControlService } = await import("./issue-tree-control.js");
  const person = personRetry ? await personRetryHolds(db, issue.companyId, [issue.id]) : null;
  const gate = person ? person.holds.get(issue.id)
    : await issueTreeControlService(db).getActivePauseHoldGate(issue.companyId, issue.id);
  if (!gate) return { hold: null, parked: person?.parkable.has(issue.id) ?? false };
  const [root] = await db.select({ identifier: issues.identifier }).from(issues)
    .where(and(eq(issues.companyId, issue.companyId), eq(issues.id, gate.rootIssueId)));
  const placers = await treeHoldPlacers(db, issue.companyId, [gate.holdId]);
  return { parked: false, hold: { kind: "tree_hold", holdId: gate.holdId, rootIssueId: gate.rootIssueId, rootIdentifier: root?.identifier ?? null,
    ownTask: gate.rootIssueId === issue.id, reason: gate.reason ?? null, placedBy: placers.get(gate.holdId) ?? null } };
}
