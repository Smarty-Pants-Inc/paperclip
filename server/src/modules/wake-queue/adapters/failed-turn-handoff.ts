import { agentWakeupRequests as i, heartbeatRuns as r, type Db } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { canonicalExecutionUuid as uuid } from "../../../services/execution-identity.js";
import { getExecutionBlocker } from "../../../services/execution-blocker.js";
import { undeliveredContinuation } from "../../../services/fresh-continuation-retry-fold.js";
import { readReleaseRun } from "./release-run-read.js";

// Composite owner FKs bind each decision, effect, assessment and result to the same company, issue and run.
const origin = sql`(status_decisions d
  join status_decision_effects e on e.decision_id = d.id and e.effect_kind = 'schedule_retry'
    and e.target_type = 'agent_wakeup_request' and e.delivery_state = 'delivered' and e.payload->>'cause' = 'native_run_failed'
  join work_assessments a on a.id = d.assessment_id
  join native_run_finalizations f on f.run_id = d.run_id and f.result_id = a.result_id and f.phase = 'committed'
  join native_run_results n on n.id = a.result_id and n.schema_status = 'accepted')`;
const source = sql`${r.id} = d.run_id and ${r.runtimeMode} = 'native'`;
const receipt = sql`d.application_state = 'applied' and d.reason_code = 'run_failed_partial_evidence_preserved'
  and ${i.companyId} = d.company_id and ${i.agentId} = ${r.agentId} and ${i.payload}->>'issueId' = d.issue_id::text
  and ${i.id} = ${uuid(sql`e.target_id`)} and d.id = ${uuid(sql`${i.payload}->>'nativeDecisionId'`)}
  and ${i.source} = 'automation' and ${i.triggerDetail} = 'system' and ${i.reason} = 'issue_status_changed'
  and ${i.requestedByActorType} = 'system' and ${i.requestedByActorId} = 'native-status-committer'
  and ${i.payload}->>'retryCause' = 'native_run_failed' and ${i.idempotencyKey} = 'native-status:' || d.id::text || ':retry'`;

export const failedTurnSourceIdSql = () => sql<string | null>`(select d.run_id from ${origin} join ${r} on ${source}
  where ${receipt} group by d.run_id having count(*) = 1)`;

// Walk the coordinator's run-local parent links, not the issue-wide decision sequence.
const currentAuthority = sql<boolean>`exists (
  with recursive chain(id) as (
    select f.assessment_id where f.decision_id is not null
    union
    select w.supersedes_assessment_id from chain
    join work_assessments w on w.id = chain.id and w.result_id = f.result_id
    join status_decisions p on p.company_id = w.company_id and p.assessment_id = w.id
    where p.application_state = 'applied' and p.reason_code = 'prior_status_terminal_preserved'
      and p.decision_json->>'statusAction' = 'preserve' and p.from_status = p.to_status
      and p.decision_json->'effects' = '[{"kind":"append_superseding_assessment"}]'::jsonb
      and (select count(*) = 1 and bool_and(x.effect_kind = 'append_superseding_assessment'
             and x.delivery_state = 'delivered' and x.target_type = 'status_decision' and x.target_id = p.id::text)
           from status_decision_effects x where x.decision_id = p.id)
  ) select 1 from chain where id = d.assessment_id)`;

type Scope = { companyId: string; issueId: string; agentId: string; intentId?: string; sourceRunId?: string; skipUnmarkedInterrupts?: true };

export async function loadFailedTurn(tx: Db, scope: Scope) {
  const [turn, duplicate] = await tx.select({ intent: i, runId: r.id, decisionId: sql<string>`d.id`, currentAuthority })
    .from(r).innerJoin(origin, source).innerJoin(i, receipt)
    .where(and(
      sql`d.company_id = ${scope.companyId} and d.issue_id = ${scope.issueId} and ${r.agentId} = ${scope.agentId}`,
      scope.intentId === undefined ? undefined : eq(i.id, scope.intentId),
      scope.sourceRunId === undefined ? undefined : eq(r.id, scope.sourceRunId),
      scope.skipUnmarkedInterrupts ? sql`(${r.status} not in ('interrupted','timed_out') or ${i.payload}->>'failedTurnDeferredBehindRunId' = ${r.id}::text)` : undefined,
    )).limit(2);
  if (!turn || duplicate) return null;
  const { run } = await readReleaseRun(tx, { companyId: scope.companyId, runId: turn.runId });
  if (run?.runtimeMode !== "native") return null;
  const result = { ...turn, run };
  return scope.skipUnmarkedInterrupts && ["interrupted", "timed_out"].includes(run.status) && !isFailedTurnHandoff(result) ? null : result;
}

type Turn = NonNullable<Awaited<ReturnType<typeof loadFailedTurn>>>;

export function isFailedTurnHandoff({ intent, run }: { intent: typeof i.$inferSelect; run: { id: string; status: string } }) {
  return run.status === "failed" || (["interrupted", "timed_out"].includes(run.status) && intent.payload?.failedTurnDeferredBehindRunId === run.id);
}

export async function failedTurnSuccessor(tx: Db, { intent, run, decisionId }: Turn) {
  const own = sql`(w.source, w.trigger_detail, w.reason, w.requested_by_actor_type) = ('automation', 'system', 'issue_status_changed', 'system')
    and w.requested_by_actor_id = ${`native-status-wake-dispatch:${intent.id}`} and w.idempotency_key = ${intent.idempotencyKey}
    and (w.payload->>'nativeDecisionId', s.context_snapshot->>'nativeStatusWakeIntentId', s.retry_of_run_id) = (${decisionId}, ${intent.id}, ${run.id})`;
  const [successor] = await tx.execute<{ id: string; own: boolean }>(sql`select s.id, (${own}) is true as own
    from heartbeat_runs s join agent_wakeup_requests w on w.id = s.wakeup_request_id and w.run_id = s.id
    where s.company_id = ${intent.companyId} and s.agent_id = ${intent.agentId} and s.issue_id = ${String(intent.payload?.issueId)}
      and w.company_id = s.company_id and w.agent_id = s.agent_id and w.payload->>'issueId' = s.issue_id::text
      and s.context_snapshot->>'issueId' = s.issue_id::text and s.id <> ${run.id} and ((${own}) or
      (w.requested_by_actor_type = 'user' and w.requested_by_actor_id <> '' and (
        (w.source = 'on_demand' and w.trigger_detail = 'manual' and w.reason = 'retry_failed_run' and s.retry_of_run_id = ${run.id}
          and s.context_snapshot->>'taskRetryRequestId' is null) or (s.context_snapshot ? 'explicitUserContinuation' and exists (select 1 from activity_log l
          where l.company_id = s.company_id and l.entity_type = 'issue' and l.entity_id = s.issue_id::text
            and l.action = 'issue.execution_recovery_settled' and l.actor_type = 'user' and l.actor_id = w.requested_by_actor_id
            and l.details->>'continuation' in ('explicit_user_retry', 'explicit_user_message') and l.details->>'taskRetryRequestId' is null
            and l.details->>'runId' = s.id::text and l.details->'previousRunIds' ? ${run.id}))))
      or exists (select 1 from agent_wakeup_requests t where t.id = ${uuid(sql`s.context_snapshot->>'taskRetryRequestId'`)}
        and t.company_id = s.company_id and t.agent_id = s.agent_id and t.payload->>'issueId' = s.issue_id::text
        and t.reason = 'task_retry' and t.status = 'coalesced' and t.run_id = s.id and t.requested_by_actor_type = 'user'
        and t.payload#>>'{taskRetry,actorId}' = t.requested_by_actor_id and t.payload#>>'{taskRetry,generationId}' = t.id::text
        and t.payload->'taskRetry' @> ${JSON.stringify({ schema: "paperclip.task-retry.v1", sourceRunId: run.id })}::jsonb
        and t.idempotency_key like 'task-retry:%' and t.payload#>>'{taskRetry,initiatedBy}' is null)) order by own desc limit 1`);
  return successor ?? null;
}

type FailedTurnRecoveryOwner = { lineageActionId: string | null; effectiveBlockerId: string | null };

export async function failedTurnRecoveryOwner(tx: Db, { intent, run }: Turn): Promise<FailedTurnRecoveryOwner> {
  const { companyId, agentId } = intent, issueId = String(intent.payload?.issueId);
  const ref = intent.status === "skipped" && !intent.runId && intent.finishedAt ? intent.payload?.failedTurnRecoveryActionId : null;
  const pending = await undeliveredContinuation(tx, { companyId, issueId });
  const continuation = sql`h.id = ${pending?.sourceRunId === run.id ? pending.recoveryActionId : null} or
    (h.status = 'resolved' and h.evidence#>>'{executionReconciliation,runId}' = ${run.id} and
      ((s.id is not null and h.evidence->>'continuationDelivery' = 'delivered') or
       (not (h.evidence ? 'freshContinuation') and h.evidence->>'continuationDelivery' = 'pending')))`;
  const [owner] = await tx.execute<{ id: string; continuation: boolean }>(sql`select h.id, (${continuation}) is true as continuation
    from issue_recovery_actions h left join heartbeat_runs s
    on s.id = ${uuid(sql`h.evidence->>'continuationRunId'`)} and s.retry_of_run_id = ${run.id} and s.context_snapshot->>'recoveryActionId' = h.id::text
    and (s.company_id, s.issue_id, s.agent_id) = (h.company_id, h.source_issue_id, h.return_owner_agent_id)
    where h.company_id = ${companyId} and h.source_issue_id = ${issueId} and h.return_owner_agent_id = ${agentId}
      and ((${continuation}) or (h.id::text = ${typeof ref === "string" ? ref : null} and h.kind = 'active_run_watchdog'
        and h.evidence->>'runId' = ${run.id} and h.cause = 'native_continuation_requires_reconciliation'
        and h.fingerprint = ${`native-continuation:${run.id}`})) order by continuation desc limit 1`);
  const blocker = await getExecutionBlocker(tx, companyId, issueId, { recoveryHoldOnly: true });
  const effectiveBlockerId = blocker?.recoveryActionId ?? null;
  return { lineageActionId: owner?.id ?? null, effectiveBlockerId: owner?.continuation && owner.id === effectiveBlockerId ? null : effectiveBlockerId };
}
