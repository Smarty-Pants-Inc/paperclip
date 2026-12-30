import { and, asc, eq, exists, gt, inArray, isNotNull, isNull, ne, not, notExists, or, sql } from "drizzle-orm";
import { heartbeatRuns, issues, issueThreadInteractions, issueWorkProducts, nativeRunFinalizations,
  statusDecisionEffects, statusDecisions, workAssessments, type Db } from "@paperclipai/db";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import type { NativeStatusReassessmentScope } from "../native-status-reassessment-notifications.js";
import { registerScopedDeadlineWork } from "../scoped-deadline-work.js";
import { nativeRunnerOwnershipNotHeldCondition } from "./native-runner-ownership.js";
import { answeredConversationStatusCondition, reassessNativeStatusFromSource } from "./native-status-reassessment.js";
import { nativeWorkspaceFinalizationNotDeferredCondition } from "./native-workspace-finalization-state.js";

type Entry = { id: string; companyId: string; issueId: string; agentId: string; dueAt: number;
  /** What there was to see when this entry was loaded, so before its look. */
  seen?: string };

const MAX_INLINE_PENDING_EFFECT_DECISIONS = 500;

export function nativeStatusReassessmentWork(db: Db, maxRemembered = 20_000) {
  /** By run: what there was to see before its last look that changed nothing. Only this server's memory: after a start,
   * or for the oldest runs beyond the bound, the next hint looks once more. */
  const lookedAt = new Map<string, string>();

  /** Everything that can turn `reassessNativeStatusFromSource`'s "evidence changes nothing" into another answer: the
   * task's status, the run's own rows and events, and each work product, card, approval and attachment (xmin: any write
   * to the row), and the status of subtasks and blockers. A chat has none: each hint looks at it, as before. */
  async function readSeen(runIds: string[]) {
    if (runIds.length === 0) return new Map<string, string>();
    const rows = await db.execute<{ run_id: string; seen: string }>(sql`
      with finalized as materialized (select run_id, issue_id, phase, result_id, assessment_id, decision_id
        from native_run_finalizations where run_id = any(${sql.param(runIds)}::uuid[])),
      task as materialized (select i.id, md5(concat_ws('|', i.status, i.status_version, i.last_status_decision_id,
        (select string_agg(part, ',' order by part) from (
          select concat(p.id, ':', p.xmin) as part from issue_work_products p where p.company_id = i.company_id and p.issue_id = i.id
          union all select concat(t.id, ':', t.xmin) from issue_thread_interactions t where t.company_id = i.company_id and t.issue_id = i.id
          union all select concat(a.id, ':', a.xmin) from issue_approvals l join approvals a on a.id = l.approval_id where l.issue_id = i.id
          union all select concat(f.id, ':', f.xmin) from issue_attachments f where f.company_id = i.company_id and f.issue_id = i.id
          union all select concat(c.id, ':', c.status) from issues c where c.company_id = i.company_id and c.parent_id = i.id
          union all select concat(b.id, ':', b.status) from issue_relations r join issues b on b.id = r.issue_id
            where r.company_id = i.company_id and r.related_issue_id = i.id and r.type = 'blocks') parts))) as seen
        from issues i where i.id in (select issue_id from finalized) and i.conversation_agent_id is null)
      select n.run_id, concat_ws('|', task.seen, n.phase, n.assessment_id, n.decision_id, h.next_event_seq, x.xmin) as seen
      from finalized n join task on task.id = n.issue_id join heartbeat_runs h on h.id = n.run_id
        join native_run_results x on x.id = n.result_id`);
    return new Map(rows.map((row) => [row.run_id, row.seen]));
  }

  /** Pre-read the tiny partial index `status_decision_effects_pending_delivery_idx`
   * once per scan so `candidates()` avoids probing `status_decision_effects` per
   * finalization row when zero or few pending effects exist. */
  async function readPendingEffectDecisionIds(scope?: NativeStatusReassessmentScope): Promise<string[] | null> {
    const rows = await db
      .selectDistinct({ decisionId: statusDecisionEffects.decisionId })
      .from(statusDecisionEffects)
      .where(and(
        scope ? eq(statusDecisionEffects.companyId, scope.companyId) : undefined,
        scope?.issueId ? eq(statusDecisionEffects.issueId, scope.issueId) : undefined,
        inArray(statusDecisionEffects.deliveryState, ["pending", "failed"]),
      ))
      .limit(MAX_INLINE_PENDING_EFFECT_DECISIONS + 1);
    return rows.length <= MAX_INLINE_PENDING_EFFECT_DECISIONS ? rows.map((row) => row.decisionId) : null;
  }

  function candidates(
    scope?: NativeStatusReassessmentScope,
    after?: string,
    runId?: string,
    pendingEffectDecisionIds?: string[] | null,
  ) {
    const projectedVersion = sql`case
      when jsonb_typeof(${statusDecisions.decisionJson}->'projectedStatusVersion') = 'number'
        then (${statusDecisions.decisionJson}->>'projectedStatusVersion')::numeric
      else ${statusDecisions.decisionVersion} - case when ${statusDecisions.decisionJson}->>'statusAction' = 'preserve' then 1 else 0 end
      end`;
    // Each is written once and read twice, so the statement stays under the client's prepared-statement length
    // (packages/db/src/prepared-queries.ts) instead of being parsed and planned on every call.
    // (Each is a nested SQL so that its columns keep their table names inside the subquery, which has no table of its own.)
    const matchesDecisionCondition = sql<boolean>`coalesce(${issues.lastStatusDecisionId} = ${nativeRunFinalizations.decisionId}
      and ${statusDecisions.assessmentId} = ${workAssessments.id} and ${statusDecisions.toStatus} = ${issues.status}
      and ${projectedVersion} = ${issues.statusVersion}, false)`;
    const derived = db.select({
      answered: sql<boolean>`${answeredConversationStatusCondition()}`.as("answered_conversation_status"),
      matches: sql<boolean>`${matchesDecisionCondition}`.as("matches_decision"),
    }).from(sql`(values (1)) as derived_row(one)`).as("derived");
    const answeredConversationStatus = derived.answered;
    const matchesDecision = derived.matches;
    // While the task is in the chat cycle a committed preserve decision is settled for status-only triggers (the evidence
    // and review arms below still select it). Once the task has left the cycle the status change is real: upstream's arm decides.
    const preserveSettled = sql`coalesce(${nativeRunFinalizations.phase} = 'committed'
      and ${statusDecisions.reasonCode} = 'prior_status_terminal_preserved' and ${issues.status} in ('in_progress', 'in_review'), false)`;
    const statusChanged = and(not(answeredConversationStatus), not(preserveSettled), not(matchesDecision), or(ne(workAssessments.priorIssueStatus, issues.status),
      ne(workAssessments.priorStatusVersion, issues.statusVersion)));
    const evidenceChanged = exists(db.select({ id: issueWorkProducts.id }).from(issueWorkProducts).where(and(
      eq(issueWorkProducts.companyId, nativeRunFinalizations.companyId), eq(issueWorkProducts.issueId, nativeRunFinalizations.issueId),
      or(gt(issueWorkProducts.createdAt, workAssessments.createdAt), gt(issueWorkProducts.updatedAt, workAssessments.createdAt)),
    )));
    const retiredReview = exists(db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
      eq(issueThreadInteractions.companyId, nativeRunFinalizations.companyId), eq(issueThreadInteractions.issueId, nativeRunFinalizations.issueId),
      eq(issueThreadInteractions.status, "cancelled"), sql`${issueThreadInteractions.result}->>'reason' = 'automatic_completion_review_removed'`,
      sql`(${issueThreadInteractions.payload}->'target'->>'revisionId' = ${statusDecisions.id}::text
        or ${statusDecisions.decisionJson}->'effects' @> jsonb_build_array(jsonb_build_object('gate',
          jsonb_build_object('kind', 'interaction', 'id', ${issueThreadInteractions.id}::text))))`,
    )));
    const pendingEffectsFilter = pendingEffectDecisionIds === undefined || pendingEffectDecisionIds === null
      ? notExists(db.select({ id: statusDecisionEffects.id }).from(statusDecisionEffects).where(and(
          eq(statusDecisionEffects.companyId, nativeRunFinalizations.companyId), eq(statusDecisionEffects.issueId, nativeRunFinalizations.issueId),
          eq(statusDecisionEffects.decisionId, nativeRunFinalizations.decisionId), inArray(statusDecisionEffects.deliveryState, ["pending", "failed"]),
        )))
      : pendingEffectDecisionIds.length === 0
        ? undefined
        // One array parameter, so every count of pending decisions reads with one statement text.
        : or(
            isNull(nativeRunFinalizations.decisionId),
            sql`not (${nativeRunFinalizations.decisionId} = any(${sql.param(pendingEffectDecisionIds)}::uuid[]))`,
          );
    return db.select({ answeredConversationStatus, runId: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
      issueId: issues.id, issueStatus: issues.status, issueStatusVersion: issues.statusVersion,
      issueDecisionId: issues.lastStatusDecisionId, coordinatorPhase: nativeRunFinalizations.phase,
      assessmentId: workAssessments.id, decisionId: nativeRunFinalizations.decisionId, nativeStatusWakeIntentId: sql<unknown>`${heartbeatRuns.contextSnapshot}->'nativeStatusWakeIntentId'`,
      nextAttemptAt: nativeRunFinalizations.nextAttemptAt, leaseOwner: nativeRunFinalizations.leaseOwner,
      leaseExpiresAt: nativeRunFinalizations.leaseExpiresAt,
    }).from(nativeRunFinalizations)
      .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId),
        eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId), eq(heartbeatRuns.nativeIssueId, nativeRunFinalizations.issueId)))
      .innerJoin(issues, and(eq(issues.id, nativeRunFinalizations.issueId), eq(issues.companyId, nativeRunFinalizations.companyId)))
      .innerJoin(workAssessments, and(eq(workAssessments.id, nativeRunFinalizations.assessmentId),
        eq(workAssessments.companyId, nativeRunFinalizations.companyId), eq(workAssessments.issueId, nativeRunFinalizations.issueId),
        eq(workAssessments.runId, nativeRunFinalizations.runId)))
      .leftJoin(statusDecisions, and(eq(statusDecisions.id, nativeRunFinalizations.decisionId),
        eq(statusDecisions.companyId, nativeRunFinalizations.companyId), eq(statusDecisions.issueId, nativeRunFinalizations.issueId)))
      .crossJoinLateral(derived)
      .where(and(eq(heartbeatRuns.runtimeMode, "native"), nativeRunnerOwnershipNotHeldCondition(),
        ne(nativeRunFinalizations.phase, "terminal_failure"), isNotNull(nativeRunFinalizations.resultId),
        nativeWorkspaceFinalizationNotDeferredCondition(),
        or(isNull(nativeRunFinalizations.leaseOwner), isNotNull(nativeRunFinalizations.leaseExpiresAt)),
        // Prune superseded historical committed runs before consulting `status_decisions`:
        // if a newer decision owns the issue and this assessment did not preserve that decision,
        // `statusAction = 'preserve' AND prior_decision_id = last_status_decision_id` cannot hold.
        sql`not (${nativeRunFinalizations.phase} = 'committed'
          and ${nativeRunFinalizations.decisionId} is not null and ${issues.lastStatusDecisionId} is not null
          and ${issues.lastStatusDecisionId} <> ${nativeRunFinalizations.decisionId}
          and ${workAssessments.priorDecisionId} is distinct from ${issues.lastStatusDecisionId})`,
        sql`not coalesce(${nativeRunFinalizations.phase} = 'committed'
          and ${nativeRunFinalizations.decisionId} is not null and ${issues.lastStatusDecisionId} is not null
          and ${issues.lastStatusDecisionId} <> ${nativeRunFinalizations.decisionId}
          and not coalesce(${statusDecisions.decisionJson}->>'statusAction' = 'preserve'
            and ${workAssessments.priorDecisionId} = ${issues.lastStatusDecisionId}, false), false)`,
        or(statusChanged, evidenceChanged, and(matchesDecision, retiredReview)),
        pendingEffectsFilter,
        scope ? eq(nativeRunFinalizations.companyId, scope.companyId) : undefined,
        scope?.issueId ? eq(nativeRunFinalizations.issueId, scope.issueId) : undefined,
        scope?.runId ? eq(nativeRunFinalizations.runId, scope.runId) : undefined,
        scope?.agentId ? eq(heartbeatRuns.agentId, scope.agentId) : undefined,
        after ? gt(nativeRunFinalizations.runId, after) : undefined,
        runId ? eq(nativeRunFinalizations.runId, runId) : undefined,
      )).orderBy(asc(nativeRunFinalizations.runId)).limit(100);
  }
  function entry(row: Awaited<ReturnType<typeof candidates>>[number]): Entry {
    return { id: row.runId, companyId: row.companyId, issueId: row.issueId, agentId: row.agentId,
      dueAt: Math.max(row.nextAttemptAt?.getTime() ?? 0, row.leaseOwner !== null ? row.leaseExpiresAt!.getTime() : 0) };
  }
  async function load(scope?: NativeStatusReassessmentScope, signal?: AbortSignal, canRun = () => true): Promise<Entry[]> {
    const entries: Entry[] = [];
    const pendingEffectDecisionIds = await readPendingEffectDecisionIds(scope);
    let after: string | undefined;
    while (canRun() && !signal?.aborted) {
      const rows = await candidates(scope, after, undefined, pendingEffectDecisionIds);
      const seen = await readSeen(rows.map((row) => row.runId));
      for (const row of rows) {
        const now = seen.get(row.runId);
        if (now === undefined || lookedAt.get(row.runId) !== now) entries.push({ ...entry(row), seen: now });
      }
      if (rows.length < 100) return entries;
      after = rows[rows.length - 1].runId;
    }
    throw new Error("Native status reassessment discovery stopped");
  }
  async function check(current: Entry, signal?: AbortSignal): Promise<Entry | null> {
    if (signal?.aborted) throw new Error("Native status reassessment stopped");
    const scope = { companyId: current.companyId, issueId: current.issueId, runId: current.id };
    const [source] = await candidates(scope);
    if (!source) return null;
    const due = { ...entry(source), seen: current.seen };
    if (due.dueAt > Date.now()) return due;
    if (signal?.aborted) throw new Error("Native status reassessment stopped");
    const outcome = await reassessNativeStatusFromSource(db, source, { onlyWhenDue: true });
    if (outcome.kind === "unchanged" && outcome.evidenceLooked && current.seen !== undefined) {
      lookedAt.delete(current.id);
      lookedAt.set(current.id, current.seen);
      if (lookedAt.size > maxRemembered) lookedAt.delete(lookedAt.keys().next().value!);
    }
    if (outcome.kind !== "deferred" || !outcome.retry) return null;
    const [remaining] = await candidates(scope);
    if (!remaining) return null;
    const retry = { ...entry(remaining), seen: current.seen };
    return retry.dueAt > Date.now() ? retry : { ...retry, dueAt: Date.now() + 30_000 };
  }
  function register(coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean) {
    return registerScopedDeadlineWork(coordinator, {
      queue: DELIVERY_QUEUES.nativeStatusReassessment,
      decodeScope: (hint: string): NativeStatusReassessmentScope | undefined => hint === "*" ? undefined : JSON.parse(hint),
      matches: (item: Entry, scope?: NativeStatusReassessmentScope) => !scope || item.companyId === scope.companyId
        && (!scope.issueId || item.issueId === scope.issueId) && (!scope.runId || item.id === scope.runId)
        && (!scope.agentId || item.agentId === scope.agentId),
      scopeKey: { entry: (item: Entry) => item.companyId, scope: (scope: NativeStatusReassessmentScope) => scope.companyId },
      load: (scope, signal) => load(scope, signal, canRun),
      check: (item, signal) => {
        if (!canRun()) throw new Error("Native status reassessment paused");
        return check(item, signal);
      },
    }, canRun);
  }
  return { load, check, register };
}
