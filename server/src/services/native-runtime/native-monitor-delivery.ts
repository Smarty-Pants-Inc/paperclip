import { activityLog, agentWakeupRequests, heartbeatRuns, issueComments, nativeRunFinalizations, nativeRunResults, type Db, type issues } from "@paperclipai/db";
import { PROVIDER_QUOTA_MONITOR_SERVICE_NAME } from "@paperclipai/shared";
import { and, desc, eq, gt, inArray, isNotNull, isNull, ne, notInArray, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { parseIssueExecutionState } from "../issue-execution-policy.js";
import { scheduledIssueMonitorWait } from "../issue-monitors.js";
import { nativeEffectiveRunTerminalStateSql } from "./native-accepted-outcome.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";

function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : {};
}

export type NativeMonitorDelivery = { wakeId: string; successorRunId: string };
export type NativePreservedMonitorWait = { agentId: string; nextCheckAt: string; resultId: string };

export function hasClearedNativeMonitorWait(
  issue: typeof issues.$inferSelect,
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "agentId" | "resultJson">,
  acceptedAt: Date,
): boolean {
  if (issue.workMode !== "standard" || !["in_progress", "in_review"].includes(issue.status) ||
      issue.executionRunId !== run.id || (issue.checkoutRunId !== null && issue.checkoutRunId !== run.id) ||
      issue.assigneeAgentId !== run.agentId || issue.assigneeUserId !== null ||
      issue.monitorNextCheckAt !== null || issue.monitorWakeRequestedAt !== null ||
      record(issue.executionPolicy).monitor != null || nativeRunHasStopRequest(run.resultJson)) return false;

  const monitor = parseIssueExecutionState(issue.executionState)?.monitor;
  return Boolean(monitor?.clearedAt && monitor.status === "cleared" && monitor.nextCheckAt === null &&
    monitor.clearReason === "manual" && monitor.serviceName !== PROVIDER_QUOTA_MONITOR_SERVICE_NAME &&
    Date.parse(monitor.clearedAt) >= acceptedAt.getTime());
}

export async function readNativePreservedMonitorWait(
  db: Db,
  binding: { companyId: string; issueId: string; runId: string; agentId: string },
  issue: typeof issues.$inferSelect,
  restore?: "in_progress" | "in_review",
): Promise<NativePreservedMonitorWait | null> {
  if (issue.companyId !== binding.companyId || issue.id !== binding.issueId || issue.workMode !== "standard" ||
      issue.executionRunId !== null || issue.checkoutRunId !== null) return null;
  // A blocked task may receive a check, but the schedule alone cannot
  // settle a released result. Only a verified restore can lift its block.
  if (issue.status === "blocked" && !restore) return null;
  if (restore && (issue.status !== "blocked" || issue.conversationAgentId || issue.unblockDescriptor || issue.monitorWakeRequestedAt)) return null;
  const nextCheckAt = scheduledIssueMonitorWait(restore ? { ...issue, status: restore } : issue, binding.agentId);
  if (!nextCheckAt) return null;
  const source = await readCompletedNativeMonitorResult(db, binding, true,
    issue.conversationAgentId ? undefined : { nextCheckAt, restore: !!restore });
  return source?.hasReceipt ? { agentId: binding.agentId, nextCheckAt, resultId: source.resultId } : null;
}

type MonitorBinding = { companyId: string; issueId: string; runId: string; agentId: string };

async function readCompletedNativeMonitorResult(db: Db, binding: MonitorBinding, allowPendingSuccessProjection = false,
  wait?: { nextCheckAt: string; restore: boolean }) {
  const receipt = sql<boolean>`exists (
    select 1 from jsonb_each(case when jsonb_typeof(${heartbeatRuns.resultJson}->'semanticToolReceipts') = 'object'
      then ${heartbeatRuns.resultJson}->'semanticToolReceipts' else '{}'::jsonb end) receipt
    where receipt.value->>'operationId' = 'set_task_monitor'
      and receipt.value->'result'->>'taskId' = ${binding.issueId}
      and receipt.value->'result'->'monitor'->>'status' = 'scheduled'
      and jsonb_typeof(receipt.value->'result'->'monitor'->'nextCheckAt') = 'string'
  )`;
  // The turn can rely on an earlier booking. To lift a block the latest event must uniquely
  // match the live schedule and predate acceptance, even when this run has its own receipt.
  const booking = wait && sql<boolean>`(select count(*) = 1 and bool_and(b.action = 'issue.monitor_scheduled'
      and b.details->>'nextCheckAt' = ${wait.nextCheckAt} and b.created_at <= ${nativeRunResults.createdAt})
    from (select action, details, created_at from ${activityLog}
      where company_id = ${binding.companyId} and entity_type = 'issue' and entity_id = ${binding.issueId}
        and action in ('issue.monitor_scheduled', 'issue.monitor_cleared', 'issue.monitor_triggered')
      order by created_at desc fetch first row with ties) b)`;
  const [source] = await db.select({ resultId: nativeRunResults.id, finishedAt: heartbeatRuns.finishedAt,
    hasReceipt: !booking ? receipt : wait?.restore ? booking : sql<boolean>`(${receipt} or (${booking}
      and exists (select 1 from jsonb_array_elements(${nativeRunFinalizations.recoveryHistory}) h
        where h->>'kind' = 'preserved_result_finalization' and h->>'resultId' = ${nativeRunResults.id}::text)))`,
  }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(
    eq(nativeRunFinalizations.companyId, binding.companyId), eq(nativeRunFinalizations.issueId, binding.issueId),
    eq(nativeRunFinalizations.runId, heartbeatRuns.id),
  )).innerJoin(nativeRunResults, and(
    eq(nativeRunResults.id, nativeRunFinalizations.resultId), eq(nativeRunResults.companyId, binding.companyId),
    eq(nativeRunResults.issueId, binding.issueId), eq(nativeRunResults.runId, heartbeatRuns.id),
    eq(nativeRunResults.schemaStatus, "accepted"),
  )).where(and(eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
    eq(heartbeatRuns.runtimeMode, "native"),
    allowPendingSuccessProjection
      ? or(
          eq(heartbeatRuns.status, "succeeded"),
          and(
            eq(heartbeatRuns.status, "failed"),
            eq(nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson), "succeeded"),
          ),
        )
      : eq(heartbeatRuns.status, "succeeded"),
    isNotNull(heartbeatRuns.finishedAt),
    ...["cancellation", "nativeCancellation", "executionCancellation", "startupCancellation"].map(key =>
      sql`coalesce(${heartbeatRuns.resultJson}->${key}, 'null'::jsonb) = 'null'::jsonb`),
  )).limit(1);
  return source?.hasReceipt ? source : null;
}

export type NativeSupersededMonitorWait = {
  agentId: string; resultId: string; wakeId: string; commentId: string | null; successorRunId: string | null;
};

export async function readNativeSupersededMonitorWait(db: Db, binding: MonitorBinding,
  issue: typeof issues.$inferSelect, lockProof = false): Promise<NativeSupersededMonitorWait | null> {
  if (issue.companyId !== binding.companyId || issue.id !== binding.issueId ||
      issue.executionRunId === binding.runId || issue.checkoutRunId === binding.runId ||
      scheduledIssueMonitorWait(issue, binding.agentId) !== null) return null;
  const source = await readCompletedNativeMonitorResult(db, binding);
  if (!source?.finishedAt) return null;
  const successor = alias(heartbeatRuns, "monitor_superseding_run");
  const query = db.select({ wakeId: agentWakeupRequests.id, commentId: issueComments.id,
    successorRunId: successor.id }).from(agentWakeupRequests).innerJoin(issueComments, and(
      eq(issueComments.companyId, binding.companyId), eq(issueComments.issueId, binding.issueId),
      eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, agentWakeupRequests.requestedByActorId),
      isNull(issueComments.authorAgentId), isNull(issueComments.createdByRunId),
      isNull(issueComments.deletedAt), isNull(issueComments.sourceTrust),
      gt(issueComments.createdAt, source.finishedAt),
      sql`${issueComments.updatedAt} = ${issueComments.createdAt}`,
      sql`length(trim(${issueComments.body})) > 0`,
      sql`${agentWakeupRequests.payload}->>'commentId' = ${issueComments.id}::text`,
    )).leftJoin(successor, and(eq(successor.id, agentWakeupRequests.runId),
      eq(successor.companyId, binding.companyId), eq(successor.agentId, binding.agentId),
      eq(successor.nativeIssueId, binding.issueId), ne(successor.id, binding.runId),
      eq(successor.wakeupRequestId, agentWakeupRequests.id),
      sql`${successor.contextSnapshot}#>>'{executionContinuation,companyId}' = ${binding.companyId}`,
      sql`${successor.contextSnapshot}#>>'{executionContinuation,issueId}' = ${binding.issueId}`,
      sql`${successor.contextSnapshot}#>>'{executionContinuation,resumeDelta,baseRunId}' = ${binding.runId}`,
      sql`${successor.contextSnapshot}#>>'{executionContinuation,objectiveSource,kind}' = 'comment'`,
      sql`${successor.contextSnapshot}#>>'{executionContinuation,objectiveSource,id}' = ${issueComments.id}::text`,
      sql`${successor.contextSnapshot}#>>'{executionContinuation,objectiveSource,revision}' =
        to_char(${issueComments.updatedAt} at time zone 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')`,
    )).where(and(eq(agentWakeupRequests.companyId, binding.companyId),
      eq(agentWakeupRequests.agentId, binding.agentId), gt(agentWakeupRequests.requestedAt, source.finishedAt),
      inArray(agentWakeupRequests.source, ["automation", "on_demand"]),
      inArray(agentWakeupRequests.reason, ["issue_commented", "issue_reopened_via_comment"]),
      eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${binding.issueId}`,
      notInArray(agentWakeupRequests.status, ["skipped", "cancelled"]),
      or(and(isNull(agentWakeupRequests.runId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"])),
        isNotNull(successor.id)),
    )).orderBy(desc(issueComments.createdAt), desc(issueComments.id)).limit(1);
  const [request] = await (lockProof ? query.for("share", { of: [agentWakeupRequests, issueComments], noWait: true }) : query);
  if (request) return { ...request, agentId: binding.agentId, resultId: source.resultId };
  // Recovery's own queued, never-started continuation of this run is the new
  // action path its lost wait was recorded to wait for. Starting it is held
  // on this run's finalization, so only this proof can release the pair.
  const recovery = db.select({ wakeId: agentWakeupRequests.id, successorRunId: successor.id }).from(successor)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, successor.wakeupRequestId),
      eq(agentWakeupRequests.companyId, binding.companyId), eq(agentWakeupRequests.agentId, binding.agentId)))
    .where(and(eq(successor.companyId, binding.companyId), eq(successor.agentId, binding.agentId),
      eq(successor.retryOfRunId, binding.runId), eq(successor.status, "queued"), isNull(successor.startedAt),
      sql`coalesce(${successor.nativeIssueId}::text, ${successor.contextSnapshot}->>'issueId') = ${binding.issueId}`,
      eq(agentWakeupRequests.reason, "issue_continuation_needed"), eq(agentWakeupRequests.requestedByActorType, "system"),
      eq(agentWakeupRequests.status, "queued"), sql`${agentWakeupRequests.payload}->>'issueId' = ${binding.issueId}`,
    )).orderBy(desc(successor.createdAt), desc(successor.id)).limit(1);
  const [handoff] = await (lockProof ? recovery.for("share", { of: [successor, agentWakeupRequests], noWait: true }) : recovery);
  return handoff ? { ...handoff, commentId: null, agentId: binding.agentId, resultId: source.resultId } : null;
}

// A task event moves the scheduler key, not the booking receipt. Only a
// scheduler wake bound to its actual dispatch time may attest to the old date.
const originalBooking = sql<string>`case when ${agentWakeupRequests.requestedByActorType} = 'system'
  and ${agentWakeupRequests.requestedByActorId} = 'heartbeat_scheduler'
  and ${agentWakeupRequests.idempotencyKey} = 'issue-monitor:' || (${agentWakeupRequests.payload}->>'issueId')
    || ':' || (${agentWakeupRequests.payload}->>'nextCheckAt')
  then ${agentWakeupRequests.payload}->>'monitorBookedFor' end`;

export async function readNativeMonitorSource(
  db: Pick<Db, "select">,
  binding: { companyId: string; issueId: string; runId: string },
): Promise<string | null> {
  const source = alias(heartbeatRuns, "monitor_source");
  const sources = await db.select({ runId: source.id }).from(heartbeatRuns)
    .innerJoin(agentWakeupRequests, and(
      eq(agentWakeupRequests.companyId, binding.companyId),
      eq(agentWakeupRequests.runId, heartbeatRuns.id),
      eq(agentWakeupRequests.agentId, heartbeatRuns.agentId),
      eq(agentWakeupRequests.reason, "issue_monitor_due"),
      ne(agentWakeupRequests.status, "skipped"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${binding.issueId}`,
      sql`${agentWakeupRequests.idempotencyKey} = 'issue-monitor:' || ${binding.issueId} || ':' || (${agentWakeupRequests.payload}->>'nextCheckAt')`,
    ))
    .innerJoin(source, and(
      eq(source.companyId, binding.companyId), eq(source.agentId, heartbeatRuns.agentId),
      eq(source.nativeIssueId, binding.issueId), eq(source.runtimeMode, "native"),
      ne(source.id, heartbeatRuns.id),
      sql`${source.responsibleUserId} is not distinct from ${heartbeatRuns.responsibleUserId}`,
      sql`${source.createdAt} <= ${agentWakeupRequests.createdAt}`,
      sql`exists (select 1 from jsonb_each(case
        when jsonb_typeof(${source.resultJson}->'semanticToolReceipts') = 'object'
        then ${source.resultJson}->'semanticToolReceipts' else '{}'::jsonb end) receipt
        where receipt.value->>'operationId' = 'set_task_monitor'
          and receipt.value->'result'->>'taskId' = ${binding.issueId}
          and receipt.value->'result'->'monitor'->>'status' = 'scheduled'
          and receipt.value->'result'->'monitor'->>'nextCheckAt' = coalesce(${originalBooking}, ${agentWakeupRequests.payload}->>'nextCheckAt'))`,
    ))
    .where(and(eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId),
      eq(boundRunIssueIdSql(), binding.issueId)))
    .groupBy(source.id).limit(2);
  return sources.length === 1 ? sources[0]!.runId : null;
}

/** A dispatched timer is historical delivery evidence, never authority to run again. */
export async function readNativeMonitorDelivery(
  db: Db,
  binding: { companyId: string; issueId: string; runId: string },
): Promise<NativeMonitorDelivery | null> {
  const [run] = await db.select({
    agentId: heartbeatRuns.agentId, resultJson: heartbeatRuns.resultJson,
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, binding.runId),
    eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.nativeIssueId, binding.issueId),
    eq(heartbeatRuns.runtimeMode, "native"),
  ));
  if (!run) return null;
  const keys = Object.values(record(run.resultJson?.semanticToolReceipts)).flatMap(value => {
    const receipt = record(value);
    const result = record(receipt.result), monitor = record(result.monitor);
    if (receipt.operationId !== "set_task_monitor" || result.taskId !== binding.issueId ||
        monitor.status !== "scheduled" || typeof monitor.nextCheckAt !== "string") return [];
    return [`issue-monitor:${binding.issueId}:${monitor.nextCheckAt}`];
  });
  if (!keys.length) return null;
  // The issue index bounds this lookup to one task. Joining the admitted run
  // excludes queued, forged, and cross-company/task delivery references.
  const [delivery] = await db.select({
    wakeId: agentWakeupRequests.id, successorRunId: heartbeatRuns.id,
  }).from(agentWakeupRequests).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.id, agentWakeupRequests.runId),
    eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.agentId, run.agentId),
    ne(heartbeatRuns.id, binding.runId),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId',
      ${heartbeatRuns.contextSnapshot}->>'taskId') = ${binding.issueId}`,
  )).where(and(
    eq(agentWakeupRequests.companyId, binding.companyId),
    eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.reason, "issue_monitor_due"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${binding.issueId}`,
    or(inArray(agentWakeupRequests.idempotencyKey, keys),
      inArray(sql<string>`'issue-monitor:' || ${binding.issueId} || ':' || (${originalBooking})`, keys)),
  )).orderBy(desc(agentWakeupRequests.createdAt), desc(agentWakeupRequests.id)).limit(1);
  return delivery ?? null;
}
