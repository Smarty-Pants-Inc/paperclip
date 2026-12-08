import { agentWakeupRequests, heartbeatRuns, issueComments, nativeRunFinalizations, nativeRunResults, type Db, type issues } from "@paperclipai/db";
import { and, desc, eq, gt, inArray, isNotNull, isNull, ne, notInArray, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";
import { scheduledIssueMonitorWait } from "../issue-monitors.js";

function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown> : {};
}

export type NativeMonitorDelivery = { wakeId: string; successorRunId: string };
export type NativePreservedMonitorWait = { agentId: string; nextCheckAt: string; resultId: string };

export async function readNativePreservedMonitorWait(
  db: Db,
  binding: { companyId: string; issueId: string; runId: string; agentId: string },
  issue: typeof issues.$inferSelect,
): Promise<NativePreservedMonitorWait | null> {
  if (issue.companyId !== binding.companyId || issue.id !== binding.issueId || issue.workMode !== "standard" ||
      issue.executionRunId !== null || issue.checkoutRunId !== null) return null;
  const nextCheckAt = scheduledIssueMonitorWait(issue, binding.agentId);
  if (!nextCheckAt) return null;
  const source = await readCompletedNativeMonitorResult(db, binding);
  return source?.hasReceipt ? { agentId: binding.agentId, nextCheckAt, resultId: source.resultId } : null;
}

/** Pre-dispatch runs have a task binding, but not necessarily a native identity yet. */
type RecoverySource = Pick<typeof heartbeatRuns.$inferSelect, "companyId" | "agentId" | "nativeIssueId" | "id" | "responsibleUserId">;
const successor = alias(heartbeatRuns, "monitor_recovery_successor");
const primaryWake = alias(agentWakeupRequests, "monitor_recovery_primary_wake");

export function queuedMonitorRecoveryHandoffs(db: Db, run?: RecoverySource, allowCoalesced = false, lock = false) {
  const companyId = run?.companyId ?? heartbeatRuns.companyId;
  const agentId = run?.agentId ?? heartbeatRuns.agentId;
  const issueId = run?.nativeIssueId ?? heartbeatRuns.nativeIssueId;
  const runId = run?.id ?? heartbeatRuns.id;
  const responsibleUserId = run?.responsibleUserId ?? heartbeatRuns.responsibleUserId;
  const query = db.select({ successorRunId: successor.id, wakeId: primaryWake.id, context: successor.contextSnapshot, payload: primaryWake.payload }).from(successor)
    .innerJoin(primaryWake, and(eq(primaryWake.id, successor.wakeupRequestId),
      eq(primaryWake.runId, successor.id), eq(primaryWake.companyId, successor.companyId),
      eq(primaryWake.agentId, successor.agentId)))
    .where(and(eq(successor.retryOfRunId, runId), eq(successor.companyId, companyId),
      eq(successor.agentId, agentId), eq(successor.responsibleUserId, responsibleUserId),
      eq(successor.scopeKind, "issue"), eq(successor.issueId, issueId),
      or(isNull(successor.nativeIssueId), eq(successor.nativeIssueId, issueId)),
      eq(successor.status, "queued"), isNull(successor.startedAt), isNull(successor.finishedAt),
      isNull(successor.processPid), isNull(successor.processGroupId), isNull(successor.resultJson),
      eq(successor.invocationSource, "automation"), eq(successor.triggerDetail, "system"),
      sql`${successor.contextSnapshot}->>'issueId' = ${issueId}::text
        and coalesce(${successor.contextSnapshot}->>'taskId', ${issueId}::text) = ${issueId}::text`,
      allowCoalesced ? undefined : sql`${successor.contextSnapshot}->>'source' = 'issue.productive_terminal_continuation_recovery'`,
      sql`${successor.contextSnapshot}->>'retryOfRunId' = ${runId}::text`,
      allowCoalesced ? sql`${primaryWake.payload}#>>'{_paperclipWakeContext,source}' = 'issue.productive_terminal_continuation_recovery'`
        : sql`${successor.contextSnapshot}->>'wakeReason' = 'issue_continuation_needed'`,
      eq(primaryWake.source, "automation"), eq(primaryWake.triggerDetail, "system"),
      eq(primaryWake.requestedByActorType, "system"), isNull(primaryWake.requestedByActorId),
      eq(primaryWake.reason, "issue_continuation_needed"), eq(primaryWake.status, "queued"),
      isNull(primaryWake.claimedAt), isNull(primaryWake.finishedAt),
      sql`${primaryWake.payload}->>'issueId' = ${issueId}::text`,
      sql`${primaryWake.payload}->>'retryOfRunId' = ${runId}::text`));
  return lock ? query.for("share", { of: [successor, primaryWake], noWait: true }) : query;
}

export type MonitorBinding = { companyId: string; issueId: string; runId: string; agentId: string };

export async function readCompletedNativeMonitorResult(db: Db, binding: MonitorBinding, lockResult = false) {
  const query = db.select({ resultId: nativeRunResults.id, finishedAt: heartbeatRuns.finishedAt,
    responsibleUserId: heartbeatRuns.responsibleUserId, resultJson: nativeRunResults.resultJson, hasReceipt: sql<boolean>`exists (
    select 1 from jsonb_each(case when jsonb_typeof(${heartbeatRuns.resultJson}->'semanticToolReceipts') = 'object'
      then ${heartbeatRuns.resultJson}->'semanticToolReceipts' else '{}'::jsonb end) receipt
    where receipt.value->>'operationId' = 'set_task_monitor'
      and receipt.value->'result'->>'taskId' = ${binding.issueId}
      and receipt.value->'result'->'monitor'->>'status' = 'scheduled'
      and jsonb_typeof(receipt.value->'result'->'monitor'->'nextCheckAt') = 'string'
  )` }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, and(
    eq(nativeRunFinalizations.companyId, binding.companyId), eq(nativeRunFinalizations.issueId, binding.issueId),
    eq(nativeRunFinalizations.runId, heartbeatRuns.id),
  )).innerJoin(nativeRunResults, and(
    eq(nativeRunResults.id, nativeRunFinalizations.resultId), eq(nativeRunResults.companyId, binding.companyId),
    eq(nativeRunResults.issueId, binding.issueId), eq(nativeRunResults.runId, heartbeatRuns.id),
    eq(nativeRunResults.schemaStatus, "accepted"),
  )).where(and(eq(heartbeatRuns.id, binding.runId), eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
    eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.status, "succeeded"), isNotNull(heartbeatRuns.finishedAt),
    ...["cancellation", "nativeCancellation", "executionCancellation", "startupCancellation"].map(key =>
      sql`coalesce(${heartbeatRuns.resultJson}->${key}, 'null'::jsonb) = 'null'::jsonb`),
  )).limit(1);
  const [source] = await (lockResult ? query.for("share", { of: nativeRunResults, noWait: true }) : query);
  return source?.hasReceipt ? source : null;
}

function newerPersonComment(binding: MonitorBinding, finishedAt: Date) {
  return and(eq(issueComments.companyId, binding.companyId), eq(issueComments.issueId, binding.issueId),
    eq(issueComments.authorType, "user"), isNotNull(issueComments.authorUserId),
    isNull(issueComments.authorAgentId), isNull(issueComments.createdByRunId),
    isNull(issueComments.deletedAt), isNull(issueComments.sourceTrust), gt(issueComments.createdAt, finishedAt),
    sql`length(trim(${issueComments.body})) > 0`);
}

// A committed comment can invalidate a machine decision before its wake has
// been admitted. Only the receipt-backed reader below grants person authority.
export async function hasNewerMonitorPersonComment(db: Db, binding: MonitorBinding, finishedAt: Date) {
  const [comment] = await db.select({ id: issueComments.id }).from(issueComments)
    .where(newerPersonComment(binding, finishedAt)).limit(1);
  return Boolean(comment);
}

export type NativeSupersededMonitorWait = {
  agentId: string; resultId: string; wakeId: string; commentId: string; successorRunId: string | null;
};

export async function readNativeSupersededMonitorWait(db: Db, binding: MonitorBinding,
  issue: typeof issues.$inferSelect, lockProof = false): Promise<NativeSupersededMonitorWait | null> {
  if (issue.companyId !== binding.companyId || issue.id !== binding.issueId ||
      issue.executionRunId === binding.runId || issue.checkoutRunId === binding.runId ||
      scheduledIssueMonitorWait(issue, binding.agentId) !== null) return null;
  const source = await readCompletedNativeMonitorResult(db, binding);
  if (!source?.finishedAt) return null;
  const carriers = issue.assigneeAgentId === binding.agentId && issue.checkoutRunId === null && issue.executionRunId
    ? await queuedMonitorRecoveryHandoffs(db, { ...binding, id: binding.runId, nativeIssueId: binding.issueId,
        responsibleUserId: source.responsibleUserId }, true, lockProof).limit(2)
    : [];
  const [candidate] = carriers;
  const carrier = carriers.length === 1 && candidate?.successorRunId === issue.executionRunId ? candidate : null;
  const carriedIds = carrier ? queuedCommentIdsFromRunContext(carrier.context) : [];
  const batch = carrier ? queuedCommentIdsFromWakePayload(carrier.payload) : [];
  const coalescedIds = batch.length ? carriedIds.filter(id => batch.includes(id)) : carriedIds;
  const successor = alias(heartbeatRuns, "monitor_superseding_run");
  const query = db.select({ wakeId: agentWakeupRequests.id, commentId: issueComments.id,
    successorRunId: carrier ? sql<string | null>`case when ${agentWakeupRequests.reason} in ('issue_execution_same_name', 'issue_execution_deferred')
      then ${carrier.successorRunId}::uuid else ${successor.id} end` : successor.id,
  }).from(agentWakeupRequests).innerJoin(issueComments, and(
      newerPersonComment(binding, source.finishedAt), eq(issueComments.authorUserId, agentWakeupRequests.requestedByActorId),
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
      eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${binding.issueId}`,
      notInArray(agentWakeupRequests.status, ["skipped", "cancelled"]),
      or(and(inArray(agentWakeupRequests.reason, ["issue_commented", "issue_reopened_via_comment"]),
        or(and(isNull(agentWakeupRequests.runId), inArray(agentWakeupRequests.status, ["queued", "deferred_issue_execution"])),
          isNotNull(successor.id))),
        carrier && coalescedIds.length ? and(eq(agentWakeupRequests.status, "coalesced"),
          eq(agentWakeupRequests.reason, "issue_execution_same_name"), eq(agentWakeupRequests.runId, carrier.successorRunId),
          inArray(sql<string>`${issueComments.id}::text`, coalescedIds)) : undefined,
        carrier ? and(eq(agentWakeupRequests.status, "deferred_issue_execution"),
          eq(agentWakeupRequests.reason, "issue_execution_deferred"), isNull(agentWakeupRequests.runId)) : undefined),
    )).orderBy(desc(issueComments.createdAt), desc(issueComments.id)).limit(1);
  const [request] = await (lockProof ? query.for("share", { of: [agentWakeupRequests, issueComments], noWait: true }) : query);
  return request ? { ...request, agentId: binding.agentId, resultId: source.resultId } : null;
}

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
          and receipt.value->'result'->'monitor'->>'nextCheckAt' = ${agentWakeupRequests.payload}->>'nextCheckAt')`,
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
    inArray(agentWakeupRequests.idempotencyKey, keys),
  )).orderBy(desc(agentWakeupRequests.createdAt), desc(agentWakeupRequests.id)).limit(1);
  return delivery ?? null;
}
