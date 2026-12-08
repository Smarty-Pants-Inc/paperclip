import { agentWakeupRequests, agents, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations, nativeRunResults, statusDecisionEffects, statusDecisions, workAssessments, workspaceOperations, type Db } from "@paperclipai/db";
import { and, desc, eq, inArray, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { readProviderFailure } from "@paperclipai/shared";
import { isConversation } from "../../lib/conversation-wake-policy.js";
import { isAgentAwaitingSetup } from "../../modules/agent-lifecycle/index.js";
import { budgetServiceInTransaction } from "../budgets.js";
import { readChatControlRecoveryStop } from "../chat-control-recovery-stop.js";
import { isAutomaticRecoverySuppressedByPauseHold } from "../recovery/pause-hold-guard.js";
import { nativeEffectiveTerminal } from "./native-accepted-outcome.js";
import { lockNativeGovernanceSources, pendingNativeGovernance } from "./native-governance.js";
import { readCompletedNativeMonitorResult } from "./native-monitor-delivery.js";
import { nativeRunHasStopRequest } from "./native-tool-receipt-limit.js";
import { hasNativeWorkspaceFinalizationOwner } from "./native-workspace-finalization-recovery-state.js";

export const LOST_MONITOR_WAIT = "monitor_wait_authority_lost";
const CONTINUATION_REASON = "issue_continuation_needed";
const successor = alias(heartbeatRuns, "monitor_recovery_successor");

export type NativeMonitorRecoveryHandoff = { successorRunId: string; wakeId: string; sourceDecisionId: string };
type Binding = { companyId: string; issueId: string; runId: string; agentId: string;
  resultId: string; sourceAssessmentId: string; sourceDecisionId: string };

/** The reassessment query supplies these joined coordinator, decision and assessment rows. */
export function recordedLostMonitorWaitCondition() {
  return and(eq(nativeRunFinalizations.phase, "retryable_failure"), eq(nativeRunFinalizations.failureCode, LOST_MONITOR_WAIT),
    isNull(nativeRunFinalizations.leaseOwner), eq(statusDecisions.reasonCode, LOST_MONITOR_WAIT),
    eq(statusDecisions.applicationState, "applied"), eq(statusDecisions.runId, heartbeatRuns.id),
    eq(statusDecisions.assessmentId, workAssessments.id), eq(workAssessments.resultId, nativeRunFinalizations.resultId),
    sql`${statusDecisions.decisionJson}->>'statusAction' = 'preserve'
      and ${statusDecisions.decisionJson}->'effects'->1 is null
      and ${statusDecisions.decisionJson}->'effects' @> jsonb_build_array(jsonb_build_object(
        'kind', 'record_finalization_error', 'cause', ${LOST_MONITOR_WAIT}::text, 'agentId', ${heartbeatRuns.agentId}::text))`,
    eq(workAssessments.priorIssueStatus, issues.status), eq(workAssessments.priorStatusVersion, issues.statusVersion),
    sql`${workAssessments.priorDecisionId} is not distinct from ${issues.lastStatusDecisionId}`,
    eq(issues.status, "in_progress"), eq(issues.workMode, "standard"), eq(issues.assigneeAgentId, heartbeatRuns.agentId),
    isNull(issues.assigneeUserId), isNull(issues.hiddenAt), isNull(issues.executionRunId), isNull(issues.checkoutRunId),
    isNull(issues.monitorNextCheckAt), eq(heartbeatRuns.status, "succeeded"), isNotNull(heartbeatRuns.finishedAt));
}

/** Pre-dispatch runs have a task binding, but not necessarily a native identity yet. */
export function queuedMonitorRecoveryHandoffs(db: Db, run?: typeof heartbeatRuns.$inferSelect) {
  const companyId = run?.companyId ?? heartbeatRuns.companyId;
  const agentId = run?.agentId ?? heartbeatRuns.agentId;
  const issueId = run?.nativeIssueId ?? heartbeatRuns.nativeIssueId;
  const runId = run?.id ?? heartbeatRuns.id;
  const responsibleUserId = run?.responsibleUserId ?? heartbeatRuns.responsibleUserId;
  return db.select({ successorRunId: successor.id, wakeId: agentWakeupRequests.id }).from(successor)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.id, successor.wakeupRequestId),
      eq(agentWakeupRequests.runId, successor.id), eq(agentWakeupRequests.companyId, successor.companyId),
      eq(agentWakeupRequests.agentId, successor.agentId)))
    .where(and(eq(successor.retryOfRunId, runId), eq(successor.companyId, companyId),
      eq(successor.agentId, agentId), eq(successor.responsibleUserId, responsibleUserId),
      eq(successor.scopeKind, "issue"), eq(successor.issueId, issueId),
      or(isNull(successor.nativeIssueId), eq(successor.nativeIssueId, issueId)),
      eq(successor.status, "queued"), isNull(successor.startedAt), isNull(successor.finishedAt),
      isNull(successor.processPid), isNull(successor.processGroupId), isNull(successor.resultJson),
      eq(successor.invocationSource, "automation"), eq(successor.triggerDetail, "system"),
      sql`${successor.contextSnapshot}->>'issueId' = ${issueId}::text
        and coalesce(${successor.contextSnapshot}->>'taskId', ${issueId}::text) = ${issueId}::text`,
      sql`${successor.contextSnapshot}->>'source' = 'issue.productive_terminal_continuation_recovery'`,
      sql`${successor.contextSnapshot}->>'retryOfRunId' = ${runId}::text`,
      sql`${successor.contextSnapshot}->>'wakeReason' = ${CONTINUATION_REASON}`,
      eq(agentWakeupRequests.source, "automation"), eq(agentWakeupRequests.triggerDetail, "system"),
      eq(agentWakeupRequests.requestedByActorType, "system"), isNull(agentWakeupRequests.requestedByActorId),
      eq(agentWakeupRequests.reason, CONTINUATION_REASON), eq(agentWakeupRequests.status, "queued"),
      isNull(agentWakeupRequests.claimedAt), isNull(agentWakeupRequests.finishedAt),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}::text`,
      sql`${agentWakeupRequests.payload}->>'retryOfRunId' = ${runId}::text`));
}

/** The committer calls this again with the issue, source run and coordinator locked. */
export async function readNativeMonitorRecoveryHandoff(db: Db, binding: Binding, issue: typeof issues.$inferSelect,
  expected?: NativeMonitorRecoveryHandoff): Promise<NativeMonitorRecoveryHandoff | null> {
  const { companyId, issueId, runId, agentId, resultId, sourceAssessmentId, sourceDecisionId } = binding;
  const lock = { noWait: true } as const;
  const sourceQuery = db.select({ run: heartbeatRuns }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.id, heartbeatRuns.nativeIssueId), eq(issues.companyId, heartbeatRuns.companyId)))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId)))
    .innerJoin(workAssessments, and(eq(workAssessments.id, nativeRunFinalizations.assessmentId),
      eq(workAssessments.companyId, companyId), eq(workAssessments.issueId, issueId), eq(workAssessments.runId, runId)))
    .innerJoin(statusDecisions, and(eq(statusDecisions.id, nativeRunFinalizations.decisionId),
      eq(statusDecisions.companyId, companyId), eq(statusDecisions.issueId, issueId)))
    .innerJoin(statusDecisionEffects, and(eq(statusDecisionEffects.decisionId, statusDecisions.id),
      eq(statusDecisionEffects.companyId, companyId), eq(statusDecisionEffects.issueId, issueId),
      eq(statusDecisionEffects.effectKind, "record_finalization_error"), eq(statusDecisionEffects.deliveryState, "delivered"),
      eq(statusDecisionEffects.targetType, "issue_recovery_action"), isNotNull(statusDecisionEffects.targetId),
      sql`${statusDecisionEffects.payload}->>'cause' = ${LOST_MONITOR_WAIT}`))
    .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.runtimeMode, "native"),
      eq(nativeRunFinalizations.resultId, resultId), eq(workAssessments.id, sourceAssessmentId),
      eq(statusDecisions.id, sourceDecisionId), recordedLostMonitorWaitCondition())).limit(1);
  const [source] = await (expected ? sourceQuery.for("share", { ...lock, of: [statusDecisionEffects] }) : sourceQuery);
  if (!source || (expected && expected.sourceDecisionId !== sourceDecisionId)) return null;
  const { run } = source;
  if (!run.responsibleUserId || hasNativeWorkspaceFinalizationOwner(run.runnerProfileJson) || run.processPid !== null || run.processGroupId !== null ||
      (run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt.getTime() > Date.now()) ||
      nativeRunHasStopRequest(run.resultJson) || run.resultJson?.personStop || run.resultJson?.pauseTurnStop ||
      readProviderFailure(run.resultJson?.providerFailure)?.category === "quota_exhausted" ||
      (issue.responsibleUserId !== null && issue.responsibleUserId !== run.responsibleUserId)) return null;
  const saved = await readCompletedNativeMonitorResult(db, binding);
  if (saved?.resultId !== resultId) return null;
  const result = db.select().from(nativeRunResults).where(and(eq(nativeRunResults.id, resultId),
    eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.issueId, issueId), eq(nativeRunResults.runId, runId),
    eq(nativeRunResults.schemaStatus, "accepted"))).limit(1);
  const [envelope] = await (expected ? result.for("share", lock) : result);
  if (!envelope) return null;
  const payload = envelope.resultJson.result as { reportedWorkDisposition?: string; continuation?: { kind?: string } } | null;
  const terminal = nativeEffectiveTerminal(envelope.resultJson, (envelope.resultJson.terminal ?? {}) as Record<string, unknown>);
  if (payload?.reportedWorkDisposition !== "yielded" || payload.continuation?.kind !== "monitor" ||
      terminal.runTerminalState !== "succeeded" || terminal.turnTerminalState !== "completed") return null;

  const handoffs = queuedMonitorRecoveryHandoffs(db, run).limit(2);
  const [match, duplicate] = await (expected ? handoffs.for("share", { ...lock, of: [successor, agentWakeupRequests] }) : handoffs);
  if (!match || duplicate || (expected && (match.successorRunId !== expected.successorRunId || match.wakeId !== expected.wakeId))) return null;
  // Do not clear this wait in favor of work that another admission has already superseded.
  const [laterRun] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId), ne(heartbeatRuns.id, match.successorRunId),
    sql`${heartbeatRuns.createdAt} > ${run.createdAt.toISOString()}::timestamptz`,
    or(eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.nativeIssueId, issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`))).limit(1);
  if (laterRun) return null;
  const barrier = db.select({ status: workspaceOperations.status }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, companyId), eq(workspaceOperations.issueId, issueId),
    eq(workspaceOperations.heartbeatRunId, runId), eq(workspaceOperations.phase, "workspace_finalize"),
  )).orderBy(desc(workspaceOperations.createdAt)).limit(1);
  const [workspace] = await (expected ? barrier.for("share", lock) : barrier);
  if (workspace?.status !== "succeeded") return null;
  const leases = db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId));
  if ((await (expected ? leases.for("share", lock) : leases)).some(lease =>
    lease.companyId !== companyId || !lease.releasedAt || !["released", "expired", "failed"].includes(lease.status) ||
    (lease.cleanupStatus !== "success" && !(lease.cleanupStatus === null &&
      ((lease.provider === "local" && !lease.providerLeaseId) ||
       (lease.provider === "ssh" && lease.metadata?.driver === "ssh" && lease.providerLeaseId?.startsWith("ssh://"))))) ||
    (lease.metadata?.pendingCleanupInFlight != null && lease.metadata.pendingCleanupInFlight !== false))) return null;

  const agent = db.select().from(agents).where(and(eq(agents.id, agentId), eq(agents.companyId, companyId)));
  const [assigned] = await (expected ? agent.for("share", lock) : agent);
  if (!assigned || ["paused", "terminated", "pending_approval"].includes(assigned.status) || isAgentAwaitingSetup(assigned) ||
      await isAutomaticRecoverySuppressedByPauseHold(db, companyId, issueId) ||
      (await readChatControlRecoveryStop(db, { companyId, issueId, agentId, sourceRunId: runId }, Boolean(expected))).kind !== "clear" ||
      await budgetServiceInTransaction(db).getInvocationBlock(companyId, agentId, { issueId, projectId: issue.projectId })) return null;
  if (expected) await lockNativeGovernanceSources({ db, companyId, issueId });
  if (await pendingNativeGovernance({ db, companyId, issueId, runId, executionState: issue.executionState })) return null;

  if (isConversation(issue)) {
    // Only an owed turn in the current conversation can justify another run.
    // If this turn already answered (or has a saved final reply), the ordinary
    // presentation path owns it, not this task recovery handoff.
    const anchor = run.contextSnapshot?.conversationReplyBoundaryCommentId ?? run.contextSnapshot?.wakeCommentId ?? run.contextSnapshot?.commentId;
    if (issue.conversationState !== "active" || issue.conversationAgentId !== agentId ||
        issue.conversationUserId !== run.responsibleUserId ||
        run.contextSnapshot?.conversationSessionGeneration !== issue.conversationSessionGeneration ||
        run.resultJson?.presentationDecision || typeof anchor !== "string") return null;
    const input = db.select({ id: issueComments.id }).from(issueComments).where(and(
      sql`${issueComments.id}::text = ${anchor}`, eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
      eq(issueComments.authorType, "user"), eq(issueComments.authorUserId, run.responsibleUserId),
      isNull(issueComments.deletedAt))).limit(1);
    const [message] = await (expected ? input.for("share", lock) : input);
    if (!message) return null;
    const [reply] = await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, runId),
      eq(issueComments.authorAgentId, agentId), eq(issueComments.origin, "comment"))).limit(1);
    const [finalOutput] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.agentId, agentId),
      eq(heartbeatRunEvents.eventType, "item.completed"),
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,kind}' = 'agentMessage'`,
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,channel}' = 'final'`,
      sql`${heartbeatRunEvents.payload}#>>'{prpEvent,payload,text}' ~ '[^[:space:]]'`)).limit(1);
    if (reply || finalOutput) return null;
  }
  return { ...match, sourceDecisionId };
}
