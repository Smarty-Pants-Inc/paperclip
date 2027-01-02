import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { nativeEffectiveRunTerminalStateSql } from "./native-accepted-outcome.js";
import { activityLog, agents, completionContracts, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
  nativeRunResults, type Db } from "@paperclipai/db";
import { z } from "zod";
import { isCompanyEmergencyStop } from "../governance-pause-stop.js";
import { readRunCancellation } from "../run-cancellation.js";
import { issueTreeControlService } from "../issue-tree-control.js";
import { remoteExecutionHasStopped } from "../remote-execution-termination.js";
import { readSystemRecovery } from "../system-recovery-state.js";
import { completedWorkspaceRecoveryCondition, readWorkspaceRecovery, verifiedWorkspaceRepairReceipt } from "../workspace-recovery-receipt.js";
import { nativeSha256 } from "./canonical.js";
import { hasNewerIssueRun } from "./native-run-ownership.js";

export const nativeWorkspaceFinalizationBlockSchema = z.object({
  schema: z.literal("paperclip.native-workspace-finalization-block.v1"),
  companyId: z.uuid(), issueId: z.uuid(), runId: z.uuid(), agentId: z.uuid(),
  resultId: z.uuid(), resultSha256: z.string().min(1),
  contractId: z.uuid(), contractSha256: z.string().min(1),
  identityContextId: z.uuid().nullable(), responsibleUserId: z.string().nullable(),
  statusVersion: z.number().int().nonnegative(), priorDecisionId: z.uuid().nullable(),
}).strict();

export type PreservedNativeResultFinalization = {
  companyId: string; issueId: string; runId: string; agentId: string;
  actionId: string; generationId: string; resultId: string; resultSha256: string;
  contractId: string; contractSha256: string; statusVersion: number;
  identityContextId: string | null; responsibleUserId: string | null;
  priorDecisionId: string | null; statusRestoration: "owned" | "unproven";
  monitorRestoreStatus?: "in_progress" | "in_review";
  fingerprint: string;
};

export function preservedResultHasStop(result: Record<string, unknown> | null) {
  if (!result) return false;
  const cancellation = result.cancellation as { source?: unknown } | undefined;
  const personStop = result.personStop as { requestedAt?: unknown; afterResult?: unknown } | undefined;
  // Fork: a Stop pressed after the answer was accepted cut no turn, so it takes nothing back from that answer.
  return (personStop?.requestedAt !== undefined && personStop.afterResult !== true) || result.nativeCancellation != null || typeof result.cancelledByUserId === "string"
    || ["user", "board", "agent"].includes(String(result.cancelledByActorType ?? result.interruptedByActorType))
    || result.reassignmentStopRequested === true || ["operator", "queued_message"].includes(String(cancellation?.source));
}

/** Emergency STOP cancels the execution, not an answer already accepted. Only its
 * own run-scoped cancellation may accompany that answer, never a task or user Stop. */
export function stoppedByCompanyOnly(run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "nativeIssueId" | "status" | "errorCode" | "resultJson">) {
  if (!isCompanyEmergencyStop(run)) return false;
  const result = run.resultJson ?? {};
  const cancellation = readRunCancellation(result);
  const startup = result.startupCancellation as Record<string, unknown> | undefined;
  const native = result.nativeCancellation as Record<string, unknown> | undefined;
  return (!result.cancellation || (cancellation?.source === "control_plane" && cancellation.expected && cancellation.initiator.type === "system"))
    && !result.personStop && !result.personStopHeld && !result.pauseTurnStop && !result.treeHoldTurnStop
    && !result.executionCancellation && !result.issueMutationStopId && !result.queuedCommentInterruptQueueId
    && !result.operatorInterrupted && !result.cancelledByAgentId && !result.cancelledIssueId
    && !startup?.budgetEnforcement && !startup?.cancellationRequestId && (!startup || ["company_emergency_stop", "cancelled"].includes(String(startup.errorCode)))
    && (!native || (native.schema === "paperclip.native-cancellation.v1" && native.scope === "run" && native.reasonCode === "cancellation_run_only"
      && native.runId === run.id && native.companyId === run.companyId && native.issueId === run.nativeIssueId))
    && !preservedResultHasStop({ ...result, nativeCancellation: null });
}

/** After success the projection keeps the original error beside the Stop receipts. */
export function savedAcrossCompanyStop(run: Pick<typeof heartbeatRuns.$inferSelect, "status" | "resultJson">) {
  const prior = run.resultJson?.recoveredExecutionFailure as { errorCode?: string } | undefined;
  return run.status === "succeeded" && !!prior && isCompanyEmergencyStop({ status: "cancelled",
    errorCode: prior.errorCode, resultJson: run.resultJson });
}

export async function readPreservedNativeResultFinalization(db: Db, binding: {
  companyId: string; issueId: string; runId: string; agentId: string;
}, lockProof = false, monitor = false): Promise<PreservedNativeResultFinalization | null> {
  const query = db.select({
    issue: { status: issues.status, statusVersion: issues.statusVersion, decisionId: issues.lastStatusDecisionId,
      conversationAgentId: issues.conversationAgentId,
      assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId,
      executionRunId: issues.executionRunId, checkoutRunId: issues.checkoutRunId },
    run: { id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, nativeIssueId: heartbeatRuns.nativeIssueId,
      issueId: heartbeatRuns.issueId, status: heartbeatRuns.status, errorCode: heartbeatRuns.errorCode, createdAt: heartbeatRuns.createdAt,
      identityContextId: heartbeatRuns.activeIdentityContextId, responsibleUserId: heartbeatRuns.responsibleUserId,
      contractSha256: heartbeatRuns.completionContractSha256,
      contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('issueId', ${heartbeatRuns.contextSnapshot}->'issueId')`,
      resultJson: sql<Record<string, unknown>>`case when ${heartbeatRuns.status} = 'cancelled' then ${heartbeatRuns.resultJson}
        else jsonb_build_object('personStop', ${heartbeatRuns.resultJson}->'personStop',
        'nativeCancellation', ${heartbeatRuns.resultJson}->'nativeCancellation',
        'executionCancellation', ${heartbeatRuns.resultJson}->'executionCancellation',
        'cancellation', ${heartbeatRuns.resultJson}->'cancellation',
        'cancelledByUserId', ${heartbeatRuns.resultJson}->'cancelledByUserId',
        'cancelledByActorType', ${heartbeatRuns.resultJson}->'cancelledByActorType',
        'interruptedByActorType', ${heartbeatRuns.resultJson}->'interruptedByActorType',
        'reassignmentStopRequested', ${heartbeatRuns.resultJson}->'reassignmentStopRequested') end`,
      runnerProfileJson: sql<Record<string, unknown>>`jsonb_build_object(
        'nativeWorkspaceSync', ${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync',
        'remoteWorkspace', ${heartbeatRuns.runnerProfileJson}->'remoteWorkspace',
        'legacyWorkspaceRecoveryMigration', ${heartbeatRuns.runnerProfileJson}->'legacyWorkspaceRecoveryMigration',
        'nativeWorkspaceFinalizationOwner', ${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceFinalizationOwner')` },
    result: { id: nativeRunResults.id, sha256: nativeRunResults.canonicalSha256,
      disposition: sql<string>`${nativeRunResults.resultJson}#>>'{result,reportedWorkDisposition}'`,
      continuation: sql<string>`${nativeRunResults.resultJson}#>>'{result,continuation,kind}'`,
      terminalDisposition: sql<string>`${nativeRunResults.resultJson}#>>'{terminal,reportedWorkDisposition}'`,
      terminalState: nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson) },
    contract: { id: completionContracts.id, sha256: completionContracts.canonicalSha256 },
    actionId: issueRecoveryActions.id,
    evidence: sql<Record<string, unknown>>`jsonb_build_object('runId', ${issueRecoveryActions.evidence}->'runId',
      'systemRecovery', ${issueRecoveryActions.evidence}->'systemRecovery',
      'workspaceRecovery', ${issueRecoveryActions.evidence}->'workspaceRecovery',
      'workspaceFinalizationBlock', ${issueRecoveryActions.evidence}->'workspaceFinalizationBlock')`,
    hasRecoveryHistory: sql<boolean>`exists (select 1 from jsonb_array_elements(${nativeRunFinalizations.recoveryHistory}) entry
      where entry->>'kind' = 'preserved_result_finalization' and entry->>'resultId' = ${nativeRunResults.id}::text
        and case when entry ? 'preservationGenerationId'
          then entry->>'preservationGenerationId' = ${issueRecoveryActions.evidence}#>>'{systemRecovery,generationId}'
          else entry->>'generationId' = ${issueRecoveryActions.evidence}#>>'{systemRecovery,generationId}' end)`,
  }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.companyId, binding.companyId), eq(issues.id, binding.issueId)))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, binding.companyId),
      eq(nativeRunFinalizations.issueId, binding.issueId), eq(nativeRunFinalizations.runId, binding.runId)))
    .innerJoin(nativeRunResults, and(eq(nativeRunResults.companyId, binding.companyId),
      eq(nativeRunResults.issueId, binding.issueId), eq(nativeRunResults.runId, binding.runId),
      eq(nativeRunResults.id, nativeRunFinalizations.resultId), eq(nativeRunResults.schemaStatus, "accepted")))
    .innerJoin(completionContracts, and(eq(completionContracts.companyId, binding.companyId),
      eq(completionContracts.issueId, binding.issueId), eq(completionContracts.id, heartbeatRuns.completionContractId),
      eq(completionContracts.id, nativeRunResults.completionContractId)))
    .innerJoin(issueRecoveryActions, and(eq(issueRecoveryActions.companyId, binding.companyId),
      eq(issueRecoveryActions.sourceIssueId, binding.issueId),
      eq(issueRecoveryActions.kind, "active_run_watchdog"),
      inArray(issueRecoveryActions.cause, ["native_workspace_sync_out_unrecoverable", "native_workspace_sync_out_retry_exhausted"]),
      completedWorkspaceRecoveryCondition(binding.runId),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${binding.runId}`))
    .where(and(eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, binding.runId),
      eq(heartbeatRuns.nativeIssueId, binding.issueId), eq(heartbeatRuns.agentId, binding.agentId),
      eq(heartbeatRuns.runtimeMode, "native"), ne(nativeRunFinalizations.phase, "terminal_failure"),
      monitor ? sql`${heartbeatRuns.resultJson}#>'{personStop,requestedAt}' is null
        and ${heartbeatRuns.resultJson}#>'{pauseTurnStop,requestedAt}' is null` : undefined))
    .orderBy(sql`${issueRecoveryActions.createdAt} desc`).limit(1);
  const [row] = await (lockProof ? query.for("share", { noWait: true }) : query);
  if (!row) return null;
  // A booked check never lifts the block after a Stop, not even one that stopped everybody.
  if (row.run.status === "cancelled" ? monitor || !stoppedByCompanyOnly(row.run)
    : !["failed", "succeeded"].includes(row.run.status) || preservedResultHasStop(row.run.resultJson)) return null;
  if (row.issue.assigneeAgentId !== binding.agentId || row.issue.assigneeUserId
    || ["done", "cancelled"].includes(row.issue.status) || row.issue.executionRunId || row.issue.checkoutRunId
    || row.run.runnerProfileJson.nativeWorkspaceFinalizationOwner || !row.hasRecoveryHistory
    || row.run.contractSha256 !== row.contract.sha256 || row.result.terminalState !== "succeeded"
    || row.result.terminalDisposition !== row.result.disposition
    || !(monitor ? row.result.disposition === "yielded" && row.result.continuation === "monitor"
      : row.result.disposition === "yielded" && row.result.continuation === "response_wake"
        || row.issue.conversationAgentId === binding.agentId && ["done", "yielded"].includes(row.result.disposition))) return null;
  const recovery = readSystemRecovery(row.evidence), workspace = readWorkspaceRecovery(row.evidence);
  if (recovery?.state !== "complete" || recovery.sourceRunId !== binding.runId || !recovery.preservationOperationIds.length
    || workspace?.status !== "recovered" || workspace.runId !== binding.runId) return null;
  if (await hasNewerIssueRun(db, binding) || await issueTreeControlService(db).getActivePauseHoldGate(binding.companyId, binding.issueId)
    || !await remoteExecutionHasStopped(db, binding.companyId, binding.runId)) return null;
  const receiptId = await verifiedWorkspaceRepairReceipt(db, row.run);
  if (!receiptId || !recovery.preservationOperationIds.includes(receiptId)) return null;
  const block = nativeWorkspaceFinalizationBlockSchema.safeParse(row.evidence.workspaceFinalizationBlock);
  const statusRestoration = row.issue.status === "blocked" && block.success
    && block.data.companyId === binding.companyId && block.data.issueId === binding.issueId
    && block.data.runId === binding.runId && block.data.agentId === binding.agentId
    && block.data.resultId === row.result.id && block.data.resultSha256 === row.result.sha256
    && block.data.contractId === row.contract.id && block.data.contractSha256 === row.contract.sha256
    && block.data.identityContextId === row.run.identityContextId && block.data.responsibleUserId === row.run.responsibleUserId
    && block.data.statusVersion === Number(row.issue.statusVersion)
    && block.data.priorDecisionId === row.issue.decisionId ? "owned" : "unproven";
  // A monitor needs the exact status the finalizer changed, not just permission to leave Blocked.
  let monitorRestoreStatus: PreservedNativeResultFinalization["monitorRestoreStatus"];
  if (monitor) {
    if (statusRestoration !== "owned") return null;
    const transitions = await db.select({ prior: sql<string>`${activityLog.details}->>'fromStatus'` }).from(activityLog).where(and(
      eq(activityLog.companyId, binding.companyId), eq(activityLog.runId, binding.runId), eq(activityLog.entityId, binding.issueId),
      eq(activityLog.entityType, "issue"), eq(activityLog.action, "issue.updated"), eq(activityLog.actorType, "system"),
      eq(activityLog.actorId, "native-run-finalizer"), sql`${activityLog.details}->>'source' = 'native_finalization'`,
      sql`${activityLog.details}->>'toStatus' = 'blocked'`,
      sql`${activityLog.details}->>'reasonCode' in ('native_workspace_sync_out_retry_exhausted', 'native_workspace_sync_out_unrecoverable')`,
      sql`${activityLog.details}->>'fromStatus' <> 'blocked'`)).limit(2);
    const prior = transitions[0]?.prior;
    if (transitions.length !== 1 || (prior !== "in_progress" && prior !== "in_review")) return null;
    const owner = db.select({ status: agents.status }).from(agents)
      .where(and(eq(agents.companyId, binding.companyId), eq(agents.id, binding.agentId)));
    const [agent] = await (lockProof ? owner.for("share", { noWait: true }) : owner);
    if (!agent || agent.status === "paused") return null;
    monitorRestoreStatus = prior;
  }
  const source: Omit<PreservedNativeResultFinalization, "fingerprint"> = {
    ...(monitorRestoreStatus && { monitorRestoreStatus }),
    companyId: binding.companyId, issueId: binding.issueId, runId: binding.runId, agentId: binding.agentId,
    actionId: row.actionId, generationId: recovery.generationId,
    resultId: row.result.id, resultSha256: row.result.sha256, contractId: row.contract.id,
    contractSha256: row.contract.sha256, statusVersion: Number(row.issue.statusVersion),
    identityContextId: row.run.identityContextId, responsibleUserId: row.run.responsibleUserId,
    priorDecisionId: row.issue.decisionId, statusRestoration };
  return { ...source, fingerprint: nativeSha256({ ...source, receiptId }) };
}
