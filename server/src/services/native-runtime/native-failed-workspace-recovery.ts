import { readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { notifyCancelledWorkspacePreservation, type CancelledWorkspacePreservationScope } from "../cancelled-workspace-preservation-notifications.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerScopedDeadlineWork } from "../scoped-deadline-work.js";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { and, asc, desc, eq, gt, inArray, isNull, lte, or, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, environmentLeases, executionWorkspaces, heartbeatRuns, workspaceRestoreFailureCodesSql, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults, personStopReceipts, workspaceOperations, type Db } from "@paperclipai/db";
import { nativeEffectiveRunTerminalStateSql } from "./native-accepted-outcome.js";
import { readRunCancellation } from "../run-cancellation.js";
import { isCapturePolicyRearmable, readSystemRecovery, renewSpentSave, reserveSystemRecoveryAttempt, spentProviderSave } from "../system-recovery-state.js";
import { updateSystemRecovery } from "../system-recovery.js";
import { undeliveredPersonCommentIds } from "../queued-comment-delivery.js";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";
import { adapterExecutionControls } from "../adapter-execution-control.js";
import { canonicalExecutionUuid } from "../execution-identity.js";
import { NATIVE_PRE_DISPATCH_FAILURE_CODE } from "../heartbeat/run-failure-cause.js";
import { hasNativeExecutionStartEvidence } from "./native-execution-start-evidence.js";
import { NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, REPLACE_BEFORE_REUSE_KEY, REPLACE_BEFORE_REUSE_SCHEMA,
  type ReplaceBeforeReuseMarker } from "./predecessor-retirement.js";
import { NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE } from "./failed-before-provider-turn.js";
import { recordRequiredWorkspaceRestoreFailure } from "../legacy-execution-recovery.js";
import { notifyDeferredWakesForIssue } from "../deferred-execution-notifications.js";
import { verifiedWorkspaceRepairReceipt } from "../workspace-recovery-receipt.js";
import { hasRequiredWorkspaceRecovery, LEGACY_WORKSPACE_RECOVERY_SCHEMA, nativeRunHasNoWorkspaceAccess } from "../workspace-restore-recovery-state.js";
import { logActivity } from "../activity-log.js";
import { readNativeWorkspaceSyncReference } from "./native-workspace-sync.js";
import { nativeRunNeverLaunchedRunner, settleUnchangedNativeWorkspace } from "../environment-lease-release-deferral.js";
import type { NativeRestartRecoveryClaim } from "./native-restart-recovery.js";
import { NativeWorkspaceFinalizationBusyError } from "./native-workspace-finalization-ownership.js";
import { handOffInterruptedSshStop } from "./stopped-ssh-workspace.js";
import { hasAcknowledgedNativeRunStopRequest, hasRecordedUserStopRequest } from "../acknowledged-native-stop.js";
import { logger } from "../../middleware/logger.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { preserveRemoteWorkspacePreparationFailure } from "./native-workspace-finalization-state.js";
import { pinFailedObservedWorkspace } from "./native-observed-workspace-preservation.js";
import { leftToHolderOnEmergencyStop } from "../own-sandbox-stop.fork.js";
import { hasConfirmedSandboxStopAndRetain } from "../sandbox-stop-and-retain.js";
import { preparedRemoteWorkspaceSource } from "../remote-workspace-lifecycle.js";
import { awaitingWorkspaceAdoption, workspaceRecoverySourceEligible } from "../workspace-recovery-source.js";
import { releaseUnchangedRemoteWorkspaceWriterById } from "../remote-workspaces.js";
import { workerStillSavesRunFiles } from "../workspace-recovery-source.js";
import { isSupersededWorkspaceExport, markSupersededWorkspaceExportHold } from "./native-superseded-workspace-export.js";
import { recordRefusedTurnBeforeProviderTurn } from "./refused-turn-follower.js";
import { nativeRunAskedForNoRunner } from "./stopped-before-runner.fork.js";
import { recordStartupRefusalBeforeProviderTurn, settleStartupRefusedNativeWorkspace } from "./startup-refusal-follower.js";
import { runNeverBeganAfterItsWait, waitEndedBeforeItBegan } from "./refused-waiter-end-receipt.js";

const reusableLeasePolicies = ["reuse_by_environment", "reuse_by_execution_workspace"];

/** The exact source the restore recorder can retain. A released reusable lease
 * qualifies only with a confirmed stop-and-retain receipt and the remote
 * workspace binding proof. Native-sync descriptors have no such proof here. */
async function cancelledWorkspaceSource(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "runnerProfileJson">) {
  const leases = await db.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id),
    cancelledWorkspaceSourceLease(),
  ));
  for (const lease of leases) {
    if (lease.status !== "released" || lease.leasePolicy === "ephemeral") return lease;
    if (run.runnerProfileJson?.nativeWorkspaceSync == null && hasConfirmedSandboxStopAndRetain(lease)
      && await preparedRemoteWorkspaceSource(db, lease)) return lease;
  }
  return null;
}

function workspaceRecoveryReference(profile: Record<string, unknown> | null | undefined) {
  const remote = remoteWorkspaceRunReferenceSchema.safeParse(profile?.remoteWorkspace);
  return readNativeWorkspaceSyncReference(profile?.nativeWorkspaceSync) ?? (remote.success ? remote.data : null);
}

/** Fork: earlier versions recorded a second hold when a person wrote while an answered turn's files were still being rescued. The
 * rescue made that turn a success, and nothing settled the hold. Her next message does. It counts only with the committed, accepted
 * success and the verified save of exactly this turn's files. A cancelled or failed turn's hold stays. */
async function settleRescuedTurnHold(db: Db, companyId: string, issueId: string) {
  const held = and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
    eq(issueRecoveryActions.cause, "native_continuation_requires_reconciliation"), eq(issueRecoveryActions.outcome, "blocked"),
    sql`${issueRecoveryActions.evidence}->>'originalFailureCode' = 'native_workspace_sync_out_retry_exhausted'`,
    sql`${issueRecoveryActions.evidence}#>>'{automaticRecovery,replay}' = 'blocked'`);
  const rows = await db.select({ holdId: issueRecoveryActions.id, id: heartbeatRuns.id, companyId: heartbeatRuns.companyId,
    nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId, contextSnapshot: heartbeatRuns.contextSnapshot,
    runnerProfileJson: heartbeatRuns.runnerProfileJson }).from(issueRecoveryActions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId),
      eq(heartbeatRuns.id, canonicalExecutionUuid(sql`${issueRecoveryActions.evidence}->>'runId'`)),
      eq(heartbeatRuns.status, "succeeded"), sql`${issueRecoveryActions.fingerprint} = 'native-workspace:' || ${heartbeatRuns.id}::text`))
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.phase, "committed")))
    .innerJoin(nativeRunResults, and(eq(nativeRunResults.id, nativeRunFinalizations.resultId), eq(nativeRunResults.runId, heartbeatRuns.id),
      eq(nativeRunResults.schemaStatus, "accepted"))).where(held);
  for (const { holdId, ...run } of rows) {
    if (!await verifiedWorkspaceRepairReceipt(db, run)) continue;
    await db.update(issueRecoveryActions).set({ outcome: "restored", updatedAt: new Date(),
      resolutionNote: "The files of this run are saved and its result is accepted. This hold holds nothing any more.",
      evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{automaticRecovery,replay}', '"conversation_continuation"'::jsonb)`,
    }).where(and(held, eq(issueRecoveryActions.id, holdId)));
    await notifyDeferredWakesForIssue(db, { companyId, issueId });
  }
}

/** `newMessageId`: the person's message this admission saves. Only that asks again for files whose rescue is spent. */
export async function preserveTaskRemoteWorkspaceWriter(db: Db, companyId: string, issueId: string, newMessageId: string | null = null) {
  await settleRescuedTurnHold(db, companyId, issueId);
  const [bound] = await db.select({ id: executionWorkspaces.id, metadata: executionWorkspaces.metadata }).from(issues)
    .innerJoin(executionWorkspaces, and(eq(executionWorkspaces.id, issues.executionWorkspaceId),
      eq(executionWorkspaces.companyId, issues.companyId)))
    .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  if (!bound) return;
  const authority = readRemoteWorkspaceAuthority(bound.metadata);
  if (!authority?.dirty || !authority.writerRunId) return;
  const [run] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId,
    nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId,
    contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object('issueId', ${heartbeatRuns.contextSnapshot}->'issueId')`,
    runnerProfileJson: sql<Record<string, unknown>>`jsonb_build_object('remoteWorkspace', ${heartbeatRuns.runnerProfileJson}->'remoteWorkspace',
      'nativeWorkspaceSync', ${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync')`,
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, authority.writerRunId),
    eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.status, "failed"),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text,
      ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issueId}`,
  ));
  const reference = remoteWorkspaceRunReferenceSchema.safeParse(run?.runnerProfileJson.remoteWorkspace);
  if (!run || run.runnerProfileJson.nativeWorkspaceSync != null || !reference.success || reference.data.state !== "prepared"
    || reference.data.workspaceId !== bound.id || reference.data.epoch !== authority.epoch) return;
  try { return await preserveNativeFailedWorkspace(db, run, { newMessageId }); }
  catch (error) { if (!(error instanceof NativeWorkspaceFinalizationBusyError)) throw error; }
}

/** A Stop during an accepted result's copy-back retries ends that copy-back.
 * No finalization exports those files afterwards, so they are kept like the
 * files of any other stopped run. Other accepted results keep their own export
 * repair path. */
function stoppedAcceptedCopyback(coordinator: Pick<typeof nativeRunFinalizations.$inferSelect, "phase" | "failureCode">) {
  return coordinator.phase === "terminal_failure" && coordinator.failureCode === "native_retry_cancelled";
}

/** A copy-back that really failed before the Stop: an accepted result, a failed finalize operation of this run
 * (whatever shape the inline save or a retry left it in: the inline save writes no typed sync code on every
 * failure path), and the failure the finalizer kept on the coordinator. The cancellation alone proves none of it. */
async function provedFailedCopyBack(tx: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "completionContractId">,
  coordinator: Pick<typeof nativeRunFinalizations.$inferSelect, "resultId" | "failureDetail">) {
  const original = (coordinator.failureDetail as Record<string, unknown> | null)?.originalFailureCode;
  if (!coordinator.resultId || !run.completionContractId
    || (original !== "native_workspace_sync_out_failed" && original !== "native_workspace_sync_out_unrecoverable")) return false;
  const [accepted] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id), eq(nativeRunResults.id, coordinator.resultId),
    eq(nativeRunResults.completionContractId, run.completionContractId), eq(nativeRunResults.schemaStatus, "accepted"))).limit(1);
  if (!accepted) return false;
  const [failed] = await tx.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, run.companyId), eq(workspaceOperations.heartbeatRunId, run.id),
    eq(workspaceOperations.phase, "workspace_finalize"), eq(workspaceOperations.status, "failed"))).limit(1);
  return Boolean(failed);
}

/** Fork: the hold which this run's failed copy-back left, while it still owns the files: the file worker can adopt it or take a try
 * from its record (the worker's own questions), or a provider outage spent it. */
async function ownSaveHold(tx: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId">) {
  const holds = await tx.select({ id: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence, updatedAt: issueRecoveryActions.updatedAt })
    .from(issueRecoveryActions).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId),
      eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.nativeIssueId, issueRecoveryActions.sourceIssueId)))
    .where(and(eq(issueRecoveryActions.companyId, run.companyId), sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`,
      eq(issueRecoveryActions.cause, "native_workspace_sync_out_retry_exhausted"),
      or(awaitingWorkspaceAdoption("restore_or_export"), workspaceRecoverySourceEligible())));
  for (const hold of holds) {
    const recovery = readSystemRecovery(hold.evidence);
    if (recovery ? reserveSystemRecoveryAttempt(recovery, Math.max(Date.now(), recovery.nextAttemptAt ?? 0))
      : !("systemRecovery" in hold.evidence)) return { ...hold, recovery, spent: false };
    // A save whose window ended before the worker recorded it is spent too.
    if (recovery && recovery.state !== "complete" && spentProviderSave({ ...recovery, state: "exhausted" }))
      return { ...hold, recovery, spent: true };
  }
  return null;
}

/** Fork: a person's new message asks once more for files whose rescue a provider outage spent, in the transaction that saves the
 * message, so no pass sees the message beside a spent hold. Input that already waited through a rescue does not wait for another. */
async function askForSpentFiles(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string,
  hold: NonNullable<Awaited<ReturnType<typeof ownSaveHold>>>, commentId: string) {
  const [message] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, issueId), eq(issueComments.id, commentId),
    isNull(issueComments.createdByRunId), isNull(issueComments.deletedAt), gt(issueComments.createdAt, hold.updatedAt)));
  if (!message || !hold.recovery) return;
  // An earlier check that found nobody waiting must not delay this message.
  await tx.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} - 'freshContinuationCheck'` })
    .where(and(eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.id, hold.id),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}' = 'person_owned'`));
  const waiting = await tx.select({ payload: agentWakeupRequests.payload,
    retry: sql<boolean>`coalesce(${agentWakeupRequests.payload} ? 'taskRetry' and ${agentWakeupRequests.payload}#>'{taskRetry,initiatedBy}' is null, false)` })
    .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, run.companyId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), eq(agentWakeupRequests.requestedByActorType, "user"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, lte(agentWakeupRequests.requestedAt, hold.updatedAt)));
  if (waiting.some(wake => wake.retry) || (await undeliveredPersonCommentIds(tx, run.companyId, issueId, run.agentId,
    waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)))).length) return;
  const next = renewSpentSave(hold.recovery);
  if (!next || !await updateSystemRecovery(tx, { companyId: run.companyId, issueId, runId: run.id, actionId: hold.id },
    hold.recovery, next)) return;
  await logActivity(tx, { companyId: run.companyId, actorType: "system", actorId: "native-workspace-recovery",
    action: "issue.recovery_generation_replaced", entityType: "issue", entityId: issueId, runId: run.id,
    details: { recoveryActionId: hold.id, previousGeneration: hold.recovery, nextGenerationId: next.generationId, commentId } });
}

/** An accepted cancellation records a cut, not an answer. The original message is on the failed run,
 * not necessarily on a deferred wake. Use the normal interruption decision and its one delivery, and
 * settle the export hold against that decision in the same transaction. Never open a second save. */
async function continueCutTurn(tx: Db, run: typeof heartbeatRuns.$inferSelect, issueId: string, resultId: string, actionId: string, leaseId: string) {
  const { companyId, id: runId } = run;
  const { hasRequestedStopMark } = await import("../explicit-native-continuation.js");
  const { BACKLOG_CONTINUATION_MAX_AGE_MS, continueFreshInTransaction, isHumanGate, settleHoldIntoAbandonedEpochContinuation, waitingPersonReceipt } =
    await import("../fresh-continuation-fallback.js");
  if (!run.finishedAt || !run.completionContractId || Date.now() - run.finishedAt.getTime() > BACKLOG_CONTINUATION_MAX_AGE_MS
    || run.resultJson?.personStopPresses || hasRequestedStopMark(run)
    || (run.resultJson?.cancellation !== undefined && readRunCancellation(run.resultJson)?.expected !== false)) return;
  const [cut] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.companyId, companyId), eq(nativeRunResults.issueId, issueId), eq(nativeRunResults.runId, runId),
    eq(nativeRunResults.id, resultId), eq(nativeRunResults.completionContractId, run.completionContractId),
    eq(nativeRunResults.schemaStatus, "accepted"), eq(nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson), "cancelled"),
    inArray(nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson, "turnTerminalState"), ["interrupted", "cancelled"]),
    sql`not exists (select 1 from ${personStopReceipts} where ${personStopReceipts.runId} = ${runId})`,
    sql`not exists (select 1 from ${activityLog} where ${activityLog.companyId} = ${companyId} and ${activityLog.entityType} = 'heartbeat_run'
      and ${activityLog.entityId} = ${runId} and ${activityLog.action} = 'heartbeat.cancelled')`));
  if (!cut) return;
  // Retry may have renewed the save since this worker was told. Check the actual state, not the
  // deadline: even an expired window can still owe a try that the warm close deferred.
  const [hold, other] = await tx.select({ id: issueRecoveryActions.id, status: issueRecoveryActions.status,
    ownerUserId: issueRecoveryActions.ownerUserId, evidence: issueRecoveryActions.evidence })
    .from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      or(inArray(issueRecoveryActions.status, ["active", "escalated"]), sql`${issueRecoveryActions.evidence}#>>'{automaticRecovery,replay}' = 'blocked'`)))
    .limit(2).for("update");
  const save = readSystemRecovery(hold?.evidence);
  if (other || hold?.id !== actionId || !["active", "escalated"].includes(hold.status) || isHumanGate(hold)
    || save?.sourceRunId !== runId || !spentProviderSave(save) || isCapturePolicyRearmable(save)) return;
  // A later message has its own admission checks. Only the original turn needs the interruption route.
  const [waiting] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(waitingPersonReceipt(companyId, issueId)).limit(1);
  const decision = await continueFreshInTransaction(tx, { companyId, runId, trigger: waiting ? "held_recovery" : "recovery_refused" });
  if (decision.kind === "exact_recovery_pending" || decision.kind === "backoff") return decision.retryAt.getTime();
  if (decision.kind !== "continued") return;
  if (!await settleHoldIntoAbandonedEpochContinuation(tx, { companyId, issueId, runId, actionId }))
    throw new Error("cut_turn_workspace_not_settled");
  // The stopped box still owns the unsaved conversation. Ask for replacement before the
  // first start, not after it fails to close that conversation. The cut turn itself holds
  // this lease; acquisition checks the committed snapshot and keeps the spent export's disk.
  const marker: ReplaceBeforeReuseMarker = { schema: REPLACE_BEFORE_REUSE_SCHEMA, runId, predecessorRunId: runId,
    recordedAt: new Date().toISOString() };
  await tx.update(environmentLeases).set({ updatedAt: new Date(),
    metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ [REPLACE_BEFORE_REUSE_KEY]: marker })}::jsonb` })
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, leaseId), eq(environmentLeases.heartbeatRunId, runId),
      eq(environmentLeases.leasePolicy, "reuse_by_environment"), sql`not (${environmentLeases.metadata} ? ${REPLACE_BEFORE_REUSE_KEY})`));
}

export async function preserveNativeFailedWorkspace(db: Db, selected: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "nativeIssueId" | "issueId" | "contextSnapshot" | "runnerProfileJson">,
  options: { allowPreterminal?: boolean; requireCancelledStop?: boolean; restartRecovery?: NativeRestartRecoveryClaim;
    resumeClaim?: { leaseOwner: string; attempt: number }; newMessageId?: string | null;
    recheckSpentExport?: { defer: (at: number) => void } } = {}) {
  if (workspaceRecoveryReference(selected.runnerProfileJson)?.state !== "prepared") return;
  const issueId = selected.nativeIssueId ?? selected.issueId ?? selected.contextSnapshot?.issueId;
  if (typeof issueId !== "string") return;
  return db.transaction(async tx => {
    await tx.execute(sql`select set_config('statement_timeout', '15000', true), set_config('lock_timeout', '1000', true)`);
    const [task] = await tx.select({ id: issues.id, status: issues.status, workspaceId: issues.executionWorkspaceId,
      chat: issues.conversationAgentId, generation: issues.conversationSessionGeneration }).from(issues).where(and(
      eq(issues.id, issueId), eq(issues.companyId, selected.companyId),
    )).for("update");
    if (!task) return;
    const [coordinator] = await tx.select().from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.runId, selected.id), eq(nativeRunFinalizations.companyId, selected.companyId),
      eq(nativeRunFinalizations.issueId, issueId),
    )).for("update");
    if (options.requireCancelledStop && coordinator?.phase !== "terminal_failure") return;
    // Fork: during an Emergency STOP the server that holds the agent is still ending him, also when his run is closed.
    if (await leftToHolderOnEmergencyStop(tx as unknown as Db, selected.id)) throw new NativeWorkspaceFinalizationBusyError();
    const claim = options.restartRecovery;
    const reference = workspaceRecoveryReference(selected.runnerProfileJson)!;
    const ownsClaim = Boolean(options.allowPreterminal && coordinator?.phase === "observed" && claim
      && claim.runId === selected.id && claim.leaseOwner === coordinator.leaseOwner
      && claim.controllerGeneration === coordinator.controllerGeneration && claim.providerAttempt === coordinator.attempt
      && coordinator.leaseExpiresAt && coordinator.leaseExpiresAt.getTime() > Date.now()
      && (claim.kind !== "reattach_remote_runner" || (claim.remote.kind !== "plugin_task" && claim.remote.providerLeaseId === reference.providerLeaseId
        && claim.remote.remoteCwd === reference.remoteCwd)));
    const resume = options.resumeClaim;
    const ownsUnstartedResume = Boolean(options.allowPreterminal && !claim && resume
      && coordinator?.phase === "observed" && !coordinator.resultId
      && coordinator.leaseOwner === resume.leaseOwner && coordinator.attempt === resume.attempt
      && coordinator.leaseExpiresAt && coordinator.leaseExpiresAt.getTime() > Date.now());
    if ((coordinator?.leaseOwner || (claim && coordinator?.phase === "observed")) && !ownsClaim && !ownsUnstartedResume) throw new NativeWorkspaceFinalizationBusyError();
    // A result retired as superseded after its workspace export failed owes
    // the same files as an exhausted copy-back: nothing else exports them, and
    // its writer keeps the workspace until they are saved or set aside.
    const supersededExport = Boolean(coordinator && isSupersededWorkspaceExport(coordinator));
    const exhaustedAcceptedCopyback = Boolean(coordinator?.resultId && coordinator.phase === "terminal_failure"
      && coordinator.failureCode === "native_workspace_sync_out_retry_exhausted") || supersededExport;
    if (options.recheckSpentExport && (!exhaustedAcceptedCopyback || supersededExport || coordinator?.failureDetail?.successorRunId)) return;
    if (!coordinator || (coordinator.resultId && !exhaustedAcceptedCopyback
      && !(options.requireCancelledStop && stoppedAcceptedCopyback(coordinator)))
      || !(options.allowPreterminal ? ["observed", "terminal_failure"] : ["terminal_failure"]).includes(coordinator.phase)) return;
    let [run] = await tx.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.id, selected.id), eq(heartbeatRuns.companyId, selected.companyId),
    )).for("update");
    // Fork: a run that only waited and that the server ended as cancelled leaves its folder as a failed one does.
    const endedWaiter = run?.status === "cancelled" && run.resultJson?.nativeCancellation == null && await runNeverBeganAfterItsWait(tx, run);
    if (!run || run.runtimeMode !== "native" || (!options.allowPreterminal && run.status !== "failed" && !endedWaiter)) return;
    if (options.requireCancelledStop && (run.status !== "cancelled" || !hasAcknowledgedNativeRunStopRequest(run)
      || run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt.getTime() > Date.now())) return;
    const currentReference = workspaceRecoveryReference(run.runnerProfileJson);
    if (!currentReference || currentReference.state !== "prepared"
      || (claim?.kind === "reattach_remote_runner" && (claim.remote.kind === "plugin_task" || claim.remote.providerLeaseId !== currentReference.providerLeaseId
        || claim.remote.remoteCwd !== currentReference.remoteCwd))) return;
    const sourceQuery = tx.select().from(environmentLeases).where(and(
      eq(environmentLeases.id, currentReference.leaseId), eq(environmentLeases.companyId, run.companyId),
      eq(environmentLeases.heartbeatRunId, run.id), eq(environmentLeases.providerLeaseId, currentReference.providerLeaseId),
    )).limit(1);
    const [source] = options.recheckSpentExport ? await sourceQuery.for("update") : await sourceQuery;
    if (!source || source.issueId !== issueId || source.metadata?.remoteCwd !== currentReference.remoteCwd
      || (source.executionWorkspaceId && source.executionWorkspaceId !== currentReference.workspaceId)) return;
    if (exhaustedAcceptedCopyback) {
      // Fork: the hold which the failed save left already rescues these files. A second one for the same files would outlive
      // that rescue: nothing settles it once the run has succeeded, and a person's message would wait on it for good.
      if (!supersededExport && await workerStillSavesRunFiles(tx as unknown as Db, { companyId: run.companyId, issueId, runId: run.id,
        cause: "native_workspace_sync_out_retry_exhausted" })) return;
      const remote = remoteWorkspaceRunReferenceSchema.safeParse(run.runnerProfileJson?.remoteWorkspace);
      if (run.status !== "failed" || !run.finishedAt || !run.completionContractId
        || run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt.getTime() > Date.now()
        || run.runnerProfileJson?.nativeWorkspaceSync != null || !remote.success || remote.data.state !== "prepared"
        || !hasConfirmedSandboxStopAndRetain(source)
        || !await preparedRemoteWorkspaceSource(tx as unknown as Db, source)) return;
      // Fork: the hold which the failed save left already rescues these files. A second one for the same files would outlive
      // that rescue: nothing settles it once the run has succeeded, and a person's message would wait on it for good.
      const own = supersededExport ? null : await ownSaveHold(tx, run);
      if (options.recheckSpentExport) {
        if (!own?.spent || hasRequiredWorkspaceRecovery(run.resultJson) || task.workspaceId !== remote.data.workspaceId
          || run.errorCode !== coordinator.failureCode || run.nativeIssueId !== issueId || adapterExecutionControls.has(run.id)
          || (task.status !== "blocked" && task.status !== "in_progress" && task.status !== "todo")
          || (task.chat && run.contextSnapshot?.conversationSessionGeneration !== task.generation)) return;
        const retryAt = await continueCutTurn(tx as unknown as Db, run, issueId, coordinator.resultId!, own.id, source.id);
        if (retryAt !== undefined) options.recheckSpentExport.defer(retryAt);
        return;
      }
      if (own) {
        // An older server's second hold has its own rescue and its own way on.
        if (own.spent && options.newMessageId && !hasRequiredWorkspaceRecovery(run.resultJson))
          await askForSpentFiles(tx as unknown as Db, run, issueId, own, options.newMessageId);
        return;
      }
      const [accepted] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
        eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.issueId, issueId),
        eq(nativeRunResults.runId, run.id), eq(nativeRunResults.id, coordinator.resultId!),
        eq(nativeRunResults.completionContractId, run.completionContractId), eq(nativeRunResults.schemaStatus, "accepted"),
      )).limit(1);
      if (!accepted) return;
    }
    // Fork: a person's Stop ended this start before it asked for a Runner, and its row is not closed yet. Nothing is recorded
    // for an open row: the teardown under the closed one comes right after, and hands the folder on by the proof below, or
    // records the save there.
    if (options.allowPreterminal && !claim && !coordinator.resultId && run.status === "running" && hasRecordedUserStopRequest(run)
      && await nativeRunAskedForNoRunner(tx, { companyId: run.companyId, runId: run.id })) return;
    // A run that ended without changing its files has nothing to keep: its
    // workspace is handed on at the saved version it started from. A warm
    // follow-up whose turn the controller refused unsent first records that proof,
    // and so does a run whose provider refused to open its session (#23884).
    if (!exhaustedAcceptedCopyback && !coordinator.resultId && coordinator.phase === "terminal_failure")
      run = await recordStartupRefusalBeforeProviderTurn(tx, run, coordinator);
    if (!exhaustedAcceptedCopyback && !coordinator.resultId && coordinator.phase === "terminal_failure"
      && run.runnerProfileJson?.nativeWorkspaceSync == null) run = await recordRefusedTurnBeforeProviderTurn(tx, run);
    if (!exhaustedAcceptedCopyback && !coordinator.resultId && coordinator.phase === "terminal_failure"
      && run.runnerProfileJson?.nativeWorkspaceSync == null
      && await releaseUnchangedRemoteWorkspaceWriterById(tx, { companyId: run.companyId,
        workspaceId: currentReference.workspaceId, runId: run.id })) return;
    // A host-synced workspace whose run the provider refused before any session opened
    // is still the host's saved version: nothing ran there, so its descriptor is settled
    // with the run and nothing is held (#23884). A run that opened a session or ran a
    // turn carries no such proof and is kept below.
    if (!exhaustedAcceptedCopyback && !coordinator.resultId && coordinator.phase === "terminal_failure"
      && run.runnerProfileJson?.nativeWorkspaceSync != null && await settleStartupRefusedNativeWorkspace(tx, run)) return;
    // A run stopped before any provider work (a pause or Stop while it was starting) has no result and its
    // finalizer may still be observed. The same fail-closed proof (remote-workspace-unchanged-proof.ts) hands
    // its workspace on at the saved version it started from; any missing fact keeps the hold below.
    if (!exhaustedAcceptedCopyback && !coordinator.resultId && coordinator.phase === "observed" && run.status === "cancelled"
      && run.runnerProfileJson?.nativeWorkspaceSync == null
      && await releaseUnchangedRemoteWorkspaceWriterById(tx, { companyId: run.companyId,
        workspaceId: currentReference.workspaceId, runId: run.id })) return;
    // The SSH driver has no retained sandbox. Its stopped writer is saved or
    // handed to the board before lease release, not marked as a failed restore here.
    if (source.provider === "ssh" && !coordinator.resultId && run.status === "cancelled"
      && run.resultJson?.cancelledByActorType === "user" && hasAcknowledgedNativeRunStopRequest(run)
      && run.runnerProfileJson?.nativeWorkspaceSync == null) return;
    // A stopped reusable sandbox is retained only with its exact stop receipt
    // while the workspace is still bound to this writer. Otherwise record nothing.
    if (!exhaustedAcceptedCopyback && source.status !== "active" && reusableLeasePolicies.includes(source.leasePolicy) && (!hasConfirmedSandboxStopAndRetain(source)
      || !await preparedRemoteWorkspaceSource(tx as unknown as Db, source))) return;
    // Ownership settlement still applies to workspace-less external sessions.
    // Their Runner descriptor is not evidence that user files need exporting.
    // A Stop ends a copy-back's retries, but it does not make that copy-back succeed: a proved failure stays one.
    const stoppedCopyBackProved = Boolean(options.requireCancelledStop && stoppedAcceptedCopyback(coordinator)
      && await provedFailedCopyBack(tx as unknown as Db, run, coordinator));
    const retainFiles = !nativeRunHasNoWorkspaceAccess(run);
    const alreadyRetained = hasRequiredWorkspaceRecovery(run.resultJson);
    if (retainFiles && !alreadyRetained) await notifyDeliveryWork(tx, DELIVERY_QUEUES.workspaceRecovery);
    let retained = !retainFiles || alreadyRetained ? run : await recordRequiredWorkspaceRestoreFailure(tx as unknown as Db, run, { workspaceRestoreFailure: "restore_failed" }, source,
      // An exhausted copy-back really did not put the files back. Any other stopped run only has them retained.
      // A failed run's files are saved by the system, so its hold is the system's from the start. The heartbeat's
      // failure path records that save before it writes the failed status, so a preterminal save of a still-running
      // non-cancelled run is the same failed run's save. A Stop's hold stays the board's: the board's repair proof
      // (native-reconstruction-intervening-executions.ts) needs it.
      { filesNotPutBack: exhaustedAcceptedCopyback || stoppedCopyBackProved,
        ownedBySystem: !exhaustedAcceptedCopyback && !options.requireCancelledStop
          && (run.status === "failed" || endedWaiter || (options.allowPreterminal && run.status === "running")) });
    if (!retained || retainFiles && !hasRequiredWorkspaceRecovery(retained.resultJson)) return;
    if (options.allowPreterminal && coordinator.phase === "observed") {
      await notifyExecutionRunWork(tx, { companyId: run.companyId, runId: run.id });
      // Fork: a claim is the only way to a launch. None was ever made, or the only one was given back before it asked for a Runner.
      const noRunnerAskedFor = coordinator.failureDetail?.noRunnerAskedFor === true
        || (coordinator.attempt === 0 && coordinator.controllerGeneration === 0 && !coordinator.controllerBootId
          && coordinator.failureDetail?.savedConversationUntouched !== false);
      const [settled] = await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure",
        ...(noRunnerAskedFor && !coordinator.leaseOwner ? { failureDetail: { ...coordinator.failureDetail,
          beforeFirstTurn: true, providerEventsExist: false, noRunnerAskedFor: true } } : {}),
        leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null, nextAttemptAt: null,
        recoveryState: "blocked", failureCode: coordinator.failureCode ?? "native_continuation_requires_reconciliation", updatedAt: new Date(),
      }).where(and(eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.companyId, run.companyId),
        eq(nativeRunFinalizations.issueId, issueId), eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.resultId),
        ownsClaim && claim ? and(eq(nativeRunFinalizations.leaseOwner, claim.leaseOwner),
          eq(nativeRunFinalizations.controllerGeneration, claim.controllerGeneration), eq(nativeRunFinalizations.attempt, claim.providerAttempt),
          gt(nativeRunFinalizations.leaseExpiresAt, sql`now()`))
          : ownsUnstartedResume && resume ? and(eq(nativeRunFinalizations.leaseOwner, resume.leaseOwner),
            eq(nativeRunFinalizations.attempt, resume.attempt), gt(nativeRunFinalizations.leaseExpiresAt, sql`now()`))
            : isNull(nativeRunFinalizations.leaseOwner),
      )).returning({ id: nativeRunFinalizations.runId });
      if (!settled) throw new NativeWorkspaceFinalizationBusyError();
      [retained] = await tx.update(heartbeatRuns).set({ nativePhase: "terminal_failure", nativePhaseUpdatedAt: new Date() })
        .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId))).returning();
    }
    if (supersededExport && retainFiles) await markSupersededWorkspaceExportHold(tx as unknown as Db, retained);
    if (retainFiles && !alreadyRetained) await logActivity(tx as unknown as Db, {
      companyId: run.companyId, actorType: "system", actorId: "native-workspace-recovery",
      action: "issue.workspace_recovery_required", entityType: "issue",
      entityId: issueId,
      agentId: run.agentId, runId: run.id,
      details: { runId: run.id, leaseId: source.id, reason: "native_execution_failed_before_workspace_export" },
    });
    return retained;
  });
}

/**
 * A run that failed before any provider work (the predecessor-retirement fallback: no Runner
 * was launched and no turn ran) owns no live claim on its native coordinator. When its
 * workspace cannot be handed on unchanged, that coordinator ends here without a result, as it
 * does when the workspace is handed on: nothing ran under it. Left `observed` with the spent
 * claim, every save of the run's files (inline, Task Retry, a continuation, the sweeps) reads
 * it as busy or not yet terminal, and the ended writer holds the workspace with no save.
 * The durable preservation work is told in the same transaction, so a save that is not
 * recorded inline is recorded later.
 *
 * `expected` is for a caller that is not the run's own failure path: under the task, coordinator,
 * run and workspace locks (the save's own order), the coordinator must still carry the exact claim
 * that caller read, that claim's lease must have lapsed, and the workspace must still be held by
 * this failed run at its prepared epoch. Anything else changes nothing.
 */
export async function endUnstartedNativeCoordinator(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId">,
  options: { expected?: { issueId: string; leaseOwner: string | null; attempt: number } } = {}): Promise<boolean> {
  return db.transaction(async tx => {
    const expected = options.expected;
    if (expected && !await spentClaimStillBinds(tx, run, expected)) return false;
    await notifyCancelledWorkspacePreservation(tx, { companyId: run.companyId, runId: run.id });
    // A failure code already on the coordinator is kept; only a coordinator with none gets the pre-dispatch code.
    const [ended] = await tx.update(nativeRunFinalizations).set({ phase: "terminal_failure",
      failureCode: sql`coalesce(${nativeRunFinalizations.failureCode}, ${NATIVE_PRE_DISPATCH_FAILURE_CODE})`,
      leaseOwner: null, leaseExpiresAt: null, controlDeadlineAt: null, nextAttemptAt: null, updatedAt: new Date() })
      .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id),
        isNull(nativeRunFinalizations.resultId), inArray(nativeRunFinalizations.phase, ["observed", "retryable_failure"]),
        expected ? and(eq(nativeRunFinalizations.issueId, expected.issueId), eq(nativeRunFinalizations.attempt, expected.attempt),
          expected.leaseOwner === null ? isNull(nativeRunFinalizations.leaseOwner) : and(
            eq(nativeRunFinalizations.leaseOwner, expected.leaseOwner), sql`${nativeRunFinalizations.leaseExpiresAt} <= now()`))
          : undefined))
      .returning({ runId: nativeRunFinalizations.runId });
    return Boolean(ended);
  });
}

/** Under the save's lock order: the exact claim the caller read is still there and lapsed, the run still
 * failed, and its workspace is still held by it at its prepared epoch. */
async function spentClaimStillBinds(tx: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId">,
  expected: { issueId: string; leaseOwner: string | null; attempt: number }) {
  const [task] = await tx.select({ id: issues.id, executionWorkspaceId: issues.executionWorkspaceId }).from(issues)
    .where(and(eq(issues.companyId, run.companyId), eq(issues.id, expected.issueId))).for("update");
  const [coordinator] = await tx.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, run.companyId),
    eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.issueId, expected.issueId))).for("update");
  const [current] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.id, run.id))).for("update");
  if (!task || !coordinator || !current || current.status !== "failed" || current.runtimeMode !== "native"
    || coordinator.resultId || !["observed", "retryable_failure"].includes(coordinator.phase)
    || coordinator.leaseOwner !== expected.leaseOwner || coordinator.attempt !== expected.attempt
    || (coordinator.leaseOwner && !(coordinator.leaseExpiresAt && coordinator.leaseExpiresAt.getTime() <= Date.now()))
    || (current.controllerLeaseExpiresAt && current.controllerLeaseExpiresAt.getTime() > Date.now())) return false;
  const reference = remoteWorkspaceRunReferenceSchema.safeParse(current.runnerProfileJson?.remoteWorkspace);
  if (!reference.success || reference.data.state !== "prepared" || current.runnerProfileJson?.nativeWorkspaceSync != null) return false;
  const [workspace] = await tx.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces).where(and(
    eq(executionWorkspaces.companyId, run.companyId), eq(executionWorkspaces.id, reference.data.workspaceId))).for("update");
  let authority: ReturnType<typeof readRemoteWorkspaceAuthority>;
  try { authority = readRemoteWorkspaceAuthority(workspace?.metadata); } catch { return false; }
  return Boolean(authority?.dirty && authority.writerRunId === run.id && authority.epoch === reference.data.epoch);
}

/**
 * The run failed with a cause raised only before any provider work (the predecessor could not be
 * retired, or the provider refused before its first turn), and nothing records provider work: no
 * native result, no execution-start or runner event, no runner checkpoint, no process and no
 * provider session. failRun writes the cause for every run; it writes `executionRecovery` only for
 * a run that was promoted to native at selection, so that record is read only when it is there.
 */
async function failedBeforeProviderWork(db: Db, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "resultJson"
  | "processPid" | "processGroupId" | "processStartedAt" | "sessionIdAfter">) {
  const result = run.resultJson ?? {};
  const recovery = (result.executionRecovery ?? null) as { providerWorkStarted?: unknown } | null;
  if (![NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE].includes(String(result.failureCause))
    || (recovery !== null && recovery.providerWorkStarted !== false)
    || run.processPid !== null || run.processGroupId !== null || run.processStartedAt !== null || run.sessionIdAfter !== null) return false;
  const [nativeResult] = await db.select({ id: nativeRunResults.id }).from(nativeRunResults)
    .where(and(eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  const [checkpoint] = await db.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints)
    .where(and(eq(nativeRunnerCheckpoints.companyId, run.companyId), eq(nativeRunnerCheckpoints.runId, run.id))).limit(1);
  return !nativeResult && !checkpoint && !await hasNativeExecutionStartEvidence(db, run);
}

export async function preserveOrphanedNativeWorkspace(db: Db, lease: Pick<typeof environmentLeases.$inferSelect,
  "companyId" | "heartbeatRunId">, options: { onDeferredDeadline?: (at: number) => void } = {}): Promise<boolean> {
  if (!lease.heartbeatRunId) return false;
  const [run] = await db.select().from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId),
    inArray(heartbeatRuns.status, ["failed", "cancelled", "timed_out", "interrupted"]),
  )).limit(1);
  if (!run || hasRequiredWorkspaceRecovery(run.resultJson)) return false;
  try {
    if (run.runtimeMode === "legacy") {
      const parsed = remoteWorkspaceRunReferenceSchema.safeParse(run.runnerProfileJson?.remoteWorkspace);
      if (!parsed.success) return false;
      const [source] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, run.companyId),
        eq(environmentLeases.id, parsed.data.leaseId), eq(environmentLeases.heartbeatRunId, run.id))).limit(1);
      const retained = source && await preserveRemoteWorkspacePreparationFailure(db, source);
      return Boolean(retained && hasRequiredWorkspaceRecovery(retained.resultJson));
    }
    if (run.status !== "failed") return false;
    if (await pinFailedObservedWorkspace(db, run.companyId, run.id)) return true;
    const retained = await preserveNativeFailedWorkspace(db, run);
    return Boolean(retained && hasRequiredWorkspaceRecovery(retained.resultJson));
  } catch (error) {
    if (error instanceof NativeWorkspaceFinalizationBusyError) return false;
    const code = retentionContentionCode(error);
    if (!code) throw error;
    options.onDeferredDeadline?.(Date.now() + 30_000);
    logger.warn({ runId: run.id, code }, "Native workspace retention is waiting for its current owner");
    return false;
  }
}

function retentionContentionCode(error: unknown): string | null {
  let current = error;
  for (let depth = 0; depth < 4 && current && typeof current === "object"; depth++) {
    const value = current as { code?: unknown; cause?: unknown };
    if (value.code === "55P03" || value.code === "57014") return value.code;
    current = value.cause;
  }
  return null;
}

const cancelledWorkspaceCursors = new WeakMap<Db, string>();

/** Leases that may still hold a cancelled writer's prepared files. A reusable
 * (warm) lease that ends without success is stopped and kept `released` under
 * its reusable policy; a reassignment Stop leaves the writer's unsaved files
 * there. Admission only finds candidates: retention still requires the exact
 * stop-and-retain receipt and the workspace still bound to this writer. */
function cancelledWorkspaceSourceLease() {
  return or(eq(environmentLeases.status, "active"),
    and(inArray(environmentLeases.status, ["pending_cleanup", "released"]), eq(environmentLeases.leasePolicy, "ephemeral")),
    and(eq(environmentLeases.status, "released"), eq(environmentLeases.cleanupStatus, "success"),
      inArray(environmentLeases.leasePolicy, reusableLeasePolicies),
      sql`${environmentLeases.metadata}->'remoteExecutionTermination'->>'state' = 'stopped'`,
      sql`${environmentLeases.metadata} ? 'sandboxStopAndRetainReceipt'`));
}

/** Older controllers could acknowledge Stop without pinning prepared files.
 * Record only the file obligation; the existing stop-only cleanup worker owns
 * provider teardown. This never resumes a turn or changes the task's status. */
export async function preserveCancelledNativeWorkspaces(db: Db) {
  const select = (cursor?: string) => db.selectDistinct({ runId: heartbeatRuns.id })
    .from(environmentLeases).innerJoin(heartbeatRuns, and(
      eq(heartbeatRuns.id, environmentLeases.heartbeatRunId), eq(heartbeatRuns.companyId, environmentLeases.companyId),
    )).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
      eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.issueId, heartbeatRuns.nativeIssueId)))
    .where(and(cancelledWorkspaceSourceLease(), eq(heartbeatRuns.runtimeMode, "native"),
      eq(heartbeatRuns.status, "cancelled"), eq(nativeRunFinalizations.phase, "terminal_failure"),
      or(isNull(nativeRunFinalizations.resultId), eq(nativeRunFinalizations.failureCode, "native_retry_cancelled")),
      isNull(nativeRunFinalizations.leaseOwner),
      sql`(${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync'->>'state' = 'prepared' OR ${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'state' = 'prepared')`,
      sql`${heartbeatRuns.resultJson}->'nativeCancellation'->>'dispatchState' = 'acknowledged'`,
      cursor ? gt(heartbeatRuns.id, cursor) : undefined,
    )).orderBy(asc(heartbeatRuns.id)).limit(5);
  let candidates = await select(cancelledWorkspaceCursors.get(db));
  if (!candidates.length) {
    cancelledWorkspaceCursors.delete(db);
    candidates = await select();
  }
  for (const candidate of candidates) {
    cancelledWorkspaceCursors.set(db, candidate.runId);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, candidate.runId));
    if (run && hasAcknowledgedNativeRunStopRequest(run) && await cancelledWorkspaceSource(db, run)) {
      try { await preserveNativeFailedWorkspace(db, run, { allowPreterminal: true, requireCancelledStop: true }); }
      catch (error) {
        if (error instanceof NativeWorkspaceFinalizationBusyError) continue;
        const code = retentionContentionCode(error);
        if (!code) throw error;
        logger.warn({ runId: run.id, code }, "Cancelled native workspace retention is waiting for its current owner");
      }
    }
  }
}

/** A failed native run that is still the writer of its task's dirty prepared remote epoch, saved or not.
 * Fork: or one that only waited and that the server ended as cancelled (its task was closed, its notice is outdated). Nobody stopped
 * it, so no Stop's receipt settles its folder. */
function failedWriterHoldsDirtyEpoch() {
  return sql`${heartbeatRuns.runtimeMode} = 'native' AND (${heartbeatRuns.status} = 'failed' OR (${heartbeatRuns.status} = 'cancelled'
      AND ${heartbeatRuns.resultJson}->'nativeCancellation' IS NULL AND EXISTS (SELECT 1 FROM ${nativeRunFinalizations} WHERE ${waitEndedBeforeItBegan()})))
    AND ${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'state' = 'prepared'
    AND ${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync' IS NULL
    AND EXISTS (SELECT 1 FROM ${executionWorkspaces} WHERE ${executionWorkspaces.companyId} = ${heartbeatRuns.companyId}
      AND ${executionWorkspaces.id} = ${canonicalExecutionUuid(sql`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'workspaceId'`)}
      AND ${executionWorkspaces.metadata}->'remoteWorkspace'->>'writerRunId' = ${heartbeatRuns.id}::text
      AND ${executionWorkspaces.metadata}->'remoteWorkspace'->>'dirty' = 'true'
      AND ${executionWorkspaces.metadata}->'remoteWorkspace'->>'epoch' = ${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'epoch')`;
}

/** The run's own record carries no recorded save (hold) of its files. */
function failedWriterSaveNotRecorded() {
  return sql`(${heartbeatRuns.resultJson}->'workspaceRestoreRecovery'->>'schema' = ${LEGACY_WORKSPACE_RECOVERY_SCHEMA}
      AND ${heartbeatRuns.resultJson}->>'workspaceRestoreFailure' IN (${workspaceRestoreFailureCodesSql})) IS NOT TRUE`;
}

/** A failed native run that is still the writer of its task's dirty prepared remote epoch, with no hold on its files. */
function pendingFailedWriterWorkspace() {
  return sql`${failedWriterHoldsDirtyEpoch()} AND ${failedWriterSaveNotRecorded()}`;
}

const failedWriterOwesSave = (run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "issueId"
  | "nativeIssueId" | "runtimeMode" | "driverKind" | "status" | "resultJson" | "runnerProfileJson">) =>
  run.nativeIssueId !== null && ["failed", "cancelled"].includes(run.status) && workspaceRecoveryReference(run.runnerProfileJson)?.state === "prepared"
  && !hasRequiredWorkspaceRecovery(run.resultJson) && !nativeRunHasNoWorkspaceAccess(run);

/**
 * Whether this failed native run still holds its task's dirty prepared epoch (its files are on that workspace
 * only, on the sandbox its own lease names), and whether a save of them is recorded. `none`: it holds nothing,
 * has no workspace access, or no lease of its own names that sandbox, so no save of these files can be recorded.
 */
export async function failedWriterWorkspaceSave(db: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId">):
  Promise<"none" | "owed" | "recorded"> {
  const [held] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.id, run.id), failedWriterHoldsDirtyEpoch()));
  const reference = held ? workspaceRecoveryReference(held.runnerProfileJson) : null;
  if (!held || !reference || nativeRunHasNoWorkspaceAccess(held)) return "none";
  const [source] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, held.companyId), eq(environmentLeases.id, reference.leaseId),
    eq(environmentLeases.heartbeatRunId, held.id), eq(environmentLeases.providerLeaseId, reference.providerLeaseId))).limit(1);
  if (!source) return "none";
  // Fork: an answered turn's own hold still saves them. Retry, and a pass that listed the hold before it was renewed, see it here.
  if ((await ownSaveHold(db, held))?.spent === false) return "recorded";
  return failedWriterOwesSave(held) ? "owed" : hasRequiredWorkspaceRecovery(held.resultJson) ? "recorded" : "none";
}

/**
 * The system's capture of a failed native writer's recorded save, while that writer still holds its task's dirty
 * epoch: its `systemRecovery` while not yet settled (scheduled, running or awaiting evidence), else null.
 */
export async function pendingFailedWriterCapture(db: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId">):
  Promise<{ nextAttemptAt: number | null } | null> {
  if (await failedWriterWorkspaceSave(db, run) !== "recorded") return null;
  const own = await ownSaveHold(db, run);
  if (own && !own.spent) return { nextAttemptAt: own.recovery?.nextAttemptAt ?? null };
  const [hold] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.fingerprint, `native-workspace:${run.id}`)))
    .orderBy(desc(issueRecoveryActions.createdAt)).limit(1);
  const capture = hold ? readSystemRecovery(hold.evidence) : null;
  return capture && ["scheduled", "running", "awaiting_evidence"].includes(capture.state) ? capture : null;
}

/** Fork: the same for a run that was stopped, by an Emergency STOP say: its last files are in its sandbox only. It counts until the
 * capture has settled, not only while the run still holds the folder: the save is there a moment before its receipt is. */
export async function pendingStoppedWriterCapture(db: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId">) {
  const [hold] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).innerJoin(heartbeatRuns, and(
    eq(heartbeatRuns.companyId, issueRecoveryActions.companyId), eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.runtimeMode, "native"),
    eq(heartbeatRuns.status, "cancelled"), sql`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace' IS NOT NULL`))
    .where(and(eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.fingerprint, `native-workspace:${run.id}`)))
    .orderBy(desc(issueRecoveryActions.createdAt)).limit(1);
  const capture = hold ? readSystemRecovery(hold.evidence) : null;
  return capture && ["scheduled", "running", "awaiting_evidence"].includes(capture.state) ? capture : null;
}

/**
 * Whether the save a failed native writer owes is the system's to record (read only, the durable preservation
 * work's own rule): the coordinator holds no result whose finalizer keeps the files, and it has ended, or the run's
 * record proves it did no provider work. Otherwise the files stay with their own owner.
 */
export async function failedWriterSaveIsSystems(db: Db, run: typeof heartbeatRuns.$inferSelect): Promise<boolean> {
  const issueId = run.nativeIssueId;
  if (!issueId) return false;
  const [finalization] = await db.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.companyId, run.companyId),
    eq(nativeRunFinalizations.issueId, issueId)));
  if (!finalization || finalization.resultId) return false;
  return finalization.phase === "terminal_failure" || await failedBeforeProviderWork(db, run);
}

const stoppedRunOwesSave = (run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "issueId"
  | "nativeIssueId" | "runtimeMode" | "driverKind" | "status" | "resultJson" | "runnerProfileJson">) =>
  run.nativeIssueId !== null && hasAcknowledgedNativeRunStopRequest(run) && workspaceRecoveryReference(run.runnerProfileJson)?.state === "prepared"
  && !hasRequiredWorkspaceRecovery(run.resultJson) && !nativeRunHasNoWorkspaceAccess(run);

/** Fork: whether this stopped native run's files are on its own sandbox only, with no rescue of them written down yet. The work below
 * writes it down, or finds that nothing was changed. */
export async function stoppedWriterOwesSave(db: Pick<Db, "select">, run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId">): Promise<boolean> {
  const [held] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), pendingCancelledWorkspace()));
  return held !== undefined && stoppedRunOwesSave(held);
}

function pendingCancelledWorkspace() {
  return sql`${heartbeatRuns.runtimeMode} = 'native' AND ${heartbeatRuns.status} = 'cancelled'
    AND (${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync'->>'state' = 'prepared' OR ${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'state' = 'prepared')
    AND ${heartbeatRuns.resultJson}->'nativeCancellation'->>'dispatchState' = 'acknowledged'
    AND (${heartbeatRuns.resultJson}->'workspaceRestoreRecovery'->>'schema' = 'paperclip.workspace-restore-recovery.v1'
      AND ${heartbeatRuns.resultJson}->>'workspaceRestoreFailure' IN (${workspaceRestoreFailureCodesSql})) IS NOT TRUE`;
}

export function registerCancelledWorkspacePreservationWork(db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>, canRun: () => boolean,
  canRecover: () => Promise<boolean>) {
  type Entry = { id: string; companyId: string; dueAt: number };
  type Candidate = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "issueId" | "nativeIssueId"
    | "runtimeMode" | "driverKind" | "status" | "resultJson" | "runnerProfileJson">;
  const eligible = (run: Candidate) => stoppedRunOwesSave(run);
  // A failed writer whose save was never recorded: the same files obligation, with no Stop.
  const eligibleFailedWriter = (run: Candidate) => failedWriterOwesSave(run);
  const scopeCondition = (scope?: CancelledWorkspacePreservationScope) => scope ? and(
    eq(heartbeatRuns.companyId, scope.companyId), scope.runId ? eq(heartbeatRuns.id, scope.runId) : undefined) : undefined;
  async function load(scope: CancelledWorkspacePreservationScope | undefined, signal?: AbortSignal) {
    if (!await canRecover()) return [];
    const entries: Entry[] = [];
    for (const [pending, accept] of [[pendingCancelledWorkspace(), eligible], [pendingFailedWriterWorkspace(), eligibleFailedWriter]] as const) {
      let cursor: string | undefined;
      for (;;) {
        if (!canRun() || signal?.aborted) throw new Error("Cancelled workspace preservation reconstruction stopped");
        const rows = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
          issueId: heartbeatRuns.issueId, nativeIssueId: heartbeatRuns.nativeIssueId, runtimeMode: heartbeatRuns.runtimeMode,
          driverKind: heartbeatRuns.driverKind, status: heartbeatRuns.status, resultJson: heartbeatRuns.resultJson,
          runnerProfileJson: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(pending, scopeCondition(scope),
          cursor ? gt(heartbeatRuns.id, cursor) : undefined)).orderBy(asc(heartbeatRuns.id)).limit(100);
        for (const row of rows) if (accept(row)) entries.push({ id: row.id, companyId: row.companyId, dueAt: 0 });
        if (rows.length < 100) break;
        cursor = rows[rows.length - 1].id;
      }
    }
    return entries;
  }
  /**
   * A failed native writer that still holds its task's dirty prepared epoch with no hold on its
   * files: record the system-owned save the failure path did not record. Nothing is released and
   * no file is dropped: the save keeps them. A live owner fence (controller or coordinator lease)
   * is waited out; a result's files stay with their finalizer until a cut turn's save is spent.
   * A coordinator still `observed` ends here only for a run whose record proves it did no provider work.
   */
  async function checkFailedWriter(entry: Entry, run: typeof heartbeatRuns.$inferSelect): Promise<Entry | null> {
    const now = Date.now();
    const controllerDeadline = run.controllerLeaseExpiresAt?.getTime();
    if (controllerDeadline && controllerDeadline > now) return { ...entry, dueAt: controllerDeadline };
    if (adapterExecutionControls.has(run.id)) return { ...entry, dueAt: now + 30_000 };
    const [finalization] = await db.select().from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.companyId, run.companyId),
      eq(nativeRunFinalizations.issueId, run.nativeIssueId!),
    ));
    if (!finalization) return null;
    if (finalization.resultId && (finalization.leaseOwner || finalization.phase !== "terminal_failure"
      || finalization.failureCode !== "native_workspace_sync_out_retry_exhausted"
      || !spentProviderSave((await ownSaveHold(db, run))?.recovery))) return null;
    const ownerDeadline = finalization.leaseOwner ? finalization.leaseExpiresAt?.getTime() ?? null : null;
    if (finalization.leaseOwner && (ownerDeadline === null || ownerDeadline > now)) return { ...entry, dueAt: ownerDeadline ?? now + 30_000 };
    if (finalization.phase !== "terminal_failure") {
      if (!await failedBeforeProviderWork(db, run)) return null;
      if (!await endUnstartedNativeCoordinator(db, run, { expected: { issueId: run.nativeIssueId!,
        leaseOwner: finalization.leaseOwner, attempt: finalization.attempt } })) return { ...entry, dueAt: now + 30_000 };
    }
    let contended = false;
    try {
      if (finalization.resultId) {
        let retry: Entry | null = null;
        await preserveNativeFailedWorkspace(db, run, { recheckSpentExport: { defer: dueAt => { retry = { ...entry, dueAt }; } } });
        return retry;
      }
      await preserveNativeFailedWorkspace(db, run);
    } catch (error) {
      if (!(error instanceof NativeWorkspaceFinalizationBusyError) && !retentionContentionCode(error)) throw error;
      contended = true;
      logger.warn({ runId: run.id }, "Failed writer workspace save is waiting for its current owner");
    }
    const [current] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(pendingFailedWriterWorkspace(), scopeCondition({ companyId: entry.companyId, runId: entry.id })));
    // A source the save cannot read yet (a sandbox still stopping) is read again later.
    return current ? { ...entry, dueAt: Date.now() + (contended ? 30_000 : 5 * 60_000) } : null;
  }
  async function check(entry: Entry, signal?: AbortSignal): Promise<Entry | null> {
    if (!await canRecover()) return null;
    const [run] = await db.select().from(heartbeatRuns)
      .where(and(pendingCancelledWorkspace(), scopeCondition({ companyId: entry.companyId, runId: entry.id })));
    if (!run || !eligible(run)) {
      const [writer] = run ? [] : await db.select().from(heartbeatRuns)
        .where(and(pendingFailedWriterWorkspace(), scopeCondition({ companyId: entry.companyId, runId: entry.id })));
      if (!writer || !eligibleFailedWriter(writer)) return null;
      if (!canRun() || signal?.aborted) throw new Error("Cancelled workspace preservation stopped");
      return checkFailedWriter(entry, writer);
    }
    if (!canRun() || signal?.aborted) throw new Error("Cancelled workspace preservation stopped");
    if (await handOffInterruptedSshStop(db, run)) return null;
    if (await leftToHolderOnEmergencyStop(db, run.id)) return { ...entry, dueAt: Date.now() + 5_000 };
    const controllerDeadline = run.controllerLeaseExpiresAt?.getTime();
    if (controllerDeadline && controllerDeadline > Date.now()) return { ...entry, dueAt: controllerDeadline };
    const [finalization] = await db.select().from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.companyId, run.companyId),
      eq(nativeRunFinalizations.issueId, run.nativeIssueId!),
    ));
    if (finalization?.resultId && !stoppedAcceptedCopyback(finalization)) return null;
    if (finalization?.phase !== "terminal_failure" || finalization.leaseOwner) {
      const ownerDeadline = finalization?.leaseOwner ? finalization.leaseExpiresAt?.getTime() ?? null : null;
      if (ownerDeadline && ownerDeadline > Date.now()) return { ...entry, dueAt: ownerDeadline };
      if (await nativeRunNeverLaunchedRunner(db, run.id, run.companyId)
        && await settleUnchangedNativeWorkspace(db, run.id, run.companyId)) return null;
      return { ...entry, dueAt: Date.now() + 30_000 };
    }
    if (await cancelledWorkspaceSource(db, run)) await preserveNativeFailedWorkspace(db, run, { allowPreterminal: true, requireCancelledStop: true });
    else if (await nativeRunNeverLaunchedRunner(db, run.id, run.companyId)
      && await settleUnchangedNativeWorkspace(db, run.id, run.companyId)) return null;
    const [current] = await db.select().from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)));
    const currentControllerDeadline = current?.controllerLeaseExpiresAt?.getTime();
    return current && current.status === "cancelled" && eligible(current) ? { ...entry,
      dueAt: currentControllerDeadline && currentControllerDeadline > Date.now() ? currentControllerDeadline : Date.now() + 30_000 } : null;
  }
  return registerScopedDeadlineWork(coordinator, {
    queue: DELIVERY_QUEUES.cancelledWorkspacePreservation, batchSize: 5,
    decodeScope: (hint: string): CancelledWorkspacePreservationScope | undefined => hint === "*" ? undefined : JSON.parse(hint),
    matches: (entry: Entry, scope?: CancelledWorkspacePreservationScope) => !scope ||
      entry.companyId === scope.companyId && (!scope.runId || entry.id === scope.runId),
    load, check,
  }, canRun);
}
