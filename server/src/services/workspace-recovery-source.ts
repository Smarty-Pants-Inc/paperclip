import { hasMigratedLegacyWorkspaceSource } from "./legacy-workspace-recovery-migration.js";
import { nativeEffectiveRunTerminalStateSql } from "./native-runtime/native-accepted-outcome.js";
import { retiredReusableLeasePredecessors } from "./environment-lease-handoff.js";
import { liesInside, neverHadTurn } from "./earlier-start-without-turn.fork.js";
import { and, eq, getTableColumns, inArray, ne, or, sql } from "drizzle-orm";
import { environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { adapterExecutionControls } from "./adapter-execution-control.js";
import { readNativeWorkspaceSyncReference } from "./native-runtime/native-workspace-sync.js";
import { readSystemRecovery, reserveSystemRecoveryAttempt, SystemRecoveryFailure } from "./system-recovery-state.js";
import type { NativeWorkspaceFinalizationOwnership } from "./native-runtime/native-workspace-finalization-ownership.js";
import { readStopOnlyCleanup } from "./sandbox-stop-and-retain.js";
import { isAbandonedPreparedRemoteWorkspace } from "./remote-workspace-abandoned-preparation.js";
import { LEGACY_WORKSPACE_RECOVERY_SCHEMA, SETTLED_WORKSPACE_RESTORE_HOLD_KEY } from "./workspace-restore-recovery-state.js";
import { ENVIRONMENT_LEASE_POLICIES, EXECUTION_RECONCILIATION_CAUSES, readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema, type EnvironmentLeasePolicy,
  type WorkspaceSourceVerificationFailure } from "@paperclipai/shared";

export const workspaceExportCauses = ["native_workspace_sync_out_unrecoverable", "native_workspace_sync_out_retry_exhausted"];
export const terminalWorkspaceRunStates = ["failed", "interrupted", "timed_out", "cancelled", "succeeded"];
export type WorkspaceRecoverySourceIdentity = { companyId: string; issueId: string; runId: string; actionId: string };

export function workspaceSourceBindingFailure(reason: WorkspaceSourceVerificationFailure["reason"], policy?: unknown) {
  const observedLeasePolicy = typeof policy === "string" && (ENVIRONMENT_LEASE_POLICIES as readonly string[]).includes(policy)
    ? policy as EnvironmentLeasePolicy : "unrecognized";
  return new SystemRecoveryFailure("source_binding_invalid", "service_required", undefined, {
    reason, ...(reason === "lease_policy_not_retained" ? { observedLeasePolicy } : {}),
  });
}

export class WorkspaceSourceInspectionLimit extends Error {}

// Discovery, adoption and a worker holding an earlier candidate must agree.
// A resolved-but-blocked file obligation and a historical maintenance record
// created without a disposition still own files. A closed hold does not regain
// that authority just because backfill attached its historical source.
export function workspaceRecoveryActionEligible() {
  const runId = sql`${issueRecoveryActions.evidence}->>'runId'`;
  // Request IDs survive completion and exhaustion for idempotency. Only an
  // outstanding receipt authorizes a save independently of the closed hold.
  const requested = sql`(${issueRecoveryActions.evidence}#>>'{workspaceRecovery,status}' in ('queued', 'recovering')
    and jsonb_typeof(${issueRecoveryActions.evidence}#>'{workspaceRecovery,requestIds}') = 'array'
    and ${issueRecoveryActions.evidence}#>'{workspaceRecovery,requestIds}' <> '[]'::jsonb)`;
  return sql`(${issueRecoveryActions.status} in ('active', 'escalated') or
    (${issueRecoveryActions.status} = 'cancelled' and ${inArray(issueRecoveryActions.cause, workspaceExportCauses)} and ${requested}) or
    (${issueRecoveryActions.status} = 'resolved' and ${issueRecoveryActions.evidence}->'siblingWorkspaceRecovery' is null and (
      ${requested} or
      (${issueRecoveryActions.outcome} = 'blocked'
        and ${issueRecoveryActions.evidence}#>>'{automaticRecovery,policy}' = 'preserve_without_replay_v1'
        and ${issueRecoveryActions.evidence}#>>'{automaticRecovery,replay}' = 'blocked'
        and ${issueRecoveryActions.evidence}#>>'{automaticRecovery,runId}' = ${runId}) or
      ((${issueRecoveryActions.outcome} = 'blocked' or (${issueRecoveryActions.outcome} is null and ${issueRecoveryActions.resolvedAt} is null))
        and ${issueRecoveryActions.evidence}#>>'{historicalWorkspaceSource,schema}' = 'paperclip.historical-workspace-source.v1'
        and ${issueRecoveryActions.evidence}#>>'{historicalWorkspaceSource,runId}' = ${runId}))))`;
}

/** An action the next adoption pass can take. Export-only actions are not restore holds. */
export function awaitingWorkspaceAdoption(source: "restore" | "restore_or_export") {
  const restore = sql`${issueRecoveryActions.evidence}->'workspaceRestoreRecovery'->>'schema' = 'paperclip.workspace-restore-recovery.v1'`;
  return and(
    workspaceRecoveryActionEligible(),
    sql`not (${issueRecoveryActions.evidence} ? 'systemRecovery')`,
    sql`${issueRecoveryActions.evidence}->>'runId' ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'`,
    // Match the adoption index predicate even when PostgreSQL plans without bind values.
    source === "restore" ? restore : or(restore,
      sql`${issueRecoveryActions.cause} in ('native_workspace_sync_out_unrecoverable', 'native_workspace_sync_out_retry_exhausted')`),
  )!;
}

/** Read the existing partial index. The empty JSON path returns the whole
 * value, detoasted once; OFFSET 0 keeps PostgreSQL from inlining that work
 * into every evidence check. Don't sort or materialize this wide projection. */
export function workspaceRecoverySources(db: Db) {
  return db.select({ ...getTableColumns(issueRecoveryActions),
    evidence: sql`${issueRecoveryActions.evidence} #> '{}'`.as("evidence"),
  }).from(issueRecoveryActions)
    // Drizzle drops .offset(0); the literal is the projection boundary.
    .where(sql`${issueRecoveryActions.evidence} ? 'systemRecovery' offset 0`).as("issue_recovery_actions");
}

export function workspaceRecoverySourceEligible(includeCompleted = false) {
  const actionEligible = workspaceRecoveryActionEligible();
  return and(
    sql`${issueRecoveryActions.evidence} ? 'systemRecovery'`,
    includeCompleted ? sql`(${actionEligible} or ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'complete')` : actionEligible,
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${issueRecoveryActions.sourceIssueId}::text`,
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,sourceRunId}' = ${heartbeatRuns.id}::text`,
    sql`${issueRecoveryActions.evidence}#>>'{workspaceRecovery,runId}' = ${heartbeatRuns.id}::text`,
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,policyVersion}' = '1'`,
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,schema}' = 'paperclip.system-recovery.v1'`,
    sql`${issueRecoveryActions.evidence}#>>'{workspaceRecovery,schema}' = 'paperclip.workspace-recovery.v1'`,
    sql`(${issueRecoveryActions.evidence}->'workspaceRestoreRecovery'->>'schema' = 'paperclip.workspace-restore-recovery.v1'
      or ${issueRecoveryActions.evidence}->'historicalWorkspaceSource'->>'schema' = 'paperclip.historical-workspace-source.v1'
      or ${issueRecoveryActions.cause} in ('native_workspace_sync_out_unrecoverable', 'native_workspace_sync_out_retry_exhausted'))`,
  );
}

/** Fork: a hold whose files the file worker saves: it can start the save now, or once the next try is due. */
export function workspaceSaveOwed() {
  return and(workspaceRecoverySourceEligible(),
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('scheduled', 'running', 'awaiting_evidence')`)!;
}

/** Fork: whether the file worker still saves this run's files under a hold with this cause. The worker's own questions decide, so nobody
 * leaves files to a hold which the worker passes over: it must be able to adopt the hold, or to read its record and take a try from it. */
export async function workerStillSavesRunFiles(db: Db, source: Omit<WorkspaceRecoverySourceIdentity, "actionId"> & { cause: string }) {
  const holds = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, issueRecoveryActions.companyId), eq(heartbeatRuns.id, source.runId)))
    .where(and(eq(issueRecoveryActions.companyId, source.companyId), eq(issueRecoveryActions.sourceIssueId, source.issueId),
      eq(issueRecoveryActions.cause, source.cause), sql`${issueRecoveryActions.evidence}->>'runId' = ${source.runId}`,
      or(workspaceSaveOwed(), awaitingWorkspaceAdoption("restore_or_export"))));
  return holds.some(({ evidence }) => {
    if (!("systemRecovery" in evidence)) return true;
    const recovery = readSystemRecovery(evidence);
    return recovery !== null && reserveSystemRecoveryAttempt(recovery, Math.max(Date.now(), recovery.nextAttemptAt ?? 0)) !== null;
  });
}

/** The preservation owner may reopen only its exact stop-only allocation.
 * This does not release the source's ordinary execution or destruction fence. */
export async function ownedWorkspaceRecoveryLease(db: Db, input: WorkspaceRecoverySourceIdentity & {
  leaseId: string; environmentId: string; ownership: NativeWorkspaceFinalizationOwnership;
}) {
  await input.ownership.assertHeld();
  const inspected = await inspectWorkspaceRecoverySource(db, input);
  const source = inspected.sources.find(item => item.lease.id === input.leaseId);
  if (!source) throw workspaceSourceBindingFailure("recovery_lease_not_selected");
  if (source.environment.id !== input.environmentId) throw workspaceSourceBindingFailure("recovery_environment_mismatch");
  assertRecoveryLeaseClaimed(source.lease, input.ownership);
  await input.ownership.assertHeld();
  return source;
}

function assertRecoveryLeaseClaimed(lease: typeof environmentLeases.$inferSelect, ownership: NativeWorkspaceFinalizationOwnership) {
  if (lease.status !== "pending_cleanup" || lease.metadata?.pendingCleanupInFlight !== true)
    throw workspaceSourceBindingFailure("recovery_lease_not_claimed");
  if (lease.metadata?.pendingCleanupAttemptId !== ownership.token)
    throw workspaceSourceBindingFailure("recovery_owner_mismatch");
  if (!readStopOnlyCleanup(lease)) throw workspaceSourceBindingFailure("recovery_stop_intent_missing");
}

/** Fork: the same for a source that could not be verified. Its files are only copied, never applied, so the claim on the lease is enough.
 * Only for a hold that has given up (workspace-recovery-fallback.ts): an attempt that saves files never gets past the source check. */
export async function claimedWorkspaceRecoveryLease(db: Db, input: WorkspaceRecoverySourceIdentity & {
  leaseId: string; environmentId: string; ownership: NativeWorkspaceFinalizationOwnership;
}) {
  const [source] = await db.select({ lease: environmentLeases, environment: environments }).from(environmentLeases)
    .innerJoin(environments, eq(environments.id, environmentLeases.environmentId)).where(and(eq(environmentLeases.companyId, input.companyId),
      eq(environmentLeases.id, input.leaseId), eq(environmentLeases.heartbeatRunId, input.runId), eq(environments.id, input.environmentId)));
  if (!source) throw workspaceSourceBindingFailure("source_lease_not_bound");
  const [hold] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId), eq(issueRecoveryActions.id, input.actionId)));
  const recovery = readSystemRecovery(hold?.evidence);
  if (recovery?.state !== "exhausted" || recovery.sourceRunId !== input.runId) throw workspaceSourceBindingFailure("recovery_lease_not_selected");
  assertRecoveryLeaseClaimed(source.lease, input.ownership);
  await input.ownership.assertHeld();
  return source;
}

/** Resolve only the immutable source recorded by the failed run. Never discover
 * a candidate by recency, mutable adapter configuration, or a provider search. */
export async function inspectWorkspaceRecoverySource(db: Db, input: WorkspaceRecoverySourceIdentity,
  options: { maximumSources?: number; prepareNativeRetention?: boolean; savedInThisPass?: boolean } = {}) {
  const invalid = workspaceSourceBindingFailure;
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const [action] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
    eq(issueRecoveryActions.sourceIssueId, input.issueId), eq(issueRecoveryActions.id, input.actionId)));
  if (!run) throw invalid("source_run_missing");
  if (!action) throw invalid("recovery_action_missing");
  if (action.evidence.runId !== run.id) throw invalid("recovery_action_run_mismatch");
  // This file-preservation hold blocks every dispatch for the task until its
  // recovery receipt completes (see getExecutionBlocker).
  const restoreRecovery = action.evidence.workspaceRestoreRecovery as { schema?: unknown } | undefined;
  const automaticRecovery = action.evidence.automaticRecovery as { replay?: unknown } | undefined;
  const restoreHoldGatesTaskDispatch = restoreRecovery?.schema === LEGACY_WORKSPACE_RECOVERY_SCHEMA
    && action.evidence.workspaceRestoreFailure !== "restore_unsafe_archive"
    && (EXECUTION_RECONCILIATION_CAUSES as readonly string[]).includes(action.cause)
    && (["active", "escalated"].includes(action.status) || automaticRecovery?.replay === "blocked");
  if (!terminalWorkspaceRunStates.includes(run.status)) throw invalid("source_run_not_terminal");
  if ((run.nativeIssueId ?? run.issueId ?? run.contextSnapshot?.issueId) !== input.issueId) throw invalid("source_issue_mismatch");
  const rawReference = run.runnerProfileJson?.nativeWorkspaceSync;
  const reference = readNativeWorkspaceSyncReference(rawReference);
  if (rawReference != null && !reference) throw invalid("native_reference_invalid");
  const rawRemoteReference = run.runnerProfileJson?.remoteWorkspace;
  const parsedRemote = remoteWorkspaceRunReferenceSchema.safeParse(rawRemoteReference);
  const remoteReference = parsedRemote.success ? parsedRemote.data : null;
  if ((rawRemoteReference != null && !remoteReference) || (reference && remoteReference)) throw invalid("native_reference_invalid");
  const recoveryReference = reference ?? remoteReference;
  // So does a finished turn's failed save, until its files are saved: the same
  // terms as unreconciledNativeExportPredicate. The pass that saved them reads
  // its own source back before a start that waited can have begun. Fork: it lasts
  // until the rescue is settled, with the stop that is booked after the save.
  const reconciliation = action.evidence.executionReconciliation as { workspaceReconstruction?: unknown } | undefined;
  const saveHoldGatesTaskDispatch = workspaceExportCauses.includes(action.cause)
    && run.runtimeMode === "native" && run.status === "failed" && run.nativeIssueId === input.issueId
    && recoveryReference !== null && (recoveryReference.state === "prepared" || options.savedInThisPass === true
      || ["active", "escalated"].includes(action.status) && ["scheduled", "running", "awaiting_evidence"].includes(readSystemRecovery(action.evidence)?.state ?? ""))
    && reconciliation?.workspaceReconstruction == null
    && (["active", "escalated"].includes(action.status)
      || (action.status === "resolved" && action.resolutionNote === "new_source_execution_path"));
  const holdGatesTaskDispatch = restoreHoldGatesTaskDispatch || saveHoldGatesTaskDispatch;
  const [remoteWorkspace] = remoteReference ? await db.select().from(executionWorkspaces).where(and(
    eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, remoteReference.workspaceId),
  )) : [];
  const remoteAuthority = readRemoteWorkspaceAuthority(remoteWorkspace?.metadata);
  if (remoteReference && (!remoteWorkspace || !remoteAuthority?.location || remoteAuthority.epoch !== remoteReference.epoch
    || remoteAuthority.location.leaseId !== remoteReference.leaseId || remoteAuthority.location.providerLeaseId !== remoteReference.providerLeaseId
    || remoteAuthority.location.remoteCwd !== remoteReference.remoteCwd
    || (remoteReference.state === "prepared" ? !remoteAuthority.dirty || remoteAuthority.writerRunId !== run.id
      : remoteAuthority.dirty || remoteAuthority.writerRunId !== null || remoteAuthority.snapshotId !== remoteReference.snapshotId))) {
    if (await isAbandonedPreparedRemoteWorkspace(db, run)) throw new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy");
    throw invalid("workspace_reference_mismatch");
  }
  if (remoteReference?.state === "saved") {
    const [snapshot] = await db.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots).where(and(
      eq(executionWorkspaceSnapshots.companyId, input.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, remoteReference.workspaceId),
      eq(executionWorkspaceSnapshots.id, remoteReference.snapshotId!), eq(executionWorkspaceSnapshots.status, "committed"),
    ));
    if (!snapshot) throw invalid("workspace_reference_mismatch");
  }
  const recorded = run.resultJson?.workspaceRestoreRecovery as { schema?: unknown; leaseIds?: unknown } | undefined;
  if (recorded != null && recorded.schema !== "paperclip.workspace-restore-recovery.v1") throw invalid("restore_reference_invalid");
  const historical = action.evidence.historicalWorkspaceSource as { schema?: unknown; runId?: unknown; leaseIds?: unknown } | undefined;
  if (historical != null && (historical.schema !== "paperclip.historical-workspace-source.v1" || historical.runId !== run.id)) throw invalid("historical_reference_invalid");
  const leaseIds = recorded ? recorded.leaseIds
    : recoveryReference && workspaceExportCauses.includes(action.cause) ? [recoveryReference.leaseId]
    : historical?.leaseIds;
  if (!Array.isArray(leaseIds) || leaseIds.length === 0)
    throw new SystemRecoveryFailure("historical_source_missing", "use_alternative_strategy");
  if (options.maximumSources !== undefined && leaseIds.length > options.maximumSources)
    throw new WorkspaceSourceInspectionLimit();
  if (leaseIds.some(id => typeof id !== "string" || !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(id)) ||
      new Set(leaseIds).size !== leaseIds.length || (recoveryReference && !leaseIds.includes(recoveryReference.leaseId))) throw invalid("lease_reference_invalid");
  const [coordinator] = await db.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, run.id)));
  if (coordinator?.leaseOwner || adapterExecutionControls.has(run.id) ||
      (run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt > new Date()))
    throw new SystemRecoveryFailure("agent_stop_unconfirmed", "recheck_evidence");
  // Reusable allocations can still owe copyback for a completed native result.
  // This authorizes only preservation of the exact descriptor, never reuse for
  // agent execution. Stop verification and physical ownership checks remain below.
  const acceptedExportResult = recoveryReference && workspaceExportCauses.includes(action.cause)
    && run.runtimeMode === "native" && coordinator?.issueId === input.issueId
    && coordinator.resultId && run.completionContractId
    ? (await db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
      eq(nativeRunResults.companyId, input.companyId), eq(nativeRunResults.issueId, input.issueId),
      eq(nativeRunResults.runId, run.id), eq(nativeRunResults.id, coordinator.resultId),
      eq(nativeRunResults.completionContractId, run.completionContractId),
      eq(nativeRunResults.schemaStatus, "accepted"),
      sql`${nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson)} = 'succeeded'`,
    )).limit(1))[0] : null;
  const sources = [];
  for (const leaseId of leaseIds as string[]) {
    const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
      eq(environmentLeases.id, leaseId), eq(environmentLeases.heartbeatRunId, run.id)));
    const legacyDescriptor = reference?.leaseId === leaseId ? reference : null;
    const remoteDescriptor = remoteReference?.leaseId === leaseId ? remoteReference : null;
    const descriptor = legacyDescriptor ?? remoteDescriptor;
    const remoteCwd = lease?.metadata?.remoteCwd;
    if (!lease) throw invalid("source_lease_not_bound");
    if (lease.issueId !== input.issueId) throw invalid("lease_issue_mismatch");
    if (!lease.environmentId) throw invalid("lease_environment_missing");
    if (!lease.providerLeaseId) throw invalid("lease_allocation_missing");
    if (!lease.provider || lease.provider === "local") throw invalid("lease_provider_invalid");
    const preparingRetention = options.prepareNativeRetention && run.runtimeMode === "native" && run.status === "failed"
      && legacyDescriptor?.state === "prepared" && legacyDescriptor.resourceDisposition === "keep_running"
      && lease.leasePolicy === "reuse_by_environment" && ["released", "retained"].includes(lease.status);
    const reusableExport = descriptor && (acceptedExportResult || remoteDescriptor && remoteAuthority)
      && ["reuse_by_environment", "reuse_by_execution_workspace"].includes(lease.leasePolicy);
    // A completed recovery returned its settled hold to warm reuse. Reading
    // that saved source back stays verifiable; it authorizes nothing new.
    const settledHold = lease.leasePolicy === "reuse_by_environment" && readSystemRecovery(action.evidence)?.state === "complete"
      && (lease.metadata?.[SETTLED_WORKSPACE_RESTORE_HOLD_KEY] as { runId?: unknown } | undefined)?.runId === run.id;
    if (!["retain_on_failure", "ephemeral"].includes(lease.leasePolicy) && !reusableExport && !preparingRetention && !settledHold)
      throw invalid("lease_policy_not_retained", lease.leasePolicy);
    if (typeof remoteCwd !== "string" || !remoteCwd.startsWith("/")) throw invalid("lease_cwd_invalid");
    if (descriptor && lease.providerLeaseId !== descriptor.providerLeaseId) throw invalid("allocation_reference_mismatch");
    if (descriptor && remoteCwd !== descriptor.remoteCwd) throw invalid("cwd_reference_mismatch");
    if (descriptor && lease.executionWorkspaceId && lease.executionWorkspaceId !== descriptor.workspaceId)
      throw invalid("workspace_reference_mismatch");
    if (remoteDescriptor && lease.environmentId !== remoteAuthority!.location!.environmentId)
      throw invalid("workspace_reference_mismatch");
    const history = await db.select().from(environmentLeases).where(and(
      ne(environmentLeases.id, lease.id), eq(environmentLeases.provider, lease.provider),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId)));
    const predecessors = retiredReusableLeasePredecessors(lease, history);
    if (!predecessors || (predecessors.length && ((run.runtimeMode !== "native" && !remoteDescriptor) || !descriptor || lease.metadata?.agentId !== run.agentId)))
      throw new SystemRecoveryFailure("allocation_ownership_ambiguous", "service_required");
    const predecessorRuns = predecessors.map(item => item.heartbeatRunId!);
    const priors = predecessorRuns.length ? await db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, input.companyId), inArray(heartbeatRuns.id, predecessorRuns))) : [];
    const priorOwners = predecessorRuns.length ? await db.select({ runId: nativeRunFinalizations.runId,
      issueId: nativeRunFinalizations.issueId, phase: nativeRunFinalizations.phase, leaseOwner: nativeRunFinalizations.leaseOwner }).from(nativeRunFinalizations).where(and(
        eq(nativeRunFinalizations.companyId, input.companyId), inArray(nativeRunFinalizations.runId, predecessorRuns))) : [];
    for (const predecessor of predecessors) {
      const prior = priors.find(item => item.id === predecessor.heartbeatRunId);
      const priorReference = readNativeWorkspaceSyncReference(prior?.runnerProfileJson?.nativeWorkspaceSync);
      const parsedPriorRemote = remoteWorkspaceRunReferenceSchema.safeParse(prior?.runnerProfileJson?.remoteWorkspace);
      const priorRemote = parsedPriorRemote.success ? parsedPriorRemote.data : null;
      const priorDescriptor = priorReference ?? priorRemote;
      const priorSaved = priorReference ? priorReference.state === "finalized" && Boolean(priorReference.finalHostSha256)
        : priorRemote?.state === "saved" && Boolean(priorRemote.snapshotId) && Boolean(remoteDescriptor)
          && priorRemote.epoch < remoteDescriptor!.epoch;
      // Fork: once a folder was given up, the next start got a new one in the same sandbox. An earlier run needs no equal path then: it ended,
      // its own folder was saved, and today's was only made afterwards, for a later epoch. Only an earlier folder inside today's is still refused.
      const priorElsewhere = priorRemote !== null && remoteDescriptor !== null && !liesInside(priorRemote.remoteCwd, remoteCwd);
      const priorOwner = priorOwners.find(item => item.runId === predecessor.heartbeatRunId);
      if (!prior || prior.runtimeMode !== "native" || prior.agentId !== run.agentId ||
          !predecessor.issueId || prior.nativeIssueId !== predecessor.issueId || priorOwner?.issueId !== predecessor.issueId ||
          !terminalWorkspaceRunStates.includes(prior.status) || adapterExecutionControls.has(prior.id) ||
          (prior.controllerLeaseExpiresAt && prior.controllerLeaseExpiresAt > new Date()) ||
          !priorOwner || priorOwner.leaseOwner || !["committed", "terminal_failure", "applied"].includes(priorOwner.phase) ||
          !priorDescriptor || !priorSaved || priorDescriptor.leaseId !== predecessor.id || priorDescriptor.providerLeaseId !== lease.providerLeaseId ||
          priorDescriptor.workspaceId !== descriptor!.workspaceId || (priorDescriptor.remoteCwd !== remoteCwd && !priorElsewhere)) {
        // Fork: an earlier start that provably never had a turn left nothing to save, so it needs neither a save nor, before it was
        // claimed, a coordinator. Everything that says whose it is and that it is over is asked of it all the same.
        const rawPrior = prior?.runnerProfileJson;
        const priorBound = priorDescriptor ? priorDescriptor.leaseId === predecessor.id && priorDescriptor.providerLeaseId === lease.providerLeaseId
          && priorDescriptor.workspaceId === descriptor!.workspaceId && (!priorRemote || !remoteDescriptor || priorRemote.epoch < remoteDescriptor.epoch)
          : rawPrior?.nativeWorkspaceSync == null && rawPrior?.remoteWorkspace == null;
        if (prior && predecessor.issueId && priorBound && prior.agentId === run.agentId && terminalWorkspaceRunStates.includes(prior.status)
          && !adapterExecutionControls.has(prior.id) && !(prior.controllerLeaseExpiresAt && prior.controllerLeaseExpiresAt > new Date())
          && await neverHadTurn(db, prior, predecessor)) continue;
        throw new SystemRecoveryFailure("allocation_ownership_ambiguous", "service_required");
      }
    }
    // Snapshot export writes only a new staging directory. A native baseline
    // merge additionally needs exclusive ownership of its host destination.
    if (descriptor) {
      const [writer] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, input.companyId), inArray(heartbeatRuns.status, ["queued", "running"]),
        sql`not exists (select 1 from ${issueRecoveryActions} a
          where a.company_id = ${input.companyId} and a.source_issue_id = ${input.issueId}
          and a.evidence->>'runId' = ${run.id}
          and a.evidence#>>'{explicitUserContinuation,runId}' = ${heartbeatRuns.id}::text
          and a.evidence#>>'{explicitUserContinuation,readiness,mode}' = 'fresh_isolated_workspace')`,
        // A never-started queued turn for this task cannot write: this hold
        // gates its dispatch until recovery completes. Counting it as a writer
        // would leave both waiting for each other. A claim in progress holds the
        // run's row until it commits the start, so a locked row still counts.
        holdGatesTaskDispatch ? sql`not coalesce(${heartbeatRuns.status} = 'queued' and ${heartbeatRuns.startedAt} is null
          and ${heartbeatRuns.processPid} is null and ${heartbeatRuns.processGroupId} is null
          and ${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}
          and exists (select 1 from ${heartbeatRuns} unclaimed where unclaimed.id = ${heartbeatRuns.id}
            and unclaimed.status = 'queued' for share of unclaimed skip locked), false)` : undefined,
        or(eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.issueId, input.issueId),
          sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`,
          sql`${heartbeatRuns.contextSnapshot}->>'executionWorkspaceId' = ${descriptor.workspaceId}`))).limit(1);
      if (writer) throw new SystemRecoveryFailure("workspace_writer_active", "recheck_evidence");
    }
    const [environment] = await db.select().from(environments).where(eq(environments.id, lease.environmentId));
    if (!environment) throw new SystemRecoveryFailure("source_unavailable", "service_required");
    const preservationOnly = legacyDescriptor ? await hasMigratedLegacyWorkspaceSource(db, {
      companyId: input.companyId, runId: run.id, reference: legacyDescriptor,
    }) : false;
    sources.push({ lease, environment, firstLease: history.length === 0, reference: legacyDescriptor, preservationOnly, remoteReference: remoteDescriptor,
      remoteWorkspace: remoteDescriptor ? remoteWorkspace : null, remoteCwd });
  }
  return { run, action, sources, coordinator };
}
