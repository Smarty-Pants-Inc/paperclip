import { and, eq, sql } from "drizzle-orm";
import {
  agents, agentTaskSessions, companies, environments, executionWorkspaces, executionWorkspaceSnapshots,
  heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints, type Db,
} from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, readRemoteWorkspaceRunReference } from "@paperclipai/shared";
import { conflict } from "../errors.js";
import { legacyShutdownWorkspaceResourceProtected } from "./legacy-shutdown-workspace-settlement.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import { readNativeControllerRecovery } from "./native-runtime/native-controller-recovery.js";
import { readNativeHarnessBackupStamp } from "./native-runtime/native-harness-backup-stamp.js";
import { hasLaterNativeBackupWork } from "./native-runtime/native-retired-backup-source.js";
import { isNativeProviderStateUnsaved } from "./native-runtime/native-session-resume.js";
import { nativeWorkspaceExportPendingForResource } from "./native-runtime/native-workspace-finalization-state.js";
import { replacementCheckpointDigest } from "./native-runtime/operator-replacement-proof.js";
import { lockReplacementLease, operatorReplacementSetting, readOperatorReplacement, replacementBoots,
  type OperatorReplacement, type ReplacementLease } from "./operator-replacement.js";
import { abandonedWorkspaceFilesHeldOnLease, abandonedWorkspaceFilesParked } from "./remote-workspace-abandoned-files-hold.js";
import { reusableSandboxKeptAfterReplacement } from "./reusable-sandbox-kept-marker.js";
import { hasConfirmedSandboxStopAndRetain } from "./sandbox-stop-and-retain.js";

export type SourceIdentity = Pick<OperatorReplacement, "companyId" | "issueId" | "environmentId" | "sourceRunId" | "workspaceId" | "sourceLeaseId">;

/** Acceptance, cancellation and stale intent settlement, in parent order.
 * Preparation acquires the same locks as part of the writer reservation. */
export async function lockReplacementSource(tx: Db, input: SourceIdentity) {
  const { companyId, issueId, environmentId, sourceRunId, workspaceId, sourceLeaseId } = input;
  await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("key share");
  const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
  if (!task) throw conflict("operator_replacement_task_changed");
  await tx.select({ id: environments.id }).from(environments).where(eq(environments.id, environmentId)).for("update");
  await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.id, sourceRunId))).for("update");
  await tx.select({ id: executionWorkspaces.id }).from(executionWorkspaces).where(and(
    eq(executionWorkspaces.companyId, companyId), eq(executionWorkspaces.id, workspaceId))).for("update");
  const lease = await lockReplacementLease(tx, companyId, sourceLeaseId);
  if (lease.issueId !== issueId || lease.heartbeatRunId !== sourceRunId || lease.environmentId !== environmentId
    || lease.executionWorkspaceId !== workspaceId) throw conflict("operator_replacement_source_changed");
  return { task, lease };
}

/** Repeat this predicate in the final write statement. In particular, not all
 * enqueue paths serialize on issues, and a queued input is not a free turn. */
export function noCompetingReplacementWork(source: SourceIdentity, runId?: string) {
  return sql`(environment_leases.expires_at is null or environment_leases.expires_at > clock_timestamp())
    and not exists (select 1 from heartbeat_runs r where r.company_id = ${source.companyId}
      and r.status in ('queued','running','scheduled_retry') and r.id is distinct from ${runId ?? null}::uuid
      and (r.issue_id = ${source.issueId} or r.native_issue_id = ${source.issueId}
        or ${source.issueId} in (r.context_snapshot->>'issueId', r.context_snapshot->>'taskId')))
    and not exists (select 1 from agent_wakeup_requests w where w.company_id = ${source.companyId}
      and w.status in ('queued','claimed','deferred_issue_execution','deferred_agent_execution')
      and ${source.issueId} in (w.payload->>'issueId', w.payload->>'taskId',
        w.payload#>>'{_paperclipWakeContext,issueId}', w.payload#>>'{_paperclipWakeContext,taskId}')
      and (w.run_id is null or w.run_id is distinct from ${runId ?? null}::uuid))
    and not exists (select 1 from environment_leases peer where peer.id <> ${source.sourceLeaseId}
      and (peer.status in ('active','pending_cleanup','retained') or (peer.status = 'released' and peer.lease_policy = 'reuse_by_environment'
        and (peer.expires_at is null or peer.expires_at > clock_timestamp()) and not (coalesce(peer.metadata,'{}'::jsonb) ? 'reusableLeaseSuccessor')))
      and ((peer.provider = environment_leases.provider and peer.provider_lease_id = environment_leases.provider_lease_id)
        or (peer.company_id = ${source.companyId} and peer.execution_workspace_id = ${source.workspaceId})))`;
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/** DB facts only. The API process need not have the controller's disk. The
 * controller later checks the actual bytes before taking the writer. */
export async function inspectReplacementSource(tx: Db, input: {
  task: typeof issues.$inferSelect; lease: ReplacementLease; actorId: string; runId?: string;
}): Promise<{ reason: string } | { candidate: Omit<OperatorReplacement, "requestId"> }> {
  const { task, lease, actorId, runId } = input;
  const { companyId, environmentId, executionWorkspaceId: workspaceId, heartbeatRunId: sourceRunId,
    issueId, providerLeaseId: sourceProviderLeaseId } = lease;
  const setting = operatorReplacementSetting;
  const prev = readOperatorReplacement(lease.operatorReplacement);
  if (!setting || setting.leaseId !== lease.id) return { reason: "disabled" };
  if (prev && (prev.phase !== "requested" || prev.sourceVersion !== lease.replacementVersion || !runId)) return { reason: "source_consumed" };
  if (!issueId || issueId !== task.id || task.companyId !== companyId || !task.assigneeAgentId
    || (task.conversationUserId && task.conversationUserId !== actorId)
    || (task.conversationAgentId && task.conversationAgentId !== task.assigneeAgentId)
    || task.workspacePendingSelection || !workspaceId || workspaceId !== task.executionWorkspaceId
    || (task.executionRunId && task.executionRunId !== runId) || (task.checkoutRunId && task.checkoutRunId !== runId)
    || ["done", "cancelled"].includes(task.status)) return { reason: "task_not_idle" };
  const agentId = task.assigneeAgentId;
  if (!environmentId || !sourceRunId || !sourceProviderLeaseId || !lease.provider || lease.leasePolicy !== "reuse_by_environment"
    || !hasConfirmedSandboxStopAndRetain(lease) || lease.metadata?.agentId !== agentId
    || lease.metadata.reusableLeaseSuccessor || lease.metadata.replaceBeforeReuse || reusableSandboxKeptAfterReplacement(lease)
    || abandonedWorkspaceFilesParked(lease) || await abandonedWorkspaceFilesHeldOnLease(tx, lease)
    || await nativeWorkspaceExportPendingForResource(tx, lease, null) || await legacyShutdownWorkspaceResourceProtected(tx, lease)) {
    return { reason: "source_not_stopped_and_saved" };
  }
  const identity = { companyId, issueId, sourceRunId, sourceLeaseId: lease.id, workspaceId, environmentId };
  const [idle] = await tx.execute(sql`select 1 from environment_leases where id = ${lease.id} and ${noCompetingReplacementWork(identity, runId)}`);
  if (!idle) return { reason: "expired_or_competing_work" };
  const boots = await replacementBoots(tx, prev ?? undefined);
  if (!boots) return { reason: "controller_topology_unconfirmed" };
  const [environment] = await tx.select({ config: environments.config, driver: environments.driver, status: environments.status,
    version: sql<string>`extract(epoch from ${environments.updatedAt})::text` }).from(environments).where(eq(environments.id, environmentId));
  const scope = record(lease.metadata.reusableSandboxLease);
  if (!environment || environment.driver !== "sandbox" || environment.status !== "active"
    || nativeSha256(environment.config) !== setting.configDigest || scope.companyId !== companyId || scope.agentId !== agentId
    || scope.adapterType !== "paperclip_runner" || scope.provider !== lease.provider || scope.environmentId !== environmentId
    || scope.executionWorkspaceId !== workspaceId || !record(scope.leaseFingerprint).fingerprint) return { reason: "environment_changed" };
  const [workspace] = await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, companyId),
    eq(executionWorkspaces.id, workspaceId)));
  const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
  if (!workspace || workspace.status !== "active" || workspace.sourceIssueId !== issueId || !authority?.snapshotId
    || authority.writerRunId || authority.dirty || authority.location?.leaseId !== lease.id
    || authority.location.providerLeaseId !== sourceProviderLeaseId || authority.location.environmentId !== environmentId
    || authority.location.remoteCwd !== lease.metadata.remoteCwd) return { reason: "workspace_not_saved" };
  const [snapshot] = await tx.select().from(executionWorkspaceSnapshots).where(and(eq(executionWorkspaceSnapshots.companyId, companyId),
    eq(executionWorkspaceSnapshots.executionWorkspaceId, workspaceId), eq(executionWorkspaceSnapshots.id, authority.snapshotId),
    eq(executionWorkspaceSnapshots.status, "committed"))).for("share");
  if (!snapshot?.sha256 || !snapshot.objectKey) return { reason: "snapshot_missing" };
  const [source] = await tx.select({ profile: heartbeatRuns.runnerProfileJson, runner: heartbeatRuns.runnerInstanceId,
    session: heartbeatRuns.nativeSessionId, digest: replacementCheckpointDigest(sql`${heartbeatRuns.runnerProfileJson}`) })
    .from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, sourceRunId), eq(heartbeatRuns.agentId, agentId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.status, "succeeded"), eq(heartbeatRuns.runtimeMode, "native"),
      eq(heartbeatRuns.driverKind, "pi_rpc"), eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.phase, "committed"), sql`${nativeRunFinalizations.resultId} is not null and ${nativeRunFinalizations.leaseOwner} is null
      and ${nativeRunFinalizations.recoveryState} is null`));
  if (!source?.session || !source.runner || !source.profile || isNativeProviderStateUnsaved(source.profile)) return { reason: "source_run_unsettled" };
  const ref = readRemoteWorkspaceRunReference(source.profile.remoteWorkspace);
  if (ref?.state !== "saved" || ref.workspaceId !== workspaceId || ref.snapshotId !== snapshot.id || ref.epoch !== authority.epoch
    || ref.leaseId !== lease.id || ref.providerLeaseId !== sourceProviderLeaseId || ref.remoteCwd !== authority.location.remoteCwd) {
    return { reason: "workspace_binding_changed" };
  }
  const checkpoint = record(source.profile.sessionCheckpoint), binding = record(checkpoint.identity);
  const recovery = readNativeControllerRecovery(source.profile.nativeControllerRecovery, checkpoint);
  if (!recovery?.checkpoint || recovery.checkpoint.runId !== sourceRunId || recovery.checkpoint.normalizedSessionId !== source.session
    || recovery.checkpoint.runnerInstanceId !== source.runner || binding.companyId !== companyId || binding.agentId !== agentId
    || binding.issueId !== issueId || binding.runId !== sourceRunId || binding.sessionId !== source.session || !checkpoint.cursor
    || typeof checkpoint.providerSessionId !== "string" || !checkpoint.providerSessionId || checkpoint.activeTurnId) return { reason: "session_not_settled" };
  const [header] = await tx.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints).where(and(
    eq(nativeRunnerCheckpoints.companyId, companyId), eq(nativeRunnerCheckpoints.issueId, issueId),
    eq(nativeRunnerCheckpoints.runId, sourceRunId), eq(nativeRunnerCheckpoints.part, "header"))).for("share");
  if (!header) return { reason: "checkpoint_missing" };
  const sessions = await tx.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
    eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.lastRunId, sourceRunId))).limit(2);
  const session = sessions[0];
  if (sessions.length !== 1 || !session || session.sessionParamsJson?.sessionId !== source.session
    || session.sessionDisplayId !== checkpoint.providerSessionId) return { reason: "session_pointer_changed" };
  const [agent] = await tx.select({ adapter: agents.adapterType, config: agents.adapterConfig, runtime: agents.runtimeConfig })
    .from(agents).where(and(eq(agents.id, agentId), eq(agents.companyId, companyId)));
  if (!agent || agent.adapter !== scope.adapterType) return { reason: "agent_changed" };
  const backup = readNativeHarnessBackupStamp(lease.metadata.nativeHarnessBackup, sourceProviderLeaseId);
  if (!backup || backup.normalizedSessionId !== source.session || backup.runnerInstanceId !== source.runner
    || await hasLaterNativeBackupWork(tx, { companyId, sourceLeaseId: lease.id, stamp: backup })) return { reason: "backup_not_current" };
  const [durable] = await tx.select({ id: nativeHarnessBackups.id, status: nativeHarnessBackups.status,
    manifest: nativeHarnessBackups.manifestSha256 }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, companyId),
    eq(nativeHarnessBackups.scopeDigest, backup.sessionScopeSha256), eq(nativeHarnessBackups.status, "current"))).for("share");
  if (durable && durable.manifest !== backup.manifestSha256) return { reason: "backup_manifest_changed" };
  const initialVersion = prev?.initialVersion ?? lease.replacementVersion;
  const generation = nativeSha256({ ...identity, agentId, initialVersion, sourceProviderLeaseId, scope, agent, environment,
    revision: task.workspaceBindingRevision, conversation: task.conversationSessionGeneration, overrides: task.assigneeAdapterOverrides,
    authority, snapshot: [snapshot.id, snapshot.sha256, snapshot.manifestDigest], pointer: [session.id, session.lastRunId, session.taskKey],
    checkpoint: source.digest, recovery, backup, durable, boots, setting });
  if (prev && generation !== prev.generation) return { reason: "generation_changed" };
  return { candidate: { ...identity, ...boots, actorId, agentId, generation, initialVersion, sourceVersion: lease.replacementVersion,
    schema: "paperclip.operator-replacement.v1", phase: "requested", sourceProviderLeaseId, sourceCheckpointDigest: source.digest,
    configDigest: setting.configDigest, packDigest: setting.packDigest, snapshotId: snapshot.id, epoch: authority.epoch,
    remoteCwd: ref.remoteCwd, sessionId: source.session, providerSessionId: checkpoint.providerSessionId, runnerInstanceId: source.runner, backup } };
}
