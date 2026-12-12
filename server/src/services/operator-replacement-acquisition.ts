import { and, eq, inArray, sql } from "drizzle-orm";
import {
  companies, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues,
  sandboxCreationOperations, type Db,
} from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type EnvironmentLease } from "@paperclipai/shared";
import { conflict } from "../errors.js";
import { nativeSha256 } from "./native-runtime/canonical.js";
import {
  lockReplacementLease, readOperatorReplacement, replacementBoots, replacementLeaseFields,
  writeOperatorReplacement, type OperatorReplacement,
} from "./operator-replacement.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "./reusable-sandbox-kept-marker.js";

type Operation = typeof sandboxCreationOperations.$inferSelect;
type Scope = { companyId: string; environmentId: string; heartbeatRunId?: string | null; issueId?: string | null;
  executionWorkspaceId?: string | null; provider?: string | null; providerLeaseId?: string | null };

// A separate creation key leaves the ordinary, same-wake acquisition available
// after a failed move. The key lives on the operation, never in provider data.
export const replacementCreationKey = (requestId: string) => `operator-replacement:${requestId}`;
export const replacementCreation = (operation: Operation) => operation.requestKey.startsWith("operator-replacement:");

const held = sql`(custody.operator_replacement->>'phase' = 'claimed'
  or custody.operator_replacement->>'recoveryRunId' is not null)`;

/** On environment_leases, including stale predecessors naming the same box. */
export function operatorAllocationAvailable() {
  return sql`(${environmentLeases.operatorReplacement}->>'phase' is distinct from 'claimed'
    and ${environmentLeases.operatorReplacement}->>'recoveryRunId' is null
    and not exists (select 1 from environment_leases custody where ${held} and (
    custody.id = ${environmentLeases.id} or custody.operator_replacement->>'targetLeaseId' = ${environmentLeases.id}::text
    or (custody.provider = ${environmentLeases.provider} and ${environmentLeases.providerLeaseId} in
      (custody.provider_lease_id, custody.operator_replacement->>'targetProviderLeaseId')))))`;
}

type Allocation = Pick<typeof environmentLeases.$inferSelect, "id" | "companyId" | "environmentId" | "heartbeatRunId" | "provider" | "providerLeaseId">;

export async function publishedReplacementTarget(tx: Db, lease: Allocation, attempt?: string) {
  if (!lease.heartbeatRunId || !lease.providerLeaseId || !lease.provider || !lease.environmentId) return false;
  const [target] = await tx.execute(sql`select 1 from environment_leases custody join environment_leases t
    on t.id::text = custody.operator_replacement->>'targetLeaseId' where ${held}
    and custody.operator_replacement->>'workspacePublished' = 'true'
    and custody.operator_replacement->>'runId' = ${lease.heartbeatRunId}
    and custody.operator_replacement->>'targetProviderLeaseId' = ${lease.providerLeaseId}
    and custody.company_id = t.company_id and custody.provider = t.provider
    and custody.environment_id = t.environment_id and custody.provider_lease_id <> t.provider_lease_id
    and t.id = ${lease.id} and t.company_id = ${lease.companyId} and t.environment_id = ${lease.environmentId}
    and t.provider = ${lease.provider} and t.provider_lease_id = ${lease.providerLeaseId} and t.heartbeat_run_id = ${lease.heartbeatRunId}
    ${attempt !== undefined ? sql`and t.status = 'pending_cleanup' and t.metadata->>'pendingCleanupInFlight' = 'true'
      and t.metadata->>'pendingCleanupAttemptId' = ${attempt}
      and not exists (select 1 from environment_leases other where other.provider = t.provider
        and other.provider_lease_id = t.provider_lease_id and other.id <> t.id and other.status in ('active','pending_cleanup','retained'))` : sql``}`);
  return Boolean(target);
}

export async function allocationHeld(db: Db, lease: Pick<Allocation, "id" | "provider" | "providerLeaseId">) {
  if (!lease.providerLeaseId || !lease.provider) return false;
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .where(and(eq(environmentLeases.id, lease.id), sql`not (${operatorAllocationAvailable()})`));
  return Boolean(row);
}

/** Serialize allocation identity across environments and companies, not just
 * the operation's parent. A conflicting receipt is not permission to destroy. */
export async function lockProviderAllocation(tx: Db, provider: string, id: string) {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${JSON.stringify([provider, id])}, 0))`);
}

export async function distinctReplacementTarget(tx: Db, operation: Operation, id: string, ownLease?: string) {
  if (!id.trim() || (operation.metadata.creationProviderLeaseId && operation.metadata.creationProviderLeaseId !== id)) return false;
  await lockProviderAllocation(tx, operation.provider, id);
  const [collision] = await tx.execute(sql`select 1 where exists (
    select 1 from environment_leases l where l.id is distinct from ${ownLease ?? null}::uuid and l.provider = ${operation.provider}
      and ${id} in (l.provider_lease_id, l.metadata#>>'{reusableLeasePredecessor,providerLeaseId}',
        l.metadata#>>'{reusableLeaseSuccessor,providerLeaseId}')) or exists (
    select 1 from sandbox_creation_operations c where c.id <> ${operation.id} and c.provider = ${operation.provider}
      and c.metadata->>'creationProviderLeaseId' = ${id})`);
  return !collision;
}

export async function checkOrdinaryAcquisition(tx: Db, scope: Scope) {
  const { provider, providerLeaseId, companyId, issueId, executionWorkspaceId, heartbeatRunId } = scope;
  if (provider && providerLeaseId) await lockProviderAllocation(tx, provider, providerLeaseId);
  const [blocked] = await tx.execute(sql`select 1 from environment_leases custody where ${held} and (
    (custody.company_id = ${companyId} and (custody.issue_id = ${issueId ?? null}
      or custody.execution_workspace_id = ${executionWorkspaceId ?? null}
      or custody.operator_replacement->>'runId' = ${heartbeatRunId ?? null}))
    or (custody.provider = ${provider ?? null} and ${providerLeaseId ?? null} in
      (custody.provider_lease_id, custody.operator_replacement->>'targetProviderLeaseId'))) limit 1`);
  if (blocked) throw conflict("operator_replacement_allocation_held");
}

/** Parent order: company, issue, environment, operation, then run, workspace
 * and sorted leases. Admission and attachment already lock the environment. */
export async function lockReplacementTask(tx: Db, move: OperatorReplacement, preparing = false) {
  await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, move.companyId)).for("key share");
  const [task] = await tx.select().from(issues).where(and(eq(issues.companyId, move.companyId), eq(issues.id, move.issueId))).for("update");
  if (!task || (preparing && (task.assigneeAgentId !== move.agentId || task.executionWorkspaceId !== move.workspaceId
    || (task.executionRunId && task.executionRunId !== move.runId) || (task.checkoutRunId && task.checkoutRunId !== move.runId)))) {
    throw conflict("operator_replacement_task_changed");
  }
}

export async function lockUnpublishedPair(tx: Db, expected: OperatorReplacement) {
  const { companyId, runId, workspaceId, sourceLeaseId, targetLeaseId } = expected;
  if (!runId || expected.workspacePublished) return null;
  const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.id, runId))).for("update");
  const [workspace] = await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, companyId),
    eq(executionWorkspaces.id, workspaceId))).for("update");
  const leases = await tx.select(replacementLeaseFields).from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    inArray(environmentLeases.id, targetLeaseId ? [sourceLeaseId, targetLeaseId] : [sourceLeaseId])))
    .orderBy(environmentLeases.id).for("update");
  const source = leases.find(row => row.id === sourceLeaseId);
  const target = leases.find(row => row.id === targetLeaseId);
  const move = readOperatorReplacement(source?.operatorReplacement);
  const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
  const keep = source?.metadata?.[REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY] as Record<string, unknown> | undefined;
  if (!run || !workspace || !source || !move || move.phase !== "claimed" || move.workspacePublished
    || move.requestId !== expected.requestId || move.runId !== runId || move.sourceVersion !== expected.sourceVersion
    || move.sourceVersion !== source.replacementVersion || move.sourceLeaseId !== source.id || move.companyId !== companyId
    || move.agentId !== run.agentId || move.wakeId !== run.wakeupRequestId || move.workspaceId !== workspace.id
    || source.status !== "released" || source.leasePolicy !== "reuse_by_environment" || !source.provider
    || source.providerLeaseId !== move.sourceProviderLeaseId || source.heartbeatRunId !== move.sourceRunId
    || leases.some(l => l.environmentId !== move.environmentId || l.issueId !== move.issueId || l.executionWorkspaceId !== workspaceId)
    || !authority || authority.dirty || authority.writerRunId !== runId || authority.epoch !== move.epoch
    || authority.snapshotId !== move.snapshotId || authority.location?.leaseId !== source.id
    || authority.location.environmentId !== move.environmentId || authority.location.providerLeaseId !== source.providerLeaseId
    || authority.location.remoteCwd !== move.remoteCwd || run.runnerProfileJson?.remoteWorkspace != null
    || (targetLeaseId ? !target || target === source || target.heartbeatRunId !== runId || target.provider !== source.provider
      || target.providerLeaseId !== move.targetProviderLeaseId || target.providerLeaseId === source.providerLeaseId
      || target.metadata?.creationOperationId !== move.creationOperationId || keep?.runId !== runId || keep.replacementLeaseId !== target.id
      : keep != null || move.targetProviderLeaseId || move.targetBase)) return null;
  return { source, target, move, workspace, run, authority };
}

async function preparingPair(tx: Db, expected: OperatorReplacement, operation: Operation) {
  const pair = await lockUnpublishedPair(tx, expected);
  if (!pair) throw conflict("operator_replacement_reservation_changed");
  const { move, source } = pair;
  const [env] = await tx.select({ config: environments.config }).from(environments).where(eq(environments.id, move.environmentId));
  const { preparingReplacementOwner } = await import("./operator-replacement-claim.js");
  const guard = preparingReplacementOwner(move, operation.runId);
  const [owner] = await tx.execute(sql`select 1 where ${guard}`);
  if (!owner || !env || nativeSha256(env.config) !== move.configDigest || !await replacementBoots(tx, move)
    || !move.binding || !move.previous || !move.target || move.sourceAck == null
    || operation.requestKey !== replacementCreationKey(move.requestId) || operation.runId !== move.runId
    || operation.issueId !== move.issueId || operation.companyId !== move.companyId || operation.environmentId !== move.environmentId
    || operation.executionWorkspaceId !== move.workspaceId || operation.provider !== source.provider
    || !operation.pluginId || operation.pluginId !== source.metadata?.pluginId) throw conflict("operator_replacement_authority_changed");
  return { ...pair, guard };
}

export async function recordReplacementCreation(tx: Db, expected: OperatorReplacement, operation: Operation) {
  const { source, move, guard } = await preparingPair(tx, expected, operation);
  if (move.creationOperationId || move.targetLeaseId) throw conflict("operator_replacement_already_created");
  await writeOperatorReplacement(tx, source, { ...move, creationOperationId: operation.id }, guard);
}

export async function attachReplacement(tx: Db, expected: OperatorReplacement, operation: Operation, scope: Scope,
  acquire: () => Promise<EnvironmentLease>) {
  const { source, move, target, workspace, guard } = await preparingPair(tx, expected, operation);
  const id = operation.metadata.creationProviderLeaseId;
  if (move.creationOperationId !== operation.id || operation.runId !== scope.heartbeatRunId || scope.issueId !== move.issueId
    || scope.executionWorkspaceId !== move.workspaceId || scope.provider !== source.provider || typeof id !== "string"
    || id !== scope.providerLeaseId || id === move.sourceProviderLeaseId || operation.leaseId !== (target?.id ?? null)
    || operation.state !== (target ? "attached" : "pending") || !await distinctReplacementTarget(tx, operation, id, target?.id)) {
    throw conflict("operator_replacement_target_not_distinct");
  }
  const lease = await acquire();
  const base = typeof lease.metadata?.remoteCwd === "string" ? lease.metadata.remoteCwd.trim() : "";
  const { projectedReplacementCwd } = await import("./remote-workspaces.js");
  if (lease.provider !== source.provider || lease.providerLeaseId !== id || lease.metadata?.creationOperationId !== operation.id
    || lease.metadata?.pluginId !== operation.pluginId || lease.status !== "active" || lease.leasePolicy !== "reuse_by_environment"
    || lease.companyId !== move.companyId || lease.environmentId !== move.environmentId || lease.issueId !== move.issueId
    || lease.executionWorkspaceId !== move.workspaceId || lease.heartbeatRunId !== move.runId || lease.metadata?.agentId !== move.agentId
    || !base || projectedReplacementCwd(workspace, base) !== move.remoteCwd
    || (target && (move.targetBase !== base || lease.id !== target.id))) throw conflict("operator_replacement_target_changed");
  if (target) {
    const [owner] = await tx.execute(sql`select 1 where ${guard}`);
    if (!owner) throw conflict("operator_replacement_authority_changed");
    return lease;
  }
  const { keepReplacedReusableSandboxLease } = await import("./reusable-sandbox-resume-replacement.js");
  if (!await keepReplacedReusableSandboxLease({ db: tx, lease: source as EnvironmentLease, companyId: move.companyId,
    heartbeatRunId: operation.runId, replacementLeaseId: lease.id })) throw conflict("operator_replacement_keep_failed");
  const kept = await lockReplacementLease(tx, move.companyId, source.id);
  await writeOperatorReplacement(tx, kept, { ...move, targetLeaseId: lease.id, targetProviderLeaseId: id, targetBase: base }, guard);
  return lease;
}
