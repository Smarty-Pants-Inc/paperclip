import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, issueComments, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { EnvironmentLease, RemoteWorkspaceAuthority } from "@paperclipai/shared";
import { readRemoteWorkspaceTree, requireRemoteWorkspaceTarget, validTreeStamp,
  type RemoteTreeStamp, type RemoteWorkspaceTarget } from "./remote-workspace-transport.js";
import { readUnchangedBaseline } from "./remote-workspace-unchanged-baseline.js";

type Workspace = { id: string; companyId: string; metadata: Record<string, unknown> | null };
type Location = NonNullable<RemoteWorkspaceAuthority["location"]>;
export type PriorTarget = (lease: EnvironmentLease) => Promise<AdapterExecutionTarget | null>;

// A reservation can change the writer and epoch, never the source of this obligation.
export type FolderCheck = {
  companyId: string; workspaceId: string; runId: string; epoch: number; snapshotId: string; location: Location;
};
export type FolderComparison = FolderCheck & { stamp: RemoteTreeStamp; stopped: boolean };

export function folderBinding(workspace: Workspace, authority: RemoteWorkspaceAuthority): FolderCheck {
  if (!authority.writerRunId || !authority.location || !authority.snapshotId) throw new Error("remote_workspace_folder_binding_missing");
  return { companyId: workspace.companyId, workspaceId: workspace.id, runId: authority.writerRunId,
    epoch: authority.epoch, snapshotId: authority.snapshotId, location: authority.location };
}

function sameRoot(a: Location | undefined, b: Location) {
  return a?.environmentId === b.environmentId && a.providerLeaseId === b.providerLeaseId && a.remoteCwd === b.remoteCwd;
}

function sameBinding(a: FolderCheck, b: FolderCheck) {
  return a.companyId === b.companyId && a.workspaceId === b.workspaceId && a.runId === b.runId && a.epoch === b.epoch
    && a.snapshotId === b.snapshotId && sameRoot(a.location, b.location) && a.location.leaseId === b.location.leaseId;
}

function savedStamp(workspace: Workspace, binding: FolderCheck) {
  const tree = workspace.metadata?.remoteWorkspaceSavedTree as (FolderCheck & { stamp: RemoteTreeStamp }) | undefined;
  return tree?.companyId === workspace.companyId && tree.workspaceId === workspace.id && tree.snapshotId === binding.snapshotId
    && Number.isSafeInteger(tree.epoch) && tree.epoch > 0 && tree.epoch <= binding.epoch
    && typeof tree.runId === "string" && tree.runId && sameRoot(tree.location, binding.location)
    && typeof tree.location.leaseId === "string" && tree.location.leaseId && validTreeStamp(tree.stamp)
    ? tree.stamp : null;
}

/** Outside the transaction. A fresh allocation, missing evidence or unreadable entry costs a full capture. */
export async function compareRemoteFolder(workspace: Workspace, authority: RemoteWorkspaceAuthority,
  target: RemoteWorkspaceTarget, lease: EnvironmentLease): Promise<FolderComparison | null> {
  const binding = folderBinding(workspace, authority);
  const saved = savedStamp(workspace, binding);
  if (!saved) return null;
  const stamp = await readRemoteWorkspaceTree(target, binding.location.remoteCwd);
  if (!stamp) return null;
  const acquisition = target.transport === "sandbox" && target.sandboxLeaseAcquisition;
  const stopped = Boolean(stamp.restoring || saved.boot !== stamp.boot || lease.metadata?.remoteExecutionTermination
    || lease.metadata?.sandboxStopAndRetainReceipt || (acquisition && (acquisition.rebootedAt || acquisition.restoredFromSnapshotAt)));
  const comparison = { ...binding, stamp, stopped };
  return comparisonMatches(workspace, authority, comparison) ? comparison : null;
}

/** Under the workspace row lock. A comparison for an older reservation is never transferable. */
export function comparisonMatches(workspace: Workspace, authority: RemoteWorkspaceAuthority, comparison?: FolderComparison | null) {
  if (!comparison || !sameBinding(comparison, folderBinding(workspace, authority))) return false;
  const saved = savedStamp(workspace, comparison);
  return saved !== null && saved.portable === comparison.stamp.portable
    && (comparison.stopped || (saved.boot === comparison.stamp.boot && saved.changes === comparison.stamp.changes));
}

// A start may also die after reservation but before it publishes a prepared
// root. The previous lease (not the unused reservation) owns those files.
// A previous release's handoff has no folder verdict; treat it conservatively.
export async function reservationFolderCheck(tx: Pick<Db, "select">, workspace: Workspace, authority: RemoteWorkspaceAuthority) {
  const pending = workspace.metadata?.remoteWorkspaceFolderCheck;
  if (pending !== undefined || !authority.location || !authority.snapshotId) return pending;
  const baseline = readUnchangedBaseline(workspace.metadata);
  if (!authority.writerRunId && !(baseline?.releasedAt && baseline.epoch === authority.epoch
    && baseline.snapshotId === authority.snapshotId && baseline.folder !== "restored" && baseline.folder !== "captured")) return undefined;
  if (authority.writerRunId) {
    // A cold restore that failed on a different disk never inherited this
    // root. In particular, do not require a box already lost before restore.
    const leases = await tx.select({ environment: environmentLeases.environmentId, allocation: environmentLeases.providerLeaseId })
      .from(environmentLeases).where(and(eq(environmentLeases.companyId, workspace.companyId),
        eq(environmentLeases.heartbeatRunId, authority.writerRunId)));
    if (leases.length && leases.every(row => row.allocation && (row.environment !== authority.location!.environmentId
      || row.allocation !== authority.location!.providerLeaseId))) return undefined;
  }
  const [source] = await tx.select({ runId: environmentLeases.heartbeatRunId }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, workspace.companyId), eq(environmentLeases.id, authority.location.leaseId),
    eq(environmentLeases.environmentId, authority.location.environmentId),
    eq(environmentLeases.providerLeaseId, authority.location.providerLeaseId)));
  // Missing source evidence must not turn an unused reservation into a permanent hold.
  return folderBinding(workspace, { ...authority, writerRunId: source?.runId ?? authority.writerRunId ?? baseline!.runId });
}

export function pendingFolderCheck(workspace: Workspace, authority: RemoteWorkspaceAuthority) {
  const owed = workspace.metadata?.remoteWorkspaceFolderCheck as FolderCheck | undefined;
  if (owed === undefined) return null;
  if (!owed || owed.companyId !== workspace.companyId || owed.workspaceId !== workspace.id
    || typeof owed.runId !== "string" || !owed.runId || !Number.isSafeInteger(owed.epoch) || owed.epoch < 1 || owed.epoch > authority.epoch
    || !authority.location || !authority.snapshotId || owed.snapshotId !== authority.snapshotId
    || !sameRoot(owed.location, authority.location) || owed.location.leaseId !== authority.location.leaseId) {
    throw new Error("remote_workspace_folder_binding_changed");
  }
  return owed;
}

export function assertPendingFolderCheck(workspace: Workspace, authority: RemoteWorkspaceAuthority,
  expected: FolderCheck | null) {
  const current = pendingFolderCheck(workspace, authority);
  if (current ? !expected || !sameBinding(current, expected) : expected) throw new Error("remote_workspace_folder_binding_changed");
}

type Writer = Pick<Db, "select" | "update">;

// Pin the allocation by its indexed lease, not a scan of every workspace for
// every cleanup candidate. Fallback transfers this pin to the ordinary file hold.
export async function pinFolderCheck(tx: Writer, check: FolderCheck) {
  const { companyId, location } = check;
  const mark = { ...check, since: new Date().toISOString() };
  await tx.update(environmentLeases).set({
    metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ remoteFolderCheck: mark })}::jsonb`,
  }).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, location.leaseId),
    eq(environmentLeases.providerLeaseId, location.providerLeaseId),
    sql`${environmentLeases.metadata}#>>'{remoteFolderCheck,epoch}' is distinct from ${String(check.epoch)}`));
}

export async function unpinFolderCheck(tx: Writer, check: Pick<FolderCheck, "companyId" | "workspaceId" | "epoch" | "location">) {
  await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} - 'remoteFolderCheck'` })
    .where(and(eq(environmentLeases.companyId, check.companyId), eq(environmentLeases.id, check.location.leaseId),
      eq(environmentLeases.providerLeaseId, check.location.providerLeaseId),
      sql`${environmentLeases.metadata}#>>'{remoteFolderCheck,workspaceId}' = ${check.workspaceId}
        and ${environmentLeases.metadata}#>>'{remoteFolderCheck,epoch}' = ${String(check.epoch)}`));
}

/** The caller has the issue and workspace locked. Replays cannot duplicate the warning. */
export async function warnMissingLateFiles(tx: Db, companyId: string, issueId: string, workspaceId: string, epoch: number) {
  const clientRequestId = `late-files:${workspaceId}:${epoch}`;
  const [prior] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
    eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.clientRequestId, clientRequestId)));
  if (prior) return;
  const { issueService } = await import("./issues.js");
  const { systemNoticePresentation } = await import("./recovery/notice-format.js");
  await issueService(tx).addComment(issueId, "Files written on the old computer after the last save may be missing.", {}, {
    authorType: "system", clientRequestId, presentation: systemNoticePresentation({ tone: "warning", title: "Workspace restored" }),
  });
}

/** Ask the exact old lease, never a path on the host or the same path on the replacement. */
export async function folderCheckSource(input: {
  db: Db; owed: FolderCheck; sameAllocation: boolean; target: RemoteWorkspaceTarget; lease: EnvironmentLease; resolvePriorTarget?: PriorTarget;
}) {
  const { location, companyId, workspaceId, runId } = input.owed;
  const [lease] = await input.db.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, location.leaseId),
    eq(environmentLeases.environmentId, location.environmentId), eq(environmentLeases.providerLeaseId, location.providerLeaseId),
    eq(environmentLeases.heartbeatRunId, runId)));
  if (input.sameAllocation && !lease && input.lease.companyId === companyId && input.lease.environmentId === location.environmentId
    && input.lease.providerLeaseId === location.providerLeaseId && input.lease.status === "active") {
    // No historical lease means no quick match. Keep the live root for the final capture.
    return { lease: input.lease, target: input.target, forceCapture: true };
  }
  if (lease && (lease.metadata?.remoteExecutionTermination as { state?: string } | undefined)?.state === "destroyed") {
    const { hasRemoteTerminationReceipt } = await import("./remote-execution-termination.js");
    if (hasRemoteTerminationReceipt(lease)) {
      const { RetainedSandboxAbsentError } = await import("./retained-sandbox-absent-error.js");
      throw new RetainedSandboxAbsentError();
    }
  }
  if (!lease || lease.metadata?.remoteCwd !== location.remoteCwd || lease.metadata.remoteWorkspaceId !== workspaceId
    || (lease.executionWorkspaceId && lease.executionWorkspaceId !== workspaceId)
    || (lease.metadata.remoteExecutionTermination as { state?: string } | undefined)?.state === "destroyed"
    || (!input.sameAllocation && lease.metadata.pendingCleanupInFlight === true)) throw new Error("remote_workspace_folder_source_unavailable");
  if (input.sameAllocation) {
    const acquisition = input.target.transport === "sandbox" && input.target.sandboxLeaseAcquisition;
    if (input.lease.provider !== lease.provider || (acquisition && acquisition.providerLeaseId !== location.providerLeaseId))
      throw new Error("remote_workspace_folder_binding_changed");
    return { lease: lease as EnvironmentLease, target: input.target };
  }
  const prior = await input.resolvePriorTarget?.(lease as EnvironmentLease);
  if (!prior || prior.kind !== "remote" || prior.remoteCwd !== location.remoteCwd
    || (prior.transport === "sandbox" && (prior.leaseId !== lease.id
      || (prior.sandboxLeaseAcquisition && prior.sandboxLeaseAcquisition.providerLeaseId !== location.providerLeaseId)))) {
    throw new Error("remote_workspace_folder_source_unavailable");
  }
  return { lease: lease as EnvironmentLease, target: requireRemoteWorkspaceTarget(prior) };
}
