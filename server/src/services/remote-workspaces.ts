import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { currentControllerProcessStamp, type ControllerProcess } from "./controller-process-identity.js";
import { workspaceAllocationFiles } from "./remote-workspace-allocation.js";
import { readNativeWorkspaceMigration } from "./native-runtime/native-workspace-migration.js";
import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rm, statfs } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { and, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { crashPoint } from "@paperclipai/shared/crash-points";
import { sandboxDiskFullFaultTarget } from "./sandbox-disk-full-fault.js";
import { REUSABLE_SANDBOX_MIN_FREE_BYTES, retireFullReusableSandbox, retireLowSpaceReusableSandbox } from "./full-reusable-sandbox.js";
import {
  companies, environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issues, projectWorkspaces, workspaceOperations, type Db,
} from "@paperclipai/db";
import { adoptableRemoteWorkspaceBase, REMOTE_WORKSPACE_BASE_KEY, remoteWorkspaceBaseAdoptionEnabled } from "./remote-workspace-base.js";
import { acquireRunOwnGitHubGrants, resolveRunOwnGitHubGrants, runOwnGitHubGrantsCover } from "./remote-workspace-base-grant.js";
import { recoveryRunAncestry } from "./recovery-run-ancestry.js";
import {
  adapterSupportsRemoteManagedEnvironments, readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema, remoteWorkspaceSourceSchema,
  type RemoteWorkspaceAuthority, type RemoteWorkspaceRunReference, type RemoteWorkspaceSource,
  type EnvironmentLease,
} from "@paperclipai/shared";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { getStorageService, type StorageService } from "../storage/index.js";
import { loadConfig } from "../config.js";
import { conflict, forbidden, HttpError, unprocessable } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { createGitRemoteAuthProvider, isSupportedGitHubRemoteUrl, type GitRemoteAuthProvider } from "./git-credentials.js";
import { notifyCancelledWorkspacePreservation } from "./cancelled-workspace-preservation-notifications.js";
import { assertExecutionWorkspaceRecordAccess, assertTaskWorkspaceExecutionAccess } from "./task-workspace-access.js";
import { readRemoteWorkspaceWriterHold, releaseSupersededRemoteWorkspaceWriter, REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE, type RemoteWorkspaceWriter } from "./remote-workspace-writer-hold.js";
import { persistActivity } from "./activity-log.js";
import { hasRecoveredCleanupStopReceipt, hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import {
  captureRemoteWorkspaceArchive, cleanupRemoteWorkspaceArchive, prepareRemoteWorkspaceDirectory, prepareRemoteRepository, verifyRemoteRepositoryAccess, remoteWorkspaceRepositoryPath,
  RemoteWorkspaceOperationTimeoutError, RemoteWorkspacePreparationTimeoutError, remoteWorkspaceFailureCause, hasRemoteRecoveryAttachment,
  requireRemoteWorkspaceTarget, restoreRemoteWorkspaceDirectory, RemoteWorkspaceRestoreError, isRemoteWorkspaceRestoreDiskFull, type RemoteWorkspaceRestoreStep,
  type RemoteWorkspaceSavePhaseTiming, syncRemoteWorkspaceRecoveryDirectory,
  initialWorkspaceSeedEnabled, materializeInitialWorkspaceSeed, peekStandardInitialSeed, readInitialWorkspaceSeed, type InitialWorkspaceSeed,
} from "./remote-workspace-transport.js";
import {
  beginWorkspaceSnapshot, findUnchangedWorkspaceSnapshot, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive, newWorkspaceSnapshotStorageTiming, uploadWorkspaceSnapshot,
  type WorkspaceSnapshotStorageTiming,
} from "./remote-workspace-snapshot-storage.js";
import { measureRunPhase } from "./execution-preparation-timing.js";
import { restoreRemoteWorkspaceArchive, readRemoteWorkspaceArchiveDirectories } from "./remote-workspace-snapshot-archive.js";
import { removeTaskDirectoryTree } from "./isolated-task-directory-snapshot.js";
import { attachPreservedWorkspaceSnapshots } from "./workspace-recovery-snapshot.js";
import { attachPreservedRemoteWorkspaceSnapshots, retainRemoteRecoveryAttachments, retiredRecoveryAttachments } from "./remote-workspace-recovery-attachments.js";
import { notifyRemoteWorkspaceSnapshots } from "./remote-workspace-snapshot-retention.js";
import { notifyTerminalWorkspaceWork } from "./terminal-workspace-work.js";
import { preserveRemoteWorkspacePreparationFailure } from "./native-runtime/native-workspace-finalization-state.js";
import { readUnchangedBaseline, UNCHANGED_BASELINE_KEY, UNCHANGED_BASELINE_SCHEMA,
  type UnchangedBaseline } from "./remote-workspace-unchanged-proof.js";
import {
  isSavedWorkspaceRepository, persistRunReference, releaseUnchangedRemoteWorkspaceWriter,
  releaseUnchangedRemoteWorkspaceWriterById, remoteWorkspaceRunReference as reference,
} from "./remote-workspace-unchanged-release.js";
import { wakeWorkspaceBusyWaitersInTx } from "../modules/run-dispatch/index.js";

export { readRemoteWorkspaceAuthority, type RemoteWorkspaceAuthority, type RemoteWorkspaceSource } from "@paperclipai/shared";
export { remoteWorkspaceRepositoryPath } from "./remote-workspace-transport.js";
export { clearRemoteWorkspaceLocationForReleasedLease } from "./remote-workspace-snapshot-retention.js";
export { releaseUnchangedRemoteWorkspaceWriter, releaseUnchangedRemoteWorkspaceWriterById } from "./remote-workspace-unchanged-release.js";
type Workspace = Pick<typeof executionWorkspaces.$inferSelect, "id" | "companyId" | "metadata" | "sourceIssueId" | "projectId" | "projectWorkspaceId">;
type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
const object = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
const SAVE_WORK_SCHEMA = "paperclip.remote-workspace-save-work.v1";
const SAVE_TIMING_SCHEMA = "paperclip.remote-workspace-save-timing.v1";

/** Per-phase durations of the latest settled save invocation, kept in the operation's local metadata. */
type RemoteWorkspaceSaveTiming = RemoteWorkspaceSavePhaseTiming & {
  /** Encrypt, hash, and store the archive (zero work when a prior upload is reused). */
  uploadMs?: number;
  /** Read the archive manifest and commit the saved authority. */
  publishMs?: number;
  reusedUpload?: boolean;
  /** The upload used the server's known first version of a just-made folder; nothing ran on the sandbox. */
  initialSeed?: boolean;
  /** Where the upload spent its time, and the storage requests it sent. */
  storage?: WorkspaceSnapshotStorageTiming;
};
const RETIRED_SAVE_SCHEMA = "paperclip.remote-workspace-retired-save.v1";
type SaveWork = { schema: typeof SAVE_WORK_SCHEMA; activeIds: string[]; unknown: boolean; quiescedAt: string | null;
  owners?: Record<string, ControllerProcess> };
const liveSaveInvocationIds = new Set<string>();
export function isRemoteWorkspaceSaveInvocationLive(invocationId: string) {
  return liveSaveInvocationIds.has(invocationId);
}
export function trackRemoteWorkspaceSaveInvocationForTests(invocationId: string) {
  liveSaveInvocationIds.add(invocationId);
  return () => { liveSaveInvocationIds.delete(invocationId); };
}
export function readSaveWork(metadata: Record<string, unknown> | null | undefined): SaveWork | null {
  const work = object(metadata?.saveWork);
  return work.schema === SAVE_WORK_SCHEMA && Array.isArray(work.activeIds)
    && work.activeIds.every(id => typeof id === "string") && new Set(work.activeIds).size === work.activeIds.length
    && typeof work.unknown === "boolean" && (work.quiescedAt === null
      || typeof work.quiescedAt === "string" && Number.isFinite(Date.parse(work.quiescedAt)))
    ? work as SaveWork : null;
}
function sameExportLocation(value: unknown, location: NonNullable<RemoteWorkspaceAuthority["location"]>) {
  const recorded = object(value);
  return (["environmentId", "leaseId", "providerLeaseId", "remoteCwd"] as const).every(key => recorded[key] === location[key]);
}

export function supportsSshRemoteWorkspace(adapterType: string, environmentDriver: string | null | undefined) {
  return environmentDriver === "ssh" && adapterSupportsRemoteManagedEnvironments(adapterType);
}

export function supportsRemoteWorkspaceExecution(adapterType: string, environmentDriver: string | null | undefined) {
  return adapterType === "paperclip_runner" && environmentDriver === "sandbox"
    || supportsSshRemoteWorkspace(adapterType, environmentDriver);
}

export function shouldUseRemoteWorkspaces(input: {
  adapterType: string; environmentDriver: string | null; experimentalEnabled: boolean; existingWorkspace?: { metadata?: Record<string, unknown> | null } | null;
}) {
  const enrolled = readRemoteWorkspaceAuthority(input.existingWorkspace?.metadata) !== null;
  const supported = supportsRemoteWorkspaceExecution(input.adapterType, input.environmentDriver);
  if (enrolled && !supported) {
    throw conflict("This workspace requires a supported remote execution environment.", { code: "remote_workspace_execution_required" });
  }
  if (enrolled) return true;
  // Existing host authority changes only through the explicit import workflow.
  if (input.existingWorkspace || !input.experimentalEnabled || !supported) return false;
  return configuredRemoteWorkspacePersistence() !== null;
}

export function assertEphemeralWorkspaceExecution(input: {
  externalConversation: boolean; adapterType: string;
  pluginTaskWorkspace: boolean; remoteAuthority: boolean;
  environmentDriver?: string | null;
}) {
  if (process.env.PAPERCLIP_EPHEMERAL_SERVER !== "true" || input.externalConversation) return;
  if (input.remoteAuthority && supportsSshRemoteWorkspace(input.adapterType, input.environmentDriver)) return;
  // Runtime selection has not promoted a fresh run yet. Validate storage here;
  if (input.adapterType !== "paperclip_runner"
    || (!input.pluginTaskWorkspace && !input.remoteAuthority)) {
    throw unprocessable("Volume-free servers require native Paperclip Runner execution with remote workspace storage.",
      { code: "ephemeral_execution_configuration_required" });
  }
}

export function assertEphemeralNativeRuntime(native: boolean, ssh?: {
  adapterType: string; environmentDriver: string | null; remoteAuthority: boolean;
  remoteCwd: string | null; authorityCwd: string | null;
}) {
  const durableSsh = ssh?.remoteAuthority && supportsSshRemoteWorkspace(ssh.adapterType, ssh.environmentDriver)
    && Boolean(ssh.remoteCwd) && ssh.remoteCwd === ssh.authorityCwd;
  if (process.env.PAPERCLIP_EPHEMERAL_SERVER === "true" && !native && !durableSsh) {
    throw unprocessable("Volume-free servers require native Paperclip Runner execution with remote workspace storage.",
      { code: "ephemeral_execution_configuration_required" });
  }
}

function configuredRemoteWorkspacePersistence(storage?: StorageService) {
  const config = loadConfig();
  const databaseUrl = config.databaseUrl?.trim();
  const keyFilePath = process.env.PAPERCLIP_SECRETS_MASTER_KEY?.trim() ? null : config.secretsMasterKeyFilePath;
  if ((storage?.provider ?? config.storageProvider) !== "s3" || !databaseUrl || !/^postgres(?:ql)?:\/\//.test(databaseUrl)
    || (keyFilePath !== null && !existsSync(keyFilePath))) {
    return null;
  }
  return { databaseUrl, keyFilePath };
}

export function assertRemoteWorkspacePersistence(storage: StorageService = getStorageService()) {
  const persistence = configuredRemoteWorkspacePersistence(storage);
  if (!persistence) throw conflict("Remote workspace storage requires external Postgres, object storage, and a stable configured encryption key.",
    { code: "remote_workspace_persistence_unavailable" });
  return persistence;
}

async function currentWorkspace(tx: Transaction, companyId: string, workspaceId: string) {
  const [workspace] = await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.id, workspaceId),
    eq(executionWorkspaces.companyId, companyId))).for("update");
  if (!workspace) throw new Error("remote_workspace_missing");
  return workspace;
}

/** Acquire company → task → run before the caller locks the workspace. */
export async function lockWorkspaceRunParents(tx: Transaction, companyId: string, runId: string, expectedIssueId?: string | null) {
  const fields = { nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId,
    contextIssueId: sql<unknown>`${heartbeatRuns.contextSnapshot}->'issueId'` };
  const [selected] = await tx.select(fields).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  if (!selected) throw new Error("remote_workspace_run_missing");
  const issueId = selected.nativeIssueId ?? selected.issueId ?? (typeof selected.contextIssueId === "string" ? selected.contextIssueId : null);
  if (expectedIssueId !== undefined && issueId !== expectedIssueId) throw new Error("remote_workspace_run_binding_changed");
  const [company] = await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("key share");
  if (!company) throw new Error("remote_workspace_run_missing");
  if (issueId) {
    const [issue] = await tx.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.id, issueId))).for("update");
    if (!issue) throw new Error("remote_workspace_run_binding_changed");
  }
  const [current] = await tx.select(fields).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).for("update");
  const currentIssueId = current?.nativeIssueId ?? current?.issueId ?? (typeof current?.contextIssueId === "string" ? current.contextIssueId : null);
  if (!current || currentIssueId !== issueId) throw new Error("remote_workspace_run_binding_changed");
  return issueId;
}

// An archived workspace, or one whose cleanup failed, is retired. A run never
// writes to it again; the task continues in a new workspace instead.
export function isRetiredExecutionWorkspaceStatus(status: string | null | undefined) {
  return status === "archived" || status === "cleanup_failed";
}

export class RemoteWorkspaceWriterActiveError extends HttpError {
  constructor(
    readonly workspaceId: string,
    readonly writer: RemoteWorkspaceWriter,
  ) {
    super(409, REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE, { code: "remote_workspace_writer_pending" });
  }
}

export async function reserveRemoteWorkspace(input: {
  db: Db; companyId: string; issueId: string; runId: string; agentId: string; environmentId: string;
  projectId: string | null; projectWorkspaceId: string | null; existingWorkspaceId: string | null;
  source: RemoteWorkspaceSource; storage?: StorageService;
  mode?: string;
  fresh?: { attemptId: string; previousWorkspaceId: string | null; expectedBindingRevision: number };
  recoverySourceRunIds?: string[];
  /** Leave issues.executionWorkspaceId untouched for detached review runs. */
  bindIssueWorkspace?: boolean;
}) {
  const bindIssueWorkspace = input.bindIssueWorkspace !== false;
  assertRemoteWorkspacePersistence(input.storage ?? getStorageService());
  const source = remoteWorkspaceSourceSchema.parse(input.source);
  // Provisioning rows proven settled commit even when a later reservation
  // check (such as a live writer hold) rejects this attempt.
  const provenProvisions: string[] = [];
  return input.db.transaction(async tx => {
    await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, input.companyId)).for("key share");
    const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("update");
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).for("update");
    if (!issue || !run || run.agentId !== input.agentId || run.status !== "running" ||
      ![run.nativeIssueId, run.issueId, object(run.contextSnapshot).issueId].includes(input.issueId)) throw forbidden("Workspace preparation requires its current task execution.");
    if (input.fresh && (issue.executionWorkspaceId !== input.fresh.previousWorkspaceId
      || issue.workspaceBindingRevision !== input.fresh.expectedBindingRevision)) throw conflict("The task workspace selection changed.");
    let selected = input.fresh
      ? input.fresh.attemptId
      : (bindIssueWorkspace ? (input.existingWorkspaceId ?? issue.executionWorkspaceId) : input.existingWorkspaceId);
    // Without a workspace chosen by the caller, a task still bound to a retired
    // workspace gets a new one. The retired row and its snapshot stay unchanged.
    if (!input.fresh && !input.existingWorkspaceId && selected) {
      const [bound] = await tx.select({ status: executionWorkspaces.status }).from(executionWorkspaces).where(and(
        eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, selected))).for("update");
      if (bound && isRetiredExecutionWorkspaceStatus(bound.status)) selected = null;
    }
    let selectedSharedSource = false;
    if (!selected && input.mode === "shared_workspace" && input.projectWorkspaceId) {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`remote-shared-workspace:${input.companyId}:${input.projectWorkspaceId}`}, 0))`);
      const [shared] = await tx.select({ id: executionWorkspaces.id }).from(executionWorkspaces).where(and(
        eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.projectWorkspaceId, input.projectWorkspaceId),
        eq(executionWorkspaces.mode, "shared_workspace"), eq(executionWorkspaces.status, "active"),
        sql`${executionWorkspaces.metadata}->'remoteWorkspace'->>'schema' = 'paperclip.remote-workspace.v1'`,
      )).limit(1);
      selected = shared?.id ?? null;
      selectedSharedSource = selected !== null;
    }
    const [selectedRow] = selected ? await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, selected))).for("update") : [];
    let existing = selectedRow ?? null;
    if (selected && !existing && !input.fresh) throw new Error("remote_workspace_missing");
    let authority = readRemoteWorkspaceAuthority(existing?.metadata);
    if (existing && !authority) throw conflict("Import this existing workspace before enabling remote storage.", { code: "remote_workspace_migration_required" });
    if (existing && authority) {
      if (isRetiredExecutionWorkspaceStatus(existing.status)) throw conflict("Workspace ownership changed.", { code: "remote_workspace_retired" });
      // Ours: a base preparation (heartbeat/workspace-base-preparation.ts) names only its own workspace's first version;
      // one that would reuse a saved workspace is refused here, before anything is restored or acquired.
      if (object(run.contextSnapshot).workspaceBasePreparation === true && authority.snapshotId) {
        throw conflict("A workspace base is prepared in a new workspace. Ask for it on a task whose workspace has no saved version.",
          { code: "workspace_base_preparation_reused" });
      }
      if (existing.sourceIssueId !== input.issueId) {
        const actor = { type: "agent", source: "agent_jwt", companyId: input.companyId,
          agentId: input.agentId, runId: input.runId,
          onBehalfOfUserId: run.responsibleUserId === "local-board" ? null : run.responsibleUserId } as const;
        await assertTaskWorkspaceExecutionAccess(tx, actor, input.companyId, selectedSharedSource
          ? { issueId: input.issueId, projectWorkspaceId: input.projectWorkspaceId }
          : { issueId: input.issueId, workspaceId: existing.id });
        await assertExecutionWorkspaceRecordAccess(tx, actor, input.companyId, existing.id);
      }
      const uncertain = await tx.select().from(workspaceOperations).where(and(
        eq(workspaceOperations.companyId, input.companyId), eq(workspaceOperations.executionWorkspaceId, existing.id),
        eq(workspaceOperations.phase, "remote_workspace_provision"), sql`${workspaceOperations.metadata}->>'uncertain' = 'true'`,
        sql`${workspaceOperations.heartbeatRunId} is distinct from ${input.runId}::uuid`,
      )).for("update");
      for (const operation of uncertain) {
        if (!await provisionOwnerProvenStopped(tx as unknown as Db, operation)) {
          throw conflict("A provisioning command from an earlier run may still be running in its sandbox, so this workspace cannot "
            + "run again until that sandbox is stopped. Stop the earlier run's sandbox, or set the task's Workspace to "
            + "\"New isolated workspace\" to continue in a fresh one.",
          { code: "remote_workspace_provision_unverified", operationId: operation.id, runId: operation.heartbeatRunId });
        }
        await settleUnverifiedProvision(tx as unknown as Db, operation, input.runId);
        provenProvisions.push(operation.id);
      }
      // An ended writer that provably changed nothing hands the workspace on
      // at its saved version, so this run is admitted instead of waiting.
      // Likewise, a dirty epoch whose ended writer was already superseded by a
      // finished successor is abandoned cleanly so the next run restores the
      // last committed snapshot into a new root.
      if (authority.dirty && authority.writerRunId && authority.writerRunId !== input.runId) {
        const released = await releaseUnchangedRemoteWorkspaceWriter(tx, { workspace: existing, authority, wakeWaiters: false })
          ?? await releaseSupersededRemoteWorkspaceWriter(tx, { workspace: existing, authority, callerRunId: input.runId, wakeWaiters: false });
        if (released) ({ workspace: existing, authority } = released);
      }
      const hold = await readRemoteWorkspaceWriterHold(tx as unknown as Db, { companyId: input.companyId, authority, runId: input.runId });
      if (hold.kind === "held") throw new RemoteWorkspaceWriterActiveError(existing.id, hold.writer);
      if (hold.kind === "unattributed") throw conflict(REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE, { code: "remote_workspace_writer_pending" });
      if (authority.writerRunId === input.runId) return existing;
      const next: RemoteWorkspaceAuthority = { ...authority, source, epoch: authority.epoch + 1, writerRunId: input.runId };
      const [saved] = await tx.update(executionWorkspaces).set({ metadata: { ...existing.metadata, remoteWorkspace: next,
        ...(authority.snapshotId && existing.metadata?.remoteWorkspaceSnapshotRepositories === undefined
          ? { remoteWorkspaceSnapshotRepositories: { snapshotId: authority.snapshotId, repositories: authority.source.repositories ?? [] } } : {}),
      }, updatedAt: new Date() })
        .where(eq(executionWorkspaces.id, existing.id)).returning();
      if (bindIssueWorkspace && issue.executionWorkspaceId !== existing.id) await tx.update(issues).set({ executionWorkspaceId: existing.id,
        executionWorkspacePreference: "reuse_existing", workspaceBindingRevision: issue.workspaceBindingRevision + 1,
        updatedAt: new Date() }).where(eq(issues.id, issue.id));
      return saved!;
    }
    const id = input.fresh?.attemptId ?? randomUUID();
    const initial: RemoteWorkspaceAuthority = { schema: "paperclip.remote-workspace.v1", epoch: 1,
      snapshotId: null, source, location: null, writerRunId: input.runId, dirty: false };
    const [workspace] = await tx.insert(executionWorkspaces).values({ id, companyId: input.companyId, sourceIssueId: input.issueId,
      projectId: input.projectId, projectWorkspaceId: input.projectWorkspaceId, mode: input.mode ?? "isolated_workspace",
      strategyType: source.kind === "git" ? "git_worktree" : "project_primary", name: "Task workspace", status: "active",
      providerType: "cloud_sandbox", cwd: `/workspaces/${id}`, repoUrl: source.kind === "git" ? source.repoUrl : null,
      baseRef: source.kind === "git" ? source.ref : null, branchName: source.kind === "git" ? source.branchName ?? null : null,
      metadata: { remoteWorkspace: initial, ...(input.recoverySourceRunIds?.length
        ? { remoteWorkspaceRecoverySourceRunIds: input.recoverySourceRunIds } : {}) },
    }).returning();
    if (bindIssueWorkspace) {
      await tx.update(issues).set({ executionWorkspaceId: id, executionWorkspacePreference: "reuse_existing",
        workspaceBindingRevision: issue.workspaceBindingRevision + 1, updatedAt: new Date() }).where(eq(issues.id, issue.id));
    }
    await persistActivity(tx as unknown as Db, { companyId: input.companyId, actorType: "system", actorId: "remote-workspaces",
      action: "workspace.remote_created", entityType: "execution_workspace", entityId: id, runId: input.runId,
      issueId: input.issueId, details: { authority: "sandbox", epoch: initial.epoch } });
    return workspace!;
  }).catch(async (error: unknown) => {
    if (provenProvisions.length > 0) await settleProvenProvisions(input.db, input.companyId, provenProvisions, input.runId);
    throw error;
  });
}

/** Retry acknowledged or explicitly retired exports, never active captures. */
async function cleanupSavedExports(input: { db: Db; companyId: string; workspaceId: string;
  location: NonNullable<RemoteWorkspaceAuthority["location"]>; target: ReturnType<typeof requireRemoteWorkspaceTarget>;
  assertOwned: () => Promise<void> }) {
  for (;;) {
    const rows = await input.db.select({ id: workspaceOperations.id, metadata: workspaceOperations.metadata,
      phase: workspaceOperations.phase }).from(workspaceOperations).where(and(
      eq(workspaceOperations.companyId, input.companyId), eq(workspaceOperations.executionWorkspaceId, input.workspaceId),
      inArray(workspaceOperations.phase, ["remote_workspace_snapshot", "remote_workspace_restore"]),
      sql`(${workspaceOperations.status} = 'succeeded' or (${workspaceOperations.status} = 'failed'
        and ${workspaceOperations.metadata}->'retiredSave'->>'schema' = ${RETIRED_SAVE_SCHEMA}))`,
      sql`(${workspaceOperations.metadata}->'saveWork'->>'schema' is distinct from ${SAVE_WORK_SCHEMA}
        or (${workspaceOperations.metadata}#>'{saveWork,unknown}' = 'false'::jsonb and case when jsonb_typeof(${workspaceOperations.metadata}#>'{saveWork,activeIds}') = 'array'
          then jsonb_array_length(${workspaceOperations.metadata}#>'{saveWork,activeIds}') = 0 else false end))`,
      sql`${workspaceOperations.metadata}->'exportCleanup'->>'state' = 'pending'`,
      sql`${workspaceOperations.metadata}->'exportCleanup'->>'environmentId' = ${input.location.environmentId}`,
      sql`${workspaceOperations.metadata}->'exportCleanup'->>'providerLeaseId' = ${input.location.providerLeaseId}`,
      sql`${workspaceOperations.metadata}->'exportCleanup'->>'remoteCwd' = ${input.location.remoteCwd}`,
    )).limit(20);
    if (!rows.length) return true;
    for (const row of rows) {
      await input.assertOwned();
      let cleaned = false;
      let lastError: string | null = null;
      try {
        await cleanupRemoteWorkspaceArchive({ target: input.target,
          remoteCwd: row.phase === "remote_workspace_restore" ? path.posix.dirname(input.location.remoteCwd) : input.location.remoteCwd,
          operationId: row.id });
        cleaned = true;
      } catch (error) {
        lastError = error instanceof RemoteWorkspaceOperationTimeoutError ? error.message : "remote_workspace_export_cleanup_failed";
      }
      await input.assertOwned();
      await input.db.update(workspaceOperations).set({ metadata: sql`jsonb_set(coalesce(${workspaceOperations.metadata}, '{}'::jsonb),
        '{exportCleanup}', coalesce(${workspaceOperations.metadata}->'exportCleanup', '{}'::jsonb) ||
        ${JSON.stringify({ state: cleaned ? "cleaned" : "pending", lastError })}::jsonb)`,
        updatedAt: new Date() })
        .where(and(eq(workspaceOperations.id, row.id), eq(workspaceOperations.companyId, input.companyId),
          inArray(workspaceOperations.status, ["succeeded", "failed"])));
      if (!cleaned) return false;
    }
  }
}

function publishedWorkspaceDirectory(workspace: Workspace & Pick<typeof executionWorkspaces.$inferSelect, "providerRef">,
  authority: RemoteWorkspaceAuthority) {
  const publishedRoot = authority.snapshotId && (authority.location?.remoteCwd ?? workspace.providerRef);
  if (!publishedRoot) return null;
  const directory = path.posix.basename(publishedRoot);
  const suffix = directory.slice(workspace.id.length);
  if (!path.posix.isAbsolute(publishedRoot) || path.posix.basename(path.posix.dirname(publishedRoot)) !== ".paperclip-workspaces"
    || !directory.startsWith(workspace.id) || (suffix !== "" && !/^-[1-9][0-9]*-[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(suffix))) {
    throw new Error("remote_workspace_published_path_invalid");
  }
  return directory;
}

/**
 * Whether the root at `remoteRoot` on this lease's sandbox is this workspace's
 * own earlier allocation whose last use ended in a completed final save. A
 * retained sandbox keeps that root after the workspace moves on, for example
 * when child tasks inherit the workspace and save newer work elsewhere. Its
 * files are then already part of the saved lineage being restored.
 */
async function isRetiredOwnAllocation(db: Db, workspace: Workspace, lease: EnvironmentLease, remoteRoot: string, epoch: number) {
  if (!lease.environmentId || !lease.providerLeaseId) return false;
  const rows = await db.select({ id: workspaceOperations.id, phase: workspaceOperations.phase, status: workspaceOperations.status,
    metadata: workspaceOperations.metadata }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, workspace.companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id),
    inArray(workspaceOperations.phase, ["remote_workspace_snapshot", "remote_workspace_restore"]),
    sql`${workspaceOperations.metadata}->'exportCleanup'->>'environmentId' = ${lease.environmentId}`,
    sql`${workspaceOperations.metadata}->'exportCleanup'->>'providerLeaseId' = ${lease.providerLeaseId}`,
    sql`${workspaceOperations.metadata}->'exportCleanup'->>'remoteCwd' = ${remoteRoot}`));
  const epochOf = (metadata: Record<string, unknown> | null) => Number(metadata?.epoch);
  if (!rows.length || rows.some(row => !Number.isSafeInteger(epochOf(row.metadata)))) return false;
  // Every later writer must have used another allocation.
  const last = Math.max(...rows.map(row => epochOf(row.metadata)));
  if (last >= epoch) return false;
  const lastUse = rows.filter(row => epochOf(row.metadata) === last);
  const saves = lastUse.filter(row => row.phase === "remote_workspace_snapshot" && object(row.metadata?.retiredSave).schema !== RETIRED_SAVE_SCHEMA);
  if (saves.some(row => row.status !== "succeeded" && row.status !== "failed")) return false;
  const generation = (row: typeof rows[number]) => Number(row.metadata?.generation);
  const final = saves.filter(row => row.status === "succeeded").sort((a, b) => generation(b) - generation(a))[0];
  const work = readSaveWork(final?.metadata);
  if (!final || final.metadata?.boundary !== "final" || !work || work.unknown || work.activeIds.length
    || saves.some(row => row !== final && !(generation(row) < generation(final)))) return false;
  const [snapshot] = await db.select({ status: executionWorkspaceSnapshots.status }).from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.companyId, workspace.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id),
    eq(executionWorkspaceSnapshots.sourceOperationId, final.id)));
  return Boolean(snapshot && !["pending", "uploaded"].includes(snapshot.status));
}

export async function prepareRemoteWorkspace(input: {
  db: Db; workspace: Workspace & Pick<typeof executionWorkspaces.$inferSelect, "providerRef">;
  runId: string; lease: EnvironmentLease; target: AdapterExecutionTarget | null;
  source?: RemoteWorkspaceSource; assertOwned?: () => Promise<void>;
  provisionCommand?: string | null; runtimeProvisionCommand?: string | null; storage?: StorageService;
}) {
  const target = requireRemoteWorkspaceTarget(input.target);
  const initial = readRemoteWorkspaceAuthority(input.workspace.metadata);
  if ((input.source ?? initial?.source)?.repositories?.some(repository => repository.readOnly)) {
    throw conflict("The selected native sandbox cannot enforce read-only referenced project roots.",
      { code: "remote_workspace_readonly_sources_unsupported" });
  }
  if (!initial || initial.writerRunId !== input.runId || !input.lease.environmentId || !input.lease.providerLeaseId
    || input.lease.companyId !== input.workspace.companyId || input.lease.heartbeatRunId !== input.runId) throw new Error("remote_workspace_binding_mismatch");
  await input.assertOwned?.();
  const sameAllocation = initial.location?.providerLeaseId === input.lease.providerLeaseId
    && initial.location?.environmentId === input.lease.environmentId;
  if (initial.location && !sameAllocation && initial.dirty) {
    throw conflict("The prior workspace has unsaved work; recover it before replacing its allocation.",
      { code: "remote_workspace_prior_allocation_unsaved" });
  }
  const migration = input.workspace.metadata?.nativeWorkspaceMigration
    ? await readNativeWorkspaceMigration(input.db, input.workspace) : null;
  if (migration && migration.remoteCwd !== target.remoteCwd) throw new Error("native_workspace_migration_target_changed");
  const remoteRoot = sameAllocation ? initial.location!.remoteCwd : migration?.remoteCwd ?? path.posix.join(target.remoteCwd, ".paperclip-workspaces",
    publishedWorkspaceDirectory(input.workspace, initial) ?? `${input.workspace.id}-${initial.epoch}-${input.lease.id}`);
  const preparationIdentity = createHash("sha256").update(JSON.stringify([input.workspace.companyId, input.workspace.id,
    input.runId, initial.epoch, input.lease.id, input.lease.providerLeaseId, remoteRoot, initial.source])).digest("hex");
  let restoredExport: Awaited<ReturnType<typeof restoreRemoteWorkspaceDirectory>> | null = null;
  // This call made the standard folder (no repositories), so its first version is known without a capture.
  let createdStandardFolder = false;
  // Where the restore spent its time and the storage requests it sent.
  const restoreTiming = newWorkspaceSnapshotStorageTiming();
  // Ours: a new workspace whose project workspace names a base prepared from exactly this source and provision command
  // starts from that base (remote-workspace-base.ts): the base becomes its first saved version and the restore below
  // publishes it, so the prepared folder is not captured before the first turn. Only for a workspace with no saved version,
  // no migration, no recovered files and no runtime provision command, as the unchanged-baseline check below requires.
  let adoptedBase = false;
  if (!sameAllocation && initial.snapshotId === null && !initial.dirty && migration === null && !input.runtimeProvisionCommand?.trim()) {
    const adopted = await adoptRemoteWorkspaceBase({ db: input.db, workspace: input.workspace, runId: input.runId,
      epoch: initial.epoch, source: input.source ?? initial.source, provisionCommand: input.provisionCommand,
      environmentId: input.lease.environmentId ?? null, target });
    // This preparation's own view of the authority, as the workspace row now holds it.
    if (adopted) { initial.snapshotId = adopted; adoptedBase = true; }
  }
  // An unfinished adoption: a base adopted by an earlier attempt whose provision command has not yet succeeded (its restore
  // failed, its provision failed). The workspace keeps that record, and the base's repositories, through every later save
  // (a recovery save publishes a newer version but keeps the record), until a provision succeeds. Its files may not have
  // reached any run yet, and THIS run may be another (a retry, the task's next run): whatever the latest version is, before
  // anything is restored or a warm root is used, this run must hold its own grant for every one of those repositories and
  // of the workspace's source, as adoption required of the run that adopted it; otherwise the preparation is refused and
  // every version is kept as it is. Then the provision command runs again, and only its success settles the record.
  // A base preparation (the board's preparation-only run: heartbeat/workspace-base-preparation.ts) clones its
  // repositories, and its version is only ever adopted by a run whose own grant covers every one of them. Before anything
  // is acquired, its own grant must cover every GitHub repository of the source (any spelling the clone credential
  // serves), decided from records alone; a GitHub-like address it cannot classify is refused. Its clones then take
  // credentials only from those checked grants: never a company secret, a server token or another App.
  let checkedGitAuth: GitRemoteAuthProvider | null = null;
  if (!initial.snapshotId) {
    const [preparing] = await input.db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.workspace.companyId), eq(heartbeatRuns.id, input.runId)));
    if (preparing?.context?.workspaceBasePreparation === true) {
      const refused = () => conflict("A project's base is prepared only with a GitHub identity of the preparing agent that covers "
        + "every one of its repositories (a GitHub App whose saved repositories name them).", { code: "remote_workspace_base_grant_required" });
      const urls = sourceRepositoryUrls(input.source ?? initial.source);
      if (urls.some(url => !isSupportedGitHubRemoteUrl(url) && /github/i.test(url))) throw refused();
      const gitHubUrls = urls.filter(url => isSupportedGitHubRemoteUrl(url));
      const checked = gitHubUrls.length
        ? await runOwnGitHubGrantsCover(input.db, { companyId: input.workspace.companyId, runId: input.runId, repoUrls: gitHubUrls }) : [];
      if (!checked) throw refused();
      checkedGitAuth = async remoteUrl => {
        if (!isSupportedGitHubRemoteUrl(remoteUrl)) return null;
        const entry = checked.find(candidate => candidate.repoUrl === remoteUrl);
        const acquired = entry ? await acquireRunOwnGitHubGrants(input.db, { companyId: input.workspace.companyId, runId: input.runId,
          checked: [entry] }) : null;
        if (!acquired?.[0]) throw refused();
        return acquired[0].grant;
      };
    }
  }
  // The same holds for every recovered copy this workspace holds of another workspace's files while that workspace's
  // adoption is unfinished (assertRunMayReceivePendingBase): the copy is restored, reused warm and published like any file.
  const pendingBase = input.workspace.metadata?.[REMOTE_WORKSPACE_BASE_PROVISION_PENDING_KEY];
  if (!adoptedBase) {
    await assertRunMayReceivePendingBase(input.db, { workspace: input.workspace, runId: input.runId, target,
      source: input.source ?? initial.source });
    if (initial.snapshotId && pendingBase !== undefined && pendingBase !== null) adoptedBase = true;
  }
  const hasRetainedRecoveredFiles = Array.isArray(input.workspace.metadata?.remoteWorkspaceRecoveredFiles)
    && input.workspace.metadata.remoteWorkspaceRecoveredFiles.length > 0;
  let retiredOperationIds: ReadonlySet<string> = new Set();
  if (sameAllocation) {
    const [cleanupResult, retiredResult] = await Promise.allSettled([
      measureRunPhase("workspace.remote.export_cleanup", () => cleanupSavedExports({ db: input.db, companyId: input.workspace.companyId,
        workspaceId: input.workspace.id, location: initial.location!, target,
        assertOwned: input.assertOwned ?? (async () => undefined) })),
      hasRetainedRecoveredFiles
        ? measureRunPhase("workspace.remote.recovery_attachments", () => retiredRecoveryAttachments(input.db, input.workspace, input.runId))
        : Promise.resolve<ReadonlySet<string>>(new Set()),
    ]);
    if (cleanupResult.status === "rejected") throw cleanupResult.reason;
    if (!cleanupResult.value) throw new Error("remote_workspace_export_cleanup_pending");
    if (retiredResult.status === "rejected") throw retiredResult.reason;
    retiredOperationIds = retiredResult.value;
  }
  if (!sameAllocation) {
    if (initial.snapshotId) {
      let step: RemoteWorkspaceRestoreStep = "snapshot_lookup";
      try {
        const retiredCheckPromise = migration === null && !initial.dirty
          ? measureRunPhase("workspace.remote.retired_check", () => isRetiredOwnAllocation(input.db, input.workspace, input.lease, remoteRoot, initial.epoch))
          : Promise.resolve(false);
        retiredCheckPromise.catch(() => undefined);
        const snapshot = await measureRunPhase("workspace.remote.snapshot_lookup", () => getWorkspaceSnapshot(input.db, { companyId: input.workspace.companyId, workspaceId: input.workspace.id, snapshotId: initial.snapshotId! }));
        if (!snapshot) throw new Error("remote_workspace_snapshot_missing");
        const scratch = await mkdtemp(path.join(os.tmpdir(), "pc-workspace-restore-"));
        try {
          const archivePath = path.join(scratch, "workspace.pcws");
          step = "snapshot_download";
          const downloadPromise = measureRunPhase("workspace.remote.snapshot_download", () => loadWorkspaceSnapshotArchive({ storage: input.storage ?? getStorageService(), reference: snapshot, targetPath: archivePath,
            timing: restoreTiming }));
          const [retiredResult, downloadResult] = await Promise.allSettled([retiredCheckPromise, downloadPromise]);
          if (retiredResult.status === "rejected") {
            step = "snapshot_lookup";
            throw retiredResult.reason;
          }
          if (downloadResult.status === "rejected") {
            step = "snapshot_download";
            throw downloadResult.reason;
          }
          const replaceRetiredRoot = retiredResult.value;
          step = "sandbox_restore";
          restoredExport = await measureRunPhase("workspace.snapshot.sandbox_restore", () => restoreRemoteWorkspaceDirectory({ target, remoteCwd: remoteRoot, archivePath, manifestDigest: snapshot.manifestDigest,
            restorationIdentity: preparationIdentity, restorationEpoch: initial.epoch, allowEmptyRoot: migration !== null,
            allocationFiles: migration ? workspaceAllocationFiles(input.lease, remoteRoot) : [],
            replaceRetiredRoot }));
        } finally { await rm(scratch, { recursive: true, force: true }); }
      } catch (error) {
        // Cancellation keeps its own handling, as do lookup refusals.
        if ((error instanceof Error && error.name === "AbortError") || (error instanceof HttpError && step === "snapshot_lookup")) throw error;
        // Storage reports a missing saved object as 404. Retrying cannot restore it.
        const objectMissing = error instanceof HttpError && step === "snapshot_download" && error.status === 404;
        if (objectMissing) throw new RemoteWorkspaceRestoreError(step, false, new Error("remote_workspace_snapshot_object_missing"));
        // A missing saved version cannot be fixed by retrying. Otherwise a retry
        // is offered only while this run still owns the same unchanged, clean
        // saved version; a failed restore never publishes over existing files.
        // A sandbox refusal that names its reason (an occupied folder, a changed
        // owner, a rejected archive) repeats on retry, so it goes to the board.
        // A full disk on a reused sandbox leaves reuse, so the retry gets a new sandbox.
        let retryable = false;
        const movedOffFullSandbox = step === "sandbox_restore" && isRemoteWorkspaceRestoreDiskFull(error)
          && await retireFullReusableSandbox(input.db, input.lease, input.runId);
        const refused = error instanceof Error && / (?:reason|archive)=[a-z_]+/.test(error.message) && !movedOffFullSandbox
          && !(step === "sandbox_restore" && /; remote_workspace_restore_failed: stage=restore_lock reason=restore_lock_busy$/.test(error.message));
        if (step !== "snapshot_lookup" && !refused) {
          const [latest] = await input.db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
            .where(and(eq(executionWorkspaces.companyId, input.workspace.companyId), eq(executionWorkspaces.id, input.workspace.id)));
          const current = readRemoteWorkspaceAuthority(latest?.metadata);
          retryable = Boolean(current && current.epoch === initial.epoch && current.writerRunId === input.runId
            && !current.dirty && current.snapshotId === initial.snapshotId);
        }
        throw new RemoteWorkspaceRestoreError(step, retryable, error);
      }
    } else {
      try {
        createdStandardFolder = await measureRunPhase("workspace.remote.directory_prepare", async () => prepareRemoteWorkspaceDirectory({ target, remoteCwd: remoteRoot, source: initial.source,
          preparationIdentity,
          reportCreated: initialWorkspaceSeedEnabled() && target.transport === "sandbox" && migration === null
            && initial.source.kind === "empty" && !initial.source.repositories?.length,
          resolveGitAuth: checkedGitAuth ?? await createRemoteWorkspaceGitAuth(input.db, input.workspace.companyId, input.runId) })) === true;
      } catch (error) {
        if (error instanceof RemoteWorkspaceOperationTimeoutError && error.operation === "prepare"
          && !initial.dirty && !initial.location) {
          const [latest] = await input.db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
            .where(and(eq(executionWorkspaces.companyId, input.workspace.companyId), eq(executionWorkspaces.id, input.workspace.id)));
          const current = readRemoteWorkspaceAuthority(latest?.metadata);
          if (current && current.epoch === initial.epoch && current.writerRunId === input.runId
            && !current.dirty && !current.location && !current.snapshotId) {
            throw new RemoteWorkspacePreparationTimeoutError(error);
          }
        }
        throw error;
      }
    }
  }
  const sourceRepositories = (input.source ?? initial.source).repositories ?? [];
  if (sourceRepositories.length) {
    await measureRunPhase("workspace.remote.repositories", async () => {
      const resolveGitAuth = checkedGitAuth ?? await createRemoteWorkspaceGitAuth(input.db, input.workspace.companyId, input.runId);
      for (const repository of sourceRepositories) {
        await input.assertOwned?.();
        // Only repositories already owned by the saved authority may rely on the
        // archive when their old local origin was intentionally omitted. New source
        // descriptors still follow normal acquisition and origin verification.
        await prepareRemoteRepository({ target, remoteCwd: remoteWorkspaceRepositoryPath(remoteRoot, repository),
          repoUrl: repository.repoUrl, ref: repository.ref, pinnedCommit: repository.pinnedCommit,
          savedArchive: isSavedWorkspaceRepository(input.workspace, initial, repository),
          resolveGitAuth });
      }
    });
  }
  const recoveredFiles: Array<{ operationId: string; sourceRunId: string; path: string; provenance: string; retired?: true }> = [];
  if (!sameAllocation) {
    await measureRunPhase("workspace.remote.recovery_attachments", async () => {
      const [retiredIds, [run]] = await Promise.all([
        retiredRecoveryAttachments(input.db, input.workspace, input.runId),
        input.db.select({ nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId,
          context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.companyId, input.workspace.companyId), eq(heartbeatRuns.id, input.runId))),
      ]);
      retiredOperationIds = retiredIds;
      const retainedSources = input.workspace.metadata?.remoteWorkspaceRecoverySourceRunIds;
      const recoverySourceRunIds = [...new Set([
        ...(Array.isArray(retainedSources) ? retainedSources.filter((id): id is string => typeof id === "string") : []),
        ...(typeof run?.context?.taskRetryRequestId === "string" || run?.context?.explicitUserContinuation
          ? [input.runId] : []),
      ])];
      const issueId = run?.nativeIssueId ?? run?.issueId ?? run?.context?.issueId;
      if (typeof issueId !== "string") throw new Error("remote_workspace_recovery_task_missing");
      if (recoverySourceRunIds.length) {
        const scratch = await mkdtemp(path.join(os.tmpdir(), "pc-workspace-recovery-import-"));
        try {
          const scope = { db: input.db, companyId: input.workspace.companyId, issueId, sourceRunIds: recoverySourceRunIds,
            cwd: scratch, storage: input.storage, retiredOperationIds };
          const [preservedHostResult, preservedRemoteResult] = await Promise.allSettled([
            attachPreservedWorkspaceSnapshots(scope),
            attachPreservedRemoteWorkspaceSnapshots({ ...scope, runId: input.runId, workspaceId: input.workspace.id,
              // A recovered copy of a workspace with an unfinished adoption carries the base's files: this run must hold
              // its own grant for the base's repositories before anything is copied.
              authorizeSourceWorkspace: async sourceWorkspaceId => {
                const [sourceWorkspace] = await input.db.select().from(executionWorkspaces).where(and(
                  eq(executionWorkspaces.companyId, input.workspace.companyId), eq(executionWorkspaces.id, sourceWorkspaceId)));
                const sourceAuthority = readRemoteWorkspaceAuthority(sourceWorkspace?.metadata);
                if (!sourceWorkspace || !sourceAuthority) throw new Error("remote_workspace_recovery_source_missing");
                await recordRecoverySourceWorkspace(input.db, input.workspace, sourceWorkspaceId);
                await assertRunMayReceivePendingBase(input.db, { workspace: sourceWorkspace, runId: input.runId, target,
                  source: sourceAuthority.source });
              } }),
          ]);
          if (preservedHostResult.status === "rejected") throw preservedHostResult.reason;
          if (preservedRemoteResult.status === "rejected") throw preservedRemoteResult.reason;
          const recovered = [...preservedHostResult.value, ...preservedRemoteResult.value];
          for (const item of recovered) {
            const relative = `.paperclip-recovered/${item.operationId}`;
            await input.assertOwned?.();
            const provenance = await readFile(path.join(item.path, "provenance.json"), "utf8");
            const exists = await hasRemoteRecoveryAttachment({ target, remoteCwd: remoteRoot, operationId: item.operationId,
              provenance });
            if (!exists) await syncRemoteWorkspaceRecoveryDirectory({ target,
              sourcePath: item.path, targetPath: path.posix.join(remoteRoot, relative) });
            recoveredFiles.push({ operationId: item.operationId, sourceRunId: item.sourceRunId, path: relative, provenance });
          }
        } finally { await removeTaskDirectoryTree(scratch); }
      }
    });
  }
  if (hasRetainedRecoveredFiles) {
    await measureRunPhase("workspace.remote.recovery_attachments", () => retainRemoteRecoveryAttachments({ db: input.db, workspace: input.workspace, runId: input.runId,
      remoteRoot, target, recoveredFiles, retiredOperationIds, assertOwned: input.assertOwned, storage: input.storage }));
  }
  await input.assertOwned?.();
  const prepared = await measureRunPhase("workspace.remote.commit", () => input.db.transaction(async tx => {
    await lockWorkspaceRunParents(tx, input.workspace.companyId, input.runId);
    const workspace = await currentWorkspace(tx, input.workspace.companyId, input.workspace.id);
    const current = readRemoteWorkspaceAuthority(workspace.metadata);
    if (!current || current.epoch !== initial.epoch || current.writerRunId !== input.runId) throw new Error("remote_workspace_authority_changed");
    // The same run can retry with a different allocation and stale preparation
    // input. Its controller lease alone cannot replace already-published dirty files.
    if (current.dirty && current.location && (current.location.environmentId !== input.lease.environmentId
      || current.location.providerLeaseId !== input.lease.providerLeaseId || current.location.leaseId !== input.lease.id
      || current.location.remoteCwd !== remoteRoot)) throw new Error("remote_workspace_authority_changed");
    const authority: RemoteWorkspaceAuthority = { ...current, dirty: true, location: { environmentId: input.lease.environmentId!,
      leaseId: input.lease.id, providerLeaseId: input.lease.providerLeaseId!, remoteCwd: remoteRoot } };
    // Files published here equal the saved version only when this preparation
    // started from a clean saved version and added nothing to it. Later writes
    // (provisioning, runner commands, saves) leave their own durable records.
    const unchangedBaseline: UnchangedBaseline | undefined = initial.snapshotId && !initial.dirty && migration === null
      && current.snapshotId === initial.snapshotId && recoveredFiles.length === 0
      && ((input.source ?? initial.source).repositories ?? []).every(repository => isSavedWorkspaceRepository(input.workspace, initial, repository))
      ? { schema: UNCHANGED_BASELINE_SCHEMA, epoch: authority.epoch, runId: input.runId, snapshotId: initial.snapshotId } : undefined;
    const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.id, input.lease.id),
      eq(environmentLeases.companyId, workspace.companyId))).for("update");
    if (!lease || lease.status !== "active" || lease.environmentId !== input.lease.environmentId
      || lease.providerLeaseId !== authority.location!.providerLeaseId || lease.heartbeatRunId !== input.runId
      || (lease.executionWorkspaceId && lease.executionWorkspaceId !== workspace.id)) throw new Error("remote_workspace_lease_changed");
    const [savedLease] = await tx.update(environmentLeases).set({ metadata: { ...lease.metadata, remoteCwd: remoteRoot, remoteWorkspaceId: workspace.id }, updatedAt: new Date() })
      .where(eq(environmentLeases.id, lease.id)).returning();
    const [savedWorkspace] = await tx.update(executionWorkspaces).set({ cwd: remoteRoot, providerRef: remoteRoot,
      metadata: { ...workspace.metadata, remoteWorkspace: authority, [UNCHANGED_BASELINE_KEY]: unchangedBaseline,
        // A live copy names the run it is shown to; the next preparation retires
        // it once that run has succeeded. Retired records stay so a sandbox
        // restored from an older save is cleaned up too.
        ...(recoveredFiles.length || workspace.metadata?.remoteWorkspaceRecoveredFiles !== undefined
          ? { remoteWorkspaceRecoveredFiles: recoveredFiles.map(item => item.retired ? item : { ...item, presentedToRunId: input.runId }) } : {}) },
      updatedAt: new Date() }).where(eq(executionWorkspaces.id, workspace.id)).returning();
    const runReference = reference(workspace.id, authority, "prepared");
    const issueId = await persistRunReference(tx, workspace.companyId, input.runId, runReference);
    if (restoredExport) {
      const [existing] = await tx.select().from(workspaceOperations).where(eq(workspaceOperations.id, restoredExport.operationId)).for("update");
      if (existing && (existing.companyId !== workspace.companyId || existing.executionWorkspaceId !== workspace.id
        || existing.heartbeatRunId !== input.runId || existing.phase !== "remote_workspace_restore")) throw new Error("remote_workspace_restore_receipt_changed");
      const metadata = { epoch: authority.epoch, snapshotId: initial.snapshotId,
        exportCleanup: { ...authority.location, stagingRoot: restoredExport.stagingRoot,
          state: restoredExport.cleanupPending ? "pending" : "cleaned" },
        restoreTiming: { schema: "paperclip.remote-workspace-restore-timing.v1", ...restoreTiming } };
      if (existing) await tx.update(workspaceOperations).set({ status: "succeeded", metadata, finishedAt: new Date(), updatedAt: new Date() })
        .where(eq(workspaceOperations.id, existing.id));
      else await tx.insert(workspaceOperations).values({ id: restoredExport.operationId, companyId: workspace.companyId,
        executionWorkspaceId: workspace.id, heartbeatRunId: input.runId, issueId,
        phase: "remote_workspace_restore", status: "succeeded", metadata, finishedAt: new Date() });
    }
    return { workspace: savedWorkspace!, lease: savedLease! as EnvironmentLease, remoteRoot, reference: runReference };
  }));
  target.remoteCwd = remoteRoot;
  // Counted only for a preparation that published an unchanged baseline (a
  // restore of a saved version), so the point exercises the saved-root handoff.
  const publishedBaseline = readUnchangedBaseline(prepared.workspace.metadata);
  if (publishedBaseline?.runId === input.runId && publishedBaseline.epoch === prepared.reference.epoch && !publishedBaseline.releasedAt) {
    crashPoint("remote_workspace.prepare.after_publish_before_provision");
  }
  if (restoredExport?.cleanupPending) await measureRunPhase("workspace.remote.export_cleanup", () => cleanupSavedExports({ db: input.db, companyId: input.workspace.companyId,
    workspaceId: input.workspace.id, location: readRemoteWorkspaceAuthority(prepared.workspace.metadata)!.location!, target,
    assertOwned: input.assertOwned ?? (async () => undefined) }));
  try {
    await measureRunPhase("workspace.remote.provision", () => provisionRemoteWorkspace({ db: input.db, companyId: input.workspace.companyId, workspaceId: input.workspace.id,
      runId: input.runId, epoch: initial.epoch, remoteCwd: remoteRoot, target, assertOwned: input.assertOwned,
      // An adopted base runs the provision command again: the saved archive leaves out what it installs (dependencies
      // beside package.json, Python environments), so its outputs are made here, as on any first preparation.
      commands: [!initial.snapshotId || adoptedBase ? input.provisionCommand : null, input.runtimeProvisionCommand] }));
    if (adoptedBase && initial.snapshotId) await settleBaseProvision(input.db, input.workspace.companyId, input.workspace.id,
      typeof pendingBase === "string" ? pendingBase : initial.snapshotId);
    if (!initial.snapshotId) {
      // Nothing has written to the folder since this call made it: no repository, import, recovered file or provision command.
      const effective = input.source ?? initial.source, metadata = prepared.workspace.metadata ?? {};
      const seed = createdStandardFolder && recoveredFiles.length === 0 && effective.kind === "empty" && !effective.repositories?.length
        && !input.provisionCommand?.trim() && !input.runtimeProvisionCommand?.trim()
        // Mode is no fence here: the one-writer authority is. Operator branches stay stock until measured.
        && prepared.workspace.status === "active" && prepared.workspace.mode !== "operator_branch"
        && metadata.remoteWorkspaceMigration === undefined && metadata.workspaceFilesUnavailable === undefined
        ? peekStandardInitialSeed() : null;
      await measureRunPhase("workspace.remote.initial_save", () => saveRemoteWorkspace({ ...input, workspace: prepared.workspace, lease: prepared.lease, target,
        assertOwned: input.assertOwned ?? (async () => undefined), boundary: "initial", initialSeed: seed ?? undefined }));
      const [workspace] = await input.db.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.id, input.workspace.id), eq(executionWorkspaces.companyId, input.workspace.companyId)));
      prepared.workspace = workspace!;
      prepared.reference = reference(workspace!.id, readRemoteWorkspaceAuthority(workspace!.metadata)!, "prepared");
    }
  } catch (error) {
    // A first save can fail before runtime selection. Its already-published
    // authority is still a file obligation, independent of native admission.
    await preserveRemoteWorkspacePreparationFailure(input.db, prepared.lease, { assertOwned: input.assertOwned })
      .catch(preservationError => logger.error({ err: preservationError, runId: input.runId }, "Remote workspace preparation recovery was deferred; source remains protected"));
    throw error;
  }
  return prepared;
}

/**
 * Ours: the workspace's own record of a base adopted by a preparation whose provision command has not yet succeeded
 * (its restore failed, say): the adopted version's id, on the workspace metadata the preparation already holds, so a
 * warm preparation reads nothing more. Set in the adoption's transaction, cleared once the provision command succeeds.
 */
export const REMOTE_WORKSPACE_BASE_PROVISION_PENDING_KEY = "remoteWorkspaceBaseProvisionPending";
/** Ours: the repositories of that unfinished adoption's base, recorded with it and settled with it. */
export const REMOTE_WORKSPACE_BASE_REPOSITORIES_KEY = "remoteWorkspaceBaseRepositories";
/** Ours: every workspace this one has taken recovered copies from, recorded before each copy; never removed. */
export const REMOTE_WORKSPACE_RECOVERY_SOURCE_WORKSPACES_KEY = "remoteWorkspaceRecoverySourceWorkspaces";

/** The adopted version's provision command succeeded in this preparation: later preparations restore it as saved. */
async function settleBaseProvision(db: Db, companyId: string, workspaceId: string, snapshotId: string) {
  await db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata} - ${REMOTE_WORKSPACE_BASE_PROVISION_PENDING_KEY}::text
    - ${REMOTE_WORKSPACE_BASE_REPOSITORIES_KEY}::text` })
    .where(and(eq(executionWorkspaces.id, workspaceId), eq(executionWorkspaces.companyId, companyId),
      sql`${executionWorkspaces.metadata} ->> ${REMOTE_WORKSPACE_BASE_PROVISION_PENDING_KEY}::text = ${snapshotId}`));
}

/**
 * Ours: whether a run may receive the checked-out trees of these repositories: its own grant for each, all resolved before
 * any is used (remote-workspace-base-grant.ts), and each repository host then lists the repository's refs with it from the
 * run's sandbox. No host is asked anything unless every repository is granted.
 */
async function runMayReceiveRepositories(db: Db, input: { companyId: string; runId: string;
  target: ReturnType<typeof requireRemoteWorkspaceTarget>; repoUrls: string[] }) {
  if (!input.repoUrls.length) return true;
  const grants = await resolveRunOwnGitHubGrants(db, { companyId: input.companyId, runId: input.runId, repoUrls: input.repoUrls });
  if (!grants) return false;
  for (const { repoUrl, grant } of grants) {
    if (!await verifyRemoteRepositoryAccess({ target: input.target, repoUrl, resolveGitAuth: async () => grant })) return false;
  }
  return true;
}

const sourceRepositoryUrls = (value: RemoteWorkspaceSource) => [...(value.kind === "git" ? [value.repoUrl] : []),
  ...(value.repositories ?? []).map(repository => repository.repoUrl)];

/**
 * The repositories an unfinished adoption would deliver, or null when they cannot be known: those recorded with the
 * adoption, those of the adopted base's source (its marker, read from the adopted version the record names, whatever
 * the workspace's latest version is), and the workspace's source's. Any unreadable part is null.
 */
async function pendingAdoptionRepositories(db: Db, workspace: Pick<Workspace, "id" | "companyId" | "metadata">, source: RemoteWorkspaceSource) {
  const pending = workspace.metadata?.[REMOTE_WORKSPACE_BASE_PROVISION_PENDING_KEY];
  const recorded = workspace.metadata?.[REMOTE_WORKSPACE_BASE_REPOSITORIES_KEY];
  if (typeof pending !== "string" || (recorded !== undefined && (!Array.isArray(recorded) || recorded.some(url => typeof url !== "string")))) return null;
  const [adopted] = await db.select({ metadata: executionWorkspaceSnapshots.metadata }).from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.companyId, workspace.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id),
    eq(executionWorkspaceSnapshots.id, pending)));
  const baseId = adopted?.metadata?.adoptedFrom;
  if (typeof baseId !== "string") return null;
  const [base] = await db.select({ metadata: executionWorkspaceSnapshots.metadata }).from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.companyId, workspace.companyId), eq(executionWorkspaceSnapshots.id, baseId)));
  const marked = remoteWorkspaceSourceSchema.safeParse((base?.metadata?.remoteWorkspaceBase as { source?: unknown } | undefined)?.source);
  if (!marked.success) return null;
  return [...new Set([...((recorded as string[] | undefined) ?? []), ...sourceRepositoryUrls(marked.data), ...sourceRepositoryUrls(source)])];
}

/**
 * The repositories whose trees a workspace may hold from an unfinished adoption, or null when they cannot be known:
 * - its own unfinished adoption's (above);
 * - every workspace its recovered copies came from: those its recovered-file records name (each copy's provenance) and
 *   those recorded before any copy was taken (REMOTE_WORKSPACE_RECOVERY_SOURCE_WORKSPACES_KEY, kept through every save,
 *   so a copy whose record is later dropped is still counted), each with its own copies' sources in turn.
 * A source workspace's obligation ends only when its own adoption is settled (its successful provision); a missing or
 * unreadable source is null.
 */
export async function unsettledBaseRepositories(db: Db, workspace: Pick<Workspace, "id" | "companyId" | "metadata" | "sourceIssueId">,
  source: RemoteWorkspaceSource, seen = new Set<string>()): Promise<string[] | null> {
  seen.add(workspace.id);
  const repositories = new Set<string>();
  const pending = workspace.metadata?.[REMOTE_WORKSPACE_BASE_PROVISION_PENDING_KEY];
  if (pending !== undefined && pending !== null) {
    const own = await pendingAdoptionRepositories(db, workspace, source);
    if (!own) return null;
    own.forEach(url => repositories.add(url));
  }
  const sources = new Set<string>();
  const recorded = workspace.metadata?.[REMOTE_WORKSPACE_RECOVERY_SOURCE_WORKSPACES_KEY];
  if (recorded !== undefined) {
    if (!Array.isArray(recorded) || recorded.some(id => typeof id !== "string")) return null;
    (recorded as string[]).forEach(id => sources.add(id));
  }
  const copies = workspace.metadata?.remoteWorkspaceRecoveredFiles;
  for (const item of Array.isArray(copies) ? copies : []) {
    const provenance = (item as { provenance?: unknown } | null)?.provenance;
    if (typeof provenance !== "string") continue;
    let parsed: unknown;
    try { parsed = JSON.parse(provenance); } catch { return null; }
    // Only a copy of another remote workspace's save names one (a host workspace's copy has no adoption).
    const copied = parsed as { schema?: unknown; workspaceId?: unknown } | null;
    if (copied?.schema !== "paperclip.remote-workspace-recovery-attachment.v1") continue;
    if (typeof copied.workspaceId !== "string") return null;
    sources.add(copied.workspaceId);
  }
  for (const id of sources) {
    if (seen.has(id)) continue;
    const [from] = await db.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, workspace.companyId),
      eq(executionWorkspaces.id, id)));
    const authority = readRemoteWorkspaceAuthority(from?.metadata);
    if (!from || !authority) return null;
    const inherited = await unsettledBaseRepositories(db, from, authority.source, seen);
    if (!inherited) return null;
    inherited.forEach(url => repositories.add(url));
  }
  return [...repositories];
}

/**
 * The workspaces this one's recovered work may have come from, by the durable receipts kept outside its metadata: the runs
 * that wrote it (each run's own reference) and the source runs its creation named, with every predecessor their recovery
 * follows (a Retry's, a continuation's), each naming the workspace it saved in.
 */
async function recoverySourceWorkspacesFromReceipts(db: Db, workspace: Pick<Workspace, "id" | "companyId" | "metadata" | "sourceIssueId">) {
  const sources = new Set<string>();
  const sourceRuns = workspace.metadata?.remoteWorkspaceRecoverySourceRunIds;
  const named = Array.isArray(sourceRuns) ? sourceRuns.filter((id): id is string => typeof id === "string") : [];
  if (typeof workspace.sourceIssueId !== "string") return sources;
  const writers = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, workspace.companyId),
    sql`coalesce(${heartbeatRuns.nativeIssueId}::text, ${heartbeatRuns.issueId}::text, ${heartbeatRuns.contextSnapshot}->>'issueId') = ${workspace.sourceIssueId}`,
    sql`${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,workspaceId}' = ${workspace.id}`));
  const runIds = [...new Set([...named, ...writers.map(run => run.id)])];
  const ancestry: Array<{ id: string }> = runIds.length ? await recoveryRunAncestry({ db, companyId: workspace.companyId,
    issueId: workspace.sourceIssueId, sourceRunIds: runIds }) : [];
  const runs = ancestry.length ? await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, workspace.companyId), inArray(heartbeatRuns.id, ancestry.map(row => row.id)))) : [];
  for (const run of runs) {
    const reference = remoteWorkspaceRunReferenceSchema.safeParse(run.profile?.remoteWorkspace);
    if (reference.success && reference.data.workspaceId !== workspace.id) sources.add(reference.data.workspaceId);
  }
  return sources;
}

/**
 * Before a writer's work is saved (and the writer released), the workspace's recorded copy sources are completed from
 * the durable receipts, so a record dropped or never written is rebuilt before any later run is prepared from this save.
 * Preparation then reads only the workspace's own record.
 */
async function rebuildRecoverySourceWorkspaces(db: Db, workspace: Pick<Workspace, "id" | "companyId" | "metadata" | "sourceIssueId">) {
  const recorded = workspace.metadata?.[REMOTE_WORKSPACE_RECOVERY_SOURCE_WORKSPACES_KEY];
  const known = new Set(Array.isArray(recorded) ? recorded.filter((id): id is string => typeof id === "string") : []);
  for (const id of await recoverySourceWorkspacesFromReceipts(db, workspace)) {
    if (!known.has(id)) await recordRecoverySourceWorkspace(db, workspace, id);
  }
}

/**
 * Refuses (409, remote_workspace_base_grant_required) unless this run may receive the repositories of every unfinished
 * adoption a workspace's files may hold (its own, and its recovered copies'): before they are restored, reused warm, or
 * copied into another workspace as recovered files. A workspace with none passes.
 */
export async function assertRunMayReceivePendingBase(db: Db, input: { workspace: Pick<Workspace, "id" | "companyId" | "metadata" | "sourceIssueId">;
  runId: string; target: ReturnType<typeof requireRemoteWorkspaceTarget>; source: RemoteWorkspaceSource }) {
  const repoUrls = await unsettledBaseRepositories(db, input.workspace, input.source);
  if (repoUrls && !repoUrls.length) return;
  if (!repoUrls || !await runMayReceiveRepositories(db, { companyId: input.workspace.companyId, runId: input.runId,
    target: input.target, repoUrls })) {
    throw conflict("This workspace starts from a project's base that this run has no access of its own to. Connect a GitHub "
      + "identity that covers the base's repositories, or set the task's Workspace to \"New isolated workspace\".",
    { code: "remote_workspace_base_grant_required" });
  }
}

/**
 * Records, before any of its files are copied, that a workspace takes recovered copies from another: kept through every
 * later save, so the copied tree's obligations stay with it (unsettledBaseRepositories) whatever becomes of its record.
 */
async function recordRecoverySourceWorkspace(db: Db, workspace: Pick<Workspace, "id" | "companyId">, sourceWorkspaceId: string) {
  await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(coalesce(${executionWorkspaces.metadata}, '{}'::jsonb),
      ${`{${REMOTE_WORKSPACE_RECOVERY_SOURCE_WORKSPACES_KEY}}`}::text[],
      (select coalesce(jsonb_agg(distinct value), '[]'::jsonb) from jsonb_array_elements(
        coalesce(${executionWorkspaces.metadata} -> ${REMOTE_WORKSPACE_RECOVERY_SOURCE_WORKSPACES_KEY}::text, '[]'::jsonb)
        || jsonb_build_array(${sourceWorkspaceId}::text))))` })
    .where(and(eq(executionWorkspaces.id, workspace.id), eq(executionWorkspaces.companyId, workspace.companyId)));
}

/**
 * Ours: adopt the project workspace's base as this workspace's first saved version, in the authority transaction, or
 * return null. A committed generation-1 record of this workspace names the base's object and key, sealed under the base's
 * identity (sealedAs); nothing is captured or copied. Only the marked base of THIS workspace's project workspace source
 * can be named, so a record never opens another workspace's object.
 */
async function adoptRemoteWorkspaceBase(input: { db: Db; workspace: Workspace; runId: string; epoch: number;
  source: RemoteWorkspaceSource; provisionCommand?: string | null; environmentId: string | null;
  target: ReturnType<typeof requireRemoteWorkspaceTarget> }): Promise<string | null> {
  const { companyId, projectWorkspaceId } = input.workspace;
  // Switched off, nothing is read or asked of any repository host.
  if (!projectWorkspaceId || !remoteWorkspaceBaseAdoptionEnabled()) return null;
  const [owner] = await input.db.select({ metadata: projectWorkspaces.metadata }).from(projectWorkspaces)
    .where(and(eq(projectWorkspaces.id, projectWorkspaceId), eq(projectWorkspaces.companyId, companyId)));
  const baseSnapshotId = owner?.metadata?.[REMOTE_WORKSPACE_BASE_KEY];
  if (typeof baseSnapshotId !== "string") return null;
  const [run] = await input.db.select({ context: heartbeatRuns.contextSnapshot, agentId: heartbeatRuns.agentId,
    responsibleUserId: heartbeatRuns.responsibleUserId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, input.runId)));
  if (!run) return null;
  const retained = input.workspace.metadata?.remoteWorkspaceRecoverySourceRunIds;
  // A run that brings recovered files is prepared as before: those files are written after the restore.
  if ((Array.isArray(retained) && retained.length > 0) || typeof run?.context?.taskRetryRequestId === "string"
    || run?.context?.explicitUserContinuation) return null;
  // A base preparation never starts from a base: a refresh must acquire its repositories' current heads, and its first
  // version must be its own capture to be named (heartbeat/workspace-base-preparation.ts, whose mark this is).
  if (run.context?.workspaceBasePreparation === true) return null;
  // The base's files include its repositories' checked-out trees, which may be private. Adoption hands them only to a run
  // whose OWN available grant (remote-workspace-base-grant.ts) the repository host authorizes now, for every repository of
  // the source: the host lists each repository's refs with that grant, from this sandbox. A run with no available grant of
  // its own (an unavailable or absent managed identity, a company secret, a server token, no credential) never adopts and
  // nothing is asked of the host; preparation takes its ordinary path. Outside the transaction.
  const repositoryUrls = [...(input.source.kind === "git" ? [input.source.repoUrl] : []),
    ...(input.source.repositories ?? []).map(repository => repository.repoUrl)];
  if (!await runMayReceiveRepositories(input.db, { companyId, runId: input.runId, target: input.target, repoUrls: repositoryUrls })) return null;
  return input.db.transaction(async tx => {
    const issueId = await lockWorkspaceRunParents(tx, companyId, input.runId);
    const workspace = await currentWorkspace(tx, companyId, input.workspace.id);
    const current = readRemoteWorkspaceAuthority(workspace.metadata);
    if (!current || current.epoch !== input.epoch || current.writerRunId !== input.runId || current.snapshotId !== null
      || current.dirty || current.location || workspace.projectWorkspaceId !== projectWorkspaceId) return null;
    const base = await adoptableRemoteWorkspaceBase(tx as unknown as Db, { companyId, projectWorkspaceId, baseSnapshotId,
      source: input.source, provisionCommand: input.provisionCommand, environmentId: input.environmentId });
    if (!base) return null;
    // The base's files are the base workspace's: this run must be allowed to read that workspace's record and its source
    // task, as a recovered copy from another workspace requires (remote-workspace-recovery-attachments.ts).
    const readable = await assertExecutionWorkspaceRecordAccess(tx, { type: "agent", source: "agent_jwt", companyId,
      agentId: run.agentId, runId: input.runId, onBehalfOfUserId: run.responsibleUserId === "local-board" ? null : run.responsibleUserId },
    companyId, base.executionWorkspaceId).then(() => true, () => false);
    if (!readable) return null;
    // The first version only: no record or save operation of this workspace may exist yet.
    const [earlier] = await tx.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots).where(and(
      eq(executionWorkspaceSnapshots.companyId, companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id))).limit(1);
    const [saving] = await tx.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
      eq(workspaceOperations.companyId, companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id),
      eq(workspaceOperations.phase, "remote_workspace_snapshot"))).limit(1);
    if (earlier || saving) return null;
    const at = new Date();
    const [operation] = await tx.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspace.id,
      heartbeatRunId: input.runId, issueId, phase: "remote_workspace_base_adoption", status: "succeeded", finishedAt: at,
      metadata: { epoch: current.epoch, generation: 1, baseSnapshotId: base.id } }).returning();
    const [adopted] = await tx.insert(executionWorkspaceSnapshots).values({ companyId, executionWorkspaceId: workspace.id,
      sourceOperationId: operation!.id, sourceRunId: input.runId, parentSnapshotId: null, generation: 1, epoch: current.epoch,
      status: "committed", format: base.format, objectKey: base.objectKey, sha256: base.sha256, byteSize: base.byteSize,
      key: base.key, manifestDigest: base.manifestDigest, deleteAfter: null,
      metadata: { adoptedFrom: base.id, sealedAs: { workspaceId: base.executionWorkspaceId, id: base.id, generation: base.generation } },
    }).returning();
    await tx.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, remoteWorkspace: { ...current, snapshotId: adopted!.id },
      [REMOTE_WORKSPACE_BASE_PROVISION_PENDING_KEY]: adopted!.id, [REMOTE_WORKSPACE_BASE_REPOSITORIES_KEY]: repositoryUrls },
      updatedAt: at }).where(eq(executionWorkspaces.id, workspace.id));
    await tx.update(workspaceOperations).set({ metadata: { ...operation!.metadata, snapshotId: adopted!.id } })
      .where(eq(workspaceOperations.id, operation!.id));
    await notifyRemoteWorkspaceSnapshots(tx, `workspace:${workspace.id}`);
    await persistActivity(tx as unknown as Db, { companyId, actorType: "system", actorId: "remote-workspaces",
      action: "workspace.snapshot_adopted_base", entityType: "execution_workspace", entityId: workspace.id, runId: input.runId,
      details: { snapshotId: adopted!.id, baseSnapshotId: base.id, epoch: current.epoch } });
    return adopted!.id;
  });
}

/** The workspace lock fences new invocations while completed final authority
 * retires only attempts whose every registered invocation has settled. */
async function retireQuiescedSaves(tx: Transaction, workspace: Workspace, runId: string, epoch: number,
  location: NonNullable<RemoteWorkspaceAuthority["location"]>) {
  const authority = readRemoteWorkspaceAuthority(workspace.metadata);
  if (!authority || authority.epoch !== epoch || authority.dirty || authority.writerRunId !== null
    || !authority.snapshotId || !sameExportLocation(authority.location, location)) return;
  const [final] = await tx.select({ id: executionWorkspaceSnapshots.id, generation: executionWorkspaceSnapshots.generation,
    operationId: workspaceOperations.id, metadata: workspaceOperations.metadata }).from(executionWorkspaceSnapshots)
    .innerJoin(workspaceOperations, and(or(eq(workspaceOperations.id, executionWorkspaceSnapshots.sourceOperationId),
      sql`${workspaceOperations.metadata}->>'reusedSnapshotId' = ${executionWorkspaceSnapshots.id}::text`),
      eq(workspaceOperations.companyId, workspace.companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id),
      eq(workspaceOperations.heartbeatRunId, runId), eq(workspaceOperations.phase, "remote_workspace_snapshot"),
      eq(workspaceOperations.status, "succeeded"), sql`${workspaceOperations.metadata}->>'boundary' = 'final'`,
      sql`${workspaceOperations.metadata}->>'epoch' = ${String(epoch)}`))
    .where(and(eq(executionWorkspaceSnapshots.companyId, workspace.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id),
      eq(executionWorkspaceSnapshots.id, authority.snapshotId),
      or(and(eq(executionWorkspaceSnapshots.sourceRunId, runId), eq(executionWorkspaceSnapshots.epoch, epoch)),
        sql`${workspaceOperations.metadata}->>'reusedSnapshotId' = ${executionWorkspaceSnapshots.id}::text`),
      eq(executionWorkspaceSnapshots.status, "committed"))).limit(1);
  if (!final || final.metadata?.snapshotId !== final.id || !sameExportLocation(final.metadata?.exportCleanup, location)) return;
  const finalGeneration = final.metadata?.reusedSnapshotId === final.id ? Number(final.metadata.generation) : final.generation;
  if (!Number.isSafeInteger(finalGeneration) || finalGeneration < final.generation) return;
  const candidates = await tx.select().from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, workspace.companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id),
    eq(workspaceOperations.heartbeatRunId, runId), eq(workspaceOperations.phase, "remote_workspace_snapshot"),
    // A save that already ended as failed is retired the same way, so its
    // export staging is still cleaned once the final save commits.
    inArray(workspaceOperations.status, ["running", "pending", "failed"]), sql`${workspaceOperations.metadata}->>'epoch' = ${String(epoch)}`)).for("update");
  for (const candidate of candidates) {
    if (candidate.status === "failed" && (object(candidate.metadata?.retiredSave).schema === RETIRED_SAVE_SCHEMA
      || !candidate.metadata?.lastFailure)) continue;
    const work = readSaveWork(candidate.metadata), generation = Number(candidate.metadata?.generation);
    if (!work || work.unknown || work.activeIds.length || !work.quiescedAt || candidate.metadata?.boundary === "final"
      || !Number.isSafeInteger(generation) || generation >= finalGeneration
      || !sameExportLocation(candidate.metadata?.exportCleanup, location)) continue;
    const [snapshot] = await tx.select({ status: executionWorkspaceSnapshots.status, generation: executionWorkspaceSnapshots.generation,
      epoch: executionWorkspaceSnapshots.epoch, runId: executionWorkspaceSnapshots.sourceRunId }).from(executionWorkspaceSnapshots).where(and(
      eq(executionWorkspaceSnapshots.companyId, workspace.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id),
      eq(executionWorkspaceSnapshots.sourceOperationId, candidate.id))).for("update");
    if (snapshot && (!["pending", "uploaded"].includes(snapshot.status) || snapshot.generation !== generation
      || snapshot.epoch !== epoch || snapshot.runId !== runId)) continue;
    const at = new Date();
    await notifyRemoteWorkspaceSnapshots(tx, `workspace:${workspace.id}`);
    await tx.update(workspaceOperations).set({ status: "failed", finishedAt: at, updatedAt: at,
      metadata: { ...candidate.metadata, retiredSave: { schema: RETIRED_SAVE_SCHEMA, snapshotId: final.id,
        operationId: final.operationId, retiredAt: at.toISOString() } } }).where(eq(workspaceOperations.id, candidate.id));
  }
}

/**
 * The redacted reason a save invocation failed: a server-built remote cause, an
 * internal snake_case code, or a fixed fallback. Provider text is never kept.
 */
export function remoteWorkspaceSaveFailure(error: unknown): { code: string; cause?: string } {
  const cause = remoteWorkspaceFailureCause(error);
  const message = error instanceof Error ? error.message.trim() : "";
  const code = cause ? cause.split(":")[0]! : /^[a-z][a-z0-9_]{2,80}$/.test(message) ? message : "remote_workspace_save_failed";
  return cause ? { code, cause } : { code };
}

function saveTimingRecord(timing: RemoteWorkspaceSaveTiming & { startedAt: number }, outcome: "succeeded" | "failed", at: Date) {
  const { startedAt, ...phases } = timing;
  return { schema: SAVE_TIMING_SCHEMA, outcome, totalMs: Math.max(0, Math.round(performance.now() - startedAt)),
    ...phases, at: at.toISOString() };
}

async function settleSaveInvocation(input: { db: Db; workspace: Workspace; runId: string; epoch: number;
  location: NonNullable<RemoteWorkspaceAuthority["location"]>; operationId: string; invocationId: string;
  failure?: { code: string; cause?: string }; timing?: RemoteWorkspaceSaveTiming & { startedAt: number } }) {
  return input.db.transaction(async tx => {
    const workspace = await currentWorkspace(tx, input.workspace.companyId, input.workspace.id);
    const [operation] = await tx.select().from(workspaceOperations).where(and(eq(workspaceOperations.id, input.operationId),
      eq(workspaceOperations.companyId, workspace.companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id),
      eq(workspaceOperations.heartbeatRunId, input.runId), sql`${workspaceOperations.metadata}->>'epoch' = ${String(input.epoch)}`)).for("update");
    const work = readSaveWork(operation?.metadata);
    if (!operation || !work || !work.activeIds.includes(input.invocationId)) return false;
    const activeIds = work.activeIds.filter(id => id !== input.invocationId);
    const owners = Object.fromEntries(Object.entries(work.owners ?? {}).filter(([id]) => id !== input.invocationId));
    if (!activeIds.length && !work.unknown) await notifyRemoteWorkspaceSnapshots(tx, `workspace:${workspace.id}`);
    const now = new Date();
    // The last settled invocation of a failed save ends the operation. A later
    // retry of the same boundary reopens it; a success still records "succeeded".
    const failure = input.failure;
    const failed = Boolean(failure) && operation.status === "running" && !activeIds.length && !work.unknown;
    await tx.update(workspaceOperations).set({ metadata: { ...operation.metadata,
      saveWork: { ...work, activeIds, owners, quiescedAt: activeIds.length ? null : now.toISOString() },
      ...(input.timing ? { saveTiming: saveTimingRecord(input.timing, input.failure ? "failed" : "succeeded", now) } : {}),
      ...(failed && failure ? { lastFailure: { ...failure, at: now.toISOString() } } : {}) },
      ...(failed && failure ? { status: "failed", exitCode: 1, finishedAt: now,
        stderrExcerpt: `${[failure.code, failure.cause].filter(Boolean).join("\n")}\n` } : {}),
      updatedAt: now })
      .where(eq(workspaceOperations.id, operation.id));
    await retireQuiescedSaves(tx, workspace, input.runId, input.epoch, input.location);
    return true;
  });
}

/**
 * The final save this run already committed, so a finalizer that resumes after its controller stopped
 * between that commit and the finalize receipt can record it without the sandbox, which cleanup may
 * since have destroyed. The run's saved reference is written in the transaction that commits that
 * save, so with its snapshot it records that this run saved; that cannot change back. It says nothing
 * about who writes the workspace now.
 */
export async function committedRemoteWorkspaceFinalSave(db: Db, input: { companyId: string; workspaceId: string; runId: string }) {
  const [row] = await db.select({ reference: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'`,
    snapshot: executionWorkspaceSnapshots }).from(heartbeatRuns)
    .innerJoin(executionWorkspaceSnapshots, and(eq(executionWorkspaceSnapshots.companyId, heartbeatRuns.companyId),
      eq(executionWorkspaceSnapshots.executionWorkspaceId, input.workspaceId),
      sql`${executionWorkspaceSnapshots.id}::text = ${heartbeatRuns.runnerProfileJson}#>>'{remoteWorkspace,snapshotId}'`))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
  const reference = remoteWorkspaceRunReferenceSchema.safeParse(row?.reference);
  if (!row || !reference.success || reference.data.state !== "saved" || reference.data.workspaceId !== input.workspaceId
    || !["committed", "superseded"].includes(row.snapshot.status) || !row.snapshot.sha256) return null;
  return { snapshotId: row.snapshot.id, generation: row.snapshot.generation, sha256: row.snapshot.sha256,
    savedAt: row.snapshot.updatedAt.toISOString() };
}

export async function saveRemoteWorkspace(input: {
  db: Db; workspace: Workspace; runId: string; lease: EnvironmentLease; target: AdapterExecutionTarget | null;
  assertOwned: () => Promise<void>; storage?: StorageService; boundary?: string;
  repositories?: NonNullable<RemoteWorkspaceSource["repositories"]>;
  /** Offered only by preparation for a folder it just made; elected only when this call creates generation 1. */
  initialSeed?: InitialWorkspaceSeed;
}) {
  const saveStarted = performance.now();
  const target = requireRemoteWorkspaceTarget(input.target), boundary = input.boundary ?? "final";
  // A save after the workspace's first: its writer may have taken recovered copies; their sources are kept with it.
  if (boundary !== "initial") await rebuildRecoverySourceWorkspaces(input.db, input.workspace);
  const expected = readRemoteWorkspaceAuthority(input.workspace.metadata);
  if (!expected?.location || expected.location.providerLeaseId !== input.lease.providerLeaseId || expected.location.leaseId !== input.lease.id) throw new Error("remote_workspace_save_binding_mismatch");
  await input.assertOwned();
  const invocationId = randomUUID();
  const owner = { [invocationId]: currentControllerProcessStamp() };
  liveSaveInvocationIds.add(invocationId);
  const reserved = await input.db.transaction(async tx => {
    const issueId = await lockWorkspaceRunParents(tx, input.workspace.companyId, input.runId);
    const workspace = await currentWorkspace(tx, input.workspace.companyId, input.workspace.id);
    const current = readRemoteWorkspaceAuthority(workspace.metadata);
    if (!current || current.epoch !== expected.epoch || (current.writerRunId !== input.runId && current.dirty)) throw new Error("remote_workspace_authority_changed");
    // A writer that ended without changing its files keeps its saved version.
    // No capture runs; a repeated call returns the same version.
    if (boundary === "final") {
      const baseline = readUnchangedBaseline(workspace.metadata);
      const replayed = baseline?.releasedAt && baseline.runId === input.runId && baseline.epoch === current.epoch
        && baseline.snapshotId === current.snapshotId && !current.dirty && current.writerRunId === null;
      const released = replayed ? { authority: current } : current.writerRunId === input.runId
        ? await releaseUnchangedRemoteWorkspaceWriter(tx, { workspace, authority: current, callerOwnsWriter: true, allowWithRequiredWorkspaceRecovery: true }) : null;
      if (released?.authority.snapshotId) {
        const [snapshot] = await tx.select().from(executionWorkspaceSnapshots).where(and(
          eq(executionWorkspaceSnapshots.companyId, workspace.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id),
          eq(executionWorkspaceSnapshots.id, released.authority.snapshotId)));
        if (!snapshot?.sha256) throw new Error("remote_workspace_snapshot_missing");
        return { kind: "unchanged" as const, saved: { snapshotId: snapshot.id, generation: snapshot.generation, sha256: snapshot.sha256,
          savedAt: snapshot.updatedAt.toISOString(), unchanged: true as const } };
      }
    }
    const [previous] = await tx.select().from(workspaceOperations).where(and(eq(workspaceOperations.companyId, workspace.companyId),
      eq(workspaceOperations.executionWorkspaceId, workspace.id), eq(workspaceOperations.heartbeatRunId, input.runId),
      eq(workspaceOperations.phase, "remote_workspace_snapshot"), sql`${workspaceOperations.metadata}->>'boundary' = ${boundary}`,
      sql`${workspaceOperations.metadata}->>'epoch' = ${String(current.epoch)}`)).limit(1).for("update");
    if (previous) {
      if (previous.issueId !== issueId) throw new Error("remote_workspace_run_binding_changed");
      if (object(previous.metadata?.retiredSave).schema === RETIRED_SAVE_SCHEMA) throw new Error("remote_workspace_snapshot_retired");
      const work = readSaveWork(previous.metadata);
      // A retry of a failed save reopens that boundary's operation.
      const reopened = previous.status === "failed" ? { status: "running", finishedAt: null, exitCode: null } : {};
      const [registered] = await tx.update(workspaceOperations).set({ ...reopened, metadata: { ...previous.metadata,
        saveWork: { schema: SAVE_WORK_SCHEMA, activeIds: [...(work?.activeIds ?? []), invocationId],
          unknown: work?.unknown ?? true, quiescedAt: null, owners: { ...(work?.owners ?? {}), ...owner } } }, updatedAt: new Date() })
        .where(eq(workspaceOperations.id, previous.id)).returning();
      return { kind: "registered" as const, operation: registered! };
    }
    // The workspace lock serializes generation reservations. Failed/deleted
    // snapshots still own their generation, and an operation can be committed
    // before beginWorkspaceSnapshot creates its ledger row. Count both journals
    // across epochs while retaining the last committed snapshot as the parent.
    const [reservation] = await tx.execute(sql`select greatest(
      coalesce((select max(${executionWorkspaceSnapshots.generation}) from ${executionWorkspaceSnapshots}
        where ${executionWorkspaceSnapshots.companyId} = ${workspace.companyId}
          and ${executionWorkspaceSnapshots.executionWorkspaceId} = ${workspace.id}), 0),
      coalesce((select max(case when ${workspaceOperations.metadata}->>'generation' ~ '^[0-9]+$'
        then (${workspaceOperations.metadata}->>'generation')::numeric else 0 end) from ${workspaceOperations}
        where ${workspaceOperations.companyId} = ${workspace.companyId}
          and ${workspaceOperations.executionWorkspaceId} = ${workspace.id}
          and ${workspaceOperations.phase} = 'remote_workspace_snapshot'), 0)
    ) as generation`);
    const generation = Number(reservation?.generation) + 1;
    if (!Number.isSafeInteger(generation) || generation < 1) throw new Error("remote_workspace_snapshot_generation_invalid");
    // The seed becomes this operation's content only here, once: every later invocation of the
    // operation (a join, or a replacement controller) reads it from the row, never from the sandbox.
    const elect = Boolean(input.initialSeed) && boundary === "initial" && generation === 1 && current.snapshotId === null
      && current.writerRunId === input.runId && current.source.kind === "empty" && !current.source.repositories?.length
      && sameExportLocation(current.location, expected.location!);
    const [created] = await tx.insert(workspaceOperations).values({ companyId: workspace.companyId, executionWorkspaceId: workspace.id,
      heartbeatRunId: input.runId, issueId, phase: "remote_workspace_snapshot", status: "running",
      // Ours: the source the saved files were prepared from, as the save found it: a base is only ever marked with it.
      metadata: { boundary, epoch: current.epoch, parentSnapshotId: current.snapshotId, generation, source: current.source,
        saveWork: { schema: SAVE_WORK_SCHEMA, activeIds: [invocationId], unknown: false, quiescedAt: null, owners: owner },
        // An elected seed makes no export on the sandbox, so there is nothing to clean.
        exportCleanup: { ...current.location, state: elect ? "cleaned" : "pending" },
        ...(elect ? { initialSeed: input.initialSeed } : {}) },
    }).returning();
    return { kind: "registered" as const, operation: created! };
  }).catch(error => { liveSaveInvocationIds.delete(invocationId); throw error; });
  if (reserved.kind === "unchanged") { liveSaveInvocationIds.delete(invocationId); return reserved.saved; }
  const { operation } = reserved;
  let captured: Awaited<ReturnType<typeof captureRemoteWorkspaceArchive>> | null = null;
  let publicationScratch: string | undefined;
  let failure: { code: string; cause?: string } | undefined;
  const timing: RemoteWorkspaceSaveTiming & { startedAt: number } = { startedAt: saveStarted };
  // A replay of an already-committed save measures no phase; it keeps the
  // original save's timing instead of overwriting it with an empty record.
  let replayedCommittedSave = false;
  try {
    const snapshot = await beginWorkspaceSnapshot(input.db, { companyId: input.workspace.companyId, workspaceId: input.workspace.id,
      operationId: operation.id, runId: input.runId, parentSnapshotId: operation.metadata?.parentSnapshotId as string | null,
      generation: operation.metadata?.generation as number, epoch: expected.epoch });
    if (operation.status === "succeeded" && ["committed", "superseded"].includes(snapshot.status)) {
      replayedCommittedSave = true;
      return { snapshotId: snapshot.id, generation: snapshot.generation, sha256: snapshot.sha256!, savedAt: snapshot.updatedAt.toISOString() };
    }
    if (snapshot.status === "deleted" && snapshot.parentSnapshotId) {
      const [completed] = await input.db.select().from(workspaceOperations).where(and(
        eq(workspaceOperations.id, operation.id), eq(workspaceOperations.companyId, snapshot.companyId),
        eq(workspaceOperations.executionWorkspaceId, snapshot.executionWorkspaceId),
        eq(workspaceOperations.heartbeatRunId, input.runId), eq(workspaceOperations.phase, "remote_workspace_snapshot"),
        eq(workspaceOperations.status, "succeeded"),
        sql`${workspaceOperations.metadata}->>'boundary' = ${boundary}`,
        sql`${workspaceOperations.metadata}->>'epoch' = ${String(expected.epoch)}`,
        sql`${workspaceOperations.metadata}->>'reusedSnapshotId' = ${snapshot.parentSnapshotId}`));
      if (completed?.finishedAt) {
        const saved = await getWorkspaceSnapshot(input.db, { companyId: snapshot.companyId,
          workspaceId: snapshot.executionWorkspaceId, snapshotId: snapshot.parentSnapshotId });
        if (!saved || completed.metadata?.snapshotId !== saved.id || completed.metadata?.sha256 !== saved.sha256)
          throw new Error("remote_workspace_snapshot_missing");
        replayedCommittedSave = true;
        return { snapshotId: saved.id, generation: saved.generation, sha256: saved.sha256,
          savedAt: completed.finishedAt.toISOString(), unchanged: true as const };
      }
    }
    const existingUpload = snapshot.status === "uploaded" ? await getWorkspaceSnapshot(input.db, { companyId: input.workspace.companyId,
      workspaceId: input.workspace.id, snapshotId: snapshot.id }) : null;
    if (existingUpload) timing.reusedUpload = true;
    const seed = operation.metadata?.initialSeed === undefined ? null : readInitialWorkspaceSeed(operation.metadata.initialSeed);
    if (seed) { timing.initialSeed = true; timing.byteSize = seed.byteSize; timing.entries = seed.entries; }
    const storage = input.storage ?? getStorageService();
    const storageTiming = timing.storage ??= newWorkspaceSnapshotStorageTiming();
    // An archive identical to the committed parent is not saved again. Decide that from the
    // sandbox's capture receipt, before the archive is downloaded; the same check runs either way.
    // The decision belongs to the receipt it was made for: a capture that returns a different archive is checked again.
    let unchanged: Awaited<ReturnType<typeof findUnchangedWorkspaceSnapshot>> = null, unchangedFor: string | null = null;
    const findUnchanged = async (receipt: { manifestDigest: string; sha256: string; byteSize: number }) => {
      unchangedFor = `${receipt.manifestDigest}:${receipt.sha256}:${receipt.byteSize}`;
      return unchanged = await findUnchangedWorkspaceSnapshot({ db: input.db, storage, snapshot, manifestDigest: receipt.manifestDigest,
        archiveSha256: receipt.sha256, archiveBytes: receipt.byteSize, timing: storageTiming });
    };
    const reusable = readSaveWork(operation.metadata)?.unknown === false;
    captured = existingUpload ? null : seed ? await materializeInitialWorkspaceSeed(seed) : await captureRemoteWorkspaceArchive({ remoteCwd: expected.location.remoteCwd,
      // Test-only DF1 hook (sandbox-disk-full-fault.ts): the target itself unless a harness armed this save.
      target: sandboxDiskFullFaultTarget(target, { boundary, issueId: operation.issueId, runId: input.runId }),
      operationId: operation.id, timing, ...(reusable ? { reusesSavedArchive: async receipt => Boolean(await findUnchanged(receipt)) } : {}) });
    await input.assertOwned();
    const uploadStarted = performance.now();
    if (captured && reusable && unchangedFor !== `${captured.manifestDigest}:${captured.sha256}:${captured.byteSize}`) await findUnchanged(captured);
    if (captured && "archiveBodySkipped" in captured && !unchanged) throw new Error("remote_workspace_snapshot_publication_changed");
    const saved = unchanged ?? await uploadWorkspaceSnapshot({ db: input.db, storage, snapshotId: snapshot.id,
      companyId: input.workspace.companyId, workspaceId: input.workspace.id, archivePath: captured?.archivePath ?? "",
      manifestDigest: existingUpload?.manifestDigest ?? captured!.manifestDigest, timing: storageTiming,
      ...(captured ? { expectedArchive: { sha256: captured.sha256, byteSize: captured.byteSize } } : {}) });
    timing.uploadMs = Math.max(0, Math.round(performance.now() - uploadStarted));
    await input.assertOwned();
    const publishStarted = performance.now();
    let publicationArchive = captured?.archivePath;
    if (!publicationArchive) {
      publicationScratch = await mkdtemp(path.join(os.tmpdir(), "pc-workspace-publication-"));
      publicationArchive = path.join(publicationScratch, "workspace.pcws");
      await loadWorkspaceSnapshotArchive({ storage: input.storage ?? getStorageService(), reference: saved, targetPath: publicationArchive });
    }
    const capturedDirectories = await readRemoteWorkspaceArchiveDirectories(publicationArchive, saved.manifestDigest);
    const at = new Date();
    await input.db.transaction(async tx => {
      await lockWorkspaceRunParents(tx, input.workspace.companyId, input.runId, operation.issueId);
      const workspace = await currentWorkspace(tx, input.workspace.companyId, input.workspace.id);
      const current = readRemoteWorkspaceAuthority(workspace.metadata);
      if (unchanged) {
        const [published] = await tx.select().from(workspaceOperations).where(and(eq(workspaceOperations.id, operation.id),
          eq(workspaceOperations.companyId, workspace.companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id),
          eq(workspaceOperations.heartbeatRunId, input.runId))).for("update");
        if (published?.status === "succeeded" && published.metadata?.reusedSnapshotId === saved.id) return;
      }
      if (!current || current.epoch !== expected.epoch || current.writerRunId !== input.runId || current.snapshotId !== snapshot.parentSnapshotId
        || unchanged && !sameExportLocation(current.location, expected.location!)) {
        if (!unchanged && current?.epoch === expected.epoch && current.snapshotId === saved.id) return;
        throw new Error("remote_workspace_publication_fenced");
      }
      if (unchanged) {
        const [parent] = await tx.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots).where(and(
          eq(executionWorkspaceSnapshots.id, saved.id), eq(executionWorkspaceSnapshots.companyId, workspace.companyId),
          eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id), eq(executionWorkspaceSnapshots.status, "committed"),
          eq(executionWorkspaceSnapshots.manifestDigest, saved.manifestDigest), eq(executionWorkspaceSnapshots.objectKey, saved.objectKey),
          eq(executionWorkspaceSnapshots.sha256, saved.sha256), eq(executionWorkspaceSnapshots.byteSize, saved.byteSize),
          eq(executionWorkspaceSnapshots.generation, saved.generation))).for("update");
        if (!parent) throw new Error("remote_workspace_snapshot_publication_changed");
      }
      const authority: RemoteWorkspaceAuthority = { ...current, snapshotId: saved.id,
        dirty: boundary !== "final", writerRunId: boundary !== "final" ? input.runId : null };
      const [committed] = unchanged
        ? await tx.update(executionWorkspaceSnapshots).set({ status: "deleted", deleteAfter: null, updatedAt: at }).where(and(
          eq(executionWorkspaceSnapshots.id, snapshot.id), eq(executionWorkspaceSnapshots.companyId, workspace.companyId),
          eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id), eq(executionWorkspaceSnapshots.status, "pending"),
          isNull(executionWorkspaceSnapshots.objectKey), isNull(executionWorkspaceSnapshots.sha256),
          isNull(executionWorkspaceSnapshots.byteSize), isNull(executionWorkspaceSnapshots.key), isNull(executionWorkspaceSnapshots.manifestDigest),
          sql`coalesce(${executionWorkspaceSnapshots.metadata}->'uploads', '[]'::jsonb) = '[]'::jsonb`
        )).returning({ id: executionWorkspaceSnapshots.id })
        : await tx.update(executionWorkspaceSnapshots).set({ status: "committed", updatedAt: at }).where(and(
          eq(executionWorkspaceSnapshots.id, saved.id), eq(executionWorkspaceSnapshots.companyId, workspace.companyId),
          eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id), eq(executionWorkspaceSnapshots.status, "uploaded"))).returning({ id: executionWorkspaceSnapshots.id });
      if (!committed) throw new Error("remote_workspace_snapshot_publication_changed");
      await notifyRemoteWorkspaceSnapshots(tx, `workspace:${workspace.id}`);
      if (boundary === "final") {
        await notifyTerminalWorkspaceWork(tx, `workspace:${workspace.id}`);
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionReplacement);
        // The hold ends with this commit; runs parked behind it start now.
        await wakeWorkspaceBusyWaitersInTx(tx as unknown as Db, { companyId: workspace.companyId, runId: input.runId,
          contextSnapshot: null, scheduledRetryReason: null, now: at });
      }
      const receipt = object(workspace.metadata?.remoteWorkspaceSnapshotRepositories);
      const priorRepositories = receipt.snapshotId === current.snapshotId && Array.isArray(receipt.repositories)
        ? remoteWorkspaceSourceSchema.parse({ kind: "empty", repositories: receipt.repositories }).repositories ?? [] : [];
      const repositories = [...new Map([
        ...priorRepositories, ...(expected.source.repositories ?? []), ...(input.repositories ?? []),
      ].map(repository => [repository.id, repository])).values()]
        .filter(repository => !repository.readOnly && capturedDirectories.has(repository.relativePath));
      // A workspace's first save captures the folder its writer prepared, so at this commit
      // the folder is that saved version. Later writes leave their own durable records.
      const initialBaseline: UnchangedBaseline | undefined = boundary === "initial" && current.snapshotId === null
        && current.writerRunId === input.runId
        ? { schema: UNCHANGED_BASELINE_SCHEMA, epoch: current.epoch, runId: input.runId, snapshotId: saved.id } : undefined;
      await tx.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, remoteWorkspace: authority,
        remoteWorkspaceSnapshotRepositories: { snapshotId: saved.id, repositories },
        ...(initialBaseline ? { [UNCHANGED_BASELINE_KEY]: initialBaseline } : {}),
      }, updatedAt: at }).where(eq(executionWorkspaces.id, workspace.id));
      await tx.update(workspaceOperations).set({ status: "succeeded", finishedAt: at, updatedAt: at,
        metadata: sql`coalesce(${workspaceOperations.metadata}, '{}'::jsonb) || ${JSON.stringify({ snapshotId: saved.id, sha256: saved.sha256,
          ...(unchanged ? { reusedSnapshotId: saved.id } : {}) })}::jsonb` })
        .where(eq(workspaceOperations.id, operation.id));
      await persistRunReference(tx, workspace.companyId, input.runId, reference(workspace.id, authority, boundary === "final" ? "saved" : "prepared"));
      await persistActivity(tx as unknown as Db, { companyId: workspace.companyId, actorType: "system", actorId: "remote-workspaces",
        action: unchanged ? "workspace.snapshot_skipped_unchanged" : "workspace.snapshot_saved", entityType: "execution_workspace", entityId: workspace.id, runId: input.runId,
        details: { snapshotId: saved.id, generation: saved.generation, epoch: current.epoch, boundary } });
      if (snapshot.parentSnapshotId && !unchanged) await tx.update(executionWorkspaceSnapshots).set({ status: "superseded",
        deleteAfter: new Date(at.getTime() + 7 * 86400_000), updatedAt: at }).where(and(eq(executionWorkspaceSnapshots.id, snapshot.parentSnapshotId),
        eq(executionWorkspaceSnapshots.companyId, workspace.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id)));
    });
    timing.publishMs = Math.max(0, Math.round(performance.now() - publishStarted));
    if (boundary === "final" && captured && (captured.usedReadOnlyFallback
      || (typeof captured.sandboxAvailableBytes === "number" && captured.sandboxAvailableBytes < REUSABLE_SANDBOX_MIN_FREE_BYTES))) {
      await retireLowSpaceReusableSandbox(
        input.db,
        input.lease,
        input.runId,
        captured.usedReadOnlyFallback ? "sandbox_disk_full" : "sandbox_low_space",
      );
    }
    return { snapshotId: saved.id, generation: saved.generation, sha256: saved.sha256, savedAt: at.toISOString(),
      ...(unchanged ? { unchanged: true as const } : {}) };
  } catch (error) {
    failure = remoteWorkspaceSaveFailure(error);
    throw error;
  } finally {
    // Every upload/capture promise has settled before its durable token clears.
    // Missing completion evidence remains pinned; cleanup never masks the save error.
    if (publicationScratch) await rm(publicationScratch, { recursive: true, force: true }).catch(() => undefined);
    try { await captured?.cleanup(); }
    catch { logger.warn({ runId: input.runId, operationId: operation.id }, "Remote workspace local archive cleanup failed"); }
    const location = expected.location;
    const settle = () => settleSaveInvocation({ db: input.db, workspace: input.workspace, runId: input.runId, epoch: expected.epoch,
      location, operationId: operation.id, invocationId, failure,
      timing: replayedCommittedSave ? undefined : timing });
    try {
      if (await settle()) {
        await cleanupSavedExports({ db: input.db, companyId: input.workspace.companyId, workspaceId: input.workspace.id,
          location: expected.location, target, assertOwned: input.assertOwned });
      }
    } catch { logger.warn({ runId: input.runId, operationId: operation.id }, "Remote workspace save settlement or export cleanup remains pending"); }
    liveSaveInvocationIds.delete(invocationId);
  }
}

export async function prepareRemoteWorkspaceRepository(input: {
  db: Db; workspace: Workspace; runId: string; lease: EnvironmentLease; target: AdapterExecutionTarget | null;
  repository: { id: string; relativePath: string; repoUrl: string; ref: string | null; pinnedCommit?: string; readOnly?: boolean };
  assertOwned?: () => Promise<void>; resolveGitAuth?: ReturnType<typeof createGitRemoteAuthProvider>; verifyOnly?: boolean; storage?: StorageService; deferSave?: boolean;
}) {
  input = { ...input, workspace: await input.db.transaction(tx => currentWorkspace(tx, input.workspace.companyId, input.workspace.id)) };
  const authority = readRemoteWorkspaceAuthority(input.workspace.metadata);
  if (!authority?.location || authority.writerRunId !== input.runId || authority.location.leaseId !== input.lease.id
    || authority.location.providerLeaseId !== input.lease.providerLeaseId) throw new Error("remote_workspace_repository_binding_mismatch");
  await input.assertOwned?.();
  const target = requireRemoteWorkspaceTarget(input.target);
  const result = await prepareRemoteRepository({ target, remoteCwd: remoteWorkspaceRepositoryPath(authority.location.remoteCwd, input.repository),
    ...input.repository, verifyOnly: input.verifyOnly, savedArchive: isSavedWorkspaceRepository(input.workspace, authority, input.repository),
    resolveGitAuth: input.resolveGitAuth ?? await createRemoteWorkspaceGitAuth(input.db, input.workspace.companyId, input.runId) });
  await input.assertOwned?.();
  const descriptor = { ...input.repository, pinnedCommit: result.pinnedCommit };
  const requiresSave = !isSavedWorkspaceRepository(input.workspace, authority, descriptor);
  if (requiresSave && !input.deferSave) {
    const receipt = object(input.workspace.metadata?.remoteWorkspaceSnapshotRepositories);
    const prior = receipt.snapshotId === authority.snapshotId && Array.isArray(receipt.repositories)
      ? remoteWorkspaceSourceSchema.parse({ kind: "empty", repositories: receipt.repositories }).repositories ?? []
      : authority.source.repositories ?? [];
    await saveRemoteWorkspace({ ...input, target, boundary: `repository:${input.repository.id}:${result.pinnedCommit}`,
      repositories: [...prior.filter(repository => repository.id !== descriptor.id), descriptor],
      assertOwned: input.assertOwned ?? (async () => undefined) });
  }
  return { ...result, requiresSave };
}

type SavedWorkspaceFileLimits = {
  maxOpen: number; maxArchiveBytes: number; maxScratchBytes: number; maxEntries: number; maxManifestBytes: number; freeSpaceMarginBytes: number;
};
const SAVED_WORKSPACE_FILE_LIMITS: SavedWorkspaceFileLimits = {
  maxOpen: 2, maxArchiveBytes: 512 * 1024 * 1024, maxScratchBytes: 2 * 1024 * 1024 * 1024,
  maxEntries: 10_000, maxManifestBytes: 4 * 1024 * 1024, freeSpaceMarginBytes: 256 * 1024 * 1024,
};
let savedWorkspaceFileOpen = 0, savedWorkspaceFileReservedBytes = 0;

export function createSavedWorkspaceLoader(db: Db, storage: StorageService = getStorageService(), options: {
  limits?: Partial<SavedWorkspaceFileLimits>; availableBytes?: () => Promise<bigint>;
} = {}) {
  const limits = { ...SAVED_WORKSPACE_FILE_LIMITS, ...options.limits };
  for (const key of Object.keys(limits) as Array<keyof SavedWorkspaceFileLimits>) {
    if (!Number.isSafeInteger(limits[key]) || limits[key] < (key === "freeSpaceMarginBytes" ? 0 : 1)
      || limits[key] > SAVED_WORKSPACE_FILE_LIMITS[key]) throw new Error("invalid_saved_workspace_file_limits");
  }
  const availableBytes = options.availableBytes ?? (async () => {
    const disk = await statfs(os.tmpdir(), { bigint: true });
    return disk.bavail * disk.bsize;
  });
  return async (input: { companyId: string; workspaceId: string; snapshotId: string; signal?: AbortSignal }) => {
    input.signal?.throwIfAborted();
    const [row] = await db.select().from(executionWorkspaceSnapshots).where(and(eq(executionWorkspaceSnapshots.companyId, input.companyId),
      eq(executionWorkspaceSnapshots.executionWorkspaceId, input.workspaceId), eq(executionWorkspaceSnapshots.id, input.snapshotId),
      eq(executionWorkspaceSnapshots.status, "committed")));
    const saved = row ? await getWorkspaceSnapshot(db, input) : null;
    input.signal?.throwIfAborted();
    if (!saved) throw new Error("remote_workspace_snapshot_unavailable");
    if (saved.byteSize > limits.maxArchiveBytes) throw unprocessable("Saved workspace is too large for Files", { code: "too_large" });
    // Decryption can hold ciphertext, plaintext, and its atomic publication at
    // once. Bound filesystem allocation overhead even for many tiny entries.
    const reservation = 3 * saved.byteSize + limits.maxEntries * 16 * 1024;
    if (savedWorkspaceFileOpen >= limits.maxOpen || reservation > limits.maxScratchBytes - savedWorkspaceFileReservedBytes) {
      throw unprocessable("Saved workspace file extraction capacity is unavailable", { code: "workspace_unavailable" });
    }
    savedWorkspaceFileOpen++; savedWorkspaceFileReservedBytes += reservation;
    let scratch: string | undefined, released = false, cleaning: Promise<void> | undefined;
    // Source modes stay intact while reading. Cleanup changes only private directories and skips symlinks.
    const cleanup = async () => {
      if (released) return;
      if (!cleaning) cleaning = (async () => {
        if (scratch) await removeTaskDirectoryTree(scratch);
        released = true; savedWorkspaceFileOpen--; savedWorkspaceFileReservedBytes -= reservation;
      })();
      try { await cleaning; } catch (error) { cleaning = undefined; throw error; }
    };
    try {
      // Existing reservations may not have written their bytes yet. Keep them
      // deducted from free space until their owned directories are removed.
      if (await availableBytes() < BigInt(savedWorkspaceFileReservedBytes + limits.freeSpaceMarginBytes)) {
        throw unprocessable("Insufficient temporary disk space for saved workspace Files", { code: "workspace_unavailable" });
      }
      input.signal?.throwIfAborted();
      scratch = await mkdtemp(path.join(os.tmpdir(), "pc-workspace-files-"));
      const archive = path.join(scratch, "archive.pcws"), root = path.join(scratch, "files");
      await loadWorkspaceSnapshotArchive({ storage, reference: saved, targetPath: archive, signal: input.signal, temporaryParent: scratch });
      await restoreRemoteWorkspaceArchive({ archivePath: archive, targetDir: root, expectedManifestDigest: saved.manifestDigest,
        signal: input.signal, maxEntries: limits.maxEntries, maxManifestBytes: limits.maxManifestBytes });
      return { root, savedAt: row!.updatedAt.toISOString(), cleanup };
    } catch (error) {
      try { await cleanup(); } catch {
        logger.warn({ workspaceId: input.workspaceId }, "Failed to remove saved workspace extraction; capacity remains reserved");
      }
      if (error instanceof Error && ["remote_workspace_archive_entry_limit", "remote_workspace_archive_manifest_too_large"].includes(error.message)) {
        throw unprocessable("Saved workspace manifest exceeds Files extraction limits", { code: "too_large" });
      }
      throw error;
    }
  };
}

/** Bind credentials to the current run's identity, including shared workspace users. */
export async function createRemoteWorkspaceGitAuth(db: Db, companyId: string, runId: string,
  create: typeof createGitRemoteAuthProvider = createGitRemoteAuthProvider) {
  const [run] = await db.select({ agentId: heartbeatRuns.agentId, responsibleUserId: heartbeatRuns.responsibleUserId,
    nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId, status: heartbeatRuns.status,
    contextIssueId: sql<unknown>`${heartbeatRuns.contextSnapshot}->'issueId'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  const issueId = run?.nativeIssueId ?? run?.issueId ?? run?.contextIssueId;
  if (!run || run.status !== "running" || typeof issueId !== "string"
    || !/^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/i.test(issueId)) throw new Error("remote_workspace_git_run_unavailable");
  return create(db, companyId, { issueId, heartbeatRunId: runId, agentId: run.agentId,
    responsibleUserId: run.responsibleUserId === "local-board" ? null : run.responsibleUserId });
}

const TERMINAL_RUN_STATUSES = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"];

/**
 * True only with proof that an uncertain provisioning command can no longer
 * run: its run is terminal, and every sandbox allocation of that run carries a
 * provider stop or destroy receipt bound to that lease and run. Run status,
 * age, or a dead server process alone never proves it, because the command
 * runs in the sandbox, not in the server.
 */
async function provisionOwnerProvenStopped(db: Db, operation: typeof workspaceOperations.$inferSelect): Promise<boolean> {
  if (!operation.heartbeatRunId) return false;
  const [run] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, operation.companyId), eq(heartbeatRuns.id, operation.heartbeatRunId)));
  if (!run || !TERMINAL_RUN_STATUSES.includes(run.status)) return false;
  const leases = await db.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, operation.companyId), eq(environmentLeases.heartbeatRunId, operation.heartbeatRunId)));
  return leases.length > 0 && leases.every(lease => hasRemoteTerminationReceipt(lease) || hasRecoveredCleanupStopReceipt(lease));
}

/** The command's effect is still unknown, so the row is settled as failed,
 * never as succeeded. The next writer provisions in its own epoch. */
async function settleUnverifiedProvision(db: Db, operation: typeof workspaceOperations.$inferSelect, reservingRunId: string) {
  const now = new Date();
  await db.update(workspaceOperations).set({ status: "failed", finishedAt: now, updatedAt: now,
    metadata: { ...operation.metadata, uncertain: false, settledBy: "owner_sandbox_stopped" } })
    .where(eq(workspaceOperations.id, operation.id));
  await persistActivity(db, { companyId: operation.companyId, actorType: "system", actorId: "remote-workspaces",
    action: "workspace.remote_provision_settled", entityType: "execution_workspace",
    entityId: operation.executionWorkspaceId ?? operation.id, runId: reservingRunId, issueId: operation.issueId ?? undefined,
    details: { operationId: operation.id, ownerRunId: operation.heartbeatRunId,
      reason: "The earlier run ended and its sandbox was stopped, so its provisioning command cannot still be running. Its effect is unknown." } });
}

/** Re-proves and settles provisioning rows after the reservation that found
 * them rolled back, so a proven row never blocks again. */
async function settleProvenProvisions(db: Db, companyId: string, operationIds: string[], reservingRunId: string) {
  try {
    await db.transaction(async tx => {
      const rows = await tx.select().from(workspaceOperations).where(and(eq(workspaceOperations.companyId, companyId),
        inArray(workspaceOperations.id, operationIds), sql`${workspaceOperations.metadata}->>'uncertain' = 'true'`)).for("update");
      for (const operation of rows) {
        if (await provisionOwnerProvenStopped(tx as unknown as Db, operation)) {
          await settleUnverifiedProvision(tx as unknown as Db, operation, reservingRunId);
        }
      }
    });
  } catch (error) {
    // The next reservation proves and settles them again.
    logger.warn({ err: error, companyId, operationIds }, "remote workspace provisioning settlement will retry");
  }
}

/** Arbitrary provisioning commands cannot be replayed after an ambiguous reply. */
export async function provisionRemoteWorkspace(input: {
  db: Db; companyId: string; workspaceId: string; runId: string; epoch: number;
  remoteCwd: string; target: ReturnType<typeof requireRemoteWorkspaceTarget>; commands: Array<string | null | undefined>;
  assertOwned?: () => Promise<void>;
}) {
  for (const [index, command] of input.commands.entries()) {
    if (!command?.trim()) continue;
    await input.assertOwned?.();
    const digest = createHash("sha256").update(command).digest("hex");
    const operation = await input.db.transaction(async tx => {
      const issueId = await lockWorkspaceRunParents(tx, input.companyId, input.runId);
      const [workspace] = await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId))).for("update");
      const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
      const [run] = await tx.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId)));
      if (!authority || authority.epoch !== input.epoch || authority.writerRunId !== input.runId || run?.status !== "running") throw new Error("remote_workspace_provision_fenced");
      const [existing] = await tx.select().from(workspaceOperations).where(and(eq(workspaceOperations.companyId, input.companyId),
        eq(workspaceOperations.executionWorkspaceId, input.workspaceId), eq(workspaceOperations.heartbeatRunId, input.runId),
        eq(workspaceOperations.phase, "remote_workspace_provision"), sql`${workspaceOperations.metadata}->>'index' = ${String(index)}`,
        sql`${workspaceOperations.metadata}->>'epoch' = ${String(input.epoch)}`)).limit(1);
      if (existing) {
        if (existing.metadata?.commandSha256 !== digest || existing.status !== "succeeded") throw new Error("remote_workspace_provision_unverified");
        return null;
      }
      const [created] = await tx.insert(workspaceOperations).values({ companyId: input.companyId, executionWorkspaceId: input.workspaceId,
        heartbeatRunId: input.runId, issueId, phase: "remote_workspace_provision", status: "running",
        metadata: { epoch: input.epoch, index, commandSha256: digest, uncertain: true } }).returning();
      return created!;
    });
    if (!operation) continue;
    await input.assertOwned?.();
    const result = await input.target.runner!.execute({ command: "bash", args: ["-lc", command], cwd: input.remoteCwd,
      timeoutMs: 300_000, bypassSession: true });
    if (result.exitCode !== 0 || result.timedOut) {
      // A reported non-zero exit is a finished command, not an ambiguous one.
      // A timeout stays uncertain: the runner may not have stopped it.
      if (!result.timedOut) await input.db.update(workspaceOperations).set({ status: "failed", finishedAt: new Date(),
        updatedAt: new Date(), metadata: { ...operation.metadata, uncertain: false, exitCode: result.exitCode } })
        .where(and(eq(workspaceOperations.id, operation.id), eq(workspaceOperations.status, "running")));
      throw new Error("remote_workspace_provision_unverified");
    }
    await input.assertOwned?.();
    await input.db.transaction(async tx => {
      const [workspace] = await tx.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
        .where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId))).for("update");
      const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
      if (authority?.epoch !== input.epoch || authority.writerRunId !== input.runId) throw new Error("remote_workspace_provision_fenced");
      await tx.update(workspaceOperations).set({ status: "succeeded", finishedAt: new Date(), updatedAt: new Date(),
        metadata: { ...operation.metadata, uncertain: false } }).where(eq(workspaceOperations.id, operation.id));
    });
  }
}
