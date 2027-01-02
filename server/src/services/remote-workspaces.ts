import { chooseDeltaBase, deltaRule, findDeltaBase, hasSave, hasShrunk, keepBeforeShrink, layDeltaBeside, STORE_MARK, TRIAL_LIMIT_MS, TRIAL_OPEN, trialResult, type Trial } from "./remote-workspace-delta-save.fork.js";
import { recordLostBase } from "./remote-workspace-lost-base.fork.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { currentControllerProcessStamp, type ControllerProcess } from "./controller-process-identity.js";
import { workspaceAllocationFiles } from "./remote-workspace-allocation.js";
import { firstPublication, joinInitialSave, reportInitialSaveFailure, startInitialSave } from "./remote-workspace-initial-save.js";
import { INITIAL_RECIPE, INITIAL_SOURCE_UNAVAILABLE, INITIAL_RESERVATION, initialRecipe, inspectInitialRepositories, checkoutMismatch, provisionedCheckoutMismatch, newInitialRecipe,
  pinnedInitialSource, recipeOwnsSource, sealInitialRecipe, type InitialRecipe } from "./remote-workspace-initial-recipe.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { readNativeWorkspaceMigration } from "./native-runtime/native-workspace-migration.js";
import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, readFile, rm, statfs } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { isDeepStrictEqual } from "node:util";
import { and, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { crashPoint } from "@paperclipai/shared/crash-points";
import { sandboxDiskFullFaultTarget } from "./sandbox-disk-full-fault.js";
import { REUSABLE_SANDBOX_MIN_FREE_BYTES, retireFullReusableSandbox, retireLowSpaceReusableSandbox } from "./full-reusable-sandbox.js";
import {
  activityLog, companies, environmentLeases, executionWorkspaceRepositories, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRunEvents, heartbeatRuns, issueComments, issues, workspaceOperations, type Db,
} from "@paperclipai/db";
import {
  adapterSupportsRemoteManagedEnvironments, readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema, remoteWorkspaceSourceSchema,
  type RemoteWorkspaceAuthority, type RemoteWorkspaceRunReference, type RemoteWorkspaceSource,
  type EnvironmentLease,
} from "@paperclipai/shared";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { getStorageService, type StorageService } from "../storage/index.js";
import { loadConfig } from "../config.js";
import { loadRemoteWorkspaceSnapshotCompression, loadSupersededSnapshotGraceMs } from "../storage/config.js";
import { conflict, forbidden, HttpError, unprocessable } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { createGitRemoteAuthProvider } from "./git-credentials.js";
import { notifyCancelledWorkspacePreservation } from "./cancelled-workspace-preservation-notifications.js";
import { assertExecutionWorkspaceRecordAccess, assertTaskWorkspaceExecutionAccess } from "./task-workspace-access.js";
import { readRemoteWorkspaceWriterHold, releaseSupersededRemoteWorkspaceWriter, REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE, type RemoteWorkspaceWriter } from "./remote-workspace-writer-hold.js";
import { notifyStallGateRelease } from "./issue-recovery-notifications.js";
import { persistActivity } from "./activity-log.js";
import { hasRecoveredCleanupStopReceipt, hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import {
  captureRemoteWorkspaceArchive, cleanupRemoteWorkspaceArchive, DELTA_LIMIT_MS, prepareRemoteWorkspaceDirectory, prepareRemoteRepository, removeRemoteRepositoryStaging, remoteWorkspaceRepositoryPath,
  RemoteWorkspaceOperationTimeoutError, RemoteWorkspacePreparationTimeoutError, remoteWorkspaceFailureCause, pendingRepositoryCause, hasRemoteRecoveryAttachment,
  requireRemoteWorkspaceTarget, restoreRemoteWorkspaceDirectory, RemoteWorkspaceRestoreError, isRemoteWorkspaceRestoreDiskFull, isRemoteWorkspaceCloneRefusedError, isRepositoryNotInSaveError, type RemoteWorkspaceRestoreStep,
  type RemoteWorkspaceSavePhaseTiming, syncRemoteWorkspaceRecoveryDirectory,
  initialWorkspaceSeedEnabled, materializeInitialWorkspaceSeed, peekStandardInitialSeed, readInitialWorkspaceSeed, type InitialWorkspaceSeed,
} from "./remote-workspace-transport.js";
import {
  BASE_INVALID, beginWorkspaceSnapshot, dropWorkspaceSnapshotBase, findUnchangedWorkspaceSnapshot, getWorkspaceSnapshot, isUnresolvableDelta, loadWorkspaceSnapshotArchive,
  newWorkspaceSnapshotStorageTiming, uploadWorkspaceSnapshot,
  type WorkspaceSnapshotRef, type WorkspaceSnapshotStorageTiming,
} from "./remote-workspace-snapshot-storage.js";
import { savedWorkspaceGitCheck, withWorkspaceGitCheck } from "./remote-workspace-git-check.js";
import { DELTA_WORKSPACE_ARCHIVE_FORMAT } from "./remote-workspace-archive-io.js";
import { savedWorkspaceExpandedBytes } from "./saved-workspace-archive.js";
import { measureRunPhase } from "./execution-preparation-timing.js";
import { restoreRemoteWorkspaceArchive, readRemoteWorkspaceArchiveList } from "./remote-workspace-snapshot-archive.js";
import { removeTaskDirectoryTree } from "./isolated-task-directory-snapshot.js";
import { attachPreservedWorkspaceSnapshots } from "./workspace-recovery-snapshot.js";
import { attachPreservedRemoteWorkspaceSnapshots, retainRemoteRecoveryAttachments, retiredRecoveryAttachments } from "./remote-workspace-recovery-attachments.js";
import { notifyRemoteWorkspaceSnapshots } from "./remote-workspace-snapshot-retention.js";
import { notifyTerminalWorkspaceWork } from "./terminal-workspace-work.js";
import { preserveRemoteWorkspacePreparationFailure } from "./native-runtime/native-workspace-finalization-state.js";
import { PROVIDER_TURN_ACCEPTED_EVENT_TYPES } from "./native-runtime/provider-attempt-outcome.js";
import { readUnchangedBaseline, UNCHANGED_BASELINE_KEY, UNCHANGED_BASELINE_SCHEMA,
  type UnchangedBaseline } from "./remote-workspace-unchanged-proof.js";
import {
  isSavedWorkspaceRepository, persistRunReference, releaseUnchangedRemoteWorkspaceWriter,
  releaseUnchangedRemoteWorkspaceWriterById, remoteWorkspaceRunReference as reference,
} from "./remote-workspace-unchanged-release.js";
import { wakeWorkspaceBusyWaitersInTx } from "../modules/run-dispatch/index.js";
import { offerRetryWithout, REMOTE_WORKSPACE_SAVE_MISSING } from "./remote-workspace-missing-save-reason.fork.js";
import { askedByRetry, currentMissingSave, findOlderSave, hasAnotherFolder, isThereAfterAll, lookedBefore, recordFetchedRepositories, recordMissingSave, setMissingSaveAside, type MissingSave } from "./remote-workspace-missing-save.fork.js";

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
export type RemoteWorkspaceSaveTiming = RemoteWorkspaceSavePhaseTiming & {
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
async function lockWorkspaceRunParentsWithProfile(
  tx: Transaction,
  companyId: string,
  runId: string,
  expectedIssueId?: string | null,
): Promise<{ issueId: string | null; profile: Record<string, unknown> | null }> {
  const fields = { nativeIssueId: heartbeatRuns.nativeIssueId, issueId: heartbeatRuns.issueId,
    contextIssueId: sql<unknown>`${heartbeatRuns.contextSnapshot}->'issueId'`,
    profile: heartbeatRuns.runnerProfileJson };
  let issueId: string | null;
  if (expectedIssueId !== undefined) {
    issueId = expectedIssueId;
  } else {
    const [selected] = await tx.select({
      nativeIssueId: fields.nativeIssueId,
      issueId: fields.issueId,
      contextIssueId: fields.contextIssueId,
    }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    if (!selected) throw new Error("remote_workspace_run_missing");
    issueId = selected.nativeIssueId ?? selected.issueId ?? (typeof selected.contextIssueId === "string" ? selected.contextIssueId : null);
  }
  if (issueId) {
    const lockedParents = await tx.execute(sql`
      select c.id
      from companies c
      inner join issues i on i.company_id = c.id and i.id = ${issueId}::uuid
      where c.id = ${companyId}::uuid
      for key share of c
      for update of i
    `);
    if (lockedParents.length === 0) {
      const [company] = await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("key share");
      if (!company) throw new Error("remote_workspace_run_missing");
      throw new Error("remote_workspace_run_binding_changed");
    }
  } else {
    const [company] = await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("key share");
    if (!company) throw new Error("remote_workspace_run_missing");
  }
  const [current] = await tx.select(fields).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).for("update");
  if (!current) throw new Error(expectedIssueId !== undefined ? "remote_workspace_run_missing" : "remote_workspace_run_binding_changed");
  const currentIssueId = current.nativeIssueId ?? current.issueId ?? (typeof current.contextIssueId === "string" ? current.contextIssueId : null);
  if (currentIssueId !== issueId) throw new Error("remote_workspace_run_binding_changed");
  return { issueId, profile: current.profile ?? null };
}

export async function lockWorkspaceRunParents(tx: Transaction, companyId: string, runId: string, expectedIssueId?: string | null) {
  const locked = await lockWorkspaceRunParentsWithProfile(tx, companyId, runId, expectedIssueId);
  return locked.issueId;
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

/** Fork: the folder of a new task whose earlier starts all ended without a sandbox. Nothing was ever put into it, so the
 * next start is still its first one and may begin its turn before the first save. The caller holds the folder's lock and
 * knows that its last writer has ended. Anything in doubt answers false: then the epoch rises and the save comes first.
 *
 * The lease table decides. Files reach a folder only through a run with an active lease row, the row is never deleted or
 * given to another folder or run, and writing one needs a share of the lock held here. Only its two columns count: after
 * a refused start the cleanup may record the provider's stopped sandbox in a row that names the run in its metadata. */
async function isFolderWithoutSandboxYet(tx: Transaction, workspace: typeof executionWorkspaces.$inferSelect,
  authority: RemoteWorkspaceAuthority, issue: typeof issues.$inferSelect) {
  const { id, companyId, metadata } = workspace;
  if (issue.executionWorkspaceId !== id || workspace.sourceIssueId !== issue.id
    || workspace.status !== "active" || workspace.mode !== "isolated_workspace"
    || authority.epoch !== 1 || !authority.writerRunId || authority.location || authority.snapshotId || authority.dirty
    || workspace.providerRef || workspace.cwd !== `/workspaces/${id}`
    // Every other record about a folder's files (recipe, save, import, recovery, abandoned epoch) has a key of its own.
    || Object.entries(metadata ?? {}).some(([key, value]) => value != null && key !== "remoteWorkspace"
      && (key.startsWith("remoteWorkspace") || key === "nativeWorkspaceMigration" || key === "workspaceFilesUnavailable"))) return false;
  const origins = await tx.select({ action: activityLog.action, runId: heartbeatRuns.id, issueId: heartbeatRuns.issueId }).from(activityLog)
    .leftJoin(heartbeatRuns, and(eq(heartbeatRuns.id, activityLog.runId), eq(heartbeatRuns.companyId, companyId)))
    .where(and(eq(activityLog.companyId, companyId), eq(activityLog.entityType, "execution_workspace"), eq(activityLog.entityId, id),
      inArray(activityLog.action, ["workspace.remote_created", "workspace.remote_epoch_abandoned"])));
  const maker = origins.length === 1 && origins[0]!.action === "workspace.remote_created" && origins[0]!.issueId === issue.id ? origins[0]!.runId : null;
  if (!maker) return false;
  const [used] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    or(eq(environmentLeases.executionWorkspaceId, id), inArray(environmentLeases.heartbeatRunId, [maker, authority.writerRunId])))).limit(1);
  if (used) return false;
  const [saved] = await tx.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.companyId, companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, id))).limit(1);
  if (saved) return false;
  // The settings check of an ordinary start is the only operation that says nothing about files.
  const [worked] = await tx.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(eq(workspaceOperations.companyId, companyId),
    eq(workspaceOperations.executionWorkspaceId, id), ne(workspaceOperations.phase, "workspace_config_freshness"))).limit(1);
  if (worked) return false;
  const [requested] = await tx.select({ id: executionWorkspaceRepositories.id }).from(executionWorkspaceRepositories).where(and(
    eq(executionWorkspaceRepositories.companyId, companyId), eq(executionWorkspaceRepositories.executionWorkspaceId, id))).limit(1);
  return !requested;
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
    // Retry can request a fresh checkout when preparation failed before publishing a run
    // reference. That is not a request to discard the bound task's only restore point.
    // A deliberate change of workspace clears or replaces the binding before reservation.
    if (input.fresh && bindIssueWorkspace && issue.executionWorkspaceId && issue.executionWorkspaceId !== selected) {
      const previous = await currentWorkspace(tx, input.companyId, issue.executionWorkspaceId);
      const prior = readRemoteWorkspaceAuthority(previous.metadata);
      const recipe = prior && !prior.snapshotId ? initialRecipe(previous) : null;
      if (recipe?.sealedAt && !recipe.publication && recipe.issueId === issue.id) {
        // Keep the normal writer/epoch checks below. Only a fenced epoch can start a
        // replacement; an unsaved live allocation must not be reused as a fresh one.
        if (!prior || prior.epoch <= recipe.epoch || prior.location || prior.dirty || previous.sourceIssueId !== issue.id
          || previous.projectWorkspaceId !== input.projectWorkspaceId) {
          throw new Error(`${INITIAL_SOURCE_UNAVAILABLE}: Finish recovery of the original workspace or deliberately reset the task to a new isolated workspace.`);
        }
        selected = previous.id;
      }
    }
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
      // Fork: after starts that never got a sandbox this one is still the folder's first, and keeps its epoch. A late answer of
      // an earlier run is refused all the same: publishing, provisioning and saving compare the writer as well as the epoch.
      const stillFirst = !input.fresh && !input.recoverySourceRunIds?.length && bindIssueWorkspace
        && await isFolderWithoutSandboxYet(tx, existing, authority, issue);
      const next: RemoteWorkspaceAuthority = { ...authority, source, epoch: stillFirst ? authority.epoch : authority.epoch + 1, writerRunId: input.runId };
      // A failed checkout can leave the originals as the final save. Transfer
      // the unfinished work only when this writer takes that exact snapshot.
      const receipt = object(existing.metadata?.remoteWorkspaceSnapshotRepositories);
      const [saved] = await tx.update(executionWorkspaces).set({ metadata: { ...existing.metadata, remoteWorkspace: next,
        ...(authority.snapshotId && receipt.snapshotId === authority.snapshotId && receipt.pendingSetupRunId
          ? { remoteWorkspaceSnapshotRepositories: { ...receipt, pendingSetupRunId: input.runId } } : {}),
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
  // Fork: a conversation opens only in the folder it was saved in, so a folder whose save is missing keeps its name.
  if (!authority.snapshotId) return currentMissingSave(workspace.metadata)?.directory ?? null;
  const publishedRoot = authority.location?.remoteCwd ?? workspace.providerRef;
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

// The originals-only checkpoint protects a failed acquisition, but it is not yet
// the handoff. Keep checking the pins until a writer saves the completed setup.
const RECOVERED_REPOSITORIES = "recovered_repositories";
function awaitingRecoverySetup(workspace: Workspace, authority: RemoteWorkspaceAuthority) {
  const receipt = object(workspace.metadata?.remoteWorkspaceSnapshotRepositories);
  return !!authority.snapshotId && receipt.snapshotId === authority.snapshotId && !!authority.writerRunId
    && receipt.pendingSetupRunId === authority.writerRunId;
}

function recoveryPin(recipe: InitialRecipe, repository: NonNullable<RemoteWorkspaceSource["repositories"]>[number]) {
  return recipe.repositories.find(pin => pin.repositoryId === repository.id && pin.path === repository.relativePath);
}

// Fork: a fresh workspace's independent repositories are prepared up to four at a time;
// recovery keeps one repository at a time, as before.
const REMOTE_REPOSITORY_PREPARE_CONCURRENCY = 4;

// A sibling failed while this repository was being probed. Do not rank a cancellation as its own failure.
class RepositoryCloneStopped extends Error {}

/**
 * Prepare independent repositories with a fixed concurrency ceiling. On failure,
 * start no new preparation, let every started one settle, then throw the earliest
 * failing entry in input order so the reported error does not depend on timing.
 */
async function prepareRepositoriesBounded<T>(items: readonly T[], concurrency: number,
  prepare: (item: T, index: number) => Promise<void>, onFailure?: () => void) {
  if (items.length === 1) {
    await prepare(items[0]!, 0);
    return;
  }
  const failures: Array<{ error: unknown } | undefined> = new Array(items.length);
  let next = 0, failed = false;
  const worker = async () => {
    while (!failed) {
      const index = next++;
      if (index >= items.length) return;
      try { await prepare(items[index]!, index); }
      catch (error) {
        if (error instanceof RepositoryCloneStopped) continue;
        failures[index] = { error };
        failed = true;
        onFailure?.();
        return;
      }
    }
  };
  await Promise.all(Array.from({ length: Math.min(concurrency, items.length) }, worker));
  const first = failures.find(failure => failure !== undefined);
  if (first) throw first.error;
}

type EarlyClone = { path: string; settled: Promise<{ error: unknown } | null> };

/**
 * Clones a fresh workspace's other repositories while its primary one is still being cloned. Their final
 * places lie inside the primary folder, so each goes to its own path in a staging folder beside it. The
 * folder's name is random for every attempt, and `clones` holds only what this attempt started: a leftover
 * of an earlier attempt, or a command that outlives its timeout, is never looked for or used. One place of
 * the ceiling stays with the primary clone. An index missing from `clones` was never started.
 */
function earlyRepositoryClones(repositories: NonNullable<RemoteWorkspaceSource["repositories"]>, stagingRoot: string,
  clone: (repository: NonNullable<RemoteWorkspaceSource["repositories"]>[number], stagedPath: string) => Promise<void>) {
  const clones: EarlyClone[] = [];
  let open = true, failed = false;
  const stop = () => { open = false; failed = true; };
  const worker = async () => {
    while (open && clones.length < repositories.length) {
      const index = clones.length, stagedPath = path.posix.join(stagingRoot, String(index));
      const settled = clone(repositories[index]!, stagedPath).then(() => null, (error: unknown) => {
        stop();
        return { error };
      });
      clones.push({ path: stagedPath, settled });
      await settled;
    }
  };
  const settle = async () => { await Promise.all(clones.map(entry => entry.settled)); };
  return {
    clones, stop,
    get failed() { return failed; },
    start() { for (let place = 1; place < REMOTE_REPOSITORY_PREPARE_CONCURRENCY; place++) void worker(); },
    /** Starts no further clone; the started ones go on. */
    close() { open = false; },
    settle,
    /** After a failure, nothing behind the earliest failed repository is prepared; the ones before it still get their final check. */
    async preparable() {
      if (!failed) return repositories.length;
      await settle();
      for (const [index, entry] of clones.entries()) {
        const failure = await entry.settled;
        if (failure && !(failure.error instanceof RepositoryCloneStopped)) return index + 1;
      }
      return repositories.length;
    },
  };
}

// Recovery can publish the first checkpoint after preparation's upload failed.
// With no parent receipt, use the same sealed pins and additions as preparation.
function setupPendingAtPublication(workspace: Workspace, authority: RemoteWorkspaceAuthority) {
  if (authority.snapshotId) return awaitingRecoverySetup(workspace, authority);
  const recipe = initialRecipe(workspace);
  return recipe?.sealedAt && recipe.epoch !== authority.epoch
    && authority.source.repositories?.some(repository => !recoveryPin(recipe, repository));
}

// The loss warning predates this decision. Serialize preparation and save retries on the
// task: system comments have no author ID, so their request key alone is not unique.
async function refuseInitialRecovery(input: { db: Db; runId: string }, recipe: InitialRecipe, epoch: number,
  failure: { path: string | null; moved?: boolean }, cause?: unknown): Promise<never> {
  const { companyId, issueId, workspaceId } = recipe;
  await input.db.transaction(async tx => {
    await lockWorkspaceRunParents(tx, companyId, input.runId, issueId);
    const workspace = await currentWorkspace(tx, companyId, workspaceId);
    const authority = readRemoteWorkspaceAuthority(workspace.metadata);
    if (!authority || authority.epoch !== epoch || authority.writerRunId !== input.runId
      || (authority.snapshotId && !awaitingRecoverySetup(workspace, authority))
      || initialRecipe(workspace)?.operationId !== recipe.operationId) return;
    const clientRequestId = `initial-recovery-stopped:${workspaceId}:${epoch}`;
    const [prior] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.authorType, "system"),
      eq(issueComments.clientRequestId, clientRequestId))).limit(1);
    if (prior) return;
    // Never copy remote paths, repository URLs, branch names or Git errors into task text.
    const pin = recipe.repositories.find(repo => repo.path === failure.path);
    const label = pin?.path === "." ? "primary checkout"
      : `additional checkout ${recipe.repositories.filter(repo => repo.path !== ".").findIndex(repo => repo === pin) + 1}`;
    const reason = !pin ? "the original checkouts or provisioning steps could not be verified"
      : failure.moved ? `provisioning moved the ${label} from its recorded commit or branch (commit ${pin.commit.slice(0, 12)})`
      : `the recorded commit ${pin.commit.slice(0, 12)} for the ${label} was unavailable or could not be verified`;
    const { issueService } = await import("./issues.js");
    await issueService(tx as unknown as Db).addComment(issueId,
      `Recovery stopped because ${reason}. ` + (failure.moved
        // Recovery reruns the recorded provisioning steps, so no retry can keep that checkout where it was recorded.
        ? "Recovery reruns the recorded provisioning steps, so a retry stops the same way: explicitly choose to start from the current source."
        : "Restore the original source and retry, or explicitly choose to start from the current source."),
      {}, { authorType: "system", clientRequestId,
        presentation: systemNoticePresentation({ tone: "warning", title: "Workspace recovery stopped" }) });
  });
  throw new Error(INITIAL_SOURCE_UNAVAILABLE, { cause });
}

async function reportPendingRepository(input: { db: Db; runId: string }, recipe: InitialRecipe, epoch: number) {
  const { companyId, issueId, workspaceId } = recipe;
  await input.db.transaction(async tx => {
    await lockWorkspaceRunParents(tx, companyId, input.runId, issueId);
    const workspace = await currentWorkspace(tx, companyId, workspaceId);
    const authority = readRemoteWorkspaceAuthority(workspace.metadata);
    if (!authority?.snapshotId || authority.epoch !== epoch || authority.writerRunId !== input.runId) return;
    const clientRequestId = `recovered-repository-pending:${workspaceId}:${epoch}`;
    const [prior] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId), eq(issueComments.authorType, "system"),
      eq(issueComments.clientRequestId, clientRequestId))).limit(1);
    if (prior) return;
    const { issueService } = await import("./issues.js");
    await issueService(tx as unknown as Db).addComment(issueId,
      "The original checkouts were restored and saved. An additional repository is pending. Check its branch and access, then retry.",
      {}, { authorType: "system", clientRequestId,
        presentation: systemNoticePresentation({ tone: "warning", title: "Additional repository pending" }) });
  });
}

function isLocalDiskFullError(error: unknown): boolean {
  for (let cause = error, depth = 0; cause && depth < 4; cause = (cause as { cause?: unknown }).cause, depth++) {
    const code = (cause as { code?: unknown }).code;
    if (code === "ENOSPC") return true;
    if (cause instanceof Error && /\bENOSPC\b/.test(cause.message)) return true;
  }
  return false;
}

/** Fork: the workspace without its missing save. It stands on the next older one of the same folder that the store still has. Without
 * one it has no save, but only when the store has another folder of the company or when a person's Retry goes on without this one.
 * `person_decides`: nothing proves the store to be the right one. `many_at_once`: too many folders have lost their newest save
 * within the hour, and a person decides as well. `as_before`: the object is there after all, or the run is being
 * stopped or lost, and nothing is given up. */
async function withoutMissingSave(input: { db: Db; workspace: Workspace; runId: string; issueId?: string | null; lease: EnvironmentLease; storage?: StorageService },
  authority: RemoteWorkspaceAuthority, saved: NonNullable<Awaited<ReturnType<typeof getWorkspaceSnapshot>>>, directory: string) {
  const { companyId, objectKey } = saved, storage = input.storage ?? getStorageService();
  if (await isThereAfterAll(storage, saved)) return "as_before";
  const passedOver: string[] = [], older = await findOlderSave(input.db, storage, saved, passedOver);
  const askedByPerson = await askedByRetry(input.db, { companyId, runId: input.runId, snapshotId: saved.id });
  const decided = older !== null || askedByPerson || await hasAnotherFolder(input.db, storage, saved);
  // All this takes a while. Somebody can have brought the object back meanwhile, or have stopped the run.
  if ((await storage.headObject(companyId, objectKey)).exists) return "as_before";
  if (!decided) {
    await recordMissingSave(input.db, { companyId, workspaceId: input.workspace.id, runId: input.runId, snapshotId: saved.id, epoch: authority.epoch, objectKey, setAside: false, ...(passedOver.length ? { passedOver } : {}) });
    return "person_decides";
  }
  const answer = await input.db.transaction(async tx => {
    await lockWorkspaceRunParents(tx, companyId, input.runId, input.issueId);
    return setMissingSaveAside(tx, { workspace: input.workspace, authority, runId: input.runId, directory, objectKey, older, passedOver, lease: input.lease, askedByPerson });
  });
  if (answer === "many_at_once") logger.error({ companyId, workspaceId: input.workspace.id, runId: input.runId, snapshotId: saved.id },
    "Many saved workspaces are missing in the store within an hour, so this task waits for a person's Retry. Check whether the storage settings were changed");
  return answer;
}

export async function prepareRemoteWorkspace(input: {
  db: Db; workspace: Workspace & Pick<typeof executionWorkspaces.$inferSelect, "providerRef">;
  runId: string; issueId?: string | null; lease: EnvironmentLease; target: AdapterExecutionTarget | null;
  source?: RemoteWorkspaceSource; assertOwned?: () => Promise<void>;
  deferInitialSave?: boolean;
  provisionCommand?: string | null; runtimeProvisionCommand?: string | null; storage?: StorageService;
  buildLeaseMetadata?: (ctx: { lease: EnvironmentLease; remoteRoot: string }) => Record<string, unknown>;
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
  const resumeSetup = awaitingRecoverySetup(input.workspace, initial);
  const initialSetup = !initial.snapshotId || resumeSetup;
  const commands = [initialSetup ? input.provisionCommand : null, input.runtimeProvisionCommand];
  const priorRecipe = initialSetup ? initialRecipe(input.workspace) : null;
  const recovering = priorRecipe?.sealedAt && priorRecipe.epoch !== initial.epoch ? priorRecipe : null;
  const source = input.source ?? initial.source;
  let checkout = source;
  if (recovering) {
    try { checkout = pinnedInitialSource(recovering, source, commands, input.workspace.projectWorkspaceId); }
    catch (error) { return refuseInitialRecovery(input, recovering, initial.epoch, { path: null }, error); }
  }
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
  // Fork: this folder's save was missing. Its repositories are fetched again, and one that refuses doesn't stop the start.
  const missingSave = currentMissingSave(input.workspace.metadata), missing = initial.snapshotId ? null : missingSave;
  const refused = new Set(missing || !missingSave?.refused.includes(".") ? [] : ["."]);
  const leaveOut = (repositoryPath: string) => (error: unknown) => {
    if (!missingSave || !isRemoteWorkspaceCloneRefusedError(error)) throw error;
    refused.add(repositoryPath);
  };
  // This call made the standard folder (no repositories), so its first version is known without a capture.
  let createdStandardFolder = false;
  // Where the restore spent its time and the storage requests it sent.
  const restoreTiming = newWorkspaceSnapshotStorageTiming();
  const hasRetainedRecoveredFiles = Array.isArray(input.workspace.metadata?.remoteWorkspaceRecoveredFiles)
    && input.workspace.metadata.remoteWorkspaceRecoveredFiles.length > 0;
  let retiredOperationIds: ReadonlySet<string> = new Set();
  const sourceRepositories = checkout.repositories ?? [];
  // Only a fresh Git folder: never a recovery, a migration, a restored save or a kept folder, nor one that takes a missing save's place:
  // its repositories go back to the pushed branch, and one that refuses is left out.
  const stagingRoot = `${remoteRoot}.staging-${randomUUID()}`;
  const beforeClone = async (): Promise<void> => {
    await input.assertOwned?.();
    if (early?.failed) throw new RepositoryCloneStopped("remote_workspace_preparation_stopped");
  };
  let earlyGitAuth: ReturnType<typeof createRemoteWorkspaceGitAuth> | undefined;
  const early = !sameAllocation && !initial.snapshotId && !recovering && !migration && !missingSave && initial.source.kind === "git" && sourceRepositories.length
    ? earlyRepositoryClones(sourceRepositories, stagingRoot, (repository, stagedPath) =>
      measureRunPhase("workspace.remote.repositories_early", async () => {
        const resolveGitAuth = await (earlyGitAuth ??= createRemoteWorkspaceGitAuth(input.db, input.workspace.companyId, input.runId));
        await prepareRemoteRepository({ target, remoteCwd: stagedPath, repoUrl: repository.repoUrl, ref: repository.ref,
          pinnedCommit: repository.pinnedCommit, resolveGitAuth, beforeClone });
      })) : null;
  // Every started clone has settled before this attempt's own staging folder goes. Removal is best effort: a
  // command that timed out can still write there, and what is left has a name no later attempt uses.
  const finishEarlyClones = async () => {
    if (!early) return;
    early.close();
    await early.settle();
    if (early.clones.length) await removeRemoteRepositoryStaging(target, stagingRoot).catch(error =>
      logger.warn({ err: error, runId: input.runId, workspaceId: input.workspace.id }, "Repository staging folder could not be removed"));
  };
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
      let step: RemoteWorkspaceRestoreStep = "snapshot_lookup", saved: Awaited<ReturnType<typeof getWorkspaceSnapshot>> = null;
      try {
        const retiredCheckPromise = migration === null && !initial.dirty
          ? measureRunPhase("workspace.remote.retired_check", () => isRetiredOwnAllocation(input.db, input.workspace, input.lease, remoteRoot, initial.epoch))
          : Promise.resolve(false);
        retiredCheckPromise.catch(() => undefined);
        const snapshot = await measureRunPhase("workspace.remote.snapshot_lookup", () => getWorkspaceSnapshot(input.db, { companyId: input.workspace.companyId, workspaceId: input.workspace.id, snapshotId: initial.snapshotId! }));
        if (!snapshot) throw new Error("remote_workspace_snapshot_missing");
        saved = snapshot;
        step = "snapshot_download";
        const scratch = await mkdtemp(path.join(os.tmpdir(), "pc-workspace-restore-"));
        try {
          const archivePath = path.join(scratch, "workspace.pcws");
          const downloadPromise = measureRunPhase("workspace.remote.snapshot_download", () => loadWorkspaceSnapshotArchive({ storage: input.storage ?? getStorageService(), reference: snapshot, targetPath: archivePath,
            temporaryParent: scratch, timing: restoreTiming }));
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
        } finally { await rm(scratch, { recursive: true, force: true }).catch(() => undefined); }
      } catch (caught) {
        let error = caught;
        // Cancellation keeps its own handling, as do lookup refusals.
        if ((error instanceof Error && error.name === "AbortError") || (error instanceof HttpError && step === "snapshot_lookup")) throw error;
        // Storage reports a missing saved object as 404. Retrying cannot restore it.
        const objectMissing = error instanceof HttpError && step === "snapshot_download" && error.status === 404;
        if (objectMissing && saved) {
          // Fork: the key is without the prefix in the storage settings.
          logger.warn({ companyId: saved.companyId, workspaceId: input.workspace.id, runId: input.runId, snapshotId: saved.id, objectKey: saved.objectKey },
            "The store answers that a saved workspace object is not there");
          // Fork: the folder's next older save takes its place. Without one the folder is made anew, as a first one, when the store
          // proves that only this folder is gone. When it finds no other folder either, a person decides: Retry goes on without this save.
          const answer = target.transport === "sandbox" && !migration && !initial.dirty
            ? await withoutMissingSave(input, initial, saved, path.posix.basename(remoteRoot)).catch((failure: unknown) => { error = failure; return "no_answer" as const; }) : "as_before";
          if (typeof answer !== "string") return prepareRemoteWorkspace({ ...input, workspace: answer });
          if (answer !== "no_answer") {
            const gone = new RemoteWorkspaceRestoreError(step, false, new Error(REMOTE_WORKSPACE_SAVE_MISSING));
            if (answer !== "as_before") gone.message = offerRetryWithout(gone.message, initial.snapshotId!, answer === "many_at_once",
              await lookedBefore(input.db, { companyId: saved.companyId, workspaceId: input.workspace.id, runId: input.runId, issueId: input.issueId, snapshotId: saved.id }));
            throw gone;
          }
        }
        // Fork: the folder's sandbox, if it still has one, is the only place left with all its files. The record keeps it there (sandbox-removal-saves.fork.ts).
        if (error instanceof Error && error.message === BASE_INVALID && saved?.base) await recordLostBase(input.db, { companyId: saved.companyId, workspaceId: input.workspace.id,
          runId: input.runId, epoch: initial.epoch, base: saved.base })
          .catch((failure: unknown) => logger.warn({ err: failure, runId: input.runId }, "The loss of a workspace save's base could not be recorded"));
        // Server /tmp exhaustion during snapshot download is not a storage provider outage
        // and retrying into the same full /tmp will fail again.
        if (step === "snapshot_download" && isLocalDiskFullError(error)) {
          throw new RemoteWorkspaceRestoreError(
            step,
            false,
            Object.assign(new Error("remote_workspace_host_disk_full"), { cause: error, code: "ENOSPC" }),
          );
        }
        // A missing saved version cannot be fixed by retrying. Otherwise a retry
        // is offered only while this run still owns the same unchanged, clean
        // saved version; a failed restore never publishes over existing files.
        // A sandbox refusal that names its reason (an occupied folder, a changed
        // owner, a rejected archive) repeats on retry, so it goes to the board.
        // A full disk on a reused sandbox leaves reuse, so the retry gets a new sandbox.
        let retryable = false;
        const movedOffFullSandbox = step === "sandbox_restore" && isRemoteWorkspaceRestoreDiskFull(error)
          && await retireFullReusableSandbox(input.db, input.lease, input.runId);
        // So does a save that can't be put together from its two parts: it is refused by name, and never replaced by an empty folder.
        const refused = error instanceof Error && (/ (?:reason|archive)=[a-z_]+/.test(error.message) || isUnresolvableDelta(error)) && !movedOffFullSandbox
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
        const folderSource = recovering ? checkout : missing && initial.source.kind === "git" ? { ...initial.source, branchMode: "create" as const } : initial.source;
        const prepareFolder = async (source: RemoteWorkspaceSource) => prepareRemoteWorkspaceDirectory({ target, remoteCwd: remoteRoot, source,
          preparationIdentity,
          ...(missing && source.kind === "git" ? { pushedBranch: missing.branches["."] ?? source.branchName ?? undefined } : {}),
          reportCreated: initialWorkspaceSeedEnabled() && target.transport === "sandbox" && migration === null
            && initial.source.kind === "empty" && !initial.source.repositories?.length,
          onCloneRequired: () => early?.start(),
          resolveGitAuth: await createRemoteWorkspaceGitAuth(input.db, input.workspace.companyId, input.runId) });
        createdStandardFolder = await measureRunPhase("workspace.remote.directory_prepare", () => prepareFolder(folderSource).catch(error => {
          leaveOut(".")(error);
          return prepareFolder({ kind: "empty" });
        })) === true;
        early?.close();
      } catch (error) {
        early?.stop();
        await finishEarlyClones();
        if (recovering) return refuseInitialRecovery(input, recovering, initial.epoch, { path: "." }, error);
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
  const additions: NonNullable<RemoteWorkspaceSource["repositories"]> = [];
  if (sourceRepositories.length) {
    await measureRunPhase("workspace.remote.repositories", async () => {
      try {
        const resolveGitAuth = await createRemoteWorkspaceGitAuth(input.db, input.workspace.companyId, input.runId);
        const preparable = early ? sourceRepositories.slice(0, await early.preparable()) : sourceRepositories;
        // Fork: recovery prepares pinned repositories one at a time; a fresh workspace keeps the four-way ceiling.
        await prepareRepositoriesBounded(preparable, recovering ? 1 : REMOTE_REPOSITORY_PREPARE_CONCURRENCY, async (repository, index) => {
          // Done, failed, still running and never started stay apart: only a repository that was never started is cloned here.
          const staged = early?.clones[index];
          const failure = await staged?.settled;
          if (failure) throw failure.error;
          await input.assertOwned?.();
          // Only repositories already owned by the saved authority may rely on the
          // archive when their old local origin was intentionally omitted. New source
          // descriptors still follow normal acquisition and origin verification.
          const pin = recovering && recoveryPin(recovering, repository);
          // A new project can be unavailable independently of the recorded sources.
          // Do not let it prevent the replacement's first verified publication.
          if (recovering && !pin) return;
          const prepare = (again: MissingSave | null) => prepareRemoteRepository({ target, remoteCwd: remoteWorkspaceRepositoryPath(remoteRoot, repository),
            repoUrl: repository.repoUrl, ref: repository.ref, pinnedCommit: again ? undefined : repository.pinnedCommit,
            restoreBranch: pin?.branch, pushedBranch: again?.branches[repository.relativePath], stagedClone: staged?.path,
            ...(early ? { beforeClone } : {}),
            savedArchive: !again && isSavedWorkspaceRepository(input.workspace, initial, repository),
            resolveGitAuth });
          // Fork: it was added after the older save that this folder came from.
          const fetchedAgain = missingSave?.older?.snapshotId === initial.snapshotId && !isSavedWorkspaceRepository(input.workspace, initial, repository) ? missingSave : null;
          await prepare(missing ?? fetchedAgain).catch(error => {
            if (missingSave?.older?.snapshotId !== initial.snapshotId || !isRepositoryNotInSaveError(error)) throw error;
            return prepare(missingSave);
          }).catch(error => {
              if (recovering && pin) return refuseInitialRecovery(input, recovering, initial.epoch, { path: repository.relativePath }, error);
              leaveOut(repository.relativePath)(error);
            });
        }, early?.stop);
        if (recovering) for (const repository of sourceRepositories) {
          if (!recoveryPin(recovering, repository)) additions.push(repository);
        }
      } finally { await finishEarlyClones(); }
    });
  }
  if (missingSave) await recordFetchedRepositories(input.db, input.workspace, { refused, heads: missing
    // A main repository that refused isn't in the folder. The others are, and are named as well.
    ? await inspectInitialRepositories(target, remoteRoot, { ...(refused.has(".") ? { kind: "empty" as const } : initial.source),
      repositories: sourceRepositories.filter(repository => !refused.has(repository.relativePath)) }, input.workspace.projectWorkspaceId) : null });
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
            attachPreservedRemoteWorkspaceSnapshots({ ...scope, runId: input.runId, workspaceId: input.workspace.id }),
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
  const eligible = input.deferInitialSave && target.transport === "sandbox" && initial.epoch === 1 && !initial.location
    && !initial.snapshotId && !priorRecipe && !migration && !recoveredFiles.length && !input.workspace.metadata?.remoteWorkspaceRecoverySourceRunIds
    && input.workspace.metadata?.workspaceFilesUnavailable === undefined;
  const checked = eligible || (recovering && !resumeSetup)
    ? await inspectInitialRepositories(target, remoteRoot, source, input.workspace.projectWorkspaceId, recovering) : null;
  if (recovering && !resumeSetup) {
    const mismatch = checkoutMismatch(recovering, checked);
    if (mismatch) return refuseInitialRecovery(input, recovering, initial.epoch, { path: mismatch.path });
  }
  const prepared = await measureRunPhase("workspace.remote.commit", () => input.db.transaction(async tx => {
    const lockedRun = await lockWorkspaceRunParentsWithProfile(
      tx,
      input.workspace.companyId,
      input.runId,
      input.issueId,
    );
    const taskId = lockedRun.issueId;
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
    // Fork: preparing the same writer again on the exact locked allocation
    // must not erase its original baseline. Never infer one from dirty files.
    const original = readUnchangedBaseline(workspace.metadata);
    const samePreparation = initial.dirty && current.dirty && current.location && original && !original.releasedAt
      && original.epoch === authority.epoch && original.runId === input.runId && original.snapshotId === initial.snapshotId;
    // Fork: a folder whose save was missing holds only what the next start fetches again, until something is written to it.
    const unchangedBaseline: UnchangedBaseline | undefined = (initial.snapshotId || missing) && (!initial.dirty || samePreparation) && migration === null
      && current.snapshotId === initial.snapshotId && recoveredFiles.length === 0
      && (missing !== null || ((input.source ?? initial.source).repositories ?? []).every(repository => isSavedWorkspaceRepository(input.workspace, initial, repository)))
      ? { schema: UNCHANGED_BASELINE_SCHEMA, epoch: authority.epoch, runId: input.runId, snapshotId: initial.snapshotId } : undefined;
    const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.id, input.lease.id),
      eq(environmentLeases.companyId, workspace.companyId))).for("update");
    if (!lease || lease.status !== "active" || lease.environmentId !== input.lease.environmentId
      || lease.providerLeaseId !== authority.location!.providerLeaseId || lease.heartbeatRunId !== input.runId
      || (lease.executionWorkspaceId && lease.executionWorkspaceId !== workspace.id)) throw new Error("remote_workspace_lease_changed");
    const extraLeaseMetadata = input.buildLeaseMetadata?.({ lease: lease as EnvironmentLease, remoteRoot }) ?? {};
    const [savedLease] = await tx.update(environmentLeases).set({
      metadata: { ...lease.metadata, remoteCwd: remoteRoot, remoteWorkspaceId: workspace.id, ...extraLeaseMetadata },
      updatedAt: new Date(),
    }).where(eq(environmentLeases.id, lease.id)).returning();
    const recipe = eligible && checked && taskId && !current.location && !current.dirty && !current.snapshotId
      && workspace.status === "active" && workspace.mode === "isolated_workspace" && !workspace.metadata?.[INITIAL_RECIPE]
      ? newInitialRecipe(workspace, taskId, authority, checked, commands) : null;
    const [savedWorkspace] = await tx.update(executionWorkspaces).set({ cwd: remoteRoot, providerRef: remoteRoot,
      metadata: { ...workspace.metadata, remoteWorkspace: authority, [UNCHANGED_BASELINE_KEY]: unchangedBaseline,
        ...(recipe ? { [INITIAL_RECIPE]: recipe } : {}),
        // A live copy names the run it is shown to; the next preparation retires
        // it once that run has succeeded. Retired records stay so a sandbox
        // restored from an older save is cleaned up too.
        ...(recoveredFiles.length || workspace.metadata?.remoteWorkspaceRecoveredFiles !== undefined
          ? { remoteWorkspaceRecoveredFiles: recoveredFiles.map(item => item.retired ? item : { ...item, presentedToRunId: input.runId }) } : {}) },
      updatedAt: new Date() }).where(eq(executionWorkspaces.id, workspace.id)).returning();
    const runReference = reference(workspace.id, authority, "prepared");
    const issueId = await persistRunReference(tx, workspace.companyId, input.runId, runReference, lockedRun);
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
    const provision = (steps: typeof commands) => measureRunPhase("workspace.remote.provision", () => provisionRemoteWorkspace({
      db: input.db, companyId: input.workspace.companyId, workspaceId: input.workspace.id,
      runId: input.runId, epoch: initial.epoch, remoteCwd: remoteRoot, target, assertOwned: input.assertOwned, commands: steps }));
    // A snapshot retry skips project setup, so checkpoint its effects with the
    // originals. Per-run setup must instead see every checkout, at journal index 1.
    if (resumeSetup && !additions.length) throw new Error("remote_workspace_provision_unverified");
    if (!resumeSetup) await provision(additions.length ? [input.provisionCommand] : commands);
    if (!initial.snapshotId) {
      const pending = initialRecipe(prepared.workspace);
      const reprovisioned = commands.some(command => command?.trim());
      const mismatch = pending && reprovisioned
        ? await provisionedCheckoutMismatch(pending, target, remoteRoot, source, input.workspace.projectWorkspaceId) : null;
      if (recovering && mismatch) await refuseInitialRecovery(input, recovering, initial.epoch, mismatch);
      if (pending && !pending.sealedAt && recipeOwnsSource(pending, readRemoteWorkspaceAuthority(prepared.workspace.metadata)!)) {
        await input.assertOwned?.();
        prepared.workspace = await sealInitialRecipe(input.db, pending, !mismatch);
        const sealed = initialRecipe(prepared.workspace);
        if (sealed) {
          startInitialSave(input.db, sealed, target, prepared.lease);
          return prepared;
        }
      } else if (pending?.sealedAt && recipeOwnsSource(pending, readRemoteWorkspaceAuthority(prepared.workspace.metadata)!)) {
        // The candidate is durable. A retry must not publish a dirty root as a pristine save.
        return prepared;
      }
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
    }
    if (initialSetup) {
      if (recovering && additions.length) {
        const acquired: typeof additions = [];
        for (const repository of additions) {
          try {
            // Publish the complete checkout set and any setup output together.
            const { pinnedCommit } = await prepareRemoteWorkspaceRepository({ ...input, workspace: prepared.workspace,
              lease: prepared.lease, target, repository, deferSave: true });
            acquired.push({ ...repository, pinnedCommit });
          } catch (error) {
            if (error instanceof Error && error.name === "AbortError") throw error;
            await input.assertOwned?.();
            await reportPendingRepository(input, recovering, initial.epoch);
            throw new Error("Additional repository pending. Check the branch and access, then retry.",
              { cause: pendingRepositoryCause(error) });
          }
        }
        if (input.runtimeProvisionCommand?.trim()) await provision([null, input.runtimeProvisionCommand]);
        await saveRemoteWorkspace({ ...input, workspace: prepared.workspace, lease: prepared.lease, target,
          assertOwned: input.assertOwned ?? (async () => undefined), boundary: RECOVERED_REPOSITORIES, repositories: acquired });
      }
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

/** Whether the server recorded that a turn of this run began. A run can also end without one, such as one that only pauses a goal. */
async function runBeganTurn(db: Db, companyId: string, runId: string) {
  const [turn] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    inArray(heartbeatRunEvents.eventType, [...PROVIDER_TURN_ACCEPTED_EVENT_TYPES]))).limit(1);
  return turn !== undefined;
}

export async function saveRemoteWorkspace(input: {
  db: Db; workspace: Workspace; runId: string; lease: EnvironmentLease; target: AdapterExecutionTarget | null;
  assertOwned: () => Promise<void>; storage?: StorageService; boundary?: string;
  /** The repair's proof applies only to a capture begun under this owner. */
  recoveryCapture?: boolean;
  repositories?: NonNullable<RemoteWorkspaceSource["repositories"]>;
  /** Check physical exit outside the transaction, then the exact Stop binding under the publication locks. */
  stoppedWriter?: { assertQuiet: () => Promise<void>; assertBinding: (tx: Db) => Promise<void> };
  /** Offered only by preparation for a folder it just made; elected only when this call creates generation 1. */
  initialSeed?: InitialWorkspaceSeed;
  /**
   * Passed only where a run ends in the ordinary way: that save may be compressed. Without it a save has the first
   * format, as a recovery's and a stopped writer's always do.
   */
  ordinaryRunEnd?: boolean;
  /** Receives what the save measures, also when it fails. */
  timing?: RemoteWorkspaceSaveTiming;
}) {
  const saveStarted = performance.now();
  const target = requireRemoteWorkspaceTarget(input.target), boundary = input.boundary ?? "final";
  const expected = readRemoteWorkspaceAuthority(input.workspace.metadata);
  if (!expected?.location || expected.location.providerLeaseId !== input.lease.providerLeaseId || expected.location.leaseId !== input.lease.id) throw new Error("remote_workspace_save_binding_mismatch");
  if (!expected.snapshotId || awaitingRecoverySetup(input.workspace, expected)) {
    await joinInitialSave(input, expected);
    // A failed replacement may reach recovery or finalization under a different boundary.
    // Never let those callers publish the branch tip that preparation already refused.
    const recipe = initialRecipe(input.workspace);
    if (recipe?.sealedAt && recipe.epoch !== expected.epoch) {
      await input.assertOwned();
      const mismatch = await provisionedCheckoutMismatch(recipe, target, expected.location.remoteCwd, expected.source,
        input.workspace.projectWorkspaceId);
      if (mismatch) await refuseInitialRecovery(input, recipe, expected.epoch, mismatch);
    }
  }
  await input.assertOwned();
  const storage = input.storage ?? getStorageService(), folder = { companyId: input.workspace.companyId, workspaceId: input.workspace.id };
  const rule = deltaRule(folder.companyId, [expected.source, { repositories: input.repositories },
    (input.workspace.metadata?.remoteWorkspaceSnapshotRepositories ?? {}) as { repositories?: NonNullable<RemoteWorkspaceSource["repositories"]> }]);
  const asking = { ...folder, db: input.db, storage, runId: input.runId, epoch: expected.epoch };
  // A recovery's capture, a stopped writer and a machine of one's own save whole, as before.
  const mayLeaveOut = rule && !rule.sizesOnly && target.transport === "sandbox" && !input.recoveryCapture && !input.stoppedWriter ? rule : null;
  const trial: Trial | null = mayLeaveOut?.mode === "beside" ? { leftMs: TRIAL_LIMIT_MS } : null;
  const offered = mayLeaveOut && expected.snapshotId ? await findDeltaBase(asking, mayLeaveOut, expected.snapshotId, trial) : null;
  const invocationId = randomUUID();
  const owner = { [invocationId]: currentControllerProcessStamp() };
  liveSaveInvocationIds.add(invocationId);
  const reserved = await input.db.transaction(async tx => {
    const issueId = await lockWorkspaceRunParents(tx, input.workspace.companyId, input.runId);
    const workspace = await currentWorkspace(tx, input.workspace.companyId, input.workspace.id);
    const current = readRemoteWorkspaceAuthority(workspace.metadata);
    if (!current || current.epoch !== expected.epoch || (current.writerRunId !== input.runId && current.dirty)) throw new Error("remote_workspace_authority_changed");
    await input.stoppedWriter?.assertBinding(tx as unknown as Db);
    // A writer that ended without changing its files keeps its saved version.
    // A stopped SSH writer that reached the provider always needs the full capture.
    if (boundary === "final" && !input.stoppedWriter && !input.recoveryCapture && !offered?.lost) {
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
    // A failed finalizer can leave both an immutable sandbox archive and an
    // uploaded snapshot. Neither proves what was on disk after the stop. Move
    // the unfinished boundary aside under the writer lock; normal retirement
    // still owns its staging, and even an older server will take a fresh final.
    if (input.recoveryCapture) {
      if (!current.dirty || current.writerRunId !== input.runId || !sameExportLocation(current.location, expected.location!))
        throw new Error("remote_workspace_authority_changed");
      await tx.update(workspaceOperations).set({ metadata: sql`jsonb_set(${workspaceOperations.metadata}, '{boundary}',
        to_jsonb('interrupted:' || ${workspaceOperations.id}::text))` }).where(and(
        eq(workspaceOperations.companyId, workspace.companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id),
        eq(workspaceOperations.heartbeatRunId, input.runId), eq(workspaceOperations.phase, "remote_workspace_snapshot"),
        inArray(workspaceOperations.status, ["running", "pending", "failed"]),
        sql`${workspaceOperations.metadata}->>'boundary' in ('final', 'recovery_before_stop')`,
        sql`${workspaceOperations.metadata}->>'epoch' = ${String(current.epoch)}`));
    }
    const [previous] = await tx.select().from(workspaceOperations).where(and(eq(workspaceOperations.companyId, workspace.companyId),
      eq(workspaceOperations.executionWorkspaceId, workspace.id), eq(workspaceOperations.heartbeatRunId, input.runId),
      eq(workspaceOperations.phase, "remote_workspace_snapshot"), sql`${workspaceOperations.metadata}->>'boundary' = ${boundary}`,
      sql`${workspaceOperations.metadata}->>'epoch' = ${String(current.epoch)}`,
      // A save that names a base is taken up again, but not once the cleanup has ended it. Then the row stays as it is, and the run
      // saves in a row of its own. A stopped writer still saves once for each boundary.
      input.stoppedWriter ? undefined : sql`(${workspaceOperations.status} = 'succeeded' or not exists (select 1 from execution_workspace_snapshots begun
        where begun.company_id = ${workspaceOperations.companyId} and begun.execution_workspace_id = ${workspaceOperations.executionWorkspaceId}
          and begun.source_operation_id = ${workspaceOperations.id} and begun.status not in ('committed', 'superseded', 'pending', 'uploaded')
          and begun.base_snapshot_id is not null))`,
    )).orderBy(sql`case when ${workspaceOperations.metadata}->>'generation' ~ '^[0-9]+$'
      then (${workspaceOperations.metadata}->>'generation')::numeric end desc nulls last`).limit(1).for("update");
    if (previous) {
      if (previous.issueId !== issueId) throw new Error("remote_workspace_run_binding_changed");
      if (object(previous.metadata?.retiredSave).schema === RETIRED_SAVE_SCHEMA) throw new Error("remote_workspace_snapshot_retired");
      // A stopped writer's save runs once per boundary. An earlier one that did not publish was rejected or
      // abandoned, and its capture or upload can predate later writes: never reuse it.
      if (input.stoppedWriter && previous.status !== "succeeded") throw new Error("remote_workspace_stopped_save_unpublished");
      const work = readSaveWork(previous.metadata);
      // A retry of a failed save reopens that boundary's operation.
      const reopened = previous.status === "failed" ? { status: "running", finishedAt: null, exitCode: null } : {};
      const [registered] = await tx.update(workspaceOperations).set({ ...reopened, metadata: { ...previous.metadata,
        saveWork: { schema: SAVE_WORK_SCHEMA, activeIds: [...(work?.activeIds ?? []), invocationId],
          unknown: work?.unknown ?? true, quiescedAt: null, owners: { ...(work?.owners ?? {}), ...owner } } }, updatedAt: new Date() })
        .where(eq(workspaceOperations.id, previous.id)).returning();
      return { kind: "registered" as const, operation: registered! };
    }
    // The fresh writer already reserved its first generation before dispatch. Claim that same
    // operation once, under the ordinary workspace lock. Staging is never proof of saved bytes:
    // the boundary performs the entire capture and verification itself, even after a restart.
    const recipe = !current.snapshotId ? initialRecipe(workspace) : null;
    if (recipe?.operationId && recipeOwnsSource(recipe, current)) {
      // Retention can have retired an unused pending reservation. Never reopen a deleted
      // generation: in that case reserve the next number below, from the same held source.
      const [candidate] = await tx.select({ id: workspaceOperations.id, metadata: workspaceOperations.metadata,
        status: workspaceOperations.status, startedAt: workspaceOperations.startedAt, issueId: workspaceOperations.issueId,
      }).from(workspaceOperations).innerJoin(executionWorkspaceSnapshots, and(
        eq(executionWorkspaceSnapshots.companyId, workspace.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id),
        eq(executionWorkspaceSnapshots.sourceOperationId, workspaceOperations.id), eq(executionWorkspaceSnapshots.status, "pending"),
      )).where(and(eq(workspaceOperations.companyId, workspace.companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id),
        eq(workspaceOperations.id, recipe.operationId), eq(workspaceOperations.phase, INITIAL_RESERVATION),
        eq(workspaceOperations.heartbeatRunId, input.runId))).for("update");
      if (candidate) {
        if (!recipe.sealedAt || recipe.issueId !== issueId || candidate.issueId !== issueId || candidate.metadata?.epoch !== current.epoch
          || !sameExportLocation(current.location, expected.location!)) throw new Error("remote_workspace_authority_changed");
        const [claimed] = await tx.update(workspaceOperations).set({ phase: "remote_workspace_snapshot", status: "running",
          startedAt: new Date(), finishedAt: null, updatedAt: new Date(), metadata: {
            boundary, epoch: current.epoch, generation: 1, parentSnapshotId: null,
            initialStage: { ...candidate.metadata, status: candidate.status, startedAt: candidate.startedAt.toISOString() },
            saveWork: { schema: SAVE_WORK_SCHEMA, activeIds: [invocationId], unknown: false, quiescedAt: null, owners: owner },
            exportCleanup: { ...current.location, state: "pending" },
          } }).where(and(eq(workspaceOperations.id, candidate.id), eq(workspaceOperations.companyId, workspace.companyId))).returning();
        return { kind: "registered" as const, operation: claimed! };
      }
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
      metadata: { boundary, epoch: current.epoch, parentSnapshotId: current.snapshotId, generation,
        saveWork: { schema: SAVE_WORK_SCHEMA, activeIds: [invocationId], unknown: false, quiescedAt: null, owners: owner },
        // An elected seed makes no export on the sandbox, so there is nothing to clean.
        exportCleanup: { ...current.location, state: elect ? "cleaned" : "pending" },
        ...(elect ? { initialSeed: input.initialSeed } : {}) },
    }).returning();
    // Chosen and named here, under the workspace's lock: nothing can delete the base from now on, and no newer whole save can come between.
    const due = Boolean(mayLeaveOut && offered?.named && (offered.base || trial) && current.snapshotId === expected.snapshotId
      && await chooseDeltaBase(tx, folder, mayLeaveOut, expected.snapshotId!, offered.named)), base = due ? offered!.base : null;
    if (base && mayLeaveOut?.mode === "on") await beginWorkspaceSnapshot(tx as unknown as Db, { ...folder, operationId: created!.id, runId: input.runId,
      parentSnapshotId: current.snapshotId, generation, epoch: current.epoch, baseSnapshotId: base.id });
    return { kind: "registered" as const, operation: created!, base, due };
  }).catch(error => { liveSaveInvocationIds.delete(invocationId); throw error; });
  if (reserved.kind === "unchanged") { liveSaveInvocationIds.delete(invocationId); return reserved.saved; }
  const { operation } = reserved;
  type Captured = Awaited<ReturnType<typeof captureRemoteWorkspaceArchive>>;
  let captured = null as (Captured & { whole?: () => Promise<Captured>; beside?: () => Promise<Captured>; deltaMs?: number; noDelta?: string }) | null;
  let publicationScratch: string | undefined;
  let failure: { code: string; cause?: string } | undefined;
  const timing: RemoteWorkspaceSaveTiming & { startedAt: number } = Object.assign(input.timing ?? {}, { startedAt: saveStarted });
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
    let existingUpload = snapshot.status === "uploaded" ? await getWorkspaceSnapshot(input.db, { companyId: input.workspace.companyId,
      workspaceId: input.workspace.id, snapshotId: snapshot.id }) : null;
    if (existingUpload) timing.reusedUpload = true;
    const seed = operation.metadata?.initialSeed === undefined ? null : readInitialWorkspaceSeed(operation.metadata.initialSeed);
    if (seed) { timing.initialSeed = true; timing.byteSize = seed.byteSize; timing.entries = seed.entries; }
    const storageTiming = timing.storage ??= newWorkspaceSnapshotStorageTiming();
    // An archive identical to the committed parent is not saved again. Decide that from the
    // sandbox's capture receipt, before the archive is downloaded; the same check runs either way.
    // The decision belongs to the receipt it was made for: a capture that returns a different archive is checked again.
    let unchanged: Awaited<ReturnType<typeof findUnchangedWorkspaceSnapshot>> = null, unchangedFor: string | null = null;
    const findUnchanged = async (receipt: { manifestDigest: string; sha256: string; byteSize: number }) => {
      unchangedFor = `${receipt.manifestDigest}:${receipt.sha256}:${receipt.byteSize}`;
      if (offered?.lost) return unchanged = null; // Nothing may go on from a save that the store has lost, also when the folder is the same.
      return unchanged = await findUnchangedWorkspaceSnapshot({ db: input.db, storage, snapshot, manifestDigest: receipt.manifestDigest,
        archiveSha256: receipt.sha256, archiveBytes: receipt.byteSize, timing: storageTiming,
        ...(mayLeaveOut?.mode === "on" ? { hasSave: (save: WorkspaceSnapshotRef) => hasSave(asking, save) } : {}) });
    };
    const reusable = readSaveWork(operation.metadata)?.unknown === false;
    // Only the server's own record of the parent save can spare this capture a part of its Git checks.
    const checkedGit = existingUpload || seed || !snapshot.parentSnapshotId ? null : await savedWorkspaceGitCheck(input.db, {
      companyId: input.workspace.companyId, workspaceId: input.workspace.id, snapshotId: snapshot.parentSnapshotId });
    // A save that was begun earlier goes on with the base that its row names, if the setting still allows it and the store has it.
    let base = "base" in reserved && reserved.base || null;
    if (snapshot.baseSnapshotId && !base && !existingUpload) {
      const named = mayLeaveOut?.mode === "on" ? (await getWorkspaceSnapshot(input.db, { ...folder, snapshotId: snapshot.baseSnapshotId })) : null;
      if (named && await hasSave(asking, named)) base = named;
      else await dropWorkspaceSnapshotBase(input.db, { ...folder, snapshotId: snapshot.id });
    }
    const capture = { remoteCwd: expected.location.remoteCwd,
      // Test-only DF1 hook (sandbox-disk-full-fault.ts): the target itself unless a harness armed this save.
      target: sandboxDiskFullFaultTarget(target, { boundary, issueId: operation.issueId, runId: input.runId }), operationId: operation.id, timing, checkedGit,
      compressFiles: input.ordinaryRunEnd === true && loadRemoteWorkspaceSnapshotCompression()
        && await runBeganTurn(input.db, input.workspace.companyId, input.runId) };
    captured = existingUpload ? null : seed ? await materializeInitialWorkspaceSeed(seed) : await captureRemoteWorkspaceArchive({ ...capture,
      ...(mayLeaveOut ? { delta: { saveId: snapshot.id, base: base && { snapshotId: base.id, manifestDigest: base.manifestDigest }, beside: trial !== null, limitMs: trial ? Math.max(0, Math.floor(trial.leftMs)) : DELTA_LIMIT_MS } } : {}),
      ...(reusable ? { reusesSavedArchive: async receipt => Boolean(await findUnchanged(receipt)) } : {}) });
    let mark: string | undefined; // Fork: what the store calls this save's object.
    const uploadAndRead = async () => {
      await input.assertOwned();
      const uploadStarted = performance.now();
      if (captured && reusable && !captured.whole && unchangedFor !== `${captured.manifestDigest}:${captured.sha256}:${captured.byteSize}`) await findUnchanged(captured);
      if (captured && "archiveBodySkipped" in captured && !unchanged) throw new Error("remote_workspace_snapshot_publication_changed");
      const saved = unchanged ?? await uploadWorkspaceSnapshot({ db: input.db, storage, snapshotId: snapshot.id,
        companyId: input.workspace.companyId, workspaceId: input.workspace.id, archivePath: captured?.archivePath ?? "",
        manifestDigest: existingUpload?.manifestDigest ?? captured!.manifestDigest, timing: storageTiming, stored: etag => { mark = etag; },
        ...(captured ? { expectedArchive: { sha256: captured.sha256, byteSize: captured.byteSize } } : {}) });
      timing.uploadMs = Math.max(0, Math.round(performance.now() - uploadStarted));
      await input.assertOwned();
      const publishStarted = performance.now(), needed = saved.format === DELTA_WORKSPACE_ARCHIVE_FORMAT && !unchanged ? existingUpload?.base ?? base : null;
      let publicationArchive = captured?.archivePath;
      if (!publicationArchive) {
        publicationScratch = await mkdtemp(path.join(os.tmpdir(), "pc-workspace-publication-"));
        publicationArchive = path.join(publicationScratch, "workspace.pcws");
        await loadWorkspaceSnapshotArchive({ storage, reference: needed ? { ...saved, base: needed } : saved, targetPath: publicationArchive });
      }
      const list = await readRemoteWorkspaceArchiveList(publicationArchive, saved.manifestDigest);
      // The base is asked for once more right before the save counts: this server can hold a copy of one that the store has lost.
      if (needed && !await hasSave(asking, needed)) throw new Error(BASE_INVALID);
      return { saved, publishStarted, ...list };
    };
    const { saved, publishStarted, directories: capturedDirectories, folder: size } = await uploadAndRead().catch(async (error: unknown) => {
      if (!isUnresolvableDelta(error)) throw error;
      // The same save starts over whole, once. The sandbox still has the whole archive of the same moment. Only when that is here is the base let go.
      logger.warn({ err: error, ...folder, runId: input.runId, snapshotId: snapshot.id }, "A workspace save could not leave files to its base, so it starts over whole");
      const refused = captured;
      captured = refused?.whole ? await refused.whole() : await captureRemoteWorkspaceArchive(capture);
      await refused?.cleanup();
      await input.assertOwned();
      await dropWorkspaceSnapshotBase(input.db, { ...folder, snapshotId: snapshot.id });
      existingUpload = null;
      return uploadAndRead();
    });
    if (boundary === RECOVERED_REPOSITORIES && !input.repositories?.every(repo => capturedDirectories.has(repo.relativePath))) {
      throw new Error("remote_workspace_repository_missing");
    }
    // A stopped writer's second check is the last step before publication.
    if (input.stoppedWriter) {
      await input.stoppedWriter.assertQuiet();
      await input.assertOwned();
    }
    // What this capture checked belongs to the save that holds the captured files: the new one, or the parent if
    // nothing changed. A parent without this record gets it here, so a quiet task isn't checked again after every rebuild.
    const gitCheck = captured && "gitCheck" in captured && captured.gitCheck && captured.manifestDigest === saved.manifestDigest
      && !(unchanged && isDeepStrictEqual(captured.gitCheck, checkedGit)) ? captured.gitCheck : null;
    // The save's own row says from its first moment what became of its trial, so that none can be missing in the count.
    if (trial) trial.leftMs -= captured?.deltaMs ?? 0;
    const tried = trial && "due" in reserved && reserved.due && !unchanged && (offered?.without ?? captured?.noDelta ?? (captured?.beside ? TRIAL_OPEN : captured?.usedReadOnlyFallback ? "sandbox" : null));
    const at = new Date();
    await input.db.transaction(async tx => {
      await lockWorkspaceRunParents(tx, input.workspace.companyId, input.runId, operation.issueId);
      const workspace = await currentWorkspace(tx, input.workspace.companyId, input.workspace.id);
      const current = readRemoteWorkspaceAuthority(workspace.metadata);
      await input.stoppedWriter?.assertBinding(tx as unknown as Db);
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
        if (gitCheck) await tx.update(executionWorkspaceSnapshots).set({ metadata: withWorkspaceGitCheck(saved.id, gitCheck) })
          .where(and(eq(executionWorkspaceSnapshots.id, saved.id), eq(executionWorkspaceSnapshots.companyId, workspace.companyId)));
      }
      // It wrote nothing, so it doesn't count among the deltas of that base.
      if (unchanged) await dropWorkspaceSnapshotBase(tx, { ...folder, snapshotId: snapshot.id });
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
        : await tx.update(executionWorkspaceSnapshots).set({ status: "committed", updatedAt: at,
          ...(rule ? { metadata: sql`${gitCheck ? withWorkspaceGitCheck(saved.id, gitCheck) : sql`coalesce(${executionWorkspaceSnapshots.metadata}, '{}'::jsonb)`} || ${JSON.stringify({ folder: size, ...(mark ? { [STORE_MARK]: mark } : {}), ...(tried ? { besideResult: trialResult(trial, offered!.named!, tried) } : {}) })}::jsonb` }
            : gitCheck ? { metadata: withWorkspaceGitCheck(saved.id, gitCheck) } : {}) }).where(and(
          eq(executionWorkspaceSnapshots.id, saved.id), eq(executionWorkspaceSnapshots.companyId, workspace.companyId),
          eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id), eq(executionWorkspaceSnapshots.status, "uploaded"),
          eq(executionWorkspaceSnapshots.objectKey, saved.objectKey))).returning({ id: executionWorkspaceSnapshots.id });
      if (!committed) throw new Error("remote_workspace_snapshot_publication_changed");
      await notifyRemoteWorkspaceSnapshots(tx, `workspace:${workspace.id}`);
      if (boundary === "final") {
        await notifyStallGateRelease(tx, workspace.companyId, { workspaceId: workspace.id });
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
      // Only a synchronous preparation still owns an unexposed folder at publication.
      const initialBaseline: UnchangedBaseline | undefined = boundary === "initial" && current.snapshotId === null
        && current.writerRunId === input.runId
        ? { schema: UNCHANGED_BASELINE_SCHEMA, epoch: current.epoch, runId: input.runId, snapshotId: saved.id } : undefined;
      await tx.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, remoteWorkspace: authority,
        remoteWorkspaceSnapshotRepositories: { snapshotId: saved.id, repositories,
          ...(boundary !== RECOVERED_REPOSITORIES && setupPendingAtPublication(workspace, current)
            ? { pendingSetupRunId: input.runId } : {}) },
        ...firstPublication(workspace, current, saved.id, at, boundary === "initial"),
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
      if (snapshot.parentSnapshotId && !unchanged) {
        const [before] = await tx.update(executionWorkspaceSnapshots).set({ status: "superseded",
          deleteAfter: new Date(at.getTime() + loadSupersededSnapshotGraceMs()), updatedAt: at }).where(and(eq(executionWorkspaceSnapshots.id, snapshot.parentSnapshotId),
          eq(executionWorkspaceSnapshots.companyId, workspace.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id))).returning();
        if (rule && before && hasShrunk(size, before.metadata?.folder)) await keepBeforeShrink(tx, before);
      }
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
    if (trial && tried === TRIAL_OPEN && captured?.beside && base) await layDeltaBeside({ ...folder, db: input.db, storage, saveId: saved.id, base, parentId: snapshot.parentSnapshotId!, trial, fetch: captured.beside });
    return { snapshotId: saved.id, generation: saved.generation, sha256: saved.sha256, savedAt: at.toISOString(),
      ...(unchanged ? { unchanged: true as const } : {}) };
  } catch (error) {
    failure = remoteWorkspaceSaveFailure(error);
    const recipe = !expected.snapshotId ? initialRecipe(input.workspace) : null;
    if (recipe?.sealedAt && recipeOwnsSource(recipe, expected)) await reportInitialSaveFailure(input.db, recipe);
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
  /** Fork: the branch recorded for this repository, used only when it is fetched again. */
  pushedBranch?: string | null;
}) {
  input = { ...input, workspace: await input.db.transaction(tx => currentWorkspace(tx, input.workspace.companyId, input.workspace.id)) };
  const authority = readRemoteWorkspaceAuthority(input.workspace.metadata);
  if (!authority?.location || authority.writerRunId !== input.runId || authority.location.leaseId !== input.lease.id
    || authority.location.providerLeaseId !== input.lease.providerLeaseId) throw new Error("remote_workspace_repository_binding_mismatch");
  await input.assertOwned?.();
  const target = requireRemoteWorkspaceTarget(input.target), savedArchive = isSavedWorkspaceRepository(input.workspace, authority, input.repository);
  // Fork: fetched again after its save was missing, it stands where the remote is now. Its old commit may exist nowhere.
  const missingSave = currentMissingSave(input.workspace.metadata), repositoryPath = remoteWorkspaceRepositoryPath(authority.location.remoteCwd, input.repository);
  const resolveGitAuth = input.resolveGitAuth ?? await createRemoteWorkspaceGitAuth(input.db, input.workspace.companyId, input.runId);
  const prepare = (again: boolean) => prepareRemoteRepository({ target, remoteCwd: repositoryPath,
    ...input.repository, ...(again ? { pinnedCommit: undefined, pushedBranch: input.pushedBranch ?? undefined } : {}),
    verifyOnly: input.verifyOnly, savedArchive: savedArchive && !again, resolveGitAuth });
  const result = await prepare(!savedArchive && missingSave !== null).catch(error => {
    // Fork: it was added after the older save that this folder came from.
    if (missingSave?.older?.snapshotId !== authority.snapshotId || !isRepositoryNotInSaveError(error)) throw error;
    return prepare(true);
  });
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
    // Every limit counts the expanded files, so a workspace gets the same answer however its save is stored.
    const expandedBytes = await savedWorkspaceExpandedBytes(storage, saved, input.signal);
    if (expandedBytes > limits.maxArchiveBytes) throw unprocessable("Saved workspace is too large for Files", { code: "too_large" });
    // At most two copies of the pair during download (ciphertext and plaintext, or cache and
    // private copies). Rebuild adds at most the pair's stored size, including rows and notes.
    // Its atomic link costs no copy. The private parts are gone before extraction: only cache,
    // rebuilt archive and expanded files can overlap. Keep the existing allowance for whole saves.
    const pairBytes = saved.byteSize + (saved.base?.byteSize ?? 0);
    const reservation = limits.maxEntries * 16 * 1024 + (saved.format === DELTA_WORKSPACE_ARCHIVE_FORMAT
      ? 2 * pairBytes + Math.max(pairBytes, expandedBytes) : 3 * expandedBytes);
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
      // The restore leaves more of the disk free than the check above, so it can still refuse.
      if (error instanceof Error && error.message === "remote_workspace_archive_no_room_to_expand") {
        throw unprocessable("Insufficient temporary disk space for saved workspace Files", { code: "workspace_unavailable" });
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
