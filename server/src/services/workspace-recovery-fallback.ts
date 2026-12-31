import { currentControllerProcess } from "./controller-process-identity.js";
import { createHash, randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { and, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import {
  agentWakeupRequests, assets, environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns,
  agents, issueAttachments, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, statusDecisionEffects, toolInvocations, workspaceOperations, type Db,
} from "@paperclipai/db";
import { isUuidLike, readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema, type Environment, type EnvironmentLease, type ExecutionReconciliation } from "@paperclipai/shared";
import { createTarballFromDirectory } from "@paperclipai/adapter-utils/sandbox-managed-runtime";
import { boundedErrorFields } from "../lib/bounded-log.js";
import { queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { logger } from "../middleware/logger.js";
import { assertWorkspaceFilePathAllowed } from "./workspace-file-resources.js";
import { getSecretProvider } from "../secrets/provider-registry.js";
import { getStorageService } from "../storage/index.js";
import { adapterExecutionControls } from "./adapter-execution-control.js";
import { persistActivity, publishActivity } from "./activity-log.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { isPendingCleanupInFlight } from "./environment-cleanup-state.js";
import type { EnvironmentRuntimeService } from "./environment-runtime.js";
import { resolveEnvironmentExecutionTarget } from "./environment-execution-target.js";
import { notifyRoutineExecutionStatus } from "./routine-execution-status-notifications.js";
import { isTransientLockContention, retryTransientLockContention } from "./transient-lock-contention.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { hasRecoveredCleanupStopReceipt, hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "./remote-workspace-epoch-abandonment.js";
import { hasStopOnlyCleanup, prepareHistoricalSandboxStopVerification, prepareSandboxStopAndRetain, prepareStoppedSandboxForRecovery, restoreSandboxStopAfterFailedRestart, SANDBOX_ALLOCATION_HOLDER_STATUSES, settleStopOnlyCleanup } from "./sandbox-stop-and-retain.js";
import { refuseCapRetry } from "./native-runtime/cap-start.fork.js";
import { CAP_START_REFUSED } from "./native-runtime/native-tool-call-limit.js";
import { blockedBesideUnreceiptedHold, holdOwnsBlockedStatus } from "./recovery-hold-blocked-status.js";
import { withNativeWorkspaceFinalizationOwnership } from "./native-runtime/native-workspace-finalization-ownership.js";
import { readNativeWorkspaceMigration } from "./native-runtime/native-workspace-migration.js";
import { NATIVE_NO_REPLAY_HOLD_CAUSE, PERMANENT_SOURCE_RETRY_CLASSES, RETAINED_SOURCE_FALLBACK_CHECK_KEY, UNVERIFIABLE_SOURCE_CODES, isRetainedFileHold,
  interruptionOwnsRetiredAttach, RETIRED_ATTACH_DEFERRED, SOURCE_STOP_UNDER_WAY,
  isSupersededWorkspaceExportHold, retainedHoldFallbackEligible } from "./workspace-recovery-fallback-discovery.js";
import { captureReadOnlyWorkspaceArchive, sandboxProviderFailureLabel } from "./remote-workspace-transport.js";
import { restoreRemoteWorkspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { readSystemRecovery, type SystemRecoveryState } from "./system-recovery-state.js";
import { isStoppedOnRequest } from "./acknowledged-native-stop.js";
import { userStopBoundaryAt } from "./run-cancellation.js";
import { personStopPressedAt, savedInputFollowsStops } from "./saved-receipt-authority.js";
import { stopUndecided } from "./native-runtime/crash-start-stop.fork.js";
import { hasNewerIssueRun } from "./native-runtime/native-run-ownership.js";
import { crashDecisionCurrent, NATIVE_PROVIDER_CRASH_HOLD_CAUSE, systemHeldProviderCrashCondition } from "./native-runtime/native-terminal-hold.js";
import { isHeartbeatWakeOnDemandEnabled } from "./heartbeat-policy.js";
import { STOPPED_RUN_INPUT_WAITS_KEY } from "./stopped-run-input-waits.fork.js";
import { readWorkspaceRecovery, verifiedWorkspaceRepairReceipt } from "./workspace-recovery-receipt.js";

/**
 * Automatic fallback for a retained-file hold whose recorded source can never
 * be verified (for example a reusable sandbox chain that crosses tasks). The
 * strict source check stays in force: unverified files are never applied. The
 * task continues from its last committed workspace save instead, and the
 * unverified files are attached to the task when they can still be read.
 */
export const RETAINED_SOURCE_FALLBACK_OUTCOME = "retained_source_unverifiable_continued_from_last_saved" as const;
export const RETAINED_SOURCE_FALLBACK_SCHEMA = "paperclip.retained-source-fallback.v1" as const;
export const SIBLING_WORKSPACE_RECOVERY_SCHEMA = "paperclip.sibling-workspace-recovery.v1" as const;
export const RETAINED_SOURCE_QUARANTINE_PHASE = "workspace_recovery_quarantine";

const terminal = ["failed", "interrupted", "timed_out", "cancelled", "succeeded"];
// A check deferred for a transient reason runs again after this delay, a bounded number of times.
const FALLBACK_RECHECK_MS = 5 * 60_000;
const FALLBACK_MAX_CHECKS = 12;
const outOfScopeReasons = ["not_unverifiable_source_hold", "not_remote_workspace_source"];
const transientReasons = ["writer_active", "workspace_operation_running", "execution_not_stopped", "side_effect_pending",
  "allocation_in_use", "ownership_busy", "fallback_failed", "source_changed", SOURCE_STOP_UNDER_WAY];
const object = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

type Source = { companyId: string; issueId: string; runId: string; actionId: string };
type Ownership = { token: string; assertHeld(): Promise<void> };
type Quarantine = NonNullable<ExecutionReconciliation["retainedSourceFallback"]>["quarantine"];
export type RetainedSourceFallbackResult = { kind: "continued" | "settled" } | { kind: "ineligible"; reason: string };

export function isUnverifiableSourceFailure(failure: SystemRecoveryState["failure"] | null | undefined) {
  return Boolean(failure && (UNVERIFIABLE_SOURCE_CODES as readonly string[]).includes(failure.code)
    && (PERMANENT_SOURCE_RETRY_CLASSES as readonly string[]).includes(failure.retryClass));
}

/** Text the agent receives with its continuation. It names no person who must act. */
export function retainedSourceFallbackNote(input: { runId: string; snapshotId: string | null; quarantine: Quarantine; fromRecipe?: boolean }) {
  const from = input.snapshotId ? `the last saved version of the workspace (snapshot ${input.snapshotId})`
    : input.fromRecipe ? "the exact original repository commits, not the current branch tips" : "the workspace's original source";
  const files = input.quarantine.state === "captured"
    ? `They are attached to this task as ${input.quarantine.filename} (attachment ${input.quarantine.attachmentId}), without secrets, repository metadata or dependency directories. Inspect them and re-apply anything still needed deliberately.`
    : "They could not be read, so they are not available.";
  return `Paperclip could not verify the unsaved file changes of run ${input.runId}, so they were not applied. `
    + `This task continues from ${from}. ${files} Check which work from that run needs redoing. `
    + "Its completed external actions remain recorded and must not be repeated.";
}

async function uncertainExternalAction(db: Db, run: typeof heartbeatRuns.$inferSelect) {
  for (const receipt of Object.values(object(run.resultJson?.apiToolReceipts)).map(object)) {
    let result = object(receipt.result);
    if (receipt.encryptedResult) {
      try {
        result = object(JSON.parse(await getSecretProvider("local_encrypted").resolveVersion({ material: object(receipt.encryptedResult), externalRef: null })));
      } catch { return true; }
    }
    if (receipt.state !== "completed" || result.outcome === "unknown" || result.error === "api_outcome_unknown") return true;
    // A definite client rejection had no effect. Anything else that is not ok is unknown.
    const definiteRejection = result.ok === false && typeof result.status === "number" && result.status >= 400 && result.status < 500 && result.status !== 408;
    if (result.ok !== true && !definiteRejection) return true;
  }
  // Semantic control-plane receipts are written in the same transaction as
  // their effect, so they are never uncertain. Upstream tool calls can be.
  const [invocation] = await db.select({ id: toolInvocations.id }).from(toolInvocations).where(and(
    eq(toolInvocations.companyId, run.companyId), eq(toolInvocations.runId, run.id),
    sql`${toolInvocations.riskLevel} is distinct from 'read'`,
    inArray(toolInvocations.status, ["executing", "failed", "timed_out"]),
    sql`${toolInvocations.startedAt} is not null`)).limit(1);
  return Boolean(invocation);
}

/** Every fact the fallback depends on, read in the existing lock order:
 * task, coordinator, run, recovery action, then workspace. */
async function inspectFallback(db: Db, input: Source, lock: boolean, requireStopped = lock) {
  const one = async <T>(query: PromiseLike<T[]> & { for(mode: "update"): PromiseLike<T[]> }): Promise<T | null> =>
    (await (lock ? query.for("update") : query))[0] ?? null;
  const refuse = (reason: string) => ({ kind: "ineligible" as const, reason });
  const issue = await one(db.select().from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).limit(1));
  const coordinator = await one(db.select().from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, input.runId))).limit(1));
  const run = await one(db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).limit(1));
  const action = await one(db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
    eq(issueRecoveryActions.sourceIssueId, input.issueId), eq(issueRecoveryActions.id, input.actionId))).limit(1));
  if (!issue || !run || !action) return refuse("source_changed");
  if (object(action.evidence.retainedSourceFallback).schema === RETAINED_SOURCE_FALLBACK_SCHEMA) return { kind: "settled" as const };
  const system = readSystemRecovery(action.evidence);
  if (!isRetainedFileHold(action) || action.evidence.runId !== run.id
    || action.evidence.executionReconciliation || system?.state !== "exhausted" || system.sourceRunId !== run.id
    || !retainedHoldFallbackEligible(action.evidence, system)) return refuse("not_unverifiable_source_hold");
  if (run.runtimeMode !== "native" || !terminal.includes(run.status) || !run.finishedAt
    || (run.nativeIssueId ?? run.issueId ?? run.contextSnapshot?.issueId) !== issue.id) return refuse("source_run_not_terminal");
  // No second executor: the source run, its controller and its finalizer have stopped.
  if (adapterExecutionControls.has(run.id) || (run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt > new Date())
    || coordinator?.leaseOwner || coordinator?.failureDetail?.successorRunId) return refuse("execution_not_stopped");
  const parsed = remoteWorkspaceRunReferenceSchema.safeParse(run.runnerProfileJson?.remoteWorkspace);
  if (!parsed.success || parsed.data.state !== "prepared") return refuse("not_remote_workspace_source");
  const reference = parsed.data;
  const workspace = await one(db.select().from(executionWorkspaces).where(and(
    eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, reference.workspaceId))).limit(1));
  let authority;
  try { authority = readRemoteWorkspaceAuthority(workspace?.metadata); } catch { return refuse("workspace_authority_invalid"); }
  // Only the exact epoch this run wrote is abandoned; a newer writer is never touched.
  if (!workspace || !authority?.location || authority.writerRunId !== run.id || authority.epoch !== reference.epoch
    || authority.snapshotId !== reference.snapshotId || authority.location.leaseId !== reference.leaseId
    || authority.location.providerLeaseId !== reference.providerLeaseId || authority.location.remoteCwd !== reference.remoteCwd) {
    return refuse("workspace_authority_changed");
  }
  if (reference.snapshotId) {
    const [snapshot] = await db.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots).where(and(
      eq(executionWorkspaceSnapshots.companyId, input.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id),
      eq(executionWorkspaceSnapshots.id, reference.snapshotId), eq(executionWorkspaceSnapshots.status, "committed"))).limit(1);
    if (!snapshot) return refuse("last_save_missing");
  }
  // A live writer keeps its files. A queued turn of this task that never
  // started cannot write: this hold gates its dispatch.
  const [writer] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, input.companyId), ne(heartbeatRuns.id, run.id), inArray(heartbeatRuns.status, ["queued", "running"]),
    sql`not coalesce(${heartbeatRuns.status} = 'queued' and ${heartbeatRuns.startedAt} is null
      and ${heartbeatRuns.processPid} is null and ${heartbeatRuns.processGroupId} is null, false)`,
    or(eq(heartbeatRuns.nativeIssueId, issue.id), eq(heartbeatRuns.issueId, issue.id),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue.id}`,
      sql`${heartbeatRuns.contextSnapshot}->>'executionWorkspaceId' = ${workspace.id}`))).limit(1);
  if (writer) return refuse("writer_active");
  // No second executor: every allocation of the source run has a provider stop receipt.
  if (requireStopped) {
    const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
      eq(environmentLeases.heartbeatRunId, run.id)));
    if (!leases.some(lease => lease.id === reference.leaseId)
      || leases.some(lease => !hasRemoteTerminationReceipt(lease) && !hasRecoveredCleanupStopReceipt(lease))) return refuse("execution_not_stopped");
  }
  const [operation] = await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, input.companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id),
    eq(workspaceOperations.status, "running"))).limit(1);
  if (operation) return refuse("workspace_operation_running");
  // Pending and uncertain effects keep the existing reconciliation path.
  const [effect] = coordinator?.decisionId ? await db.select({ id: statusDecisionEffects.id }).from(statusDecisionEffects).where(and(
    eq(statusDecisionEffects.companyId, input.companyId), eq(statusDecisionEffects.issueId, issue.id),
    eq(statusDecisionEffects.decisionId, coordinator.decisionId), inArray(statusDecisionEffects.deliveryState, ["pending", "failed"]))).limit(1) : [];
  if (effect) return refuse("side_effect_pending");
  if (await uncertainExternalAction(db, run)) return refuse("external_action_uncertain");
  // Fork: do not quarantine or abandon a stopped, undelivered attachment
  // ahead of its own interruption hold. Its continuation rechecks the
  // journal, pointer and unchanged files together under the task lock.
  if (run.status === "failed" && (run.errorCode === "native_continuation_requires_reconciliation" || run.errorCode === "runner_ingress_startup_failed" ||
      (run.errorCode === "native_session_interrupted" && run.contextSnapshot?.preTurnRetrySession != null))) {
    const [sibling] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, action.id), interruptionOwnsRetiredAttach()));
    if (sibling) {
      const { preTurnFailure } = await import("./native-runtime/pre-turn-session.js");
      const proof = await preTurnFailure(db, { companyId: run.companyId, issueId: issue.id, runId: run.id });
      if (proof && "retiredLeases" in proof && proof.retiredLeases.some(l => l.id === reference.leaseId && l.providerLeaseId === reference.providerLeaseId)) {
        return refuse(RETIRED_ATTACH_DEFERRED);
      }
    }
  }
  return { kind: "eligible" as const, issue, coordinator, run, action, system, reference, workspace, authority };
}

/** The attachment follows the workspace file policy: secrets (such as `.env`
 * and keys), repository metadata and dependency or build directories are omitted. */
async function omitDeniedWorkspaceFiles(root: string, relative = "") {
  for (const entry of await readdir(path.join(root, relative), { withFileTypes: true })) {
    const child = relative ? `${relative}/${entry.name}` : entry.name;
    let allowed = true;
    try { assertWorkspaceFilePathAllowed(child); } catch { allowed = false; }
    if (!allowed) await rm(path.join(root, child), { recursive: true, force: true });
    else if (entry.isDirectory() && !entry.isSymbolicLink()) await omitDeniedWorkspaceFiles(root, child);
  }
}

function unreadable(reason: string): Quarantine {
  return { state: "unreadable", reason: /^[a-z][a-z0-9_]{0,47}$/.test(reason) ? reason : "operation_failed" };
}

type Lease = typeof environmentLeases.$inferSelect;
/** Fork: somebody else is stopping the source's sandbox at this moment. That says nothing about its files. */
class SandboxBeingStoppedError extends Error {}
type FallbackInput = Source & { environmentRuntime: EnvironmentRuntimeService; ownership: Ownership };

/** Whether this folder is one that the server made in the sandbox's workspace root, or the root itself after a migration. A link in its
 * path is refused by the read (readWorkspaceInventory). */
async function inWorkspaceRoot(db: Db, workspace: { id: string; companyId: string }, folder: string): Promise<boolean> {
  const name = path.posix.basename(folder);
  if (path.posix.isAbsolute(folder) && path.posix.normalize(folder) === folder && path.posix.basename(path.posix.dirname(folder)) === ".paperclip-workspaces"
    && (name === workspace.id || name.startsWith(`${workspace.id}-`))) return true;
  return (await readNativeWorkspaceMigration(db, workspace))?.remoteCwd === folder;
}

/**
 * Fork: a stopped sandbox answers no command, and the first recovery attempt has usually stopped this one. It is opened again for
 * this read the way that attempt opens it, and stopped again with a receipt of its own, whatever came of the read. The lease keeps the
 * obligation to stop it all the while, so a server that ends here leaves it to the cleanup. The source is not verified once more:
 * a hold is here because it could not be. inspectFallback has checked what this read needs.
 */
async function readSandbox<T>(db: Db, input: FallbackInput, source: { lease: Lease; environment: typeof environments.$inferSelect;
  workspace: { id: string; companyId: string }; remoteCwd: string },
  read: (lease: Lease) => Promise<T>): Promise<T> {
  const { environment } = source, attemptId = input.ownership.token;
  let { lease } = source;
  // One that was never stopped is still up.
  if (!hasRemoteTerminationReceipt(lease)) try { return await read(lease); } catch (error) {
    // It sleeps after all: its run's own release has stopped it just now, or the provider has. First its stop is confirmed.
    if (!/transport=sandbox_not_running/.test((error as Error).message)) throw error;
    const stop = await confirmSourceAllocationStopped(db, input, lease.id);
    // Its run's own release is still at it: the folder can be read once that has ended.
    if (stop === "under_way") throw new SandboxBeingStoppedError();
    if (stop !== "stopped") throw error;
    const [stopped] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.id, lease.id)));
    if (!stopped) throw error;
    lease = stopped;
  }
  // One that another lease holds is not ours to stop, so it is not opened either.
  if (await sandboxHeldByAnotherLease(db, lease, SANDBOX_ALLOCATION_HOLDER_STATUSES)) return await read(lease);
  if (!await inWorkspaceRoot(db, source.workspace, source.remoteCwd)) throw new Error("The recorded folder is not in the sandbox's workspace root.");
  await input.ownership.assertHeld();
  // One write to the lease, and it names its server: a second write would lock the rows it refers to, and wait there for a writer
  // that waits for this lease.
  const controller = { ...await currentControllerProcess(), attemptId };
  const claimed = await retryTransientLockContention(() => db.transaction(async tx => {
    const [fresh] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
      eq(environmentLeases.id, lease.id))).for("update");
    if (fresh && isPendingCleanupInFlight(fresh.metadata)) throw new SandboxBeingStoppedError();
    return fresh ? await prepareStoppedSandboxForRecovery(tx as unknown as Db, fresh, {
      pendingCleanupAttemptId: attemptId, pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: Date.now() + 15 * 60_000, pendingCleanupController: controller }) : null;
  }));
  if (!claimed) return await read(lease);
  let renewal = Promise.resolve();
  const keepalive = setInterval(() => { renewal = renewal.then(async () => {
    await input.ownership.assertHeld();
    await db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{pendingCleanupLeaseExpiresAtMs}', ${JSON.stringify(Date.now() + 15 * 60_000)}::jsonb)` })
      .where(and(eq(environmentLeases.id, lease.id), sql`${environmentLeases.metadata}->>'pendingCleanupAttemptId' = ${attemptId}`));
  }).catch(() => undefined); }, 30_000);
  try {
    const opened = await input.environmentRuntime.resumeWorkspaceRecoveryLease({ source: input, leaseId: claimed.id,
      environmentId: environment.id, ownership: input.ownership, unverifiedCwd: source.remoteCwd });
    const [ours] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.id, claimed.id),
      eq(environmentLeases.status, "pending_cleanup"), sql`${environmentLeases.metadata}->>'pendingCleanupAttemptId' = ${attemptId}`));
    // The folder that it was opened in may be another one: that alone brings a hold here. The recorded folder is read by its own path.
    if (!ours || opened?.providerLeaseId !== lease.providerLeaseId) throw new Error("The stopped sandbox was not opened again.");
    return await read(claimed);
  } finally {
    clearInterval(keepalive); await renewal;
    // Nothing was started in this sandbox, so what the earlier stop says of its run still holds. It stays on the claim until the new stop is
    // confirmed. When that one is refused, it comes back with a note, and nobody's message waits for this sandbox.
    await input.environmentRuntime.retryPendingSandboxTeardown({ environment: environment as unknown as Environment, lease: claimed as EnvironmentLease })
      .then(receipt => settleStopOnlyCleanup(db, claimed, { attemptId, receipt }),
        async () => await restoreSandboxStopAfterFailedRestart(db, claimed, { attemptId }) ?? await settleStopOnlyCleanup(db, claimed, { attemptId }));
  }
}

/** Reads the retained root without writing to the sandbox and attaches it to
 * the task as an unverified archive. Never applied, never a recovery receipt.
 * A root that cannot be read is recorded as such. Storage and database
 * failures after a successful read throw, so the fallback retries later. */
async function quarantineRetainedRoot(db: Db, input: FallbackInput,
  source: Extract<Awaited<ReturnType<typeof inspectFallback>>, { kind: "eligible" }>): Promise<Quarantine> {
  const [existing] = await db.select({ metadata: workspaceOperations.metadata }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, input.companyId), eq(workspaceOperations.heartbeatRunId, input.runId),
    eq(workspaceOperations.phase, RETAINED_SOURCE_QUARANTINE_PHASE), eq(workspaceOperations.status, "succeeded"),
    sql`${workspaceOperations.metadata}->>'recoveryActionId' = ${input.actionId}`)).limit(1);
  const saved = object(existing?.metadata?.quarantine);
  if (saved.state === "captured") return saved as Quarantine;
  const { reference } = source;
  const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.id, reference.leaseId), eq(environmentLeases.heartbeatRunId, input.runId)));
  if (!lease?.environmentId || lease.providerLeaseId !== reference.providerLeaseId) return unreadable("allocation_missing");
  if (hasRemoteTerminationReceipt(lease) && object(lease.metadata?.remoteExecutionTermination).state === "destroyed")
    return unreadable("sandbox_destroyed");
  const [environment] = await db.select().from(environments).where(eq(environments.id, lease.environmentId));
  if (!environment) return unreadable("environment_missing");
  const scratch = await mkdtemp(path.join(os.tmpdir(), "paperclip-quarantine-"));
  try {
    const tarball = path.join(scratch, "unverified.tar");
    try {
      const captured = await readSandbox(db, input, { lease, environment, workspace: source.workspace, remoteCwd: reference.remoteCwd }, async open => {
        const target = await resolveEnvironmentExecutionTarget({ db, companyId: input.companyId, adapterType: "paperclip_runner",
          environment, leaseId: open.id, leaseMetadata: open.metadata, lease: open as EnvironmentLease, environmentRuntime: input.environmentRuntime });
        if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) return null;
        await input.ownership.assertHeld();
        return await captureReadOnlyWorkspaceArchive({ target, remoteCwd: reference.remoteCwd, operationId: randomUUID() });
      });
      if (!captured) return unreadable("target_unavailable");
      const files = path.join(scratch, "files");
      try {
        await restoreRemoteWorkspaceArchive({ archivePath: captured.archivePath, targetDir: files, expectedManifestDigest: captured.manifestDigest });
      } finally { await captured.cleanup(); }
      await omitDeniedWorkspaceFiles(files);
      await createTarballFromDirectory({ localDir: files, archivePath: tarball });
    } catch (error) {
      // Fork: a busy database says nothing about the files. The hold stays, and is looked at again.
      if (isTransientLockContention(error) || error instanceof SandboxBeingStoppedError) throw error;
      const message = error instanceof Error ? error.message : "";
      const reason = /^remote_workspace_readonly_capture_failed: .*reason=([a-z_]+)/.exec(message)?.[1];
      logger.warn({ ...boundedErrorFields(error), runId: input.runId }, "Unverified retained files could not be read; continuing from the last save");
      return unreadable(reason ?? sandboxProviderFailureLabel(error).label);
    }
    const hash = createHash("sha256");
    let byteSize = 0;
    for await (const chunk of createReadStream(tarball)) { hash.update(chunk as Buffer); byteSize += (chunk as Buffer).length; }
    const sha256 = hash.digest("hex");
    const filename = `unverified-files-run-${input.runId}.tar`;
    await input.ownership.assertHeld();
    const stored = await getStorageService().putFile({ companyId: input.companyId, namespace: "workspace-recovery-quarantine",
      objectKey: `${input.companyId}/workspace-recovery-quarantine/${input.runId}/${sha256}.tar`, originalFilename: filename,
      contentType: "application/x-tar", body: createReadStream(tarball), byteSize, sha256 });
    await input.ownership.assertHeld();
    return await db.transaction(async tx => {
      const [asset] = await tx.insert(assets).values({ companyId: input.companyId, provider: stored.provider, objectKey: stored.objectKey,
        contentType: "application/x-tar", byteSize, sha256, originalFilename: filename }).returning();
      const [attachment] = await tx.insert(issueAttachments).values({ companyId: input.companyId, issueId: input.issueId,
        assetId: asset!.id }).returning();
      const quarantine: Quarantine = { state: "captured", attachmentId: attachment!.id, filename, sha256, byteSize };
      await tx.insert(workspaceOperations).values({ companyId: input.companyId, issueId: input.issueId, heartbeatRunId: input.runId,
        executionWorkspaceId: source.workspace.id, phase: RETAINED_SOURCE_QUARANTINE_PHASE, status: "succeeded", finishedAt: new Date(),
        metadata: { schema: RETAINED_SOURCE_FALLBACK_SCHEMA, recoveryActionId: input.actionId, verified: false, applied: false,
          leaseId: lease.id, providerLeaseId: lease.providerLeaseId, remoteCwd: reference.remoteCwd, epoch: reference.epoch, quarantine } });
      return quarantine;
    });
  } finally { await rm(scratch, { recursive: true, force: true }).catch(() => undefined); }
}

async function sandboxHeldByAnotherLease(db: Db, lease: Pick<Lease, "id" | "provider" | "providerLeaseId">,
  statuses: readonly string[] = ["active", "pending_cleanup"]) {
  if (!lease.provider || !lease.providerLeaseId) return false;
  const [other] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    ne(environmentLeases.id, lease.id), eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, lease.providerLeaseId),
    inArray(environmentLeases.status, [...statuses]))).limit(1);
  return Boolean(other);
}

/** Obtains the provider stop receipt for the source allocation through the
 * same stop-only cleanup as normal recovery. A sandbox that another lease holds
 * is never stopped from here. */
async function confirmSourceAllocationStopped(db: Db, input: Source & { environmentRuntime: EnvironmentRuntimeService; ownership: Ownership },
  leaseId: string): Promise<"stopped" | "in_use" | "under_way" | "unconfirmed"> {
  const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.id, leaseId), eq(environmentLeases.heartbeatRunId, input.runId)));
  if (!lease?.environmentId || !lease.provider || !lease.providerLeaseId) return "unconfirmed";
  if (hasRemoteTerminationReceipt(lease) || hasRecoveredCleanupStopReceipt(lease)) return "stopped";
  if (await sandboxHeldByAnotherLease(db, lease)) return "in_use";
  const [environment] = await db.select().from(environments).where(eq(environments.id, lease.environmentId));
  if (!environment) return "unconfirmed";
  await input.ownership.assertHeld();
  // Fork: as in workspace-recovery.ts, the claim names its server.
  const claimHolder = { ...await currentControllerProcess(), attemptId: input.ownership.token };
  // Fork: it writes the lease twice, and another writer can wait for the same rows the other way round. That says nothing about the sandbox.
  const pending = await retryTransientLockContention(() => db.transaction(async tx => {
    const [fresh] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
      eq(environmentLeases.id, lease.id))).for("update");
    if (!fresh) return null;
    if (isPendingCleanupInFlight(fresh.metadata)) return "under_way" as const;
    const claim = { pendingCleanupAttemptId: input.ownership.token, pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: Date.now() + 15 * 60_000, pendingCleanupController: claimHolder };
    // Fork: one write to the lease, as in workspace-recovery.ts.
    if (!hasStopOnlyCleanup(fresh)) return fresh.status === "released"
      ? await prepareHistoricalSandboxStopVerification(tx as unknown as Db, fresh, claim)
      : await prepareSandboxStopAndRetain(tx as unknown as Db, fresh, undefined, undefined, claim);
    const [claimed] = await tx.update(environmentLeases).set({ metadata: sql`(${environmentLeases.metadata} - 'pendingCleanupController') ||
      ${JSON.stringify(claim)}::jsonb` }).where(eq(environmentLeases.id, lease.id)).returning();
    return claimed ?? null;
  }));
  if (!pending) return "unconfirmed";
  if (pending === "under_way") return pending;
  const attemptId = input.ownership.token;
  const settled = await input.environmentRuntime.retryPendingSandboxTeardown({ environment: environment as unknown as Environment,
    lease: pending as EnvironmentLease })
    .then(receipt => settleStopOnlyCleanup(db, pending, { attemptId, receipt }),
      async () => await restoreSandboxStopAfterFailedRestart(db, pending, { attemptId }) ?? await settleStopOnlyCleanup(db, pending, { attemptId }));
  return settled && hasRemoteTerminationReceipt(settled) ? "stopped" : "unconfirmed";
}

/** Fork: whether the task's Blocked status still comes from this run. Its interruption may have blocked the task and left the
 * run to this hold; the receipt of the block is then on the interruption's own hold. Where the run has a receipt it decides alone. Holds
 * from before the receipts go by the block's timing, which can't see a later note: a task that names who unblocks it is not the run's. */
async function runBlockedTask(tx: Db, action: typeof issueRecoveryActions.$inferSelect, issue: typeof issues.$inferSelect,
  run: typeof heartbeatRuns.$inferSelect): Promise<false | "receipt" | "timing"> {
  const receipts = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, issue.companyId),
    eq(issueRecoveryActions.sourceIssueId, issue.id), sql`${issueRecoveryActions.evidence}#>>'{nativeFailureBlock,runId}' = ${run.id}`));
  if (action.evidence.workspaceFinalizationBlock !== undefined) receipts.push(action);
  // While another hold of the run is open, the block is still that one's: its own next start knows why a saved conversation can't go on.
  if (receipts.some(hold => hold.id !== action.id && ["active", "escalated"].includes(hold.status))) return false;
  return receipts.length ? receipts.some(hold => holdOwnsBlockedStatus(hold, issue, run)) && "receipt"
    : !issue.unblockDescriptor && holdOwnsBlockedStatus(action, issue, run) && "timing";
}

/** The person's route on a stopped run's kept block: a Stop is never continued by itself. */
const STOPPED_RUN_MESSAGE_ROUTE =
  "Send a message to continue this task from the last saved version. You stopped the run, so it does not continue by itself.";

/** The person's route on a superseded review's kept block: the stopped review is never continued by itself. */
const SUPERSEDED_REVIEW_MESSAGE_ROUTE =
  "Send a message to continue this task from the last saved version. A newer review replaced the stopped one, so it does not continue by itself.";

/** Fork: whether a person's written message waits for the task's agent that they wrote after the last Stop: it is the word to go on. The time of the
 * words counts, as for the start of such a message (`resumeRemoteStopComments`): what was written before the Stop came before it, also when its
 * request was saved a moment later. A card's answer, a Retry and a request from another channel have their own ways to start. */
async function messageFollowsStop(tx: Db, issue: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect): Promise<boolean> {
  const stoppedAt = userStopBoundaryAt(run);
  if (!stoppedAt || issue.assigneeAgentId !== run.agentId) return false;
  const waiting = await tx.select({ payload: agentWakeupRequests.payload, runtimeConfig: agents.runtimeConfig })
    .from(agentWakeupRequests).innerJoin(agents, eq(agents.id, agentWakeupRequests.agentId)).where(and(
    eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.agentId, run.agentId), isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), eq(agentWakeupRequests.requestedByActorType, "user"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`, sql`${agents.status} not in ('paused', 'terminated', 'pending_approval')`,
    sql`coalesce(${agentWakeupRequests.idempotencyKey}, '') not like 'chat-inbound:%'`,
    sql`coalesce(${agentWakeupRequests.payload}->'preDispatchInputOnly', 'false'::jsonb) <> 'true'::jsonb`));
  if (!waiting[0] || !isHeartbeatWakeOnDemandEnabled(waiting[0])) return false;
  const ids = waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)).filter(isUuidLike);
  const said = ids.length ? await tx.select({ at: issueComments.createdAt }).from(issueComments).where(and(eq(issueComments.companyId, issue.companyId),
    eq(issueComments.issueId, issue.id), inArray(issueComments.id, ids), eq(issueComments.authorType, "user"), isNull(issueComments.deletedAt),
    isNull(issueComments.createdByRunId))) : [];
  const newest = said.reduce<Date | null>((latest, { at }) => !latest || at > latest ? at : latest, null);
  return newest !== null && newest > stoppedAt && await savedInputFollowsStops(tx, issue, run.agentId, newest, run.id);
}

/** A lost sandbox can leave the watchdog for opening a saved conversation beside the
 * folder recovery. The task has only one active recovery slot. Give it up for the
 * replacement's failures only if this delivery replaces that exact opening.
 * Called under the fallback's task, run and recovery locks, after generation validation. */
async function coalesceOpeningCrash(tx: Db, current: Extract<Awaited<ReturnType<typeof inspectFallback>>, { kind: "eligible" }>,
  nextAction: string, now: Date) {
  const { issue, run, action, system } = current;
  if (system.intentId || run.status !== "failed" || run.errorCode !== NATIVE_PROVIDER_CRASH_HOLD_CAUSE
    || !run.nativeSessionId || run.resultJson?.firstTurnDispatchCommitted
    || issue.assigneeAgentId !== run.agentId || issue.assigneeUserId || issue.executionRunId || issue.checkoutRunId
    || stopUndecided(run.resultJson) || personStopPressedAt(run) !== null) return;

  const [crash] = await tx.select({ id: issueRecoveryActions.id, evidence: issueRecoveryActions.evidence })
    .from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.sourceIssueId, issue.id),
      eq(issueRecoveryActions.returnOwnerAgentId, run.agentId), systemHeldProviderCrashCondition(),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`,
      sql`not (${issueRecoveryActions.evidence} ? 'systemRecovery')`,
    )).for("update");
  if (!crash || object(crash.evidence.crashSession).nativeSessionId !== run.nativeSessionId
    || !crashDecisionCurrent(issue, crash.evidence)
    || await hasNewerIssueRun(tx, { companyId: issue.companyId, issueId: issue.id, runId: run.id })) return;

  await tx.update(issueRecoveryActions).set({
    status: "resolved", outcome: "restored", resolvedAt: now, updatedAt: now, nextAction,
    resolutionNote: RETAINED_SOURCE_FALLBACK_OUTCOME, wakePolicy: null, monitorPolicy: null,
    evidence: { ...crash.evidence, continuationDelivery: "coalesced", coalescedIntoRecoveryActionId: action.id },
  }).where(and(eq(issueRecoveryActions.companyId, issue.companyId), eq(issueRecoveryActions.id, crash.id)));
}

/**
 * Settles a retained-file hold whose source can never be verified. In one
 * transaction it abandons the unverified workspace epoch, resolves the hold
 * with a named outcome, and hands the task to its normal continuation from the
 * last committed save. Waiting user input continues the task itself; otherwise
 * the recovery delivery starts one continuation. Bounded and idempotent: a
 * settled hold is never revisited, and a lost race leaves the hold unchanged.
 */

export async function continueFromLastSavedWorkspace(input: Source & {
  db: Db; environmentRuntime: EnvironmentRuntimeService; ownership: Ownership;
}): Promise<RetainedSourceFallbackResult> {
  const { db } = input;
  const initial = await inspectFallback(db, input, false);
  if (initial.kind !== "eligible") return initial;
  // An unstopped source in a sandbox another lease holds waits; nothing is read or stopped.
  const [sourceLease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.id, initial.reference.leaseId), eq(environmentLeases.heartbeatRunId, input.runId)));
  if (sourceLease && !hasRemoteTerminationReceipt(sourceLease) && !hasRecoveredCleanupStopReceipt(sourceLease)
    && await sandboxHeldByAnotherLease(db, sourceLease)) return { kind: "ineligible", reason: "allocation_in_use" };
  // Read before stopping: a stopped sandbox cannot be read without resuming it.
  const quarantine = await quarantineRetainedRoot(db, input, initial).catch(error => { if (error instanceof SandboxBeingStoppedError) return null; throw error; });
  if (!quarantine) return { kind: "ineligible", reason: SOURCE_STOP_UNDER_WAY };
  const stop = await confirmSourceAllocationStopped(db, input, initial.reference.leaseId);
  if (stop !== "stopped") return { kind: "ineligible", reason: stop === "in_use" ? "allocation_in_use" : "execution_not_stopped" };
  await input.ownership.assertHeld();
  const outcome = await db.transaction(async tx => {
    const current = await inspectFallback(tx as unknown as Db, input, true);
    if (current.kind !== "eligible") return { result: current, publication: null };
    if (current.system.generationId !== initial.system.generationId || current.system.revision !== initial.system.revision)
      return { result: { kind: "ineligible" as const, reason: "source_changed" }, publication: null };
    const { issue, run, action, reference } = current;
    const abandoned = await abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId: input.companyId, workspaceId: reference.workspaceId,
      runId: run.id, epoch: reference.epoch, snapshotId: reference.snapshotId, location: current.authority.location! });
    const [waitingInput] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`)).limit(1);
    const fallback: NonNullable<ExecutionReconciliation["retainedSourceFallback"]> = { schema: RETAINED_SOURCE_FALLBACK_SCHEMA,
      outcome: RETAINED_SOURCE_FALLBACK_OUTCOME, workspaceId: reference.workspaceId, abandonedEpoch: reference.epoch,
      epoch: abandoned.authority.epoch, snapshotId: reference.snapshotId, quarantine };
    const decision: ExecutionReconciliation = { runId: run.id, providerStopped: true, actionOutcome: "completed",
      outcomeEvidence: retainedSourceFallbackNote({ runId: run.id, snapshotId: reference.snapshotId, quarantine, fromRecipe: abandoned.fromRecipe }),
      // The workspace repair that a restore failure requires before continuing:
      // the unverified epoch is abandoned and the next writer restores the last
      // committed save into a new root.
      workspaceRepairEvidence: `Paperclip abandoned unverified workspace epoch ${reference.epoch} of run ${run.id}; `
        + `the continuation restores ${reference.snapshotId ? `committed snapshot ${reference.snapshotId}` : abandoned.fromRecipe ? "the pinned initial commits" : "the workspace source"} into a new root.`,
      retainedSourceFallback: fallback };
    const now = new Date();
    // A Blocked status belongs to this hold only while its own receipt (or, for
    // holds saved before receipts existed, a block set by this run's terminal
    // failure that nothing changed since) still names it. Otherwise a newer
    // decision owns the block: it is kept and no continuation is started.
    const ownsBlock = await runBlockedTask(tx as unknown as Db, action, issue, run);
    // A GitHub review the system stopped as superseded is never continued automatically, with or without its
    // replacement: a continuation could carry the old review's GitHub delivery to an old head. Its hold is settled
    // with no continuation, and the task keeps its block; a person's message continues it.
    const supersededReview = run.status === "cancelled" && run.errorCode === "github_review_superseded";
    // A person's Stop is kept the same way: its files are settled, and nothing restarts the task by itself.
    const stopped = isStoppedOnRequest(run);
    // Fork: unless their message from after the Stop already waits. Then the block goes, if the run's own receipt proves that it is the run's: one that
    // somebody set at about the same time stays. The Stop stands, and the server starts that message as it does on a task that was never blocked.
    const answered = isStoppedOnRequest(run) && await messageFollowsStop(tx as unknown as Db, issue, run);
    const unblocked = answered && ownsBlock === "receipt";
    const heldForPerson = supersededReview || (stopped && !unblocked);
    // Settling the files cannot turn a withdrawn cap attempt into a new
    // instruction, even when the legacy timing rule attributes the block to it.
    const withdrawn = !stopped && !supersededReview && await refuseCapRetry(tx as unknown as Db, run);
    const dispatchable = !heldForPerson && !withdrawn && (issue.status !== "blocked" || ownsBlock);
    // A superseded export's files were not unverifiable: saving them kept failing.
    const could = isSupersededWorkspaceExportHold(action.evidence) ? "could not save" : "could not verify";
    const continues = unblocked || (answered && ["todo", "in_progress", "in_review"].includes(issue.status))
      ? `Paperclip ${could} the stopped run's unsaved files, so your message continues the task from the last saved version.`
      : stopped
      ? `Paperclip ${could} the stopped run's unsaved files. You stopped it, so the task does not continue by itself; a message continues it from the last saved version.`
      : supersededReview
      ? `Paperclip ${could} the stopped review's unsaved files. A newer review replaced this one, so it does not continue by itself; a message continues the task from the last saved version.`
      : withdrawn
      ? `Paperclip ${could} the previous run's unsaved files. Recovery kept the last save without starting another run.`
      : `Paperclip ${could} the previous run's unsaved files, so the task continues from the last saved version.`;
    const userText = quarantine.state === "captured"
      ? `${continues} Those files are attached to the task, unapplied.`
      : `${continues} Those files could not be read.`;
    const evidence = { ...action.evidence, automaticRecovery: undefined, [RETAINED_SOURCE_FALLBACK_CHECK_KEY]: undefined,
      retainedSourceFallback: { ...fallback, failureCode: current.system.failure?.code ?? null, recordedAt: now.toISOString() },
      workspaceRecovery: { ...(readWorkspaceRecovery(action.evidence) ?? {}), message: userText, retryable: false },
      executionReconciliation: { ...decision, actorId: "workspace-recovery", recordedAt: now.toISOString() },
      // Saved user input continues the task through normal admission.
      continuationDelivery: waitingInput || !dispatchable ? "not_requested" : "pending",
      ...(withdrawn ? { continuationInvalidatedReason: CAP_START_REFUSED } : {}),
      // A person's Stop with no message waiting: the hold itself says the person's message is the route, so the run
      // ledger needs nothing from the run row (its loader drops the actor and the native receipt).
      stopRoute: stopped && !waitingInput ? "message" : undefined,
      // Fork: this server looks for the message right after this. If it ends before it can, the next one still knows that it has to.
      [STOPPED_RUN_INPUT_WAITS_KEY]: stopped && waitingInput ? true : undefined };
    await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: now, updatedAt: now,
      ownerType: "system", ownerAgentId: null, ownerUserId: null, returnOwnerAgentId: action.returnOwnerAgentId ?? run.agentId,
      resolutionNote: RETAINED_SOURCE_FALLBACK_OUTCOME, nextAction: userText, wakePolicy: null, monitorPolicy: null, evidence,
    }).where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, action.id)));
    // The abandoned source must never be replayed or replaced automatically.
    await tx.update(nativeRunFinalizations).set({ failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb)
      || ${JSON.stringify({ replacementDenied: RETAINED_SOURCE_FALLBACK_OUTCOME })}::jsonb` }).where(and(
      eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, run.id)));
    if (evidence.continuationDelivery === "pending") {
      await coalesceOpeningCrash(tx as unknown as Db, current, userText, now);
    }
    if (ownsBlock && dispatchable) {
      await tx.update(issues).set({ status: "todo", unblockDescriptor: null, blockedTransitionAt: null,
        blockedOwnerNotifiedAt: null, updatedAt: now }).where(eq(issues.id, issue.id));
    }
    // The block this hold owns stays for a superseded review. The settled hold no longer reads as a blocker, so the
    // task itself names the person's route (Paperclip's unblock descriptor, built as its status arbiter builds a board
    // route); a newer status decision keeps its own block and route.
    // Fork: a hold of a superseded review without a receipt does not prove that the block is its own, so the block is
    // never undone. The person still needs the way on, unless the block already names one.
    const namesRoute = ownsBlock || (supersededReview && issue.unblockDescriptor === null && blockedBesideUnreceiptedHold(action, issue, run));
    if (namesRoute && heldForPerson && issue.status === "blocked") {
      await tx.update(issues).set({ unblockDescriptor: { owner: "board", action: stopped ? STOPPED_RUN_MESSAGE_ROUTE : SUPERSEDED_REVIEW_MESSAGE_ROUTE }, updatedAt: now })
        .where(and(eq(issues.id, issue.id), eq(issues.status, "blocked"), eq(issues.statusVersion, issue.statusVersion)));
    }
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionContinuation);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
    await notifyStatusCardIssueChange(tx, input.companyId);
    await notifyRoutineExecutionStatus(tx, issue.id, input.companyId);
    const publication = await persistActivity(tx as unknown as Db, { companyId: input.companyId, actorType: "system",
      actorId: "workspace-recovery", action: "issue.workspace_recovery_continued_from_last_saved", entityType: "issue",
      entityId: issue.id, runId: run.id, details: { recoveryActionId: action.id, failureCode: current.system.failure?.code ?? null,
        ...fallback } });
    return { result: { kind: "continued" as const }, publication };
  });
  if (outcome.publication) {
    try { publishActivity(outcome.publication.publication); } catch { logger.warn({ runId: input.runId }, "Recovery activity delivery deferred"); }
  }
  return outcome.result;
}

/** Records why the fallback could not settle this generation yet. A transient
 * reason is checked again after a delay, a bounded number of times; a
 * permanent one waits for new input, Retry or a new recovery generation. */
export async function recordRetainedSourceFallbackDeferral(db: Db, input: Source, reason: string) {
  const [row] = await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    eq(issueRecoveryActions.id, input.actionId)));
  const system = readSystemRecovery(row?.evidence);
  // A hold outside the fallback's scope keeps its evidence unchanged.
  if (!row || !system || row.evidence.retainedSourceFallback || outOfScopeReasons.includes(reason)) return;
  const prior = object(row.evidence[RETAINED_SOURCE_FALLBACK_CHECK_KEY]);
  const checks = prior.generationId === system.generationId && typeof prior.checks === "number" ? prior.checks + 1 : 1;
  const transient = transientReasons.includes(reason) && checks < FALLBACK_MAX_CHECKS;
  const marker = { generationId: system.generationId, reason, checks, checkedAt: Date.now(),
    nextCheckAt: transient ? Date.now() + FALLBACK_RECHECK_MS : null };
  await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} ||
    jsonb_build_object(${RETAINED_SOURCE_FALLBACK_CHECK_KEY}::text, ${JSON.stringify(marker)}::jsonb)` }).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, input.actionId),
    sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,generationId}' = ${system.generationId}`,
    sql`${issueRecoveryActions.evidence}->'retainedSourceFallback' is null`));
}

/**
 * The recovery worker's entry for an exhausted hold: settle it when a sibling
 * saved its files, or continue from the last save when its source is refused
 * permanently or its stop stayed unproven through every bounded re-arm. Runs under the workspace ownership lock, like any physical
 * recovery attempt. Returns whether the hold is settled.
 */
export async function settleExhaustedRetainedHold(input: Source & { db: Db; environmentRuntime: EnvironmentRuntimeService },
  state: SystemRecoveryState, options: { fallback: boolean } = { fallback: true }) {
  const { db } = input;
  const sibling = await settleSiblingRecoveredHold(db, input);
  if (sibling === "settled") return true;
  const [row] = options.fallback ? await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    eq(issueRecoveryActions.id, input.actionId))) : [];
  if (!options.fallback || !retainedHoldFallbackEligible(row?.evidence, state)) {
    // A sibling marked recovered without a receipt that still verifies cannot
    // settle this hold. Record it so discovery does not select it again.
    if (sibling === "unverified") await recordRetainedSourceFallbackDeferral(db, input, "sibling_receipt_unverified");
    return false;
  }
  let reason: string;
  try {
    // Like the retained repair (workspace-recovery.ts), a remote save's dead owner is proved gone by its boot lease.
    const owned = await withNativeWorkspaceFinalizationOwnership({ db, companyId: input.companyId, runId: input.runId,
      retainedRepairActionId: input.actionId, recoverAcceptedRemoteSnapshot: true },
    ownership => continueFromLastSavedWorkspace({ ...input, ownership }));
    if (owned.acquired && owned.value.kind !== "ineligible") return true;
    reason = !owned.acquired ? "ownership_busy" : owned.value.kind === "ineligible" ? owned.value.reason : "fallback_failed";
  } catch (error) {
    logger.warn({ err: error, runId: input.runId }, "Continuing from the last save was deferred; the hold remains");
    reason = "fallback_failed";
  }
  logger.info({ runId: input.runId, reason }, "Retained source fallback deferred");
  await recordRetainedSourceFallbackDeferral(db, input, reason);
  return false;
}

/**
 * An exhausted hold for a run whose files another recovery action already
 * saved (a verified receipt bound to that sibling) has nothing left to do.
 * Settle it as recovered instead of handing a spent budget to a person.
 */
export async function settleSiblingRecoveredHold(db: Db, input: Source) {
  const settled = await db.transaction(async tx => {
    const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, input.companyId),
      eq(issues.id, input.issueId))).for("update");
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.id, input.runId))).for("update");
    const [action] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
      eq(issueRecoveryActions.sourceIssueId, input.issueId), eq(issueRecoveryActions.id, input.actionId))).for("update");
    if (!issue || !run || !action || action.evidence.runId !== run.id) return null;
    if (object(action.evidence.siblingWorkspaceRecovery).schema === SIBLING_WORKSPACE_RECOVERY_SCHEMA) return "already" as const;
    // isRetainedFileHold also accepts export holds; only the no-replay cause
    // may release the status here. An export hold leaves it to its result.
    const noReplayHold = action.cause === NATIVE_NO_REPLAY_HOLD_CAUSE && isRetainedFileHold(action);
    const system = readSystemRecovery(action.evidence);
    // A no-replay hold is recorded resolved-but-blocked. It blocks the task
    // until its run's files are saved, so a sibling's save settles it too.
    if ((!["active", "escalated"].includes(action.status) && !noReplayHold)
      || system?.state !== "exhausted" || system.sourceRunId !== run.id) return null;
    const receiptId = await verifiedWorkspaceRepairReceipt(tx as unknown as Db, run);
    const [receipt] = receiptId ? await tx.select({ metadata: workspaceOperations.metadata }).from(workspaceOperations).where(and(
      eq(workspaceOperations.companyId, input.companyId), eq(workspaceOperations.id, receiptId))) : [];
    const siblingActionId = receipt?.metadata?.recoveryActionId;
    if (!receiptId || typeof siblingActionId !== "string" || siblingActionId === action.id) {
      const [recoveredSibling] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
        eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
        ne(issueRecoveryActions.id, action.id), sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`,
        sql`${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' = 'complete'`,
        sql`${issueRecoveryActions.evidence}#>>'{workspaceRecovery,status}' = 'recovered'`)).limit(1);
      return recoveredSibling ? "unverified" as const : null;
    }
    const now = new Date();
    const prior = readWorkspaceRecovery(action.evidence);
    await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: now, updatedAt: now,
      ownerType: "system", ownerAgentId: null, ownerUserId: null, nextAction: "Saved work recovered.",
      resolutionNote: "workspace_recovered_by_sibling_action", wakePolicy: null, monitorPolicy: null,
      // With the files saved, a no-replay hold no longer blocks the task.
      // Settling starts no turn; the run's own result decides what continues.
      evidence: { ...action.evidence, automaticRecovery: undefined,
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: run.id, status: "recovered", stage: "saving_receipts",
          attempt: prior?.attempt ?? system.attempts, attemptLimit: prior?.attemptLimit ?? 6, requestIds: prior?.requestIds ?? [], retryable: false },
        siblingWorkspaceRecovery: { schema: SIBLING_WORKSPACE_RECOVERY_SCHEMA, receiptId, recoveryActionId: siblingActionId,
          recordedAt: now.toISOString() } },
    }).where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, action.id)));
    // A no-replay hold that still owns the task's Blocked status releases it,
    // so saved input and normal wakes continue the task. An export hold's
    // status stays with its own result finalization. A newer decision's
    // Blocked status is kept.
    if (noReplayHold && !await refuseCapRetry(tx as unknown as Db, run) && await runBlockedTask(tx as unknown as Db, action, issue, run)) {
      await tx.update(issues).set({ status: "todo", unblockDescriptor: null, blockedTransitionAt: null,
        blockedOwnerNotifiedAt: null, updatedAt: now }).where(eq(issues.id, issue.id));
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.agentTimers);
      await notifyStatusCardIssueChange(tx, input.companyId);
      await notifyRoutineExecutionStatus(tx, issue.id, input.companyId);
    }
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionContinuation);
    return persistActivity(tx as unknown as Db, { companyId: input.companyId, actorType: "system", actorId: "workspace-recovery",
      action: "issue.workspace_recovered", entityType: "issue", entityId: issue.id, runId: run.id,
      details: { recoveryActionId: action.id, recoveredByRecoveryActionId: siblingActionId, receiptId,
        summary: "Saved work recovered by another recovery of the same run." } });
  });
  if (settled === "unverified") return "unverified" as const;
  if (settled && settled !== "already") {
    try { publishActivity(settled.publication); } catch { logger.warn({ runId: input.runId }, "Recovery activity delivery deferred"); }
  }
  return settled ? "settled" as const : "none" as const;
}
