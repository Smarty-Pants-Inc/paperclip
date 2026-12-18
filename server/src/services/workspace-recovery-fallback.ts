import { createHash, randomUUID } from "node:crypto";
import { createReadStream } from "node:fs";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { and, eq, inArray, isNull, ne, or, sql } from "drizzle-orm";
import {
  agentWakeupRequests, assets, environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns,
  issueAttachments, issueRecoveryActions, issues, nativeRunFinalizations, statusDecisionEffects, workspaceOperations, type Db,
} from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema, type Environment, type EnvironmentLease, type ExecutionReconciliation } from "@paperclipai/shared";
import { createTarballFromDirectory } from "@paperclipai/adapter-utils/sandbox-managed-runtime";
import { logger } from "../middleware/logger.js";
import { assertWorkspaceFilePathAllowed } from "./workspace-file-resources.js";
import { getStorageService } from "../storage/index.js";
import { adapterExecutionControls } from "./adapter-execution-control.js";
import { persistActivity, publishActivity } from "./activity-log.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import type { EnvironmentRuntimeService } from "./environment-runtime.js";
import { resolveEnvironmentExecutionTarget } from "./environment-execution-target.js";
import { notifyRoutineExecutionStatus } from "./routine-execution-status-notifications.js";
import { notifyStatusCardIssueChange } from "./status-card-notifications.js";
import { hasRecoveredCleanupStopReceipt, hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "./remote-workspace-epoch-abandonment.js";
import { hasStopOnlyCleanup, prepareHistoricalSandboxStopVerification, prepareSandboxStopAndRetain, restoreSandboxStopAfterFailedRestart, settleStopOnlyCleanup } from "./sandbox-stop-and-retain.js";
import { holdOwnsBlockedStatus } from "./recovery-hold-blocked-status.js";
import { isServerSupersededGitHubReview, isServerSupersessionCancellation, supersededReviewPersonStop } from "./explicit-native-continuation.js";
import { personVetoOnTask, SUPERSEDED_REVIEW_REPLAY, supersededReviewSettleVerdict, uncertainExternalAction } from "./superseded-review-guard.js";
import { promoteDeferredWorkIntents } from "./work-intent-outbox.js";
import { withNativeWorkspaceFinalizationOwnership } from "./native-runtime/native-workspace-finalization-ownership.js";
import { NATIVE_NO_REPLAY_HOLD_CAUSE, PERMANENT_SOURCE_RETRY_CLASSES, RETAINED_SOURCE_FALLBACK_CHECK_KEY, UNVERIFIABLE_SOURCE_CODES, isRetainedFileHold,
  isSupersededWorkspaceExportHold, retainedHoldFallbackEligible } from "./workspace-recovery-fallback-discovery.js";
import { captureReadOnlyWorkspaceArchive, sandboxProviderFailureLabel } from "./remote-workspace-transport.js";
import { restoreRemoteWorkspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { readSystemRecovery, type SystemRecoveryState } from "./system-recovery-state.js";
import { isStoppedOnRequest } from "./acknowledged-native-stop.js";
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
  "person_stop_settling", "allocation_in_use", "ownership_busy", "fallback_failed", "source_changed"];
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
export function retainedSourceFallbackNote(input: { runId: string; snapshotId: string | null; quarantine: Quarantine }) {
  const from = input.snapshotId ? `the last saved version of the workspace (snapshot ${input.snapshotId})` : "the workspace's original source";
  const files = input.quarantine.state === "captured"
    ? `They are attached to this task as ${input.quarantine.filename} (attachment ${input.quarantine.attachmentId}), without secrets, repository metadata or dependency directories. Inspect them and re-apply anything still needed deliberately.`
    : "They could not be read, so they are not available.";
  return `Paperclip could not verify the unsaved file changes of run ${input.runId}, so they were not applied. `
    + `This task continues from ${from}. ${files} Check which work from that run needs redoing. `
    + "Its completed external actions remain recorded and must not be repeated.";
}

// The run's writes whose outcome is unknown: the guard owns the check, shared with the following-work settlement.
export { uncertainExternalAction };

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

/** Reads the retained root without writing to the sandbox and attaches it to
 * the task as an unverified archive. Never applied, never a recovery receipt.
 * A root that cannot be read is recorded as such. Storage and database
 * failures after a successful read throw, so the fallback retries later. */
async function quarantineRetainedRoot(db: Db, input: Source & { environmentRuntime: EnvironmentRuntimeService; ownership: Ownership },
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
      const target = await resolveEnvironmentExecutionTarget({ db, companyId: input.companyId, adapterType: "paperclip_runner",
        environment, leaseId: lease.id, leaseMetadata: lease.metadata, lease: lease as EnvironmentLease, environmentRuntime: input.environmentRuntime });
      if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) return unreadable("target_unavailable");
      await input.ownership.assertHeld();
      const captured = await captureReadOnlyWorkspaceArchive({ target, remoteCwd: reference.remoteCwd, operationId: randomUUID() });
      const files = path.join(scratch, "files");
      try {
        await restoreRemoteWorkspaceArchive({ archivePath: captured.archivePath, targetDir: files, expectedManifestDigest: captured.manifestDigest });
      } finally { await captured.cleanup(); }
      await omitDeniedWorkspaceFiles(files);
      await createTarballFromDirectory({ localDir: files, archivePath: tarball });
    } catch (error) {
      const message = error instanceof Error ? error.message : "";
      const reason = /^remote_workspace_readonly_capture_failed: .*reason=([a-z_]+)/.exec(message)?.[1];
      logger.warn({ err: error, runId: input.runId }, "Unverified retained files could not be read; continuing from the last save");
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

async function sandboxHeldByAnotherLease(db: Db, lease: Pick<typeof environmentLeases.$inferSelect, "id" | "provider" | "providerLeaseId">) {
  if (!lease.provider || !lease.providerLeaseId) return false;
  const [other] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    ne(environmentLeases.id, lease.id), eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, lease.providerLeaseId),
    inArray(environmentLeases.status, ["active", "pending_cleanup"]))).limit(1);
  return Boolean(other);
}

/** Obtains the provider stop receipt for the source allocation through the
 * same stop-only cleanup as normal recovery. A sandbox that another lease holds
 * is never stopped from here. */
async function confirmSourceAllocationStopped(db: Db, input: Source & { environmentRuntime: EnvironmentRuntimeService; ownership: Ownership },
  leaseId: string): Promise<"stopped" | "in_use" | "unconfirmed"> {
  const [lease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.id, leaseId), eq(environmentLeases.heartbeatRunId, input.runId)));
  if (!lease?.environmentId || !lease.provider || !lease.providerLeaseId) return "unconfirmed";
  if (hasRemoteTerminationReceipt(lease) || hasRecoveredCleanupStopReceipt(lease)) return "stopped";
  if (await sandboxHeldByAnotherLease(db, lease)) return "in_use";
  const [environment] = await db.select().from(environments).where(eq(environments.id, lease.environmentId));
  if (!environment) return "unconfirmed";
  await input.ownership.assertHeld();
  const pending = await db.transaction(async tx => {
    const [fresh] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
      eq(environmentLeases.id, lease.id))).for("update");
    if (!fresh || fresh.metadata?.pendingCleanupInFlight === true) return null;
    const prepared = hasStopOnlyCleanup(fresh) ? fresh : fresh.status === "released"
      ? await prepareHistoricalSandboxStopVerification(tx as unknown as Db, fresh)
      : await prepareSandboxStopAndRetain(tx as unknown as Db, fresh);
    if (!prepared) return null;
    const [claimed] = await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} ||
      ${JSON.stringify({ pendingCleanupAttemptId: input.ownership.token, pendingCleanupInFlight: true,
        pendingCleanupLeaseExpiresAtMs: Date.now() + 15 * 60_000 })}::jsonb` }).where(eq(environmentLeases.id, lease.id)).returning();
    return claimed ?? null;
  });
  if (!pending) return "unconfirmed";
  const attemptId = input.ownership.token;
  const settled = await input.environmentRuntime.retryPendingSandboxTeardown({ environment: environment as unknown as Environment,
    lease: pending as EnvironmentLease })
    .then(receipt => settleStopOnlyCleanup(db, pending, { attemptId, receipt }),
      async () => await restoreSandboxStopAfterFailedRestart(db, pending, { attemptId }) ?? await settleStopOnlyCleanup(db, pending, { attemptId }));
  return settled && hasRemoteTerminationReceipt(settled) ? "stopped" : "unconfirmed";
}

/** The person's route on a stopped run's kept block: a Stop is never continued by itself. */
const STOPPED_RUN_MESSAGE_ROUTE =
  "Send a message to continue this task from the last saved version. You stopped the run, so it does not continue by itself.";

/** The person's route on a superseded review's block when no replacement is waiting: nothing else would run the task. */
const SUPERSEDED_REVIEW_NO_REPLACEMENT_ROUTE =
  "Send a message to continue this task. A newer review replaced the stopped one, and none is waiting now, so nothing continues it by itself.";

/** The person's route on a superseded review's kept block: the stopped review is never continued by itself. */
const SUPERSEDED_REVIEW_MESSAGE_ROUTE =
  "Send a message to continue this task from the last saved version. A newer review replaced the stopped one, so it does not continue by itself.";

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
  // A server-superseded review whose person's Pi Stop is still settling is decided once that press settles.
  if (await preparedOnlySupersededReviewState(db, initial.run) === "defer") return { kind: "ineligible", reason: "person_stop_settling" };
  // An unstopped source in a sandbox another lease holds waits; nothing is read or stopped.
  const [sourceLease] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, input.companyId),
    eq(environmentLeases.id, initial.reference.leaseId), eq(environmentLeases.heartbeatRunId, input.runId)));
  if (sourceLease && !hasRemoteTerminationReceipt(sourceLease) && !hasRecoveredCleanupStopReceipt(sourceLease)
    && await sandboxHeldByAnotherLease(db, sourceLease)) return { kind: "ineligible", reason: "allocation_in_use" };
  // Read before stopping: a stopped sandbox cannot be read without resuming it.
  const quarantine = await quarantineRetainedRoot(db, input, initial);
  const stop = await confirmSourceAllocationStopped(db, input, initial.reference.leaseId);
  if (stop !== "stopped") return { kind: "ineligible", reason: stop === "in_use" ? "allocation_in_use" : "execution_not_stopped" };
  await input.ownership.assertHeld();
  const outcome = await db.transaction(async tx => {
    const current = await inspectFallback(tx as unknown as Db, input, true);
    if (current.kind !== "eligible") return { result: current, publication: null };
    if (current.system.generationId !== initial.system.generationId || current.system.revision !== initial.system.revision)
      return { result: { kind: "ineligible" as const, reason: "source_changed" }, publication: null };
    const { issue, run, action, reference } = current;
    if (await preparedOnlySupersededReviewState(tx as unknown as Db, run) === "defer")
      return { result: { kind: "ineligible" as const, reason: "person_stop_settling" }, publication: null };
    const abandoned = await abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId: input.companyId, workspaceId: reference.workspaceId,
      runId: run.id, epoch: reference.epoch, snapshotId: reference.snapshotId, location: current.authority.location! });
    const [waitingInput] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`)).limit(1);
    const fallback: NonNullable<ExecutionReconciliation["retainedSourceFallback"]> = { schema: RETAINED_SOURCE_FALLBACK_SCHEMA,
      outcome: RETAINED_SOURCE_FALLBACK_OUTCOME, workspaceId: reference.workspaceId, abandonedEpoch: reference.epoch,
      epoch: abandoned.authority.epoch, snapshotId: reference.snapshotId, quarantine };
    const decision: ExecutionReconciliation = { runId: run.id, providerStopped: true, actionOutcome: "completed",
      outcomeEvidence: retainedSourceFallbackNote({ runId: run.id, snapshotId: reference.snapshotId, quarantine }),
      // The workspace repair that a restore failure requires before continuing:
      // the unverified epoch is abandoned and the next writer restores the last
      // committed save into a new root.
      workspaceRepairEvidence: `Paperclip abandoned unverified workspace epoch ${reference.epoch} of run ${run.id}; `
        + `the continuation restores ${reference.snapshotId ? `committed snapshot ${reference.snapshotId}` : "the workspace source"} into a new root.`,
      retainedSourceFallback: fallback };
    const now = new Date();
    // A Blocked status belongs to this hold only while its own receipt (or, for
    // holds saved before receipts existed, a block set by this run's terminal
    // failure that nothing changed since) still names it. Otherwise a newer
    // decision owns the block: it is kept and no continuation is started.
    const ownsBlock = holdOwnsBlockedStatus(action, issue, run);
    // A GitHub review the system stopped as superseded is never continued automatically, with or without its
    // replacement: a continuation could carry the old review's GitHub delivery to an old head. Its hold is settled
    // with no continuation, and the task keeps its block; a person's message continues it.
    const supersededReview = run.status === "cancelled" && run.errorCode === "github_review_superseded";
    // A person's Stop is kept the same way: its files are settled, and nothing restarts the task by itself.
    const stopped = isStoppedOnRequest(run);
    // The server's own supersession of a review whose workspace never left 'prepared' had nothing to keep: it is still never
    // continued, but its task is not held for the board either. Its block is lifted (to todo), so a replacement review waiting
    // behind it runs, and otherwise a person's message continues the task.
    const serverSuperseded = await isPreparedOnlyServerSupersededReview(tx as unknown as Db, run);
    const heldForPerson = (supersededReview && !serverSuperseded) || stopped;
    const dispatchable = !heldForPerson && !serverSuperseded && (issue.status !== "blocked" || ownsBlock);
    // A server-superseded review under a person's veto keeps the hold's fence (replay blocked) and lifts nothing: no automatic
    // work starts on the task until that person acts. Without a veto, its no-replay record names it superseded (never replayed).
    const personVeto = serverSuperseded && issue.status === "blocked" && await personVetoOnTask(tx as unknown as Db, action, issue, run);
    // With no replacement waiting, the block stays and names the message route: lifting it would leave nothing to run the task.
    const replacements = serverSuperseded && !personVeto && issue.status === "blocked"
      ? await lockedSupersededReviewReplacements(tx as unknown as Db, issue) : [];
    const waitsForMessage = serverSuperseded && !personVeto && issue.status === "blocked" && replacements.length === 0;
    // A superseded export's files were not unverifiable: saving them kept failing.
    const could = isSupersededWorkspaceExportHold(action.evidence) ? "could not save" : "could not verify";
    const continues = stopped
      ? `Paperclip ${could} the stopped run's unsaved files. You stopped it, so the task does not continue by itself; a message continues it from the last saved version.`
      : serverSuperseded
      ? `${SUPERSEDED_REVIEW_SETTLED_TEXT}${waitsForMessage ? ` ${SUPERSEDED_REVIEW_NO_REPLACEMENT_TEXT}`
        : personVeto ? ` ${SUPERSEDED_REVIEW_VETO_TEXT}` : ""}`
      : supersededReview
      ? `Paperclip ${could} the stopped review's unsaved files. A newer review replaced this one, so it does not continue by itself; a message continues the task from the last saved version.`
      : `Paperclip ${could} the previous run's unsaved files, so the task continues from the last saved version.`;
    const userText = quarantine.state === "captured"
      ? `${continues} Those files are attached to the task, unapplied.`
      : `${continues} Those files could not be read.`;
    const automatic = action.evidence.automaticRecovery as Record<string, unknown> | undefined;
    const evidence = { ...action.evidence,
      automaticRecovery: serverSuperseded && automatic ? { ...automatic, replay: personVeto ? "blocked" : SUPERSEDED_REVIEW_REPLAY } : undefined,
      ...(serverSuperseded ? { supersededReviewSettlement: { schema: "paperclip.superseded-review-settlement.v1", runId: run.id,
        outcome: RETAINED_SOURCE_FALLBACK_OUTCOME, personVeto,
        ...(replacements.length ? { replacementWakeIds: replacements, replacement: SUPERSEDED_REVIEW_REPLACEMENT_WAITING } : {}),
        recordedAt: now.toISOString() } } : {}),
      [RETAINED_SOURCE_FALLBACK_CHECK_KEY]: undefined,
      retainedSourceFallback: { ...fallback, failureCode: current.system.failure?.code ?? null, recordedAt: now.toISOString() },
      workspaceRecovery: { ...(readWorkspaceRecovery(action.evidence) ?? {}), message: userText, retryable: false },
      executionReconciliation: { ...decision, actorId: "workspace-recovery", recordedAt: now.toISOString() },
      // Saved user input continues the task through normal admission.
      continuationDelivery: waitingInput || !dispatchable ? "not_requested" : "pending",
      // A person's Stop with no message waiting: the hold itself says the person's message is the route, so the run
      // ledger needs nothing from the run row (its loader drops the actor and the native receipt).
      stopRoute: stopped && !waitingInput ? "message" : undefined };
    await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: now, updatedAt: now,
      ownerType: "system", ownerAgentId: null, ownerUserId: null, returnOwnerAgentId: action.returnOwnerAgentId ?? run.agentId,
      resolutionNote: RETAINED_SOURCE_FALLBACK_OUTCOME, nextAction: userText, wakePolicy: null, monitorPolicy: null, evidence,
    }).where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, action.id)));
    // The abandoned source must never be replayed or replaced automatically.
    await tx.update(nativeRunFinalizations).set({ failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb)
      || ${JSON.stringify({ replacementDenied: RETAINED_SOURCE_FALLBACK_OUTCOME })}::jsonb` }).where(and(
      eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, run.id)));
    if (serverSuperseded && waitsForMessage && ownsBlock) {
      await nameSupersededReviewWait(tx as unknown as Db, issue, now);
    } else if (serverSuperseded && !personVeto && !waitsForMessage) {
      // No one else made the block theirs: it is lifted, and a waiting replacement review goes through, as after a released lock.
      if (issue.status === "blocked") await liftSupersededReviewBlock(tx as unknown as Db, issue, now);
      await promoteDeferredWorkIntents(tx, { companyId: input.companyId, trigger: "lock_released", issueId: issue.id });
    } else if (serverSuperseded) {
      // A person's veto: the block, its description and the fence stay, and nothing is released.
    } else if (ownsBlock && !heldForPerson) {
      await tx.update(issues).set({ status: "todo", unblockDescriptor: null, blockedTransitionAt: null,
        blockedOwnerNotifiedAt: null, updatedAt: now }).where(eq(issues.id, issue.id));
    }
    // The block this hold owns stays for a superseded review. The settled hold no longer reads as a blocker, so the
    // task itself names the person's route (Paperclip's unblock descriptor, built as its status arbiter builds a board
    // route); a newer status decision keeps its own block and route.
    if (ownsBlock && heldForPerson && issue.status === "blocked") {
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

/**
 * A GitHub review the server superseded (isServerSupersededGitHubReview) whose workspace never left 'prepared': the run saved
 * nothing of its workspace. Its unsaved scratch is outdated by design (the newer review starts from the head), and it is not
 * deleted: the epoch's files stay under its abandoned-epoch receipt and retention. A review that saved its workspace keeps the
 * full recovery.
 */
export async function isPreparedOnlyServerSupersededReview(db: Db, run: typeof heartbeatRuns.$inferSelect): Promise<boolean> {
  return isServerSupersededGitHubReview(run) && await preparedOnlyReviewWorkspace(db, run);
}

/** Whether the review's workspace never left 'prepared': no sync, and no save of its work at a run boundary ('final'). The
 * 'initial' seed a first review's preparation writes is not the review's work. */
async function preparedOnlyReviewWorkspace(db: Db, run: typeof heartbeatRuns.$inferSelect) {
  const reference = remoteWorkspaceRunReferenceSchema.safeParse(run.runnerProfileJson?.remoteWorkspace);
  if (!reference.success || reference.data.state !== "prepared" || run.runnerProfileJson?.nativeWorkspaceSync != null) return false;
  const [saved] = await db.select({ id: workspaceOperations.id }).from(workspaceOperations).where(and(
    eq(workspaceOperations.companyId, run.companyId), eq(workspaceOperations.heartbeatRunId, run.id),
    eq(workspaceOperations.phase, "remote_workspace_snapshot"), eq(workspaceOperations.status, "succeeded"),
    sql`${workspaceOperations.metadata}->>'boundary' = 'final'`)).limit(1);
  return !saved;
}

/** A prepared-only review the server superseded: settle it ("settle"), wait for a person's Pi Stop that is still settling
 * ("defer"), or neither: a person stopped it, or it saved its work. */
async function preparedOnlySupersededReviewState(db: Db, run: typeof heartbeatRuns.$inferSelect): Promise<"settle" | "defer" | null> {
  if (!isServerSupersessionCancellation(run)) return null;
  const stop = supersededReviewPersonStop(run);
  if (stop === "stopped" || !await preparedOnlyReviewWorkspace(db, run)) return null;
  return stop === "settling" ? "defer" : "settle";
}

/**
 * Lifts the task's block to todo once the guard found no person's veto on it (personVetoOnTask): the update names the status
 * version it read, so a block or description set since is kept.
 */
/** The replacements waiting behind the task's hold: deferred work for the task that a released lock promotes, each read
 * under its row lock, so an admission deciding it now is seen. Without one, lifting a superseded review's block would
 * leave the task with nothing to run it. The settlement names them (replacementWakeIds) and marks them waiting, so every
 * way they can end is reconciled (reconcileSupersededReviewReplacements). */
async function lockedSupersededReviewReplacements(tx: Db, issue: typeof issues.$inferSelect) {
  return (await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, issue.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->'executionWait' is not null`,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`)).orderBy(agentWakeupRequests.id).for("update")).map(row => row.id);
}

/** A settlement's recorded replacements: waiting until reconciled; then ran, restored (the named wait came back), closed
 * (the task closed: that stays terminal) or moved (someone else moved the task first). */
const SUPERSEDED_REVIEW_REPLACEMENT_WAITING = "waiting";
type SupersededReviewReplacementOutcome = "ran" | "restored" | "closed" | "moved";
const settlementReplacementWaitingSql = sql`${issueRecoveryActions.evidence}#>>'{supersededReviewSettlement,replacement}' = ${SUPERSEDED_REVIEW_REPLACEMENT_WAITING}`;

/**
 * Ours: reconciles every way a superseded review's recorded replacement can end. A replacement that ran (or holds a run)
 * is done. One that ended without a run (refused, cancelled by a pause or budget stop, failed or skipped by the wake
 * queue, or left by a crash between those writes and this one) leaves the task with nothing to run it: with no other
 * work for the task (a queued or claimed wake, a waiting replacement a released lock promotes, a live run), the named
 * wait comes back, the task blocked again with the message route. A task closed meanwhile stays closed, and a task
 * someone else moved keeps their move. Each pass takes the task first, then the hold, as the settlement does; the
 * worker's sweep runs it, and a refusal runs it at once for its task.
 */
export async function reconcileSupersededReviewReplacements(db: Db, scope?: { companyId: string; issueId: string }) {
  const pending = await db.select({ id: issueRecoveryActions.id, companyId: issueRecoveryActions.companyId,
    issueId: issueRecoveryActions.sourceIssueId }).from(issueRecoveryActions).where(and(
    scope ? eq(issueRecoveryActions.companyId, scope.companyId) : undefined,
    scope ? eq(issueRecoveryActions.sourceIssueId, scope.issueId) : undefined,
    eq(issueRecoveryActions.status, "resolved"), settlementReplacementWaitingSql)).orderBy(issueRecoveryActions.updatedAt, issueRecoveryActions.id).limit(25);
  const outcomes: (SupersededReviewReplacementOutcome | null)[] = [];
  for (const hold of pending) outcomes.push(await reconcileSupersededReviewReplacement(db, hold));
  return outcomes;
}

async function reconcileSupersededReviewReplacement(db: Db, ref: { id: string; companyId: string; issueId: string }) {
  return db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, ref.companyId), eq(issues.id, ref.issueId)))
      .for("update");
    const [hold] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, ref.companyId),
      eq(issueRecoveryActions.id, ref.id), settlementReplacementWaitingSql)).for("update");
    if (!hold) return null;
    const settlement = hold.evidence.supersededReviewSettlement as { replacementWakeIds?: unknown; recordedAt?: unknown };
    const ids = Array.isArray(settlement.replacementWakeIds) ? settlement.replacementWakeIds.filter((id): id is string => typeof id === "string") : [];
    const recorded = ids.length ? await tx.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, ref.companyId), inArray(agentWakeupRequests.id, ids)))
      .for("update") : [];
    const now = new Date();
    const settle = async (outcome: SupersededReviewReplacementOutcome, text?: string) => {
      await tx.update(issueRecoveryActions).set({ updatedAt: now, ...(text ? { nextAction: text } : {}),
        evidence: sql`jsonb_set(${text ? sql`jsonb_set(${issueRecoveryActions.evidence}, '{workspaceRecovery,message}', ${JSON.stringify(text)}::jsonb, false)`
          : issueRecoveryActions.evidence}, '{supersededReviewSettlement,replacement}', ${JSON.stringify(outcome)}::jsonb, false)` })
        .where(eq(issueRecoveryActions.id, hold.id));
      return outcome;
    };
    if (recorded.some(wake => wake.runId)) return settle("ran");
    if (recorded.some(wake => ["deferred_issue_execution", "queued", "claimed"].includes(wake.status))) return null;
    if (!issue || ["done", "cancelled"].includes(issue.status)) return settle("closed");
    const settledAt = typeof settlement.recordedAt === "string" ? new Date(settlement.recordedAt) : null;
    if (issue.status !== "todo" || issue.executionRunId || (settledAt && issue.startedAt && issue.startedAt > settledAt)) return settle("moved");
    const [other] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, ref.companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
      or(inArray(agentWakeupRequests.status, ["queued", "claimed"]), and(eq(agentWakeupRequests.status, "deferred_issue_execution"),
        isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->'executionWait' is not null`)))).limit(1);
    const [live] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, ref.companyId), inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
      or(eq(heartbeatRuns.issueId, issue.id), eq(heartbeatRuns.nativeIssueId, issue.id),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issue.id}`))).limit(1);
    // Other work runs the task; it is checked again once that work is decided.
    if (other || live) return null;
    const blocked = await tx.update(issues).set({ status: "blocked", unblockDescriptor: { owner: "board", action: SUPERSEDED_REVIEW_NO_REPLACEMENT_ROUTE },
      blockedTransitionAt: now, updatedAt: now }).where(and(eq(issues.companyId, issue.companyId), eq(issues.id, issue.id),
      eq(issues.status, "todo"), eq(issues.statusVersion, issue.statusVersion))).returning({ id: issues.id });
    if (!blocked.length) return null;
    await notifyStatusCardIssueChange(tx, ref.companyId);
    await notifyRoutineExecutionStatus(tx, issue.id, ref.companyId);
    return settle("restored", `${SUPERSEDED_REVIEW_SETTLED_TEXT} ${SUPERSEDED_REVIEW_NO_REPLACEMENT_TEXT}`);
  });
}

/** A superseded review's block, kept when no replacement is waiting: it names the person's message route. */
async function nameSupersededReviewWait(tx: Db, issue: typeof issues.$inferSelect, now: Date) {
  await tx.update(issues).set({ unblockDescriptor: { owner: "board", action: SUPERSEDED_REVIEW_NO_REPLACEMENT_ROUTE }, updatedAt: now })
    .where(and(eq(issues.companyId, issue.companyId), eq(issues.id, issue.id), eq(issues.status, "blocked"),
      eq(issues.statusVersion, issue.statusVersion)));
}

async function liftSupersededReviewBlock(tx: Db, issue: typeof issues.$inferSelect, now: Date) {
  const lifted = await tx.update(issues).set({ status: "todo", unblockDescriptor: null, blockedTransitionAt: null,
    blockedOwnerNotifiedAt: null, updatedAt: now }).where(and(eq(issues.companyId, issue.companyId), eq(issues.id, issue.id),
    eq(issues.status, "blocked"), eq(issues.statusVersion, issue.statusVersion))).returning({ id: issues.id });
  return lifted.length > 0;
}

/** What a settled hold of a prepared-only superseded review says: there was nothing to keep. */
const SUPERSEDED_REVIEW_NOTHING_TO_RECOVER = "superseded_review_nothing_to_recover";
const SUPERSEDED_REVIEW_SETTLED_TEXT = "A newer review replaced this one before it saved any files, so there was nothing to keep. The stopped review is not continued.";
/** What a superseded review's settlement adds when no replacement is waiting, or a person's veto holds the task. */
const SUPERSEDED_REVIEW_NO_REPLACEMENT_TEXT = "No newer review is waiting, so the task stays blocked; a message continues it.";
const SUPERSEDED_REVIEW_VETO_TEXT = "The task stays blocked as it was left; a message continues it.";

/**
 * The retained-file hold of a prepared-only review the server superseded, whose prepared workspace epoch was already set aside
 * (its files stay under the epoch's own abandoned-epoch receipt and retention). Verifying that source can only fail
 * (source_unavailable), and the last-save fallback cannot take an epoch the workspace has already left, so the hold would wait for
 * the board. It has nothing to recover: it settles here, by the system, before any attempt, when the shared guard
 * (supersededReviewSettleVerdict, stage `retired_epoch`) says so. The stopped review is never continued or replayed: its no-replay
 * record names it superseded. A block the hold owns is lifted to todo, so a replacement review waiting behind it runs. Under a
 * person's veto (a block or description someone else made theirs) the hold keeps its fence instead: nothing is lifted or
 * released until that person acts. Either way the settlement's receipt takes the hold out of the recovery worker's hands.
 * Returns whether the hold is settled (now or by an earlier pass), or waits for a person's Pi Stop that is still settling: either
 * way, this pass attempts nothing.
 */
export async function settleSupersededReviewRetiredHold(db: Db, input: Source): Promise<boolean> {
  // Already settled by an earlier pass: it stays settled, and nothing is attempted again.
  const [settledBefore] = await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, input.actionId),
    sql`${issueRecoveryActions.evidence}->'supersededReviewSettlement'->>'runId' = ${input.runId}`)).limit(1);
  if (settledBefore) return true;
  const settled = await db.transaction(async raw => {
    const tx = raw as unknown as Db;
    const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("update");
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
      eq(heartbeatRuns.id, input.runId))).for("update");
    const [hold] = await tx.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, input.companyId),
      eq(issueRecoveryActions.sourceIssueId, input.issueId), eq(issueRecoveryActions.id, input.actionId))).for("update");
    if (!issue || !run || !hold || hold.evidence.runId !== run.id || !isRetainedFileHold(hold) || hold.evidence.retainedSourceFallback
      || !(["active", "escalated"].includes(hold.status) || (hold.status === "resolved" && hold.outcome === "blocked"))) return null;
    const verdict = await supersededReviewSettleVerdict(tx, { hold, run, issue, stage: "retired_epoch" });
    // A person's Pi Stop still settling: decided on a later pass, once it settles. Nothing is attempted meanwhile.
    if (verdict.kind === "defer") return "deferred" as const;
    if (verdict.kind !== "settle") return null;
    const automatic = hold.evidence.automaticRecovery as Record<string, unknown> | undefined;
    // A veto needs the hold's fence to hold the task; a hold without a no-replay record stays with the worker.
    if (verdict.personVeto && !automatic) return null;
    const now = new Date();
    const veto = verdict.personVeto;
    // With no replacement waiting, the block stays and names the message route: lifting it would leave nothing to run the task.
    const replacements = !veto && issue.status === "blocked" ? await lockedSupersededReviewReplacements(tx, issue) : [];
    const waitsForMessage = !veto && issue.status === "blocked" && replacements.length === 0;
    const text = veto ? `${SUPERSEDED_REVIEW_SETTLED_TEXT} ${SUPERSEDED_REVIEW_VETO_TEXT}`
      : waitsForMessage ? `${SUPERSEDED_REVIEW_SETTLED_TEXT} ${SUPERSEDED_REVIEW_NO_REPLACEMENT_TEXT}`
      : SUPERSEDED_REVIEW_SETTLED_TEXT;
    await tx.update(issueRecoveryActions).set({ status: "resolved", outcome: veto ? "blocked" : "cancelled", resolvedAt: now, updatedAt: now,
      ownerType: "system", ownerAgentId: null, ownerUserId: null, returnOwnerAgentId: hold.returnOwnerAgentId ?? run.agentId,
      resolutionNote: SUPERSEDED_REVIEW_NOTHING_TO_RECOVER, nextAction: text, wakePolicy: null, monitorPolicy: null,
      evidence: { ...hold.evidence,
        // The stopped review is never replayed: superseded, or still blocked while a person's veto holds the task.
        ...(automatic ? { automaticRecovery: { ...automatic, replay: veto ? "blocked" : SUPERSEDED_REVIEW_REPLAY } } : {}),
        continuationDelivery: "not_requested",
        supersededReviewSettlement: { schema: "paperclip.superseded-review-settlement.v1", runId: run.id, outcome: SUPERSEDED_REVIEW_NOTHING_TO_RECOVER,
          personVeto: veto, ...(replacements.length ? { replacementWakeIds: replacements, replacement: SUPERSEDED_REVIEW_REPLACEMENT_WAITING } : {}),
          recordedAt: now.toISOString() },
        // Ended, not recovered: the queued progress adoption wrote never finishes, and no save is claimed.
        workspaceRecovery: { ...(readWorkspaceRecovery(hold.evidence) ?? {}), status: "blocked", message: text, retryable: false } },
    }).where(and(eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.id, hold.id)));
    // The abandoned source is never replayed or replaced automatically.
    await tx.update(nativeRunFinalizations).set({ failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb)
      || ${JSON.stringify({ replacementDenied: SUPERSEDED_REVIEW_NOTHING_TO_RECOVER })}::jsonb` }).where(and(
      eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, run.id)));
    if (waitsForMessage) {
      await nameSupersededReviewWait(tx, issue, now);
    } else if (!veto) {
      // No one else made the block theirs: it is lifted, and a waiting replacement review goes through, as after a released lock.
      if (issue.status === "blocked") await liftSupersededReviewBlock(tx, issue, now);
      await promoteDeferredWorkIntents(tx, { companyId: input.companyId, trigger: "lock_released", issueId: issue.id });
    }
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.issueMonitors);
    await notifyStatusCardIssueChange(tx, input.companyId);
    await notifyRoutineExecutionStatus(tx, issue.id, input.companyId);
    return persistActivity(tx, { companyId: input.companyId, actorType: "system", actorId: "workspace-recovery",
      action: "issue.workspace_recovery_not_needed", entityType: "issue", entityId: issue.id, runId: run.id,
      details: { recoveryActionId: hold.id, reason: SUPERSEDED_REVIEW_NOTHING_TO_RECOVER, personVeto: veto } });
  });
  if (!settled) return false;
  if (settled === "deferred") return true;
  try { publishActivity(settled.publication); } catch { logger.warn({ runId: input.runId }, "Recovery activity delivery deferred"); }
  logger.info({ runId: input.runId, recoveryActionId: input.actionId }, "Superseded review's workspace hold settled: nothing to recover");
  return true;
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
    if (noReplayHold && holdOwnsBlockedStatus(action, issue, run)) {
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
