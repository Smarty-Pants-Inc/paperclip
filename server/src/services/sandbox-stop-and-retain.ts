import { notifyRetainedNativeSessionCleanup } from "./retained-native-session-cleanup-notifications.js";
import { currentControllerProcess } from "./controller-process-identity.js";
import { cleanupLastUsedAt } from "./reusable-sandbox-kept-marker.js";
import { readWarmCloseOwed } from "./warm-close-owed.js";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { isPendingCleanupInFlight } from "./environment-cleanup-state.js";
import { readSandboxOpenInDoubt, SANDBOX_OPEN_IN_DOUBT_KEY, sandboxStillInDoubt } from "./sandbox-open-in-doubt.fork.js";
import { notifyInstructionCopyStopEvidence } from "./instruction-collection-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { notifyStallGateRelease } from "./issue-recovery-notifications.js";
import { randomUUID } from "node:crypto";
import { and, eq, sql, type SQL } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, plugins, sandboxCreationOperations, type Db } from "@paperclipai/db";
import { isBuiltinSandboxProvider } from "./sandbox-provider-runtime.js";
import { hasRemoteTerminationReceipt, remoteTerminationReceipt } from "./remote-execution-termination.js";
import { hasNativeWorkspaceExportResume, readNativeWorkspaceExportResume, settleNativeWorkspaceExportResume } from "./native-runtime/native-workspace-export-resume.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import type { SandboxAbsenceProof } from "./sandbox-absence-proof.js";
import { logSavedCopyHoldEnd, readSavedCopyHold, sandboxEnded, savedCopyHold, SAVED_COPY_HOLD_KEY, SAVED_COPY_UNAVAILABLE, savedCopyHoldReasonSql, type SavedCopyHold } from "./remote-workspace-saved-copy-hold.js";

/** Fork: on a lease whose sandbox was stopped by somebody else than the server that held its agent. His program can still be in it.
 * `stoppedAt` is the Emergency STOP that it was stopped for, if there was one. */
export const STOPPED_FOR_HOLDER_KEY = "stoppedForHolder";

/** A running sandbox that is kept between turns. Every other lease goes the ordinary way of the press, also one that has its note already. */
export function keptSandboxRunning() {
  return sql`(${environmentLeases.status} in ('active', 'retained')
    and ${environmentLeases.leasePolicy} = 'reuse_by_environment' and ${environmentLeases.metadata}->>'driver' = 'sandbox'
    and ${environmentLeases.heartbeatRunId} is not null and ${environmentLeases.providerLeaseId} is not null
    and ${environmentLeases.provider} <> 'local'
    and not (${environmentLeases.metadata} ?| array['sandboxStopAndRetain', 'nativeWorkspaceExportResume']))`;
}

/** The same, until the sandbox is down: the holder writes his note, and then needs seconds to close the session before he stops
 * it. A record of files to be saved changes the policy. Not once it is stopped for him. */
export function sandboxOfItsHolder() {
  return sql`coalesce(${environmentLeases.status} in ('active', 'retained', 'pending_cleanup')
    and coalesce(${environmentLeases.metadata}#>>'{workspaceRestoreRecovery,originalLeasePolicy}', ${environmentLeases.leasePolicy}) = 'reuse_by_environment'
    and ${environmentLeases.metadata}->>'driver' = 'sandbox' and ${environmentLeases.heartbeatRunId} is not null
    and ${environmentLeases.providerLeaseId} is not null and ${environmentLeases.provider} <> 'local'
    and not (${environmentLeases.metadata} ? 'nativeWorkspaceExportResume')
    and ${environmentLeases.metadata}#>>'{stoppedForHolder,leaseId}' is distinct from ${environmentLeases.id}::text, false)`;
}

/** For the write of any note: during a STOP it is the holder's, whoever has closed the run. Only a note that says that it was
 * written for him is not. A save of the files writes one as well, and took the sandbox from under a program still ending. */
export function sandboxNotLeftToHolder() {
  return sql`not (${sandboxOfItsHolder()} and ${environmentLeases.metadata}#>>'{leaseController,bootId}' is distinct from ${currentControllerBootId()}
    and exists (select 1 from companies company where company.id = ${environmentLeases.companyId}
      and company.status = 'paused' and company.pause_reason = 'emergency_stop'))`;
}

const stoppedForHolderMark = () => sql`jsonb_build_object(${STOPPED_FOR_HOLDER_KEY}::text, jsonb_build_object('leaseId', ${environmentLeases.id}::text,
  'stoppedAt', (select company.stopped_at from companies company where company.id = ${environmentLeases.companyId})))`;

/** The holder's note is there, and he has not begun the stop: the next cleanup sends it, for him. */
export function notedAndNotStopped() {
  return sql`(${environmentLeases.status} = 'pending_cleanup' and ${environmentLeases.metadata} ? 'sandboxStopAndRetain' and ${sandboxOfItsHolder()}
    and coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') <> 'true'
    and coalesce(${environmentLeases.metadata}->>'pendingCleanupRetryAttempts', '0') = '0')`;
}

export async function sendHoldersStopForHim(tx: Db, lease: { id: string; companyId: string; heartbeatRunId: string | null }): Promise<boolean> {
  const marked = await writeEnvironmentCleanup(tx, write => write.update(environmentLeases)
    .set({ metadata: sql`${environmentLeases.metadata} || ${stoppedForHolderMark()}` })
    .where(and(eq(environmentLeases.id, lease.id), notedAndNotStopped())).returning({ id: environmentLeases.id }),
  { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined });
  return marked.length > 0;
}

/** Fork: on the old lease of a sandbox that is being woken (`until`: no answer can come after it), or whose wake got no
 * answer (`until` 0). There is no new lease yet, and the old one still says that the sandbox is stopped. */
export const SANDBOX_WAKE_KEY = "sandboxWakeAttempt";

type Lease = Pick<typeof environmentLeases.$inferSelect,
  "id" | "companyId" | "heartbeatRunId" | "provider" | "providerLeaseId" | "metadata">;
/** Fork: how long a sandbox is kept that was put away, or that holds folders which a save left out. */
export const KEPT_SANDBOX_MS = 30 * 24 * 60 * 60_000;
export const SANDBOX_STOP_AND_RETAIN_KEY = "sandboxStopAndRetain";
/** Fork: what a cleanup answers when a provider without a stop call has put a sandbox away for its next use. */
export const SANDBOX_PUT_AWAY = Symbol("sandbox put away");
/** Fork: when that was, and until when the cleanup leaves the sandbox alone. Nobody saw it stop, so it is looked at again. */
export const SANDBOX_PUT_AWAY_KEY = "sandboxPutAway";
/** Top-level marker an ownership settle leaves on a lease whose sandbox it
 * stopped and kept. It outlives the stop intent, so the retained orphan can
 * be destroyed once nothing references it. */
export const ORPHANED_SANDBOX_RECOVERY_KEY = "orphanedRunLeaseRecovery";

/** A successful stop is not by itself proof that the allocation was retained.
 * Require the dedicated stop-only dispatch receipt and its independent stop
 * confirmation, both bound to the original lease. No provider work is allowed. */
export function hasConfirmedSandboxStopAndRetain(lease: typeof environmentLeases.$inferSelect): boolean {
  const acquiredAt = lease.acquiredAt.getTime();
  const releasedAt = lease.releasedAt?.getTime();
  const expiresAt = lease.expiresAt?.getTime();
  if (!Number.isFinite(acquiredAt) || releasedAt === undefined || !Number.isFinite(releasedAt)
    || (expiresAt !== undefined && (!Number.isFinite(expiresAt) || expiresAt <= Date.now()))) return false;
  const value = lease.metadata?.sandboxStopAndRetainReceipt;
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const receipt = value as Record<string, unknown>;
  const termination = lease.metadata?.remoteExecutionTermination as Record<string, unknown> | undefined;
  if (lease.status !== "released" || !hasRemoteTerminationReceipt(lease) || readSandboxOpenInDoubt(lease.metadata)
    || termination?.state !== "stopped" || hasStopOnlyCleanup(lease)
    || lease.metadata?.pendingCleanupInFlight === true
    || receipt.schema !== "paperclip.sandbox-stop-and-retain-receipt.v1"
    || receipt.companyId !== lease.companyId || receipt.runId !== lease.heartbeatRunId
    || receipt.leaseId !== lease.id || receipt.provider !== lease.provider
    || receipt.providerLeaseId !== lease.providerLeaseId
    || typeof receipt.requestId !== "string" || !receipt.requestId.trim()
    || typeof receipt.confirmedAt !== "string" || receipt.confirmedAt !== termination.confirmedAt) return false;
  const confirmedAt = Date.parse(receipt.confirmedAt);
  if (!Number.isFinite(confirmedAt) || confirmedAt < acquiredAt || confirmedAt > releasedAt) return false;
  if (receipt.builtinProvider !== undefined) {
    return receipt.builtinProvider === lease.provider && isBuiltinSandboxProvider(lease.provider!)
      && receipt.method === "builtin.stopLease" && receipt.pluginId === undefined
      && lease.metadata?.pluginId == null && !lease.metadata?.sandboxProviderPlugin;
  }
  return receipt.method === "environmentStopLease" && typeof receipt.pluginId === "string"
    && !!receipt.pluginId.trim() && receipt.pluginId === lease.metadata?.pluginId;
}

/** Lease statuses through which another lease still holds the same provider
 * allocation. Stop-only cleanup never stops an allocation another lease holds. */
export const SANDBOX_ALLOCATION_HOLDER_STATUSES = ["active", "retained", "pending_cleanup"] as const;

/** A stop-only dispatch settles when the provider confirms the exact sandbox
 * stopped, or that it is already gone (for example, boxd reports `destroyed`
 * for a machine it cannot find). A gone sandbox runs nothing and keeps no
 * files, so its settle records the destruction and never a retain receipt.
 * A native workspace export resume still needs a stopped sandbox. */
export function acceptedStopOnlyReceipt(lease: Lease, value: unknown): boolean {
  const state = remoteTerminationReceipt(lease, value)?.state;
  return state === "stopped" || state === "destroyed" && !hasNativeWorkspaceExportResume(lease);
}

export function hasStopOnlyCleanup(lease: Pick<Lease, "metadata">): boolean {
  return hasNativeWorkspaceExportResume(lease)
    || Object.prototype.hasOwnProperty.call(lease.metadata ?? {}, SANDBOX_STOP_AND_RETAIN_KEY);
}

export function stopOnlyCleanupKey(lease: Pick<Lease, "metadata">) {
  return hasNativeWorkspaceExportResume(lease) ? "nativeWorkspaceExportResume" : SANDBOX_STOP_AND_RETAIN_KEY;
}

export function readStopOnlyCleanup(lease: Lease) {
  if (hasNativeWorkspaceExportResume(lease)) return readNativeWorkspaceExportResume(lease);
  const value = lease.metadata?.[SANDBOX_STOP_AND_RETAIN_KEY];
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const intent = value as Record<string, unknown>;
  if (intent.schema !== "paperclip.sandbox-stop-and-retain.v1"
    || intent.companyId !== lease.companyId || intent.runId !== lease.heartbeatRunId || !lease.heartbeatRunId
    || intent.leaseId !== lease.id || intent.provider !== lease.provider || !lease.provider
    || intent.providerLeaseId !== lease.providerLeaseId || !lease.providerLeaseId
    || typeof intent.requestId !== "string" || !intent.requestId) return null;
  if (intent.builtinProvider !== undefined) {
    if (intent.builtinProvider !== lease.provider || !isBuiltinSandboxProvider(lease.provider)
      || intent.pluginId !== undefined || lease.metadata?.pluginId != null || lease.metadata?.sandboxProviderPlugin) return null;
    return { ...intent, requestId: intent.requestId, pluginId: null, builtinProvider: lease.provider };
  }
  if (typeof intent.pluginId !== "string" || !intent.pluginId || intent.pluginId !== lease.metadata?.pluginId) return null;
  return { ...intent, requestId: intent.requestId, pluginId: intent.pluginId, builtinProvider: null };
}

/** A claimed destroy that still has a stop to fall back to. The provider
 * may be offline, or the server may have died before checking the save.
 * This is a retry of the destroy itself, never a destroy after a stop. Once
 * the provider was asked and did not destroy it, the stop's turn comes
 * (`returnToOwedStop`), if the provider has one. */
export const SANDBOX_DESTROY_PENDING = "sandbox_destroy_pending";

/** Match the validated request and its binding, not unrelated writes such as
 * a backup stamp or the cleanup sweep's retry counters. */
export function sameOrdinaryStopSql(lease: Lease) {
  const intent = readStopOnlyCleanup(lease);
  if (!intent || hasNativeWorkspaceExportResume(lease)) return sql`false`;
  const metadata = environmentLeases.metadata;
  return and(
    eq(environmentLeases.companyId, lease.companyId),
    eq(environmentLeases.heartbeatRunId, lease.heartbeatRunId!),
    eq(environmentLeases.provider, lease.provider!),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId!),
    sql`${metadata}->${SANDBOX_STOP_AND_RETAIN_KEY} = ${JSON.stringify(lease.metadata![SANDBOX_STOP_AND_RETAIN_KEY])}::jsonb`,
    sql`${metadata}->>'pluginId' is not distinct from ${intent.pluginId}`,
    sql`${metadata}->'sandboxProviderPlugin' is not distinct from ${JSON.stringify(lease.metadata!.sandboxProviderPlugin) ?? null}::jsonb`,
    sql`not (${metadata} ?| array['nativeWorkspaceExportResume', 'workspaceRestoreRecovery'])`,
  );
}

/** A failed stop must not prevent rechecking the save that caused it. Only
 * the sweep can claim this retry, with the original stop still as fallback. */
export function heldDestroyDue(lease: Lease) {
  const hold = readSavedCopyHold(lease.metadata);
  return Boolean(hold && Date.parse(hold.nextCheckAt) <= Date.now()
    && !hasNativeWorkspaceExportResume(lease) && !lease.metadata?.workspaceRestoreRecovery && readStopOnlyCleanup(lease));
}

export function stopOnlyOnRetry(lease: Lease & { failureReason?: string | null }) {
  return hasStopOnlyCleanup(lease) && (lease.failureReason !== SANDBOX_DESTROY_PENDING
    || hasNativeWorkspaceExportResume(lease) || !readStopOnlyCleanup(lease)
    || Boolean(lease.metadata?.workspaceRestoreRecovery || (lease.metadata?.[SAVED_COPY_HOLD_KEY] && !heldDestroyDue(lease))));
}

/** Persist before provider dispatch so an older worker or a restart cannot turn
 * an explicit stop into ordinary destructive release. Invalid pins stay pending.
 * `recovery` marks an ownership settle on the intent and on the lease
 * (`ORPHANED_SANDBOX_RECOVERY_KEY`); the pending-cleanup sweep dispatches such
 * a stop's first attempt without its retry backoff. `retention` sets a repair
 * hold's policy and metadata in the same write: a second write to the row in
 * one transaction re-runs its foreign-key checks, which wait on any run that
 * holds the shared environment row. `claim` is the caller's own attempt on that
 * stop, in the same write for the same reason. */
export async function prepareSandboxStopAndRetain(db: Db, lease: Lease, recovery?: Record<string, unknown>,
  retention?: { leasePolicy: string; metadata: Record<string, unknown> }, claim?: Record<string, unknown>) {
  return prepareStopAndRetain(db, lease, "active", recovery, retention, undefined, claim);
}

/** Historical release rows can lack a stop receipt. Re-inspect the exact
 * recorded allocation using stop-only dispatch; never infer that it stopped.
 * The preservation owner verifies source eligibility and exclusive allocation
 * ownership before calling. Lease reuse policy does not authorize destruction. */
export async function prepareHistoricalSandboxStopVerification(db: Db, lease: typeof environmentLeases.$inferSelect, claim?: Record<string, unknown>) {
  if (lease.status !== "released" || !lease.heartbeatRunId || !lease.providerLeaseId ||
      isPendingCleanupInFlight(lease.metadata))
    return null;
  return prepareStopAndRetain(db, lease, "released", undefined, undefined, undefined, claim);
}

/** A repair-only resume invalidates the old stop receipt atomically. This is
 * separate from ordinary release; a released timestamp alone cannot grant it.
 * Source eligibility belongs to the preservation owner, including accepted
 * native exports whose original allocation policy is reusable. */
export async function prepareStoppedSandboxForRecovery(db: Db, lease: typeof environmentLeases.$inferSelect, claim?: Record<string, unknown>) {
  if (!hasRemoteTerminationReceipt(lease) || lease.status !== "released"
    || (lease.metadata?.remoteExecutionTermination as { state?: string })?.state !== "stopped") return null;
  const { remoteExecutionTermination, sandboxStopAndRetainReceipt } = lease.metadata!;
  return prepareStopAndRetain(db, lease, "released", { priorStop: { remoteExecutionTermination,
    ...(sandboxStopAndRetainReceipt === undefined ? {} : { sandboxStopAndRetainReceipt }) } }, undefined, undefined, claim);
}

export async function confirmSandboxRecoveryRestart(db: Db, lease: typeof environmentLeases.$inferSelect, options: { attemptId: string }) {
  if (!suspendedSandboxStop(lease)) return lease;
  const [updated] = await db.update(environmentLeases).set({ updatedAt: new Date(),
    metadata: sql`jsonb_set(${environmentLeases.metadata}, '{sandboxStopAndRetain}', (${environmentLeases.metadata}->'sandboxStopAndRetain') - 'priorStop')`,
  }).where(stopOnlyAttempt(lease, options.attemptId)).returning();
  return updated ?? null;
}

/** Fork: the open was never confirmed, or it was only for a look at the files, and now the stop failed. The earlier receipt comes back, for nobody's work may wait for this sandbox. But
 * it can be up all the same, so the lease says so, and the cleanup stops it later (stopSandboxesOpenedInDoubt). */
export async function restoreSandboxStopAfterFailedRestart(db: Db, lease: typeof environmentLeases.$inferSelect, options: { attemptId: string }) {
  const prior = suspendedSandboxStop(lease);
  // A reusable sandbox may have woken even if its reply was lost. Keep the stop pending until the provider confirms it again.
  if (!prior || lease.leasePolicy === "reuse_by_environment") return null;
  const restored = { remoteExecutionTermination: prior.remoteExecutionTermination,
    ...(prior.sandboxStopAndRetainReceipt === undefined ? {} : { sandboxStopAndRetainReceipt: prior.sandboxStopAndRetainReceipt }) };
  if ((restored.remoteExecutionTermination as { state?: unknown } | undefined)?.state !== "stopped"
    || !hasRemoteTerminationReceipt({ ...lease, status: "released", cleanupStatus: "success", metadata: { ...lease.metadata, ...restored } })) return null;
  const now = new Date();
  const [updated] = await writeEnvironmentCleanup(db, async tx => {
    await notifyRetainedNativeSessionCleanup(tx, { companyId: lease.companyId, runId: lease.heartbeatRunId! });
    return tx.update(environmentLeases).set({
      status: "released", cleanupStatus: "success", failureReason: savedCopyHoldReasonSql(environmentLeases.metadata), updatedAt: now,
      metadata: sql`(${environmentLeases.metadata} - 'remoteExecutionTermination' - 'sandboxStopAndRetain' - 'sandboxStopAndRetainReceipt' - ${SANDBOX_OPEN_IN_DOUBT_KEY}::text) || ${JSON.stringify({
        ...restored, ...sandboxStillInDoubt(lease.metadata, now), pendingCleanupInFlight: false, pendingCleanupLeaseExpiresAtMs: 0,
      })}::jsonb`,
    }).where(stopOnlyAttempt(lease, options.attemptId)).returning();
  }, { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined });
  return updated ?? null;
}

function suspendedSandboxStop(lease: typeof environmentLeases.$inferSelect) {
  if (hasNativeWorkspaceExportResume(lease) || !readStopOnlyCleanup(lease)) return null;
  const prior = (lease.metadata![SANDBOX_STOP_AND_RETAIN_KEY] as Record<string, unknown>).priorStop;
  return prior && typeof prior === "object" && !Array.isArray(prior) ? prior as Record<string, unknown> : null;
}

function stopOnlyAttempt(lease: Lease, attemptId: string) {
  return and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId),
    eq(environmentLeases.heartbeatRunId, lease.heartbeatRunId!), eq(environmentLeases.provider, lease.provider!),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId!), eq(environmentLeases.status, "pending_cleanup"),
    sql`${environmentLeases.metadata}->>'pendingCleanupAttemptId' = ${attemptId}`,
    sql`${environmentLeases.metadata}->'sandboxStopAndRetain' = ${JSON.stringify(lease.metadata?.[SANDBOX_STOP_AND_RETAIN_KEY])}::jsonb`,
    sql`${environmentLeases.metadata}->>'pluginId' is not distinct from ${readStopOnlyCleanup(lease)?.pluginId ?? null}`);
}

/** A warm sandbox kept running for reuse whose task moved to another workspace:
 * stop it through the stop-only contract so the provider confirms the stop
 * before anything destroys it. The ownership settle verifies the move. */
export async function prepareSupersededWarmSandboxStop(db: Db, lease: typeof environmentLeases.$inferSelect, recovery: Record<string, unknown>,
  /** Checked in the same atomic update as the stop intent (for example, no successor run started meanwhile). */
  condition?: SQL) {
  if (lease.status !== "retained" || lease.leasePolicy !== "reuse_by_environment" || !lease.heartbeatRunId
    || !lease.providerLeaseId || isPendingCleanupInFlight(lease.metadata)) return null;
  return prepareStopAndRetain(db, lease, "retained", recovery, undefined, condition);
}

/** An ended run still owes unsaved files from this sandbox, and no stop-and-retain
 * receipt ever arrived for it. Stop and keep it through the stop-only contract,
 * whatever cleanup it was waiting on: its pending-cleanup sweep then dispatches
 * the stop and retries it until the provider confirms. A destroyed sandbox, a
 * stop already in progress and a sandbox another lease holds are left alone;
 * the caller verifies that the run has ended, or that its company is on Emergency STOP (`metadata` then says so). */
export async function prepareUnconfirmedSourceSandboxStop(db: Db, lease: typeof environmentLeases.$inferSelect,
  metadata?: Record<string, unknown>) {
  if (!lease.heartbeatRunId || !lease.provider || lease.provider === "local" || !lease.providerLeaseId
    || isPendingCleanupInFlight(lease.metadata) || hasStopOnlyCleanup(lease)
    || (lease.metadata?.remoteExecutionTermination as { state?: string } | undefined)?.state === "destroyed") return null;
  return prepareStopAndRetain(db, lease, lease.status, {}, metadata && { leasePolicy: lease.leasePolicy, metadata });
}

async function prepareStopAndRetain(db: Db, lease: Lease, fromStatus: string, recovery: Record<string, unknown> = {},
  retention?: { leasePolicy: string; metadata: Record<string, unknown> }, condition?: SQL, claim?: Record<string, unknown>) {
  const requestId = randomUUID(), now = new Date();
  const forHolder = recovery.recoveredOrphanedRunLease === true || retention?.metadata[STOPPED_FOR_HOLDER_KEY] !== undefined;
  const intent = { schema: "paperclip.sandbox-stop-and-retain.v1", requestId,
    companyId: lease.companyId, runId: lease.heartbeatRunId, leaseId: lease.id,
    provider: lease.provider, providerLeaseId: lease.providerLeaseId,
    ...(lease.provider && isBuiltinSandboxProvider(lease.provider) && !lease.metadata?.sandboxProviderPlugin && lease.metadata?.pluginId == null
      ? { builtinProvider: lease.provider } : { pluginId: lease.metadata?.pluginId }), ...recovery };
  const [updated] = await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
    status: "pending_cleanup", cleanupStatus: "failed", failureReason: "sandbox_stop_pending", releasedAt: now, updatedAt: now,
    ...(retention ? { leasePolicy: retention.leasePolicy } : {}),
    // A destroy claim turned into this stop drops its recorded destroy method.
    metadata: sql`(coalesce(${environmentLeases.metadata}, '{}'::jsonb) - 'remoteExecutionTermination' - 'sandboxStopAndRetainReceipt'
      - ${fromStatus === "pending_cleanup" ? "pluginLeaseCleanupMethod" : ""}::text - ${claim ? "pendingCleanupController" : ""}::text
      - (case when (${environmentLeases.metadata}#>>'{sandboxWakeAttempt,until}')::numeric > ${Date.now()} then '' else ${SANDBOX_WAKE_KEY} end)::text) || ${JSON.stringify({
      [SANDBOX_STOP_AND_RETAIN_KEY]: intent, pendingCleanupAttemptId: requestId,
      ...(fromStatus === "active" && Object.keys(recovery).length
        ? { [ORPHANED_SANDBOX_RECOVERY_KEY]: { ...recovery, runId: lease.heartbeatRunId, recoveredAt: now.toISOString() } } : {}),
      pendingCleanupInFlight: false, pendingCleanupLeaseExpiresAtMs: 0,
      pendingCleanupRetryAfterMs: 0, pendingCleanupRetryAttempts: 0, pendingCleanupRetryCapWarned: false,
      ...retention?.metadata, ...claim,
    })}::jsonb || ${forHolder ? stoppedForHolderMark() : sql`'{}'::jsonb`}`,
  }).where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId),
    eq(environmentLeases.heartbeatRunId, lease.heartbeatRunId!), eq(environmentLeases.status, fromStatus),
    sql`${environmentLeases.provider} is not distinct from ${lease.provider}`,
    sql`${environmentLeases.providerLeaseId} is not distinct from ${lease.providerLeaseId}`,
    sql`${environmentLeases.metadata} is not distinct from ${lease.metadata === null ? null : JSON.stringify(lease.metadata)}::jsonb`,
    condition, forHolder ? undefined : sandboxNotLeftToHolder(),
  )).returning(), { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined });
  return updated ?? null;
}

/** Whether this stop stands in for a refused destroy, so its receipt removes nothing. */
export function stopReplacesRefusedDestroy(lease: Pick<Lease, "metadata">): boolean {
  const intent = lease.metadata?.[SANDBOX_STOP_AND_RETAIN_KEY] as { warmSessionBackupOwed?: unknown } | undefined;
  return intent?.warmSessionBackupOwed === true || Boolean(lease.metadata?.[SAVED_COPY_HOLD_KEY]);
}

/** Stamp the owner together with the intent so a cleanup worker cannot
 * take the start's first attempt between preparing and claiming it. */
export async function stopAttemptMetadata(attemptId: string) {
  const controller = { ...await currentControllerProcess(), attemptId };
  return { pendingCleanupAttemptId: attemptId, pendingCleanupInFlight: true,
    pendingCleanupLeaseExpiresAtMs: Date.now() + 15 * 60_000, pendingCleanupController: controller };
}

/** A destroy refused because the save of a workspace on the sandbox can't be read
 * back, or can't be checked now: stop and keep the sandbox, with the hold that says
 * so. It always goes through the stop-only contract, so the provider confirms the
 * stop, also of a sandbox that had stopped before and was only queued to be
 * destroyed. The retained-orphan settlement asks for the save again and destroys
 * the sandbox when it can be read; it lists a reusable lease, or an ephemeral one
 * with the orphan's mark, so a lease of any other policy becomes the latter. */
export async function prepareUnreadableSaveSandboxStop(db: Db, lease: typeof environmentLeases.$inferSelect,
  options: { claimAttemptId?: unknown; hold: SavedCopyHold; teardownPluginId?: string; startAttemptId?: string }) {
  if (!lease.heartbeatRunId || !lease.providerLeaseId || lease.status === "expired" || hasNativeWorkspaceExportResume(lease)
    || (lease.metadata?.remoteExecutionTermination as { state?: unknown } | undefined)?.state === "destroyed") return null;
  const inFlight = lease.metadata?.pendingCleanupInFlight === true;
  const claimed = lease.status === "pending_cleanup" && inFlight && typeof options.claimAttemptId === "string"
    && lease.metadata?.pendingCleanupAttemptId === options.claimAttemptId;
  if (!claimed && (inFlight || lease.status === "pending_cleanup")) return null;
  const reusable = lease.leasePolicy === "reuse_by_environment";
  const metadata = { [SAVED_COPY_HOLD_KEY]: options.hold,
    ...(reusable ? {} : { [ORPHANED_SANDBOX_RECOVERY_KEY]: { workspaceSaveUnreadable: true,
      runId: lease.heartbeatRunId, recoveredAt: options.hold.since } }) };
  if (hasStopOnlyCleanup(lease)) return returnToOwedStop(db, lease, options.claimAttemptId, { leasePolicy: reusable ? lease.leasePolicy : "ephemeral", metadata });
  if (reusable && hasRemoteTerminationReceipt(lease)) {
    const [held] = await db.update(environmentLeases).set({ failureReason: SAVED_COPY_UNAVAILABLE,
      metadata: sql`${environmentLeases.metadata} || ${JSON.stringify(metadata)}::jsonb` })
      .where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.status, lease.status),
        sql`${environmentLeases.metadata} = ${JSON.stringify(lease.metadata)}::jsonb`)).returning();
    return held ?? null;
  }
  // A by-key ephemeral teardown can resolve a reinstall. Pin its *new* stop
  // to the authorized teardown worker in the same compare-and-swap, only if
  // the original installation is gone. Never redirect an existing stop or a
  // creation cleanup, or rotate the pin just because a worker is offline.
  const prior = lease.metadata?.pluginId;
  const reinstall = claimed && lease.leasePolicy === "ephemeral" && lease.metadata?.sandboxProviderPlugin
    && !lease.metadata.creationOperationId && !lease.metadata.failedCreateCleanup && typeof prior === "string"
    && options.teardownPluginId && options.teardownPluginId !== prior;
  const pin = reinstall ? { pluginId: options.teardownPluginId } : {};
  const startClaim = options.startAttemptId ? await stopAttemptMetadata(options.startAttemptId) : {};
  return prepareStopAndRetain(db, lease, lease.status, { workspaceSaveUnreadable: true, ...(options.startAttemptId ? { replacedAtStart: true } : {}), ...pin },
    { leasePolicy: reusable ? lease.leasePolicy : "ephemeral", metadata: { ...metadata, ...pin, ...startClaim } },
    and(reinstall ? sql`not exists (select 1 from ${plugins} where ${plugins.id}::text = ${prior})` : undefined,
      sql`NOT EXISTS (SELECT 1 FROM ${heartbeatRuns} WHERE ${heartbeatRuns.id} = ${environmentLeases.heartbeatRunId}
        AND ${heartbeatRuns.companyId} = ${environmentLeases.companyId} AND ${heartbeatRuns.status} IN ('queued', 'scheduled_retry', 'running'))`));
}

/** A refused or failed destroy that had an ordinary stop to fall back to. The destroy owns the claim, not the stop: give the original
 * stop back to the sweep, including its request id, provider pin and recovery data. Null: this caller holds no such claim. */
export async function returnToOwedStop(db: Db, lease: typeof environmentLeases.$inferSelect, claimAttemptId: unknown,
  kept: { leasePolicy?: string; metadata?: Record<string, unknown> } = {}, condition?: SQL) {
  const stop = readStopOnlyCleanup(lease);
  if (!stop || lease.status !== "pending_cleanup" || lease.failureReason !== SANDBOX_DESTROY_PENDING || typeof claimAttemptId !== "string"
    || lease.metadata?.pendingCleanupInFlight !== true || lease.metadata.pendingCleanupAttemptId !== claimAttemptId) return null;
  // Refused for another reason than the workspace's save: a hold that was due is asked again later, not before the stop.
  const held = !kept.metadata && readSavedCopyHold(lease.metadata) ? { [SAVED_COPY_HOLD_KEY]: savedCopyHold("unknown", new Date(), lease.metadata) } : {};
  const [pending] = await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
    failureReason: "sandbox_stop_pending", ...(kept.leasePolicy ? { leasePolicy: kept.leasePolicy } : {}),
    // A delete of the environment that asked for the destroy didn't end the hold either.
    metadata: sql`(${environmentLeases.metadata} - 'savedCopyHoldReleasedByEnvironmentDelete') || ${JSON.stringify({ ...held, ...kept.metadata, pendingCleanupAttemptId: stop.requestId,
      pendingCleanupInFlight: false, pendingCleanupLeaseExpiresAtMs: 0, pendingCleanupRetryAfterMs: 0 })}::jsonb`,
  }).where(and(stopOnlyAttempt(lease, claimAttemptId), condition,
    sql`${environmentLeases.metadata} = ${JSON.stringify(lease.metadata)}::jsonb`)).returning(),
  { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined });
  return pending ?? null;
}

/** A destroy refused because a warm session on the sandbox has no newer backup:
 * stop and keep the sandbox instead, under the destroy's own scope condition.
 * A destroy claim the caller holds (`pending_cleanup`, its attempt id) becomes
 * the stop in place, so its retries dispatch a stop, never the destroy. */
export async function prepareOwedWarmSandboxStop(db: Db, lease: typeof environmentLeases.$inferSelect,
  options: { claimAttemptId?: unknown; condition?: SQL } = {}) {
  if (!lease.heartbeatRunId || !lease.providerLeaseId) return null;
  if (readStopOnlyCleanup(lease)) return returnToOwedStop(db, lease, options.claimAttemptId, {}, options.condition);
  const recovery = { warmSessionBackupOwed: true };
  if (lease.status === "active" || lease.status === "retained") {
    if (lease.metadata?.pendingCleanupInFlight === true) return null;
    return prepareStopAndRetain(db, lease, lease.status, recovery, undefined, options.condition);
  }
  if (lease.status === "pending_cleanup" && typeof options.claimAttemptId === "string"
    && lease.metadata?.pendingCleanupInFlight === true && lease.metadata?.pendingCleanupAttemptId === options.claimAttemptId) {
    return prepareStopAndRetain(db, lease, "pending_cleanup", recovery, undefined, options.condition);
  }
  return null;
}

export async function settleStopOnlyCleanup(db: Db, lease: Lease, options: { attemptId: string; receipt?: unknown }) {
  const settled = await settleClaimedStop(db, lease, options);
  // Asked to stop it, the provider said that it no longer exists.
  if (settled && sandboxEnded(settled)) logSavedCopyHoldEnd(settled, "sandbox_gone");
  return settled;
}

async function settleClaimedStop(db: Db, lease: Lease, options: { attemptId: string; receipt?: unknown }) {
  if (hasNativeWorkspaceExportResume(lease)) return settleNativeWorkspaceExportResume(db, lease, options);
  const intent = readStopOnlyCleanup(lease);
  if (!intent) return null;
  if (options.receipt === SANDBOX_PUT_AWAY) return settlePutAwaySandbox(db, lease, options.attemptId);
  const receipt = remoteTerminationReceipt(lease, options.receipt);
  const record = (connection: Db) => recordStopOnlyReceipt(connection, lease, options, intent, receipt);
  const runId = lease.heartbeatRunId;
  // Fork: so may the first settlement of any start that was stopped before its dispatch, on whatever computer.
  const [stoppedStart] = receipt && runId ? await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId),
    eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.status, "cancelled"),
    sql`${heartbeatRuns.resultJson}->>'preDispatchCancellationSettledAt' is not null`)) : [];
  if (!receipt || !runId || !stoppedStart && !readWarmCloseOwed(lease)?.borrowedCloseBootId) return record(db);

  // The cancelled waiter's first settlement may have preceded this receipt. Retry in the
  // receipt transaction (task → run → lease), whether release or the cleanup sweep delivered it.
  const { lockWorkspaceRunParents } = await import("./remote-workspaces.js");
  const { settleCancelledLegacyPreparation } = await import("./legacy-execution-recovery.js");
  let settlementFailure: { error: unknown } | undefined;
  const result = await db.transaction(async tx => {
    await lockWorkspaceRunParents(tx, lease.companyId, runId);
    const connection = tx as unknown as Db;
    const released = await record(connection);
    if (!released || !stoppedStart && !readWarmCloseOwed(released)?.borrowedCloseBootId) return released;
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId),
      eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.runtimeMode, "legacy"),
      eq(heartbeatRuns.status, "cancelled")));
    const proof = run?.resultJson?.preDispatchCancellationSettledAt;
    if (run && typeof proof === "string" && Number.isFinite(Date.parse(proof))) {
      // Settlement has its own savepoint. Surface a failed correction only after
      // committing the provider receipt: it must never cause another stop RPC.
      try {
        await settleCancelledLegacyPreparation(connection, { run, providerDispatchStarted: false, queuePauseResume: true });
      } catch (error) { settlementFailure = { error }; }
    }
    return released;
  });
  if (settlementFailure) throw settlementFailure.error;
  return result;
}

/** Fork: the provider took the sandbox back without an error, as at the end of its every use. That is no proof of a stop: no
 * receipt is written, its marker stays, and after the time that other unsaved files are kept the cleanup takes it up again. */
async function settlePutAwaySandbox(db: Db, lease: Lease, attemptId: string) {
  const now = new Date();
  const [updated] = await writeEnvironmentCleanup(db, async tx => {
    await notifyRetainedNativeSessionCleanup(tx, { companyId: lease.companyId, runId: lease.heartbeatRunId! });
    return tx.update(environmentLeases).set({
      status: "retained", cleanupStatus: "success", failureReason: savedCopyHoldReasonSql(environmentLeases.metadata), lastUsedAt: cleanupLastUsedAt(now), updatedAt: now,
      metadata: sql`(${environmentLeases.metadata} - 'remoteExecutionTermination' - 'sandboxStopAndRetain') || ${JSON.stringify({
        [SANDBOX_PUT_AWAY_KEY]: { at: now.toISOString(), until: new Date(now.getTime() + KEPT_SANDBOX_MS).toISOString() },
        pendingCleanupInFlight: false, pendingCleanupLeaseExpiresAtMs: 0 })}::jsonb`,
    }).where(stopOnlyAttempt(lease, attemptId)).returning();
  }, { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined });
  return updated ?? null;
}

async function recordStopOnlyReceipt(db: Db, lease: Lease, options: { attemptId: string },
  intent: NonNullable<ReturnType<typeof readStopOnlyCleanup>>, receipt: ReturnType<typeof remoteTerminationReceipt>) {
  const stopped = receipt?.state === "stopped";
  // The provider confirmed the sandbox is gone: the stop settles with that
  // receipt, and nothing claims its files were retained.
  const gone = receipt?.state === "destroyed";
  const now = new Date();
  const recordedIntent = lease.metadata?.[SANDBOX_STOP_AND_RETAIN_KEY] as Record<string, unknown> | undefined;
  // A queued destroy that became this stop is over once the sandbox is confirmed stopped. Until then its mark carries the
  // earlier stop receipt that a next run relies on. Left behind, it would hide the sandbox from every later check.
  const queuedDestroy = lease.metadata?.[SAVED_COPY_HOLD_KEY] ? sql`- 'workspaceRecoveryCleanup'` : sql``;
  const removeIntent: SQL = stopped ? sql`- 'sandboxStopAndRetain' - ${SANDBOX_OPEN_IN_DOUBT_KEY}::text ${queuedDestroy}`
    : gone ? sql`- 'sandboxStopAndRetain' - 'sandboxStopAndRetainReceipt' - ${SANDBOX_OPEN_IN_DOUBT_KEY}::text` : sql``;
  const legacyOrphan = stopped && recordedIntent?.recoveredOrphanedRunLease === true && !lease.metadata?.[ORPHANED_SANDBOX_RECOVERY_KEY]
    ? { [ORPHANED_SANDBOX_RECOVERY_KEY]: { recoveredOrphanedRunLease: true, ownerProof: recordedIntent.ownerProof ?? null,
      runId: lease.heartbeatRunId, recoveredAt: now.toISOString(), fromStopIntent: true } } : {};
  const [updated] = await writeEnvironmentCleanup(db, async tx => {
    if (stopped || gone) {
      await notifyRetainedNativeSessionCleanup(tx, { companyId: lease.companyId, runId: lease.heartbeatRunId! });
      // A stop receipt is new evidence for a save hold waiting on it, and for
      // an ended run whose unsaved files wait on it before they get a hold.
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.workspaceRecovery);
      await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeRunProjection,
        JSON.stringify({ companyId: lease.companyId, runId: lease.heartbeatRunId }));
    }
    const updated = await tx.update(environmentLeases).set({
      status: stopped || gone ? "released" : "pending_cleanup", cleanupStatus: stopped || gone ? "success" : "failed",
      failureReason: stopped ? savedCopyHoldReasonSql(environmentLeases.metadata) : gone ? "workspace_source_unavailable" : "sandbox_stop_pending",
      releasedAt: now, lastUsedAt: cleanupLastUsedAt(now), updatedAt: now,
      metadata: sql`(${environmentLeases.metadata} - 'remoteExecutionTermination' ${removeIntent}) || ${JSON.stringify({
        ...(gone ? { remoteExecutionTermination: receipt } : {}),
        ...(stopped ? { remoteExecutionTermination: receipt, sandboxStopAndRetainReceipt: {
          schema: "paperclip.sandbox-stop-and-retain-receipt.v1", requestId: intent.requestId,
          companyId: lease.companyId, runId: lease.heartbeatRunId, leaseId: lease.id,
          provider: lease.provider, providerLeaseId: lease.providerLeaseId,
          ...(intent.pluginId ? { pluginId: intent.pluginId, method: "environmentStopLease" }
            : { builtinProvider: lease.provider, method: "builtin.stopLease" }),
          confirmedAt: receipt.confirmedAt,
        } } : {}),
        ...legacyOrphan,
        pendingCleanupInFlight: false, pendingCleanupLeaseExpiresAtMs: 0,
      })}::jsonb`,
    }).where(stopOnlyAttempt(lease, options.attemptId)).returning();
    const settled = updated[0];
    if (stopped && settled?.executionWorkspaceId) {
      // A confirmed stop can free an ended writer. Recheck the workspace
      // from the successful update, never from a stale cleanup attempt.
      await notifyStallGateRelease(tx, settled.companyId, { workspaceId: settled.executionWorkspaceId });
    }
    const creationOperationId = settled?.metadata?.creationOperationId;
    if ((stopped || gone) && typeof creationOperationId === "string") await tx.update(sandboxCreationOperations)
      .set({ state: "resolved", updatedAt: now }).where(and(eq(sandboxCreationOperations.id, creationOperationId),
        eq(sandboxCreationOperations.companyId, lease.companyId), eq(sandboxCreationOperations.leaseId, lease.id),
        eq(sandboxCreationOperations.state, "cleanup_pending")));
    // Fork: the files can have counted as saved before this answer. Then no recovery is left that would lift the hold.
    if (stopped && settled?.leasePolicy === "retain_on_failure") {
      const { settleRestoreHoldsAfterLateStop } = await import("./workspace-restore-hold-settlement.js");
      const lifted = await settleRestoreHoldsAfterLateStop(tx as unknown as Db, { companyId: lease.companyId, runId: lease.heartbeatRunId! });
      if (lifted.includes(settled.id)) return tx.select().from(environmentLeases).where(eq(environmentLeases.id, settled.id));
    }
    return updated;
  }, { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined });
  return updated ?? null;
}

export async function settleAbsentSandbox(db: Db, lease: typeof environmentLeases.$inferSelect,
  evidence: { proof: SandboxAbsenceProof; receipt: string }) {
  const { proof } = evidence;
  if (proof.companyId !== lease.companyId || proof.runId !== lease.heartbeatRunId || proof.issueId !== lease.issueId
    || proof.leaseId !== lease.id || proof.provider !== lease.provider || proof.providerLeaseId !== lease.providerLeaseId) return false;
  const termination = remoteTerminationReceipt(lease, { providerLeaseId: proof.providerLeaseId, state: "destroyed" });
  if (!termination) return false;
  const now = new Date();
  const changed = await db.transaction(async tx => {
    await notifyRetainedNativeSessionCleanup(tx, { companyId: lease.companyId, runId: lease.heartbeatRunId! });
    await notifyInstructionCopyStopEvidence(tx, { companyId: lease.companyId, runId: lease.heartbeatRunId! });
    return tx.update(environmentLeases).set({
      status: "released", cleanupStatus: "success", failureReason: "workspace_source_unavailable", releasedAt: now, updatedAt: now,
      metadata: sql`(${environmentLeases.metadata} - 'sandboxStopAndRetain' - 'nativeWorkspaceExportResume' - 'sandboxStopAndRetainReceipt') || ${JSON.stringify({
        remoteExecutionTermination: termination, sandboxAbsence: evidence,
        pendingCleanupInFlight: false, pendingCleanupLeaseExpiresAtMs: 0,
      })}::jsonb`,
    }).where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId),
      eq(environmentLeases.heartbeatRunId, lease.heartbeatRunId!), eq(environmentLeases.providerLeaseId, proof.providerLeaseId),
      eq(environmentLeases.status, lease.status),
      sql`exists (select 1 from ${heartbeatRuns} where ${heartbeatRuns.id} = ${lease.heartbeatRunId}
        and ${heartbeatRuns.companyId} = ${lease.companyId}
        and ${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceFinalizationOwner,token}' = ${proof.ownerToken})`,
      sql`${environmentLeases.metadata} is not distinct from ${lease.metadata === null ? null : JSON.stringify(lease.metadata)}::jsonb`,
    )).returning({ id: environmentLeases.id });
  });
  if (changed.length === 1) logSavedCopyHoldEnd(lease, "sandbox_gone");
  return changed.length === 1;
}
