import { and, eq, inArray, sql } from "drizzle-orm";
import { type EnvironmentRetryScope, isRetryableEnvironmentErrorCode, isRetryableEnvironmentHttpStatus, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES, readEnvironmentResumeErrorDiagnostic } from "@paperclipai/plugin-sdk";
import type { Db } from "@paperclipai/db";
import { environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import type { EnvironmentLease } from "@paperclipai/shared";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { nativeTurnEnded, nativeTurnState } from "./execution-blocker.js";
import { readNativeHarnessBackupStamp } from "./native-runtime/native-harness-backup-stamp.js";
import { readReplaceBeforeReuseMarker } from "./native-runtime/predecessor-retirement.js";
import { goesOnWithoutConversation } from "./saved-conversation-refused.fork.js";
import { abandonedWorkspaceFilesHeldOnLease } from "./remote-workspace-abandoned-files-hold.js";
import { WARM_CLOSE_HOLD_MS } from "./warm-close-owed.js";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { nativeHarnessBackupKeyOpens, nativeHarnessBackupProvenUnusable, verifyRecoverableNativeHarnessBackup } from "./native-runtime/native-harness-backup-storage.js";
import { findPluginWorkerUnavailableError } from "./plugin-worker-unavailable-error.js";
import { abandonedWorkspaceFilesHeldOnLeaseRowSql, ABANDONED_WORKSPACE_FILES_PARKED_KEY, ABANDONED_WORKSPACE_FILES_PARKED_REASON } from "./remote-workspace-abandoned-files-hold.js";
import { sandboxProviderFailureLabel } from "./remote-workspace-transport.js";
import { WARM_EXPIRY_RECHECK_AT_KEY, WARM_EXPIRY_RECHECK_MS } from "./warm-sandbox-expiry.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY, reusableSandboxUnprotectedSql, stoppedByRetry, STOPPED_BY_RETRY_KEY } from "./reusable-sandbox-kept-marker.js";

export {
  REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY,
  reusableSandboxKeptAfterReplacement,
  reusableSandboxNotKeptAfterReplacementSql,
} from "./reusable-sandbox-kept-marker.js";

/**
 * Total time one run spends resuming a preserved reusable sandbox, including
 * its in-run retries. A stopped Daytona sandbox resumes in seconds and an
 * archived one in under a minute, so this leaves headroom while keeping one
 * attempt from spending the provider's whole five-minute start deadline.
 */
export const REUSABLE_SANDBOX_RESUME_BUDGET_MS = 90_000;

export const REUSABLE_SANDBOX_IDLE_RESUME_BUDGET_MS = 330_000;

/** Failure reason recorded on a preserved lease retired in favor of a replacement. */
export const REUSABLE_SANDBOX_RESUME_REPLACED_REASON = "resume_failed";


export type ReusableSandboxReplacementPlan = "retire" | "keep";

/** A Retry, as the sandbox acquisition sees it. Absent for every other run. */
export interface RetrySandboxPolicy {
  /** The stopped run that this Retry continues. */
  sourceRunId: string | null;
  /** A person's Retry that starts a new conversation anyway, or that is tied to the old one only because the last run
   * failed before its first turn. The old conversation's backup never refuses it: the backup only decides whether the
   * old sandbox may be destroyed. */
  mayGiveUpConversation: boolean;
  /** It is tied to the old conversation. Then it gives it up only when that one is proven to be unusable. */
  tied: boolean;
  /** The task's saved conversation and the run that wrote it last. The new lease names both when the conversation was
   * left behind, so that a next Retry, which can be tied to it again after a failed start, does not look for it there. */
  saved: { sessionId: string; writerRunId: string } | null;
}

/** `readable`: its backup is whole, holds the last turn of the sandbox's writer, and its key record opens. `given_up`: this
 * Retry goes on without it. `key_closed`: the backup is whole, but its key record does not open. `unread`: there is no answer
 * about the backup, because the store or the database did not give one. */
export type OldConversation = "readable" | "given_up" | "key_closed" | "unread";

/**
 * What a person's Retry does about the conversation on a sandbox that has to be replaced. It is given up only when the check
 * was answered with no. `unread` is no answer: nothing is given up, the sandbox stays, and the Retry waits for the store like
 * any other start. That holds for a Retry that starts a new conversation anyway too. `onUnread` gets the failure to wait on.
 */
export async function oldConversationForRetry(input: { db: Db; lease: EnvironmentLease; companyId: string; tied: boolean;
  onUnread?: (error: unknown) => void }): Promise<OldConversation> {
  const { db, lease, companyId, tied } = input;
  try {
    const state = await reusableSandboxBackupState(db, lease, readReplaceBeforeReuseMarker(lease.metadata)?.predecessorRunId);
    if (state !== "current") return "given_up";
    const stamp = readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, lease.providerLeaseId!)!;
    return await nativeHarnessBackupKeyOpens({ db, companyId, scopeDigest: stamp.sessionScopeSha256, manifestSha256: stamp.manifestSha256 })
      ? "readable" : tied ? "key_closed" : "given_up";
  } catch (error) {
    if (error instanceof Error && error.name === "AbortError") throw error;
    if (nativeHarnessBackupProvenUnusable(error)) return "given_up";
    input.onUnread?.(error);
    return "unread";
  }
}

/** The stopped run was refused on this sandbox because the clean-up of a saved export kept failing there. */
export async function refusedForExportCleanup(db: Db, input: { companyId: string; runId: string | null; providerLeaseId: string }): Promise<boolean> {
  if (!input.runId) return false;
  const [run] = await db.select({ error: heartbeatRuns.error }).from(heartbeatRuns).innerJoin(environmentLeases, and(
    eq(environmentLeases.companyId, heartbeatRuns.companyId), eq(environmentLeases.heartbeatRunId, heartbeatRuns.id),
    eq(environmentLeases.providerLeaseId, input.providerLeaseId))).where(and(eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.status, "failed"))).limit(1);
  return Boolean(run?.error?.includes("remote_workspace_export_cleanup_pending"));
}


/**
 * A provider refused to start a sandbox because it is still changing state,
 * for example auto-stopping or archiving after an idle period. Waiting can
 * resolve it, so it is retried like a 5xx.
 */
export function sandboxStateTransitionFailure(error: unknown): boolean {
  for (let cause = error, depth = 0; cause && depth < 4; cause = (cause as { cause?: unknown }).cause, depth++) {
    const message = cause instanceof Error ? cause.message : typeof cause === "string" ? cause : "";
    if (/state change in progress|\bis still [a-z_]+ at its start deadline\b|\bis still settling cancelled work\b/i.test(message)) return true;
  }
  return false;
}

export const RESUME_RETRY_FIRST_DELAY_MS = 250;
export const RESUME_RETRY_MAX_DELAY_MS = 5_000;

/** The jittered wait before the next resume attempt, from the current base delay. */
export function jitteredResumeRetryDelayMs(baseDelayMs: number): number {
  return Math.max(1, Math.round(baseDelayMs * (0.75 + Math.random() * 0.5)));
}

export function nextResumeRetryBaseDelayMs(baseDelayMs: number): number {
  return Math.min(baseDelayMs * 2, RESUME_RETRY_MAX_DELAY_MS);
}

export function isPluginRpcDeadline(error: unknown): boolean {
  return error instanceof JsonRpcCallError && error.code === PLUGIN_RPC_ERROR_CODES.TIMEOUT;
}

/**
 * Whether a refused resume may pass when repeated. Only structured evidence
 * counts: the provider status or errno (on the error or in the validated plugin
 * envelope), the plugin RPC deadline, or a sandbox still changing state. Free
 * text counts only for a few transport phrases. The status and errno policy is
 * the SDK's, shared with lease acquisition; `scope` says whether this run
 * already reached the host.
 */
export function transientSandboxResumeFailure(error: unknown, scope: EnvironmentRetryScope = "first_acquisition"): boolean {
  const candidate = error && typeof error === "object" ? error as Record<string, unknown> : {};
  if (isRetryableEnvironmentHttpStatus(candidate.status) || isRetryableEnvironmentHttpStatus(candidate.statusCode)) return true;
  const envelope = readEnvironmentResumeErrorDiagnostic(error);
  if (isRetryableEnvironmentHttpStatus(envelope?.httpStatus) || isRetryableEnvironmentErrorCode(envelope?.errorCode, scope)) return true;
  if (isPluginRpcDeadline(error)) return true;
  if (sandboxStateTransitionFailure(error)) return true;
  if (typeof candidate.code === "string" && isRetryableEnvironmentErrorCode(candidate.code.toUpperCase(), scope)) return true;
  const message = error instanceof Error ? error.message : String(error);
  return /\b(rate limit(ed)?|connection reset|socket hang up|service unavailable)\b/i.test(message);
}

/** Whether a refused resume was a transport deadline, from its failure label or its envelope errno. */
export function resumeFailureTimedOut(error: unknown): boolean {
  const code = readEnvironmentResumeErrorDiagnostic(error)?.errorCode;
  return sandboxProviderFailureLabel(error).label === "transport_timeout" || code === "ETIMEDOUT" || code === "UND_ERR_CONNECT_TIMEOUT";
}

/**
 * Resume the exact lease, repeating transient refusals. The first attempt keeps
 * the provider's configured start deadline. When it ran out that deadline, the
 * failure is final. Otherwise `budgetMs`, counted from the first failure, bounds
 * every later wait and call.
 */
export async function retryTransientResumeCall<T>(input: {
  budgetMs: number;
  scope: EnvironmentRetryScope;
  call: (timeoutMs: number | undefined) => Promise<T>;
  sleep?: (ms: number) => Promise<void>;
}): Promise<T> {
  const sleep = input.sleep ?? (ms => new Promise<void>(resolve => setTimeout(resolve, ms)));
  let deadline: number | null = null;
  let baseDelayMs = RESUME_RETRY_FIRST_DELAY_MS;
  while (true) {
    try {
      return await input.call(deadline === null ? undefined : Math.max(1, deadline - Date.now()));
    } catch (error) {
      if (!transientSandboxResumeFailure(error, input.scope) || (deadline === null && isPluginRpcDeadline(error))) throw error;
      deadline ??= Date.now() + input.budgetMs;
      const waitMs = jitteredResumeRetryDelayMs(baseDelayMs);
      if (Date.now() + waitMs >= deadline) throw error;
      await sleep(waitMs);
      baseDelayMs = nextResumeRetryBaseDelayMs(baseDelayMs);
    }
  }
}

export async function reusableSandboxLeaseIsIdle(input: {
  db: Db;
  lease: EnvironmentLease;
  companyId: string;
  heartbeatRunId: string | null;
}): Promise<boolean> {
  const { db, lease } = input;
  if (!input.heartbeatRunId || !lease.providerLeaseId || lease.companyId !== input.companyId) return false;
  if (lease.status !== "released" && lease.status !== "retained") return false;
  if (lease.heartbeatRunId && lease.heartbeatRunId !== input.heartbeatRunId) {
    const [owner] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, lease.heartbeatRunId)));
    if (owner && ["queued", "scheduled_retry", "running"].includes(owner.status)) return false;
  }
  return true;
}

/**
 * Decide whether a preserved reusable sandbox that could not be resumed may be
 * replaced, and what happens to it.
 *
 * Replacement is safe only when nothing lives solely on that sandbox:
 * - its last run has ended (released or retained, and no live run holds it);
 * - the task workspace is clean and its saved version is a committed snapshot,
 *   so a new sandbox restores exactly the same files;
 * - a native runner session has a verified, lease-bound harness backup, or the
 *   provider proved it cannot start the sandbox, which is then kept, not retired,
 *   or a person's Retry starts a new conversation anyway. That waives only this
 *   check, and a sandbox whose backup is not proven readable is kept too.
 * Anything else (unsaved work, a live owner, a legacy workspace with no saved
 * version, an access refusal) keeps the strict preserve-and-retry behavior.
 *
 * This only reads. The caller marks the predecessor in the transaction
 * recording the replacement, so a failed creation leaves it eligible.
 */
export async function reusableSandboxReplacementPlan(input: {
  db: Db;
  lease: EnvironmentLease;
  companyId: string;
  heartbeatRunId: string | null;
  executionWorkspaceId: string | null;
  adapterType: string | null | undefined;
  cause: unknown;
  providerCannotStart?: boolean;
  /** Fork: a typed missing-box answer, never a timeout or a refusal. */
  providerConfirmedAbsent?: boolean;
  /** The predecessor whose warm owner could not be retired on this sandbox (its replace-before-reuse marker). */
  unretiredOwnerRunId?: string | null;
  /** Set for a Retry that may give up the conversation: `oldConversationForRetry`, read once for the whole acquisition. */
  oldConversation?: () => Promise<OldConversation>;
  /** Only after a failed resume. A timeout alone is not proof that the older writer's turn ended. */
  failedRetryResume?: { canStop: boolean };
}): Promise<ReusableSandboxReplacementPlan | "stop" | null> {
  const { db, lease } = input;
  if (!lease.providerLeaseId || !await reusableSandboxLeaseIsIdle(input)) return null;
  if (!input.executionWorkspaceId || lease.executionWorkspaceId !== input.executionWorkspaceId) return null;
  // A replacement cannot succeed where the resume was refused for access, and
  // an unavailable worker cannot create one either.
  if (findPluginWorkerUnavailableError(input.cause)) return null;
  const failure = sandboxProviderFailureLabel(input.cause);
  const status = failure.status ?? readEnvironmentResumeErrorDiagnostic(input.cause)?.httpStatus ?? null;
  if (failure.label === "provider_access_denied" || failure.label === "permission_denied"
    || status === 401 || status === 403) return null;

  const [workspace] = await db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.executionWorkspaceId)));
  let authority: ReturnType<typeof readRemoteWorkspaceAuthority>;
  try {
    authority = readRemoteWorkspaceAuthority(workspace?.metadata);
  } catch {
    return null;
  }
  if (!authority || authority.dirty || !authority.snapshotId) return null;
  if (authority.writerRunId !== null && authority.writerRunId !== input.heartbeatRunId) return null;
  if (authority.location && authority.location.providerLeaseId !== lease.providerLeaseId) return null;
  const [snapshot] = await db.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.companyId, input.companyId),
    eq(executionWorkspaceSnapshots.executionWorkspaceId, input.executionWorkspaceId),
    eq(executionWorkspaceSnapshots.id, authority.snapshotId),
    eq(executionWorkspaceSnapshots.status, "committed"),
  ));
  if (!snapshot) return null;

  const scope = lease.metadata?.reusableSandboxLease as { adapterType?: unknown } | undefined;
  if (input.adapterType !== "paperclip_runner" && scope?.adapterType !== "paperclip_runner") return "retire";
  // Fork: this start goes on without the saved conversation, which nothing opens. It needs the saved files only. The sandbox can
  // hold the only copy of that conversation: it is kept.
  if (!input.unretiredOwnerRunId && await goesOnWithoutConversation(db, input)) return "keep";
  const conversation = await input.oldConversation?.();
  if (conversation === "readable") return "retire";
  // No answer about the old conversation: nothing is decided here, and the sandbox stays as it is.
  if (conversation === "unread") return null;
  const backup = await reusableSandboxBackupState(db, lease, input.unretiredOwnerRunId).catch(error => {
    // Already answered above. Only a save that is still due can make this Retry wait.
    if (conversation !== "given_up" || (error instanceof Error && error.name === "AbortError")) throw error;
    return input.unretiredOwnerRunId ? "unsaved_owner" as const : "unavailable" as const;
  });
  // This is after the access, idle owner, committed workspace and storage checks. Never order a stop
  // just because the sandbox fits poorly: give the matching box its actual resume attempt first.
  if (input.failedRetryResume?.canStop && input.unretiredOwnerRunId && backup !== "current") {
    if (stoppedByRetry(lease)) return "keep";
    const turn = await nativeTurnState(db, lease.companyId, input.unretiredOwnerRunId);
    if (turn === "pending") return null;
    if (turn === "gave_up") return "stop";
  }
  if (backup === "unsaved_owner") {
    // Fork: a spent export is not a warm close still paying. The result
    // exists but this box could not return it. Never send the next turn
    // there again. Keep the disk; restore only the committed workspace.
    if (input.unretiredOwnerRunId && await spentExport(db, lease, input.unretiredOwnerRunId)) return "keep";
    // Fork: give this writer two close windows, not a new window per
    // attempt. With committed files, leave its disk intact for collection.
    const deadline = warmSaveDeadline(lease);
    const destroyed = hasRemoteTerminationReceipt(lease) &&
      (lease.metadata?.remoteExecutionTermination as { state?: unknown }).state === "destroyed";
    // A person's Retry that starts a new conversation waits for that save too. After it, the writer's turn must have
    // ended, but its result need not be committed: the files are safe, and the disk stays.
    return deadline && (input.providerConfirmedAbsent || destroyed || deadline.getTime() <= Date.now()) &&
      input.unretiredOwnerRunId && await (conversation === "given_up" ? nativeTurnEnded : committedNativeOwner)(
        db, lease.companyId, input.unretiredOwnerRunId) ? "keep" : null;
  }
  // The files are safe and the run starts a new conversation. A sandbox that may hold the only copy of the old one is
  // kept, never destroyed. A writer that could not be retired there must have ended its turn first.
  if (conversation === "given_up") return !input.unretiredOwnerRunId
    || await nativeTurnEnded(db, lease.companyId, input.unretiredOwnerRunId) ? "keep" : null;
  if (backup === "unavailable") {
    if (input.providerCannotStart === true) return !input.failedRetryResume || !input.unretiredOwnerRunId
      || await nativeTurnEnded(db, lease.companyId, input.unretiredOwnerRunId) ? "keep" : null;
    // Fork: this start leaves a sandbox where files were given up (kept-workspace-folder.fork.ts), which may give and take none any more. No
    // other one can open the conversation before, so a new one begins and needs the saved files only. The only copy can be here: it is kept.
    if (!input.unretiredOwnerRunId && readReplaceBeforeReuseMarker(lease.metadata) && await abandonedWorkspaceFilesHeldOnLease(db, lease)) return "keep";
    // The unretired owner's close is what writes its harness backup, and that close is what keeps failing, so the
    // backup can never appear and every attempt resumed this sandbox into the same failure (#22613). When that owner's
    // result is committed and no Pi checkpoint needs this box, the sandbox is KEPT (never destroyed, so its Runner state stays for
    // collection) and the run starts on a fresh one restored from the committed workspace snapshot.
    if (input.unretiredOwnerRunId && await committedNativeOwner(db, lease.companyId, input.unretiredOwnerRunId)) return "keep";
    return null;
  }

  return conversation === "key_closed" ? "keep" : "retire";
}

async function spentExport(db: Db, lease: EnvironmentLease, owner: string) {
  const marker = readReplaceBeforeReuseMarker(lease.metadata);
  // Fork: the handoff only leaves the idle box alone. A late stop receipt
  // cannot make it usable again or authorize running in its old folder.
  if (!lease.issueId || !lease.provider || !lease.providerLeaseId ||
      marker?.runId !== lease.heartbeatRunId || marker?.predecessorRunId !== owner) return false;
  const exhausted = "native_workspace_sync_out_retry_exhausted";
  const [writer] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, lease.companyId),
      eq(nativeRunFinalizations.issueId, lease.issueId), eq(nativeRunFinalizations.runId, environmentLeases.heartbeatRunId),
      eq(nativeRunFinalizations.phase, "terminal_failure"), eq(nativeRunFinalizations.failureCode, exhausted),
      sql`${nativeRunFinalizations.resultId} is not null and ${nativeRunFinalizations.leaseOwner} is null`))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.issueId, lease.issueId),
      eq(environmentLeases.provider, lease.provider), eq(environmentLeases.providerLeaseId, lease.providerLeaseId),
      eq(environmentLeases.heartbeatRunId, owner), inArray(environmentLeases.status, ["released", "retained", "expired"]))).limit(1);
  return !!writer;
}

export function warmSaveDeadline(lease: EnvironmentLease) {
  const marker = readReplaceBeforeReuseMarker(lease.metadata);
  if (!marker?.predecessorRunId || marker.runId !== lease.heartbeatRunId || typeof marker.recordedAt !== "string") return null;
  const deadline = new Date(Date.parse(marker.recordedAt) + 2 * WARM_CLOSE_HOLD_MS);
  return Number.isFinite(deadline.getTime()) ? deadline : null;
}

// Fork: a committed result is not the warm Pi thread's save. An earlier
// turn's valid stamp can survive handoff. Both replacement and destruction
// need a current publication from the writer whose retirement failed.
export async function reusableSandboxBackupState(db: Db, lease: EnvironmentLease, ownerId?: string | null) {
  const verified = lease.providerLeaseId && await verifyRecoverableNativeHarnessBackup({ db, companyId: lease.companyId,
    stamp: lease.metadata?.nativeHarnessBackup, providerLeaseId: lease.providerLeaseId });
  const saved = ownerId ? await writerTurnSaved(db, lease, ownerId) : null;
  if (saved !== null && !(verified && saved)) return "unsaved_owner";
  return verified ? "current" : "unavailable";
}

/** Whether the conversation of this writer's last turn on that sandbox was ever saved, by the records alone. The stored
 * object is not asked. Null: this writer owes none. */
export async function writerTurnSaved(db: Db, lease: EnvironmentLease, ownerId: string): Promise<boolean | null> {
  const [owner] = await db.select({ session: heartbeatRuns.nativeSessionId, runner: heartbeatRuns.runnerInstanceId,
    issueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, ownerId),
    eq(heartbeatRuns.driverKind, "pi_rpc"), sql`${heartbeatRuns.runnerProfileJson}->'sessionCheckpoint'->>'providerSessionId' is not null`));
  if (!owner) return null;
  const stamp = lease.providerLeaseId && readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, lease.providerLeaseId);
  if (!stamp || stamp.normalizedSessionId !== owner.session || stamp.runnerInstanceId !== owner.runner ||
      !owner.issueId || owner.issueId !== lease.issueId) return false;
  const [publication] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups).where(and(
    eq(nativeHarnessBackups.companyId, lease.companyId), eq(nativeHarnessBackups.issueId, owner.issueId),
    eq(nativeHarnessBackups.runId, ownerId), eq(nativeHarnessBackups.status, "current"),
    eq(nativeHarnessBackups.scopeDigest, stamp.sessionScopeSha256), eq(nativeHarnessBackups.manifestSha256, stamp.manifestSha256)));
  return Boolean(publication);
}

async function committedNativeOwner(db: Db, companyId: string, runId: string): Promise<boolean> {
  const [row] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
    eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId),
    eq(nativeRunFinalizations.phase, "committed"), sql`${nativeRunFinalizations.resultId} is not null`,
    sql`${nativeRunFinalizations.leaseOwner} is null`)).limit(1);
  return Boolean(row);
}

// Fork: a concurrent cleaner can change the predecessor's state but not its
// identity. It still owns its stop, retry clock and receipt; only add the fence.
function predecessor(lease: EnvironmentLease, companyId: string) {
  return and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, lease.id),
    sql`${environmentLeases.environmentId} is not distinct from ${lease.environmentId}`,
    sql`${environmentLeases.executionWorkspaceId} is not distinct from ${lease.executionWorkspaceId}`,
    sql`${environmentLeases.issueId} is not distinct from ${lease.issueId}`,
    sql`${environmentLeases.provider} is not distinct from ${lease.provider}`,
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId!));
}

/** A provider can start a stopped box and then fail its identity check. Arm the ordinary warm
 * expiry before dispatch, even if this start never gets as far as recording a replacement.
 * Its next look waits until this start's time is over: the warm window can be long past, and a run
 * on another task of a shared folder may be the one that starts the box.
 * Keep the disk protection; only a successful handoff retires the old lease. */
export async function retainBeforeRetrySandboxResume(db: Db, lease: EnvironmentLease) {
  if (!stoppedByRetry(lease)) return true;
  if (!lease.heartbeatRunId || !lease.providerLeaseId || !["released", "retained"].includes(lease.status)) return false;
  const [armed] = await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
    status: "retained", releasedAt: null, updatedAt: new Date(),
    metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
      [WARM_EXPIRY_RECHECK_AT_KEY]: Date.now() + REUSABLE_SANDBOX_IDLE_RESUME_BUDGET_MS + WARM_EXPIRY_RECHECK_MS })}::jsonb`,
  }).where(and(predecessor(lease, lease.companyId), eq(environmentLeases.heartbeatRunId, lease.heartbeatRunId!),
    eq(environmentLeases.status, lease.status),
    sql`${environmentLeases.metadata} = ${JSON.stringify(lease.metadata)}::jsonb`,
  )).returning({ id: environmentLeases.id }), { companyId: lease.companyId, runId: lease.heartbeatRunId });
  return !!armed;
}

async function markOnly(db: Db, lease: EnvironmentLease, companyId: string, marker: Record<string, unknown>, retiring = false) {
  // Preserve any earlier marker, especially a keep that forbids destruction.
  const [marked] = await db.update(environmentLeases).set({
    metadata: sql`${JSON.stringify(marker)}::jsonb || coalesce(${environmentLeases.metadata}, '{}'::jsonb)`,
  }).where(and(predecessor(lease, companyId),
    retiring ? sql`not coalesce(${environmentLeases.metadata} ? ${STOPPED_BY_RETRY_KEY}, false)` : undefined,
  )).returning({ id: environmentLeases.id });
  return Boolean(marked);
}

/**
 * Retire a preserved lease after its replacement lease is recorded. The old
 * sandbox is not destroyed here: a provider that cannot start it may also be
 * slow to delete it, and that must not delay this run's first turn. The
 * `pending_cleanup` row hands the destroy to the existing cleanup sweep. The
 * write is guarded, so another owner's lease receives only the marker.
 */
export async function retireReplacedReusableSandboxLease(input: {
  db: Db;
  lease: EnvironmentLease;
  companyId: string;
  heartbeatRunId: string;
  replacementLeaseId: string;
}): Promise<boolean> {
  const { db, lease } = input;
  if (!lease.providerLeaseId) return false;
  const now = new Date();
  // Fork: even a destroy can become a stop-only release. Never resume this predecessor.
  const marker = { [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: {
    runId: input.heartbeatRunId, replacementLeaseId: input.replacementLeaseId, recordedAt: now.toISOString(), disposition: "retire",
  } };
  const held = abandonedWorkspaceFilesHeldOnLeaseRowSql();
  const [claimed] = await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({
    status: sql`case when ${held} then 'retained' else 'pending_cleanup' end`,
    cleanupStatus: "failed",
    failureReason: sql`case when ${held} then ${ABANDONED_WORKSPACE_FILES_PARKED_REASON} else ${REUSABLE_SANDBOX_RESUME_REPLACED_REASON} end`,
    releasedAt: now,
    lastUsedAt: now,
    updatedAt: now,
    metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify(marker)}::jsonb
      || case when ${held} then ${JSON.stringify({ [ABANDONED_WORKSPACE_FILES_PARKED_KEY]: { parkedAt: now.toISOString() } })}::jsonb
      else '{}'::jsonb end`,
  }).where(and(
    predecessor(lease, input.companyId),
    reusableSandboxUnprotectedSql(),
    inArray(environmentLeases.status, ["released", "retained"]),
    sql`coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') != 'true'`,
    sql`NOT EXISTS (
      SELECT 1 FROM ${heartbeatRuns}
      WHERE ${heartbeatRuns.id} = ${environmentLeases.heartbeatRunId}
        AND ${heartbeatRuns.id} <> ${input.heartbeatRunId}
        AND ${heartbeatRuns.status} IN ('queued', 'scheduled_retry', 'running')
    )`,
  )).returning({ id: environmentLeases.id }), { companyId: input.companyId, runId: lease.heartbeatRunId ?? undefined });
  // A concurrent Retry may already have protected this disk. Never add a retire marker over its stop.
  return Boolean(claimed) || markOnly(db, lease, input.companyId, marker, true);
}

export async function keepReplacedReusableSandboxLease(input: {
  db: Db;
  lease: EnvironmentLease;
  companyId: string;
  heartbeatRunId: string;
  replacementLeaseId: string;
  /** Its own provider can stop it with its disk, so the warm expiry does that once. */
  canStop?: boolean;
}): Promise<boolean> {
  const { db, lease } = input;
  if (!lease.providerLeaseId) return false;
  const now = new Date();
  const marker = { [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: {
    runId: input.heartbeatRunId, replacementLeaseId: input.replacementLeaseId, recordedAt: now.toISOString(),
    ...(input.canStop ? { stopAfterWindow: true } : {}),
  } };
  // Its stop can be the next cleanup deadline.
  return writeEnvironmentCleanup(db, tx => markOnly(tx, lease, input.companyId, marker),
    { companyId: input.companyId, runId: lease.heartbeatRunId ?? undefined });
}
