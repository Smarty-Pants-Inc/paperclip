import { and, desc, eq, gt, inArray, isNotNull, isNull, sql } from "drizzle-orm";
import { type EnvironmentRetryScope, type PluginEnvironmentLeaseObservation, isRetryableEnvironmentErrorCode, isRetryableEnvironmentHttpStatus, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES, readEnvironmentResumeErrorDiagnostic } from "@paperclipai/plugin-sdk";
import type { Db } from "@paperclipai/db";
import { environmentLeases, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { isUuidLike, readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import type { EnvironmentLease } from "@paperclipai/shared";
import { SUPERSEDED_REUSABLE_SANDBOX_KEY } from "./environment-lease-handoff.js";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { readNativeHarnessBackupStamp, type NativeHarnessBackupStamp } from "./native-runtime/native-harness-backup-stamp.js";
import { nativeTurnEnded, nativeTurnState } from "./execution-blocker.js";
import { readReplaceBeforeReuseMarker } from "./native-runtime/predecessor-retirement.js";
import { goesOnWithoutConversation } from "./saved-conversation-refused.fork.js";
import { abandonedWorkspaceFilesHeldOnLease } from "./remote-workspace-abandoned-files-hold.js";
import { readWarmCloseOwed, WARM_CLOSE_HOLD_MS } from "./warm-close-owed.js";
import { hasRemoteTerminationReceipt } from "./remote-execution-termination.js";
import { setTimeout as delay } from "node:timers/promises";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { isDamagedSave } from "./native-runtime/native-harness-object.js";
import { nativeHarnessBackupKeyOpens, nativeHarnessBackupProvenUnusable, verifyRecoverableNativeHarnessBackup, durableNativeHarnessStorage, verifyDurableNativeHarnessBackup, isCurrentWarmTurnBackup } from "./native-runtime/native-harness-backup-storage.js";
import { saveIsReadByStart } from "./native-runtime/unread-saved-conversation.fork.js";
import { hasConfirmedSandboxStopAndRetain } from "./sandbox-stop-and-retain.js";
import { findPluginWorkerUnavailableError } from "./plugin-worker-unavailable-error.js";
import { abandonedWorkspaceFilesHeldOnLeaseRowSql, ABANDONED_WORKSPACE_FILES_PARKED_KEY, ABANDONED_WORKSPACE_FILES_PARKED_REASON } from "./remote-workspace-abandoned-files-hold.js";
import { SANDBOX_PUT_AWAY_KEY, SANDBOX_STOP_AND_RETAIN_KEY } from "./sandbox-stop-and-retain.js";
import { noteRunWaitsForComputer } from "./run-startup-stage.js";
import { sandboxProviderFailureLabel } from "./remote-workspace-transport.js";
import { ReusableSandboxResumeError } from "./reusable-sandbox-resume-error.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY, reusableSandboxFreeForSql, reusableSandboxRetiredSql, reusableSandboxTriedBySql, reusableSandboxUnprotectedSql, stoppedByRetry, STOPPED_BY_RETRY_KEY } from "./reusable-sandbox-kept-marker.js";
import { WARM_EXPIRY_RECHECK_AT_KEY, WARM_EXPIRY_RECHECK_MS } from "./warm-sandbox-expiry.js";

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

// A failed download never retires a live owner. After its stop, distinguish a spent workspace export (fresh session)
// from a failed second save of an already published turn (same session, no later work).
export async function stoppedAfterRefusedWarmSave(db: Db, lease: EnvironmentLease): Promise<"spent" | "saved" | null> {
  const { companyId, heartbeatRunId: runId, issueId, providerLeaseId } = lease;
  if (!runId || !issueId || !providerLeaseId || !hasConfirmedSandboxStopAndRetain(lease)) return null;
  if ((readWarmCloseOwed(lease)?.failedCloses ?? 0) > 0 && await spentExport(db, lease, runId)) return "spent";
  const stamp = readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, providerLeaseId);
  if (!stamp || stamp.sourceProviderLeaseId !== providerLeaseId) return null;
  const [event] = await db.select({ agentId: heartbeatRunEvents.agentId, payload: heartbeatRunEvents.payload })
    .from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
      eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed"), sql`${heartbeatRunEvents.sourceEventId} is null`,
      sql`${heartbeatRunEvents.payload}->>'providerLeaseId' = ${providerLeaseId} and ${heartbeatRunEvents.payload} ? 'refusedProviderState'`))
    .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  const saved = event?.payload?.refusedProviderState as { backupId?: string; controllerBootId?: string; controllerGeneration?: number } | undefined;
  if (!event?.agentId || !saved?.backupId || !isUuidLike(saved.backupId) || typeof saved.controllerBootId !== "string"
    || typeof saved.controllerGeneration !== "number") return null;
  return await isCurrentWarmTurnBackup(db, { companyId, issueId, agentId: event.agentId, runId, backupId: saved.backupId,
    controllerBootId: saved.controllerBootId, controllerGeneration: saved.controllerGeneration, scopeDigest: stamp.sessionScopeSha256,
    manifestSha256: stamp.manifestSha256, completedAt: new Date(stamp.completedAt), normalizedSessionId: stamp.normalizedSessionId,
    runnerInstanceId: stamp.runnerInstanceId }) ? "saved" : null;
}

/** A Retry, as the sandbox acquisition sees it. Absent for every other run. */
export interface RetrySandboxPolicy {
  /** The stopped run that this Retry continues. */
  sourceRunId: string | null;
  /** A person's Retry that starts a new conversation anyway, or that is tied to the old one only because the last run
   * failed before its first turn. The old conversation's backup never refuses it: the backup only decides whether the
   * old sandbox may be destroyed. */
  mayGiveUpConversation: boolean;
  /** Fork: a person pressed it. The server's own next try of that Retry counts too, and so does a further press that joins it. */
  fromPerson: boolean;
  /** It is tied to the old conversation. Then it gives it up only when that one is proven to be unusable. */
  tied: boolean;
  /** How often this Retry already waited for the earlier turn in its sandbox (`previous-turn-wait.fork.ts`). */
  previousTurnWaits?: number;
  /** How long ago the first of these waits began. Two starts at once are only ruled out by a proof, or by about an hour. */
  previousTurnWaitMs?: number;
  /** The task's saved conversation and the run that wrote it last. The new lease names both when the conversation was
   * left behind, so that a next Retry, which can be tied to it again after a failed start, does not look for it there. */
  saved: { sessionId: string; writerRunId: string } | null;
}

/** `readable`: its backup is whole, holds the last turn of the sandbox's writer, and its key record opens. `given_up`: this
 * Retry goes on without it. `key_closed`: the backup is whole, but its key record does not open. `unread`: there is no answer
 * about the backup, because the store or the database did not give one. `left_open`: this sandbox decides nothing about it
 * (`oldConversationOfTask`). The start goes on elsewhere, reads the save itself, and waits for it if need be. */
export type OldConversation = "readable" | "given_up" | "key_closed" | "unread" | "left_open";

/**
 * What a person's Retry does about the conversation on a sandbox that has to be replaced. It is given up only when the check
 * was answered with no. `unread` is no answer: nothing is given up, the sandbox stays, and the Retry waits for the store like
 * any other start. That holds for a Retry that starts a new conversation anyway too. `onUnread` gets the failure to wait on.
 */
export async function oldConversationForRetry(input: { db: Db; lease: EnvironmentLease; companyId: string; tied: boolean;
  onUnread?: (error: unknown) => void; /** Fork: the start reads a save itself that the store does not give out now. */ startReads?: true }): Promise<OldConversation> {
  const { db, lease, companyId, tied } = input;
  try {
    const state = await reusableSandboxBackupState(db, lease, readReplaceBeforeReuseMarker(lease.metadata)?.predecessorRunId);
    if (state === "unread" && input.startReads) return "left_open";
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

/**
 * Fork: the same for the sandbox that this Retry would go on in. Two answers there are no "no". The store does not give the save out at the
 * moment. Or the sandbox was used last by another task that shares the folder: its unsaved turn says nothing about this task's conversation.
 */
export async function oldConversationOfTask(input: Omit<Parameters<typeof oldConversationForRetry>[0], "startReads"> & { issueId: string | null }): Promise<OldConversation> {
  const answer = await oldConversationForRetry({ ...input, startReads: true });
  return answer === "given_up" && input.tied && input.lease.issueId !== input.issueId ? "left_open" : answer;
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
  // In-run retries and the next run's provider wait must recognize the same transitions.
  return sandboxProviderFailureLabel(error).label === "sandbox_state_transition";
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
  failedRetryResume?: { canStop: boolean; /** Nobody has confirmed the stop for about an hour. */ waitIsOver: boolean };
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
  // Fork: the start reads the save itself, and waits for it. Until then this sandbox can hold the only copy.
  if (backup === "unread") return "keep";
  // This is after the access, idle owner, committed workspace and storage checks. Never order a stop
  // just because the sandbox fits poorly: give the matching box its actual resume attempt first.
  if (input.failedRetryResume?.canStop && input.unretiredOwnerRunId && backup !== "current") {
    if (input.failedRetryResume.waitIsOver || hasRemoteTerminationReceipt(lease)) return "keep";
    const turn = await nativeTurnState(db, lease.companyId, input.unretiredOwnerRunId);
    if (turn !== "ended") return "stop"; // When it is sent is the caller's: a turn with an open end gets its 90 seconds first.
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

/**
 * Fork: the run whose answered turn this sandbox never gave out: every try to fetch its result was refused, and its files in there
 * were given up. Asked again in there, the same would happen once more. Null when a later turn came out of it.
 */
export async function answerNeverGivenOut(db: Db, lease: EnvironmentLease): Promise<string | null> {
  if (!lease.issueId || !lease.provider || !lease.providerLeaseId || !lease.executionWorkspaceId) return null;
  const [last] = await db.select({ runId: nativeRunFinalizations.runId, phase: nativeRunFinalizations.phase, code: nativeRunFinalizations.failureCode,
    owner: nativeRunFinalizations.leaseOwner, givenUp: sql<boolean>`exists (select 1 from ${executionWorkspaces} workspace where workspace.id = ${lease.executionWorkspaceId}
      and workspace.metadata->'remoteWorkspaceAbandonedEpochs' @> jsonb_build_array(jsonb_build_object('runId', ${nativeRunFinalizations.runId}::text,
        'location', jsonb_build_object('providerLeaseId', ${lease.providerLeaseId}::text))))` })
    .from(environmentLeases).innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, environmentLeases.companyId),
      eq(nativeRunFinalizations.runId, environmentLeases.heartbeatRunId)))
    .where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.issueId, lease.issueId), eq(environmentLeases.provider, lease.provider),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId), isNotNull(nativeRunFinalizations.resultId)))
    .orderBy(desc(environmentLeases.createdAt), desc(environmentLeases.id)).limit(1);
  return last?.phase === "terminal_failure" && last.code === EXPORT_EXHAUSTED && last.owner === null && last.givenUp ? last.runId : null;
}

const EXPORT_EXHAUSTED = "native_workspace_sync_out_retry_exhausted";

async function spentExport(db: Db, lease: EnvironmentLease, owner: string) {
  const marker = readReplaceBeforeReuseMarker(lease.metadata);
  // Fork: a failed opening marks its predecessor. If idle close saw the stop first, the stopped writer still owns the lease itself.
  const stoppedWriter = owner === lease.heartbeatRunId && hasConfirmedSandboxStopAndRetain(lease);
  if (!lease.issueId || !lease.provider || !lease.providerLeaseId ||
      // Fork: without the mark of a start that met the old session there, only for the run that answerNeverGivenOut names.
      (!stoppedWriter && marker !== null && (marker.runId !== lease.heartbeatRunId || marker.predecessorRunId !== owner))) return false;
  const exhausted = "native_workspace_sync_out_retry_exhausted";
  const [writer] = await db.select({ id: environmentLeases.id }).from(environmentLeases)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, lease.companyId),
      eq(nativeRunFinalizations.issueId, lease.issueId), eq(nativeRunFinalizations.runId, environmentLeases.heartbeatRunId),
      eq(nativeRunFinalizations.phase, "terminal_failure"), eq(nativeRunFinalizations.failureCode, EXPORT_EXHAUSTED),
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
    stamp: lease.metadata?.nativeHarnessBackup, providerLeaseId: lease.providerLeaseId })
    // Fork: a damaged save is none. Any other failed look says nothing against it.
    .catch((error: unknown) => { if (isDamagedSave(error)) return false; if (!ownerId && saveIsReadByStart(error)) return "unread" as const; throw error; });
  if (verified === "unread") return verified;
  const saved = ownerId ? await writerTurnSaved(db, lease, ownerId) : null;
  if (saved !== null && !(verified && saved)) return "unsaved_owner";
  return verified ? "current" : "unavailable";
}

/**
 * Fork: whether a sandbox no longer exists. A wake that answers "expired" does not say so: a provider also gives that answer for
 * a sandbox that is there and only fails a check, with its newest turn and files in it. Only the provider's own look at this very
 * sandbox counts, and only "destroyed". Another answer, an error or none means that nobody knows.
 */
export async function sandboxSeenDestroyed(lease: { providerLeaseId: string | null },
  look: () => PluginEnvironmentLeaseObservation | undefined | Promise<PluginEnvironmentLeaseObservation | undefined>): Promise<boolean> {
  if (!lease.providerLeaseId) return false;
  const seen = await Promise.resolve().then(look).catch(() => undefined);
  return seen?.providerLeaseId === lease.providerLeaseId && seen.state === "destroyed";
}

/**
 * Fork: whether the store has a save of this task's conversation, also one of an earlier turn: then it goes on from there (last-saved-turn.fork.ts).
 * It is asked for the task that starts. The last lease of its sandbox can be that of another task in the same folder. Whether that save
 * opens is not decided here: the start reads it itself, and one failed look is not enough (unread-saved-conversation.fork.ts).
 */
export async function anySave(db: Db, task: { companyId: string; issueId: string | null }): Promise<boolean> {
  if (!task.issueId || !durableNativeHarnessStorage()) return false;
  const [save] = await db.select({ id: nativeHarnessBackups.id }).from(nativeHarnessBackups)
    .where(and(eq(nativeHarnessBackups.companyId, task.companyId), eq(nativeHarnessBackups.issueId, task.issueId), eq(nativeHarnessBackups.status, "current"))).limit(1);
  return save !== undefined;
}

/**
 * Fork: whether the last turn of each of these conversations can be opened without the sandbox that made these saves. It is asked
 * for that very save, or for a later one of the same conversation, which went on elsewhere. A good save of another conversation
 * of the task says nothing about it.
 */
export async function lastTurnsOpen(db: Db, lease: Pick<EnvironmentLease, "companyId" | "providerLeaseId">, turns: { stamp: NativeHarnessBackupStamp; lastTurn: Date }[]): Promise<boolean> {
  const notDamaged = (error: unknown) => { if (isDamagedSave(error)) return false; throw error; };
  const storage = durableNativeHarnessStorage();
  for (const { stamp, lastTurn } of turns) {
    if (await verifyRecoverableNativeHarnessBackup({ db, companyId: lease.companyId, stamp, providerLeaseId: lease.providerLeaseId! }).catch(notDamaged)) continue;
    const [newer] = storage ? await db.select({ manifestSha256: nativeHarnessBackups.manifestSha256 }).from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, lease.companyId),
      eq(nativeHarnessBackups.scopeDigest, stamp.sessionScopeSha256), eq(nativeHarnessBackups.status, "current"), gt(nativeHarnessBackups.createdAt, lastTurn))) : [];
    if (!newer || newer.manifestSha256 === stamp.manifestSha256 || !await verifyDurableNativeHarnessBackup({ db, storage: storage!, companyId: lease.companyId,
      scopeDigest: stamp.sessionScopeSha256, manifestSha256: newer.manifestSha256 }).catch(notDamaged)) return false;
  }
  return true;
}

/** Fork: how long a sandbox is asked for what only it holds of a conversation while its provider does not say that it is gone, and how often. */
export const onlyCopyWait = { ms: 10 * 60_000, everyMs: 60_000 };
const WAITS_FOR_ONLY_COPY = "waitsForOnlyCopy";

/**
 * Fork: the start itself waits, as a run does whose sandbox stops answering in the middle of its turn: failed starts, one a minute,
 * would hold back every automatic run of the company. The time counts from the first try of the first start that found the sandbox so,
 * and a server that starts again goes on with it; after a Stop the next message has all of it again. The answer is the sandbox when
 * it is back, "destroyed", or "over": the time is, or the need for it. A wait that ends in any other way, as with a Stop, leaves a
 * sandbox that nobody goes on with, and one of the wakes can have started it.
 */
export async function waitForOnlyCopy<Back extends object>(db: Db, input: Parameters<typeof askForOnlyCopy<Back>>[1]): Promise<Back | "destroyed" | "over"> {
  try { return await askForOnlyCopy(db, input); }
  catch (error) {
    await oweStopAfterWake(db, input.lease);
    throw error;
  } finally { noteRunWaitsForComputer(input.runId, false); }
}

/**
 * The receipt of an earlier stop says nothing about a sandbox that was woken since. Without it the lease is like that of any other
 * sandbox that nobody uses: the ordinary idle expiry stops it, keeps its disk and writes a new receipt, and a message before that
 * finds the sandbox as before. Nothing is written over a lease that a cleanup, a replacement or another run has taken.
 */
async function oweStopAfterWake(db: Db, lease: EnvironmentLease): Promise<void> {
  await writeEnvironmentCleanup(db, tx => tx.update(environmentLeases).set({ status: "retained", updatedAt: new Date(),
    metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination' - 'sandboxStopAndRetainReceipt'` })
    .where(and(predecessor(lease, lease.companyId), eq(environmentLeases.status, "released"),
      sql`${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}' = 'stopped'`,
      sql`not (${environmentLeases.metadata} ?| array['reusableLeaseSuccessor', ${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}])`))
    .returning({ id: environmentLeases.id }), { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined, leaseId: lease.id });
}

async function askForOnlyCopy<Back extends object>(db: Db, input: { lease: EnvironmentLease; runId: string; askedSince: number; isStillNeeded?: () => Promise<boolean>;
  ask: () => Promise<Back | null>; isDestroyed: () => Promise<boolean> }): Promise<Back | "destroyed" | "over"> {
  const { lease, runId } = input, mark = lease.metadata?.[WAITS_FOR_ONLY_COPY] as { runId?: unknown; since?: unknown; by?: unknown } | undefined;
  const [before] = typeof mark?.by === "string" ? await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, lease.companyId), eq(heartbeatRuns.id, mark.by))) : [];
  let since = mark && mark.runId === lease.heartbeatRunId && before?.status !== "cancelled" ? Date.parse(String(mark.since)) : Number.NaN;
  if (!Number.isFinite(since)) since = input.askedSince;
  if (mark?.by !== runId || Date.parse(String(mark.since)) !== since) {
    await db.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ [WAITS_FOR_ONLY_COPY]:
      { runId: lease.heartbeatRunId, since: new Date(since).toISOString(), by: runId } })}::jsonb` }).where(and(eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.id, lease.id)));
  }
  const waits = async () => (await db.select({ agentId: heartbeatRuns.agentId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, lease.companyId),
    eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "running"))))[0];
  const tell = async (state: "not_responding" | "back") => {
    const run = await waits();
    noteRunWaitsForComputer(runId, state === "not_responding");
    if (run) await appendHeartbeatRunEvent(db, { companyId: lease.companyId, agentId: run.agentId, runId, eventType: "native.runner_connection", stream: "system",
      level: state === "back" ? "info" : "warn", message: state === "back" ? "The agent’s computer is back. Your agent is continuing where it left off."
        : `The agent’s computer isn’t responding. Waiting up to ${onlyCopyWait.ms / 60_000} minutes for it to come back, then your agent continues on a new one.`,
      payload: state === "back" ? { state } : { state, waitMinutes: onlyCopyWait.ms / 60_000, thenElsewhere: true } });
  };
  const end = since + onlyCopyWait.ms;
  if (Date.now() < end) await tell("not_responding");
  while (Date.now() < end) {
    for (const next = Math.min(end, Date.now() + onlyCopyWait.everyMs); Date.now() < next;) {
      await delay(Math.min(5_000, next - Date.now()));
      if (!await waits()) throw new Error("The run was stopped while it waited for its sandbox.");
    }
    if (await input.isDestroyed()) return "destroyed";
    if (input.isStillNeeded && !await input.isStillNeeded()) return "over";
    const back = await input.ask().catch(() => null);
    if (back) {
      await tell("back");
      return back;
    }
  }
  return "over";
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
 * Fork: the sandbox an earlier run of the task gave up before its new one was refused. It is marked, so nobody wakes it, and
 * no lease came after it. The next new sandbox is its replacement and goes on from its save.
 */
export async function sandboxAwaitingReplacement(db: Db, scope: { companyId: string; environmentId: string; agentId: string;
  executionWorkspaceId: string | null; issueId: string | null }): Promise<{ id: string } | null> {
  const [last] = await db.select({ id: environmentLeases.id, awaiting: sql<boolean>`${reusableSandboxRetiredSql()}
      and ${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}->>'replacementLeaseId' is null` })
    .from(environmentLeases).where(and(eq(environmentLeases.companyId, scope.companyId), eq(environmentLeases.environmentId, scope.environmentId),
      eq(environmentLeases.leasePolicy, "reuse_by_environment"), sql`${environmentLeases.metadata}->>'agentId' = ${scope.agentId}`,
      scope.executionWorkspaceId ? eq(environmentLeases.executionWorkspaceId, scope.executionWorkspaceId)
        : and(isNull(environmentLeases.executionWorkspaceId), eq(environmentLeases.issueId, scope.issueId!)),
      isNotNull(environmentLeases.providerLeaseId)))
    .orderBy(desc(environmentLeases.createdAt), desc(environmentLeases.id)).limit(1);
  return last?.awaiting ? { id: last.id } : null;
}

/**
 * Fork: that sandbox holds the only copy of a turn, so this run tries it once more before the task goes on without it. The mark
 * stays and names the run: the cleanup leaves the sandbox alone while that run works, and owes it a stop as before when the run
 * ends without it. The mark goes with the write that hands the sandbox over to the run. Never while a cleanup works on it (the
 * claim of a server that is gone counts until its time is over), nor one that is destroyed, has a replacement, or whose save was
 * opened in another sandbox: the conversation has gone on there.
 */
export async function tryRetiredSandboxOnceMore(db: Db, lease: EnvironmentLease, runId: string): Promise<EnvironmentLease | null> {
  // The handoff comes after the wake. Claim the wake itself here. Another run's claim holds only while that run is there and has
  // not ended: one whose record is gone could never give it up, and nobody would get the sandbox again.
  const free = sql`(not exists (
    select 1 from ${heartbeatRuns} where ${heartbeatRuns.companyId} = ${lease.companyId}
      and ${heartbeatRuns.id} = (${reusableSandboxTriedBySql()})::uuid and ${heartbeatRuns.id} <> ${runId}
      and ${heartbeatRuns.status} not in ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted')))`;
  const [back] = await writeEnvironmentCleanup(db, async tx => {
    // A second start waits here, and then asks with the first one's claim in sight. An update that waits for the row doesn't look
    // for the first one's run again, so both would get the sandbox.
    await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(eq(environmentLeases.id, lease.id)).for("no key update");
    return tx.update(environmentLeases).set({
      status: "retained", cleanupStatus: "success", failureReason: null, releasedAt: null, lastUsedAt: new Date(), updatedAt: new Date(),
      metadata: sql`(jsonb_set(${environmentLeases.metadata}, array[${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}, 'triedBy']::text[], to_jsonb(${runId}::text))
        - ${SANDBOX_STOP_AND_RETAIN_KEY}::text - ${SANDBOX_PUT_AWAY_KEY}::text - 'sandboxStopAndRetainReceipt' - 'remoteExecutionTermination' - 'pendingCleanupAttemptId'
        - 'pendingCleanupInFlight' - 'pendingCleanupLeaseExpiresAtMs' - 'pendingCleanupRetryAfterMs' - 'pendingCleanupRetryAttempts'
        - 'pendingCleanupRetryCapWarned')`,
    }).where(and(predecessor(lease, lease.companyId), inArray(environmentLeases.status, ["pending_cleanup", "released", "retained"]),
      reusableSandboxRetiredSql(), sql`${environmentLeases.metadata}->${REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY}->>'replacementLeaseId' is null`,
      free,
      sql`(coalesce(${environmentLeases.metadata}->>'pendingCleanupInFlight', 'false') <> 'true'
        or case when jsonb_typeof(${environmentLeases.metadata}->'pendingCleanupLeaseExpiresAtMs') = 'number'
          then (${environmentLeases.metadata}->>'pendingCleanupLeaseExpiresAtMs')::numeric <= extract(epoch from clock_timestamp()) * 1000 else false end)`,
      sql`coalesce(${environmentLeases.metadata}#>>'{remoteExecutionTermination,state}', '') <> 'destroyed'`,
      sql`not (${environmentLeases.metadata} ?| array['nativeWorkspaceExportResume', 'workspaceRestoreRecovery', 'workspaceRecoveryCleanup', ${SUPERSEDED_REUSABLE_SANDBOX_KEY}::text])`,
      sql`not ${abandonedWorkspaceFilesHeldOnLeaseRowSql()}`)).returning();
  }, { companyId: lease.companyId, runId: lease.heartbeatRunId ?? undefined, leaseId: lease.id });
  if (back) return { ...lease, status: "retained", cleanupStatus: "success", failureReason: null, releasedAt: null, metadata: back.metadata };
  // Another start can already have completed its handoff. Wait through the normal resume retry, never create a second box.
  const [taken] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(predecessor(lease, lease.companyId),
    sql`(not ${free} or ${environmentLeases.metadata} ? 'reusableLeaseSuccessor')`));
  if (taken) throw new ReusableSandboxResumeError({ provider: lease.provider!, providerLeaseId: lease.providerLeaseId! });
  return null;
}

/** Fork: name the new lease on a predecessor that was marked before anybody asked for one. Only an absent name is filled in. */
export async function nameReusableSandboxReplacement(input: { db: Db; lease: EnvironmentLease; companyId: string;
  replacementLeaseId: string }): Promise<boolean> {
  const key = REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY, marker = sql`${environmentLeases.metadata}->${key}`;
  const [named] = await input.db.update(environmentLeases).set({
    metadata: sql`case when ${marker}->>'disposition' = 'retire' and ${marker}->>'replacementLeaseId' is null
      then jsonb_set(${environmentLeases.metadata}, array[${key}, 'replacementLeaseId']::text[], to_jsonb(${input.replacementLeaseId}::text))
      else ${environmentLeases.metadata} end`,
  }).where(and(predecessor(input.lease, input.companyId), sql`${environmentLeases.metadata} ? ${key}`)).returning({ id: environmentLeases.id });
  return Boolean(named);
}

/**
 * Retire a preserved lease after its replacement lease is recorded. The old
 * sandbox is not destroyed here: a provider that cannot start it may also be
 * slow to delete it, and that must not delay this run's first turn. The
 * `pending_cleanup` row hands the destroy to the existing cleanup sweep. The
 * write is guarded, so another owner's lease receives only the marker.
 * Fork: a wake that ran the sandbox owes its stop also when no replacement
 * comes, so that caller retires it first, without a replacement's name.
 */
export async function retireReplacedReusableSandboxLease(input: {
  db: Db;
  lease: EnvironmentLease;
  companyId: string;
  heartbeatRunId: string;
  replacementLeaseId?: string;
  /** It was asked to destroy the sandbox, and its provider gave no receipt. The cleanup asks again. */
  destroyUnconfirmed?: boolean;
  /** No save of its conversation opens, whatever its lease says of one: the cleanup only ever stops it (replacedSandboxUnsaved). */
  onlyCopy?: boolean;
}): Promise<boolean> {
  const { db, lease } = input;
  if (!lease.providerLeaseId) return false;
  const now = new Date();
  // Fork: even a destroy can become a stop-only release. Never resume this predecessor.
  const marker = { [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: {
    runId: input.heartbeatRunId, replacementLeaseId: input.replacementLeaseId, recordedAt: now.toISOString(), disposition: "retire",
    ...(input.onlyCopy ? { onlyCopy: true } : {}),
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
    reusableSandboxFreeForSql(input.heartbeatRunId), sql`not coalesce(${environmentLeases.metadata} ? ${STOPPED_BY_RETRY_KEY}, false)`,
    inArray(environmentLeases.status, input.destroyUnconfirmed ? ["expired", "pending_cleanup"] : ["released", "retained"]),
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
