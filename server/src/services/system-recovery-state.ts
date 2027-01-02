import { HELD_RECOVERY_BOUND_MS } from "./held-recovery-stop-at.js";
import { GIT_STATE_RESTORED_TEXT } from "./git-state-restore.js";
import { createHash, randomUUID } from "node:crypto";
import { z } from "zod";
import { ENVIRONMENT_LEASE_POLICIES, WORKSPACE_SOURCE_VERIFICATION_REASONS, UNRECOVERED_FILES_NOTICE_PREFIX,
  type WorkspaceSourceVerificationFailure } from "@paperclipai/shared";
import { REMOTE_WORKSPACE_CAPTURE_POLICY_VERSION, refusedGitRepositoryInWords, remoteWorkspaceCaptureFailureMessage, remoteWorkspaceGitRepositoryRefusal } from "./remote-workspace-snapshot-archive.js";

export const SYSTEM_RECOVERY_POLICY_VERSION = 1;
export const SYSTEM_RECOVERY_MAX_RETRIES = 5;
export const SYSTEM_RECOVERY_WINDOW_MS = HELD_RECOVERY_BOUND_MS;
export function infrastructureRetryDelayMs(retryNumber: number, sample: number) {
  return Math.round(30_000 * 2 ** (retryNumber - 1) * (0.8 + Math.min(1, Math.max(0, sample)) * 0.4));
}
/** Assumed provider limit cooldown when the provider reports no reset time. */
export const PROVIDER_LIMIT_DEFAULT_COOLDOWN_MS = 60 * 60_000;

export const recoveryFailureCodes = [
  "historical_source_missing", "source_binding_invalid", "allocation_ownership_ambiguous",
  "agent_stop_unconfirmed", "copyback_stop_unconfirmed", "workspace_writer_active",
  "provider_unavailable", "export_interrupted", "archive_unsafe", "snapshot_verification_failed",
  "source_unavailable", "effect_unresolved",
] as const;
export type RecoveryFailureCode = typeof recoveryFailureCodes[number];
export const recoveryRetryClasses = [
  "retry_transient", "recheck_evidence", "use_alternative_strategy", "service_required", "user_action_required",
] as const;
export type RecoveryRetryClass = typeof recoveryRetryClasses[number];

export class SystemRecoveryFailure extends Error {
  constructor(readonly code: RecoveryFailureCode, readonly retryClass: RecoveryRetryClass, message = code,
    readonly sourceVerification?: WorkspaceSourceVerificationFailure) {
    super(message);
  }
}

export const workspaceSourceVerificationFailureSchema = z.object({
  reason: z.enum(WORKSPACE_SOURCE_VERIFICATION_REASONS),
  observedLeasePolicy: z.enum([...ENVIRONMENT_LEASE_POLICIES, "unrecognized"]).optional(),
});

/** Why an attempt failed, in closed labels only. Provider text never appears. */
export const recoveryFailureCauseSchema = z.object({
  label: z.string().regex(/^[a-z][a-z0-9_]{0,47}$/),
  code: z.string().regex(/^[A-Z][A-Z0-9_]{1,31}$/).nullable(),
  status: z.number().int().min(100).max(599).nullable(),
});
export type RecoveryFailureCause = z.infer<typeof recoveryFailureCauseSchema>;

/** A save's own refusal of a Git setting or a Git repository, kept word for word so the board sees
 * which repository and which setting. Only the archive's closed grammar fits:
 * a path inside the workspace and a setting's key or Git file, never a value. */
export const recoveryRefusalSchema = z.string().max(1024).refine(value =>
  (value.startsWith("remote_workspace_archive_unsupported_git_setting") || remoteWorkspaceGitRepositoryRefusal(value) !== null)
  && remoteWorkspaceCaptureFailureMessage({ message: value }) === value);

export const systemRecoverySchema = z.object({
  schema: z.literal("paperclip.system-recovery.v1"),
  policyVersion: z.literal(SYSTEM_RECOVERY_POLICY_VERSION),
  sourceRunId: z.string().uuid(),
  revision: z.number().int().nonnegative(),
  generationId: z.string().uuid(),
  intentId: z.string().uuid().nullable(),
  phase: z.enum(["verify_execution", "preserve_files", "reconcile_effects", "settle_result_or_dispatch"]),
  state: z.enum(["scheduled", "running", "awaiting_evidence", "exhausted", "complete"]),
  attemptId: z.string().uuid().nullable(),
  attempts: z.number().int().nonnegative(),
  retriesUsed: z.number().int().min(0).max(SYSTEM_RECOVERY_MAX_RETRIES),
  firstFailureAt: z.number().nullable(),
  nextAttemptAt: z.number().nullable(),
  deadlineAt: z.number().nullable(),
  providerCooldownAt: z.number().nullable().default(null),
  failure: z.object({
    code: z.enum(recoveryFailureCodes),
    retryClass: z.enum(recoveryRetryClasses),
    evidenceFingerprint: z.string(),
    /** Same UTC format as the lease receipt; older waits have only the action's write time. */
    failedAt: z.string().optional(),
    sourceVerification: workspaceSourceVerificationFailureSchema.optional(),
    cause: recoveryFailureCauseSchema.optional(),
    refusal: recoveryRefusalSchema.optional().catch(undefined),
  }).nullable(),
  preservationOperationIds: z.array(z.string().uuid()),
  // One committed remote capture and the exact stop-only request made on its reopened lease.
  savedStop: z.object({
    leaseId: z.string().uuid(), requestId: z.string().uuid(), operationId: z.string().uuid(),
    proof: z.enum(["lineage_ended", "needs_recapture", "after_stop"]),
  }).optional(),
  freshAttemptRunId: z.string().uuid().nullable(),
  /** The workspace capture policy this generation saves with. Absent on
   * generations written before the field existed; those used version 1. */
  capturePolicyVersion: z.number().int().positive().optional(),
});
export type SystemRecoveryState = z.infer<typeof systemRecoverySchema>;
type RecoveryFailure = NonNullable<SystemRecoveryState["failure"]>;

export function readSystemRecovery(evidence: Record<string, unknown> | null | undefined): SystemRecoveryState | null {
  const parsed = systemRecoverySchema.safeParse(evidence?.systemRecovery);
  return parsed.success ? parsed.data : null;
}

/** New generations require new intent or one-time policy adoption, never a sweep. */
export function createSystemRecovery(sourceRunId: string, intentId: string | null = null): SystemRecoveryState {
  return {
    schema: "paperclip.system-recovery.v1", policyVersion: SYSTEM_RECOVERY_POLICY_VERSION,
    sourceRunId, revision: 0, generationId: intentId ?? randomUUID(), intentId,
    phase: "verify_execution", state: "scheduled", attemptId: null, attempts: 0, retriesUsed: 0,
    firstFailureAt: null, nextAttemptAt: null, deadlineAt: null, providerCooldownAt: null, failure: null,
    preservationOperationIds: [], freshAttemptRunId: null,
    capturePolicyVersion: REMOTE_WORKSPACE_CAPTURE_POLICY_VERSION,
  };
}

export function reserveSystemRecoveryAttempt(state: SystemRecoveryState, now = Date.now()): SystemRecoveryState | null {
  if (state.state === "complete" || state.state === "exhausted" ||
      (state.nextAttemptAt !== null && state.nextAttemptAt > now)) return null;
  // A reclaimed physical owner first reconciles the same interrupted attempt.
  // Starting another call is not evidence that the prior call failed.
  if (state.state === "running" && state.attemptId) return { ...state, revision: state.revision + 1 };
  if ((state.deadlineAt !== null && now >= state.deadlineAt) ||
      (state.attempts > 0 && state.retriesUsed >= SYSTEM_RECOVERY_MAX_RETRIES)) return null;
  return { ...state, revision: state.revision + 1, state: "running", attemptId: randomUUID(),
    attempts: state.attempts + 1, retriesUsed: state.retriesUsed + (state.attempts > 0 ? 1 : 0), nextAttemptAt: null };
}

/** Fork: a provider outage spent this save. Its files are still in their sandbox, but nothing asks for them again by itself. */
export function spentProviderSave(state: SystemRecoveryState | null | undefined) {
  return state?.state === "exhausted" && !state.freshAttemptRunId && state.failure?.retryClass === "retry_transient"
    && (state.failure.code === "export_interrupted" || state.failure.code === "provider_unavailable");
}

/** Fork: the save a person's message starts anew. A wait the provider asked for counts into one recovery window from now, and a
 * longer one is not waited for (null). The last failure stays, so a window that ends without a try still reads as spent. */
export function renewSpentSave(spent: SystemRecoveryState, now = Date.now()): SystemRecoveryState | null {
  const wait = spent.providerCooldownAt !== null && spent.providerCooldownAt > now ? spent.providerCooldownAt : null;
  if (wait !== null && wait >= now + SYSTEM_RECOVERY_WINDOW_MS) return null;
  return { ...createSystemRecovery(spent.sourceRunId), revision: spent.revision + 1, failure: spent.failure,
    preservationOperationIds: spent.preservationOperationIds, providerCooldownAt: spent.providerCooldownAt,
    nextAttemptAt: wait, deadlineAt: wait === null ? null : now + SYSTEM_RECOVERY_WINDOW_MS };
}

/** The caller persists this timestamp. A restart must not recalculate jitter. */
export function failSystemRecovery(
  state: SystemRecoveryState, failure: SystemRecoveryFailure,
  options: { now?: number; retryAfterAt?: number; immediate?: boolean; evidenceFingerprint?: string; cause?: RecoveryFailureCause; refusal?: string } = {},
): SystemRecoveryState {
  const now = options.now ?? Date.now();
  const firstFailureAt = state.firstFailureAt ?? now;
  const deadlineAt = state.deadlineAt ?? firstFailureAt + SYSTEM_RECOVERY_WINDOW_MS;
  const retryNumber = state.retriesUsed + 1;
  const entropy = createHash("sha256").update(`${state.generationId}:${retryNumber}`).digest().readUInt32BE(0) / 0xffffffff;
  const delay = infrastructureRetryDelayMs(retryNumber, entropy);
  // Fork: a time the provider named is the time of the next try. If it names one again at that try, the growing delay is
  // the least wait, so a provider that keeps naming the next seconds does not use up the few tries at once.
  const nextAttemptAt = options.immediate ? now
    : Math.max(options.retryAfterAt !== undefined && state.providerCooldownAt === null ? now : now + delay, options.retryAfterAt ?? 0);
  const retryable = ["retry_transient", "recheck_evidence"].includes(failure.retryClass);
  const retry = retryable && retryNumber <= SYSTEM_RECOVERY_MAX_RETRIES && nextAttemptAt < deadlineAt;
  const sourceVerification = workspaceSourceVerificationFailureSchema.safeParse(failure.sourceVerification);
  const cause = recoveryFailureCauseSchema.safeParse(options.cause);
  const refusal = recoveryRefusalSchema.safeParse(options.refusal);
  return { ...state, revision: state.revision + 1, firstFailureAt, deadlineAt,
    providerCooldownAt: options.retryAfterAt ?? null,
    state: retry ? failure.retryClass === "recheck_evidence" ? "awaiting_evidence" : "scheduled" : "exhausted",
    nextAttemptAt: retry ? nextAttemptAt : null,
    failure: { code: failure.code, retryClass: failure.retryClass,
      ...(failure.code === STOP_PROOF_WAIT_CODE ? { failedAt: new Date(now).toISOString() } : {}),
      ...(sourceVerification.success ? { sourceVerification: sourceVerification.data } : {}),
      ...(cause.success ? { cause: cause.data } : {}),
      ...(refusal.success ? { refusal: refusal.data } : {}),
      evidenceFingerprint: options.evidenceFingerprint ?? createHash("sha256").update(`${state.sourceRunId}:${failure.code}`).digest("hex") },
  };
}

/**
 * A save that failed while preserving files under an older workspace capture
 * policy. The current policy may accept what the older one refused (for
 * example a workspace with a symlink out of it), so recovery retries it once
 * under the current policy (workspace-recovery-capture-policy). The new
 * generation carries the current version, so the retry is bounded per policy.
 */
export const CAPTURE_POLICY_RECOVERY_KEY = "capturePolicyRecovery";
export const CAPTURE_POLICY_RECOVERY_SCHEMA = "paperclip.capture-policy-recovery.v1";
// Capture refusals surface as export_interrupted. archive_unsafe names a restore
// refusal, which the capture policy does not change, so it is not re-armed.
export const CAPTURE_POLICY_REARM_CODES = ["export_interrupted"] as const;

export function isCapturePolicyRearmable(state: Pick<SystemRecoveryState, "state" | "phase" | "failure" | "capturePolicyVersion"> | null | undefined) {
  return state?.state === "exhausted" && state.phase === "preserve_files"
    && (CAPTURE_POLICY_REARM_CODES as readonly string[]).includes(state.failure?.code ?? "")
    && (state.capturePolicyVersion ?? 1) < REMOTE_WORKSPACE_CAPTURE_POLICY_VERSION;
}

/**
 * An exhausted save whose last failure was an unproven agent stop is not a
 * permanent refusal: once the source run has ended, a later attempt can prove
 * the stop. Recovery re-arms it a bounded number of times on a backoff
 * (workspace-recovery-stop-proof), then an export hold continues from the last
 * save with the unsaved files attached, like a refused source.
 */
export const STOP_PROOF_RECOVERY_KEY = "stopProofRecovery";
export const STOP_PROOF_RECOVERY_SCHEMA = "paperclip.stop-proof-recovery.v1";
export const STOP_PROOF_MAX_REARMS = 4;
export const STOP_PROOF_WAIT_CODE = "agent_stop_unconfirmed";
/** Coordinator phases after which no finalizer or provider work runs under the coordinator. */
export const FINISHED_COORDINATOR_PHASES = ["committed", "terminal_failure", "applied"] as const;

export function readStopProofRecovery(evidence: Record<string, unknown> | null | undefined): { rearms: number; nextRearmAt: number | null } | null {
  const marker = evidence?.[STOP_PROOF_RECOVERY_KEY] as Record<string, unknown> | undefined;
  if (!marker || marker.schema !== STOP_PROOF_RECOVERY_SCHEMA || typeof marker.rearms !== "number") return null;
  return { rearms: marker.rearms, nextRearmAt: typeof marker.nextRearmAt === "number" ? marker.nextRearmAt : null };
}

export function isExhaustedStopProofWait(state: Pick<SystemRecoveryState, "state" | "failure"> | null | undefined) {
  return state?.state === "exhausted" && state.failure?.code === STOP_PROOF_WAIT_CODE
    && state.failure.retryClass === "recheck_evidence";
}

/** Every bounded re-arm of an unproven stop is spent. */
export function stopProofRearmsSpent(evidence: Record<string, unknown> | null | undefined) {
  return (readStopProofRecovery(evidence)?.rearms ?? 0) >= STOP_PROOF_MAX_REARMS;
}

// Fork: the owner and the notice follow the same bounded stop check as the worker.
export function stopProofRearmPending(state: SystemRecoveryState, evidence: Record<string, unknown> | null | undefined) {
  return evidence != null && isExhaustedStopProofWait(state) && !stopProofRearmsSpent(evidence)
    && evidence.executionReconciliation === undefined && evidence.retainedSourceFallback === undefined;
}

/** User-facing text for a spent recovery budget. It names what happens next and
 * never asks a person to inspect a sandbox or environment. The code stays for support. */
export function exhaustedSystemRecoveryAction(state: SystemRecoveryState, evidence?: Record<string, unknown> | null): string {
  // R53: a refused Git-state Retry already restored the saved files; only a message continues.
  if (evidence?.gitStateRestored !== undefined) return GIT_STATE_RESTORED_TEXT;
  if (state.failure?.cause?.label === "saved_stop_pending")
    return "A copy of the files was saved, but the computer's stop could not be confirmed. Press Retry to check again.";
  // Another Retry cannot release a copyback owner that stopped without reporting.
  if (state.failure?.code === "copyback_stop_unconfirmed")
    return "Recovery of saved work is waiting for the previous server's file copy to stop. "
      + "Recovery resumes once Paperclip can confirm that it stopped. No provider turn is submitted.";
  // An unproven agent stop is re-proven automatically once the run is over
  // (workspace-recovery-stop-proof), while a bounded re-arm remains.
  if (stopProofRearmPending(state, evidence))
    return "Recovery of saved work is waiting to confirm that the previous run stopped. "
      + "Paperclip tries again automatically, and the agent will not repeat its work.";
  if (state.failure?.cause?.label === "sandbox_disk_full")
    return "Saving the agent's files stopped because the sandbox disk is full. Paperclip automatically reclaims safe tool "
      + "and dependency caches, and that did not free enough space. Automatic recovery does not repeat a save that fails the same way. "
      + "Retry saves the files again. The agent's result is kept, and the agent will not repeat its work.";
  if (gitStateSaveRest(state)) return `${gitStateSaveRestCauseText(state)} ${CONTINUE_FROM_SAVED_STATE_TEXT}`;
  const lostFiles = unrecoverableSavedFilesFailure(state);
  if (lostFiles)
    return `Paperclip cannot recover the unsaved files from the previous run: ${unrecoverableSavedFilesReason(lostFiles)}. `
      + "Retry continues the task in a new workspace from its recorded work, without those files. The agent will not repeat its completed actions.";
  if (isDeterministicRecoveryRefusal(state)) {
    const code = state.failure!.code;
    // Never promise a release. A retained-file hold the fallback settles
    // (workspace-recovery-fallback) replaces this text with its own outcome.
    return `Paperclip refused to recover the saved files: ${recoveryRefusalReasons[code] ?? "a safety check on the saved files did not pass"}. `
      + "Automatic recovery does not repeat this check, because the same saved state gives the same result. "
      + "Retry runs the check again. The agent's result is saved, and the agent will not repeat its work.";
  }
  const tries = state.attempts > 1 ? ` after ${state.attempts} tries` : "";
  return `Paperclip could not recover the agent's saved files${tries}. `
    + "Press Retry to try again; the agent will not repeat its work.";
}

export const UNVERIFIABLE_SOURCE_CODES = ["allocation_ownership_ambiguous", "source_binding_invalid", "source_unavailable", "historical_source_missing"] as const;
export const PERMANENT_SOURCE_RETRY_CLASSES = ["service_required", "use_alternative_strategy"] as const;
const UNRECOVERABLE_SOURCE_CODES = ["allocation_ownership_ambiguous", "source_unavailable", "historical_source_missing"] as const;

export function canAdoptNativeSourceRetention(state: SystemRecoveryState) {
  return state.state === "exhausted" && state.phase === "verify_execution" && state.attempts === 1
    && state.retriesUsed === 0 && state.failure?.code === "source_binding_invalid"
    && (!state.failure.sourceVerification || state.failure.sourceVerification.reason === "lease_policy_not_retained")
    && state.preservationOperationIds.length === 0 && !state.freshAttemptRunId;
}

export function unrecoverableSavedFilesFailure(state: SystemRecoveryState | null | undefined): RecoveryFailure | null {
  const failure = state?.failure;
  if (!state || !failure || state.state !== "exhausted" || state.freshAttemptRunId || canAdoptNativeSourceRetention(state)) return null;
  return (UNRECOVERABLE_SOURCE_CODES as readonly string[]).includes(failure.code)
    && (PERMANENT_SOURCE_RETRY_CLASSES as readonly string[]).includes(failure.retryClass) ? failure : null;
}

export function savedFilesUnrecoverable(state: SystemRecoveryState | null | undefined) {
  return unrecoverableSavedFilesFailure(state) !== null;
}

function unrecoverableSavedFilesReason(failure: RecoveryFailure) {
  return recoveryRefusalReasons[failure.code] ?? "your earlier saved files could not be checked safely";
}

export function unrecoverableSavedFilesNotice(failure: RecoveryFailure) {
  // Fork: a spent provider save. A message, not only Retry, continues without its files.
  if (failure.retryClass === "retry_transient")
    return `${UNRECOVERED_FILES_NOTICE_PREFIX} the sandbox that holds them did not hand them over. `
      + "The agent continues without them, from the last work that was saved. Its completed actions stay recorded and are not repeated.";
  return `${UNRECOVERED_FILES_NOTICE_PREFIX} ${unrecoverableSavedFilesReason(failure)}. `
    + "Retry continued this task in a new workspace from its recorded work: comments, documents, attachments and pushed commits. "
    + "Files that run did not save or push are not included. Its completed actions stay recorded and are not repeated.";
}

export const UNREADABLE_FILE_RECOVERY_CAUSE = { label: "unreadable_file", code: null, status: null } as const;

/** The finalizer already tried this save. Publish its refusal with the hold, so adoption cannot
 * grant a second automatic attempt. A person's Retry starts a fresh generation as usual. */
export function unreadableFileSaveHold(runId: string) {
  const attempt = reserveSystemRecoveryAttempt(createSystemRecovery(runId))!;
  const systemRecovery = failSystemRecovery({ ...attempt, phase: "preserve_files" },
    new SystemRecoveryFailure("export_interrupted", "user_action_required"), { cause: UNREADABLE_FILE_RECOVERY_CAUSE });
  const workspaceRecovery = {
    schema: "paperclip.workspace-recovery.v1", runId, status: "blocked", stage: "restoring_files",
    attempt: systemRecovery.attempts, attemptLimit: SYSTEM_RECOVERY_MAX_RETRIES + 1, retryable: true, requestIds: [],
    message: exhaustedSystemRecoveryAction(systemRecovery),
  };
  return { systemRecovery, workspaceRecovery };
}

/** A save refused by Git state or file permissions on every try. A person cannot repair that state inside the
 * sandbox, so a person's Retry (or the Retry their message asks for) saves once more and, refused again,
 * continues from the last saved state (R53). */
export function gitStateSaveRest(state: SystemRecoveryState | null | undefined): "git_operation_in_progress" | "git_object_missing" | "git_repository_unreadable" | "unsupported_git_setting" | "unreadable_file" | null {
  const label = state?.failure?.cause?.label;
  return state?.state === "exhausted" && state.failure?.retryClass === "user_action_required" && !state.freshAttemptRunId
    && (label === "git_operation_in_progress" || label === "git_object_missing" || label === "git_repository_unreadable" || label === "unsupported_git_setting" || label === "unreadable_file") ? label : null;
}

/** The exact cause of a repeatable save refusal, in plain words. */
export function gitStateSaveRestCauseText(state: SystemRecoveryState) {
  const cause = gitStateSaveRest(state);
  if (cause === "unreadable_file")
    return "Saving the agent's files stopped because Paperclip is not allowed to read a file or folder in the workspace.";
  if (cause === "git_operation_in_progress")
    return "Saving the agent's files stopped because a Git operation (such as a merge or rebase) was still in progress in the workspace.";
  if (cause === "git_object_missing")
    return `Saving the agent's files stopped because a Git object is missing from ${refusedGitRepositoryInWords(state.failure?.refusal)}. `
      + "Restore the missing object from a trusted copy, such as its remote, if you can.";
  if (gitStateSaveRest(state) === "git_repository_unreadable")
    return `Saving the agent's files stopped because Git cannot read ${refusedGitRepositoryInWords(state.failure?.refusal)}. `
      + "Repair it from a trusted copy, or remove it if nobody needs it.";
  return "Saving the agent's files stopped because a Git repository in the workspace has a setting or file that the save does not carry"
    + (state.failure?.refusal ? `: ${state.failure.refusal}.` : ".");
}

export const CONTINUE_FROM_SAVED_STATE_TEXT = "Automatic recovery does not repeat a save that fails the same way. "
  + "Retry, or your next message, tries the save once more. If it is refused again, the last saved files are restored "
  + "and a message continues the task there; the files that run did not save are kept aside for recovery, not applied, "
  + "and the agent will not repeat its completed actions.";

export function isDeterministicRecoveryRefusal(state: Pick<SystemRecoveryState, "state" | "failure"> | null | undefined) {
  return state?.state === "exhausted" && state.failure?.retryClass === "service_required";
}

const recoveryRefusalReasons: Partial<Record<RecoveryFailureCode, string>> = {
  allocation_ownership_ambiguous: "your earlier work in this task's sandbox could not be recovered",
  source_binding_invalid: "the saved files could not be matched safely to your earlier work",
  snapshot_verification_failed: "the saved copy of your files could not be checked reliably",
  archive_unsafe: "the saved copy contains files that cannot be opened safely",
  source_unavailable: "your earlier saved files could not be found in their recorded location",
  historical_source_missing: "the location of your earlier saved files was not recorded",
};
