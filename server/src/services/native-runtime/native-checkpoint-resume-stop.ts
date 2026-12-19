import { readProviderFailure } from "@paperclipai/shared";

/**
 * Ours (smarty-dev#22286, T11c). An exact resume refused because the saved checkpoint is proven
 * stale or missing: the failover backup is behind the controller cursor, or the Pi driver found its
 * native checkpoint older than (or absent beside) the history store's sealed end. A backup this
 * sandbox may not restore (`backup_without_reusable_lease`) is a refused authorization, not such a
 * proof, and keeps its own handling. The conversation still exists, so a fresh
 * provider session would replace it without a person deciding that. The run stops for a person:
 * no same-run replacement, no automatic successor, and no change to the saved session, so a
 * later resume of the repaired checkpoint continues the same conversation.
 *
 * The run's code: a stale failover backup keeps `native_event_replay_conflict` (an integrity
 * conflict that already asks for board reconciliation); the Pi driver's refusal gets this one.
 */
export const NATIVE_CHECKPOINT_RESUME_REFUSED = "native_checkpoint_resume_refused";

/** What the person sees on the stopped task. */
export const NATIVE_CHECKPOINT_RESUME_REFUSED_ACTION =
  "Paperclip stopped instead of starting a new conversation: the saved conversation could not be resumed exactly, because its checkpoint is older than (or missing beside) what was already saved. Nothing was re-sent and the conversation was not replaced. Repair the saved checkpoint before you retry: a Retry that cannot resume it may start a new conversation.";

export type NativeCheckpointResumeRefusalReason =
  | "stale_backup" | "pi_history_checkpoint_stale" | "pi_history_checkpoint_missing" | "pi_crash_resume_refused"
  // the Pi driver could not restore the conversation's history onto this box (a refused, unanswered
  // or unusable restore). Held like the others, never replaced; not terminal on the Pi side, so a Retry reruns the resume.
  | "pi_history_resume_refused";

/** The refusal keeps its original message, so its existing readers still find its words. */
export class NativeCheckpointResumeRefusedError extends Error {
  readonly code = NATIVE_CHECKPOINT_RESUME_REFUSED;
  /** Set when the hold belongs to the conversation, not only to this run's lease (see NATIVE_CONVERSATION_HOLD_CAUSE). */
  readonly conversationHold?: typeof NATIVE_CONVERSATION_HOLD_CAUSE;
  constructor(readonly reason: NativeCheckpointResumeRefusalReason, message: string,
    options?: ErrorOptions & { conversationHold?: typeof NATIVE_CONVERSATION_HOLD_CAUSE }) {
    super(message, options);
    this.name = "NativeCheckpointResumeRefusedError";
    if (options?.conversationHold) this.conversationHold = options.conversationHold;
  }
}

/**
 * A held Pi conversation whose box was replaced after its previous run could not be retired. Only that run's lease
 * names the cause: the next lease on the same box (reuse_by_environment) says "resumed". The hold therefore stays with
 * the conversation, on its run records, until a run of it succeeds or the conversation is reset (a new session).
 */
export const NATIVE_CONVERSATION_HOLD_CAUSE = "native_predecessor_retirement_unproven";

/** Where the run's settlement keeps the typed refusal, so later decisions never rebuild it from the error's words. */
export const NATIVE_CHECKPOINT_RESUME_REFUSAL_KEY = "nativeCheckpointResumeRefusal";

export type PersistedNativeCheckpointResumeRefusal = {
  reason: NativeCheckpointResumeRefusalReason; conversationHold?: typeof NATIVE_CONVERSATION_HOLD_CAUSE;
};

/** The settlement's record of a typed refusal. */
export function persistedNativeCheckpointResumeRefusal(refusal: NativeCheckpointResumeRefusedError): PersistedNativeCheckpointResumeRefusal {
  return { reason: refusal.reason, ...(refusal.conversationHold ? { conversationHold: refusal.conversationHold } : {}) };
}

/** The typed refusal a run's settlement kept, or null. */
export function readPersistedNativeCheckpointResumeRefusal(resultJson: unknown): PersistedNativeCheckpointResumeRefusal | null {
  const value = resultJson && typeof resultJson === "object" ? (resultJson as Record<string, unknown>)[NATIVE_CHECKPOINT_RESUME_REFUSAL_KEY] : null;
  if (!value || typeof value !== "object") return null;
  const { reason, conversationHold } = value as Record<string, unknown>;
  if (typeof reason !== "string" || !REFUSAL_REASONS.has(reason as NativeCheckpointResumeRefusalReason)) return null;
  return { reason: reason as NativeCheckpointResumeRefusalReason,
    ...(conversationHold === NATIVE_CONVERSATION_HOLD_CAUSE ? { conversationHold } : {}) };
}

const REFUSAL_REASONS = new Set<NativeCheckpointResumeRefusalReason>(["stale_backup", "pi_history_checkpoint_stale",
  "pi_history_checkpoint_missing", "pi_crash_resume_refused", "pi_history_resume_refused"]);

/** The Pi proxy names the driver's refusal by this providerCode (paperclip-pi-driver, Store 2026-12-14). */
const PI_REFUSAL_CODES = new Set<NativeCheckpointResumeRefusalReason>(["pi_history_checkpoint_stale", "pi_history_checkpoint_missing",
  "pi_history_resume_refused"]);

/** The stable start of each refusal's own words. A wrapper may stringify the error, and the Pi
 * driver appends diagnostics after its prefix, so only these prefixes are matched. */
const REFUSAL_TEXT: ReadonlyArray<[RegExp, NativeCheckpointResumeRefusalReason]> = [
  [/native_event_replay_conflict: failover backup is behind the controller cursor/, "stale_backup"],
  [/\bpi_history_checkpoint_stale: session /, "pi_history_checkpoint_stale"],
  [/\bpi_history_checkpoint_missing: session /, "pi_history_checkpoint_missing"],
  [/\bpi_history_resume_refused: /, "pi_history_resume_refused"],
  // a pack whose proxy predates the typed refusal names a refused restore only in its words
  // (paperclip-pi-driver pi-history-restore.ts: 'pi_history_restore_<code>'). A box still waiting for its disk
  // (hydration_pending) keeps the provider-start path, which keeps the session and fails this run.
  [/\bpi_history_restore_(?!hydration_pending)[a-z]/, "pi_history_resume_refused"],
];

export function nativeCheckpointRefusalInText(text: string | null | undefined): NativeCheckpointResumeRefusalReason | null {
  if (typeof text !== "string" || !text) return null;
  // The refusal named first wins: a held stop quotes the refusal it was made from after its own words
  // ("pi_history_resume_refused: … (native_event_replay_conflict: …)").
  let found: { at: number; reason: NativeCheckpointResumeRefusalReason } | null = null;
  for (const [pattern, reason] of REFUSAL_TEXT) {
    const at = text.search(pattern);
    if (at >= 0 && (found === null || at < found.at)) found = { at, reason };
  }
  return found?.reason ?? null;
}

/** A Pi provider failure that names the driver's refusal: its providerCode, or before the proxy set one, its message. */
export function piCheckpointRefusalInProviderFailure(value: unknown): NativeCheckpointResumeRefusalReason | null {
  const failure = readProviderFailure(value);
  if (!failure || failure.provider !== "pi_rpc") return null;
  const code = failure.providerCode as NativeCheckpointResumeRefusalReason | undefined;
  if (code && PI_REFUSAL_CODES.has(code)) return code;
  const reason = nativeCheckpointRefusalInText(failure.message);
  return reason && PI_REFUSAL_CODES.has(reason) ? reason : null;
}

/**
 * The refusal anywhere in an error: the typed error in its cause chain, a Pi provider failure it
 * carries, or the refusal's own words in a message that wrapped it.
 */
export function findNativeCheckpointResumeRefusal(error: unknown, depth = 0): NativeCheckpointResumeRefusedError | null {
  if (!error || typeof error !== "object" || depth > 5) return null;
  if (error instanceof NativeCheckpointResumeRefusedError) return error;
  // A typed refusal anywhere in the chain decides before any wrapper's words.
  if (depth === 0) {
    const typed = typedNativeCheckpointResumeRefusal(error);
    if (typed) return typed;
  }
  const value = error as Record<string, unknown>;
  const detail = (value.runnerCommandResult as Record<string, unknown> | undefined)?.result as Record<string, unknown> | undefined;
  const message = typeof value.message === "string" ? value.message : "";
  const reason = piCheckpointRefusalInProviderFailure(value.providerFailure)
    ?? piCheckpointRefusalInProviderFailure(value.recoveryProviderFailure)
    ?? piCheckpointRefusalInProviderFailure(detail?.providerFailure)
    ?? nativeCheckpointRefusalInText(message);
  if (reason) return new NativeCheckpointResumeRefusedError(reason, message || reason, { cause: error });
  const nested = findNativeCheckpointResumeRefusal(value.cause, depth + 1);
  if (nested) return nested;
  return Array.isArray(value.errors)
    ? value.errors.slice(0, 3).map(item => findNativeCheckpointResumeRefusal(item, depth + 1)).find(Boolean) ?? null
    : null;
}

function typedNativeCheckpointResumeRefusal(error: unknown, depth = 0): NativeCheckpointResumeRefusedError | null {
  if (!error || typeof error !== "object" || depth > 5) return null;
  if (error instanceof NativeCheckpointResumeRefusedError) return error;
  const value = error as { cause?: unknown; errors?: unknown };
  return typedNativeCheckpointResumeRefusal(value.cause, depth + 1)
    ?? (Array.isArray(value.errors) ? value.errors.slice(0, 3).map(item => typedNativeCheckpointResumeRefusal(item, depth + 1)).find(Boolean) ?? null
      : null);
}

/** A provider recovery that came back unrecovered because of the refusal (its cause, typed failure or reason). */
export function nativeCheckpointRefusalInRecovery(result: {
  recovered: boolean; reason?: string; providerFailure?: unknown; providerFailedStage?: unknown; cause?: unknown;
}): NativeCheckpointResumeRefusedError | null {
  if (result.recovered) return null;
  const refusal = findNativeCheckpointResumeRefusal(result.cause) ?? (() => {
    const reason = piCheckpointRefusalInProviderFailure(result.providerFailure) ?? nativeCheckpointRefusalInText(result.reason);
    return reason ? new NativeCheckpointResumeRefusedError(reason, result.reason || reason,
      result.cause !== undefined ? { cause: result.cause } : undefined) : null;
  })();
  // Keep the typed provider evidence as the runtime does for a refused resume (evidence only, not discoverable as a startup failure).
  if (refusal && result.providerFailure !== undefined)
    Object.defineProperty(refusal, "recoveryProviderFailure", { value: result.providerFailure, enumerable: false, configurable: true });
  if (refusal && result.providerFailedStage !== undefined)
    Object.defineProperty(refusal, "providerFailedStage", { value: result.providerFailedStage, enumerable: false, configurable: true });
  return refusal;
}

/** The Runner's refusals to take a conversation from its save: the rotation from the save's
 * Runner state under the prior run's journal (paperclip-runner runnerd-codex-transport.ts rotateAuthorityEpoch and its
 * archive steps), and a resume with no rotatable state at all (NativeRunnerResumeStateUnavailableError). */
const RUNNER_SAVE_REFUSAL_TEXT = new RegExp([
  "\\bnative_runner_authority_(?:rotation_[a-z_]+|archive_(?:conflict|incomplete|unsafe))\\b",
  "\\bnative_runner_prp_run_rotation_unavailable\\b",
  // Staging found no save this run can take (none verified for this execution), or a resumed box holds none of the
  // conversation (a held wake stopped before anything was copied to it). Neither is a usable conversation to resume.
  "\\brunner_harness_backup_unavailable\\b",
  "\\brunner_harness_state_mismatch: resumed_unavailable\\b",
  "PRP recovery identity does not match the durable session binding",
  "PRP provider resume state is unavailable",
].join("|"));

/**
 * The words of a refusal to take the conversation from its save, in a recovery result or an error: the Runner's
 * refusal to rotate from it, or the staging's proof that the save is behind the controller's cursor (stale_backup).
 * Null for anything else. The caller decides whether the run's path makes it the held stop.
 */
export function nativeSaveRefusalText(value: unknown): string | null {
  const result = value && typeof value === "object" ? value as { recovered?: unknown; reason?: unknown; cause?: unknown;
    resumeStateUnavailable?: unknown } : null;
  if (!result || result.recovered === true) return null;
  const stale = findNativeCheckpointResumeRefusal(value instanceof Error ? value : result.cause);
  if (stale?.reason === "stale_backup") return stale.message;
  const texts: string[] = [];
  for (let current: unknown = value, depth = 0; current && typeof current === "object" && depth < 6; depth += 1) {
    const item = current as { message?: unknown; reason?: unknown; cause?: unknown };
    if (typeof item.message === "string") texts.push(item.message);
    if (typeof item.reason === "string") texts.push(item.reason);
    current = item.cause;
  }
  const found = texts.find(text => RUNNER_SAVE_REFUSAL_TEXT.test(text));
  if (found) return found;
  return result.resumeStateUnavailable === true ? (typeof result.reason === "string" ? result.reason : "PRP provider resume state is unavailable")
    : null;
}
