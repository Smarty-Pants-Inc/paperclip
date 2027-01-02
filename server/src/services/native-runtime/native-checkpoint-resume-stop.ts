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

/** What the person sees on the stopped task, for every reason below. The run keeps the technical one. */
export const NATIVE_CHECKPOINT_RESUME_REFUSED_ACTION =
  "Your message is saved, so you don’t need to send it again. Press Retry to get an answer. Your agent may have to start fresh and no longer remember what’s above. If something in it still matters, remind it.";

export type NativeCheckpointResumeRefusalReason =
  | "stale_backup" | "pi_history_checkpoint_stale" | "pi_history_checkpoint_missing" | "pi_crash_resume_refused" | "pre_turn_resume_refused";

/** The refusal keeps its original message, so its existing readers still find its words. */
export class NativeCheckpointResumeRefusedError extends Error {
  readonly code = NATIVE_CHECKPOINT_RESUME_REFUSED;
  constructor(readonly reason: NativeCheckpointResumeRefusalReason, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "NativeCheckpointResumeRefusedError";
  }
}

/** The Pi proxy names the driver's refusal by this providerCode (paperclip-pi-driver, Store 2026-12-14). */
const PI_REFUSAL_CODES = new Set<NativeCheckpointResumeRefusalReason>(["pi_history_checkpoint_stale", "pi_history_checkpoint_missing"]);

/** The stable start of each refusal's own words. A wrapper may stringify the error, and the Pi
 * driver appends diagnostics after its prefix, so only these prefixes are matched. */
const REFUSAL_TEXT: ReadonlyArray<[RegExp, NativeCheckpointResumeRefusalReason]> = [
  [/native_event_replay_conflict: failover backup is behind the controller cursor/, "stale_backup"],
  [/\bpi_history_checkpoint_stale: session /, "pi_history_checkpoint_stale"],
  [/\bpi_history_checkpoint_missing: session /, "pi_history_checkpoint_missing"],
];

export function nativeCheckpointRefusalInText(text: string | null | undefined): NativeCheckpointResumeRefusalReason | null {
  if (typeof text !== "string" || !text) return null;
  for (const [pattern, reason] of REFUSAL_TEXT) if (pattern.test(text)) return reason;
  return null;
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

/** Fork: whether the server itself gave the saved conversation up, before Pi was asked for it: it is not the one that the record names, or the state
 * that a fallen start left in the sandbox is damaged. A file that could not be read or moved in time proves no damage: then a person is asked. */
export const refusedBeforePi = (error: unknown): boolean => findNativeCheckpointResumeRefusal(error)?.reason === "pi_crash_resume_refused"
  || error instanceof Error && /\brunner_state_invalid_json\b/.test(error.message);
/** And whether each earlier try of the same run ended before Pi too, for whatever reason that file stayed in the way. After any other end of a try Pi can
 * have been asked. The history's last entry is this try. */
export const earlierTriesRefusedBeforePi = (history: unknown): boolean => Array.isArray(history)
  && history.slice(0, -1).every(one => /\b(runner_remote_authority_archive_failed|runner_state_invalid_json)\b/.test(String((one as { stderrTail?: unknown } | null)?.stderrTail)));

/**
 * The refusal anywhere in an error: the typed error in its cause chain, a Pi provider failure it
 * carries, or the refusal's own words in a message that wrapped it.
 */
export function findNativeCheckpointResumeRefusal(error: unknown, depth = 0): NativeCheckpointResumeRefusedError | null {
  if (!error || typeof error !== "object" || depth > 5) return null;
  if (error instanceof NativeCheckpointResumeRefusedError) return error;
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
