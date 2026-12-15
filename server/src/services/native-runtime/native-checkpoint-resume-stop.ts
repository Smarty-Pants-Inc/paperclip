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

/** What the person sees on the stopped task when its reason is not known (a stale or missing checkpoint). */
export const NATIVE_CHECKPOINT_RESUME_REFUSED_ACTION =
  "Paperclip stopped instead of starting a new conversation: the saved conversation could not be resumed exactly, because its checkpoint is older than (or missing beside) what was already saved. Nothing was re-sent and no new conversation was started. Repair the saved checkpoint, then retry this conversation.";

/** The person's text for this refusal: a protected restore names its safe cause; nothing promises a fresh start. */
export function nativeCheckpointResumeRefusedAction(error: unknown): string {
  const evidence = nativeCheckpointResumeRefusalEvidence(error);
  if (evidence?.reason === "pi_history_restore_unconfirmed")
    return "Restore was not confirmed. The conversation is on hold for reconciliation.";
  if (evidence?.reason === "pi_history_restore_refused" || evidence?.reason === "pi_history_resume_refused")
    return `The saved conversation could not be restored${evidence.cause ? ` (${evidence.cause})` : ""}. No new conversation was started. Repair the restore source, then retry this conversation.`;
  return NATIVE_CHECKPOINT_RESUME_REFUSED_ACTION;
}

/** Pi history store: `pi_history_restore_refused`, the history store could not restore a
 * pi_history_v1 conversation on this machine; `pi_history_resume_refused`, this conversation's earlier
 * refusal record cannot be read. A store refusal never leads to a replacement: the person decides. */
export type NativeCheckpointResumeRefusalReason =
  | "stale_backup" | "pi_history_checkpoint_stale" | "pi_history_checkpoint_missing" | "pi_history_restore_refused"
  | "pi_history_resume_refused" | "pi_history_restore_unconfirmed";

/** The refusal keeps its original message, so its existing readers still find its words. */
export class NativeCheckpointResumeRefusedError extends Error {
  readonly code = NATIVE_CHECKPOINT_RESUME_REFUSED;
  constructor(readonly reason: NativeCheckpointResumeRefusalReason, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = "NativeCheckpointResumeRefusedError";
  }
}

/** The Pi proxy names the driver's refusal by this providerCode (paperclip-pi-driver, Store 2026-12-14). */
const PI_REFUSAL_CODES = new Set<NativeCheckpointResumeRefusalReason>(["pi_history_checkpoint_stale", "pi_history_checkpoint_missing",
  "pi_history_restore_refused", "pi_history_resume_refused"]);
/** The history store's refusals count only as the proxy's authenticated startup failure, never by quoted words. */
const PI_STORE_REFUSAL_CODES = new Set<NativeCheckpointResumeRefusalReason>(["pi_history_restore_refused", "pi_history_resume_refused"]);

/** The stable start of each refusal's own words. A wrapper may stringify the error, and the Pi
 * driver appends diagnostics after its prefix, so only these prefixes are matched. */
const REFUSAL_TEXT: ReadonlyArray<[RegExp, NativeCheckpointResumeRefusalReason]> = [
  [/native_event_replay_conflict: failover backup is behind the controller cursor/, "stale_backup"],
  [/\bpi_history_checkpoint_stale: session /, "pi_history_checkpoint_stale"],
  [/\bpi_history_checkpoint_missing: session /, "pi_history_checkpoint_missing"],
];

/** A run already recorded with a store refusal's words (before the refusal was typed) is never continued
 * automatically. Only recorded runs are read this way; a live error is classified by its typed failure. */
const STORED_RUN_REFUSAL_TEXT: ReadonlyArray<[RegExp, NativeCheckpointResumeRefusalReason]> = [
  ...REFUSAL_TEXT,
  [/\bpi_history_restore_refused: this conversation's saved history could not be restored\b/, "pi_history_restore_refused"],
  [/\bpi_history_resume_refused: this conversation's resume was refused\b/, "pi_history_resume_refused"],
];

function refusalIn(patterns: typeof REFUSAL_TEXT, text: string | null | undefined): NativeCheckpointResumeRefusalReason | null {
  if (typeof text !== "string" || !text) return null;
  for (const [pattern, reason] of patterns) if (pattern.test(text)) return reason;
  return null;
}

export function nativeCheckpointRefusalInText(text: string | null | undefined): NativeCheckpointResumeRefusalReason | null {
  return refusalIn(REFUSAL_TEXT, text);
}

export function nativeCheckpointRefusalInStoredRunText(text: string | null | undefined): NativeCheckpointResumeRefusalReason | null {
  return refusalIn(STORED_RUN_REFUSAL_TEXT, text);
}

/** A Pi provider failure that names the driver's refusal: its providerCode, or before the proxy set one, its message. */
export function piCheckpointRefusalInProviderFailure(value: unknown): NativeCheckpointResumeRefusalReason | null {
  const failure = readProviderFailure(value);
  if (!failure || failure.provider !== "pi_rpc") return null;
  const code = failure.providerCode as NativeCheckpointResumeRefusalReason | undefined;
  if (code && PI_STORE_REFUSAL_CODES.has(code)) return failure.phase === "startup" ? code : null;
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
  const value = error as Record<string, unknown>;
  const detail = (value.runnerCommandResult as Record<string, unknown> | undefined)?.result as Record<string, unknown> | undefined;
  const message = typeof value.message === "string" ? value.message : "";
  const reason = piCheckpointRefusalInProviderFailure(value.providerFailure)
    ?? piCheckpointRefusalInProviderFailure(value.recoveryProviderFailure)
    ?? piCheckpointRefusalInProviderFailure(detail?.providerFailure)
    ?? nativeCheckpointRefusalInText(message);
  if (reason) return new NativeCheckpointResumeRefusedError(reason, message || reason, { cause: error });
  // The runtime refused to open anything but the refused conversation's own session (its resume requirement);
  // a more specific typed Pi refusal it carries (above) wins.
  if (value.code === "native_resume_requirement_unmet" && error instanceof Error)
    return new NativeCheckpointResumeRefusedError("pi_history_resume_refused", message, { cause: error });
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

/** What the run keeps of a refused resume (`resultJson.checkpointResumeRefusal`), so later errors cannot
 * displace it: the reason, the Pi providerCode that named it and the driver's safe cause token, if any. */
export type NativeCheckpointResumeRefusalEvidence = { reason: NativeCheckpointResumeRefusalReason; providerCode?: string; cause?: string;
  /** The provider session the conversation is bound to, from the runtime's resume requirement. null: the requirement was
   * checked and has NO trusted owner (unknown or conflicting); a reader must never fill it from an incidental checkpoint.
   * Absent: no requirement was involved. */
  boundProviderSessionId?: string | null };

function requirementIn(error: unknown, depth = 0): { providerSessionId?: unknown } | null {
  if (!error || typeof error !== "object" || depth > 5) return null;
  const value = error as Record<string, unknown>;
  if (value.code === "native_resume_requirement_unmet" && value.requirement && typeof value.requirement === "object")
    return value.requirement as { providerSessionId?: unknown };
  return requirementIn(value.cause, depth + 1)
    ?? (Array.isArray(value.errors) ? value.errors.slice(0, 3).map(item => requirementIn(item, depth + 1)).find(Boolean) ?? null : null);
}

function piRefusalFailure(error: unknown, depth = 0): { providerCode?: string; message: string; data?: unknown } | null {
  if (!error || typeof error !== "object" || depth > 5) return null;
  const value = error as Record<string, unknown>;
  const detail = (value.runnerCommandResult as Record<string, unknown> | undefined)?.result as Record<string, unknown> | undefined;
  for (const candidate of [value.providerFailure, value.recoveryProviderFailure, detail?.providerFailure]) {
    if (piCheckpointRefusalInProviderFailure(candidate)) return readProviderFailure(candidate) as { providerCode?: string; message: string };
  }
  // The same walk as findNativeCheckpointResumeRefusal: the cause chain, then an aggregate's first errors.
  return piRefusalFailure(value.cause, depth + 1)
    ?? (Array.isArray(value.errors) ? value.errors.slice(0, 3).map(item => piRefusalFailure(item, depth + 1)).find(Boolean) ?? null : null);
}

export function nativeCheckpointResumeRefusalEvidence(error: unknown): NativeCheckpointResumeRefusalEvidence | null {
  const refusal = findNativeCheckpointResumeRefusal(error);
  if (!refusal) return null;
  const failure = piRefusalFailure(error);
  const words = `${failure?.message ?? ""} ${refusal.message}`;
  const cause = /\(cause: ([a-z0-9_]{1,80})\)/.exec(words)?.[1];
  const requirement = requirementIn(error);
  const bound = requirement ? (typeof requirement.providerSessionId === "string" && requirement.providerSessionId
    ? requirement.providerSessionId : null) : undefined;
  return { reason: refusal.reason, ...(failure?.providerCode ? { providerCode: failure.providerCode } : {}), ...(cause ? { cause } : {}),
    ...(bound !== undefined ? { boundProviderSessionId: bound } : {}) };
}

/** The refusal's own Pi startup failure, for the run row's providerFailure (this refusal's receipt). */
export function nativeCheckpointRefusalProviderFailure(error: unknown): Record<string, unknown> | null {
  return findNativeCheckpointResumeRefusal(error) ? piRefusalFailure(error) as Record<string, unknown> | null : null;
}
