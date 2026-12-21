import {
  ENVIRONMENT_ACQUIRE_ERROR_SCHEMA,
  ENVIRONMENT_CREATION_CLEANUP_SCHEMA,
  PluginEnvironmentAcquisitionError,
  PluginEnvironmentCreationCleanupError,
  environmentCreationCleanupErrorData,
  readEnvironmentAcquisitionDiagnostic,
} from "./environment-creation-cleanup.js";
import {
  providerErrorDiagnostic,
  sanitizeProviderErrorDiagnostic,
  type PluginEnvironmentResumeErrorDiagnostic,
} from "./environment-resume-error.js";

/**
 * Diagnostic evidence for a refused `environmentAcquireLease`: the provider's
 * HTTP status or a closed errno code. It crosses the worker RPC boundary as
 * structured error data because a JSON-RPC error carries only a message and a
 * numeric RPC code. Provider text and identifiers never cross. The host uses it
 * only to decide whether a bounded retry is worthwhile; ownership of any
 * provisional allocation stays with the creation-cleanup envelope.
 */
export interface PluginEnvironmentAcquireErrorDiagnostic extends PluginEnvironmentResumeErrorDiagnostic {
  /** The provider opted this refusal into the bounded retry budget. */
  retryable?: boolean;
  /** Optional provider-declared retry delay in whole milliseconds. */
  retryAfterMs?: number;
}

const SCHEMA = ENVIRONMENT_ACQUIRE_ERROR_SCHEMA;
const CLEANUP_SCHEMA = ENVIRONMENT_CREATION_CLEANUP_SCHEMA;
const RETRY_AFTER_MS_MAX = 86_400_000;
const RETRY_HINT_MAX_DEPTH = 4;

function field(value: unknown, key: string): unknown {
  try { return value && typeof value === "object" ? (value as Record<string, unknown>)[key] : undefined; }
  catch { return undefined; }
}

/** Opt-in retry hints come only from properties on the provider's own error chain, never message text. */
function providerRetryHints(error: unknown): { retryable?: boolean; retryAfterMs?: number } {
  let retryable: boolean | undefined;
  let retryAfterMs: number | undefined;
  for (let cause = error, depth = 0; cause && depth < RETRY_HINT_MAX_DEPTH; cause = field(cause, "cause"), depth++) {
    if (retryable === undefined) {
      const value = field(cause, "retryable");
      if (typeof value === "boolean") retryable = value;
    }
    if (retryAfterMs === undefined) {
      const value = field(cause, "retryAfterMs");
      if (typeof value === "number" && Number.isSafeInteger(value) && value >= 0 && value <= RETRY_AFTER_MS_MAX) retryAfterMs = value;
    }
  }
  return { ...(retryable !== undefined ? { retryable } : {}), ...(retryAfterMs !== undefined ? { retryAfterMs } : {}) };
}

function sanitizeAcquireDiagnostic(input: { httpStatus?: unknown; errorCode?: unknown; unavailableUntil?: unknown;
  retryable?: unknown; retryAfterMs?: unknown }): PluginEnvironmentAcquireErrorDiagnostic | null {
  const base = sanitizeProviderErrorDiagnostic({ httpStatus: input.httpStatus, errorCode: input.errorCode,
    unavailableUntil: input.unavailableUntil });
  const retryable = typeof input.retryable === "boolean" ? input.retryable : undefined;
  const retryAfterMs = typeof input.retryAfterMs === "number" && Number.isSafeInteger(input.retryAfterMs)
    && input.retryAfterMs >= 0 && input.retryAfterMs <= RETRY_AFTER_MS_MAX ? input.retryAfterMs : undefined;
  if (!base && retryable === undefined && retryAfterMs === undefined) return null;
  return { ...(base ?? {}), ...(retryable !== undefined ? { retryable } : {}),
    ...(retryAfterMs !== undefined ? { retryAfterMs } : {}) };
}

/**
 * Worker side: the RPC error data for a failed acquisition. A creation whose
 * cleanup could not be confirmed keeps its ownership envelope and adds the
 * status of the create call only, never of the compensating lookup or delete.
 */
export function environmentAcquireErrorData(error: unknown): unknown {
  const createError = error instanceof PluginEnvironmentCreationCleanupError ? error.errors[0] : error;
  const baseDiagnostic = providerErrorDiagnostic(createError);
  const retryHints = providerRetryHints(createError);
  const providerDiagnostic = sanitizeAcquireDiagnostic({
    httpStatus: baseDiagnostic?.httpStatus, errorCode: baseDiagnostic?.errorCode,
    unavailableUntil: baseDiagnostic?.unavailableUntil, ...retryHints,
  });
  const cleanup = environmentCreationCleanupErrorData(error, true);
  if (cleanup && typeof cleanup === "object") {
    return providerDiagnostic ? { ...cleanup, providerDiagnostic } : cleanup;
  }
  const acquisitionDiagnostic = error instanceof PluginEnvironmentAcquisitionError
    ? readEnvironmentAcquisitionDiagnostic(error) : null;
  if (!providerDiagnostic && !acquisitionDiagnostic) return undefined;
  return {
    schema: SCHEMA,
    ...(providerDiagnostic ? { providerDiagnostic } : {}),
    ...(acquisitionDiagnostic ? { acquisitionDiagnostic } : {}),
  };
}

/** Host side: read and re-validate the provider diagnostic from an RPC error. */
export function readEnvironmentAcquireErrorDiagnostic(error: unknown): PluginEnvironmentAcquireErrorDiagnostic | null {
  const data = field(error, "data");
  const schema = field(data, "schema");
  if (schema !== SCHEMA && schema !== CLEANUP_SCHEMA) return null;
  const diagnostic = field(data, "providerDiagnostic");
  return sanitizeAcquireDiagnostic({ httpStatus: field(diagnostic, "httpStatus"), errorCode: field(diagnostic, "errorCode"),
    unavailableUntil: field(diagnostic, "unavailableUntil"), retryable: field(diagnostic, "retryable"),
    retryAfterMs: field(diagnostic, "retryAfterMs") });
}
