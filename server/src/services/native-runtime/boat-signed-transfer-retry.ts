import { readEnvironmentSyncErrorDiagnostic } from "@paperclipai/plugin-sdk";

/**
 * Backoff for a refused Boat signed transfer: 1, 2, 4, 8, 16, 30, 30 s.
 * Seven retries after the first attempt, about 91 s in all. Every retry calls
 * the transfer RPC again, so Boat mints a fresh signed URL for the attempt.
 */
export const BOAT_SIGNED_TRANSFER_RETRY_DELAYS_MS = [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000] as const;

const BOAT_SIGNED_TRANSFER_FAILURE = /\bBoat signed (?:upload|download) failed\b/i;
const SIZE_HASH_MISMATCH = /\b(?:size|hash|checksum|digest|sha256?)\b[^\n]{0,80}\b(?:mismatch|differ(?:s|ed)?|invalid|failed|wrong)\b|\b(?:mismatch|differ(?:s|ed)?)\b[^\n]{0,80}\b(?:size|hash|checksum|digest|sha256?)\b/i;
const TRANSIENT_NETWORK_CODES = new Set([
  "ECONNRESET", "ECONNABORTED", "ETIMEDOUT", "EPIPE", "ESOCKETTIMEDOUT",
  "UND_ERR_CONNECT_TIMEOUT", "UND_ERR_SOCKET", "EAI_AGAIN",
]);
const STATUS_KEYS = ["httpStatus", "status", "statusCode"] as const;
const REFUSED_SUFFIX = ": the transfer was refused";

export interface BoatSignedTransferFailure {
  /** Numeric HTTP status from the failure chain, when the provider recorded one. */
  status: number | null;
  /** A size/hash mismatch is deterministic even when the transfer was refused with 5xx or no status. */
  sizeOrHashMismatch: boolean;
  /** The structured network code that names a reset or timeout, when present. */
  networkCode?: string | null;
  /** Whether a fresh transfer attempt can succeed. */
  transient: boolean;
}

export interface BoatSignedTransferRetryEvent {
  /** The failed attempt number (1-based) before the next attempt. */
  attempt: number;
  /** Number of retry waits in the schedule. */
  retries: number;
  status: number | null;
  statusLabel: string;
  waitMs: number;
  outcome: "retry" | "exhausted" | "deadline";
}

function field(value: unknown, key: string): unknown {
  try { return value && typeof value === "object" ? (value as Record<string, unknown>)[key] : undefined; }
  catch { return undefined; }
}

function statusFrom(value: unknown): number | null {
  for (const key of STATUS_KEYS) {
    const candidate = field(value, key);
    if (typeof candidate === "number" && Number.isInteger(candidate) && candidate >= 100 && candidate <= 599) {
      return candidate;
    }
  }
  const nestedResponse = field(value, "response");
  const responseStatus = field(nestedResponse, "status");
  return typeof responseStatus === "number" && Number.isInteger(responseStatus) && responseStatus >= 100 && responseStatus <= 599
    ? responseStatus : null;
}

function errorChain(error: unknown): unknown[] {
  const chain: unknown[] = [];
  const seen = new Set<unknown>();
  let current: unknown = error;
  for (let depth = 0; current !== undefined && current !== null && depth < 8 && !seen.has(current); depth++) {
    chain.push(current);
    seen.add(current);
    current = field(current, "cause");
  }
  return chain;
}

function chainText(error: unknown): string {
  const texts: string[] = [];
  for (const entry of errorChain(error)) {
    if (typeof entry === "string") texts.push(entry.slice(0, 4_096));
    else if (entry instanceof Error) texts.push(entry.message.slice(0, 4_096));
    for (const key of ["body", "statusText", "error", "message"] as const) {
      const value = field(entry, key);
      if (typeof value === "string") texts.push(value.slice(0, 4_096));
    }
  }
  return texts.join("\n");
}

/**
 * Read the HTTP status from structured fields only: the plugin SDK diagnostic
 * `data.diagnostic.httpStatus`, then the standard `httpStatus`, `status`,
 * `statusCode` and `response.status` fields. Provider message text is never
 * parsed for a status.
 */
function recordedStatus(error: unknown): number | null {
  for (const entry of errorChain(error)) {
    const diagnostic = readEnvironmentSyncErrorDiagnostic(entry);
    if (diagnostic?.httpStatus !== undefined) return diagnostic.httpStatus;
    const direct = statusFrom(entry);
    if (direct !== null) return direct;
    const data = field(entry, "data");
    const dataStatus = statusFrom(data);
    if (dataStatus !== null) return dataStatus;
  }
  return null;
}

/** Read a typed network reset/timeout code from structured fields only. */
function recordedNetworkCode(error: unknown): string | null {
  for (const entry of errorChain(error)) {
    const diagnostic = readEnvironmentSyncErrorDiagnostic(entry);
    if (diagnostic?.errorCode && TRANSIENT_NETWORK_CODES.has(diagnostic.errorCode)) return diagnostic.errorCode;
    const code = field(entry, "code");
    if (typeof code === "string" && TRANSIENT_NETWORK_CODES.has(code)) return code;
  }
  return null;
}

function mismatchRecorded(error: unknown): boolean {
  for (const entry of errorChain(error)) {
    const diagnostic = readEnvironmentSyncErrorDiagnostic(entry);
    if (diagnostic?.transferFailureKind === "download_missing") return true;
  }
  return SIZE_HASH_MISMATCH.test(chainText(error));
}

/**
 * Classify a Boat signed upload/download refusal from structured status fields.
 * Only 408, 425, 429, 5xx or a typed network reset/timeout is transient. A
 * missing status, any other 4xx and a size/hash mismatch fail closed.
 */
export function classifyBoatSignedTransferFailure(error: unknown): BoatSignedTransferFailure | null {
  if (!BOAT_SIGNED_TRANSFER_FAILURE.test(chainText(error))) return null;
  const status = recordedStatus(error);
  const networkCode = recordedNetworkCode(error);
  const sizeOrHashMismatch = mismatchRecorded(error);
  if (sizeOrHashMismatch) return { status, networkCode, sizeOrHashMismatch, transient: false };
  if (status === 408 || status === 425 || status === 429 || (status !== null && status >= 500 && status <= 599)) {
    return { status, networkCode, sizeOrHashMismatch, transient: true };
  }
  if (status === null && networkCode !== null) {
    return { status, networkCode, sizeOrHashMismatch, transient: true };
  }
  return { status, networkCode, sizeOrHashMismatch, transient: false };
}

function statusLabel(status: number | null): string {
  return status === null ? "none" : String(status);
}

function withMessageSuffix(error: unknown, suffix: string): unknown {
  if (!(error instanceof Error) || error.message.includes(suffix)) return error;
  try {
    error.message = `${error.message}${suffix}`;
    return error;
  } catch {
    const wrapper = new Error(`${error.message}${suffix}`, { cause: error });
    wrapper.name = error.name;
    return wrapper;
  }
}

/** Name the last status on the thrown failure so the run record carries it. */
function failWithLastStatus(error: unknown, status: number | null): unknown {
  if (status === null) return error;
  return withMessageSuffix(error, ` (last status ${status})`);
}

/** Keep the provider's words and mark a permanent refusal. */
function failRefused(error: unknown): unknown {
  return withMessageSuffix(error, REFUSED_SUFFIX);
}

export function signedTransferRetryLogLine(event: BoatSignedTransferRetryEvent): string {
  const attempt = event.outcome === "retry" ? `${event.attempt}/${event.retries}` : String(event.attempt);
  return `[paperclip-runner] signed transfer retry outcome: attempt=${attempt} status=${event.statusLabel} wait=${event.waitMs}ms outcome=${event.outcome}\n`;
}

async function persistRetryOutcome<T>(input: {
  onOutcome?: (event: BoatSignedTransferRetryEvent) => Promise<void> | void;
  onFallbackRecord?: (event: BoatSignedTransferRetryEvent) => Promise<void> | void;
}, event: BoatSignedTransferRetryEvent): Promise<void> {
  try {
    await input.onOutcome?.(event);
    if (input.onOutcome) return;
  } catch (error) {
    if (!input.onFallbackRecord) {
      throw new Error("signed transfer retry evidence unavailable", { cause: error });
    }
  }
  if (input.onFallbackRecord) {
    try {
      await input.onFallbackRecord(event);
      return;
    } catch (error) {
      throw new Error("signed transfer retry evidence unavailable", { cause: error });
    }
  }
  throw new Error("signed transfer retry evidence unavailable");
}

function abortError(signal: AbortSignal): unknown {
  return signal.reason instanceof Error ? signal.reason : new Error("native_session_cancelled");
}

function waitForRetry(waitMs: number, signal?: AbortSignal): Promise<void> {
  if (waitMs <= 0) {
    if (signal?.aborted) return Promise.reject(abortError(signal));
    return Promise.resolve();
  }
  return new Promise<void>((resolve, reject) => {
    if (signal?.aborted) { reject(abortError(signal)); return; }
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, waitMs);
    const onAbort = () => {
      clearTimeout(timer);
      reject(abortError(signal!));
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

/**
 * Retry a transfer attempt only while its structured failure is transient. Each
 * call to `operation` is a new RPC with its own operation id, so Boat mints a
 * fresh signed URL. Retry evidence is persisted before any replay; the wait is
 * abortable, bound to the deadline, and the deadline plus run authority are
 * rechecked after every wait and immediately before each dispatch.
 */
export async function retryBoatSignedTransfer<T>(input: {
  operation: (attempt: number) => Promise<T>;
  onOutcome?: (event: BoatSignedTransferRetryEvent) => Promise<void> | void;
  onFallbackRecord?: (event: BoatSignedTransferRetryEvent) => Promise<void> | void;
  deadlineAtMs?: number;
  signal?: AbortSignal;
  assertAuthority?: () => Promise<void> | void;
  delaysMs?: readonly number[];
}): Promise<T> {
  const delays = input.delaysMs ?? BOAT_SIGNED_TRANSFER_RETRY_DELAYS_MS;
  const maxAttempts = delays.length + 1;
  const checkDispatchAuthority = async () => {
    if (input.signal?.aborted) throw abortError(input.signal);
    await input.assertAuthority?.();
    if (input.signal?.aborted) throw abortError(input.signal);
  };
  let lastError: unknown;
  let lastStatus: number | null = null;
  for (let attempt = 1; ; attempt++) {
    if (attempt > 1) {
      if (input.deadlineAtMs !== undefined && Date.now() >= input.deadlineAtMs) {
        throw failWithLastStatus(lastError, lastStatus);
      }
      await checkDispatchAuthority();
    }
    try {
      return await input.operation(attempt);
    } catch (error) {
      const failure = classifyBoatSignedTransferFailure(error);
      if (!failure) throw error;
      if (!failure.transient) throw failRefused(failWithLastStatus(error, failure.status));
      const status = failure.status;
      lastError = error;
      lastStatus = status;
      if (attempt >= maxAttempts) {
        await persistRetryOutcome(input, { attempt, retries: delays.length, status, statusLabel: statusLabel(status),
          waitMs: 0, outcome: "exhausted" }).catch(() => undefined);
        throw failWithLastStatus(error, status);
      }
      const waitMs = delays[attempt - 1]!;
      const now = Date.now();
      if (input.deadlineAtMs !== undefined && now + waitMs > input.deadlineAtMs) {
        await persistRetryOutcome(input, { attempt, retries: delays.length, status, statusLabel: statusLabel(status),
          waitMs, outcome: "deadline" }).catch(() => undefined);
        throw failWithLastStatus(error, status);
      }
      await persistRetryOutcome(input, { attempt, retries: delays.length, status, statusLabel: statusLabel(status),
        waitMs, outcome: "retry" });
      if (Date.now() >= (input.deadlineAtMs ?? Infinity)) {
        throw failWithLastStatus(error, status);
      }
      const boundedWaitMs = input.deadlineAtMs === undefined
        ? waitMs : Math.min(waitMs, Math.max(0, input.deadlineAtMs - Date.now()));
      try {
        await waitForRetry(boundedWaitMs, input.signal);
      } catch (waitError) {
        if (input.signal?.aborted) throw waitError;
        throw waitError;
      }
      if (Date.now() >= (input.deadlineAtMs ?? Infinity)) {
        await persistRetryOutcome(input, { attempt, retries: delays.length, status, statusLabel: statusLabel(status),
          waitMs, outcome: "deadline" }).catch(() => undefined);
        throw failWithLastStatus(error, status);
      }
      await checkDispatchAuthority();
    }
  }
}
