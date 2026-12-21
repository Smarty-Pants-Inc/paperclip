import { readEnvironmentSyncErrorDiagnostic } from "@paperclipai/plugin-sdk";

/**
 * Backoff for a refused Boat signed transfer: 1, 2, 4, 8, 16, 30, 30 s.
 * Seven retries after the first attempt, about 91 s in all. Every retry calls
 * the transfer RPC again, so Boat mints a fresh signed URL for the attempt.
 */
export const BOAT_SIGNED_TRANSFER_RETRY_DELAYS_MS = [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000] as const;

const BOAT_SIGNED_TRANSFER_FAILURE = /\bBoat signed (?:upload|download) failed\b/i;
const SIZE_HASH_MISMATCH = /\b(?:size|hash|checksum|digest|sha256?)\b[^\n]{0,80}\b(?:mismatch|differ(?:s|ed)?|invalid|failed|wrong)\b|\b(?:mismatch|differ(?:s|ed)?)\b[^\n]{0,80}\b(?:size|hash|checksum|digest|sha256?)\b/i;
const EXPIRED_SIGNED_URL = /\b(?:expired|expiry|expiration)\b/i;
const STATUS_KEYS = ["httpStatus", "status", "statusCode"] as const;

export interface BoatSignedTransferFailure {
  /** Numeric HTTP status from the failure chain, when the provider recorded one. */
  status: number | null;
  /** A size/hash mismatch is deterministic even when the transfer was refused with 5xx or no status. */
  sizeOrHashMismatch: boolean;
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

function mismatchRecorded(error: unknown): boolean {
  for (const entry of errorChain(error)) {
    const diagnostic = readEnvironmentSyncErrorDiagnostic(entry);
    if (diagnostic?.transferFailureKind === "download_missing") return true;
  }
  return SIZE_HASH_MISMATCH.test(chainText(error));
}

function isExpiredSignedUrl(error: unknown): boolean {
  return EXPIRED_SIGNED_URL.test(chainText(error));
}

/**
 * Classify a Boat signed upload/download refusal from the structured status
 * it carries, never from an unrelated message. A 5xx, 429, a 403 for an
 * expired signed URL, or a refusal with no recorded status is transient. A 404
 * or a size/hash mismatch is never retried.
 */
export function classifyBoatSignedTransferFailure(error: unknown): BoatSignedTransferFailure | null {
  if (!BOAT_SIGNED_TRANSFER_FAILURE.test(chainText(error))) return null;
  const status = recordedStatus(error);
  const sizeOrHashMismatch = mismatchRecorded(error);
  if (sizeOrHashMismatch || status === 404) return { status, sizeOrHashMismatch, transient: false };
  if (status === null) return { status, sizeOrHashMismatch, transient: true };
  if (status >= 500 && status <= 599) return { status, sizeOrHashMismatch, transient: true };
  if (status === 429) return { status, sizeOrHashMismatch, transient: true };
  if (status === 403 && isExpiredSignedUrl(error)) return { status, sizeOrHashMismatch, transient: true };
  return { status, sizeOrHashMismatch, transient: false };
}

function statusLabel(status: number | null): string {
  return status === null ? "none" : String(status);
}

/** Name the last status on the thrown failure so the run record carries it. */
function failWithLastStatus(error: unknown, status: number | null): unknown {
  if (status === null || !(error instanceof Error) || error.message.includes("last status")) return error;
  try {
    error.message = `${error.message} (last status ${status})`;
    return error;
  } catch {
    const wrapper = new Error(`${error.message} (last status ${status})`, { cause: error });
    wrapper.name = error.name;
    return wrapper;
  }
}

export function signedTransferRetryLogLine(event: BoatSignedTransferRetryEvent): string {
  const attempt = event.outcome === "retry" ? `${event.attempt}/${event.retries}` : String(event.attempt);
  return `[paperclip-runner] signed transfer retry outcome: attempt=${attempt} status=${event.statusLabel} wait=${event.waitMs}ms outcome=${event.outcome}\n`;
}

/**
 * Retry a transfer attempt while its Boat signed failure is transient. Each
 * call to `operation` is a new RPC with its own operation id, so Boat mints a
 * fresh signed URL. The loop never sleeps past `deadlineAtMs`: when the next
 * wait would cross it, the failure is thrown now with the last status named.
 */
export async function retryBoatSignedTransfer<T>(input: {
  operation: (attempt: number) => Promise<T>;
  onOutcome?: (event: BoatSignedTransferRetryEvent) => Promise<void> | void;
  deadlineAtMs?: number;
  delaysMs?: readonly number[];
}): Promise<T> {
  const delays = input.delaysMs ?? BOAT_SIGNED_TRANSFER_RETRY_DELAYS_MS;
  const maxAttempts = delays.length + 1;
  for (let attempt = 1; ; attempt++) {
    try {
      return await input.operation(attempt);
    } catch (error) {
      const failure = classifyBoatSignedTransferFailure(error);
      if (!failure || !failure.transient) throw failWithLastStatus(error, failure?.status ?? null);
      const status = failure.status;
      if (attempt >= maxAttempts) {
        await input.onOutcome?.({ attempt, retries: delays.length, status, statusLabel: statusLabel(status),
          waitMs: 0, outcome: "exhausted" });
        throw failWithLastStatus(error, status);
      }
      const waitMs = delays[attempt - 1]!;
      const now = Date.now();
      if (input.deadlineAtMs !== undefined && now + waitMs > input.deadlineAtMs) {
        await input.onOutcome?.({ attempt, retries: delays.length, status, statusLabel: statusLabel(status),
          waitMs, outcome: "deadline" });
        throw failWithLastStatus(error, status);
      }
      await input.onOutcome?.({ attempt, retries: delays.length, status, statusLabel: statusLabel(status),
        waitMs, outcome: "retry" });
      await new Promise<void>((resolve) => setTimeout(resolve, waitMs));
    }
  }
}
