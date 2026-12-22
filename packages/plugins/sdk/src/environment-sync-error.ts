import { AsyncLocalStorage } from "node:async_hooks";

/** Diagnostic evidence only. Never use this envelope to authorize cleanup or retry. */
export interface PluginEnvironmentSyncErrorDiagnostic {
  errorCode: string;
  httpStatus?: number;
  exitCode?: number;
  transferStep?: EnvironmentSyncTransferStep;
  transferFailureKind?: EnvironmentSyncTransferFailureKind;
  // Fork: how long the provider asked to wait, in milliseconds from this failure. It may only hold a retry back.
  retryAfterMs?: number;
}

const TRANSFER_STEPS = new Set([
  "sandbox_access", "sandbox_guard", "file_download", "file_finalize",
  "archive_create", "archive_download", "archive_validate", "archive_extract",
] as const);
export type EnvironmentSyncTransferStep = typeof TRANSFER_STEPS extends Set<infer T> ? T : never;
const TRANSFER_FAILURE_KINDS = new Set([
  "command_failed", "download_failed", "download_missing", "unsafe_archive",
  "listing_timeout", "listing_entry_limit", "listing_byte_limit", "listing_line_limit", "listing_stderr_limit",
] as const);
export type EnvironmentSyncTransferFailureKind = typeof TRANSFER_FAILURE_KINDS extends Set<infer T> ? T : never;
interface Capture {
  active: boolean;
  sequence: number;
  errors: WeakMap<object, { sequence: number; diagnostic: PluginEnvironmentSyncErrorDiagnostic }>;
}
const capture = new AsyncLocalStorage<Capture>();

/** Scope evidence to one outbound RPC, including its error serialization. */
export async function withEnvironmentSyncErrorCapture<T>(operation: () => Promise<T>): Promise<T> {
  const scope: Capture = { active: true, sequence: 0, errors: new WeakMap() };
  return capture.run(scope, async () => {
    try { return await operation(); }
    finally { scope.active = false; }
  });
}

/** Producer-owned evidence only; never mutate, wrap, or retain a raw cause. */
export function recordEnvironmentSyncError<T>(error: T, diagnostic: Partial<PluginEnvironmentSyncErrorDiagnostic>): T {
  const scope = capture.getStore();
  const safe = sanitize(diagnostic);
  if (scope?.active && error && typeof error === "object") {
    if (safe) scope.errors.set(error, { sequence: ++scope.sequence, diagnostic: safe });
    else scope.errors.delete(error);
  }
  return error;
}

/** A nested failing stage wins; a later attempt gets fresh attribution. */
export async function withEnvironmentSyncTransferStep<T>(step: EnvironmentSyncTransferStep, operation: () => Promise<T>): Promise<T> {
  const scope = capture.getStore();
  if (!scope?.active || !TRANSFER_STEPS.has(step)) return await operation();
  const started = scope.sequence;
  try { return await operation(); }
  catch (error) {
    if (scope.active && error && typeof error === "object") {
      const saved = scope.errors.get(error);
      const diagnostic = saved && saved.sequence > started ? saved.diagnostic : { errorCode: "unknown" };
      scope.errors.set(error, {
        sequence: ++scope.sequence, diagnostic: { ...diagnostic, transferStep: diagnostic.transferStep ?? step },
      });
    }
    throw error;
  }
}

const SCHEMA = "paperclip/environment-sync-error/v1";
// Match the host's workspace restore diagnostic allowlist. Both sides validate
// independently: plugin-supplied data must never widen the host's log surface.
const ERROR_CODES = new Set([
  "ENOENT", "EACCES", "EPERM", "ENOSPC", "EIO", "EXDEV", "ENOTDIR", "EISDIR", "ENAMETOOLONG",
  "ECONNRESET", "ECONNREFUSED", "ETIMEDOUT", "EPIPE", "ENOTFOUND", "EAI_AGAIN",
  "ABORT_ERR", "UND_ERR_CONNECT_TIMEOUT", "UND_ERR_SOCKET",
]);

function field(value: unknown, key: string): unknown {
  try { return value && typeof value === "object" ? (value as Record<string, unknown>)[key] : undefined; }
  catch { return undefined; }
}

function integer(value: unknown, minimum: number, maximum: number): number | undefined {
  return typeof value === "number" && Number.isInteger(value) && value >= minimum && value <= maximum
    ? value : undefined;
}

const ISO_TIME = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})$/;

/**
 * Fork: the wait that these fields themselves ask for, in milliseconds from now; 0 when none does. `retryAfterMs` and
 * `retryAfterSeconds` are lengths; `unavailableUntil` and `retryAt` are ISO 8601 times or a `Date`; `retryAfterAt` is
 * epoch milliseconds.
 */
function waitInFieldsMs(value: unknown, nowMs: number): number {
  const time = (at: unknown) => at instanceof Date ? at.getTime() : typeof at === "string" && ISO_TIME.test(at) ? Date.parse(at) : Number.NaN;
  const length = (of: unknown) => typeof of === "number" ? of : Number.NaN;
  const asked = [
    length(field(value, "retryAfterMs")), length(field(value, "retryAfterSeconds")) * 1000,
    time(field(value, "unavailableUntil")) - nowMs, time(field(value, "retryAt")) - nowMs, length(field(value, "retryAfterAt")) - nowMs,
  ].filter(ms => Number.isFinite(ms) && ms > 0);
  return Math.min(Math.ceil(Math.max(0, ...asked)), Number.MAX_SAFE_INTEGER);
}

/** Where an error that is no plain object, or that hides the field from a listing, keeps what lies behind it. */
const WAIT_HOLDERS = ["cause", "data", "error", "errors", "details", "diagnostic", "providerDiagnostic", "response"];

function heldValues(value: object): unknown[] {
  if (Array.isArray(value)) return value.slice(0, 32);
  let plain = false;
  try { plain = [Object.prototype, null].includes(Object.getPrototypeOf(value)); } catch { /* Read as an error is. */ }
  return [...new Set([...WAIT_HOLDERS, ...(plain ? Object.keys(value).slice(0, 64) : [])])].map(key => field(value, key));
}

/**
 * Fork: the longest wait named anywhere in an error, in milliseconds from now; undefined when none is: in its fields, its
 * causes, its data, and data within data, as each side of the plug-in boundary nests it. The one reader for the worker,
 * which sends the wait, and for the server, which obeys it. Bounded; only fields are read, never an error's text.
 */
export function readAskedWaitMs(error: unknown, nowMs = Date.now()): number | undefined {
  let longest = 0;
  const pending = [error], seen = new Set<unknown>();
  for (let next = 0; next < pending.length && seen.size < 128; next++) {
    const value = pending[next];
    if (!value || typeof value !== "object" || seen.has(value)) continue;
    seen.add(value);
    longest = Math.max(longest, waitInFieldsMs(value, nowMs));
    pending.push(...heldValues(value));
  }
  return longest || undefined;
}

function sanitize(value: unknown): PluginEnvironmentSyncErrorDiagnostic | undefined {
  const code = field(value, "errorCode");
  const errorCode = typeof code === "string" && ERROR_CODES.has(code) ? code : "unknown";
  const httpStatus = integer(field(value, "httpStatus"), 400, 599);
  const exitCode = integer(field(value, "exitCode"), 1, 255);
  const step = field(value, "transferStep");
  const kind = field(value, "transferFailureKind");
  const transferStep = typeof step === "string" && TRANSFER_STEPS.has(step as EnvironmentSyncTransferStep) ? step as EnvironmentSyncTransferStep : undefined;
  const transferFailureKind = typeof kind === "string" && TRANSFER_FAILURE_KINDS.has(kind as EnvironmentSyncTransferFailureKind) ? kind as EnvironmentSyncTransferFailureKind : undefined;
  const retryAfterMs = readAskedWaitMs(value); // Fork: a wait alone is evidence too.
  if (errorCode === "unknown" && httpStatus === undefined && exitCode === undefined && !transferStep && !transferFailureKind && retryAfterMs === undefined) return undefined; // Fork
  return { errorCode, ...(httpStatus !== undefined ? { httpStatus } : {}), ...(exitCode !== undefined ? { exitCode } : {}),
    ...(transferStep ? { transferStep } : {}), ...(transferFailureKind ? { transferFailureKind } : {}),
    ...(retryAfterMs !== undefined ? { retryAfterMs } : {}), // Fork
  };
}

/** Capture known codes and numbers, never arbitrary error data, text, or names. */
function captureDiagnostic(error: unknown): PluginEnvironmentSyncErrorDiagnostic | undefined {
  const diagnostic: PluginEnvironmentSyncErrorDiagnostic = { errorCode: "unknown" };
  const scope = capture.getStore();
  if (scope?.active && error && typeof error === "object") {
    Object.assign(diagnostic, scope.errors.get(error)?.diagnostic);
  }
  let current = error;
  // Bound nested SDK causes, including cyclic errors and throwing getters.
  for (let depth = 0; depth < 4 && current && typeof current === "object"; depth++) {
    const code = field(current, "code");
    if (diagnostic.errorCode === "unknown" && typeof code === "string" && ERROR_CODES.has(code)) diagnostic.errorCode = code;
    diagnostic.httpStatus ??= integer(field(current, "status"), 400, 599)
      ?? integer(field(current, "statusCode"), 400, 599)
      ?? integer(field(field(current, "response"), "status"), 400, 599);
    diagnostic.exitCode ??= integer(field(current, "exitCode"), 1, 255) ?? integer(code, 1, 255);
    current = field(current, "cause");
  }
  // Fork: a plug-in that names no wait sends what it always sent.
  diagnostic.retryAfterMs = Math.max(diagnostic.retryAfterMs ?? 0, readAskedWaitMs(error) ?? 0) || undefined;
  return sanitize(diagnostic);
}

/** Fork: a failed command sends no evidence but this: how long the provider asked to wait. Without such a wait, nothing. */
export function environmentExecuteErrorData(error: unknown): unknown {
  const retryAfterMs = readAskedWaitMs(error);
  return retryAfterMs === undefined ? undefined : { schema: "paperclip/environment-execute-error/v1", diagnostic: { retryAfterMs } };
}

export function environmentSyncErrorData(error: unknown): unknown {
  const diagnostic = captureDiagnostic(error);
  return diagnostic ? { schema: SCHEMA, diagnostic } : undefined;
}

/** Retain bounded evidence across an existing wrapper, without adding a raw cause. */
export function preserveEnvironmentSyncErrorDiagnostic<T>(wrapper: T, source: unknown): T {
  const diagnostic = captureDiagnostic(source);
  return recordEnvironmentSyncError(wrapper, diagnostic ?? { errorCode: "unknown" });
}

/** Revalidate the worker envelope before adapting it into host-only diagnostics. */
export function readEnvironmentSyncErrorDiagnostic(error: unknown): PluginEnvironmentSyncErrorDiagnostic | undefined {
  const data = field(error, "data");
  return field(data, "schema") === SCHEMA ? sanitize(field(data, "diagnostic")) : undefined;
}
