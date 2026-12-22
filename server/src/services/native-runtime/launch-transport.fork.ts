import { readEnvironmentSyncErrorDiagnostic } from "@paperclipai/plugin-sdk";
import { NativeRunnerIngressAcquisitionError } from "./native-runner-execution-driver.js";
import type { LaunchTransportFailure } from "./no-runner-launched.fork.js";
import { transferRetryAfterMs } from "./transfer-refusal.fork.js";

/**
 * Fork: a start whose own transport failed before a Runner was launched: an upload into the box, the read of the saved state
 * out of it, or the address under which the box's Runner is reached. None of them says anything about the saved conversation,
 * because nobody was asked about it. A transfer is the same write or read each time, so it is repeated where it is made. When
 * it still fails, the run ends and the conversation stays; no-runner-launched.fork.ts lets the next run go on in it.
 */
/** Three repeats, none of them sooner than the provider asks for, or begun later than a minute after the first attempt. */
export const launchTransferRepeat = { delaysMs: [2_000, 5_000, 15_000] as readonly number[], limitMs: 60_000 };

const failedTransfers = new WeakMap<Error, "upload" | "download">();

/** The transfer itself failed. A file that is missing or unsafe, a full disk, a file of this server that cannot be read, or a
 * refusal under one of our own names is an answer about what was to be transferred, and no repeat changes it. */
export function isTransferFailure(error: unknown): error is Error {
  if (!(error instanceof Error)) return false;
  const { code, syscall } = error as NodeJS.ErrnoException;
  const kind = readEnvironmentSyncErrorDiagnostic(error)?.transferFailureKind;
  return code !== "ENOSPC" && syscall === undefined && kind !== "download_missing" && kind !== "unsafe_archive"
    && !/^(?:runner|native)_(?!remote_(?:directory_)?staging_failed\b)/.test(error.message);
}

const BROKEN_CONNECTIONS = new Set(["ECONNRESET", "ECONNREFUSED", "ETIMEDOUT", "EPIPE", "ENOTFOUND", "EAI_AGAIN", "UND_ERR_CONNECT_TIMEOUT", "UND_ERR_SOCKET"]);

/** The read of the saved state was refused, which passes. Anything else may be an answer about the state itself: one that can never be
 * read again must not hold the task in its conversation. So here the refusal itself has to be on record. */
export function isRefusedRead(error: unknown): error is Error {
  if (!isTransferFailure(error)) return false;
  const refusal = readEnvironmentSyncErrorDiagnostic(error);
  // A plug-in without that record names the refused transfer in its own fixed words.
  if (!refusal) return transferRetryAfterMs(error) !== undefined;
  const { httpStatus = 0, retryAfterMs, errorCode } = refusal;
  return retryAfterMs !== undefined || httpStatus === 408 || httpStatus === 429 || httpStatus >= 500 || BROKEN_CONNECTIONS.has(errorCode);
}

/** Lets the end of the start see which transfer ended it, also through an error of ours that names it differently. */
export function noteFailedTransfer(error: Error, cause: "upload" | "download"): void {
  failedTransfers.set(error, cause);
}

export async function repeatTransfer<T>(transfer: () => Promise<T>, signal?: AbortSignal, passes = isTransferFailure): Promise<T> {
  const since = Date.now();
  for (let repeats = 0; ; repeats++) {
    try { return await transfer(); }
    catch (error) {
      const ownMs = launchTransferRepeat.delaysMs[repeats];
      const delayMs = Math.max(ownMs ?? 0, transferRetryAfterMs(error) ?? 0);
      if (ownMs === undefined || signal?.aborted || !passes(error) || Date.now() + delayMs - since > launchTransferRepeat.limitMs
        || !await waited(delayMs, signal)) throw error;
    }
  }
}

/** False when the wait was cut short: a Stop, or the run's lease is gone. */
function waited(delayMs: number, signal?: AbortSignal): Promise<boolean> {
  return new Promise(resolve => {
    const end = (whole: boolean) => { clearTimeout(timer); signal?.removeEventListener("abort", cut); resolve(whole); };
    const cut = () => end(false);
    const timer = setTimeout(end, delayMs, true);
    signal?.addEventListener("abort", cut, { once: true });
  });
}

/** Told by the failure's own type or by the transfer that threw it, never by its words. */
export function launchTransportFailure(error: unknown): LaunchTransportFailure | null {
  const pending: unknown[] = [error];
  for (let seen = 0; pending.length > 0 && seen < 16; seen++) {
    const current = pending.shift();
    if (!(current instanceof Error)) continue;
    const transfer = failedTransfers.get(current);
    if (transfer) return transfer;
    if (current instanceof NativeRunnerIngressAcquisitionError) return "address";
    if (current instanceof AggregateError) pending.push(...current.errors);
    pending.push(current.cause);
  }
  return null;
}
