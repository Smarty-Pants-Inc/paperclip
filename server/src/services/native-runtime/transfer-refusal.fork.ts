// Fork: timing only. A transfer failure never grants another attempt.
import { readEnvironmentSyncErrorDiagnostic } from "@paperclipai/plugin-sdk";

// Older workers gave the controller only this message, sometimes inside
// the Runner's recovery error. Zero denotes a transfer with no longer hint.
const legacyTransfer = /\bBoat (?:signed (?:upload|download) (?:failed|unavailable)|private staging upload failed\.)/;

export function transferRetryAfterMs(error: unknown): number | undefined {
  const pending = [error];
  let delay: number | undefined;
  for (let i = 0; i < 16 && pending.length; i++) {
    const current = pending.shift();
    const diagnostic = readEnvironmentSyncErrorDiagnostic(current);
    if (diagnostic) delay = Math.max(delay ?? 0, diagnostic.retryAfterMs ?? 0);
    if (!(current instanceof Error)) continue;
    // Fork: staging a pack in the same box also needs time to recover.
    if (legacyTransfer.test(current.message) || current.message === "runner_remote_provider_archive_extract_failed" ||
        current.message === "runner_remote_provider_archive_reuse_failed") delay ??= 0;
    if (current.cause !== undefined) pending.push(current.cause);
    if (current instanceof AggregateError) pending.push(...current.errors.slice(0, 16));
  }
  return delay;
}
