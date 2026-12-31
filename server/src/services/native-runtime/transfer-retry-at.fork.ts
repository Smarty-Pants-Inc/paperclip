// Fork: when a run may start again after the sandbox provider refused one of its file transfers.
import { createHash } from "node:crypto";

const FIRST_WAIT_MS = 30_000;
/** The wait doubles up to the fourth try, so no try waits longer than eight minutes on its own account. */
const DOUBLINGS = 3;
const RETRY_AFTER_LIMIT_MS = 600_000;

/**
 * At least 30 s after the first refusal, then longer each time. Runs refused together come back spread over a span as
 * long as the wait itself. The spread follows from the run and the attempt, so reading the answer again changes nothing.
 * `attempt` counts from one. `retryAfterMs` is what the provider asked for: it can only lengthen the wait, and the spread
 * comes on top of it, because every run refused together was told the same.
 * This says when, never whether: the caller owns the limit of tries.
 */
export function transferRetryAt({ failedAt, runId, attempt, retryAfterMs }: {
  failedAt: Date; runId: string; attempt: number; retryAfterMs?: number;
}): Date {
  const tries = Number.isFinite(attempt) ? Math.max(1, Math.trunc(attempt)) : 1;
  const wait = FIRST_WAIT_MS * 2 ** Math.min(tries - 1, DOUBLINGS);
  const asked = Number.isInteger(retryAfterMs) && retryAfterMs! >= 0 && retryAfterMs! <= RETRY_AFTER_LIMIT_MS ? retryAfterMs! : 0;
  const share = createHash("sha256").update(`${runId}:${tries}`).digest().readUInt32BE() / 2 ** 32;
  return new Date(failedAt.getTime() + Math.max(wait, asked) + Math.floor(share * wait));
}
