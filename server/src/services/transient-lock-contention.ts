export const TRANSIENT_LOCK_CONTENTION_CODES: ReadonlySet<string> = new Set(["55P03", "40P01", "40001"]);

export function postgresErrorCode(error: unknown): string | null {
  for (let value = error, depth = 0; value && typeof value === "object" && depth < 4; depth += 1) {
    const code = (value as { code?: unknown }).code;
    if (typeof code === "string" && /^[0-9A-Z]{5}$/.test(code)) return code;
    value = (value as { cause?: unknown }).cause;
  }
  return null;
}

export function isTransientLockContention(error: unknown): boolean {
  const code = postgresErrorCode(error);
  return code !== null && TRANSIENT_LOCK_CONTENTION_CODES.has(code);
}

const rolledBack = new WeakMap<object, { nothingKept?: boolean }>();
/** Fork: names an error that ended a whole transaction before its commit, so that a caller further out can tell it from the
 * same error of a later step, whose work is already saved. */
export function markRolledBack(error: unknown, how: { nothingKept?: boolean } = {}): void {
  if (error && typeof error === "object") rolledBack.set(error, how);
}

/** Fork: PostgreSQL chose the marked transaction as the victim of a deadlock or a serialization conflict, or a row it needed
 * stayed busy for longer than it may wait, or the admission itself took everything back. */
export function isRolledBackVictim(error: unknown): boolean {
  const marked = error && typeof error === "object" ? rolledBack.get(error) : undefined;
  if (!marked) return false;
  const code = postgresErrorCode(error);
  return code === "40P01" || code === "40001" || marked.nothingKept === true;
}

/** Replay a COMPLETE transaction once, only when PostgreSQL proves it rolled
 * back as a deadlock victim. Never retry uncertain commits or just a statement
 * inside an aborted transaction. Both competing configuration saves may lose. */
export function retryDeadlockedTransactionOnce<T>(transaction: () => Promise<T>): Promise<T> {
  return retryTransientLockContention(transaction, 2, { shouldRetry: error => postgresErrorCode(error) === "40P01" });
}

export async function retryTransientLockContention<T>(
  write: () => Promise<T>,
  attempts = 5,
  options: { shouldRetry?: (error: unknown) => boolean; backoffMs?: (attempt: number) => number } = {},
): Promise<T> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await write();
    } catch (error) {
      if (attempt >= attempts || !(options.shouldRetry ?? isTransientLockContention)(error)) throw error;
      await new Promise(resolve => setTimeout(resolve, options.backoffMs?.(attempt) ?? 100 * attempt));
    }
  }
}

export const DEADLOCK_DETECTED_CODE = "40P01";

/**
 * Runs a whole transaction again when PostgreSQL chose it as a deadlock victim.
 * The victim's transaction rolled back completely, so the next attempt starts
 * from committed state. The caller must reset any in-memory state that an
 * attempt changes; `attempt` starts at 1. Other errors are not retried.
 */
export async function retryDeadlockVictim<T>(transaction: (attempt: number) => Promise<T>, attempts = 3): Promise<T> {
  for (let attempt = 1; ; attempt += 1) {
    try {
      return await transaction(attempt);
    } catch (error) {
      if (attempt >= attempts || postgresErrorCode(error) !== DEADLOCK_DETECTED_CODE) throw error;
      await new Promise(resolve => setTimeout(resolve, 50 * attempt + Math.floor(Math.random() * 50)));
    }
  }
}
