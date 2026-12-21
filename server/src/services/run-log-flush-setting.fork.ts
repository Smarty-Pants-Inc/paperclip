/**
 * Smarty seam: how often a streaming run's object run log publishes its tail.
 *
 * Each flush writes a segment and a head object, so a 1 s flush costs two
 * object writes per second per streaming run. PAPERCLIP_RUN_LOG_OBJECT_FLUSH_MS
 * lets an operator publish less often. Finalize, Stop, drain and shutdown still
 * flush at once, and the database keeps every event in the meantime.
 *
 * Unset keeps the store's own default. A value outside the store's accepted
 * range (1..30000 ms) or not a whole number is refused at start-up, so a typo
 * never silently changes the cadence.
 */
export const RUN_LOG_OBJECT_FLUSH_MS_ENV = "PAPERCLIP_RUN_LOG_OBJECT_FLUSH_MS";

export function runLogObjectFlushMsFromEnv(
  env: Record<string, string | undefined> = process.env,
): number | undefined {
  const raw = env[RUN_LOG_OBJECT_FLUSH_MS_ENV]?.trim();
  if (!raw) return undefined;
  const value = /^\d+$/.test(raw) ? Number(raw) : Number.NaN;
  if (!Number.isSafeInteger(value) || value < 1 || value > 30_000) {
    throw new Error(`${RUN_LOG_OBJECT_FLUSH_MS_ENV} must be a whole number of milliseconds from 1 to 30000`);
  }
  return value;
}
