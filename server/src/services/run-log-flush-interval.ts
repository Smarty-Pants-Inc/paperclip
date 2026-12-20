export const RUN_LOG_FLUSH_MS_ENV = "PAPERCLIP_RUN_LOG_FLUSH_MS";
export const DEFAULT_RUN_LOG_FLUSH_MS = 1000;
export const MIN_RUN_LOG_FLUSH_MS = 1000;
export const MAX_RUN_LOG_FLUSH_MS = 10_000;

/**
 * Resolve the operator-set object run-log flush interval. Unset or empty keeps
 * the historical 1-second default. Any other value must be a whole number of
 * milliseconds in the supported range; an invalid value refuses startup and
 * names the variable.
 */
export function resolveRunLogFlushMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env[RUN_LOG_FLUSH_MS_ENV]?.trim();
  if (!raw) return DEFAULT_RUN_LOG_FLUSH_MS;
  const value = /^\d+$/.test(raw) ? Number(raw) : Number.NaN;
  if (
    !Number.isSafeInteger(value) ||
    value < MIN_RUN_LOG_FLUSH_MS ||
    value > MAX_RUN_LOG_FLUSH_MS
  ) {
    throw new Error(
      `${RUN_LOG_FLUSH_MS_ENV} must be a whole number between ${MIN_RUN_LOG_FLUSH_MS} and ${MAX_RUN_LOG_FLUSH_MS} ms; got ${JSON.stringify(raw)}`,
    );
  }
  return value;
}
