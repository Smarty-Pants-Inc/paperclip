// Dispatch notifications need the limit without loading admission and its issue-service dependencies.
export function serverRunLimit(): number | null {
  const value = process.env.PAPERCLIP_SERVER_MAX_RUNNING_RUNS;
  if (value === undefined) return null;
  const limit = Number(value);
  if (/[^0-9]/.test(value) || !Number.isSafeInteger(limit) || limit < 1)
    throw new Error("PAPERCLIP_SERVER_MAX_RUNNING_RUNS must be a positive safe decimal integer or unset.");
  if (process.env.HEARTBEAT_SCHEDULER_ENABLED === "false")
    throw new Error("PAPERCLIP_SERVER_MAX_RUNNING_RUNS requires the heartbeat scheduler; enable it or unset the limit.");
  return limit + 1;
}
