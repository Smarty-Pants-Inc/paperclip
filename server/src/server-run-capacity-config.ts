export function serverRunLimit(env = process.env): number | null {
  const raw = env.PAPERCLIP_SERVER_MAX_RUNNING_RUNS;
  if (raw === undefined) return null;
  const value = raw.trim();
  const limit = Number(value);
  if (!/^[0-9]+$/.test(value) || !Number.isSafeInteger(limit) || limit < 1) {
    throw new Error("PAPERCLIP_SERVER_MAX_RUNNING_RUNS must be a positive safe integer or be unset");
  }
  return limit;
}
