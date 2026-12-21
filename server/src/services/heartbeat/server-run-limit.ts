// Fork: one stored runtime server-wide running-runs limit, read by every server role.
import { instanceSettings, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import { readThroughInstanceSettings } from "../instance-settings-cache.js";

export const SERVER_MAX_RUNNING_RUNS_ENV = "PAPERCLIP_SERVER_MAX_RUNNING_RUNS";
export const SERVER_MAX_RUNNING_RUNS_SETTING = "serverMaxRunningRuns";
// Stored reads use the instance-settings read-through cache: 2 s TTL
// (INSTANCE_SETTINGS_CACHE_TTL_MS), invalidated at once on a local write and
// by the database work notification when another process writes.
const DEFAULT_INSTANCE_SETTINGS_SINGLETON_KEY = "default";

export function envServerRunLimit(env: Record<string, string | undefined> = process.env): number | null {
  const value = env[SERVER_MAX_RUNNING_RUNS_ENV];
  if (value === undefined) return null;
  const limit = Number(value);
  if (/[^0-9]/.test(value) || !Number.isSafeInteger(limit) || limit < 1)
    throw new Error(`${SERVER_MAX_RUNNING_RUNS_ENV} must be a positive safe decimal integer or unset.`);
  if (env.HEARTBEAT_SCHEDULER_ENABLED === "false")
    throw new Error(`${SERVER_MAX_RUNNING_RUNS_ENV} requires the heartbeat scheduler; enable it or unset the limit.`);
  return limit;
}

function isReadableDb(db: unknown): db is Pick<Db, "select"> {
  return Boolean(db && typeof (db as { select?: unknown }).select === "function");
}

function parseStoredServerRunLimit(general: unknown): number | null {
  if (!general || typeof general !== "object" || Array.isArray(general)) return null;
  const raw = (general as Record<string, unknown>)[SERVER_MAX_RUNNING_RUNS_SETTING];
  if (raw === undefined || raw === null) return null;
  if (typeof raw === "number" && Number.isSafeInteger(raw) && raw >= 1) return raw;
  throw new Error(`instance_settings.general.${SERVER_MAX_RUNNING_RUNS_SETTING} must be a positive safe integer or null.`);
}

/**
 * Fork: one runtime server-wide running-runs limit shared by every server role.
 * Reads the instance settings row through the 2 s read-through cache (fresh in
 * a transaction); an unset stored value falls back to the environment default.
 */
export async function serverRunLimit(db?: unknown): Promise<number | null> {
  if (!isReadableDb(db)) return envServerRunLimit();
  const stored = await readThroughInstanceSettings(db, async () => {
    const [row] = await db
      .select({ general: instanceSettings.general })
      .from(instanceSettings)
      .where(eq(instanceSettings.singletonKey, DEFAULT_INSTANCE_SETTINGS_SINGLETON_KEY));
    return parseStoredServerRunLimit(row?.general);
  }, { clone: false });
  return stored ?? envServerRunLimit();
}
