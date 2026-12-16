import { existsSync } from "node:fs";
import path from "node:path";

// The specs run a real server that migrates and provisions whatever database it is configured for, that prunes backups and
// old directories it finds, and that points its scripted agents at its own API address. So a run may use only a disposable
// instance: its own temp home, its own embedded database, its own loopback listener. This module is the one place that says
// what that means; the Playwright config applies it once for every worker, and the harness applies it again, with the
// instance's home, before the server is imported.

/** Variables that can point the server, its agents or its secrets at anything but the disposable instance. */
const CLEARED = [
  "DATABASE_URL", "DATABASE_MIGRATION_URL", "PAPERCLIP_DATABASE_LISTEN_URL",
  "PAPERCLIP_SECRETS_MASTER_KEY_FILE",
  "PAPERCLIP_RUNTIME_API_URL", "PAPERCLIP_PUBLIC_URL", "PAPERCLIP_AUTH_PUBLIC_BASE_URL",
  "PAPERCLIP_MANAGED_RUNTIME_PUBLIC_URL", "PAPERCLIP_ALLOWED_HOSTNAMES",
  "PAPERCLIP_BIND_HOST", "PAPERCLIP_LISTEN_PORT",
  // Stores and roots the server would otherwise take from the real environment.
  "PAPERCLIP_INSTANCE_ROOT", "PAPERCLIP_AUTH_STORE", "PAPERCLIP_CROSS_PROCESS_DIRECT_DATABASE_ENDPOINTS",
  "PAPERCLIP_RUN_SCRATCH_DIR", "PAPERCLIP_PROCESS_SESSION_DIR", "PAPERCLIP_BRIDGE_QUEUE_DIR",
  "PAPERCLIP_BACKUP_WORKER_DIRECTORY", "PAPERCLIP_OPENCODE_RUNTIME_DIR", "PAPERCLIP_LOG_DIR",
  "GH_FIXTURE_EXPOSE_DATABASE_URL",
] as const;

/**
 * Background jobs that back up, prune, expire, migrate or re-home files and rows they find by name or age, not by instance.
 * A disposable run switches each one off, and every dry-run flag on. (A job that is on by default is on in the real
 * environment too: nothing here may depend on the environment's value.)
 */
const DISABLED_JOBS = [
  "PAPERCLIP_DB_BACKUP_ENABLED", "PAPERCLIP_DB_BACKUP_IDLE_CHECKPOINT_ENABLED",
  "PAPERCLIP_TASK_DIRECTORY_RETENTION_ENABLED", "PAPERCLIP_SKILL_VERSION_RETENTION_ENABLED",
  "PAPERCLIP_NATIVE_WORKSPACE_SYNC_RETENTION_ENABLED", "PAPERCLIP_NATIVE_HARNESS_BACKUP_EXPIRATION_ENABLED",
  "PAPERCLIP_GIT_CACHE_EXPIRATION_ENABLED", "PAPERCLIP_GIT_BASE_EXPIRATION_ENABLED",
  "PAPERCLIP_NESTED_CLONE_MIGRATION_ENABLED", "PAPERCLIP_ISOLATED_SOURCE_REHOME_ENABLED",
] as const;
const DRY_RUN_JOBS = [
  "PAPERCLIP_TASK_DIRECTORY_RETENTION_DRY_RUN", "PAPERCLIP_SKILL_VERSION_RETENTION_DRY_RUN",
  "PAPERCLIP_NATIVE_WORKSPACE_SYNC_RETENTION_DRY_RUN", "PAPERCLIP_NATIVE_HARNESS_BACKUP_EXPIRATION_DRY_RUN",
  "PAPERCLIP_GIT_CACHE_EXPIRATION_DRY_RUN", "PAPERCLIP_NESTED_CLONE_MIGRATION_DRY_RUN", "PAPERCLIP_ISOLATED_SOURCE_REHOME_DRY_RUN",
] as const;

/** Directories and files the server writes, prunes or reads as real data when they are not given: each is pinned inside the home. */
const PINNED_IN_HOME = {
  PAPERCLIP_DB_BACKUP_DIR: "db-backups",
  PAPERCLIP_DB_BACKUP_ALERT_FILE: "db-backup-alert.json",
  PAPERCLIP_WORKTREES_DIR: "worktrees",
  PAPERCLIP_OPENCODE_STORAGE_DIR: "opencode-storage",
} as const;

export const disposablePort = () => Number(process.env.GRR_PORT);

export function pinDisposableEnvironment(o: { port: number; home?: string }) {
  for (const name of CLEARED) delete process.env[name];
  for (const name of DISABLED_JOBS) process.env[name] = "false";
  for (const name of DRY_RUN_JOBS) process.env[name] = "true";
  // A checkout's own `.env` is the documented local-Postgres setup: the server loads it at import and would fill the
  // variables above back in. Never read it.
  process.env.PAPERCLIP_DISABLE_CWD_ENV_FILE = "true";
  process.env.GRR_PORT = String(o.port);
  process.env.PORT = String(o.port);
  process.env.HOST = "127.0.0.1";
  process.env.PAPERCLIP_BIND = "loopback";
  process.env.PAPERCLIP_DEPLOYMENT_MODE = "local_trusted";
  process.env.PAPERCLIP_DEPLOYMENT_EXPOSURE = "private";
  process.env.PAPERCLIP_AUTH_BASE_URL_MODE = "auto";
  process.env.PAPERCLIP_OPEN_ON_LISTEN = "false";
  // The address the server hands its scripted agents is this instance's own listener, as the stock e2e config does.
  process.env.PAPERCLIP_API_URL = `http://127.0.0.1:${o.port}`;
  if (o.home) {
    // A config path that does not exist, inside the instance's home: no `.paperclip/config.json` of the worktree is found.
    process.env.PAPERCLIP_HOME = o.home;
    process.env.PAPERCLIP_CONFIG = path.join(o.home, "config.json");
    process.env.PAPERCLIP_INSTANCE_ID = "grr-fixture";
    for (const [name, leaf] of Object.entries(PINNED_IN_HOME)) process.env[name] = path.join(o.home, leaf);
  } else {
    for (const name of Object.keys(PINNED_IN_HOME)) delete process.env[name];
  }
}

const inside = (home: string, p: string | undefined) => !!p && path.resolve(p).startsWith(path.resolve(home) + path.sep);

/** Refuse, before the server starts, any setting that could name a database, a configuration or a store other than the instance's own. */
export function assertNoExternalDatabaseConfig(home: string) {
  const set = CLEARED.filter((name) => process.env[name] !== undefined && name !== "GH_FIXTURE_EXPOSE_DATABASE_URL");
  if (set.length) throw new Error(`refusing to start: ${set.join(", ")} is set`);
  if (process.env.PAPERCLIP_DISABLE_CWD_ENV_FILE !== "true") throw new Error("refusing to start: the working directory's .env would be read");
  const on = DISABLED_JOBS.filter((name) => process.env[name] !== "false");
  if (on.length) throw new Error(`refusing to start: ${on.join(", ")} is not switched off`);
  const live = DRY_RUN_JOBS.filter((name) => process.env[name] !== "true");
  if (live.length) throw new Error(`refusing to start: ${live.join(", ")} is not a dry run`);
  const outside = Object.keys(PINNED_IN_HOME).filter((name) => !inside(home, process.env[name]));
  if (outside.length) throw new Error(`refusing to start: ${outside.join(", ")} is not inside the disposable home`);
  const config = process.env.PAPERCLIP_CONFIG;
  if (!config || path.dirname(path.resolve(config)) !== path.resolve(home)) throw new Error("refusing to start: the config path is not inside the disposable home");
  if (existsSync(config)) throw new Error("refusing to start: the disposable home already has a config file");
}
