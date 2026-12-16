import { existsSync, mkdtempSync, realpathSync, statSync } from "node:fs";
import { tmpdir } from "node:os";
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
  "PAPERCLIP_BACKUP_WORKER_DIRECTORY", "PAPERCLIP_LOG_DIR",
  "PAPERCLIP_PROVIDER_TRACE_PATH", "PAPERCLIP_GITHUB_LAUNCHER_DIR",
  // With either set, the Runner uses a prepared or the host user's own home (preconfigured-home.ts) instead of a per-run
  // private one under its own state root, so a model writer would read and write the host's tool homes.
  "PAPERCLIP_RUNNER_HOME_MODE", "PAPERCLIP_RUNNER_PREPARED_HARNESS_HOME",
  "GH_FIXTURE_EXPOSE_DATABASE_URL",
  // Object stores and the credentials that would reach one: run logs mirror to S3 when a bucket is set, and the storage
  // provider can be switched to S3 from the environment. Neither may be reachable.
  "RUN_LOG_S3_BUCKET", "RUN_LOG_S3_REGION", "RUN_LOG_S3_PREFIX", "RUN_LOG_S3_ENDPOINT", "RUN_LOG_S3_FORCE_PATH_STYLE",
  "RUN_LOG_S3_INFLIGHT_MIRROR_SECONDS",
  "PAPERCLIP_STORAGE_S3_BUCKET", "PAPERCLIP_STORAGE_S3_REGION", "PAPERCLIP_STORAGE_S3_ENDPOINT", "PAPERCLIP_STORAGE_S3_PREFIX",
  "PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE",
  "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN", "AWS_PROFILE", "AWS_DEFAULT_PROFILE",
  "AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ROLE_ARN",
  "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
  // Telemetry and error reporting: nothing is sent anywhere. (The two switches that turn it off are set below; the OTEL_ and
  // SENTRY_ families are cleared by prefix.)
  "PAPERCLIP_TELEMETRY_ENDPOINT", "PAPERCLIP_TELEMETRY_BACKEND_URL", "PAPERCLIP_TELEMETRY_BACKEND_TOKEN",
  "PAPERCLIP_FEEDBACK_EXPORT_BACKEND_URL", "PAPERCLIP_FEEDBACK_EXPORT_BACKEND_TOKEN",
  // Playwright overwrites this file with its last-run summary when it is set.
  "PLAYWRIGHT_LAST_RUN_OUTPUT_FILE",
] as const;
const CLEARED_PREFIXES = ["OTEL_", "SENTRY_"] as const;
const clearedByPrefix = () => Object.keys(process.env).filter((name) => CLEARED_PREFIXES.some((p) => name.startsWith(p)));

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
  RUN_LOG_BASE_PATH: "run-logs",
  // Every workspace operation's finalization appends <base>/<company>/<operation>.ndjson, with or without a Runner.
  WORKSPACE_OPERATION_LOG_BASE_PATH: "workspace-operation-logs",
  PAPERCLIP_STORAGE_LOCAL_DIR: "storage",
  // The native Runner's writable state: its durable sessions and the harness state it keeps per run (the server derives
  // the first from the instance root when it is not given; the runner takes the second from the environment). A spec that
  // starts a real Runner writes only here.
  PAPERCLIP_RUNNER_STATE_DIR: "runner-state",
  PAPERCLIP_RUNNER_HARNESS_STATE_DIR: "runner-harness-state",
  PAPERCLIP_OPENCODE_RUNTIME_DIR: "opencode-runtime",
} as const;

export const disposablePort = () => Number(process.env.GRR_PORT);

/**
 * The GitHub fixture opens its request log when it is preloaded, before the harness knows the instance's home, from
 * GH_FIXTURE_LOG or else from $PAPERCLIP_HOME/github-requests.jsonl. So an inherited value of either would make every
 * simulated request append to a real file. The first pass (the Playwright parent, before any worker is forked) drops both
 * and gives the fixture a private log in a fresh temp directory; the workers inherit that.
 */
function pinFixtureLog() {
  // The marker is the log's own path, and it counts only if that file's directory is one this user made privately (owned by
  // this user, closed to group and others, named as below): an inherited marker or a look-alike name is not trusted.
  if (process.env.GRR_FIXTURE_LOG_PINNED && process.env.GRR_FIXTURE_LOG_PINNED === process.env.GH_FIXTURE_LOG && isPrivateFixtureLog(process.env.GH_FIXTURE_LOG)) return;
  delete process.env.PAPERCLIP_HOME;
  delete process.env.GH_FIXTURE_LOG;
  const dir = realpathSync(mkdtempSync(path.join(tmpdir(), "grr-fixture-log-")));
  process.env.GH_FIXTURE_LOG = path.join(dir, "github-requests.jsonl");
  process.env.GRR_FIXTURE_LOG_PINNED = process.env.GH_FIXTURE_LOG;
}

function isPrivateFixtureLog(log: string | undefined) {
  if (!log) return false;
  const dir = path.dirname(log);
  if (!path.basename(dir).startsWith("grr-fixture-log-") || path.basename(log) !== "github-requests.jsonl") return false;
  try {
    if (realpathSync(dir) !== dir || !inside(realpathSync(tmpdir()), log)) return false;
    const st = statSync(dir);
    return st.isDirectory() && st.uid === process.getuid?.() && (st.mode & 0o077) === 0;
  } catch {
    return false;
  }
}

export function pinDisposableEnvironment(o: { port: number; home?: string }) {
  pinFixtureLog();
  for (const name of [...CLEARED, ...clearedByPrefix()]) delete process.env[name];
  // No telemetry (both documented switches), and no Vite dev middleware: it would start a bundler whose optimizer removes
  // stale files from a cache directory that is not the instance's.
  process.env.PAPERCLIP_TELEMETRY_DISABLED = "1";
  process.env.DO_NOT_TRACK = "1";
  process.env.PAPERCLIP_UI_DEV_MIDDLEWARE = "false";
  // Local-disk storage, always (the provider may otherwise be switched to S3 from the environment).
  process.env.PAPERCLIP_STORAGE_PROVIDER = "local_disk";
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

/**
 * A spec that starts a real Runner and a model calls this first: it refuses, by name, unless the Runner's writable state is
 * inside the instance's own home. The environment is pinned for every run, so this fails only if something changed it.
 */
export function assertRunnerStateInsideHome(home: string) {
  const outside = ["PAPERCLIP_RUNNER_STATE_DIR", "PAPERCLIP_RUNNER_HARNESS_STATE_DIR", "PAPERCLIP_OPENCODE_RUNTIME_DIR"]
    .filter((name) => !inside(home, process.env[name]));
  if (outside.length) throw new Error(`refusing to start a Runner: ${outside.join(", ")} is not inside the disposable home`);
}

/** Refuse, before the server starts, any setting that could name a database, a configuration or a store other than the instance's own. */
export function assertNoExternalDatabaseConfig(home: string) {
  const set = [...CLEARED, ...clearedByPrefix()].filter((name) => process.env[name] !== undefined && name !== "GH_FIXTURE_EXPOSE_DATABASE_URL");
  if (set.length) throw new Error(`refusing to start: ${set.join(", ")} is set`);
  if (process.env.PAPERCLIP_DISABLE_CWD_ENV_FILE !== "true") throw new Error("refusing to start: the working directory's .env would be read");
  const on = DISABLED_JOBS.filter((name) => process.env[name] !== "false");
  if (on.length) throw new Error(`refusing to start: ${on.join(", ")} is not switched off`);
  const live = DRY_RUN_JOBS.filter((name) => process.env[name] !== "true");
  if (live.length) throw new Error(`refusing to start: ${live.join(", ")} is not a dry run`);
  if (process.env.PAPERCLIP_STORAGE_PROVIDER !== "local_disk") throw new Error("refusing to start: the storage provider is not local_disk");
  if (process.env.PAPERCLIP_TELEMETRY_DISABLED !== "1" || process.env.DO_NOT_TRACK !== "1") throw new Error("refusing to start: telemetry is not switched off");
  if (process.env.PAPERCLIP_UI_DEV_MIDDLEWARE !== "false") throw new Error("refusing to start: the UI dev middleware is not switched off");
  if (!isPrivateFixtureLog(process.env.GH_FIXTURE_LOG))
    throw new Error("refusing to start: the GitHub fixture's request log is not a private file made for this run");
  const outside = Object.keys(PINNED_IN_HOME).filter((name) => !inside(home, process.env[name]));
  if (outside.length) throw new Error(`refusing to start: ${outside.join(", ")} is not inside the disposable home`);
  const config = process.env.PAPERCLIP_CONFIG;
  if (!config || path.dirname(path.resolve(config)) !== path.resolve(home)) throw new Error("refusing to start: the config path is not inside the disposable home");
  if (existsSync(config)) throw new Error("refusing to start: the disposable home already has a config file");
}
