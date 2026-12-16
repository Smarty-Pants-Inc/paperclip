import { existsSync } from "node:fs";
import path from "node:path";

// The specs run a real server that migrates and provisions whatever database it is configured for, and that points its
// scripted agents at its own API address. So a run may use only a disposable instance: its own temp home, its own embedded
// database, its own loopback listener. This module is the one place that says what that means; the Playwright config
// applies it once for every worker, and the harness applies it again, with the instance's home, before the server is imported.

/** Variables that can point the server, its agents or its secrets at anything but the disposable instance. */
const CLEARED = [
  "DATABASE_URL", "DATABASE_MIGRATION_URL", "PAPERCLIP_DATABASE_LISTEN_URL",
  "PAPERCLIP_SECRETS_MASTER_KEY_FILE",
  "PAPERCLIP_RUNTIME_API_URL", "PAPERCLIP_PUBLIC_URL", "PAPERCLIP_AUTH_PUBLIC_BASE_URL",
  "PAPERCLIP_MANAGED_RUNTIME_PUBLIC_URL", "PAPERCLIP_ALLOWED_HOSTNAMES",
  "PAPERCLIP_BIND_HOST", "PAPERCLIP_LISTEN_PORT",
  "GH_FIXTURE_EXPOSE_DATABASE_URL",
] as const;

export const disposablePort = () => Number(process.env.GRR_PORT);

export function pinDisposableEnvironment(o: { port: number; home?: string }) {
  for (const name of CLEARED) delete process.env[name];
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
  }
}

/** Refuse, before the server starts, any setting that could name a database or a configuration other than the instance's own. */
export function assertNoExternalDatabaseConfig(home: string) {
  const set = CLEARED.filter((name) => process.env[name] !== undefined && name !== "GH_FIXTURE_EXPOSE_DATABASE_URL");
  if (set.length) throw new Error(`refusing to start: ${set.join(", ")} is set`);
  if (process.env.PAPERCLIP_DISABLE_CWD_ENV_FILE !== "true") throw new Error("refusing to start: the working directory's .env would be read");
  const config = process.env.PAPERCLIP_CONFIG;
  if (!config || path.dirname(path.resolve(config)) !== path.resolve(home)) throw new Error("refusing to start: the config path is not inside the disposable home");
  if (existsSync(config)) throw new Error("refusing to start: the disposable home already has a config file");
}
