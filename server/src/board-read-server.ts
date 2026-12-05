import { createServer } from "node:http";
import { createDb, inspectMigrations, closeDedicatedDbConnections, closeLivenessDb, closeCheckpointDb, closeFileStorageDb } from "@paperclipai/db";
import type { StartedServer } from "./full-server.js";
import { loadConfig, loadCloudBootstrapConfig } from "./config.js";
import { isCloudManagedInstance } from "./services/cloud-instance.js";
import { cloudRuntimeConfigService } from "./services/cloud-runtime-config.js";
import { setCloudRuntimeConfigSnapshot } from "./services/cloud-runtime-config-snapshot.js";
import { createBoardReadApp } from "./board-read-app.js";
import { createBetterAuthInstance, deriveAuthTrustedOrigins, resolveBetterAuthSession } from "./auth/better-auth.js";
import { createStorageServiceFromConfig } from "./storage/index.js";
import { logger } from "./middleware/logger.js";

/** Defense in depth for future incidental writes, not a substitute for the allowlist. */
function readOnlyDatabaseUrl(value: string): string {
  const url = new URL(value);
  url.searchParams.set("options", `${url.searchParams.get("options") ?? ""} -c default_transaction_read_only=on`.trim());
  url.searchParams.set("application_name", `paperclip:board-read:${process.pid}`);
  return url.href;
}

export async function startBoardReadServer(): Promise<StartedServer> {
  const bootstrap = isCloudManagedInstance() ? loadCloudBootstrapConfig() : loadConfig();
  if (!bootstrap.databaseUrl) throw new Error("board-read requires an existing external DATABASE_URL; start the full process first");
  const databaseUrl = readOnlyDatabaseUrl(bootstrap.databaseUrl);
  // inspectMigrations only SELECTs. Never call ensure/apply/reconcile here.
  const state = await inspectMigrations(readOnlyDatabaseUrl(bootstrap.databaseMigrationUrl ?? bootstrap.databaseUrl));
  if (state.status !== "upToDate") throw new Error("board-read requires an up-to-date schema; run migrations on the full process");
  const applicationName = `paperclip:board-read:${process.pid}`;
  const db = createDb(databaseUrl, { applicationName });
  const closeDatabase = async () => {
    await Promise.all([
      closeDedicatedDbConnections(db, 5), closeLivenessDb(db, 5),
      closeCheckpointDb(db, 5), closeFileStorageDb(db, 5),
    ]);
    await db.$client.end({ timeout: 5 });
  };
  try {
    const [connection] = await db.$client<{ read_only: string }[]>`SELECT current_setting('default_transaction_read_only') AS read_only`;
    if (connection?.read_only !== "on") throw new Error("board-read requires read-only database connections");
    if (isCloudManagedInstance()) {
      // Hydrate an existing snapshot only. Never migrate, seed or repair it.
      const snapshot = await cloudRuntimeConfigService(db).inspectStored();
      if (!snapshot) throw new Error("board-read requires existing cloud runtime configuration; start the full process first");
      setCloudRuntimeConfigSnapshot(snapshot);
    }
    const config = "deploymentMode" in bootstrap ? bootstrap : loadConfig();
    const trustedOrigins = Array.from(new Set([
      ...deriveAuthTrustedOrigins(config, { listenPort: config.port }),
      ...(process.env.BETTER_AUTH_TRUSTED_ORIGINS ?? "").split(",").map(value => value.trim()).filter(Boolean),
    ]));
    const auth = config.deploymentMode === "authenticated"
      ? createBetterAuthInstance(db, config, trustedOrigins, { readOnly: true }) : null;
    const app = createBoardReadApp(db, config, createStorageServiceFromConfig(config),
      auth ? req => resolveBetterAuthSession(auth, req) : undefined);
    // Not createPaperclipHttpServer: no runner/plugin/terminal/live-event hooks.
    const server = createServer(app);
    server.on("upgrade", (_req, socket) => {
      socket.end("HTTP/1.1 404 Not Found\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
    });
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(config.port, config.host, () => { server.off("error", reject); resolve(); });
    });
    let shutdownPromise: Promise<void> | undefined;
    const onSignal = () => { void shutdown().catch(err => { logger.error({ err }, "board-read shutdown failed"); process.exitCode = 1; }); };
    const shutdown = (): Promise<void> => shutdownPromise ??= (async () => {
      process.off("SIGINT", onSignal);
      process.off("SIGTERM", onSignal);
      await new Promise<void>((resolve, reject) => server.close(err => err ? reject(err) : resolve()));
      await closeDatabase();
    })();
    process.on("SIGINT", onSignal);
    process.on("SIGTERM", onSignal);
    const host = config.host;
    const apiUrl = `http://${host.includes(":") ? `[${host}]` : host}:${config.port}/api`;
    logger.info({ role: "board-read", host, port: config.port, applicationName, readOnlyDatabase: true, workers: 0, controllerLease: false, ingress: false }, "Board-read API listening");
    return { server, host, listenPort: config.port, apiUrl, databaseUrl: bootstrap.databaseUrl, shutdown };
  } catch (err) {
    await closeDatabase();
    throw err;
  }
}
