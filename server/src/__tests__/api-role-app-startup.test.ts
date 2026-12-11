// test-budget:allow-standalone-db: caught RED for the api-role createApp startup crash (#1106's resolution; fixed by #1132): the app must start as role=api with its own database
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { createDb, provisionProcessWorkClaims } from "@paperclipai/db";
import { createApp } from "../app.js";
import { createPluginWorkerManager, type PluginWorkerManager } from "../services/plugin-worker-manager.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const describePostgres = support.supported ? describe : describe.skip;

// An api process owns no runs, so it keeps the upload cleanup that only it can do
// on a coordinator of its own. That coordinator must start like every other one.
describePostgres("api-role application startup", () => {
  let db: ReturnType<typeof createDb> | undefined;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let directory: string | undefined;
  let workerManager: PluginWorkerManager;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "api");
    database = await startEmbeddedPostgresTestDatabase("api-role-app-startup-");
    db = createDb(database.connectionString);
    // The server provisions this table before it creates the app.
    await provisionProcessWorkClaims(db);
    directory = await mkdtemp(join(tmpdir(), "api-role-app-startup-"));
    workerManager = createPluginWorkerManager();
  }, 90_000);

  afterAll(async () => {
    try {
      await db?.$client.end({ timeout: 1 });
      await database?.cleanup();
      if (directory) await rm(directory, { recursive: true, force: true });
    } finally {
      vi.unstubAllEnvs();
    }
  });

  it("starts, serves health and shuts down", async () => {
    const app = await createApp(db!, {
      uiMode: "none", serverPort: 0, bindHost: "127.0.0.1", allowedHostnames: ["127.0.0.1"],
      deploymentMode: "local_trusted", deploymentExposure: "private", authReady: true, companyDeletionEnabled: false,
      managedPluginAutoInstall: [], pluginWorkerManager: workerManager, serverMetricsEnabled: false,
      storageService: createStorageService(createLocalDiskStorageProvider(directory!)),
      decisionServiceOptions: { wakeOriginAgent: async () => null },
    });
    try {
      await app.locals.bundledPluginsStartup;
      const health = await request(app).get("/api/health");
      expect(health.status).toBe(200);
    } finally {
      await app.locals.paperclipShutdown?.();
    }
  }, 90_000);
});
