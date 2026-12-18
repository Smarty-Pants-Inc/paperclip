// test-budget:allow-standalone-db: The standalone control needs a database where split-process claims have never been provisioned.
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  controllerInstances, createDb, pluginJobRuns, pluginJobs, plugins, processWorkClaims, provisionProcessWorkClaims,
} from "@paperclipai/db";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { createPluginJobScheduler } from "../services/plugin-job-scheduler.js";
import { pluginJobStore } from "../services/plugin-job-store.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { recordProcessWorkClaim, releaseProcessWorkClaim } from "../services/process-work-claims.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
// The SDK in a source checkout imports workspace TypeScript, even from its built entrypoint.
const execArgv = ["--import", new URL("../../node_modules/tsx/dist/loader.mjs", import.meta.url).href];
const schedule = "0 0 1 1 *";
const manifest: PaperclipPluginManifestV1 = {
  id: "test.job-mode", apiVersion: 1, version: "1.0.0", displayName: "Job mode change", description: "Job mode change",
  author: "Paperclip", categories: ["automation"], capabilities: ["jobs.schedule"], entrypoints: { worker: "worker.mjs" },
  jobs: [{ jobKey: "record", displayName: "Record", schedule }],
};

(support.supported ? describe : describe.skip)("plugin job scheduling across a process mode change", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, directory: string, effects: string;
  const pluginId = randomUUID();
  const workerManager = createPluginWorkerManager();
  const old = new Date(Date.now() - 60 * 60_000);
  const due = new Date(old.getTime() - 1_000);
  let jobId: string;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("plugin-job-mode-");
    db = createDb(database.connectionString);
    directory = await mkdtemp(join(tmpdir(), "job-mode-"));
    effects = join(directory, "effects");
    const entrypointPath = join(directory, "worker.mjs");
    const sdk = pathToFileURL(join(import.meta.dirname, "../../../packages/plugins/sdk/dist/index.js")).href;
    await writeFile(entrypointPath, `
      import { appendFile } from "node:fs/promises";
      import { definePlugin, runWorker } from ${JSON.stringify(sdk)};
      runWorker(definePlugin({ async setup(ctx) {
        ctx.jobs.register("record", job => appendFile(${JSON.stringify(effects)}, job.runId + "\\n"));
      } }), import.meta.url);
    `);
    await workerManager.startWorker(pluginId, { entrypointPath, execArgv, manifest, config: {}, apiVersion: 1, autoRestart: false,
      instanceInfo: { instanceId: "test", hostVersion: "1.0.0" }, hostHandlers: {} });
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: manifest.id,
      version: manifest.version, manifestJson: manifest, status: "ready" });
  }, 90_000);
  afterAll(async () => {
    await workerManager.stopAll();
    await database?.cleanup();
    if (directory) await rm(directory, { recursive: true, force: true });
  });
  beforeEach(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    vi.stubEnv("PAPERCLIP_EPHEMERAL_SERVER", "false");
    jobId = randomUUID();
    await writeFile(effects, "");
    await db.insert(pluginJobs).values({ id: jobId, pluginId, jobKey: "record", schedule, nextRunAt: due });
  });
  afterEach(async () => {
    vi.unstubAllEnvs();
    await db.delete(pluginJobs).where(eq(pluginJobs.id, jobId));
  });

  // Drive each scheduler explicitly. Separate pools compete for the same saved occurrence.
  async function reconcile() {
    const client = createDb(database.connectionString);
    const coordinator = createDeliveryWorkCoordinator({ owner: client, enabled: false, canRun: () => true, onError: error => { throw error; } });
    const scheduler = createPluginJobScheduler({ db: client, jobStore: pluginJobStore(client), workerManager });
    try {
      await scheduler.start(coordinator);
      await scheduler.tick();
      await scheduler.stop();
    } finally {
      await coordinator.stop();
      await client.$client.end();
    }
  }
  const runs = () => db.select().from(pluginJobRuns).where(eq(pluginJobRuns.jobId, jobId));
  const claims = (id: string) => db.select().from(processWorkClaims).where(eq(processWorkClaims.pluginJobRunId, id));
  const next = async () => (await pluginJobStore(db).getJobById(jobId))!.nextRunAt;
  async function owner() {
    await provisionProcessWorkClaims(db);
    const child = fork(join(import.meta.dirname, "helpers/plugin-job-owner.ts"), [jobId, pluginId, effects], {
      execArgv, env: { ...process.env, JOB_TEST_DATABASE_URL: database.connectionString,
        PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller" },
    });
    const exit = once(child, "exit");
    const id = await Promise.race([once(child, "message").then(([id]) => String(id)),
      exit.then(([code]) => { throw new Error(`Owner exited before claiming: ${code}`); })]);
    const [claim] = await claims(id);
    const stop = async () => {
      if (child.connected) child.disconnect();
      expect((await exit)[0]).toBe(0);
    };
    if (!claim || claim.pid !== child.pid) {
      await stop();
      throw new Error("The separate boot did not own this claim");
    }
    return { id, claim, stop };
  }

  it("keeps standalone recovery and dispatch working without a claim table", async () => {
    const [row] = await db.execute(sql`select to_regclass('process_work_claims') is null as absent`);
    expect(row?.absent).toBe(true);
    const id = randomUUID();
    await db.insert(pluginJobRuns).values({ id, jobId, pluginId, trigger: "manual", status: "running", startedAt: old, createdAt: old });
    await reconcile();
    const history = await runs();
    expect(history.find(run => run.id === id)?.status).toBe("failed");
    const fresh = history.find(run => run.id !== id);
    expect(fresh).toMatchObject({ status: "succeeded", logs: [expect.stringMatching(/^\[controller:/)] });
    expect(await readFile(effects, "utf8")).toBe(`${fresh!.id}\n`);
  });

  it("leaves a live split owner and even an expired but unfenced claim alone in standalone mode", async () => {
    const held = await owner();
    try {
      await db.update(pluginJobRuns).set({ createdAt: old, startedAt: old }).where(eq(pluginJobRuns.id, held.id));
      for (const expired of [false, true]) {
        if (expired) await db.update(controllerInstances).set({ leaseExpiresAt: old }).where(eq(controllerInstances.bootId, held.claim.bootId));
        await Promise.all([reconcile(), reconcile()]);
        expect(await runs()).toMatchObject([{ id: held.id, status: "running" }]);
        expect(await claims(held.id)).toEqual([held.claim]);
        expect(await next()).toEqual(due);
        expect(await readFile(effects, "utf8")).toBe(`${held.id}\n`);
      }
    } finally { await held.stop(); }
  }, 30_000);

  it("two standalone reconcilers settle a stopped split owner without replaying its scheduled effect", async () => {
    const held = await owner();
    await held.stop();
    await Promise.all([reconcile(), reconcile()]);
    await reconcile();
    expect(await runs()).toMatchObject([{ id: held.id, status: "failed", error: expect.stringContaining("Effects may have occurred") }]);
    expect(await claims(held.id)).toEqual([]);
    expect((await next())!.getTime()).toBeGreaterThan(Date.now());
    expect(await readFile(effects, "utf8")).toBe(`${held.id}\n`);
  }, 30_000);

  it("does not replay a DB-due tick when the split owner's wall clock was behind it", async () => {
    const [job] = await db.update(pluginJobs).set({ nextRunAt: sql`clock_timestamp()` })
      .where(eq(pluginJobs.id, jobId)).returning();
    const tick = job!.nextRunAt!;
    const held = await owner();
    await held.stop();
    const [run] = await db.update(pluginJobRuns).set({ startedAt: new Date(tick.getTime() - 200) })
      .where(eq(pluginJobRuns.id, held.id)).returning();
    expect(run!.startedAt!.getTime()).toBeLessThan(tick.getTime());
    expect(run!.createdAt.getTime()).toBeGreaterThanOrEqual(tick.getTime());
    await Promise.all([reconcile(), reconcile()]);
    await reconcile();
    expect(await readFile(effects, "utf8")).toBe(`${held.id}\n`);
    expect(await runs()).toMatchObject([{ id: held.id, status: "failed" }]);
    expect(await claims(held.id)).toEqual([]);
    expect((await next())!.getTime()).toBeGreaterThan(tick.getTime());
  }, 30_000);

  it("preserves a replacement schedule even when the old owner's clock was ahead", async () => {
    const held = await owner();
    await held.stop();
    const replacement = new Date(Date.now() + 60 * 60_000);
    await db.update(pluginJobs).set({ schedule: "0 12 * * *", nextRunAt: replacement }).where(eq(pluginJobs.id, jobId));
    await db.update(pluginJobRuns).set({ startedAt: new Date(replacement.getTime() + 200) }).where(eq(pluginJobRuns.id, held.id));
    await reconcile();
    expect(await next()).toEqual(replacement);
    expect(await runs()).toMatchObject([{ id: held.id, status: "failed" }]);
    expect(await readFile(effects, "utf8")).toBe(`${held.id}\n`);
  }, 30_000);

  it("does not overwrite a replacement taking the stopped boot's claim during recovery", async () => {
    const held = await owner();
    await held.stop();
    const replacement = randomUUID();
    const work = { pluginJobRunId: held.id };
    await db.transaction(async tx => {
      const connection = tx as unknown as typeof db;
      expect(await releaseProcessWorkClaim(connection, work, held.claim.id)).toBe(true);
      // The scanner still sees the stopped owner's claim. It must yield rather
      // than wait for this transaction while holding the run row we need.
      await reconcile();
      await recordProcessWorkClaim(connection, work, replacement);
    });
    await reconcile();
    expect(await claims(held.id)).toMatchObject([{ id: replacement, pid: process.pid }]);
    expect(await runs()).toMatchObject([{ id: held.id, status: "running" }]);
    expect(await readFile(effects, "utf8")).toBe(`${held.id}\n`);
  }, 30_000);

  it("split mode interrupts old claimless work from standalone without replaying it", async () => {
    await provisionProcessWorkClaims(db);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    await db.insert(pluginJobRuns).values([
      { jobId, pluginId, trigger: "schedule", status: "running", createdAt: old, startedAt: old },
      { jobId, pluginId, trigger: "manual", status: "queued", createdAt: old },
    ]);
    await Promise.all([reconcile(), reconcile()]);
    const history = await runs();
    expect(history).toHaveLength(2);
    expect(history.every(run => run.status === "failed" && run.error?.includes("without cross-process work"))).toBe(true);
    expect(await readFile(effects, "utf8")).toBe("");
  });
});
