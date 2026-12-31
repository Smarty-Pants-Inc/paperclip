import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, environmentLeases, environments, heartbeatRuns, plugins,
  sandboxCreationOperations as operations } from "@paperclipai/db";
import type { Environment, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { environmentService } from "../services/environments.js";
import type { LostCreationServerRequest } from "./fixtures/lost-creation-server.fork.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const msPerMinute = 60_000;
const pluginId = randomUUID();
const driverKey = "lost-answers";
const taskDriver = "lost-replacement";
const manifest: PaperclipPluginManifestV1 = {
  id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Lost answers", description: "Test provider",
  author: "Test", categories: ["automation"], capabilities: ["environment.drivers.register"],
  entrypoints: { worker: "lost-creation-provider.fork.mjs" },
  environmentDrivers: [{ driverKey, kind: "sandbox_provider", displayName: "Lost answers",
    creationOperationVersion: 1, configSchema: { type: "object" } },
    { driverKey: taskDriver, kind: "environment_driver", displayName: "Lost replacement",
      supportsTasks: true, creationOperationVersion: 1, configSchema: { type: "object" } }],
};

describe("warnings for unanswered sandbox creations", () => {
  let postgres: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string, boxes: string;
  let server: Awaited<ReturnType<typeof startServer>>;
  const warnings: Record<string, unknown>[] = [];

  async function startServer() {
    const child = fork(join(import.meta.dirname, "fixtures/lost-creation-server.fork.ts"), {
      stdio: ["ignore", "pipe", "inherit", "ipc"], execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
      env: { ...process.env, NODE_ENV: "production", DATABASE_URL: postgres.connectionString, PAPERCLIP_HOME: home,
        LOST_CREATION_PLUGIN_ID: pluginId, LOST_CREATION_MANIFEST: JSON.stringify(manifest), LOST_CREATION_PROVIDER_DIR: boxes },
    });
    const closed = new Promise<void>(resolve => child.once("close", () => resolve()));
    const lines = createInterface({ input: child.stdout! });
    lines.on("line", line => {
      if (!line.startsWith("{")) return;
      const entry = JSON.parse(line);
      if (entry.level >= 40) warnings.push(entry);
    });
    // Each process handles one request at a time. A stdout marker drains the log before counting.
    let id = 0;
    function receive() {
      return new Promise<unknown>((resolve, reject) => {
        const onExit = () => reject(new Error("Cleanup process exited before replying"));
        child.once("exit", onExit);
        child.once("message", (response: { error?: string; value?: unknown }) => {
          child.off("exit", onExit);
          if (response.error) reject(new Error(response.error));
          else resolve(response.value);
        });
      });
    }
    function ask(request: LostCreationServerRequest) {
      const reply = receive();
      child.send({ id: ++id, request });
      return reply;
    }
    await receive();
    return {
      ask,
      async sweep() {
        await ask({ ask: "sweep" });
        const mark = randomUUID();
        const drained = new Promise<void>(resolve => {
          function read(line: string) {
            if (line !== mark) return;
            lines.off("line", read);
            resolve();
          }
          lines.on("line", read);
        });
        await ask({ ask: "mark", mark });
        await drained;
      },
      async stop() { child.kill("SIGKILL"); await closed; },
    };
  }

  beforeAll(async () => {
    home = mkdtempSync(join(tmpdir(), "creation-warnings-"));
    boxes = join(home, "boxes");
    mkdirSync(boxes);
    writeFileSync(join(boxes, "asked.jsonl"), "");
    writeFileSync(join(boxes, "control.json"), JSON.stringify({ makesBox: false }));
    postgres = await startEmbeddedPostgresTestDatabase("creation-warnings-");
    db = createDb(postgres.connectionString);
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: driverKey, version: manifest.version,
      apiVersion: 1, categories: manifest.categories, status: "ready", manifestJson: manifest });
    server = await startServer();
  }, 180_000);

  afterAll(async () => {
    await server?.stop();
    await postgres?.cleanup();
    if (home) rmSync(home, { recursive: true, force: true });
  });

  async function loseAnswer() {
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Boxes", issuePrefix: `B${companyId.slice(0, 7).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "paperclip_runner" });
    const [environment] = await db.insert(environments).values({ name: `Boxes ${companyId}`, driver: "sandbox", status: "active",
      config: { provider: driverKey, reuseLease: false } }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", status: "running" });
    expect(await server.ask({ ask: "create", companyId, agentId, runId, environment: environment as unknown as Environment }))
      .toContain("The provider's answer was lost");
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
    const where = and(eq(operations.companyId, companyId), eq(operations.runId, runId));
    const read = async () => (await db.select().from(operations).where(where))[0]!;
    const { id } = await read();
    const questions = () => readFileSync(join(boxes, "asked.jsonl"), "utf8").split("\n")
      .filter(line => line.includes(id) && line.includes(companyId)).length;
    const count = () => warnings.filter(w => w.companyId === companyId && w.operationId === id &&
      w.errorKind === "sandbox_creation_recovery_failed").length;
    // Advance the saved clock, never the process clock. Do not manufacture a first warning on the base.
    async function due(minutes = 5) {
      await db.update(operations).set({
        nextAttemptAt: sql`now() - interval '1 second'`,
        metadata: sql`case when metadata ? 'creationRecoveryWarnedAtMs'
          then metadata || jsonb_build_object('creationRecoveryWarnedAtMs',
            (metadata->>'creationRecoveryWarnedAtMs')::numeric - ${minutes * msPerMinute})
          else metadata end`,
      }).where(where);
    }
    return { companyId, runId, environmentId: environment!.id, id, where, read, due, questions, count };
  }

  it("retries every five minutes and warns first and only after another 24 hours", async () => {
    const row = await loseAnswer();
    const before = warnings.length;
    const warnedAt: number[] = [];
    for (let attempt = 1; attempt <= 30; attempt++) {
      // Simulate downtime after 25 inspections. Try 26 is at 23h55, try 27 at 24h.
      await row.due(attempt === 26 ? 21 * 60 + 55 : 5);
      const previous = row.count();
      await server.sweep();
      if (row.count() > previous) warnedAt.push(attempt);
      const saved = await row.read();
      expect(saved.state).toBe("pending");
      expect(saved.nextAttemptAt.getTime() - saved.updatedAt.getTime()).toBeCloseTo(5 * msPerMinute, -3);
      expect(row.questions()).toBe(attempt);
    }
    console.info("30 inspections", { warnedAt, totalWarnings: warnings.length - before });
    expect(row.count()).toBe(2);
    expect(warnedAt).toEqual([1, 27]);
  }, 120_000);

  it("remembers the warning across a server restart", async () => {
    const row = await loseAnswer();
    await row.due();
    await server.sweep();
    expect(row.count()).toBe(1);
    await server.stop();
    server = await startServer();
    await row.due();
    await server.sweep();
    expect(row.questions()).toBe(2);
    expect(row.count()).toBe(1);
  }, 120_000);

  // Hold the operation across inspection, then let both servers race to hand it off,
  // or let the task commit its own attachment before the cleanup server gets the lock.
  async function overlap(row: Awaited<ReturnType<typeof loseAnswer>>, peer: typeof server | "attach") {
    const sweeps: Promise<void>[] = [];
    await db.transaction(async tx => {
      const [operation] = await tx.select().from(operations).where(row.where).for("update");
      if (peer === "attach") {
        await environmentService(tx as unknown as typeof db).acquireLease({
          creationOperationId: row.id, companyId: row.companyId, environmentId: row.environmentId,
          heartbeatRunId: row.runId, provider: operation!.provider, providerLeaseId: row.id,
          metadata: { driver: "plugin", runnerTaskLease: true, creationOperationId: row.id },
        });
      }
      sweeps.push(server.sweep());
      if (peer !== "attach") sweeps.push(peer.sweep());
      // Wait for the sessions at this row, not just the provider calls. The second
      // waiter can queue behind the first rather than directly behind our transaction.
      const [holder] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      const deadline = Date.now() + 60_000;
      for (;;) {
        const [result] = await db.execute<{ queued: number }>(sql`
          with waiting as (
            select pid, pg_blocking_pids(pid) as blockers from pg_stat_activity
            where datname = current_database() and wait_event_type = 'Lock'
              and (query like '%sandbox_creation_operations%' or query like '%"environments"%')
          )
          select count(*)::int as queued from waiting
          where ${holder!.pid} = any(blockers) or blockers &&
            array(select pid from waiting where ${holder!.pid} = any(blockers))`);
        if (result!.queued === sweeps.length) break;
        if (Date.now() >= deadline) throw new Error("Cleanup processes did not queue at the locked creation");
      }
    });
    await Promise.all(sweeps);
  }

  it("warns once when two servers inspect the same pending row together", async () => {
    const row = await loseAnswer();
    const peer = await startServer();
    try {
      await row.due();
      await overlap(row, peer);
      expect(row.questions()).toBe(2);
      expect(row.count()).toBe(1);
    } finally {
      await peer.stop();
    }
  }, 120_000);

  async function lostReplacement(state = "pending") {
    const row = await loseAnswer();
    const { id, companyId, environmentId, runId } = row;
    const file = join(boxes, `${id}.json`);
    // Reproduce the saved replacement intent, not a returned task lease. The
    // provider metadata on this intent belongs to the predecessor.
    await db.update(operations).set({
      state, requestKey: randomUUID(), provider: `plugin:${manifest.id}:${taskDriver}`, driverKey: taskDriver,
      config: {}, metadata: { driver: "plugin", pluginId, pluginKey: manifest.id, driverKey: taskDriver,
        creationHeartbeatRunId: runId, runnerTaskLease: true, runnerTaskCreationContextId: randomUUID(),
        creationOperationVersion: 1, providerMetadata: { predecessor: true } },
    }).where(row.where);
    const publish = (overrides = {}) => writeFileSync(file,
      JSON.stringify({ companyId, environmentId, runId, state: "running", ...overrides }));
    const leases = () => db.select().from(environmentLeases).where(eq(environmentLeases.companyId, companyId));
    return { ...row, publish, leases, boxState: () => JSON.parse(readFileSync(file, "utf8")).state };
  }

  async function expectCleanedOnce(row: Awaited<ReturnType<typeof lostReplacement>>) {
    const { id, companyId, environmentId, runId } = row;
    const saved = await row.read();
    expect(saved).toMatchObject({ state: "resolved", metadata: { creationProviderLeaseId: id } });
    const leases = await row.leases();
    expect(leases).toHaveLength(1);
    expect(leases[0]).toMatchObject({
      id: saved.leaseId, providerLeaseId: id, companyId, environmentId, heartbeatRunId: runId,
      status: "expired", cleanupStatus: "success", metadata: {
        creationOperationId: id, pendingCleanupRetryAttempts: 1, runnerTaskRetiring: true,
        failedCreateCleanup: { companyId, environmentId, runId, attemptId: id, providerLeaseId: id },
        remoteExecutionTermination: { state: "destroyed" },
      },
    });
    expect(leases[0]!.metadata).not.toHaveProperty("creationRecoveryWarnedAtMs");
    expect(leases[0]!.metadata?.providerMetadata).not.toHaveProperty("predecessor");
    expect(row.boxState()).toBe("destroyed");
  }

  it.each(["pending", "needs_reconciliation"])("cleans a %s task replacement at the first positive inspection", async state => {
    const row = await lostReplacement(state);
    await row.due();
    await server.sweep();
    expect(row.count()).toBe(1);
    row.publish();
    await row.due();
    await server.sweep();
    expect(row.questions()).toBe(2);
    await expectCleanedOnce(row);
    expect(row.count()).toBe(1);
  });

  it("hands a found replacement to cleanup once when two servers have already seen it", async () => {
    const row = await lostReplacement();
    const peer = await startServer();
    try {
      row.publish();
      await row.due();
      await overlap(row, peer);
      expect(row.questions()).toBe(2);
      await expectCleanedOnce(row);
      expect(row.count()).toBe(0);
    } finally {
      await peer.stop();
    }
  }, 120_000);

  it.each(["companyId", "environmentId", "runId", "attemptId", "providerLeaseId"])(
    "warns on each foreign %s without transferring a task replacement", async field => {
      const row = await lostReplacement();
      await row.due();
      await server.sweep();
      row.publish({ [field]: randomUUID() });
      for (let i = 0; i < 2; i++) {
        await row.due();
        await server.sweep();
        const saved = await row.read();
        expect(saved).toMatchObject({ state: "pending", leaseId: null });
        expect(saved.metadata).not.toHaveProperty("creationProviderLeaseId");
        expect(saved.nextAttemptAt.getTime() - saved.updatedAt.getTime()).toBeCloseTo(5 * msPerMinute, -3);
      }
      expect([row.questions(), row.count()]).toEqual([3, 3]);
      expect(await row.leases()).toHaveLength(0);
      expect(row.boxState()).toBe("running");
    });

  it("does not mistake the previous task ID for a replacement", async () => {
    const row = await lostReplacement();
    await db.update(operations).set({ requestKey: row.id }).where(row.where);
    row.publish();
    await row.due();
    await server.sweep();
    expect(await row.read()).toMatchObject({ state: "pending", leaseId: null });
    expect(row.count()).toBe(1);
    expect(row.boxState()).toBe("running");
  });

  it("retries the whole receipt if saving a replacement's cleanup lease fails", async () => {
    const row = await lostReplacement();
    await row.due();
    await server.sweep();
    row.publish();
    await db.execute(sql.raw(`alter table environment_leases add constraint reject_task_handoff
      check (company_id <> '${row.companyId}')`));
    try {
      await row.due();
      await server.sweep();
      expect(row.count()).toBe(2);
      expect((await row.read()).metadata).not.toHaveProperty("creationProviderLeaseId");
      expect(await row.leases()).toHaveLength(0);
      expect(row.boxState()).toBe("running");
    } finally {
      await db.execute(sql`alter table environment_leases drop constraint reject_task_handoff`);
    }
    await row.due();
    await server.sweep();
    await expectCleanedOnce(row);
    expect(row.questions()).toBe(3);
  });

  it("leaves the replacement running when the task attaches while inspection is in flight", async () => {
    const row = await lostReplacement();
    await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, row.runId));
    row.publish();
    await row.due();
    await overlap(row, "attach");
    await server.sweep();
    expect(row.questions()).toBe(1);
    const leases = await row.leases();
    expect(leases).toHaveLength(1);
    expect(leases[0]).toMatchObject({ status: "active", providerLeaseId: row.id });
    expect(await row.read()).toMatchObject({ state: "attached", leaseId: leases[0]!.id });
    expect(row.boxState()).toBe("running");
  }, 120_000);

  it("still requires a creation lease for a login", async () => {
    const row = await loseAnswer();
    const { id, companyId, environmentId, runId } = row;
    await db.update(operations).set({ metadata: { ...(await row.read()).metadata, driver: "plugin", purpose: "login" } })
      .where(row.where);
    writeFileSync(join(boxes, `${id}.json`), JSON.stringify({ companyId, environmentId, runId, state: "running" }));
    await row.due();
    await server.sweep();
    expect(await row.read()).toMatchObject({ state: "pending", leaseId: null });
    expect(row.count()).toBe(1);
  });

  it("hands a late sandbox to cleanup at the very next inspection", async () => {
    const row = await loseAnswer();
    for (let i = 0; i < 12; i++) {
      await row.due();
      await server.sweep();
    }
    const { id, companyId, runId, environmentId } = row;
    const file = join(boxes, `${id}.json`);
    writeFileSync(file, JSON.stringify({ companyId, environmentId, runId, state: "running" }));
    await row.due();
    await server.sweep();
    expect(row.questions()).toBe(13);
    const { state, leaseId } = await row.read();
    const [lease] = await db.select().from(environmentLeases).where(and(
      eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, leaseId!)));
    expect(lease).toMatchObject({ providerLeaseId: id, status: "expired", cleanupStatus: "success" });
    expect(lease!.metadata).not.toHaveProperty("creationRecoveryWarnedAtMs");
    expect(JSON.parse(readFileSync(file, "utf8")).state).toBe("destroyed");
    expect(state).toBe("resolved");
  }, 120_000);

  it("warns on every failed cleanup handoff for a newly found or already recorded sandbox", async () => {
    const found = await loseAnswer(), recorded = await loseAnswer();
    for (const row of [found, recorded]) await row.due();
    await server.sweep();
    expect([found.count(), recorded.count()]).toEqual([1, 1]);

    const { id, companyId, environmentId, runId } = found;
    writeFileSync(join(boxes, `${id}.json`), JSON.stringify({ companyId, environmentId, runId, state: "running" }));
    await db.update(operations).set({ metadata: {
      ...(await recorded.read()).metadata, runnerTaskLease: true, runnerTaskCreationContextId: randomUUID(),
      creationProviderLeaseId: recorded.id,
    } }).where(recorded.where);

    // Reject only these companies' cleanup inserts in the disposable database.
    await db.execute(sql.raw(`alter table environment_leases add constraint reject_test_handoff
      check (company_id not in ('${companyId}', '${recorded.companyId}'))`));
    try {
      for (let attempt = 0; attempt < 2; attempt++) {
        for (const row of [found, recorded]) await row.due();
        await server.sweep();
        for (const row of [found, recorded]) {
          const saved = await row.read();
          expect(saved).toMatchObject({ state: "pending", leaseId: null });
          expect(saved.nextAttemptAt.getTime() - saved.updatedAt.getTime()).toBeCloseTo(5 * msPerMinute, -3);
        }
      }
      expect([found.questions(), recorded.questions()]).toEqual([3, 1]);
      expect([found.count(), recorded.count()]).toEqual([3, 3]);
    } finally {
      await db.execute(sql`alter table environment_leases drop constraint reject_test_handoff`);
    }
  }, 120_000);

  it("warns and resets a future warning time after the database clock moves back", async () => {
    const row = await loseAnswer();
    await row.due();
    await server.sweep();
    await db.update(operations).set({
      metadata: sql`metadata || jsonb_build_object('creationRecoveryWarnedAtMs',
        floor(extract(epoch from clock_timestamp() + interval '1 day') * 1000))`,
    }).where(row.where);
    await row.due();
    await server.sweep();
    expect(row.count()).toBe(2);
    await row.due();
    await server.sweep();
    expect(row.questions()).toBe(3);
    expect(row.count()).toBe(2);
  }, 120_000);

  it("does not throttle a recoverable request already in reconciliation", async () => {
    const row = await loseAnswer();
    await db.update(operations).set({ state: "needs_reconciliation", metadata: {
      ...(await row.read()).metadata, runnerTaskLease: true, runnerTaskCreationContextId: randomUUID(),
      creationOperationVersion: 1, providerMetadata: {},
    } }).where(row.where);
    await row.due();
    await server.sweep();
    await row.due();
    await server.sweep();
    expect((await row.read()).state).toBe("needs_reconciliation");
    expect(row.count()).toBe(2);
  }, 120_000);

  it("warns independently for two companies using the same provider", async () => {
    const first = await loseAnswer(), second = await loseAnswer();
    await first.due();
    await second.due();
    await server.sweep();
    expect([first.count(), second.count()]).toEqual([1, 1]);
    await first.due();
    await second.due();
    await server.sweep();
    expect([first.questions(), second.questions()]).toEqual([2, 2]);
    expect([first.count(), second.count()]).toEqual([1, 1]);
  }, 120_000);
});
