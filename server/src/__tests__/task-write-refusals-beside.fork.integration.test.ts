// Fork: more of who may NOT write into a task, beside task-write-refusals. Today's answers, held fast for a change that no longer enters the
// writing run in the task: another task's run that stands in the task rightly, a run that waits or is held, a run that does not exist, a change
// of the status, and the two doors of a plug-in. Real routes, services, plug-in program and PostgreSQL; the runs are rows.
import { randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { issues, nativeRunFinalizations, plugins } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { pluginRoutes } from "../routes/plugins.js";
import { issueService } from "../services/issues.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { checkedWith, taskWritesDatabase, twoTasks, type Db } from "./helpers/task-writes.fork.js";

const support = await getEmbeddedPostgresTestSupport();
const CONFLICT = "Issue run ownership conflict";

describe.skipIf(!support.supported)("a write into another task is refused", () => {
  let database: Awaited<ReturnType<typeof taskWritesDatabase>>, db: Db, t: Awaited<ReturnType<typeof twoTasks>>;
  beforeAll(async () => { database = await taskWritesDatabase("task-write-refusals-beside-"); db = database.db; }, 120_000);
  afterAll(async () => { await database?.close(); });
  beforeEach(async () => { t = await twoTasks(db); });

  async function nothingChanged(before: Awaited<ReturnType<typeof t.task>>) {
    expect(await t.documentsOf()).toEqual([]);
    const { updatedAt: _then, ...was } = before, { updatedAt: _now, ...is } = await t.task();
    expect(is).toEqual(was);
  }
  async function documentIsRefused() {
    const before = await t.task();
    const answer = await t.writeDocument(t.as(t.yRun), "Text of the run on Y");
    expect(answer.status, JSON.stringify(answer.body)).toBe(409);
    expect(answer.body.error).toBe(CONFLICT);
    await nothingChanged(before);
  }

  describe("while a third run of the same agent has checked the task out itself", () => {
    for (const [name, ownTask] of [["and has a task of its own", true], ["and has no task", false]] as const) {
      it(name, async () => {
        const other = ownTask ? (await twoTasksMore()).id : null, third = await t.run(other);
        await issueService(db).checkout(t.x, t.worker, ["in_progress"], third);
        expect(await t.entered()).toEqual({ checkoutRunId: third, executionRunId: third });
        await documentIsRefused();
      });
    }
    /** A third task of the worker. */
    async function twoTasksMore() {
      return issueService(db).create(t.companyId, { title: "Task Z", status: "todo", priority: "medium", assigneeAgentId: t.worker, responsibleUserId: t.person });
    }
  });

  it("while the task's own run waits for its next try", async () => {
    const xRun = await t.run(t.x, { status: "scheduled_retry", scheduledRetryAt: new Date(Date.now() + 600_000), scheduledRetryAttempt: 1, scheduledRetryReason: "transient_failure" });
    await t.enter(t.x, { checkoutRunId: null, executionRunId: xRun });
    await documentIsRefused();
  });

  it("while the task's last run failed and its execution is held for a person", async () => {
    const xRun = await t.run(t.x, { status: "failed", finishedAt: new Date(), runtimeMode: "native", nativeIssueId: t.x, errorCode: "native_restart_recovery_blocked" });
    await db.insert(nativeRunFinalizations).values({ runId: xRun, companyId: t.companyId, issueId: t.x, phase: "terminal_failure", recoveryState: "blocked",
      failureCode: "native_restart_recovery_blocked", failureDetail: { systemRecovery: { ...createSystemRecovery(xRun), state: "exhausted" } } });
    await t.enter(t.x, { checkoutRunId: null, executionRunId: xRun });
    await documentIsRefused();
  });

  it("while the task's own run is just beginning and that isn't saved yet", async () => {
    // The check first clears ended runs out of the task, in two transactions. After these, the start of X's own run holds the task's row and hasn't
    // been saved. Only a check that asks under the task's lock waits for it; one that merely reads still finds the task free.
    const xRun = await t.run(t.x), saved = Promise.withResolvers<void>();
    let start!: Promise<unknown>, over = false;
    const waiters = async () => (await db.execute<{ count: number }>(sql`select count(*)::int as count from pg_stat_activity
      where datname = current_database() and wait_event_type = 'Lock'`))[0]!.count;
    const change = async () => {
      const held = Promise.withResolvers<void>();
      start = db.transaction(async tx => {
        await tx.update(issues).set({ executionRunId: xRun, executionLockedAt: new Date() }).where(eq(issues.id, t.x));
        held.resolve();
        await saved.promise;
      });
      await held.promise;
    };
    const check = checkedWith(db, t.x, t.worker, t.yRun, { nth: 2, when: "after", change }).finally(() => { over = true; });
    await expect.poll(async () => over || await waiters() > 0, { timeout: 20_000, interval: 20 }).toBe(true);
    saved.resolve();
    const { outcome, changed } = await check;
    await start;
    expect(changed, "X's own run began in the middle of the check").toBe(true);
    expect(outcome).toMatchObject({ status: 409, message: CONFLICT });
    expect(await t.entered()).toEqual({ checkoutRunId: null, executionRunId: xRun });
  });

  it("by a run that does not exist", async () => {
    const before = await t.task();
    await expect(issueService(db).assertCheckoutOwner(t.x, t.worker, randomUUID())).rejects.toMatchObject({ status: 409, message: CONFLICT });
    await nothingChanged(before);
  });

  for (const status of ["done", "blocked", "in_review"] as const) {
    it(`when it sets the status to ${status} while the task's own run is at work`, async () => {
      const xRun = await t.run(t.x);
      await t.enter(t.x, { checkoutRunId: xRun, executionRunId: xRun });
      const before = await t.task();
      const answer = await request(t.as(t.yRun)).patch(`/api/issues/${t.x}`).send({ status });
      expect(answer.status, JSON.stringify(answer.body)).toBe(409);
      expect(answer.body.error).toBe(CONFLICT);
      await nothingChanged(before);
      expect((await t.task()).status).toBe("in_progress");
    });
  }

  describe("through a plug-in", () => {
    const workers = createPluginWorkerManager(), events = createPluginEventBus();
    let xRun: string;
    afterEach(() => workers.stopAll(), 30_000);
    /** A plug-in with one route that an agent may call only for a task it holds. */
    async function plugin() {
      const id = randomUUID(), key = `example.tasks-${id.slice(0, 8)}`;
      const manifest = {
        id: key, apiVersion: 1, version: "1.0.0", displayName: "Tasks", description: "Moves a task on", author: "Example", categories: ["automation"],
        capabilities: ["api.routes.register"], entrypoints: { worker: "dist/worker.js" }, apiRoutes: [{ routeKey: "advance", method: "POST", path: "/issues/:issueId/advance",
          auth: "agent", capability: "api.routes.register", checkoutPolicy: "required-for-agent-in-progress", companyResolution: { from: "issue", param: "issueId" } }] } satisfies PaperclipPluginManifestV1;
      await db.insert(plugins).values({ id, pluginKey: key, packageName: `@example/${key}`, version: "1.0.0", status: "ready", manifestJson: manifest });
      await workers.startWorker(id, { entrypointPath: fileURLToPath(new URL("./fixtures/plugin-worker-api-route.fork.cjs", import.meta.url)), manifest, config: {},
        instanceInfo: { instanceId: "task-writes", hostVersion: "1.0.0" }, apiVersion: 1, hostHandlers: {} });
      const call = (runId: string) => {
        const server = express();
        server.use(express.json());
        server.use((req, _res, next) => { req.actor = { type: "agent", source: "agent_jwt", companyId: t.companyId, agentId: t.worker, runId } as Express.Request["actor"]; next(); });
        server.use("/api", pluginRoutes(db, { installPlugin: async () => {} } as never, undefined, undefined, undefined, { workerManager: workers }));
        server.use(errorHandler);
        return request(server).post(`/api/plugins/${id}/api/issues/${t.x}/advance`).send({ step: "next" });
      };
      return { id, key, call };
    }
    beforeEach(async () => {
      xRun = await t.run(t.x);
      await t.enter(t.x, { checkoutRunId: xRun, executionRunId: xRun });
    });

    it("whose route asks for a held task, while the task's own run is at work", async () => {
      const { call } = await plugin(), before = await t.task();
      const answer = await call(t.yRun);
      expect(answer.status, JSON.stringify(answer.body)).toBe(409);
      await nothingChanged(before);
      const own = await call(xRun);
      expect([own.status, own.body], "CONTROL: the task's own run is let through, and its request is the first that the plug-in hears of").toEqual([200, { requests: 1 }]);
    });

    it("that asks the server itself, while the task's own run is at work", async () => {
      const { id, key } = await plugin(), before = await t.task(), host = buildHostServices(db, id, key, events);
      const ask = (actorRunId: string) => host.issues.assertCheckoutOwner({ issueId: t.x, companyId: t.companyId, actorAgentId: t.worker, actorRunId });
      await expect(ask(t.yRun)).rejects.toMatchObject({ message: CONFLICT });
      await nothingChanged(before);
      await expect(ask(xRun), "CONTROL: the task's own run is let through").resolves.toMatchObject({ issueId: t.x, checkoutRunId: xRun });
    });
  });
});
