// Opt-in, from server/: node --import tsx scripts/sandbox-program-stop-play.mts [lost] [company]
// Only IPC is startup/readiness and timing. The controller learns of Stop via
// PostgreSQL or the durable queue. There is no general cleanup sweep here.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { closeRegisteredClients, companies, createDb, environmentLeases, sandboxPrograms, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { useCommitBoundDatabaseWorkSignals } from "@paperclipai/db/work-signals";
import { agentRoutes } from "../src/routes/agents.js";
import { daemonScript, startTurn, stopProvider } from "../src/__tests__/helpers/sandbox-program.fork.js";
import { emergencyStopCompany } from "../src/services/company-emergency-stop.js";
import { serverDatabaseClientOptions } from "../src/services/controller-process-identity.js";
import { processMayOwnRuns } from "../src/services/server-process-role.js";
import { startCrossProcessWork } from "../src/services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../src/services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "../src/services/delivery-work-notifications.js";
import { environmentRuntimeService, type EnvironmentDriverExecuteInput } from "../src/services/environment-runtime.js";
import { heartbeatService } from "../src/services/heartbeat.js";
import type { PluginWorkerManager } from "../src/services/plugin-worker-manager.js";

const lost = process.argv.includes("lost"), company = process.argv.includes("company");
process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
process.env.PAPERCLIP_STILL_RUNNING = "on";
const connect = async (url: string) => {
  const controller = processMayOwnRuns();
  const db = createDb(url, { ...serverDatabaseClientOptions(), requestPool: !controller });
  if (!controller) useCommitBoundDatabaseWorkSignals(db);
  const coordinator = createDeliveryWorkCoordinator({ owner: db, enabled: controller, crossProcessQueues: true,
    canRun: () => controller, canReconcile: () => controller, onError: error => { throw error; } });
  const disconnect = await startCrossProcessWork(db, url, processMayOwnRuns);
  return { db, coordinator, disconnect };
};
if (process.send) {
  assert.equal(processMayOwnRuns(), false);
  const { db, disconnect } = await connect(process.env.DATABASE_URL!);
  const companyId = process.env.TEST_COMPANY!;
  const [owner] = await db.select().from(companies).where(eq(companies.id, companyId));
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", source: "session", userId: owner!.defaultResponsibleUserId!, companyIds: [companyId], isInstanceAdmin: true };
    next();
  });
  app.use("/api", agentRoutes(db, {}));
  // Fault injection: disconnect only this producer after setup. No SQL
  // notification can be published but the very same Stop commits normally.
  if (lost) await disconnect();
  const press = Date.now();
  if (company) await emergencyStopCompany(db, companyId, { actor: { actorType: "user", actorId: owner!.defaultResponsibleUserId! } });
  else await request(app).post(`/api/heartbeat-runs/${process.env.TEST_RUN}/cancel`).send({}).expect(200);
  process.send({ press, answer: Date.now(), page: process.pid });
} else {
  assert.equal(process.env.DATABASE_URL, undefined);
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "program-pages-"));
  const pg = await startEmbeddedPostgresTestDatabase("stop-pages-");
  Object.assign(process.env, { PAPERCLIP_SERVER_ROLE: "controller", PAPERCLIP_HOME: root, DATABASE_URL: pg.connectionString,
    PAPERCLIP_SECRETS_MASTER_KEY: randomBytes(32).toString("hex") });
  assert.equal(processMayOwnRuns(), true);
  const { db, coordinator, disconnect } = await connect(pg.connectionString);
  const provider = await stopProvider(db), t = await startTurn(db, root);
  await provider.bind(t);
  await fs.writeFile(path.join(t.workspaceRoot, "tree.sh"), daemonScript("wait", .02));
  await t.declare("tree"); await t.finish(); await provider.recordClose(t);
  const [job] = await db.select().from(sandboxPrograms).where(eq(sandboxPrograms.issueId, t.box.issueId));
  const dir = path.join(root, t.box.providerLeaseId, "scratch/tree", job!.id);
  const daemon = Number(await fs.readFile(path.join(dir, "daemon"), "utf8"));
  const [wrapper] = JSON.parse(await fs.readFile(path.join(dir, "pid"), "utf8"));
  const trace: Record<string, number> = { worker: process.pid };
  const runtime = environmentRuntimeService(db, { pluginWorkerManager: {
    isRunning: () => true, getWorker: () => ({ supportedMethods: ["environmentExecute", "environmentStopLease"] }),
    async call(_id: string, method: string, input: EnvironmentDriverExecuteInput & { providerLeaseId: string }) {
      if (method === "environmentExecute") {
        assert.equal(input.lease.providerLeaseId, t.box.providerLeaseId);
        trace.guest = Date.now();
        const result = await t.runner.execute({ command: input.command, args: input.args, cwd: input.cwd, bypassSession: input.bypassSession, timeoutMs: input.timeoutMs });
        assert.equal(result.stdout.trim(), "ended");
        await fs.stat(path.join(dir, "exit"));
        for (const pid of [wrapper, daemon]) assert.equal(await fs.stat(`/proc/${pid}`).catch(() => null), null);
        trace.ended = Date.now();
        return result;
      }
      assert.equal(method, "environmentStopLease");
      assert.equal(input.providerLeaseId, t.box.providerLeaseId);
      trace.sleep = Date.now();
      return { providerLeaseId: input.providerLeaseId, state: "stopped" };
    },
  } as unknown as PluginWorkerManager });
  const h = heartbeatService(db, { environmentRuntime: runtime });
  await h.registerResidualRecoveryWork(coordinator, () => true).ready;
  const unsubscribe = subscribeDeliveryWork(db, DELIVERY_QUEUES.sandboxProgramStops, () => {
    if (!trace.guest) trace.notified ??= Date.now(); // exclude the local handoff to sleep
  });
  const page = fork(import.meta.filename, process.argv.slice(2), { env: { ...process.env, PAPERCLIP_SERVER_ROLE: "api",
    TEST_COMPANY: t.box.companyId, TEST_RUN: t.runId } });
  try {
    const [answer] = await once(page, "message", { signal: AbortSignal.timeout(30000) });
    Object.assign(trace, answer);
    while (!trace.sleep && Date.now() - answer.press < 5500) await sleep(20);
    const [receipt] = await db.select().from(sandboxPrograms).where(eq(sandboxPrograms.id, job!.id));
    console.info("split Stop", { lost, company, ...trace, outcome: receipt?.outcome, claim: Boolean(receipt?.claim), elapsed: trace.ended && trace.ended - answer.press });
    assert.notEqual(trace.page, trace.worker);
    assert.equal(receipt?.outcome, "cancelled");
    assert.ok(trace.ended && trace.ended - answer.press < 5000, "test did not end within five seconds");
    assert.ok(trace.sleep && trace.sleep >= trace.ended, "no sleep after proof");
    if (lost) assert.equal(trace.notified, undefined, "the lost signal must really be absent");
    else assert.ok(trace.notified && trace.notified <= trace.guest!, "no cross-process wake before exec");
    const status = async () => (await db.select({ status: environmentLeases.status }).from(environmentLeases)
      .where(eq(environmentLeases.id, t.leaseId)))[0]?.status;
    while (await status() === "pending_cleanup" && Date.now() - answer.press < 6000) await sleep(20);
    assert.equal(await status(), "released");
  } finally {
    page.kill(); unsubscribe(); await coordinator.stop(); await disconnect();
    await fs.writeFile(path.join(dir, "yield"), "");
    await closeRegisteredClients(pg.connectionString); await pg.cleanup(); await fs.rm(root, { recursive: true, force: true });
  }
}
