// Fork: the company's Emergency STOP, pressed on the board's own route, and what becomes of an agent's sandbox. The sandbox is stopped and keeps
// its disk, also when the server that ran the agent is gone. After the resume the agent is ready by itself, and the next message goes on in the
// same conversation. Real PostgreSQL, routes, queue, cleanup and lifecycle workers, controller processes, executor, Runner and session files.
// The sandbox provider and the model are the stand-ins of refusing-sandbox-provider.fork.ts.
import express from "express";
import { asc, eq } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, environmentLeases } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { joinSplitServers } from "../../__tests__/helpers/split-server.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentLifecycleDeliveryTask } from "../../modules/agent-lifecycle/index.js";
import { companyRoutes } from "../../routes/companies.js";
import { createLifecycleDriver } from "../agent-lifecycle-driver.js";
import { startAgentLifecycle } from "../agent-lifecycle.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { registerOwnershipReconciliationWork } from "./native-finalization-reconciler.js";

const deadline = { timeout: 60_000 };
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("an agent's sandbox and conversation after the company's Emergency STOP", () => {
  let t: Task, app: express.Express, stopped: string[], callsAfterStop: string[], mine: string | undefined, stopWorkers = async () => {}, leave: undefined | (() => Promise<void>);
  // Close the processes before nativeRestartFixture's afterEach disconnects their database.
  // The cases share the fixture's company: a failed one must not leave it stopped for the next.
  afterEach(async () => { await press("emergency-resume").catch(() => undefined); await stopWorkers(); stopWorkers = async () => {};
    await leave?.(); leave = undefined; vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false"); await t?.close(); }, 60_000);
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    stopped = [];
    callsAfterStop = [];
    t.provider.before = async (method, id) => {
      if (method === "environmentStopLease") stopped.push(id!);
      else if (id && id === mine && stopped.includes(id) && method === "environmentExecute") callsAfterStop.push(method);
    };
    app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never;
      next();
    }).use("/api/companies", companyRoutes(t.db)).use(errorHandler);
  }, 90_000);

  /** The workers of app.ts and index.ts, on this server. They start once the turn is on the server that a case wants it on. Nothing in this
   * test sends a stop, cleans up or frees an agent itself. */
  async function startWorkers() {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { console.error(error); } });
    const run = () => true, { heartbeat } = t;
    const lifecycle = startAgentLifecycle(t.db, createLifecycleDriver(t.db, t.pluginWorkerManager), run);
    lifecycle.setWake(work.register(DELIVERY_QUEUES.agentLifecycle, agentLifecycleDeliveryTask(lifecycle)).wake);
    const passes = [registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
      sweepPending: backoffMs => heartbeat.sweepPendingCleanupLeases({ backoffMs }) }),
      registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
      registerOwnershipReconciliationWork(t.db as never, work, run), heartbeat.registerResidualRecoveryWork(work, run),
      heartbeat.registerIssueStateRecoveryWork(work, run), heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    const signals = deploymentNotifications(t.db, work, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopWorkers = async () => { await signals.stop(); await lifecycle.stop(); await Promise.all(passes.map(pass => pass.stop())); await work.stop(); };
    await signals.ready();
  }

  const press = async (button: "emergency-stop" | "emergency-resume") =>
    void await request(app).post(`/api/companies/${t.companyId}/${button}`).send({ reason: "Made-up emergency" }).expect(200);
  const page = async () => (await request(app).get(`/api/companies/${t.companyId}/stop-status`).expect(200)).body;
  const agentState = async () => (await t.db.select().from(agents).where(eq(agents.id, t.agentId)))[0]!.lifecycleState;
  const boxes = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId))
    .orderBy(asc(environmentLeases.createdAt))).map(lease => lease.providerLeaseId);
  const turns = async () => (await t.turns()).map(({ thread, before }) => ({ thread, before }));

  /** A second controller that shares the work with this server. */
  async function secondServer() {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString);
    return t.otherServer();
  }

  /** Without a hand on anything: the Runner ends, the sandbox is stopped, the page confirms it only then, and after the resume the agent is
   * ready. No Runner starts in the stopped sandbox: a real one would wake for it. */
  async function stopsAndIsReady(box: string) {
    mine = box;
    await expect.poll(async () => (await page()).verifiedStopped, { timeout: 150_000 }).toBe(true);
    expect(stopped.filter(id => id === box)).toEqual([box]);
    expect(t.boxes.get(box)!.runners()).toBe(0);
    await press("emergency-resume");
    await expect.poll(agentState, deadline).toBe("ready");
    expect(callsAfterStop).toEqual([]);
    expect(t.boxes.get(box)!.runners()).toBe(0);
  }

  async function goesOn(words: string) {
    await t.say(words);
    await expect.poll(async () => { await t.drain(); return (await t.runs()).at(-1)!.status; }, { timeout: 120_000, interval: 500 }).toBe("succeeded");
    expect(await t.heard(words)).toBe(1);
  }

  boxIt.each([
    { save: "saved", refused: false, holder: "this server" },
    { save: "not saved", refused: true, holder: "this server" },
    { save: "saved", refused: false, holder: "another server" },
    { save: "not saved", refused: true, holder: "another server" },
  ])("an idle agent goes on in the same conversation, its last turn $save, its session on $holder", async ({ refused, holder }) => {
    t.provider.refuse = ({ direction, to }) => refused && direction === "out" && to.includes("/failover-backups/");
    if (holder === "this server") {
      await t.say("Check March.");
      await t.drain();
    } else await t.say("Check March.", {}, (await secondServer()).wakeup);
    const [box] = await boxes();
    expect(t.boxes.get(box!)!.runners()).toBe(1);
    await startWorkers();

    await press("emergency-stop");
    await stopsAndIsReady(box!);

    t.provider.refuse = () => false;
    await goesOn("Check April.");
    const [{ thread }] = await turns();
    expect(await turns()).toEqual([{ thread, before: 0 }, { thread, before: 1 }]);
    expect(new Set(await boxes())).toEqual(new Set([box]));
  }, 240_000);

  boxIt.each([{ server: "lives" }, { server: "is gone" }])("the work of an agent ends when its server $server", async ({ server }) => {
    const controller = await secondServer();
    await t.say("Check March.", {}, controller.wakeup);
    await t.answersStop();
    await t.endlessTurns(true);
    void t.say("Check April.", {}, controller.wakeup).catch(() => undefined);
    await expect.poll(() => t.heard("Check April."), deadline).toBe(1);
    const box = (await boxes()).at(-1)!;
    expect(t.boxes.get(box)!.runners()).toBe(1);
    if (server === "is gone") {
      const gone = new Promise(resolve => controller.child.once("exit", resolve));
      controller.child.kill("SIGKILL");
      await gone;
    }

    await startWorkers();

    await press("emergency-stop");
    await stopsAndIsReady(box);
  }, 240_000);
});
