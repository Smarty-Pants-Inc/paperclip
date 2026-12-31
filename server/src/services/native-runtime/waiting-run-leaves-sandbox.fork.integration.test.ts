// Fork: a run waits for the server that holds the conversation warm. That server closes its session in the sandbox and saves it. When the
// waiting run ended meanwhile, the sandbox was stopped under it, because the waiting run's lease named the same one: the close could
// never finish, and the person's next message waited ten minutes for it. Real task route, queue, workers, PostgreSQL, executor and
// Runner; the other server is a process of its own. The provider and the sandbox service are stand-ins.
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterEach, beforeAll, expect } from "vitest";
import { environmentLeases, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { currentProcessStartedAtMs } from "../controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { registerProviderTraceRetentionWork } from "../provider-trace-retention-work.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { warmHolderStartWait } from "./warm-holder-request.fork.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a waiting run that ends while the other server closes its session", () => {
  const startWait = warmHolderStartWait.ms;
  // Hooks run in list order: close the warm sessions before nativeRestartFixture closes the database.
  afterEach(async () => {
    warmHolderStartWait.ms = startWait;
    for (const worker of workers.splice(0)) await worker.stop();
    await stopSignals?.();
    await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  beforeAll(async () => { await currentProcessStartedAtMs(); }); // A server knows its own start time before its first claim.
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>);
  let coordinator: ReturnType<typeof createDeliveryWorkCoordinator>;
  const workers: { stop(): unknown }[] = [];

  async function setup() {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    // Servers that overlap hear each other as in a deployment.
    coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  }
  async function startWorkers() {
    const canRun = () => true, { heartbeat } = t;
    const started = [registerWorkspaceRecoveryWork(t.db, coordinator, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      heartbeat.resumeRemoteStopComments, canRun), heartbeat.registerNativeEnvironmentSettlementWork(coordinator, canRun),
      heartbeat.registerResidualRecoveryWork(coordinator, canRun), heartbeat.registerDeferredReceiptWork(coordinator, canRun),
      heartbeat.registerRunDispatchWork(coordinator, canRun), heartbeat.registerCancelledWorkspacePreservationWork(coordinator, canRun),
      registerEnvironmentCleanupWork(t.db, coordinator, { canRun, minimumSpacingMs: 500, sweepPending: backoffMs => heartbeat.sweepPendingCleanupLeases({ backoffMs }) }),
      registerProviderTraceRetentionWork(t.db, coordinator, canRun)];
    workers.push(...started);
    for (const worker of started) await worker.ready;
  }

  type Actor = Express.Request["actor"];
  const person = (): Actor => ({ type: "board", source: "session", userId: t.owner, companyIds: [t.companyId],
    memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false }) as Actor;
  /** The routes of the task and its agent, on this server. */
  function api(actor: Actor) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = actor; next(); });
    app.use("/api", issueRoutes(t.db, {} as Parameters<typeof issueRoutes>[1], { pluginWorkerManager: t.pluginWorkerManager }),
      agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return request(app);
  }

  /** One turn on the other server, which keeps the session warm. Then a comment starts a run here, and it waits. */
  async function commentWaits() {
    await setup();
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    // Whether the other server had closed its session, at every moment in which somebody asks for the sandbox to be stopped.
    const stops: boolean[] = [], service = t.pluginWorkerManager as unknown as { call: (...input: unknown[]) => Promise<unknown> }, call = service.call;
    service.call = async (...input) => {
      if (input[1] === "environmentStopLease") stops.push(await closed(first!.id));
      return call(...input);
    };
    // This run did not get the session in the first seconds of its start.
    warmHolderStartWait.ms = 0;
    await t.say(WORDS);
    await startWorkers();
    await expect.poll(async () => {
      const [waiting] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, (await t.runs())[1]!.id));
      return waiting?.failureDetail?.waitingForOwner;
    }, { timeout: 40_000, interval: 20 }).toMatchObject({ runId: first!.id });
    const second = (await t.runs())[1]!;
    return { first: first!, second, stops };
  }
  const closed = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!.failureDetail?.warmSessionClosed != null;

  boxIt("lets the other server close its session after a Stop, and the next message is answered in the same conversation", async () => {
    const { first, second, stops } = await commentWaits();
    expect(await closed(first.id), "the other server still has its session").toBe(false);
    expect(await api(person()).post(`/api/heartbeat-runs/${second.id}/cancel`).send({})).toMatchObject({ status: 200 });
    await expect.poll(() => closed(first.id), { timeout: 40_000, interval: 100 }).toBe(true);
    // The sandbox is given back once that is done: nobody else asks for it.
    await expect.poll(async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, second.id)))[0]?.status,
      { timeout: 60_000, interval: 250 }).toBe("released");
    expect(stops).not.toContain(false);
    await t.say("And May.");
    await expect.poll(() => t.heard("And May."), { timeout: 60_000, interval: 250 }).toBe(1);
    const opens = await t.opens();
    expect(opens.slice(1), "the same conversation").toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    expect(t.boxes.size).toBe(1);
  }, 260_000);

  boxIt.each([["waits for the session once it has prepared", 0], ["asks for the session as it starts", startWait]])(
    "answers a message written right after the Stop, whose run %s", async (_when, wait) => {
    const { first, second, stops } = await commentWaits();
    expect(await api(person()).post(`/api/heartbeat-runs/${second.id}/cancel`).send({})).toMatchObject({ status: 200 });
    warmHolderStartWait.ms = wait;
    await t.say("And May.");
    await expect.poll(() => closed(first.id), { timeout: 40_000, interval: 100 }).toBe(true);
    // The other server's own word gives the sandbox back, not the next look at it 30 seconds later.
    await expect.poll(() => t.heard("And May."), { timeout: 20_000, interval: 250 }).toBe(1);
    expect(stops).not.toContain(false);
    const opens = await t.opens();
    expect(opens.slice(1), "the same conversation").toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    // The stopped run's sandbox was given back in the same moment. The next run has it, and keeps it to its end.
    await expect.poll(async () => (await t.runs())[2]?.status, { timeout: 20_000, interval: 100 }).toBe("succeeded");
    expect(t.boxes.size).toBe(1);
  }, 260_000);
});
