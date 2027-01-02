// Fork: a run waits for the server that holds the conversation warm. That server closes its session in the sandbox and saves it. When the
// waiting run ended meanwhile, the sandbox was stopped under it, because the waiting run's lease named the same one: the close could
// never finish, and the person's next message waited ten minutes for it. Real task route, queue, workers, PostgreSQL, executor and
// Runner; the other server is a process of its own. The provider and the sandbox service are stand-ins.
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterEach, beforeAll, expect, vi } from "vitest";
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

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a waiting run that ends while the other server closes its session", () => {
  // Hooks run in list order: close the warm sessions before nativeRestartFixture closes the database.
  afterEach(async () => {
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

  /** One turn on the other server, which keeps the session warm. Then a comment starts a run here. */
  async function commentAfterTurn(unsaved = false) {
    await setup();
    // As on a server that saves a turn only when its session closes.
    if (unsaved) vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "");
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
    return { first: first!, stops };
  }
  /** That run waits. */
  async function commentWaits() {
    const { first, stops } = await commentAfterTurn();
    await t.say(WORDS);
    await startWorkers();
    await expect.poll(async () => waitOf((await t.runs())[1]!.id), { timeout: 40_000, interval: 20 }).toMatchObject({ runId: first.id });
    return { first, second: (await t.runs())[1]!, stops };
  }
  const coordinatorOf = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0];
  const waitOf = async (runId: string) => (await coordinatorOf(runId))?.failureDetail?.waitingForOwner;
  const leaseOf = async (runId: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId)))[0];
  const closed = async (runId: string) => (await coordinatorOf(runId))!.failureDetail?.warmSessionClosed != null;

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

  boxIt("answers a message written right after the Stop", async () => {
    const { first, second, stops } = await commentWaits();
    expect(await api(person()).post(`/api/heartbeat-runs/${second.id}/cancel`).send({})).toMatchObject({ status: 200 });
    await t.say("And May.");
    await expect.poll(() => closed(first.id), { timeout: 40_000, interval: 100 }).toBe(true);
    // The other server's own word gives the sandbox back, not the next look at it 30 seconds later.
    await expect.poll(() => t.heard("And May."), { timeout: 20_000, interval: 250 }).toBe(1);
    expect(stops).not.toContain(false);
    const opens = await t.opens();
    expect(opens.slice(1), "the same conversation").toEqual([{ event: "resume", thread: opens[0]!.thread }]);
  }, 260_000);

  /** The sandbox answers the run's next order only when it is told to: the run has its conversation's record by then, and no wait yet. */
  async function stopBeforeTheWait(firstId: string, by: "a person" | "a budget") {
    let reached!: () => void, goOn!: () => void;
    const atOrder = new Promise<void>(resolve => { reached = resolve; }), stopped = new Promise<void>(resolve => { goOn = resolve; });
    t.provider.before = async () => {
      const [, second] = await t.runs();
      if (second?.runtimeMode !== "native") return;
      reached();
      await stopped;
    };
    await startWorkers();
    await t.say(WORDS);
    await atOrder;
    const [first, second] = await t.runs();
    expect(first!.id).toBe(firstId);
    // It carries the number of the first run's Runner, and has started none.
    expect(second!.processPid).toBe(first!.processPid);
    expect(second!.processPid).not.toBeNull();
    const stopping = by === "a budget" ? t.heartbeat.cancelBudgetScopeWork({ companyId: t.companyId, scopeType: "agent", scopeId: t.agentId })
      : api(person()).post(`/api/heartbeat-runs/${second!.id}/cancel`).send({}).expect(200).then(() => undefined);
    await expect.poll(async () => JSON.stringify((await t.runs())[1]!.resultJson ?? {}), { timeout: 20_000, interval: 20 }).toMatch(/ancellation/);
    t.provider.before = undefined;
    goOn();
    await stopping;
    expect(await waitOf(second!.id), "the Stop came before the wait was recorded").toBeUndefined();
    return second!;
  }

  // A budget's stop waits as it does when the wait is recorded: the other server's turn is saved first.
  boxIt.each(["a person", "a budget"] as const)("lets the other server close its session when %s stops the run before its wait is recorded", async by => {
    const { first, stops } = await commentAfterTurn(true);
    const second = await stopBeforeTheWait(first.id, by);
    await expect.poll(() => closed(first.id), { timeout: 60_000, interval: 100 }).toBe(true);
    await expect.poll(async () => (await leaseOf(second.id))?.status, { timeout: 60_000, interval: 250 }).toBe("released");
    expect(stops).toEqual([true]);
    if (by === "a budget") return;
    await t.say("And May.");
    await expect.poll(() => t.heard("And May."), { timeout: 60_000, interval: 250 }).toBe(1);
    const opens = await t.opens();
    expect(opens.slice(1), "the same conversation").toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    expect((await t.turns()).at(-1)!.before, "with the last turn in it").toBe(1);
    expect(t.boxes.size).toBe(1);
  }, 260_000);
});
