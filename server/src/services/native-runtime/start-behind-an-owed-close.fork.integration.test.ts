// Fork: an agent's sandbox is lost while the server still holds the conversation in it, and the person writes. Her start falls while it is
// prepared, and its lease still owes the close of that conversation: every new start of the task is turned away meanwhile. The server
// made one of its own all the same. The page said "working" without Retry, and one more message only joined the start that couldn't begin.
// Real task routes, queue, workers, PostgreSQL, executor and Runner. The provider and the sandbox service are stand-ins; the clock is moved.
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeAll, expect } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { agents, environmentLeases, nativeHarnessBackups } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { getStorageService } from "../../storage/index.js";
import { currentControllerBootId, currentProcessStartedAtMs } from "../controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { WARM_CLOSE_OWED_KEY } from "../warm-close-owed.js";

const WORDS = "Check April too.", MORE = "And May as well.";

describeEmbeddedPostgres("a fallen start whose sandbox still owes a close", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopServer: undefined | (() => Promise<void>);
  // Ahead of the fixture's own hook, which closes the database. What one case left open must not run in the next one.
  afterEach(async () => {
    await t?.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
    await stopServer?.(); stopServer = undefined; await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  beforeAll(async () => { await currentProcessStartedAtMs(); }); // A server knows its own start time before its first claim.
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  let nextLook: () => number | null = () => null, told: string[] = [];
  async function startServer() {
    const canRun = () => true, { heartbeat } = t;
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun, onError: () => undefined }), { register } = work;
    // The worker that gives up the sandboxes of ended runs: what it was told, and when it means to look again.
    work.register = (queue, worker) => register(queue, queue !== DELIVERY_QUEUES.orphanActiveLeases ? worker
      : (nextLook = () => worker.nextRunAt?.() ?? null, { ...worker, onSettled: hints => { told.push(...hints ?? []); worker.onSettled?.(hints); } }));
    const signals = deploymentNotifications(t.db, work, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopServer = async () => { await signals.stop(); await work.stop(); };
    await signals.ready();
    await Promise.all([heartbeat.registerResidualRecoveryWork(work, canRun), heartbeat.registerDeferredReceiptWork(work, canRun), heartbeat.registerRunDispatchWork(work, canRun),
      registerEnvironmentCleanupWork(t.db, work, { canRun, minimumSpacingMs: 1_000, sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
    ].map(pass => pass.ready));
  }
  /** The task's page, as the signed-in person. */
  function page() {
    const app = express();
    app.use(express.json(), (req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never; next(); });
    app.use("/api", issueRoutes(t.db, getStorageService(), { pluginWorkerManager: t.pluginWorkerManager }), errorHandler);
    return request(app);
  }
  const offersRetry = async () => { const seen = (await page().get(`/api/issues/${t.issueId}`)).body.interruption; return seen?.canRetry === true && !seen.retryRefusal; };
  const write = async (body: string) => { expect(await page().post(`/api/issues/${t.issueId}/comments`).send({ body })).toMatchObject({ status: 201 }); };
  /** The server's regular look at a task that is assigned and at which nobody works. */
  const look = async () => (await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId }))?.outcome;
  async function answeredOnce(words: string) {
    await expect.poll(async () => await t.heard(words) > 0 && (await t.runs()).at(-1)!.status, { timeout: 60_000, interval: 250 }).toBe("succeeded");
    expect(await t.heard(words)).toBe(1);
    expect(new Set((await t.opens()).map(open => open.thread)).size, "the same conversation").toBe(1);
  }
  /** A good turn, then the sandbox is lost: the provider says yes to a resume, and nothing answers after it. Her start falls. */
  async function fallenStart() {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).some(backup => backup.status === "current"), { timeout: 30_000 }).toBe(true);
    const [lost, box] = [...t.boxes][0]!;
    const service = t.pluginWorkerManager as unknown as { call: (...input: any[]) => Promise<unknown> }, call = service.call;
    service.call = async (plugin, method, params, ...rest) => {
      if ((params?.providerLeaseId ?? params?.lease?.providerLeaseId) !== lost) return call(plugin, method, params, ...rest);
      if (method === "environmentInspectLease") return { state: "unknown", providerLeaseId: lost };
      if (method === "environmentResumeLease") return { providerLeaseId: lost, metadata: { remoteCwd: params.requestedCwd ?? params.leaseMetadata?.remoteCwd } };
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat command result_unconfirmed, evidence=unknown (possibly ran)." });
    };
    await box.stop(); t.boxes.delete(lost); t.running.delete(lost);
    await startServer(); await write(WORDS);
    await expect.poll(async () => (await t.runs())[1]?.status, { timeout: 60_000, interval: 250 }).toBe("failed");
    await t.heartbeat.drainActiveRunExecutions(); const fallen = (await t.runs())[1]!;
    expect(fallen).toMatchObject({ errorCode: "setup_failed", runtimeMode: "legacy" });
    // The one try to close the conversation in the lost sandbox fails. The worker that gives such a sandbox up has heard of it, looks while
    // the close may still be tried, and then has no reason to look again.
    const lease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, fallen.id)))[0]!;
    await expect.poll(async () => (await lease()).metadata![WARM_CLOSE_OWED_KEY], { message: "it names no server", timeout: 40_000, interval: 250 })
      .toEqual({ leaseId: expect.any(String), since: expect.any(String), failedCloses: 1 });
    const word = JSON.stringify({ companyId: t.companyId, leaseId: (await lease()).id });
    told = [];
    await t.db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.orphanActiveLeases, word));
    await expect.poll(() => told.includes(word) && nextLook() === null, { timeout: 60_000, interval: 100 }).toBe(true);
    expect((await lease()).status).toBe("active");
    // Five and a half minutes go by. A fallen start is looked at again then.
    await advanceStoredTimeBesideWork(t.db, 331_000);
  }
  boxIt("gets no new start by itself, keeps Retry on the page, and one more message is answered", async () => {
    await fallenStart();
    for (let looks = 0; looks < 2; looks++) {
      await look();
      expect((await t.runs()).map(run => run.status), "no start that can't begin").toEqual(["succeeded", "failed"]);
      expect(await offersRetry()).toBe(true);
      await advanceStoredTimeBesideWork(t.db, 600_000);
    }
    await write(MORE); await answeredOnce(MORE);
  }, 240_000);
  const giveUp = () => t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
  boxIt.each<[string, () => Promise<unknown>]>([
    ["the sandbox was given up", giveUp],
    // Written by hand, as the release of a run that borrowed the conversation writes it. Such a release is tried again until the hold ends.
    ["the close names the server that owes it", () => t.db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata},
      ${`{${WARM_CLOSE_OWED_KEY},borrowedCloseBootId}`}::text[], to_jsonb(${currentControllerBootId()}::text))` }).where(eq(environmentLeases.issueId, t.issueId))],
  ])("gets the server's own start as soon as somebody sees to the close: %s", async (_how, seesToIt) => {
    await fallenStart();
    expect(await look()).toBe("waiting_on_recovery");
    await seesToIt();
    expect(await look()).toBe("repaired");
    await giveUp(); await answeredOnce(WORDS);
  }, 240_000);
  boxIt("gets the server's own start as before when it left no sandbox behind", async () => {
    t = await refusingSandboxTask(fixture);
    t.provider.refuseAcquire = true;
    await startServer(); await write(WORDS);
    await expect.poll(async () => (await t.runs())[0]?.status, { timeout: 60_000, interval: 250 }).toBe("failed");
    await t.heartbeat.drainActiveRunExecutions(); t.provider.refuseAcquire = false;
    await advanceStoredTimeBesideWork(t.db, 331_000);
    expect(await look()).toBe("repaired");
    await answeredOnce(WORDS);
  }, 240_000);
});
