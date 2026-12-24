// Fork: when the sandbox provider itself says that a box is gone, nothing in it can still be saved. The next message does not wait out the time
// a release keeps a box for a save that is owed. Real Stop route, queue, worker, PostgreSQL, executor and Runner. The provider is a stand-in at
// its plug-in's RPC edge.
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, environmentLeases, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { readWarmCloseOwed, WARM_CLOSE_HOLD_MS } from "../warm-close-owed.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { warmIdleCloseRetryTiming } from "./native-session-executor.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Transfer = { direction: string; to: string };
const isSave = ({ direction, to }: Transfer) => direction === "out" && to.includes("/failover-backups/");

describeEmbeddedPostgres("a box that the provider says is gone, while its save is owed", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  const idleRetryMs = warmIdleCloseRetryTiming.retryMs;
  let letGo = () => {}, stopServer = async () => {};
  /** One case on a task of its own. With files of its own the agent's warm session is put away while the run is still being
   * prepared, before its executor. It ends here and not in a hook: the fixture closes the database before any hook of ours. */
  async function onTask(agentFiles: boolean, body: () => Promise<void>) {
    t = await refusingSandboxTask(fixture, { agentFiles });
    t.provider.reopenRecordedFolder = true;
    try { await body(); }
    finally {
      letGo();
      letGo = () => {};
      warmIdleCloseRetryTiming.retryMs = idleRetryMs;
      await stopServer();
      // The background work looks at every task: what a failed case left open must not run in the next one.
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await t.close();
    }
  }

  /** The board's own Stop route, as the signed-in person. */
  function stop(runId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(t.db));
    app.use(errorHandler);
    return request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(response => response);
  }

  async function firstTurn() {
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    await startServer();
    return first!;
  }

  const workspace = async () => (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.companyId, t.companyId))
    ).find(row => row.sourceIssueId === t.issueId)!;
  const events = async (runId: string) => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
    .where(eq(heartbeatRunEvents.runId, runId))).map(event => event.type);

  /** The server's own background work, as index.ts registers it: a parked message is released by it and by nothing else. */
  async function startServer() {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const run = () => true, { heartbeat } = t;
    const cleanup = registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
      sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } });
    const recovery = registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      heartbeat.resumeRemoteStopComments, run);
    const passes = [cleanup, recovery, heartbeat.registerResidualRecoveryWork(work, run), heartbeat.registerIssueStateRecoveryWork(work, run),
      heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    stopServer = async () => { stopServer = async () => {}; await work.stop(); };
  }

  /** Until the person's words were answered. How long that may take is the caller's bound. */
  async function answered(words: string, timeout = 90_000) {
    const since = Date.now();
    await expect.poll(() => t.heard(words), { timeout, interval: 100 }).toBeGreaterThan(0).catch(() => undefined);
    const waited = Date.now() - since;
    await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 30_000 }).toBe("succeeded").catch(() => undefined);
    return waited;
  }

  /** What a failed expectation shows: each run, how it ended, and what it recorded. */
  async function report() {
    const lines = await Promise.all((await t.runs()).map(async run => `${run.status} ${run.errorCode ?? "-"} ${run.runtimeMode} session=${run.nativeSessionId} `
      + `events=${[...new Set(await events(run.id))].join(",")}`));
    return [...lines, `opens=${JSON.stringify(await t.opens())}`, `turns=${JSON.stringify((await t.turns()).map(turn => turn.before))}`].join("\n");
  }

  /** Same folder, same conversation with all of its turns, nothing given up, and the person heard once. */
  async function expectKept(first: typeof heartbeatRuns.$inferSelect, words: string, atLeast: number) {
    const seen = await report(), last = (await t.runs()).at(-1)!, [opened] = await t.opens();
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft((await workspace()).metadata?.remoteWorkspaceAbandonedEpochs, "the folder was given up").toBeUndefined();
    expect.soft((last.runnerProfileJson as any)?.remoteWorkspace?.remoteCwd, seen).toBe((first.runnerProfileJson as any).remoteWorkspace.remoteCwd);
    expect.soft(last.nativeSessionId, seen).toBe(first.nativeSessionId);
    expect.soft((await t.opens()).every(open => open.thread === opened!.thread), "one provider conversation").toBe(true);
    const turns = await t.turns();
    expect.soft(turns.length, seen).toBeGreaterThanOrEqual(atLeast);
    expect.soft(turns.map(turn => turn.before), "each turn knew every turn before it").toEqual(turns.map((_turn, index) => index));
    expect.soft(await t.heard("Check April too."), "the stopped message is not repeated").toBeLessThanOrEqual(1);
    expect(await t.heard(words)).toBe(1);
  }

  /** The next message must put the warm session away first, and that save is owed: it hangs, or is refused each time.
   * Resolves once the start waits for it. */
  async function startThatWaitsForTheSave(words: string, how: "hangs" | "is refused") {
    let release!: () => void, tries = 0, owed = true;
    const over = new Promise<void>(resolve => { release = resolve; });
    letGo = () => { owed = false; release(); };
    t.provider.refuse = async transfer => {
      if (!owed || !isSave(transfer) || (await t.runs()).length < 2) return false;
      tries++;
      if (how === "hangs") await over;
      return how === "is refused";
    };
    await t.say(words, { refreshTools: true });
    const draining = t.drain();
    await expect.poll(() => tries, { timeout: 60_000 }).toBeGreaterThan(0);
    const run = (await t.runs()).at(-1)!;
    expect(run.status).toBe("running");
    return { run, draining, saved: () => letGo() };
  }

  /** The mark on the lease whose box is kept for its owed save. */
  const kept = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId)))
    .flatMap(lease => readWarmCloseOwed(lease) ?? []);

  async function boxLostAfterStop(how: "hangs" | "is refused", box: "gone" | "stopped" = "gone") {
    const first = await firstTurn();
    const { run, draining, saved } = await startThatWaitsForTheSave("Check April too.", how);
    expect((await stop(run.id)).status).toBe(200);
    for (const [id, each] of [...t.boxes]) {
      if (box === "stopped") { each.halt(); continue; }
      t.boxes.delete(id);
      await each.stop();
    }
    const lostAt = Date.now();
    await t.say("Only April, please.");
    // A stopped box still has its files. They cannot be fetched until it is started again.
    if (box === "gone") saved();
    return { first, draining, lostAt, saved };
  }

  boxIt.each(["hangs", "is refused"] as const)("starts the next message without waiting out the hold when the save %s", how => onTask(false, async () => {
    const { first, draining, lostAt } = await boxLostAfterStop(how);
    await draining;
    await answered("Only April, please.", 2 * WARM_CLOSE_HOLD_MS);
    const waited = Date.now() - lostAt;
    expect.soft(waited, "ms until the message was answered").toBeLessThan(WARM_CLOSE_HOLD_MS / 2);
    await expectKept(first, "Only April, please.", 2);
  }), 900_000);

  // Silence is no proof, and a box that is only stopped or archived still has the files.
  boxIt.each(["unknown", "stopped"] as const)("keeps waiting while the provider says that the box is %s", state => onTask(false, async () => {
    t.provider.inspect = () => state;
    const { first, draining, saved } = await boxLostAfterStop("is refused", state === "stopped" ? "stopped" : "gone");
    await expect.poll(async () => Math.max(0, ...(await kept()).map(owed => owed.failedCloses)), { timeout: 150_000 }).toBeGreaterThan(1);
    expect(await t.heard("Only April, please.")).toBe(0);
    t.provider.inspect = undefined;
    saved();
    await draining;
    if (state === "unknown") return;
    await answered("Only April, please.", 2 * WARM_CLOSE_HOLD_MS);
    await expectKept(first, "Only April, please.", 2);
  }), 900_000);
});
