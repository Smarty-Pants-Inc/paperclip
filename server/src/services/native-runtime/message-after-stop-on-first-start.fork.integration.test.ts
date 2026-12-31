// Fork: a person stops the very first start of a task before the server has chosen its runtime, and writes again. Her next message
// begins as soon as the stopped start has nothing left to save. What isn't saved yet, or is another task's work, still holds it back.
// Real Stop route, queue, worker, PostgreSQL, object storage, executor and Runner. The sandbox provider and the model are stand-ins.
import { fork } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { agents, agentWakeupRequests, environmentLeases, executionWorkspaces, heartbeatRuns, issues } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { crossProcessWorkEnabled, startCrossProcessWork } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { registerNativeCommandTopics } from "./native-command-delivery.js";

const STOPPED = "Check April too.", NEXT = "Only April, please.", OTHER = "Another matter.";

describeEmbeddedPostgres("a message after a Stop on a task's very first start", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  /** What this server does when it is about to choose the runtime of a start. */
  let choosing: ((runId: string) => Promise<void>) | undefined;
  let letGo = () => {}, stopServer = async () => {};

  /** One case on a task of its own. It ends here and not in a hook: the fixture closes the database before any hook of ours. */
  async function onTask(body: () => Promise<void>, seeded = false) {
    const setting = process.env.PAPERCLIP_EXPERIMENTAL_INITIAL_WORKSPACE_SAVE;
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_INITIAL_WORKSPACE_SAVE", seeded ? "created-seed" : "");
    t = await refusingSandboxTask(fixture, { beforeNativeRuntimeSelection: async id => choosing?.(id) });
    // A sandbox comes back with the folder it had, as a real one does.
    t.provider.reopenRecordedFolder = true;
    try { await body(); }
    finally {
      choosing = undefined;
      letGo();
      letGo = () => {};
      await stopServer();
      // The background work looks at every task: what a failed case left open must not run in the next one.
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await t.close();
      vi.stubEnv("PAPERCLIP_EXPERIMENTAL_INITIAL_WORKSPACE_SAVE", setting);
    }
  }

  /** The server's own background work, as index.ts registers it. */
  async function startServer() {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const run = () => true, { heartbeat } = t;
    const passes = [
      registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
        sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
      heartbeat.registerResidualRecoveryWork(work, run), heartbeat.registerIssueStateRecoveryWork(work, run), heartbeat.registerDeferredReceiptWork(work, run),
      heartbeat.registerRunDispatchWork(work, run), heartbeat.registerScheduledRetryCancellationWork(work, run),
      heartbeat.registerNativeWorkspaceFinalizationWork(work, run), heartbeat.registerNativeEnvironmentSettlementWork(work, run),
      heartbeat.registerNativeResultCommitWork(work, run), heartbeat.registerUnsafeWorkspaceExportWork(work, run),
      heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    stopServer = async () => { stopServer = async () => {}; await work.stop(); };
  }

  /** The board's own Stop route, as the signed-in person. */
  const stop = (runId: string) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(t.db, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(response => response.status);
  };

  /** The same press on another server of this instance, a process of its own. */
  async function anotherServer() {
    const database = fixture.current.temporary.connectionString;
    // With PAPERCLIP_CROSS_PROCESS_WORK=true refusingSandboxTask has made this process such a server already.
    const joined = crossProcessWorkEnabled(), unregister = joined ? () => undefined : registerNativeCommandTopics(t.db);
    const endSharing = joined ? async () => undefined : await startCrossProcessWork(t.db, database);
    const child = fork(fileURLToPath(new URL("../../__tests__/helpers/stop-route-server.fork.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true" } });
    child.send({ database, companyId: t.companyId, userId: t.owner });
    const [{ port }] = await once(child, "message") as [{ port: number }];
    return { stop: async (runId: string) => (await fetch(`http://127.0.0.1:${port}/api/heartbeat-runs/${runId}/cancel`, { method: "POST",
      headers: { "content-type": "application/json" }, body: "{}" })).status,
    close: async () => { const ended = once(child, "exit"); child.disconnect(); await ended; await endSharing(); unregister(); } };
  }

  /** Her next message, through the board's own comment route. */
  const writes = () => sandboxBoard(t.db, t.pluginWorkerManager, { companyId: t.companyId, issueId: t.issueId, owner: t.owner }).comment(NEXT);

  const row = async (runId: string) => (await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
  const fenced = async (runId: string) => Boolean((await row(runId)).resultJson?.startupCancellation);
  const folderOf = async (runId: string) => remoteWorkspaceRunReferenceSchema.parse((await row(runId)).runnerProfileJson?.remoteWorkspace);
  const writerOf = async (workspaceId: string) => readRemoteWorkspaceAuthority((await t.db.select().from(executionWorkspaces)
    .where(eq(executionWorkspaces.id, workspaceId)))[0]!.metadata)!;

  /** The next start stays where this server would choose its runtime. */
  function holdBeforeRuntime() {
    let held!: (runId: string) => void, release!: () => void;
    const at = new Promise<string>(resolve => { held = resolve; }), over = new Promise<void>(resolve => { release = resolve; });
    letGo = release;
    choosing = async id => { choosing = undefined; held(id); await over; };
    return { at, release };
  }
  /** The next start of any server stays at its first order to the sandbox after its folder is there: before or after the first save. */
  function holdAtFolder(saved: boolean) {
    let held!: (runId: string) => void, release!: () => void, once = false;
    const at = new Promise<string>(resolve => { held = resolve; }), over = new Promise<void>(resolve => { release = resolve; });
    letGo = release;
    t.provider.before = async method => {
      if (once || method !== "environmentExecute") return;
      const run = (await t.runs()).at(-1), ref = remoteWorkspaceRunReferenceSchema.safeParse(run?.runnerProfileJson?.remoteWorkspace);
      if (!ref.success || ref.data.state !== "prepared" || Boolean(ref.data.snapshotId) !== saved) return;
      once = true;
      held(run!.id);
      await over;
    };
    return { at, release };
  }

  async function report() {
    const lines = (await t.runs()).map(run => `${run.id.slice(0, 8)} ${run.status} ${run.errorCode ?? "-"} ${run.runtimeMode} ${run.error?.slice(0, 200) ?? ""} due=${run.scheduledRetryAt?.toISOString()}`);
    const leases = (await t.db.select().from(environmentLeases).where(eq(environmentLeases.companyId, t.companyId))).filter(lease => lease.issueId === t.issueId)
      .map(lease => [lease.heartbeatRunId?.slice(0, 8), lease.status, lease.cleanupStatus, (lease.metadata?.remoteExecutionTermination as { state?: string } | undefined)?.state, lease.failureReason]);
    const folders = (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.sourceIssueId, t.issueId))).map(folder => {
      const at = readRemoteWorkspaceAuthority(folder.metadata);
      return at && { dirty: at.dirty, writer: at.writerRunId?.slice(0, 8), epoch: at.epoch, saved: Boolean(at.snapshotId) };
    });
    const wakes = (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)).orderBy(agentWakeupRequests.requestedAt))
      .map(wake => [wake.reason, wake.status, wake.runId?.slice(0, 8) ?? null, wake.error?.slice(0, 120) ?? null]);
    return [...lines, `wakes=${JSON.stringify(wakes)}`, `leases=${JSON.stringify(leases)}`, `folders=${JSON.stringify(folders)}`, `holds=${JSON.stringify((await t.holds()).map(hold => [hold.cause, hold.status, hold.ownerType]))}`, `turns=${(await t.turns()).length}`].join("\n");
  }
  /** How long the message waited, in milliseconds. */
  async function answered(since: number) {
    await expect.poll(() => t.heard(NEXT), { timeout: 60_000, interval: 100 }).toBeGreaterThan(0).catch(() => undefined);
    const waited = Date.now() - since;
    await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 30_000 }).toBe("succeeded").catch(() => undefined);
    return waited;
  }
  /** One turn for her message, in the folder of the stopped start, and nothing left open. */
  async function expectHeardOnce(waited: number, stopped: string, limit = 20_000) {
    const seen = await report(), last = (await t.runs()).at(-1)!;
    console.log(`[heard] ${expect.getState().currentTestName} ${waited} ms`);
    expect.soft(waited, `ms until the message was heard\n${seen}`).toBeLessThan(limit);
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(await t.heard(NEXT), seen).toBe(1);
    expect.soft((await row(stopped)).status, seen).toBe("cancelled");
    expect.soft((await t.runs()).filter(run => run.errorCode === "workspace_busy"), seen).toEqual([]);
    expect.soft((await t.holds()).filter(hold => hold.status !== "resolved"), seen).toEqual([]);
    expect((await folderOf(last.id)).workspaceId, seen).toBe((await folderOf(stopped)).workspaceId);
  }

  boxIt.each([
    ["here", "afterwards", "read from the sandbox"], ["here", "at once", "read from the sandbox"], ["here", "afterwards", "known beforehand"],
    ["on another server", "afterwards", "read from the sandbox"], ["on another server", "at once", "read from the sandbox"],
  ] as const)("Stop pressed %s before the runtime is chosen, message written %s, first save %s: it is heard at once", (where, when, save) => onTask(async () => {
    await startServer();
    const elsewhere = where === "here" ? null : await anotherServer();
    try {
      const { at, release } = holdBeforeRuntime();
      await t.say(STOPPED);
      const draining = t.drain(), run = await at;
      expect(await row(run)).toMatchObject({ status: "running", runtimeMode: "legacy", runtimeModeResolvedAt: null });
      const pressed = (elsewhere?.stop ?? stop)(run);
      await expect.poll(() => fenced(run), { timeout: 15_000 }).toBe(true);
      let since = Date.now();
      if (when === "at once") await writes();
      release();
      expect(await pressed).toBe(200);
      await draining;
      if (when === "afterwards") { since = Date.now(); await writes(); }
      await expectHeardOnce(await answered(since), run);
      expect((await t.turns()).length).toBe(1);
    } finally { await elsewhere?.close(); }
  }, save === "known beforehand"), 240_000);

  boxIt("does so too when she stops two starts in a row", () => onTask(async () => {
    await startServer();
    let last = "";
    for (const words of [STOPPED, "Check May too."]) {
      const { at, release } = holdBeforeRuntime();
      await t.say(words);
      const draining = t.drain();
      last = await at;
      const pressed = stop(last);
      await expect.poll(() => fenced(last), { timeout: 15_000 }).toBe(true);
      release();
      expect(await pressed).toBe(200);
      await draining;
    }
    const since = Date.now();
    await writes();
    await expectHeardOnce(await answered(since), last);
  }), 240_000);

  boxIt("keeps a file that wasn't saved yet: the message waits for its save, and finds it", () => onTask(async () => {
    await startServer();
    const { at, release } = holdAtFolder(false);
    await t.say(STOPPED);
    const draining = t.drain(), run = await at, folder = await folderOf(run);
    expect(await writerOf(folder.workspaceId)).toMatchObject({ dirty: true, writerRunId: run, snapshotId: null });
    writeFileSync(join(t.boxes.get(folder.providerLeaseId)!.outside(folder.remoteCwd), "prepared.txt"), "April");
    const pressed = stop(run);
    await expect.poll(() => fenced(run), { timeout: 15_000 }).toBe(true);
    release();
    expect([200, 409]).toContain(await pressed);
    await draining;
    const since = Date.now();
    await writes();
    const waited = await answered(since), last = (await t.runs()).at(-1)!, seen = await report();
    console.log(`[heard] ${expect.getState().currentTestName} ${waited} ms`);
    // The rescue of the files begins up to 15 seconds after the sandbox has stopped.
    expect.soft(waited, seen).toBeLessThan(40_000);
    expect.soft(last.status, seen).toBe("succeeded");
    expect.soft(await t.heard(NEXT), seen).toBe(1);
    const used = await folderOf(last.id), file = join(t.boxes.get(used.providerLeaseId)!.outside(used.remoteCwd), "prepared.txt");
    expect(existsSync(file) && readFileSync(file, "utf8"), seen).toBe("April");
  }), 240_000);

  boxIt.each([["has cleared up after the Stop", 20_000], ["has only heard of the Stop", 150_000]] as const)("is heard on this server when the one that %s is gone", (how, limit) => onTask(async () => {
    const other = await t.otherServer(), { at, release } = holdAtFolder(true);
    void t.say(STOPPED, {}, other.wakeup).catch(() => undefined);
    const run = await at;
    expect(await row(run)).toMatchObject({ status: "running", runtimeMode: "legacy", runtimeModeResolvedAt: null });
    const pressed = stop(run);
    await expect.poll(() => fenced(run), { timeout: 15_000 }).toBe(true);
    if (how === "has cleared up after the Stop") {
      release();
      expect(await pressed).toBe(200);
      await expect.poll(async () => (await row(run)).controllerLeaseExpiresAt, { timeout: 60_000 }).toBeNull();
      expect((await row(run)).status).toBe("cancelled");
    }
    const ended = once(other.child, "exit");
    other.child.kill("SIGKILL");
    await ended;
    release();
    await pressed;
    await startServer();
    const since = Date.now();
    await writes();
    // What a server does by itself for the runs of one that is gone. That one's lease on a start lasts a minute.
    for (const end = Date.now() + limit; Date.now() < end && !await t.heard(NEXT);) {
      await t.heartbeat.reapOrphanedRuns();
      await new Promise(resolve => setTimeout(resolve, 1_000));
    }
    await expectHeardOnce(await answered(since), run, limit);
  }), 300_000);

  boxIt("waits as before while another task works in the same folder", () => onTask(async () => {
    await startServer();
    const { at, release } = holdBeforeRuntime();
    await t.say(STOPPED);
    const draining = t.drain(), run = await at, folder = await folderOf(run);
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId)), other = randomUUID();
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Another matter", status: "in_progress", priority: "medium", assigneeAgentId: t.agentId,
      responsibleUserId: t.owner, createdByUserId: t.owner, projectId: task!.projectId, executionWorkspaceId: folder.workspaceId,
      executionWorkspacePreference: "reuse_existing", executionWorkspaceSettings: task!.executionWorkspaceSettings });
    const pressed = stop(run);
    await expect.poll(() => fenced(run), { timeout: 15_000 }).toBe(true);
    release();
    expect(await pressed).toBe(200);
    await draining;
    // The other task takes the folder, and its turn goes on.
    await t.hold("answer");
    t.workOn(other);
    await t.say(OTHER);
    await expect.poll(() => t.heard(OTHER), { timeout: 60_000 }).toBe(1);
    const working = (await t.runs()).at(-1)!;
    expect(await writerOf(folder.workspaceId)).toMatchObject({ writerRunId: working.id });
    await writes();
    await new Promise(resolve => setTimeout(resolve, 15_000));
    expect(await t.heard(NEXT), await report()).toBe(0);
    expect((await row(working.id)).status).toBe("running");
    await t.release("answer");
    await expect.poll(async () => (await row(working.id)).status, { timeout: 60_000 }).toBe("succeeded");
    t.workOn(t.issueId);
    const waited = await answered(Date.now()), seen = await report();
    console.log(`[heard] ${expect.getState().currentTestName} ${waited} ms after the other task's turn`);
    expect.soft(waited, seen).toBeLessThan(20_000);
    expect(await t.heard(NEXT), seen).toBe(1);
  }), 300_000);
});
