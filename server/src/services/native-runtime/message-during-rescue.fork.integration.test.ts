// Fork: a message written while the server still rescues the files of the answered turn is heard once that rescue is through, also when the
// rescue's first try has already failed. Real queue, worker, PostgreSQL, executor and Runner. The provider is a stand-in at its plug-in's RPC edge.
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { agents, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { warmIdleCloseRetryTiming } from "./native-session-executor.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

// The rescue leaves the conversation of the turn five minutes to be saved before it stops the box. Here nothing can be saved meanwhile.
vi.mock("../warm-close-owed.js", async original => ({ ...await original<typeof import("../warm-close-owed.js")>(), WARM_CLOSE_HOLD_MS: 20_000 }));

describeEmbeddedPostgres("a message while the answered turn's files are being rescued", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);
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

  /** The words got one finished answer, and nothing is done again in the ten seconds after it. */
  async function expectAnsweredOnce(words: string) {
    const before = { runs: (await t.runs()).length, turns: (await t.turns()).length };
    expect((await t.runs()).at(-1)!.status, await report()).toBe("succeeded");
    await new Promise(resolve => setTimeout(resolve, 10_000));
    expect({ runs: (await t.runs()).length, turns: (await t.turns()).length }, `nothing starts after the answer\n${await report()}`).toEqual(before);
    expect(await t.heard(words)).toBe(1);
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
    await expectAnsweredOnce(words);
  }

  /** An answered turn whose files nobody can fetch, until so many seconds after the server itself gave the save up. */
  async function answeredInAnOutage(mode: "warm" | "per_turn", whileSaving: (run: typeof heartbeatRuns.$inferSelect) => Promise<void>) {
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || ${JSON.stringify({ lifecycleMode: mode })}::jsonb` }).where(eq(agents.id, t.agentId));
    const first = await firstTurn();
    let owed = true, tries = 0;
    letGo = () => { owed = false; };
    t.provider.refuse = async transfer => owed && transfer.direction === "out" && (await t.turns()).length > 1 && ++tries > 0;
    await t.say("Check May.");
    const draining = t.drain();
    await expect.poll(() => tries, { timeout: 90_000 }).toBeGreaterThan(0);
    await expect.poll(async () => (await finalization((await t.runs()).at(-1)!.id))?.phase, { timeout: 60_000 }).toBe("retryable_failure");
    await whileSaving((await t.runs()).at(-1)!);
    const run = (await t.runs()).at(-1)!;
    await expect.poll(async () => (await runOf(run.id)).status, { timeout: 240_000, interval: 500 }).not.toBe("running");
    return { first, run, draining };
  }
  const finalization = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0];
  const runOf = async (runId: string) => (await t.runs()).find(run => run.id === runId)!;

  /** What the rescue of this run's files has recorded so far. */
  const rescue = async (runId: string) => (await t.holds()).filter(hold => hold.cause === "native_workspace_sync_out_retry_exhausted" && hold.evidence.runId === runId)
    .map(hold => (hold.evidence.systemRecovery ?? {}) as { state?: string; attempts?: number })[0];

  /** The rescue has tried once, and the outage still lasts: the box is stopped, the files are still in it, and the next try is due in half a minute. */
  async function rescueTriedOnce(mode: "warm" | "per_turn", pressed = false) {
    const found = await answeredInAnOutage(mode, async ({ id }) => { if (pressed) expect((await stop(id)).status).toBe(200); });
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    await expect.poll(async () => {
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments) ?? []);
      // The server's own background work can be at the first try. It counts once it has ended.
      const { attempts, state } = await rescue(found.run.id) ?? {};
      return { attempts, state };
    }, { timeout: 60_000, interval: 1_000 }).toEqual({ attempts: 1, state: "scheduled" });
    return found;
  }
  const tell = async (label: string, waited: number) => process.stdout.write(`PROBE ${label}: heard ${await t.heard("Only April, please.")} time(s) after ${waited} ms; `
    + `${JSON.stringify((await t.holds()).map(hold => [hold.cause, hold.status, hold.outcome, (hold.evidence as any).systemRecovery?.state]))}\n`);

  boxIt.each([["warm", false, "this server"], ["per_turn", false, "this server"], ["warm", true, "this server"], ["per_turn", false, "another server"]] as const)(
    "is heard once in the same conversation, %s Runner, Stop pressed: %s, written on %s", (mode, pressed, where) => onTask(false, async () => {
      const other = where === "another server" ? await t.otherServer() : null;
      const { first, run, draining } = await rescueTriedOnce(mode, pressed);
      const end = setTimeout(letGo, 5_000);
      try {
        await t.say("Only April, please.", {}, other?.wakeup);
        const waited = await answered("Only April, please.", 200_000);
        await draining;
        await tell(`${mode} ${pressed} ${where}`, waited);
        await expectKept(first, "Only April, please.", 3);
        expect((await runOf(run.id)).status, "the answered turn's own end").toBe("succeeded");
      } finally { clearTimeout(end); }
    }), 600_000);

  // The message waits for the rescue, not for its success.
  boxIt("is heard when the box is lost while the message waits", () => onTask(false, async () => {
    const { draining } = await rescueTriedOnce("per_turn");
    await t.say("Only April, please.");
    for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
    letGo();
    const waited = await answered("Only April, please.", 480_000);
    await draining;
    await tell("box lost", waited);
    await expectAnsweredOnce("Only April, please.");
    expect(await t.turns(), "the answered turn is not done again").toHaveLength(3);
  }), 900_000);
});
