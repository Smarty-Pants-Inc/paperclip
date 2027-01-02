// Fork: a person's Stop on a run whose Runner was never launched has written nothing, so it costs neither the task's
// folder nor its conversation. Real Stop route, queue, worker, PostgreSQL, executor and Runner. The provider is a
// stand-in at its plug-in's RPC edge: a test holds or refuses exactly the named transfer, and nothing else.
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { chmodSync } from "node:fs";
import { chmod, stat } from "node:fs/promises";
import { dirname } from "node:path";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations, runIdentityContexts, issueRecoveryActions, environmentLeases } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { joinSplitServers } from "../../__tests__/helpers/split-server.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../recovery/ownership-invariant-report.js";
import { UNCHANGED_BASELINE_KEY } from "../remote-workspace-unchanged-baseline.js";
import { runOwnerFenceHeldSql } from "../remote-workspace-writer-hold.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { closeWarmNativeSessionsForEnvironment, warmIdleCloseRetryTiming } from "./native-session-executor.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Transfer = { direction: string; to: string };
const isSave = ({ direction, to }: Transfer) => direction === "out" && to.includes("/failover-backups/");

describeEmbeddedPostgres("a person's Stop before the run's Runner was launched", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  const idleRetryMs = warmIdleCloseRetryTiming.retryMs;
  let letGo = () => {}, stopServer = async () => {}, leave = async () => {}, joined: ReturnType<typeof createDeliveryWorkCoordinator> | null = null;
  async function join() {
    joined = createDeliveryWorkCoordinator({ owner: t.db, crossProcessQueues: true, canRun: () => true, onError: () => undefined });
    const parted = await joinSplitServers(t.db, fixture.current.temporary.connectionString, t.heartbeat, joined);
    leave = async () => { leave = async () => {}; await parted(); };
  }
  /** One case on a task of its own. With files of its own the agent's warm session is put away while the run is still being
   * prepared, before its executor. It ends here and not in a hook: the fixture closes the database before any hook of ours. */
  async function onTask(agentFiles: boolean, body: () => Promise<void>, codex = false) {
    t = await refusingSandboxTask(fixture, { agentFiles, codex });
    // With PAPERCLIP_CROSS_PROCESS_WORK=true only a server that has joined the others may start runs.
    joined = null;
    if (crossProcessWorkEnabled()) await join();
    try { await body(); }
    finally {
      letGo();
      letGo = () => {};
      warmIdleCloseRetryTiming.retryMs = idleRetryMs;
      await stopServer();
      // The background work looks at every task: what a failed case left open must not run in the next one.
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await leave();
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
    const work = joined ?? createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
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
    stopServer = async () => { stopServer = async () => {}; if (joined) { await leave(); await join(); } else await work.stop(); };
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

  const owner = async (runId: string) => (await t.db.select({ owner: nativeRunFinalizations.leaseOwner }).from(nativeRunFinalizations)
    .where(eq(nativeRunFinalizations.runId, runId)))[0]?.owner ?? null;

  boxIt.each([["is refused", false], ["hangs", false], ["is refused", true], ["hangs", true]] as const)(
    "keeps folder and conversation when the start waits for the save of the turn before, which %s (agent files: %s)", (how, agentFiles) => onTask(agentFiles, async () => {
    const first = await firstTurn();
    const { run, draining, saved } = await startThatWaitsForTheSave("Check April too.", how);
    expect((await stop(run.id)).status).toBe(200);
    // The person writes on at once. The save gets through a moment later.
    await t.say("Only April, please.");
    saved();
    await draining;
    // The background pass over parked messages takes one after 30 seconds at the earliest. The person does not wait for it.
    expect.soft(await answered("Only April, please."), "ms until the message was heard").toBeLessThan(28_000);
    await expectKept(first, "Only April, please.", 2);
  }), 240_000);

  boxIt("leaves no hold on the task when the person stops such a start and writes nothing more", () => onTask(false, async () => {
    await firstTurn();
    const { run, draining, saved } = await startThatWaitsForTheSave("Check April too.", "is refused");
    expect((await stop(run.id)).status).toBe(200);
    saved();
    await draining;
    await expect.poll(() => owner(run.id), { timeout: 60_000 }).toBeNull();
    const scope = { companyId: t.companyId, issueId: t.issueId };
    for (let pass = 0; pass < 2; pass++) {
      await t.heartbeat.reapOrphanedRuns();
      await settleUnrecoverableExecutions(t.db, new Date());
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId, onError: error => { throw error; } });
      await t.heartbeat.reconcileStrandedAssignedIssues(scope);
      await t.heartbeat.checkAssignedWorkInvariant(scope);
      await t.heartbeat.drainActiveRunExecutions();
    }
    const [task] = await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId));
    expect.soft(task!.status).toBe("in_progress");
    expect.soft(await t.db.select({ cause: issueRecoveryActions.cause }).from(issueRecoveryActions)
      .where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.status, "active")))).toEqual([]);
    expect((await t.runs()).map(each => each.status)).toEqual(["succeeded", "cancelled"]);
  }), 240_000);

  // A kept sandbox that wakes gets its disk back while the start already reads in it, so these reads may take a while. The person
  // doesn't wait for them: the Stop ends the start, and the next message is answered while the sandbox still owes the old answer.
  boxIt.each([
    ["the first read of the last Runner's state", /^sh -c test -f (\S+\/runner-state\.json.) && base64 < \1$/],
    ["the look at the saved conversation", /^sh -c test -f \S+\/runner-state\.json. && test -f \S+ && base64 < \S+$/],
  ] as const)("ends at once while %s gets no answer, and the next message goes on in the same conversation", (_name, which) => onTask(false, async () => {
    const first = await firstTurn();
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    t.provider.reopenRecordedFolder = true; // As the real plug-in, when the server fetches what the stopped start may have left.
    let answer!: () => void, asked = 0;
    const late = new Promise<void>(resolve => { answer = resolve; });
    letGo = () => answer();
    t.provider.needs = async command => {
      if (which.test(command) && ++asked === 1) await late;
      return 0;
    };
    await t.say("Check April too.");
    const draining = t.drain();
    await expect.poll(() => asked, { timeout: 60_000 }).toBe(1);
    const run = (await t.runs()).at(-1)!;
    expect((await stop(run.id)).status).toBe(200);
    await expect.poll(() => owner(run.id), { timeout: 8_000 }).toBeNull();
    expect((await t.runs()).find(row => row.id === run.id)!.status).toBe("cancelled");
    await t.say("Only April, please.");
    expect.soft(await answered("Only April, please."), "ms until the message was heard").toBeLessThan(28_000);
    letGo();
    await draining;
    await expectKept(first, "Only April, please.", 2);
  }), 240_000);

  // The provider never ran the first look, so the server asks once more. Only Codex waited for that one: Pi's start has a Stop of its own.
  boxIt("ends a Codex agent's start at once while the second look at the saved conversation gets no answer", () => onTask(false, async () => {
    expect((await t.wake())[0]!.status).toBe("succeeded");
    await startServer();
    await expect.poll(async () => (await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).closed,
      { timeout: 15_000 }).toBe(1);
    t.provider.reopenRecordedFolder = true;
    let answer!: () => void, asked = 0;
    const late = new Promise<void>(resolve => { answer = resolve; });
    letGo = () => answer();
    t.provider.needs = async (command, limit) => {
      if (!/^sh -c (?:test -[df] \S+ && )+test -f \S+ && base64 < \S+$/.test(command)) return 0;
      if (++asked === 1) throw new Error("Boat command result_unconfirmed, evidence=not_recorded (possibly ran).");
      if (asked > 2) return 0;
      // The provider cuts it at its limit.
      await Promise.race([late, new Promise(resolve => setTimeout(resolve, limit))]);
      return limit + 1;
    };
    await t.say("Check April too.");
    const draining = t.drain();
    await expect.poll(() => asked, { timeout: 60_000 }).toBe(2);
    const run = (await t.runs()).at(-1)!, pressed = Date.now();
    expect.soft((await stop(run.id)).status).toBe(200);
    await expect.poll(() => owner(run.id), { timeout: 90_000, interval: 50 }).toBeNull();
    expect.soft(Date.now() - pressed, "ms until the start was over").toBeLessThan(5_000);
    expect((await t.runs()).find(row => row.id === run.id)!.status).toBe("cancelled");
    await t.say("Only April, please.");
    await answered("Only April, please.");
    letGo();
    await draining;
    expect(await t.heard("Only April, please.")).toBe(1);
  }, true), 240_000);

  boxIt.each([false, true])("keeps folder and conversation when that save got through before the person wrote on (agent files: %s)", agentFiles => onTask(agentFiles, async () => {
    const first = await firstTurn();
    const { run, draining, saved } = await startThatWaitsForTheSave("Check April too.", "is refused");
    expect((await stop(run.id)).status).toBe(200);
    saved();
    await draining;
    await expect.poll(() => owner(run.id), { timeout: 60_000 }).toBeNull();
    await t.say("Only April, please.");
    expect.soft(await answered("Only April, please."), "ms until the message was heard").toBeLessThan(28_000);
    await expectKept(first, "Only April, please.", 2);
  }), 240_000);

  /** A start that is stopped while the server still prepares it: its row says legacy, and it has written nothing. */
  async function stoppedWhilePrepared(beforeStop?: () => void | Promise<void>) {
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"idleTimeoutMs":12000}'::jsonb` }).where(eq(agents.id, t.agentId));
    const first = await firstTurn();
    let refusing = true, refused = 0;
    letGo = () => { refusing = false; };
    warmIdleCloseRetryTiming.retryMs = 10 * 60_000;
    t.provider.refuse = transfer => refusing && isSave(transfer) && ++refused > 0;
    await expect.poll(() => refused, { timeout: 60_000 }).toBeGreaterThan(0);
    const idle = refused;
    await t.say("Check April too.");
    const draining = t.drain();
    await expect.poll(() => refused, { timeout: 60_000 }).toBeGreaterThan(idle);
    const run = (await t.runs()).at(-1)!;
    expect(run).toMatchObject({ status: "running", runtimeMode: "legacy", runtimeModeResolvedAt: null, executionStage: "preparing" });
    await beforeStop?.();
    expect((await stop(run.id)).status).toBe(200);
    return { first, run, draining };
  }

  // The warm session's idle close could not save it. The next start puts it away while it is still being prepared: the run has
  // not chosen its runtime then, and its row still says so.
  boxIt.each(["at once", "once the stopped run has wound down"] as const)(
    "keeps folder and conversation when the start was still being prepared and the person writes on %s", when => onTask(true, async () => {
      const { first, draining } = await stoppedWhilePrepared();
      if (when !== "at once") await draining;
      await t.say("Only April, please.");
      letGo();
      await draining;
      expect.soft(await answered("Only April, please."), "ms until the message was heard").toBeLessThan(28_000);
      await expectKept(first, "Only April, please.", 2);
    }), 240_000);

  // Nobody presses Stop here. The start fails while it is still being prepared: for a moment the server may not read the
  // agent's own files, so it cannot put the warm session away. The run then still holds the sandbox, and nobody asks for it.
  boxIt("goes on by itself when the start failed while it was still being prepared", () => onTask(true, async () => {
    const first = await firstTurn(), agentFolder = dirname(t.agentFiles), { mode } = await stat(agentFolder);
    letGo = () => chmodSync(agentFolder, mode);
    await chmod(agentFolder, 0);
    await t.say("Check April too.");
    await t.drain();
    const failed = (await t.runs())[1]!;
    expect(failed, failed.error ?? "start").toMatchObject({ status: "failed", runtimeMode: "legacy", errorCode: "native_predecessor_retirement_unproven" });
    const sandbox = async () => (await t.db.select({ status: environmentLeases.status }).from(environmentLeases)
      .where(eq(environmentLeases.heartbeatRunId, failed.id)))[0]!.status;
    expect(await sandbox(), "the failed run still holds the sandbox").toBe("active");
    letGo();
    await answered("Check April too.");
    expect.soft(await sandbox(), "the failed run gave the sandbox back").not.toBe("active");
    await expectKept(first, "Check April too.", 2);
  }), 240_000);

  /** The half-minute pass over what an ended owner left behind, as index.ts runs it. Its report on the unsaved folders. */
  const ownershipPass = async () => (await runOwnershipReconciliationPass(t.db, { state: createOwnershipReportState(), record: true }))
    .kinds.find(kind => kind.kind === "remote_workspace_unsaved_files")!;
  /** The same pass on another server: a process of its own, which shares nothing with this one but the database. */
  async function ownershipPassElsewhere(): ReturnType<typeof ownershipPass> {
    const here = (path: string) => fileURLToPath(new URL(path, import.meta.url));
    const { stdout } = await promisify(execFile)(process.execPath, [here("../../../node_modules/tsx/dist/cli.mjs"),
      here("../../__tests__/helpers/ownership-pass-process.fork.ts"), fixture.current.temporary.connectionString], { timeout: 60_000, maxBuffer: 16 << 20 });
    return JSON.parse(stdout.split("\n").find(line => line.startsWith("OWNERSHIP "))!.slice("OWNERSHIP ".length));
  }
  /** The box provider answers nothing until it is let go, so a run that needs it to wind down stays at work. */
  function slowProvider() {
    const manager = t.pluginWorkerManager as unknown as { call: (...args: unknown[]) => Promise<unknown> }, call = manager.call;
    let release!: () => void, asked = 0;
    const over = new Promise<void>(resolve => { release = resolve; });
    manager.call = async (...args) => { asked++; await over; return call(...args); };
    return { asked: () => asked, letGo: () => { manager.call = call; release(); } };
  }
  const ownerAtWork = async (runId: string) => (await t.db.select({ held: runOwnerFenceHeldSql() }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.held;
  const folder = async () => (await workspace()).metadata as { remoteWorkspace: { dirty: boolean; writerRunId: string | null }; remoteWorkspaceAbandonedEpochs?: unknown };

  // The pass comes every half minute, whatever a stopped run is still doing. With a slow provider that takes longer than one round.
  boxIt.each(["the same server", "another server"] as const)(
    "keeps folder and conversation when the ownership pass of %s comes while the stopped run still winds down", where => onTask(true, async () => {
      const pass = where === "another server" ? ownershipPassElsewhere : ownershipPass;
      let provider: ReturnType<typeof slowProvider> | undefined;
      try {
        const { first, run, draining } = await stoppedWhilePrepared(async () => {
          // This server makes the same pass by its own clock. It rests here, so that the pass is the other server's.
          if (where === "another server") await stopServer();
          provider = slowProvider();
        });
        await expect.poll(() => provider!.asked(), { timeout: 30_000 }).toBeGreaterThan(0);
        const { verdicts, settled } = await pass();
        expect(await ownerAtWork(run.id), "the pass came while its owner was still at work").toBe(true);
        expect.soft({ gone: verdicts.gone, settled }).toEqual({ gone: 1, settled: 0 });
        expect.soft((await folder()).remoteWorkspaceAbandonedEpochs, "the folder was given up").toBeUndefined();
        letGo();
        provider!.letGo();
        await draining;
        // The next round, once it is done.
        await pass();
        if (where === "another server") await startServer();
        expect.soft((await folder()).remoteWorkspaceAbandonedEpochs, "the folder was given up").toBeUndefined();
        await t.say("Only April, please.");
        expect.soft(await answered("Only April, please."), "ms until the message was heard").toBeLessThan(28_000);
        await expectKept(first, "Only April, please.", 2);
        expect(await pass(), "nothing is left to settle").toMatchObject({ inProgress: 0, settled: 0 });
      } finally { provider?.letGo(); }
    }), 240_000);

  // As before. A server that died in the middle leaves exactly this: the run still being prepared, and a fence that ran out.
  boxIt.each([["hands a folder on that is proven to be as it was saved", true], ["gives a folder up that is not proven to be as it was saved", false]] as const)(
    "still %s once nobody is at work there", (_what, proven) => onTask(true, async () => {
      const { run, draining } = await stoppedWhilePrepared();
      letGo();
      await draining;
      await expect.poll(() => ownerAtWork(run.id), { timeout: 60_000 }).toBe(false);
      await t.db.update(heartbeatRuns).set({ executionStage: "preparing", controllerLeaseExpiresAt: new Date(Date.now() - 1_000) }).where(eq(heartbeatRuns.id, run.id));
      const { id, metadata } = await workspace(), { [UNCHANGED_BASELINE_KEY]: proof, ...unproven } = metadata as Record<string, unknown>;
      expect(proof).toMatchObject({ runId: run.id });
      if (!proven) await t.db.update(executionWorkspaces).set({ metadata: unproven }).where(eq(executionWorkspaces.id, id));
      expect(await ownershipPass()).toMatchObject({ settled: 1 });
      const { remoteWorkspace, remoteWorkspaceAbandonedEpochs } = await folder();
      expect(remoteWorkspace).toMatchObject({ dirty: false, writerRunId: null });
      expect(remoteWorkspaceAbandonedEpochs === undefined).toBe(proven);
    }), 240_000);

  /** Another member of the company writes on the task, as the board's own route does. */
  async function anotherPersonSays(body: string) {
    const person = randomUUID();
    await t.db.insert(authUsers).values({ id: person, name: "Another", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: person, principalType: "user", status: "active", membershipRole: "owner" });
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: person, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    return { person, comment: comment!.id };
  }

  /** The server's next try of a failed start can't be written, so that none waits when the next person writes. */
  async function noNextTry() {
    await t.db.execute(sql.raw(`create function no_next_try() returns trigger language plpgsql as $$ begin raise exception 'the next try is refused'; end $$`));
    await t.db.execute(sql.raw(`create trigger no_next_try before insert on heartbeat_runs for each row when (new.retry_of_run_id is not null) execute function no_next_try()`));
    return async () => { await t.db.execute(sql.raw(`drop function if exists no_next_try cascade`)); };
  }

  // A start that a person stopped while it waited did no work: whoever writes next goes on in the task's conversation, as with any message. The
  // next turn after a start that failed is a run of the one who writes, and another person than the one it worked for begins anew.
  boxIt.each([["goes on", "a Stop"], ["begins a new conversation", "a failed save, and no next try waits"]] as const)(
    "%s for another person after the start that waited was ended by %s", (what, ending) => onTask(false, async () => {
      const first = await firstTurn();
      const { run, draining, saved } = await startThatWaitsForTheSave("Check April too.", "is refused");
      const again = ending === "a Stop" ? null : await noNextTry();
      try {
        if (ending === "a Stop") expect((await stop(run.id)).status).toBe(200);
        await draining;
        const ended = (await t.runs()).find(row => row.id === run.id)!;
        expect(ended).toMatchObject({ status: ending === "a Stop" ? "cancelled" : "failed", responsibleUserId: t.owner });
        expect(await events(run.id)).toContain("native.predecessor_wait_ended");
        // The server is done with the failed start when it has saved the message for the first person's next one.
        if (again) await expect.poll(async () => (await t.db.select({ status: agentWakeupRequests.status, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
          .where(eq(agentWakeupRequests.agentId, t.agentId))).some(wake => wake.status === "deferred_issue_execution" && wake.payload?.preDispatchInputOnly === true), { timeout: 30_000 }).toBe(true);
        expect(await t.runs()).toHaveLength(2);
      } finally { await again?.(); }
      saved();
      const { person, comment } = await anotherPersonSays("Only June, please.");
      await answered("Only June, please.", 180_000);
      const seen = await report(), last = (await t.runs()).at(-1)!;
      expect(await t.heard("Only June, please."), seen).toBe(1);
      // The run opened for the one who wrote. The first person's own message can still join its turn later.
      expect.soft((await t.db.select({ person: runIdentityContexts.responsibleUserId, cause: runIdentityContexts.cause }).from(runIdentityContexts)
        .where(and(eq(runIdentityContexts.runId, last.id), eq(runIdentityContexts.messageId, comment)))), seen).toEqual([{ person, cause: "instruction" }]);
      const same = what === "goes on", turns = await t.turns();
      expect.soft(last.nativeSessionId === first.nativeSessionId, seen).toBe(same);
      expect.soft(new Set((await t.opens()).map(open => open.thread)).size, seen).toBe(same ? 1 : 2);
      expect.soft(turns.at(-1)!.before, "the turns it knows").toBe(same ? turns.length - 1 : 0);
    }), 480_000);

  // The server's next try is that start once more: the same person's, in the same conversation. Somebody else's message meanwhile doesn't
  // join it, because the try works with the first person's access (waiting-try-person.fork.ts). It gets the turn after it.
  boxIt("leaves the server's next try, which waits already, to the person the start worked for when another person writes", () => onTask(false, async () => {
    const first = await firstTurn();
    const { run, draining, saved } = await startThatWaitsForTheSave("Check April too.", "is refused");
    await draining;
    await expect.poll(async () => (await t.runs()).at(-1)!, { timeout: 30_000 }).toMatchObject({ retryOfRunId: run.id, status: "scheduled_retry" });
    const { comment, person } = await anotherPersonSays("Only June, please.");
    // The save is still refused, so the try can't have begun.
    const waits = (await t.runs()).at(-1)!;
    expect(waits).toMatchObject({ retryOfRunId: run.id, startedAt: null, responsibleUserId: t.owner });
    expect(waits.contextSnapshot?.wakeCommentIds).not.toContain(comment);
    saved();
    await answered("Only June, please.", 180_000);
    const seen = await report(), [retry, last] = (await t.runs()).slice(-2);
    expect(retry, seen).toMatchObject({ id: waits.id, status: "succeeded", responsibleUserId: t.owner, nativeSessionId: first.nativeSessionId });
    expect(last, seen).toMatchObject({ status: "succeeded", responsibleUserId: person, nativeSessionId: first.nativeSessionId });
    expect.soft(new Set((await t.opens()).map(open => open.thread)).size, seen).toBe(1);
    expect.soft((await t.turns()).map(turn => turn.before), seen).toEqual([0, 1, 2]);
    for (const words of ["Check April too.", "Only June, please."]) expect.soft(await t.heard(words), words).toBe(1);
  }), 480_000);
});
