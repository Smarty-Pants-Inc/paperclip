// Fork: a person's Stop while no file leaves the box costs no conversation: the next message waits for the server's own rescue of the answered turn, as it does
// without a Stop. Real Stop route, queue, worker, PostgreSQL, executor and Runner. The provider is a stand-in at its plug-in's RPC edge.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companyMemberships, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { warmIdleCloseRetryTiming } from "./native-session-executor.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a person's Stop while no file leaves the box after the answer", () => {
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
  }

  /** An answered turn whose files nobody can fetch, until so many seconds after the server itself gave the save up. */
  async function answeredInAnOutage(mode: "warm" | "per_turn", whileSaving: (run: typeof heartbeatRuns.$inferSelect) => Promise<void>, endless = false) {
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || ${JSON.stringify({ lifecycleMode: mode })}::jsonb` }).where(eq(agents.id, t.agentId));
    const first = await firstTurn();
    let owed = true, tries = 0;
    letGo = () => { owed = false; };
    t.provider.refuse = async transfer => owed && transfer.direction === "out" && (await t.turns()).length > 1 && ++tries > 0;
    if (endless) { await t.answersStop(); await t.endlessTurns(true); }
    await t.say("Check May.");
    const draining = t.drain();
    if (endless) {
      await expect.poll(async () => (await t.turns()).length, { timeout: 90_000 }).toBe(2);
      await whileSaving((await t.runs()).at(-1)!);
      await t.endlessTurns(false);
    } else {
      await expect.poll(() => tries, { timeout: 90_000 }).toBeGreaterThan(0);
      await expect.poll(async () => (await finalization((await t.runs()).at(-1)!.id))?.phase, { timeout: 60_000 }).toBe("retryable_failure");
      await whileSaving((await t.runs()).at(-1)!);
    }
    const run = (await t.runs()).at(-1)!;
    await expect.poll(async () => (await runOf(run.id)).status, { timeout: 240_000, interval: 500 }).not.toBe("running");
    return { first, run, draining };
  }
  const finalization = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0];
  const runOf = async (runId: string) => (await t.runs()).find(run => run.id === runId)!;
  const mark = async (runId: string) => (await runOf(runId)).resultJson?.personStop as { afterResult?: boolean } | undefined;

  /** The person writes while the outage still lasts, and it ends five seconds later. */
  async function writtenBeforeTheOutageEnds(write: () => Promise<unknown>, words: string) {
    const end = setTimeout(letGo, 5_000);
    try { await write(); return await answered(words, 300_000); }
    finally { clearTimeout(end); }
  }

  const cases = [["warm", "one press"], ["per_turn", "one press"], ["warm", "two presses"], ["warm", "a press on a server that shares its work"]] as const;
  boxIt.each(cases)("goes on in the same conversation, %s Runner, %s", (mode, how) => onTask(false, async () => {
    const shares = how === "a press on a server that shares its work";
    if (shares) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    try {
      const { first, run, draining } = await answeredInAnOutage(mode, async ({ id }) => {
        expect((await stop(id)).status).toBe(200);
        if (how === "two presses") expect((await stop(id)).status).toBe(200);
        expect((await runOf(id)).status, "the save goes on").toBe("running");
      });
      expect(run.errorCode ?? (await runOf(run.id)).errorCode).toBe("native_workspace_sync_out_retry_exhausted");
      await writtenBeforeTheOutageEnds(() => t.say("Only April, please."), "Only April, please.");
      await draining;
      await expectKept(first, "Only April, please.", 3);
      expect((await runOf(run.id)).status, "the answered turn's own end").toBe("succeeded");
    } finally { if (shares) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", undefined); }
  }), 600_000);

  // WHAT THE PRODUCT DOES TODAY, as build 17 does, and not what a person may expect of a Stop. The answer is there and accepted, and only its save
  // still runs. A press in these last seconds finds no turn to end and gives nothing back to the input box. The message that waited behind the
  // answer goes out by itself, once.
  boxIt("as it is today: a Stop while the answer is being saved gives no waiting message back, and that message is answered once by itself", () => onTask(false, async () => {
    await firstTurn();
    let saving = false;
    const mayEnd = new Promise<void>(resolve => { letGo = resolve; });
    t.provider.refuse = async transfer => {
      if (transfer.direction === "out" && (await t.turns()).length > 1) { saving = true; await mayEnd; }
      return false;
    };
    await t.say("Check May.");
    const draining = t.drain();
    await expect.poll(() => saving, { timeout: 90_000 }).toBe(true);
    const run = (await t.runs()).at(-1)!;
    await expect.poll(async () => (await finalization(run.id))?.resultId, { timeout: 60_000 }).toBeTruthy();
    await t.say("And June, please.");
    const waiting = async () => (await t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
      eq(agentWakeupRequests.status, "deferred_issue_execution")))).map(wake => wake.requestedByActorId);
    expect(await waiting()).toEqual([t.owner]);
    expect((await stop(run.id)).status).toBe(200);
    const pressed = await runOf(run.id);
    expect(pressed.status, "the save goes on").toBe("running");
    expect(pressed.resultJson?.personStop).toMatchObject({ userId: t.owner, afterResult: true });
    expect((pressed.resultJson?.personStopPresses as { target: string }[]).map(press => press.target)).toEqual(["finalization"]);
    expect(await waiting(), "it still waits, and is not back in the input box").toEqual([t.owner]);
    expect(await t.heard("And June, please.")).toBe(0);
    letGo();
    await answered("And June, please.");
    await draining;
    await expectAnsweredOnce("And June, please.");
    expect(await t.heard("Check May.")).toBe(1);
    const ended = await runOf(run.id);
    expect(ended.status, "the answered turn's own end").toBe("succeeded");
    expect((ended.resultJson?.personStop as { returned?: string[] }).returned ?? []).toEqual([]);
    expect(await waiting()).toEqual([]);
  }), 600_000);

  // No turn was cut, so the conversation is as whole as after any answer.
  boxIt("goes on in the same conversation for another person too", () => onTask(false, async () => {
    const { first, draining } = await answeredInAnOutage("warm", async ({ id }) => { expect((await stop(id)).status).toBe(200); });
    await writtenBeforeTheOutageEnds(() => anotherPersonSays("Only June, please."), "Only June, please.");
    await draining;
    await expectKept(first, "Only June, please.", 3);
  }), 600_000);

  // The other side of the line: this Stop cut the turn, and a second press after its end changes nothing about that.
  boxIt("does not take a Stop in the middle of a turn for one after the answer", () => onTask(false, async () => {
    const { run, draining } = await answeredInAnOutage("warm", async ({ id }) => {
      await stop(id);
      await expect.poll(async () => (await runOf(id)).status !== "running" || Boolean((await finalization(id))?.resultId), { timeout: 120_000 }).toBe(true);
      await stop(id);
    }, true);
    expect((await mark(run.id))?.afterResult).toBeUndefined();
    await writtenBeforeTheOutageEnds(() => t.say("Only April, please."), "Only April, please.");
    await draining;
    await expectAnsweredOnce("Only April, please.");
    // The history that a new conversation begins with can name the old message. A turn of its own it does not get.
    expect(await t.turns(), "the stopped turn is not done again").toHaveLength(3);
  }), 600_000);
});
