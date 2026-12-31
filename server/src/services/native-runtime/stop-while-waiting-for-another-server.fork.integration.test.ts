// Fork: when another server still holds a conversation warm, the next run waits for that server and looks again every few
// seconds, each time under a claim of its own. Between two looks a Stop waited for the server of the last look, which had nothing
// left to confirm. Real Stop route, queue,
// workers, PostgreSQL, executor, Runner and boxes. The server that holds the conversation and the page server where Stop is
// pressed are processes of their own. Only the model and the box provider's RPC edge are stand-ins.
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { agents, authUsers, companyMemberships, controllerInstances, createDb, heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups,
  nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { FRESH_CONTINUATION_SAVED_WORK_BOUND_MS } from "../fresh-continuation-fallback.js";
import { heartbeatService } from "../heartbeat.js";
import { createRunStartHandover, registerRunStartHandover } from "../run-start-handover.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { registerNativeCancellationDelivery } from "./native-cancellation-delivery.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Run = typeof heartbeatRuns.$inferSelect;
const STOPPED = "Check April too.", NEXT = "Only April, please.";

describeEmbeddedPostgres("a Stop while a run waits for another server", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task;
  let letHolderGo = () => {}, letLookGo = () => {}, stopServer = async () => {}, chat = false;

  async function onTask(body: () => Promise<void>, inChat = false) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    t = await refusingSandboxTask(fixture);
    // A box that was stopped opens again with the folder its lease recorded, so its files can be saved.
    t.provider.reopenRecordedFolder = true;
    chat = inChat;
    if (chat) await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" })
      .where(eq(issues.id, t.issueId));
    try { await body(); }
    finally {
      letLookGo();
      letHolderGo();
      await stopServer();
      // The background work looks at every task: what a failed case left open must not run in the next one.
      await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
      await t.close();
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    }
  }

  /** This server's own background work, as index.ts registers it. It starts runs beside the other servers. */
  async function startServer() {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const signals = deploymentNotifications(t.db, work, { directDatabaseUrl: fixture.current.temporary.connectionString });
    await signals.ready();
    const starts = createRunStartHandover({ db: t.db, coordinator: work, crossProcessWork: true, canDispatch: () => true });
    registerRunStartHandover(starts);
    await starts.ready;
    await starts.begin();
    const run = () => true, { heartbeat } = t;
    const passes = [registerNativeCancellationDelivery(t.db, work),
      registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
        sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
      heartbeat.registerResidualRecoveryWork(work, run), heartbeat.registerIssueStateRecoveryWork(work, run),
      heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    stopServer = async () => { stopServer = async () => {}; registerRunStartHandover(null); await signals.stop(); await work.stop(); };
  }

  const row = async (runId: string) => (await t.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
  const claim = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
  const stopIsRecorded = (runId: string) => expect.poll(async () => (await row(runId)).resultJson?.startupCancellation ?? null, { timeout: 15_000 }).not.toBeNull();
  const say = (words: string, wakeup?: Parameters<Task["say"]>[2]) => t.say(words, chat ? { conversationSessionGeneration: 0 } : {}, wakeup);
  /** A file of the task's folder in its box. */
  const inFolder = (run: Run, name: string) => {
    const { providerLeaseId, remoteCwd } = (run.runnerProfileJson as { remoteWorkspace: { providerLeaseId: string; remoteCwd: string } }).remoteWorkspace;
    return join(t.boxes.get(providerLeaseId)!.outside(remoteCwd), name);
  };

  /** The board's own Stop route on this server, as the signed-in person. */
  function stopHere(runId: string): Promise<{ status: number; code: string | null }> {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(t.db));
    app.use(errorHandler);
    return request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(({ status, body }) => ({ status, code: body?.code ?? null }));
  }

  /** One turn on another server, which keeps the conversation warm. Then a message starts a run here. The other server hears that
   * it is waited for, and its last save hangs, so that this run waits and looks again. Any server may start any run, so the page
   * server, where Stop is pressed, comes in after the first turn. */
  async function waitingRun() {
    const holder = await t.otherServer();
    await t.writeMonthOnNextTurn();
    await say("Check March.", holder.wakeup);
    await expect.poll(async () => (await t.runs())[0]?.status ?? "queued", { timeout: 60_000 }).not.toMatch(/^(queued|running)$/);
    const [first] = await t.runs();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    expect((await claim(first!.id)).controllerPid, "the other server holds the conversation").toBe(holder.child.pid);
    // A chat is saved once its session is closed, a task after each turn, too.
    if (!chat) await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(backup => backup.status), { timeout: 15_000 }).toContain("current");
    let release!: () => void, owed = true, held = 0;
    const over = new Promise<void>(resolve => { release = resolve; });
    letHolderGo = () => { owed = false; release(); };
    t.provider.refuse = async ({ direction, to }) => {
      if (owed && direction === "out" && to.includes("/failover-backups/")) { held++; await over; }
      return false;
    };
    const page = await t.otherServer(), others = [holder.child, page.child];
    await startServer();
    // The others rest until this server has the run: one of them would take it.
    for (const other of others) other.kill("SIGSTOP");
    await say(STOPPED);
    await expect.poll(async () => (await t.runs())[1]?.status, { timeout: 60_000 }).toBe("running").finally(() => { for (const other of others) other.kill("SIGCONT"); });
    const run = (await t.runs())[1]!;
    await expect.poll(async () => (await claim(run.id))?.failureDetail, { timeout: 30_000 }).toMatchObject({ waitingForOwner: { runId: first!.id } });
    await expect.poll(() => held, { timeout: 30_000 }).toBeGreaterThan(0);
    // A program that the first turn left behind writes on.
    writeFileSync(inFolder(await row(run.id), "late.txt"), "written while the run waited");
    return { page, first: first!, run };
  }

  /** The look after `looks` earlier ones stops at its first word to the box, until it is let go. The other servers' words get through. */
  function holdLook(runId: string, looks = 0) {
    const manager = t.pluginWorkerManager as unknown as { call: (...args: unknown[]) => Promise<unknown> }, call = manager.call;
    let begin!: () => void, go!: () => void;
    const begun = new Promise<void>(resolve => { begin = resolve; }), open = new Promise<void>(resolve => { go = resolve; });
    manager.call = async (...args) => {
      const { leaseOwner, controllerGeneration } = await claim(runId);
      if (leaseOwner && controllerGeneration > looks) { begin(); await open; }
      return call(...args);
    };
    letLookGo = () => { letLookGo = () => {}; manager.call = call; go(); };
    return { begun, letGo: () => letLookGo() };
  }

  /** The next look has prepared everything, and stops while its dispatch is written down. After that it only finds that it has to wait
   * again. A Stop pressed now waits for that write, and comes before the look's own. */
  async function holdDispatch(runId: string) {
    const key = 38_600_001, db = createDb(fixture.current.temporary.connectionString);
    await db.execute(sql.raw(`create or replace function hold_dispatch() returns trigger language plpgsql as $$ begin perform pg_advisory_xact_lock(${key}); return new; end $$`));
    await db.execute(sql.raw(`create or replace trigger hold_dispatch before update on heartbeat_runs for each row
      when (old.id = '${runId}' and new.usage_json#>'{budgetDispatch,handedOffAt}' is distinct from old.usage_json#>'{budgetDispatch,handedOffAt}') execute function hold_dispatch()`));
    let go!: () => void, locked!: () => void;
    const open = new Promise<void>(resolve => { go = resolve; }), ready = new Promise<void>(resolve => { locked = resolve; });
    const held = db.transaction(async tx => { await tx.execute(sql`select pg_advisory_xact_lock(${key})`); locked(); await open; })
      .finally(async () => { await db.execute(sql.raw("drop trigger hold_dispatch on heartbeat_runs")); await db.$client.end(); });
    letLookGo = () => { letLookGo = () => {}; go(); };
    await ready;
    const waits = (blocked: boolean) => expect.poll(async () => (await t.db.execute(sql`select 1 from pg_stat_activity look where look.wait_event = 'advisory'
      and (not ${blocked} or exists (select 1 from pg_stat_activity stop where look.pid = any(pg_blocking_pids(stop.pid))))`)).length, { timeout: 60_000, interval: 50 }).toBeGreaterThan(0);
    await waits(false);
    return { pressed: () => waits(true), letGo: async () => { letLookGo(); await held; } };
  }

  const betweenLooks = (runId: string, looks: number) => expect.poll(async () => {
    const { phase, leaseOwner, controllerGeneration, nextAttemptAt } = await claim(runId);
    return phase === "retryable_failure" && !leaseOwner && controllerGeneration >= looks && nextAttemptAt!.getTime() - Date.now() > 2_000;
  }, { timeout: 60_000, interval: 50 }).toBe(true);

  /** The run is stopped, nobody holds it any more, and nothing goes on by itself. */
  async function expectStopped(run: Run, looks: { atLeast: number }, confirmed = true) {
    if (!confirmed) expect(await row(run.id)).toMatchObject({ status: "cancelled", errorCode: "cancelled", resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
    else expect(await row(run.id)).toMatchObject({ status: "cancelled", errorCode: "cancelled", processPid: null, processGroupId: null,
      resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner, nativeCancellation: { scope: "run", dispatchState: "acknowledged", dispatched: false } } });
    const ended = await claim(run.id);
    if (confirmed) expect(ended).toMatchObject({ phase: "terminal_failure", attempt: 0, resultId: null, leaseOwner: null, leaseExpiresAt: null, nextAttemptAt: null });
    expect(ended.controllerGeneration).toBeGreaterThanOrEqual(looks.atLeast);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    expect((await t.drain()).map(({ status }) => status), "nothing starts by itself").toEqual(["succeeded", "cancelled"]);
    expect((await t.turns()).length).toBe(1);
  }

  /** The person writes on: heard once, in the same conversation, in the same folder with everything in it. */
  async function expectGoesOn(first: Run, stoppedMessage: "goes along" | "went back") {
    await say(NEXT);
    letHolderGo();
    await expect.poll(() => t.heard(NEXT), { timeout: 90_000, interval: 250 }).toBe(1);
    await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 30_000 }).toBe("succeeded");
    const opens = await t.opens(), last = (await t.runs()).at(-1)!;
    expect(opens.slice(1), "the same conversation").toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    expect(last.nativeSessionId).toBe(first.nativeSessionId);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect(await t.heard(STOPPED), "the stopped run's own message").toBe(stoppedMessage === "goes along" ? 1 : 0);
    expect(readFileSync(inFolder(last, "month.txt"), "utf8"), "the last save").toBe("March");
    expect(existsSync(inFolder(last, "late.txt")), "what was written while the run waited").toBe(true);
    expect((await t.runs()).length).toBe(3);
  }

  boxIt.each([
    ["before the first look", 0, "the page server"],
    ["during the first look", 0, "the page server"],
    ["during a later look", 2, "the server that looks"],
    ["as a look is about to wait again", 1, "the page server"],
    ["between two looks", 1, "the server that looks"],
    ["between two later looks", 3, "the page server"],
  ] as const)("is taken %s, and the next message goes on in the same conversation", (when, looks, where) => onTask(async () => {
    const { page, first, run } = await waitingRun();
    const press = () => where === "the page server" ? page.stop(run.id) : stopHere(run.id);
    let answer: ReturnType<typeof press>, pressedAt: number;
    if (when.startsWith("as")) {
      const look = await holdDispatch(run.id);
      pressedAt = Date.now();
      answer = press();
      await look.pressed();
      await look.letGo();
    } else if (when.startsWith("during")) {
      const look = holdLook(run.id, looks);
      await look.begun;
      pressedAt = Date.now();
      answer = press();
      await stopIsRecorded(run.id);
      look.letGo();
    } else {
      if (looks) await betweenLooks(run.id, looks);
      else expect(await claim(run.id)).toMatchObject({ controllerGeneration: 0, controllerBootId: null });
      pressedAt = Date.now();
      answer = press();
    }
    expect(await answer).toEqual({ status: 200, code: null });
    expect(Date.now() - pressedAt, "ms until the Stop was answered").toBeLessThan(10_000);
    // The end of that look and the Stop race: if the look is first, the run ends without a word that the Stop was confirmed.
    await expectStopped(run, { atLeast: looks }, !when.startsWith("as"));
    await expectGoesOn(first, "goes along");
  }), 240_000);

  // The Stop is answered, and the person's next words are there before anything of the stopped run is put in order.
  boxIt.each([["before the first look", 0], ["during a look", 1], ["between two looks", 1], ["between two later looks", 3]] as const)("hears a person who writes on at once: %s", (when, looks) => onTask(async () => {
    const { page, first, run } = await waitingRun();
    let answer: ReturnType<typeof page.stop>;
    if (when === "during a look") {
      const look = holdLook(run.id, looks);
      await look.begun;
      answer = page.stop(run.id);
      await stopIsRecorded(run.id);
      look.letGo();
    } else {
      if (looks) await betweenLooks(run.id, looks);
      answer = page.stop(run.id);
    }
    expect(await answer).toEqual({ status: 200, code: null });
    await expectGoesOn(first, "goes along");
  }), 240_000);

  boxIt.each(["before the first look", "during a look", "between two looks"] as const)("gives a chat's stopped message back to the person: %s", when => onTask(async () => {
    const { page, first, run } = await waitingRun();
    let answer: ReturnType<typeof page.stop>;
    if (when === "during a look") {
      const look = holdLook(run.id);
      await look.begun;
      answer = page.stop(run.id);
      await stopIsRecorded(run.id);
      look.letGo();
    } else {
      if (when === "between two looks") await betweenLooks(run.id, 1);
      answer = page.stop(run.id);
    }
    expect(await answer).toEqual({ status: 200, code: null });
    await expectStopped(run, { atLeast: 0 });
    await expectGoesOn(first, "went back");
  }, true), 240_000);

  // The stopped run never began, so the check over the failed starts behind it goes back past it to the saved conversation.
  boxIt.each(["during a look", "between two looks"] as const)("answers the next message by itself although that start's upload is refused once: %s", when => onTask(async () => {
    const { page, first, run } = await waitingRun();
    let answer: ReturnType<typeof page.stop>;
    if (when === "during a look") {
      const look = holdLook(run.id);
      await look.begun;
      answer = page.stop(run.id);
      await stopIsRecorded(run.id);
      look.letGo();
    } else {
      await betweenLooks(run.id, 1);
      answer = page.stop(run.id);
    }
    expect(await answer).toEqual({ status: 200, code: null });
    letHolderGo();
    await expect.poll(async () => (await claim(first.id)).failureDetail, { timeout: 30_000 }).toMatchObject({ warmSessionClosed: {} });
    let refusals = 0;
    t.provider.refuse = ({ direction, to }) => direction === "in" && to.includes("/sessions/") && ++refusals <= 1;
    await say(NEXT);
    await expect.poll(async () => (await t.runs())[2]?.status, { timeout: 60_000 }).toBe("failed");
    // The server goes on by itself: its own passes, once their time has come.
    await expect.poll(async () => {
      const later = new Date(Date.now() + FRESH_CONTINUATION_SAVED_WORK_BOUND_MS + 60_000);
      await settleUnrecoverableExecutions(t.db, later);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(later);
      await t.drain();
      return t.heard(NEXT);
    }, { timeout: 90_000, interval: 2_000 }).toBe(1);
    const opens = await t.opens();
    expect(opens.slice(1), "the same conversation").toEqual([{ event: "resume", thread: opens[0]!.thread }]);
  }), 300_000);

  // The other server lets go in the very moment of the Stop, while a look is at work. The Stop came first.
  boxIt("never starts the turn when the other server lets go while the Stop comes", () => onTask(async () => {
    const { page, first, run } = await waitingRun();
    const look = holdLook(run.id);
    await look.begun;
    const answer = page.stop(run.id);
    await stopIsRecorded(run.id);
    letHolderGo();
    look.letGo();
    expect(await answer).toEqual({ status: 200, code: null });
    await expectStopped(run, { atLeast: 1 });
    await expectGoesOn(first, "goes along");
  }), 240_000);

  // As before. A look that finds a sign of more than waiting confirms nothing.
  boxIt("is not confirmed by a look of a run that has asked for a Runner", () => onTask(async () => {
    const { page, run } = await waitingRun();
    const look = holdLook(run.id);
    await look.begun;
    await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: run.id, agentId: t.agentId, seq: 1_000_000, eventType: "native.process_start_requested" });
    const answer = page.stop(run.id);
    await stopIsRecorded(run.id);
    look.letGo();
    expect(await answer).toEqual({ status: 409, code: "native_stop_pending" });
    expect((await row(run.id)).resultJson).toMatchObject({ nativeCancellation: { dispatchState: "pending", dispatched: false } });
    expect(await claim(run.id)).toMatchObject({ phase: "observed", controllerBootId: expect.any(String), leaseOwner: expect.stringContaining(":resume:") });
  }), 240_000);

  /** A run between two looks, as the server of its last look left it. That server lives. */
  async function givenBack(change: { attempt?: number; generation?: number; history?: Record<string, unknown> } = {}) {
    const { companyId, temporary } = fixture.current, db = createDb(temporary.connectionString);
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), person = randomUUID(), boot = randomUUID(), before = randomUUID();
    const now = new Date(), later = new Date(Date.now() + 600_000), generation = change.generation ?? 2;
    await db.insert(authUsers).values({ id: person, name: "Avery", email: `${person}@example.test`, emailVerified: true, createdAt: now, updatedAt: now });
    await db.insert(companyMemberships).values({ companyId, principalId: person, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(controllerInstances).values({ bootId: boot, processSpace: `space-${boot}`, pid: 4242, startedAt: now, renewedAt: now, leaseExpiresAt: later });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc" }, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: person });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId, issueId, startedAt: now,
      invocationSource: "automation", triggerDetail: "system", contextSnapshot: { issueId }, nativeSessionId: randomUUID(), runnerInstanceId: randomUUID() });
    await db.update(issues).set({ executionRunId: runId, executionLockedAt: now }).where(eq(issues.id, issueId));
    const waitingForOwner = { runId: before, controllerBootId: randomUUID(), since: now.toISOString() };
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "retryable_failure",
      attempt: change.attempt ?? 0, controllerBootId: boot, controllerPid: 4242, controllerHostHash: `space-${boot}`, controllerGeneration: generation,
      nextAttemptAt: later, failureCode: "native_controller_recovery_waiting_for_owner", failureDetail: { waitingForOwner }, recoveryState: "resuming_session",
      recoveryHistory: [{ at: now.toISOString(), disposition: "same_run_resume", controllerBootId: boot, controllerGeneration: generation, providerAttempt: 0,
        evidence: { waitingForOwner }, ...change.history }] });
    /** Asks once, without waiting, whether the Stop is confirmed. */
    const stop = () => heartbeatService(db).cancelRun(runId, "Cancelled by a user", { nativeAckWaitMs: 0,
      resultJson: { cancelledByActorType: "user", cancelledByUserId: person } }).then(run => run!.status, (error: { details?: { code?: string }; message?: string }) => error.details?.code ?? error.message);
    const read = async () => {
      const [found] = await db.select({ status: heartbeatRuns.status, stop: sql<string>`${heartbeatRuns.resultJson}#>>'{nativeCancellation,dispatchState}'`,
        boot: nativeRunFinalizations.controllerBootId }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
        .where(eq(heartbeatRuns.id, runId));
      return found!;
    };
    return { db, companyId, agentId, issueId, runId, boot, stop, read };
  }

  realProcessIt("is taken between two looks although the server of the last look lives, also when the next look begins in the same moment", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const alone = await givenBack(), met = await givenBack();
    try {
      expect(await alone.stop()).toBe("cancelled");
      expect(await alone.read()).toEqual({ status: "cancelled", stop: "acknowledged", boot: alone.boot });
      // A look locks the run's coordinator row and then the run, and the Stop the other way round: one of them has to begin anew.
      let stopped!: ReturnType<typeof met.stop>;
      await met.db.transaction(async look => {
        const [{ pid }] = await look.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        await look.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, met.runId)).for("update");
        stopped = met.stop();
        await expect.poll(async () => (await met.db.execute(sql`select 1 from pg_stat_activity where ${pid} = any(pg_blocking_pids(pid))`)).length, { timeout: 15_000 }).toBeGreaterThan(0);
        await look.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, met.runId)).for("update");
      });
      expect(await stopped).toBe("cancelled");
      expect(await met.read()).toEqual({ status: "cancelled", stop: "acknowledged", boot: met.boot });
    } finally { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", ""); await alone.db.$client.end(); await met.db.$client.end(); }
  }, 60_000);

  realProcessIt.each<[string, Parameters<typeof givenBack>[0], ((f: Awaited<ReturnType<typeof givenBack>>) => PromiseLike<unknown>)?]>([
    ["an executor had already taken the run", { attempt: 1 }],
    ["the run was taken over after a restart", { history: { disposition: "reattach_remote_runner" } }],
    ["the run asked for a Runner", {}, f => f.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 1, eventType: "native.process_start_requested" })],
    ["a session was opened", {}, f => f.db.insert(heartbeatRunEvents).values({ companyId: f.companyId, runId: f.runId, agentId: f.agentId, seq: 1, eventType: "session.started" })],
    ["the run has a process of its own", {}, f => f.db.update(heartbeatRuns).set({ processPid: 4243, processStartedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId))],
    ["the run has a Runner journal of its own", {}, f => f.db.insert(nativeRunnerCheckpoints).values({ companyId: f.companyId, issueId: f.issueId, runId: f.runId, part: "header", material: {} })],
  ])("waits for the other server's word as before when %s", async (_why, change, more) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const f = await givenBack(change);
    try {
      await more?.(f);
      expect(await f.stop()).toBe("native_stop_pending");
      expect(await f.read()).toEqual({ status: "running", stop: "pending", boot: f.boot });
    } finally { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", ""); await f.db.$client.end(); }
  }, 60_000);
});
