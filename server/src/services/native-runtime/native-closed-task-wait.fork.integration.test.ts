// Fork: a comment's run waits for the server that holds the conversation warm, and the task is closed meanwhile, or the run is
// stopped, or it has waited too long. The run ends without a turn. If its preparation had
// already compared the folder's settings, the ended run kept the folder: the next run was refused as 'workspace_busy' or began a new
// conversation, and a message stayed without an answer. Real task route, queue, workers, PostgreSQL, executor and Runner; the other server
// is a process of its own. The provider and the sandbox service are stand-ins.
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeAll, expect } from "vitest";
import { agents, agentWakeupRequests, companyMemberships, environmentLeases, executionWorkspaces, heartbeatRuns, issues, nativeRunFinalizations, providerTraceRecords, workspaceOperations, type Db } from "@paperclipai/db";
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
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { PROCESS_START_REQUESTED } from "../native-process-start-events.js";
import { registerProviderTraceRetentionWork } from "../provider-trace-retention-work.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { settleObsoleteStallWaiter } from "./native-blocker-stall-resume.fork.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a comment whose task is closed while its run waits for another server", () => {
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
  const person = (source: "session" | "mcp_oauth"): Actor => ({ type: "board", source, userId: t.owner, companyIds: [t.companyId],
    memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false }) as Actor;
  /** An agent changes the task out of a run of its own. */
  async function byManager(body: Record<string, unknown>) {
    const [agent] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Manager", role: "ceo", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {} }).returning();
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "agent", principalId: agent!.id, membershipRole: "member", status: "active" });
    const [run] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: agent!.id, status: "running", invocationSource: "on_demand",
      startedAt: new Date(), responsibleUserId: t.owner }).returning();
    const answer = await change({ type: "agent", source: "agent_jwt", agentId: agent!.id, companyId: t.companyId, runId: run!.id } as Actor, body);
    await t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
    return answer;
  }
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
  const change = (actor: Actor, body: Record<string, unknown>) => api(actor).patch(`/api/issues/${t.issueId}`).send(body);

  /** One turn on the other server, which keeps the session warm. Then a comment starts a run here, and it waits. */
  async function commentWaits() {
    await setup();
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await t.say(WORDS, { debug: { providerTrace: "raw" } });
    await t.drain();
    const second = (await t.runs())[1]!;
    const claim = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)))[0]!;
    expect((await claim()).failureDetail, "it waits for the other server").toMatchObject({ waitingForOwner: { runId: first!.id } });
    // Its next look isn't due before the case asks for it: the task changes while the run still waits.
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() + 300_000) }).where(eq(nativeRunFinalizations.runId, second.id));
    await expect.poll(async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first!.id)))[0]!.failureDetail,
      { timeout: 30_000, interval: 250 }).toMatchObject({ warmSessionClosed: {} });
    // Its preparation reached the comparison of settings (heartbeat/workspaces.ts), not a command of the project.
    await t.db.insert(workspaceOperations).values({ companyId: t.companyId, heartbeatRunId: second.id, phase: "workspace_config_freshness",
      status: "succeeded", finishedAt: new Date() });
    return { second, claim };
  }

  /** The server's own re-check, as often as the wait is due, until the run ends. The bound of the wait is ten minutes away. */
  async function recheck(runId: string) {
    await expect.poll(async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
        .where(sql`${nativeRunFinalizations.runId} = ${runId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await t.heartbeat.drainActiveRunExecutions();
      return (await t.db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status;
    }, { timeout: 45_000, interval: 250 }).not.toBe("running");
  }
  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;

  const trace = async (runId: string) => (await t.db.select({ status: providerTraceRecords.status }).from(providerTraceRecords).where(eq(providerTraceRecords.runId, runId)))[0]?.status;
  const workspaceOf = async (run: typeof heartbeatRuns.$inferSelect) => (await t.db.select().from(executionWorkspaces)
    .where(eq(executionWorkspaces.id, (run.runnerProfileJson!.remoteWorkspace as { workspaceId: string }).workspaceId)))[0]!;
  /** Only the server's workers settle the folder, return its box and close the trace, soon and before any other run starts. */
  async function expectFree(run: typeof heartbeatRuns.$inferSelect, stopped = false) {
    await expect.poll(async () => (await workspaceOf(run)).metadata?.remoteWorkspace, { timeout: 40_000, interval: 250 }).toMatchObject({ dirty: false, writerRunId: null });
    await expect.poll(async () => {
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id));
      // A closed task's box can be put away by now.
      return lease?.status === "expired" && lease.failureReason?.startsWith("issue_terminal_") ? "released" : lease?.status;
    }, { timeout: 40_000, interval: 250 }).toBe("released");
    if (!stopped) await expect.poll(() => trace(run.id), { timeout: 40_000, interval: 250 }).not.toBe("capturing");
    expect(await t.runs(), "nothing starts meanwhile").toHaveLength(2);
    if (!stopped) expect(await t.holds()).toEqual([]);
  }
  /** The next run answers these words, once, in the conversation that the first turn left. */
  async function expectAnswer(words: string, boxes = 1) {
    await expect.poll(async () => (await t.runs()).slice(2).map(run => [run.status, run.errorCode]), { timeout: 60_000, interval: 250 }).toEqual([["succeeded", null]]);
    await t.heartbeat.drainActiveRunExecutions();
    expect(await t.heard(words), "the comment reaches the model once").toBe(1);
    const opens = await t.opens();
    expect(opens.slice(1), "the same conversation").toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect(t.boxes.size).toBe(boxes);
    expect((await workspaceOf((await t.runs())[1]!)).metadata?.remoteWorkspaceAbandonedEpochs).toBeUndefined();
    expect((await task()).status).not.toBe("blocked");
  }

  type Close = [string, () => Promise<unknown>];
  boxIt.each<Close>([
    ["an agent cancels it", async () => { expect(await byManager({ status: "cancelled" })).toMatchObject({ status: 200 }); }],
    ["a person closes it on the board", async () => { expect(await change(person("session"), { status: "done" })).toMatchObject({ status: 200 }); }],
  ])("is answered once, in the same conversation, when a person opens the task again: %s", async (_how, close) => {
    const { second } = await commentWaits();
    expect(await trace(second.id)).toBe("capturing");
    await startWorkers();
    await close();
    await recheck(second.id);
    expect(await t.heard(WORDS)).toBe(0);
    // A Stop closes no trace by itself.
    await expectFree(second, (await t.runs())[1]!.resultJson?.nativeCancellation != null);
    expect(await change(person("session"), { status: "todo" })).toMatchObject({ status: 200 });
    await expectAnswer(WORDS);
  }, 300_000);

  /** The task refuses the waiting run until the bound of its wait, and the run ends as failed. */
  async function endsAtItsBound(runId: string) {
    await t.db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId));
    await claimNativeSessionResumptions({ db: t.db, runIds: [runId], runnerInstanceId: "here", now: new Date(Date.now() + 660_000), deferIneligible: false, onError: error => { throw error; } });
    expect((await t.runs())[1]).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
  }
  const agentGoesOn = () => t.db.update(agents).set({ status: "idle" }).where(eq(agents.id, t.agentId));

  boxIt("is answered once, in the same conversation, after its run ended at the bound of its wait", async () => {
    const { second } = await commentWaits();
    await startWorkers();
    await endsAtItsBound(second.id);
    await expectFree(second);
    await agentGoesOn();
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await expectAnswer(WORDS);
  }, 300_000);

  boxIt.each(["done", "cancelled"])("is answered once when a person closes the task on the board and opens it again at once: %s", async status => {
    const { second } = await commentWaits();
    await startWorkers();
    expect(await change(person("session"), { status })).toMatchObject({ status: 200 });
    expect(await change(person("session"), { status: "todo" })).toMatchObject({ status: 200 });
    await recheck(second.id);
    await expectAnswer(WORDS);
  }, 300_000);

  const leaseOf = async (runId: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, runId)))[0]!;
  /** A person closes the task, and the server clears its box up only once the waiting run has ended and given the box back: the route is
   * held right behind its change of the task, where it writes the task's history. */
  async function closesAndClearsUpLast(status: "done" | "cancelled", runId: string) {
    let isHeld!: () => void, goOn!: () => void;
    const held = new Promise<void>(resolve => { isHeld = resolve; }), released = new Promise<void>(resolve => { goOn = resolve; });
    await t.db.execute(sql.raw(`create or replace function hold_closing() returns trigger language plpgsql as $$ begin perform pg_advisory_xact_lock(4711); return new; end $$`));
    await t.db.execute(sql.raw(`create trigger hold_closing before insert on activity_log for each row when (new.action = 'issue.updated') execute function hold_closing()`));
    const holding = t.db.transaction(async tx => { await tx.execute(sql`select pg_advisory_xact_lock(4711)`); isHeld(); await released; });
    try {
      await held;
      const closing = change(person("session"), { status }).then(answer => answer);
      await expect.poll(async () => (await task()).status, { timeout: 30_000, interval: 50 }).toBe(status);
      await recheck(runId);
      await expect.poll(async () => (await leaseOf(runId)).status, { timeout: 40_000, interval: 250 }).toBe("released");
      goOn();
      expect(await closing).toMatchObject({ status: 200 });
    } finally {
      goOn();
      await holding;
      await t.db.execute(sql.raw("drop trigger hold_closing on activity_log"));
    }
  }
  /** The task's box is gone, as its end says. */
  const expectBoxGone = (runId: string, status: "done" | "cancelled", state: "destroyed" | "stopped") => expect.poll(() => leaseOf(runId), { timeout: 40_000, interval: 250 })
    .toMatchObject({ status: "expired", failureReason: `issue_terminal_${status}`, metadata: { remoteExecutionTermination: { state } } });

  // The close of the conversation noted its last save on the lease of the run before, after the waiting run had taken the box over.
  boxIt("is answered once, in the same conversation, when the closed task's box was put away before a person opens it again", async () => {
    const { second } = await commentWaits();
    t.provider.destroyOnlyStops = true; // As Boat does.
    await startWorkers();
    await closesAndClearsUpLast("cancelled", second.id);
    await expectBoxGone(second.id, "cancelled", "stopped");
    expect(await t.heard(WORDS)).toBe(0);
    expect(await change(person("session"), { status: "todo" })).toMatchObject({ status: 200 });
    await expectAnswer(WORDS, 2);
  }, 300_000);

  boxIt("keeps the conversation when a person stops the run that waits and then closes the task", async () => {
    const { second } = await commentWaits();
    await startWorkers();
    expect(await api(person("session")).post(`/api/heartbeat-runs/${second.id}/cancel`).send({})).toMatchObject({ status: 200 });
    await expect.poll(async () => (await leaseOf(second.id)).status, { timeout: 40_000, interval: 250 }).toBe("released");
    expect(await change(person("session"), { status: "done" })).toMatchObject({ status: 200 });
    await expectBoxGone(second.id, "done", "destroyed");
    await t.say("And May.");
    await expectAnswer("And May.");
  }, 300_000);

  boxIt("is answered once, in a new conversation, without another message, when nobody can say that the run only waited", async () => {
    const { second } = await commentWaits();
    await startWorkers();
    await closesAndClearsUpLast("done", second.id);
    await expectBoxGone(second.id, "done", "destroyed");
    // It had asked for a Runner: what that one did in the box is gone with the box.
    await appendHeartbeatRunEvent(t.db, { companyId: t.companyId, runId: second.id, agentId: t.agentId, eventType: PROCESS_START_REQUESTED,
      stream: "system", level: "info", message: "Runner asked for", payload: {} });
    expect(await change(person("session"), { status: "todo" })).toMatchObject({ status: 200 });
    // The server's own recovery, as often as its queue asks for it (index.ts).
    await expect.poll(async () => {
      await settleUnrecoverableExecutions(t.db);
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.resumeQueuedRuns();
      return (await t.runs()).slice(2).map(run => [run.status, run.errorCode]);
    }, { timeout: 90_000, interval: 1_000 }).toEqual([["failed", "runner_harness_state_mismatch"], ["succeeded", null]]);
    await t.heartbeat.drainActiveRunExecutions();
    expect(await t.heard(WORDS), "the comment reaches the model once").toBe(1);
    expect((await t.opens()).map(open => open.event), "another conversation").toEqual(["start", "start"]);
  }, 300_000);

  boxIt("leaves the folder free after a person's Stop, and the next comment is answered in the same conversation", async () => {
    const { second } = await commentWaits();
    await startWorkers();
    expect(await api(person("session")).post(`/api/heartbeat-runs/${second.id}/cancel`).send({})).toMatchObject({ status: 200 });
    await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 40_000, interval: 250 }).toBe("cancelled");
    await expectFree(second, true);
    await t.say("And May.");
    await expectAnswer("And May.");
  }, 300_000);

  boxIt("leaves the folder free after an outdated notice of a stalled task, and the next comment is answered in the same conversation", async () => {
    const { second } = await commentWaits();
    await startWorkers();
    await t.db.transaction(async tx => {
      const db = tx as unknown as Db;
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id)).for("update");
      await settleObsoleteStallWaiter(db, run!, t.issueId, new Date());
    });
    await expectFree(second);
    await t.say("And May.");
    await expectAnswer("And May.");
  }, 300_000);
});
