// Fork: the company's Emergency STOP, pressed on the board's own route, and what becomes of an agent's sandbox. The sandbox is stopped and keeps
// its disk, also when the server that ran the agent is gone. After the resume the agent is ready by itself, and the next message goes on in the
// same conversation. Real PostgreSQL, routes, queue, cleanup and lifecycle workers, controller processes, executor, Runner and session files.
// The sandbox provider and the model are the stand-ins of refusing-sandbox-provider.fork.ts.
import { randomUUID } from "node:crypto";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { setInterval as samples } from "node:timers/promises";
import { emergencyStopBoard, emergencyWorkers } from "../../__tests__/helpers/emergency-stop-board.fork.js";
import { and, asc, eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, companies, completionContracts, environmentLeases, environments, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, principalPermissionGrants, workspaceOperations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { joinSplitServers } from "../../__tests__/helpers/split-server.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { executionControlSchedule, registerExecutionControlWork } from "../execution-control-work.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { registerDbPluginWorkerManager, unregisterDbPluginWorkerManager } from "../plugin-worker-registry.js";

const deadline = { timeout: 60_000 };
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

// Observe a full minute, including late retries. Never retry a failed sample.
async function observeMinute(check: () => void | Promise<void>) {
  const since = performance.now();
  await check();
  for await (const _ of samples(500)) {
    await check();
    if (performance.now() - since >= 60_000) return;
  }
}

describeEmbeddedPostgres("an agent's sandbox and conversation after the company's Emergency STOP", () => {
  let t: Task, app: ReturnType<typeof emergencyStopBoard>, stopWorkers = async () => {}, leave: undefined | (() => Promise<void>);
  let stops: { id: string; runners: number; time: number; verified: boolean }[], afterStop: string[], destroyed: string[];
  let starts: Set<string>, premature: boolean[];
  function observeRunners(id: string) {
    for (const pid of t.boxes.get(id)!.runnerPids()) if (!starts.has(pid)) {
      starts.add(pid);
      console.info("Runner start observed", { pid, at: Date.now(), afterStop: stops.length > 0 });
    }
  }
  let watching: boolean, intercept: ((method: string, id?: string) => Promise<void>) | undefined, unblock = () => {};

  afterEach(async () => {
    unblock();
    if (!t) return;
    await stopWorkers();
    await leave?.();
    unregisterDbPluginWorkerManager(t.db);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    await t.close();
  }, 90_000);
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  beforeEach(async ({ task }) => {
    if (!boxSupported) return;
    stopWorkers = async () => {};
    leave = undefined;
    unblock = () => {};
    intercept = undefined;
    t = await refusingSandboxTask(fixture, { isolatedCompany: true, withoutStop: task.name.endsWith("without stop") });
    registerDbPluginWorkerManager(t.db, t.pluginWorkerManager);
    t.provider.reopenRecordedFolder = true;
    stops = [];
    afterStop = [];
    destroyed = [];
    watching = true;
    starts = new Set();
    premature = [];
    t.provider.beforeStopReceipt = async () => {
      if (watching) premature.push((await page()).verifiedStopped);
    };
    t.provider.before = async (method, id) => {
      await intercept?.(method, id);
      if (!id || !t.boxes.has(id)) return;
      if (/Ingress|StopLease|ResumeLease/.test(method)) observeRunners(id);
      if (method === "environmentDestroyLease") destroyed.push(id);
      if (!watching) return;
      if (method === "environmentStopLease") {
        stops.push({ id, runners: t.boxes.get(id)!.runners(), time: Date.now(), verified: (await page()).verifiedStopped });
      } else if (stops.some(stop => stop.id === id) && /Execute|Sync|Ingress|Resume|Realize/.test(method)) afterStop.push(method);
    };
    app = emergencyStopBoard(t.db, t.companyId, t.owner);
  }, 90_000);

  /** The workers of app.ts and index.ts, on this server. They start once the turn is on the server that a case wants it on. Nothing in this
   * test sends a stop, cleans up or frees an agent itself. */
  async function startWorkers(withFallback = false) {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { console.error(error); } });
    const stop = await emergencyWorkers(t, work);
    if (withFallback) {
      const schedule = executionControlSchedule(t.db);
      await registerExecutionControlWork(work, [
        { queue: DELIVERY_QUEUES.executionDisposition, run: () => settleUnrecoverableExecutions(t.db), next: schedule.disposition },
        { queue: DELIVERY_QUEUES.executionContinuation, run: () => deliverReconciledExecutions(t.db, t.heartbeat.wakeup), next: schedule.continuation },
      ]).ready;
    }
    const signals = deploymentNotifications(t.db, work, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopWorkers = async () => { await signals.stop(); await stop(); await work.stop(); };
    await signals.ready();
  }

  const press = async (button: "emergency-stop" | "emergency-resume") =>
    void await request(app).post(`/api/companies/${t.companyId}/${button}`).send({ reason: "Made-up emergency" }).expect(200);
  const page = async () => (await request(app).get(`/api/companies/${t.companyId}/stop-status`).expect(200)).body;
  const agentState = async () => (await t.db.select().from(agents).where(eq(agents.id, t.agentId)))[0]!.lifecycleState;
  const leases = () => t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId))
    .orderBy(asc(environmentLeases.createdAt));
  const turns = async () => (await t.turns()).map(({ thread, before }) => ({ thread, before }));

  async function secondServer() {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString);
    return t.otherServer();
  }

  async function sayHere(message: string) {
    await t.say(message);
    await t.drain();
  }

  // A real provider operation is in flight. Release it as soon as the board sees the pause,
  // even if cancellation is still waiting on that very operation.
  function barrier() {
    let reached = false;
    const gate = new Promise<void>(resolve => { unblock = resolve; });
    return {
      hold: async () => { if (!reached) { reached = true; await gate; } },
      wait: () => expect.poll(() => reached, deadline).toBe(true),
    };
  }

  async function stopAndWatch(dead = false, trigger: () => Promise<void> = () => press("emergency-stop"), heldThroughStop = false) {
    const lease = (await leases()).at(-1)!;
    const id = lease.providerLeaseId!;
    const box = t.boxes.get(id)!;
    expect(box.runners()).toBe(1);
    observeRunners(id);
    const before = starts.size;
    expect(before).toBeGreaterThan(0);
    const started = Date.now();
    console.info("Emergency press", { run: lease.heartbeatRunId, at: started, runnersSeen: before });
    const pressing = trigger();
    try {
      await expect.poll(async () => (await page()).emergencyStopped, deadline).toBe(true);
      if (heldThroughStop) await pressing;
    } finally { unblock(); }
    await pressing;
    // A reusable box must never go to ordinary (destructive) cleanup, even temporarily.
    const current = (await leases()).at(-1)!;
    if (current.status === "pending_cleanup") expect(current.metadata?.sandboxStopAndRetain).toBeDefined();
    await expect.poll(async () => (await page()).verifiedStopped, { timeout: 150_000, interval: 500 }).toBe(true);
    expect(stops).toHaveLength(1);
    expect(stops[0]).toMatchObject({ id, verified: false, ...(!dead && { runners: 0 }) });
    expect(premature).toEqual([false]);
    expect(box.runners()).toBe(0);
    // A close retry and workspace recovery can each wake the box tens of seconds later.
    // Observe every provider request (including during POST), and sample the board throughout.
    const verified = Date.now();
    await observeMinute(async () => {
      expect((await page()).verifiedStopped).toBe(true);
      expect(box.runners()).toBe(0);
      expect(afterStop).toEqual([]);
      expect(stops).toHaveLength(1);
      expect(starts.size).toBe(before);
      expect(destroyed).toEqual([]);
    });
    console.info("Emergency STOP", { run: lease.heartbeatRunId, stopMs: stops[0]!.time - started,
      runnersAtStop: stops[0]!.runners, verifiedMs: verified - started, observedMs: Date.now() - verified, afterStop });
    const owed = (await t.holds()).filter(hold => hold.evidence.runId === lease.heartbeatRunId
      && ["scheduled", "running", "awaiting_evidence"].includes(String((hold.evidence.systemRecovery as { state?: string })?.state)));
    watching = false;
    await press("emergency-resume");
    await expect.poll(agentState, { timeout: 120_000 }).toBe("ready");
    for (const hold of owed) {
      await expect.poll(async () => {
        const updated = (await t.holds()).find(row => row.id === hold.id);
        return (updated?.evidence.workspaceRecovery as { status?: string } | undefined)?.status;
      }, { timeout: 120_000, interval: 500 }).toBe("recovered");
      console.info("Workspace recovered automatically on Resume", lease.heartbeatRunId);
    }
  }

  boxIt("a failed save keeps its remaining budget through a 31-minute Emergency STOP", async () => {
    await sayHere("Check March.");
    await t.answersStop();
    await t.endlessTurns(true);
    const working = sayHere("Check April.");
    await expect.poll(() => t.heard("Check April."), deadline).toBe(1);
    const run = (await t.runs()).at(-1)!;
    const box = (await leases()).at(-1)!.providerLeaseId!;
    await startWorkers(true);
    t.provider.refuse = ({ direction }) => direction === "out";
    await t.heartbeat.cancelRun(run.id, "Superseded review", {
      errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true,
    });
    await working;
    await t.endlessTurns(false);
    type Clock = { state: string; attempts: number; retriesUsed: number; firstFailureAt: number;
      deadlineAt: number; nextAttemptAt: number; generationId: string };
    const hold = async () => (await t.holds()).find(row => row.evidence.runId === run.id && row.evidence.systemRecovery);
    const clock = async () => (await hold())?.evidence.systemRecovery as Clock;
    await expect.poll(async () => (await clock())?.firstFailureAt, { timeout: 120_000 }).toBeGreaterThan(0);
    await press("emergency-stop");
    const source = (await hold())!;
    const before = await clock();
    expect(before.state).toMatch(/^(scheduled|awaiting_evidence)$/);
    expect(before.attempts).toBe(1);
    t.provider.refuse = () => false;
    await expect.poll(async () => (await page()).verifiedStopped, { timeout: 150_000, interval: 500 }).toBe(true);
    const wakes: string[] = [];
    intercept = async (method, id) => { if (method === "environmentResumeLease" && id) wakes.push(id); };
    const recoveries = () => t.db.select({ id: activityLog.id }).from(activityLog).where(and(
      eq(activityLog.companyId, t.companyId), eq(activityLog.runId, run.id), eq(activityLog.action, "issue.workspace_recovered")));
    // Simulate elapsed time only in this fixture's pause and outstanding save.
    // No timer replacement or change to the run, provider or retry counts.
    const elapsed = 31 * 60_000;
    await t.db.transaction(async tx => {
      await tx.update(companies).set({ stoppedAt: sql`${companies.stoppedAt} - interval '31 minutes'`,
        pausedAt: sql`${companies.pausedAt} - interval '31 minutes'` }).where(eq(companies.id, t.companyId));
      await tx.update(issueRecoveryActions).set({
        evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery}',
          (${issueRecoveryActions.evidence}->'systemRecovery') || ${JSON.stringify({
            firstFailureAt: before.firstFailureAt - elapsed, deadlineAt: before.deadlineAt - elapsed,
            nextAttemptAt: before.nextAttemptAt - elapsed,
          })}::jsonb)`,
        createdAt: new Date(source.createdAt.getTime() - elapsed),
      }).where(and(eq(issueRecoveryActions.companyId, t.companyId), eq(issueRecoveryActions.id, source.id)));
    });
    await observeMinute(async () => {
      expect((await page()).verifiedStopped).toBe(true);
      expect((await clock()).attempts).toBe(before.attempts);
      expect(wakes).toEqual([]);
      expect(await recoveries()).toHaveLength(0);
    });
    await press("emergency-resume");
    const shifted = await clock();
    console.info("Save clock after Resume", { run: run.id, state: shifted.state, attempts: shifted.attempts,
      shiftedMs: shifted.deadlineAt - (before.deadlineAt - elapsed), remainingMs: shifted.deadlineAt - Date.now() });
    await expect.poll(async () => (await clock()).state, { timeout: 120_000, interval: 500 }).toMatch(/^(complete|exhausted)$/);
    const saved = await clock();
    expect(saved.state).toBe("complete");
    expect(saved.generationId).toBe(before.generationId);
    expect(saved.attempts).toBe(before.attempts + 1);
    expect(saved.retriesUsed).toBe(before.retriesUsed + 1);
    expect(shifted.deadlineAt).toBeGreaterThan(before.deadlineAt);
    expect(saved.deadlineAt - saved.firstFailureAt).toBe(before.deadlineAt - before.firstFailureAt);
    expect(wakes).toEqual([box]);
    expect(await recoveries()).toHaveLength(1);
    await expect.poll(agentState, deadline).toBe("ready");
    await sayHere("Check June.");
    await expect.poll(async () => { await t.drain(); return (await t.runs()).at(-1)!.status; },
      { timeout: 120_000, interval: 500 }).toBe("succeeded");
    expect(await t.heard("Check June.")).toBe(1);
    expect(new Set((await leases()).map(lease => lease.providerLeaseId))).toEqual(new Set([box]));
    expect(await recoveries()).toHaveLength(1);
    console.info("Long pause recovered once", { run: run.id, state: saved.state, attempts: saved.attempts, box });
  }, 540_000);

  boxIt.each(["same server", "restarted server"])("two workspaces recover exactly once, only on Resume: %s", async mode => {
    // The child runs both agents, serves the POSTs and owns all recovery
    // workers. The parent observes the provider, storage, board and database.
    const { db, companyId } = t;
    const [first] = await db.select().from(agents).where(eq(agents.id, t.agentId));
    const [second] = await db.insert(agents).values({ companyId, name: "Second clerk", role: "engineer",
      status: "active", adapterType: first!.adapterType, adapterConfig: first!.adapterConfig,
      runtimeConfig: {}, permissions: {}, defaultEnvironmentId: t.environmentId }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Check June", status: "in_progress",
      priority: "medium", assigneeAgentId: second!.id, responsibleUserId: t.owner, createdByUserId: t.owner }).returning();
    let api = await t.otherServer();
    await t.answersStop();
    await t.endlessTurns(true);
    const firstTurn = t.say("Check May.", {}, api.wakeup);
    await expect.poll(() => t.heard("Check May."), deadline).toBe(1);
    const otherTurn = api.wakeup(second!.id, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: issue!.id }, contextSnapshot: { taskId: issue!.id, issueId: issue!.id } });
    await expect.poll(async () => (await t.turns()).length, deadline).toBe(2);
    const sources = await db.select().from(environmentLeases).where(eq(environmentLeases.companyId, companyId));
    expect(sources).toHaveLength(2);
    const ids = sources.map(row => row.providerLeaseId!).sort();
    const runs = sources.map(row => row.heartbeatRunId!).sort();
    expect(new Set(ids).size).toBe(2);
    expect(new Set(runs).size).toBe(2);
    for (const id of ids) {
      observeRunners(id);
      expect(t.boxes.get(id)!.runners()).toBe(1);
    }

    const reopened: string[] = [];
    intercept = async (method, id) => {
      if (method === "environmentResumeLease" && id) reopened.push(id);
    };
    const holds = async () => (await db.select().from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.companyId, companyId))).filter(row =>
        runs.includes(String(row.evidence.runId)) && row.evidence.systemRecovery && row.evidence.workspaceRecovery);
    const receipts = async () => {
      const events = await db.select({ run: activityLog.runId }).from(activityLog)
        .where(and(eq(activityLog.companyId, companyId), eq(activityLog.action, "issue.workspace_recovered")));
      const operations = await db.select().from(workspaceOperations).where(and(
        eq(workspaceOperations.companyId, companyId), eq(workspaceOperations.status, "succeeded")));
      return {
        saved: operations.filter(op => op.phase === "workspace_recovery" || op.phase === "workspace_recovery_snapshot")
          .map(op => op.heartbeatRunId).sort(),
        finalized: operations.filter(op => op.phase === "workspace_finalize" && op.metadata?.owningService === "workspace_recovery")
          .map(op => op.heartbeatRunId).sort(),
        events: events.map(event => event.run).sort(),
      };
    };
    await api.startRecovery();
    const original = api.child.pid;
    console.info("Two workspace sources", { mode, original, runs, ids });
    await api.emergencyStop();
    await Promise.all([firstTurn, otherTurn]);
    await expect.poll(async () => (await page()).verifiedStopped, { timeout: 150_000, interval: 500 }).toBe(true);
    await expect.poll(async () => (await holds()).map(row => row.evidence.runId).sort(), deadline).toEqual(runs);
    if (mode === "restarted server") {
      const gone = new Promise(resolve => api.child.once("exit", resolve));
      api.child.kill("SIGKILL");
      await gone;
      api = await t.otherServer();
      expect(api.child.pid).not.toBe(original);
      await api.startRecovery();
    }
    // Keep the first half's evidence even on a failing build. Recovery
    // before Resume cannot count as recovery after it.
    const paused = Date.now();
    let unverified = false;
    await observeMinute(async () => {
      if (!(await page()).verifiedStopped) unverified = true;
    });
    const before = await receipts();
    const early = reopened.splice(0);
    console.info("Recovery before Resume", { server: api.child.pid, observedMs: Date.now() - paused,
      unverified, early, ...before });
    expect.soft(unverified).toBe(false);
    expect.soft(early).toEqual([]);
    expect.soft(before).toEqual({ saved: [], finalized: [], events: [] });
    expect.soft(afterStop).toEqual([]);
    expect.soft(stops.map(stop => stop.id).sort()).toEqual(ids);
    expect.soft(premature).toEqual([false, false]);
    watching = false;
    await api.emergencyResume();
    const recovered = { saved: runs, finalized: runs, events: runs };
    await expect.poll(receipts, { timeout: 150_000, interval: 500 }).toEqual(recovered);
    const resumed = Date.now();
    await observeMinute(async () => {
      expect(await receipts()).toEqual(recovered);
    });
    console.info("Recovery after Resume", { server: api.child.pid, observedMs: Date.now() - resumed, reopened, ...await receipts() });
    expect([...reopened].sort()).toEqual(ids);
    expect((await holds()).filter(row =>
      (row.evidence.workspaceRecovery as { status?: string }).status === "recovered")
      .map(row => row.evidence.runId).sort()).toEqual(runs);
  }, 480_000);

  // Exercise both wait orders. Only the first wake update is gated: after
  // STOP locks the wake, or just before release promotes it under the lease
  // lock. Observe the actual PostgreSQL wait chain before letting it proceed.
  boxIt.each(["press", "release"])("queued wake and warm release: %s holds its first lock", async first => {
    await sayHere("Check March.");
    const { db, companyId, agentId, issueId } = t;
    const [lease] = await leases();
    expect(lease!.status).toBe("retained");
    // The snapshot just before a succeeded turn releases its warm lease.
    await db.update(environmentLeases).set({ status: "active", cleanupStatus: null })
      .where(eq(environmentLeases.id, lease!.id));
    const [wake] = await db.insert(agentWakeupRequests).values({
      companyId, agentId, source: "on_demand", status: "deferred_issue_execution",
      payload: { issueId, executionWait: { reason: "workspace_owner_active" } },
    }).returning();
    const deadlocks = async () => Number((await db.execute(sql`select deadlocks from pg_stat_database
      where datname = current_database()`))[0]!.deadlocks);
    const before = await deadlocks();
    await db.execute(sql`create sequence first_wake_change`);
    await db.execute(sql.raw(`create function pause_first_writer() returns trigger language plpgsql as $$
      begin
        if nextval('first_wake_change') = 1 then perform pg_advisory_xact_lock(18411); end if;
        return new;
      end $$`));
    const at = first === "press" ? "after update on agent_wakeup_requests for each row"
      : "before update on agent_wakeup_requests for each statement";
    await db.execute(sql.raw(`create trigger pause_writer ${at} execute function pause_first_writer()`));
    const gate = await db.$client.reserve();
    await gate.unsafe("select pg_advisory_lock(18411)");
    const stop = () => request(app).post(`/api/companies/${companyId}/emergency-stop`).send({}).then(r => r.status);
    const release = () => t.heartbeat.releaseEnvironmentLeasesForRun({ companyId, agentId, runId: lease!.heartbeatRunId!,
      status: "succeeded", providerResourceDisposition: "keep_running" });
    let pressing: Promise<number> | undefined, releasing: Promise<void> | undefined;
    try {
      if (first === "press") pressing = stop();
      else releasing = release();
      const waiting = async (pair: boolean) => (await db.execute(sql`
        select 1 from pg_locks writer where writer.locktype = 'advisory' and writer.objid = 18411 and not writer.granted
        and (not ${pair} or exists (select 1 from pg_stat_activity other
          where other.datname = current_database() and writer.pid = any(pg_blocking_pids(other.pid))))`)).length > 0;
      await expect.poll(() => waiting(false), deadline).toBe(true);
      if (first === "press") releasing = release();
      else pressing = stop();
      await expect.poll(() => waiting(true), deadline).toBe(true);
    } finally {
      await gate.unsafe("select pg_advisory_unlock(18411)");
      gate.release();
      await Promise.allSettled([pressing, releasing]);
      await db.execute(sql`drop trigger pause_writer on agent_wakeup_requests`);
      await db.execute(sql`drop function pause_first_writer()`);
      await db.execute(sql`drop sequence first_wake_change`);
    }
    const [http] = await Promise.all([pressing, releasing]);
    const [current] = await leases();
    const conflicts = await deadlocks() - before;
    console.info("Queued wake release", { first, http, conflicts, lease: current!.status, run: lease!.heartbeatRunId });
    expect(http).toBe(200);
    expect(conflicts).toBe(0);
    expect((await page()).emergencyStopped).toBe(true);
    expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id)))[0]!.status).toBe("cancelled");
    expect(current!.status).toBe("pending_cleanup");
    expect(current!.metadata?.sandboxStopAndRetain).toMatchObject({ leaseId: lease!.id });
  }, 180_000);

  // Keep one actual lease writer open through the board action. The signal
  // for the old bug is a blocked backend with the pause still uncommitted,
  // not a small elapsed-time threshold that a loaded machine might miss.
  async function withHeldLease(whileLocked: (row: Awaited<ReturnType<typeof leases>>[number]) => Promise<void>) {
    const [row] = await leases();
    expect(row!.status).toBe("retained");
    observeRunners(row!.providerLeaseId!);
    const writer = await t.db.$client.reserve();
    let pressing: Promise<void> | undefined;
    try {
      await writer.unsafe("begin");
      const [{ pid }] = await writer.unsafe("update environment_leases set updated_at = now() where id = $1 returning pg_backend_pid() as pid", [row!.id]);
      const started = Date.now();
      pressing = press("emergency-stop");
      await expect.poll(async () => {
        if ((await page()).emergencyStopped) return true;
        return (await t.db.execute(sql`select 1 from pg_stat_activity where datname = current_database()
          and ${pid}::int = any(pg_blocking_pids(pid))`)).length > 0;
      }, deadline).toBe(true);
      const status = await page();
      console.info("Held lease at press", { run: row!.heartbeatRunId, paused: status.emergencyStopped,
        verified: status.verifiedStopped, elapsedMs: Date.now() - started });
      expect(status.emergencyStopped).toBe(true);
      expect(status.verifiedStopped).toBe(false);
      expect(status.unconfirmedLeases.map((l: { leaseId: string }) => l.leaseId)).toContain(row!.id);
      await whileLocked(row!);
    } finally {
      await writer.unsafe("commit");
      writer.release();
      await pressing;
    }
  }

  boxIt("a held lease does not delay cancellation or another sandbox's stop", async () => {
    await sayHere("Check March.");
    const { db, companyId } = t;
    const [first] = await db.select().from(agents).where(eq(agents.id, t.agentId));
    const [second] = await db.insert(agents).values({ companyId, name: "Other worker", role: "engineer",
      status: "active", adapterType: first!.adapterType, adapterConfig: first!.adapterConfig,
      runtimeConfig: {}, permissions: {}, defaultEnvironmentId: t.environmentId }).returning();
    const [issue] = await db.insert(issues).values({ companyId, title: "Check July", status: "in_progress",
      priority: "medium", assigneeAgentId: second!.id, responsibleUserId: t.owner, createdByUserId: t.owner }).returning();
    await t.answersStop();
    await t.endlessTurns(true);
    await t.heartbeat.wakeup(second!.id, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: issue!.id }, contextSnapshot: { taskId: issue!.id, issueId: issue!.id } });
    await expect.poll(async () => (await t.turns()).length, deadline).toBe(2);
    const free = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.issueId, issue!.id)))[0]!;
    const other = await free();
    expect(other.status).toBe("active");
    observeRunners(other.providerLeaseId!);
    await startWorkers();
    await withHeldLease(async row => {
      expect((await free()).metadata?.sandboxStopAndRetain).toMatchObject({ leaseId: other.id });
      await expect.poll(async () => (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, other.heartbeatRunId!))))[0]?.status,
        deadline).toBe("cancelled");
      await expect.poll(async () => (await free()).status, { timeout: 120_000, interval: 500 }).toBe("released");
      expect(stops.map(stop => stop.id)).toEqual([other.providerLeaseId]);
      expect((await leases())[0]!.status).toBe("retained");
      expect((await page()).verifiedStopped).toBe(false);
      console.info("Free sandbox stopped before unlock", { held: row.id, free: other.id, run: other.heartbeatRunId });
    });
    await expect.poll(async () => (await page()).verifiedStopped, { timeout: 120_000, interval: 500 }).toBe(true);
    const [held] = await leases();
    expect(held!.metadata?.sandboxStopAndRetainReceipt).toMatchObject({ leaseId: held!.id });
    const since = Date.now();
    await observeMinute(async () => {
      expect((await page()).verifiedStopped).toBe(true);
      expect(stops.map(stop => stop.id)).toEqual([other.providerLeaseId, held!.providerLeaseId]);
      expect(stops.map(stop => stop.runners)).toEqual([0, 0]);
      expect(premature).toEqual([false, false]);
      expect([...t.boxes.values()].map(box => box.runners())).toEqual([0, 0]);
      expect(afterStop).toEqual([]);
      expect(destroyed).toEqual([]);
    });
    console.info("Held sandbox stopped after unlock", { run: held!.heartbeatRunId, observedMs: Date.now() - since });
  }, 360_000);

  boxIt("Resume while a held lease is locked cancels the late reservation", async () => {
    await sayHere("Check March.");
    await startWorkers();
    let notified = false;
    const off = subscribeDatabaseWork(t.db, DELIVERY_QUEUES.nativeEmergencyClose, (event, ids) => {
      if (event === "settled" && ids?.has(t.companyId)) notified = true;
    });
    await withHeldLease(async () => {
      off();
      expect.soft(notified, "a press with no free lease notifies the command guard").toBe(true);
      await press("emergency-resume");
      expect((await page()).emergencyStopped).toBe(false);
    });
    const since = Date.now();
    await observeMinute(async () => {
      const [row] = await leases();
      expect(row!.status).toBe("retained");
      expect(row!.metadata?.emergencySandboxClose).toBeUndefined();
      expect(row!.metadata?.sandboxStopAndRetain).toBeUndefined();
      expect(stops).toEqual([]);
      expect(destroyed).toEqual([]);
    });
    console.info("Held sandbox left alone after Resume", { observedMs: Date.now() - since });
  }, 240_000);

  // Make the warm lease due for its normal idle stop. The worker closes the
  // Runner and gets the provider's receipt. Nobody has pressed Emergency STOP.
  async function stoppedWhileIdle() {
    const [source] = await leases();
    const id = source!.providerLeaseId!;
    await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 24 * 60 * 60_000) })
      .where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.id, source!.id)));
    await expect.poll(async () => (await leases())[0]!.status, deadline).toBe("released");
    expect(t.running.has(id)).toBe(false);
    expect(t.boxes.get(id)!.runners()).toBe(0);
    stops = [];
    afterStop = [];
    return id;
  }

  boxIt.each(["Stop", "pause of the agent", "reassignment of the task"])(
    "ordinary %s during a wake that starts the sandbox but times out leaves it stopped", async how => {
    await sayHere("Check March.");
    await startWorkers();
    const id = await stoppedWhileIdle();
    const gate = barrier();
    let wakes = 0, startedAt = 0, stoppedAt = 0;
    t.provider.resume = () => ++wakes === 1 ? "timeout" : undefined;
    t.provider.onResumeTimeout = async () => {
      startedAt = Date.now();
      await gate.hold();
    };
    t.provider.beforeStopReceipt = async () => { stoppedAt = Date.now(); };
    const waking = sayHere("Check April.");
    await gate.wait();
    expect(t.running.has(id)).toBe(true);
    expect(await leases()).toHaveLength(1);
    const run = (await t.runs()).at(-1)!;
    // Pausing an agent needs a right that every real owner has.
    await t.db.insert(principalPermissionGrants).values({ companyId: t.companyId, principalType: "user", principalId: t.owner, permissionKey: "agents:create" });
    const pressedAt = Date.now();
    const pressing = Promise.resolve(how === "Stop" ? request(app).post(`/api/heartbeat-runs/${run.id}/cancel`).send({})
      : how === "pause of the agent" ? request(app).post(`/api/agents/${t.agentId}/pause`).send({})
      : sandboxBoard(t.db, t.pluginWorkerManager, t).giveTo(t.owner)).then(r => r.status);
    try {
      await expect.poll(async () => (await t.runs()).at(-1)!.status, deadline).toBe("cancelled");
    } finally { unblock(); }
    const http = await pressing;
    expect([200, 202]).toContain(http);
    await waking;
    const since = Date.now();
    await observeMinute(async () => {
      expect(t.boxes.get(id)!.runners()).toBe(0);
      expect(destroyed).toEqual([]);
    });
    const last = (await leases()).at(-1)!, ended = (await t.runs()).at(-1)!;
    console.info("Ordinary cancel wake outcome", { how, run: run.id, code: ended.errorCode, http, wakes, status: last.status,
      awake: t.running.has(id), awakeMs: (stoppedAt || Date.now()) - startedAt, fromPressMs: (stoppedAt || Date.now()) - pressedAt,
      observedMs: Date.now() - since, stops: stops.length, pending: !!last.metadata?.sandboxStopAndRetain });
    expect(ended.id).toBe(run.id);
    expect(t.running.has(id)).toBe(false);
    expect(stops.map(stop => stop.id)).toEqual([id]);
    expect(afterStop).toEqual([]);
    expect(await t.heard("Check April.")).toBe(0);
    expect(last.metadata?.remoteExecutionTermination).toMatchObject({ state: "stopped", providerLeaseId: id });
  }, 320_000);

  // The server that takes the press dies at the pause commit, before it has
  // cancelled a run, and another writer holds the lease just then. So the pause
  // of the agent ends the run, with an ordinary code, and no lease is reserved.
  // After a quick Resume only the run can tell what ended it. The second run
  // carries the stamp of an ordinary company pause: that keeps a queued run
  // with it (pause-after-person-stop.fork.integration.test.ts), and a later
  // pause doesn't replace it.
  boxIt.each(["of this STOP", "of an older ordinary pause"])(
    "a run that Emergency STOP ended through its agent's pause wakes nothing after a quick Resume, with the stamp %s", async stamp => {
    await sayHere("Check March.");
    const api = await secondServer();
    await startWorkers();
    const id = await stoppedWhileIdle();
    const { db, companyId } = t;
    const gate = barrier();
    // The run that each request to the provider is for, by the note on the lease.
    const asked: unknown[] = [];
    intercept = async method => {
      if (method === "environmentAcquireLease") asked.push(method);
      if (method === "environmentResumeLease") asked.push(((await leases())[0]!.metadata?.sandboxWakeAttempt as { runId?: string } | undefined)?.runId);
    };
    let wakes = 0;
    t.provider.resume = () => ++wakes === 1 ? "timeout" : undefined;
    t.provider.onResumeTimeout = gate.hold;
    const waking = sayHere("Check April.");
    await gate.wait();
    const run = (await t.runs()).at(-1)!;
    expect(asked).toEqual([run.id]);
    const older = { holds: ["company_paused"], companyPauseReason: null };
    if (stamp === "of an older ordinary pause") await db.update(heartbeatRuns)
      .set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ pauseStop: older })}::jsonb` })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, run.id)));

    await db.execute(sql.raw(`create function observe_pause() returns trigger language plpgsql as $$
      begin perform pg_notify('test_stop_committed', new.id::text); return new; end $$`));
    await db.execute(sql.raw(`create trigger observe_pause after update of pause_reason on companies
      for each row when (new.pause_reason = 'emergency_stop') execute function observe_pause()`));
    const gone = new Promise<void>(resolve => api.child.once("exit", () => resolve()));
    const listen = await db.$client.listen("test_stop_committed", company => {
      if (company === companyId) api.child.kill("SIGKILL");
    });
    const writer = await db.$client.reserve();
    try {
      await writer.unsafe("begin");
      await writer.unsafe("select id from environment_leases where company_id = $1 for update", [companyId]);
      await writer.unsafe("select id from heartbeat_runs where id = $1 for update", [run.id]);
      await Promise.race([gone, api.emergencyStop()]);
      await gone;
    } finally {
      await writer.unsafe("commit");
      writer.release();
      await listen.unlisten();
      await db.execute(sql.raw("drop trigger observe_pause on companies"));
      await db.execute(sql.raw("drop function observe_pause()"));
    }
    await expect.poll(async () => (await t.runs()).find(row => row.id === run.id)!.status, deadline).toBe("cancelled");
    await press("emergency-resume");
    const ended = (await t.runs()).find(row => row.id === run.id)!;
    const [lease] = await leases();
    console.info("Ended through the agent's pause", { run: run.id, stamp, code: ended.errorCode,
      pauseStop: ended.resultJson?.pauseStop, lease: lease!.status, asked: asked.length });
    expect(ended.errorCode).toBe("cancelled");
    expect(ended.resultJson?.pauseStop).toEqual(stamp === "of this STOP" ? { ...older, companyPauseReason: "emergency_stop" } : older);
    expect(lease!.status).toBe("released");
    expect(lease!.metadata?.emergencySandboxClose).toBeUndefined();
    expect((await page()).emergencyStopped).toBe(false);
    unblock();
    await waking;
    const since = Date.now();
    await observeMinute(async () => {
      expect(asked.filter(by => by === run.id)).toHaveLength(1);
      expect(asked).not.toContain("environmentAcquireLease");
      expect(destroyed).toEqual([]);
    });
    console.info("No wake after a quick Resume", { run: run.id, stamp, wakes, observedMs: Date.now() - since });
    expect(await t.heard("Check April.")).toBe(0);
    // The press counts only for the runs it met: the next one wakes the same sandbox.
    await expect.poll(agentState, { timeout: 120_000 }).toBe("ready");
    await sayHere("Check May.");
    await expect.poll(async () => { await t.drain(); return (await t.runs()).at(-1)!.status; },
      { timeout: 120_000, interval: 500 }).toBe("succeeded");
    expect(await t.heard("Check May.")).toBe(1);
    expect((await leases()).at(-1)!.providerLeaseId).toBe(id);
  }, 420_000);

  boxIt("an ordinary wake still succeeds when a concurrent writer replaces its note", async () => {
    await sayHere("Check March.");
    const [first] = await leases();
    let changed = false;
    intercept = async (method, id) => {
      if (method !== "environmentResumeLease" || id !== first!.providerLeaseId || changed) return;
      // A writer commits the metadata it read just before dispatch.
      await t.db.update(environmentLeases).set({ metadata: first!.metadata })
        .where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.id, first!.id)));
      changed = true;
    };
    await sayHere("Check April.");
    expect(changed).toBe(true);
    const next = (await t.runs())[1]!;
    console.info("Ordinary wake after concurrent write", { run: next.id, status: next.status });
    expect(next.status).toBe("succeeded");
    expect(await t.heard("Check April.")).toBe(1);
    expect((await leases())[1]!.providerLeaseId).toBe(first!.providerLeaseId);
  }, 120_000);

  async function stoppedAndResumed() {
    await press("emergency-stop");
    await expect.poll(async () => (await page()).verifiedStopped, { timeout: 150_000, interval: 500 }).toBe(true);
    expect(stops).toHaveLength(1);
    expect(premature).toEqual([false]);
    await press("emergency-resume");
    await expect.poll(agentState, deadline).toBe("ready");
    stops = [];
    premature = [];
    afterStop = [];
  }

  boxIt.each(["idle", "stopped"])("an unanswered wake of an %s sandbox owes a stop and cannot retry after the press", async state => {
    await sayHere("Check March.");
    const [source] = await leases();
    const id = source!.providerLeaseId!;
    observeRunners(id);
    await startWorkers();
    if (state === "stopped") await stoppedAndResumed();
    const gate = barrier();
    const calls: string[] = [];
    let pressed = false;
    intercept = async method => {
      if (pressed && (method === "environmentResumeLease" || method === "environmentAcquireLease")) calls.push(method);
      if (method === "environmentResumeLease") await gate.hold();
    };
    t.provider.resume = () => "timeout";
    const waking = sayHere("Check April.");
    await gate.wait();
    expect(await leases()).toHaveLength(1);
    const pressing = press("emergency-stop");
    try {
      await expect.poll(async () => (await page()).emergencyStopped, deadline).toBe(true);
      pressed = true;
      await expect.poll(async () => (await page()).activeRuns, deadline).toBe(0);
      const pending = (await leases())[0]!;
      console.info("Unanswered wake at STOP", { state, run: source!.heartbeatRunId, status: pending.status,
        verified: (await page()).verifiedStopped });
      expect.soft((await page()).verifiedStopped).toBe(false);
      expect.soft(pending.metadata?.sandboxStopAndRetain).toMatchObject({ leaseId: source!.id });
      if (state === "idle") {
        // Keep the RPC outstanding beyond the normal 30-second close window.
        // A stop issued before its timeout would not cover this wake.
        const paused = Date.now();
        for await (const _ of samples(500)) {
          expect((await page()).verifiedStopped).toBe(false);
          expect(stops).toEqual([]);
          if (Date.now() - paused >= 32_000) break;
        }
      }
    } finally { unblock(); }
    await pressing;
    await expect.poll(async () => (await page()).verifiedStopped, { timeout: 150_000, interval: 500 }).toBe(true);
    const since = Date.now();
    await observeMinute(async () => {
      expect((await page()).verifiedStopped).toBe(true);
      expect(calls).toEqual([]);
      expect(t.running.has(id)).toBe(false);
      expect(stops.map(stop => stop.id)).toEqual([id]);
      expect(premature).toEqual([false]);
      expect(destroyed).toEqual([]);
    });
    await waking;
    expect((await leases())[0]!.metadata?.sandboxStopAndRetainReceipt).toMatchObject({ leaseId: source!.id });
    expect(await t.heard("Check April.")).toBe(0);
    console.info("Unanswered wake stopped", { state, run: source!.heartbeatRunId, calls, observedMs: Date.now() - since });
  }, 420_000);

  boxIt.each(["confirmed", "refused"])("replacement after Emergency Resume records a %s destroy", async answer => {
    await sayHere("Check March.");
    const [source] = await leases();
    const id = source!.providerLeaseId!;
    await startWorkers();
    await stoppedAndResumed();
    t.provider.destroyRefused = () => answer === "refused";
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` })
      .where(eq(environments.id, t.environmentId));
    await sayHere("Check April.");
    await expect.poll(() => destroyed.includes(id), deadline).toBe(true);
    const [old, next] = await leases();
    expect(destroyed).toEqual([id]);
    console.info("Post-Resume destroy", { answer, run: old!.heartbeatRunId, status: old!.status, cleanup: old!.cleanupStatus });
    if (answer === "refused") {
      expect(old).toMatchObject({ status: "pending_cleanup", cleanupStatus: "failed" });
      expect(old!.metadata?.remoteExecutionTermination).toBeUndefined();
      // A refused destroy leaves this allocation to the next cleanup pass.
      // This case is about custody, not whether the blocked message can run.
      t.provider.destroyRefused = undefined;
      // Stage only this test lease as due. A boot sweep ignores the age
      // backoff but still honors the provider cooldown from the prior stop.
      await t.db.update(environmentLeases).set({
        metadata: sql`jsonb_set(${environmentLeases.metadata}, '{pendingCleanupRetryAfterMs}', '0'::jsonb)`,
      }).where(and(eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.id, old!.id),
        eq(environmentLeases.status, "pending_cleanup")));
      await (await t.otherServer()).sweep();
      expect((await leases())[0]).toMatchObject({ status: "expired", cleanupStatus: "success" });
      expect(destroyed).toEqual([id, id]);
      console.info("Refused destroy retried", { run: old!.heartbeatRunId, attempts: destroyed.length });
    } else {
      expect(next!.providerLeaseId).not.toBe(id);
      expect((await t.runs()).at(-1)!.status).toBe("succeeded");
      expect(old).toMatchObject({ status: "expired", cleanupStatus: "success" });
      expect(old!.metadata?.remoteExecutionTermination).toMatchObject({ state: "destroyed", providerLeaseId: id });
      await sayHere("Check May.");
      expect((await t.runs()).at(-1)!.status).toBe("succeeded");
      expect(destroyed).toEqual([id]);
      expect(new Set((await turns()).map(turn => turn.thread)).size).toBe(1);
    }
  }, 360_000);

  boxIt("only the pressing server has no running sandbox worker", async () => {
    await sayHere("Check March.");
    const api = await secondServer();
    await startWorkers();
    await stopAndWatch(false, () => api.emergencyStopWithoutWorker());
  }, 360_000);

  boxIt("the server that takes the press dies at the pause commit", async () => {
    await sayHere("Check March.");
    const api = await secondServer();
    await startWorkers();
    // PostgreSQL sends the observation only on COMMIT. Kill the HTTP process,
    // not the controller that holds the session or the cleanup worker.
    await t.db.execute(sql.raw(`create function observe_pause() returns trigger language plpgsql as $$
      begin perform pg_notify('test_stop_committed', new.id::text); return new; end $$`));
    await t.db.execute(sql.raw(`create trigger observe_pause after update of pause_reason on companies
      for each row when (new.pause_reason = 'emergency_stop') execute function observe_pause()`));
    const gone = new Promise<void>((resolve, reject) => api.child.once("exit", (_, signal) =>
      signal === "SIGKILL" ? resolve() : reject(new Error("The request process did not die by SIGKILL"))));
    const listen = await t.db.$client.listen("test_stop_committed", id => {
      if (id === t.companyId) api.child.kill("SIGKILL");
    });
    try {
      await stopAndWatch(false, async () => {
        await Promise.race([gone, api.emergencyStop()]);
        await gone;
        expect((await page()).emergencyStopped).toBe(true);
        console.info("Request process killed on pause commit", t.companyId);
      });
    } finally {
      await listen.unlisten();
      await t.db.execute(sql.raw("drop trigger observe_pause on companies"));
      await t.db.execute(sql.raw("drop function observe_pause()"));
    }
  }, 360_000);

  boxIt("immediate Resume and another message cannot leave a late stop under the next run", async () => {
    await sayHere("Check March.");
    const [first] = await leases();
    const id = first!.providerLeaseId!;
    // Resume before lifecycle projection has paused the idle agent. Send
    // the message while the provider has received no stop at all.
    observeRunners(id);
    const pressing = press("emergency-stop");
    await expect.poll(async () => (await page()).emergencyStopped, deadline).toBe(true);
    // The old gap (pause committed, reservation not yet written) must be impossible.
    const [reserved] = await leases();
    expect(reserved!.status).toBe("pending_cleanup");
    expect(reserved!.metadata?.sandboxStopAndRetain).toMatchObject({ leaseId: first!.id, providerLeaseId: id });
    expect(stops).toHaveLength(0);
    await press("emergency-resume");
    await t.say("Check April.");
    expect(stops).toHaveLength(0);
    await startWorkers();
    await pressing;
    await expect.poll(async () => { await t.drain(); return (await t.runs())[1]?.status; },
      { timeout: 150_000, interval: 500 }).toBe("succeeded");
    expect(await t.heard("Check April.")).toBe(1);
    const [previous, next] = await leases();
    expect(previous!.status).toBe("expired");
    expect(next).toMatchObject({ providerLeaseId: id, status: "retained" });
    expect(stops.map(stop => stop.id)).toEqual([id]);
    expect(stops[0]!.runners).toBe(0);
    observeRunners(id);
    const since = Date.now();
    await observeMinute(() => {
      expect(t.boxes.get(id)!.runners()).toBe(1);
      expect(destroyed).toEqual([]);
      expect(stops).toHaveLength(1);
    });
    expect((await leases())[0]!.status).toBe("expired");
    console.info("Same box after immediate Resume", { predecessor: first!.heartbeatRunId, next: next!.heartbeatRunId,
      observedMs: Date.now() - since, stops: stops.length, destroyed });
  }, 360_000);

  boxIt.each(["here", "peer"])("a message is being prepared over a session held %s", async holder => {
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "false");
    if (holder === "peer") await t.say("Check March.", {}, (await secondServer()).wakeup);
    else await sayHere("Check March.");
    const gate = barrier();
    intercept = async method => {
      if (!/Execute|SyncIn|Realize/.test(method)) return;
      const rows = await leases();
      if (rows.length === 2 && rows[1]!.status === "active") await gate.hold();
    };
    const preparing = sayHere("Check April.");
    await gate.wait();
    expect(await t.heard("Check April.")).toBe(0);
    await startWorkers();
    await stopAndWatch();
    await preparing;
  }, 360_000);

  async function answered() {
    return await t.answerCount().catch((error: NodeJS.ErrnoException) => {
      if (error.code === "ENOENT") return 0;
      throw error;
    }) > 0;
  }

  boxIt.each(["here", "peer"])("the turn just answered and its files are being saved %s", async holder => {
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "false");
    const gate = barrier();
    t.provider.refuse = async ({ direction }) => {
      if (direction === "out" && await answered()) await gate.hold();
      return false;
    };
    const saving = holder === "peer" ? t.say("Check March.", {}, (await secondServer()).wakeup) : sayHere("Check March.");
    await gate.wait();
    expect((await leases()).at(-1)!.status).toBe("active");
    await startWorkers();
    await stopAndWatch();
    await saving;
  }, 360_000);

  boxIt.each([
    { save: "saved", refused: false, holder: "here" },
    { save: "not saved", refused: true, holder: "here" },
    { save: "saved", refused: false, holder: "peer" },
    { save: "not saved", refused: true, holder: "peer" },
  ])("an idle agent goes on in the same conversation, its last turn $save, its session held $holder", async ({ refused, holder }) => {
    t.provider.refuse = ({ direction, to }) => refused && direction === "out" && to.includes("/failover-backups/");
    if (holder === "here") await sayHere("Check March.");
    else await t.say("Check March.", {}, (await secondServer()).wakeup);
    await expect.poll(() => t.transfers.some(tr => tr.direction === "out" && tr.to.includes("/failover-backups/") &&
      tr.refused === refused), deadline).toBe(true);
    const [lease] = await leases();
    await startWorkers();
    await stopAndWatch();
    t.provider.refuse = () => false;
    await t.say("Check April.");
    await expect.poll(async () => { await t.drain(); return (await t.runs()).at(-1)!.status; },
      { timeout: 120_000, interval: 500 }).toBe("succeeded");
    expect(await t.heard("Check April.")).toBe(1);
    const [{ thread }] = await turns();
    expect(await turns()).toEqual([{ thread, before: 0 }, { thread, before: 1 }]);
    expect((await leases()).map(row => row.providerLeaseId)).toEqual([lease!.providerLeaseId, lease!.providerLeaseId]);
  }, 420_000);

  boxIt.each(["here", "peer", "dead peer"])("the work of an agent ends on a server: %s", async holder => {
    const controller = holder === "here" ? null : await secondServer();
    const say = (words: string) => controller ? t.say(words, {}, controller.wakeup) : sayHere(words);
    await say("Check March.");
    await t.answersStop();
    await t.endlessTurns(true);
    const working = say("Check April.");
    await expect.poll(() => t.heard("Check April."), deadline).toBe(1);
    if (holder === "dead peer") {
      const gone = new Promise(resolve => controller!.child.once("exit", resolve));
      controller!.child.kill("SIGKILL");
      await gone;
    }
    await startWorkers();
    await stopAndWatch(holder === "dead peer");
    if (holder !== "dead peer") await working;
  }, 360_000);

  boxIt("the owner hangs in the last file transfer, then hears the reply after stop", async () => {
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "false");
    const gate = barrier();
    t.provider.refuse = async ({ direction }) => {
      if (direction === "out" && await answered()) await gate.hold();
      return false;
    };
    const controller = await secondServer();
    const saving = t.say("Check March.", {}, controller.wakeup);
    await gate.wait();
    await startWorkers();
    // Release only once the provider has confirmed the stop and the receipt
    // has committed. No subsequent operation may run on this old session.
    await stopAndWatch(true, async () => {
      await press("emergency-stop");
      const [current] = await leases();
      if (current!.status === "pending_cleanup") expect(current!.metadata?.sandboxStopAndRetain).toBeDefined();
      await expect.poll(async () => (await leases()).at(-1)?.status, { timeout: 120_000 }).toBe("released");
    }, true);
    await saving;
  }, 360_000);

  boxIt.each(["without stop", "working without stop", "not reusable"])("ordinary cleanup keeps its delay: %s", async kind => {
    if (kind === "not reusable") {
      await t.db.update(environments).set({ config: sql`${environments.config} || '{"reuseLease":false}'::jsonb` })
        .where(eq(environments.id, t.environmentId));
      await t.db.update(agents).set({ adapterConfig: sql`(${agents.adapterConfig} - 'idleTimeoutMs') || '{"lifecycleMode":"per_turn"}'::jsonb` })
        .where(eq(agents.id, t.agentId));
    }
    if (kind !== "without stop") {
      await t.answersStop();
      await t.endlessTurns(true);
      void sayHere("Check March.");
      await expect.poll(() => t.heard("Check March."), deadline).toBe(1);
    } else await sayHere("Check March.");
    const [lease] = await leases();
    expect(lease!.leasePolicy).toBe(kind !== "not reusable" ? "reuse_by_environment" : "ephemeral");
    await startWorkers();
    await press("emergency-stop");
    const since = Date.now();
    await observeMinute(async () => {
      const ordinary = (await leases())[0]!;
      expect(ordinary.status).toBe("pending_cleanup");
      expect(ordinary.metadata?.sandboxStopAndRetain).toBeUndefined();
      expect(stops).toEqual([]);
      expect(destroyed).toEqual([]);
      expect((await page()).verifiedStopped).toBe(false);
    });
    console.info("Ordinary cleanup pending", { run: lease!.heartbeatRunId, observedMs: Date.now() - since });
  }, 180_000);

  boxIt("export retry reclaims its lease without the old emergency mark", async () => {
    const { db, companyId, agentId, issueId, environmentId } = t;
    const { providerLeaseId, provider, pluginId, metadata } = await t.exportSource();
    const runId = randomUUID(), leaseId = randomUUID(), actionId = randomUUID();
    const cause = "native_workspace_sync_out_retry_exhausted";
    const digest = "a".repeat(64);
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { objective: "Export saved work", criteria: [{ id: "objective" }] }, canonicalSha256: digest,
      createdByActorType: "system", createdByActorId: "test" }).returning();
    const completionContractId = contract!.id;
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, id: runId, nativeIssueId: issueId,
      runtimeMode: "native", status: "failed", nativePhase: "terminal_failure", completionContractId,
      runnerProfileJson: { nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v1", state: "prepared",
        descriptorSha256: digest, baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: randomUUID(),
        leaseId, providerLeaseId, remoteCwd: metadata.remoteCwd, resourceDisposition: "stop_and_retain" } } });
    const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId,
      serverFingerprint: digest, schemaStatus: "accepted", resultJson: { work: "Checked" }, canonicalSha256: digest }).returning();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure",
      resultId: result!.id, failureCode: cause });
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId, ownerType: "board",
      kind: "active_run_watchdog", returnOwnerAgentId: agentId, cause, fingerprint: runId, evidence: { runId },
      nextAction: "Repair saved files" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, issueId, heartbeatRunId: runId,
      provider, providerLeaseId, leasePolicy: "reuse_by_environment", status: "released", cleanupStatus: "success",
      releasedAt: new Date(), metadata: { ...metadata, driver: "sandbox", provider, pluginId, sandboxProviderPlugin: true,
        emergencySandboxClose: { leaseId, deadline: Date.now() - 1 },
        remoteExecutionTermination: { schema: "paperclip.remote-termination.v1", companyId, runId, leaseId, provider,
          providerLeaseId, state: "stopped", confirmedAt: new Date().toISOString() } } });
    const marked: boolean[] = [];
    intercept = async method => {
      if (method === "environmentResumeLease") marked.push(!!(await leases())[0]!.metadata?.emergencySandboxClose);
    };
    await sandboxBoard(db, t.pluginWorkerManager, t).retryExport(actionId, runId);
    const [active] = await leases();
    marked.push(!!active!.metadata?.emergencySandboxClose);
    console.info("Export retry mark at claim and reactivation", { run: runId, marked });
    expect(active).toMatchObject({ id: leaseId, status: "active", providerLeaseId });
    expect(marked).toEqual([false, false]);
  }, 120_000);
});
