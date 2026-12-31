// Fork: a run that starts right after the one before it, on another server than the one that still holds the conversation warm,
// prepares once. It used to prepare, find the session held, ask for it only then, and prepare all over again. Real queue, worker,
// PostgreSQL, executor and Runner; the other server is a process of its own. Only the provider is a stand-in.
import { asc, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { heartbeatRunEvents, heartbeatRuns, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { DATABASE_WORK_CHANNEL, subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { lockNativeRunnerCheckpointOwner, validateNativeRunnerCheckpointOwner } from "./native-runner-checkpoint.js";
import { waitForWarmHolder, warmHolderStartWait } from "./warm-holder-request.fork.js";

type Run = Awaited<ReturnType<Awaited<ReturnType<typeof refusingSandboxTask>>["runs"]>>[number];
const WORDS = "Check April too.";

describeEmbeddedPostgres("a run that starts while another server holds its conversation warm", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const startWait = warmHolderStartWait.ms;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>);
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // Servers that overlap hear each other as in a deployment.
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  });
  afterEach(async () => { warmHolderStartWait.ms = startWait; await stopSignals?.(); await t?.close(); });

  /** One finished turn on the other server, which keeps the session warm. Its idle time is ten minutes. */
  async function heldElsewhere() {
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.runs();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select({ status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
      .where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status), { timeout: 15_000 }).toContain("current");
    return { other, first: first! };
  }
  const second = async () => (await t.runs())[1];
  /** What the run's own log says of its starts and its waits. */
  const starts = async (runId: string) => (await t.db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents)
    .where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq)))
    .map(event => event.message ?? "").filter(message => /^run started|waiting|^Preparation failed/.test(message));
  /** What a start does before it touches the box, without the rest of the start. */
  const waitAsAStart = (first: Run, signal = new AbortController().signal) => waitForWarmHolder(t.db,
    { id: crypto.randomUUID(), companyId: t.companyId, agentId: t.agentId, issueId: t.issueId, createdAt: new Date() },
    { lastRunId: first.id, sessionId: first.nativeSessionId! }, signal);
  /** Counts what the server that holds a session is asked, by anybody. */
  function requests() {
    let count = 0;
    const stop = subscribeDatabaseWork(t.db, DELIVERY_QUEUES.nativeWarmOwnerHandover, (event, hints) => { if (event === "settled" && hints) count += hints.size; });
    return { count: () => count, stop };
  }
  const closedRecord = async (runId: string) => (await t.db.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
    .where(eq(nativeRunFinalizations.runId, runId)))[0]?.detail?.warmSessionClosed;

  boxIt.each([["was already waiting when the run before ended", true], ["comes right after the run before", false]])(
    "prepares once and goes on with the same conversation when its message %s", async (_when, waiting) => {
    if (waiting) {
      // The turn is over, so it can take no more input, and its run is still saving the workspace: a message waits for its own run.
      const other = await t.otherServer();
      let save!: () => void, saving = false;
      const held = new Promise<void>(resolve => { save = resolve; });
      t.provider.refuse = async ({ direction, from, to }) => {
        if (direction === "out" && `${from} ${to}`.includes("paperclip-workspace-manifest")) { saving = true; await held; }
        return false;
      };
      const said = t.say("Check March.", {}, other.wakeup);
      try {
        await expect.poll(() => saving, { timeout: 60_000 }).toBe(true);
        await other.takeNoMore();
        await t.say(WORDS);
        expect((await t.runs()).map(run => run.status), "the message waits for the run before").toEqual(["running"]);
      } finally { save(); }
      await said;
      // Its run is made as the one before ends. The server that made it takes no more, so it stays in line.
      await expect.poll(async () => (await t.runs()).map(run => run.status), { timeout: 30_000 }).toEqual(["succeeded", "queued"]);
      await t.heartbeat.resumeQueuedRuns();
    } else {
      await heldElsewhere();
      await t.say(WORDS);
    }
    // Nothing here moves the run on: the server's own schedule does.
    await expect.poll(async () => (await second())?.status, { timeout: 90_000, interval: 200 }).toBe("succeeded");
    const [first, run] = await t.runs() as [Run, Run], opens = await t.opens();
    expect(await starts(run.id), "it starts once, and waits for no server").toEqual(["run started"]);
    expect(run.nativeSessionId).toBe(first.nativeSessionId);
    expect(opens.slice(1)).toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    expect(await t.heard(WORDS), "the message reaches the model once").toBe(1);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect([...t.boxes.values()].reduce((sum, box) => sum + box.runners(), 0), "Runners alive").toBe(1);
  }, 240_000);

  boxIt("does not take the session from a turn that is still at work", async () => {
    const { other, first } = await heldElsewhere();
    const turn = await t.pauseNextTurn(), said = t.say(WORDS, {}, other.wakeup);
    await expect.poll(turn.paused, { timeout: 60_000 }).toBe(true);
    // The same request a start makes. It goes unanswered to its bound, well past the holder's one second before it closes.
    warmHolderStartWait.ms = 4_000;
    await waitAsAStart(first);
    expect(await closedRecord(first.id)).toBeUndefined();
    expect((await second())!.status).toBe("running");
    await turn.goOn();
    await said;
    expect(await second()).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(await t.opens(), "the session was never closed and opened again").toHaveLength(1);
    expect((await t.turns()).map(entry => entry.before)).toEqual([0, 1]);
    // That run took the session over. Stopped and still on its task, it keeps a late holder of the run before from saving over it.
    const run = (await second())!;
    const [held] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first.id));
    const late = { companyId: t.companyId, issueId: t.issueId, runId: first.id, authorityRunId: first.id, bootId: held!.controllerBootId!,
      generation: held!.controllerGeneration, leaseOwner: null };
    await expect(t.db.transaction(async tx => {
      await tx.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, run.id));
      await tx.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, t.issueId));
      await validateNativeRunnerCheckpointOwner(tx, late, await lockNativeRunnerCheckpointOwner(tx, late), false);
    })).rejects.toThrow("native_runner_checkpoint_owner_lost");
  }, 240_000);

  boxIt("goes on at its bound and at a Stop while the database does not answer, and then asks nobody any more", async () => {
    const { first } = await heldElsewhere(), asked = requests(), lock = await t.db.$client.reserve();
    const seconds = async (wait: Promise<void>) => { const from = Date.now(); await wait; return (Date.now() - from) / 1_000; };
    warmHolderStartWait.ms = 3_000;
    try {
      await lock`begin`;
      await lock`lock table native_run_finalizations in access exclusive mode`;
      expect(await seconds(waitAsAStart(first)), "seconds to the bound").toBeLessThan(5);
      const stop = new AbortController();
      setTimeout(() => stop.abort(), 500);
      expect(await seconds(waitAsAStart(first, stop.signal)), "seconds to the Stop").toBeLessThan(2);
      expect((await t.db.execute(sql`select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`)).length,
        "both still wait for the table").toBeGreaterThanOrEqual(2);
    } finally { await lock`rollback`; lock.release(); }
    // What was still on its way has its answer now.
    await expect.poll(async () => (await t.db.execute(sql`select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`)).length).toBe(0);
    await new Promise(resolve => setTimeout(resolve, 1_000));
    asked.stop();
    expect(asked.count()).toBe(0);
    expect(await closedRecord(first.id), "the other server still has its session").toBeUndefined();
  }, 240_000);

  boxIt("takes a request back when a Stop comes before it is sent", async () => {
    const { first } = await heldElsewhere(), stop = new AbortController(), heard: string[] = [];
    // What the other servers hear, in the order in which it was committed.
    const listener = await t.db.$client.listen(DATABASE_WORK_CHANNEL, payload => {
      heard.push(...[DELIVERY_QUEUES.nativeWarmOwnerHandover, "marker"].filter(topic => payload.includes(`"${topic}"`)));
    });
    // The Stop comes when the request is in its transaction, and the transaction has not committed.
    const unsubscribe = subscribeDatabaseWork(t.db, DELIVERY_QUEUES.nativeWarmOwnerHandover, event => { if (event === "intent") stop.abort(); });
    await waitAsAStart(first, stop.signal);
    unsubscribe();
    expect(stop.signal.aborted, "it was about to ask").toBe(true);
    await expect.poll(async () => (await t.db.execute(sql`select pid from pg_stat_activity where datname = current_database()
      and xact_start is not null and pid <> pg_backend_pid()`)).length, { timeout: 10_000 }).toBe(0);
    await t.db.execute(sql`select pg_notify(${DATABASE_WORK_CHANNEL}, '{"topic":"marker"}')`);
    await expect.poll(() => heard, { timeout: 10_000 }).toContain("marker");
    expect(heard, "nobody was asked before the marker").toEqual(["marker"]);
    // A start that nobody stops is heard.
    await waitAsAStart(first);
    expect(heard).toContain(DELIVERY_QUEUES.nativeWarmOwnerHandover);
    expect(await closedRecord(first.id)).toBeDefined();
    await listener.unlisten();
  }, 240_000);

  boxIt("does not ask for a conversation that it does not go on in", async () => {
    const { first } = await heldElsewhere(), asked = requests();
    // The task has another workspace now: the next run begins a new conversation.
    await t.say(WORDS, { workspaceSelectionChanged: true });
    await expect.poll(async () => (await second())?.status, { timeout: 90_000, interval: 200 }).toBe("succeeded");
    asked.stop();
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "start"]);
    expect((await second())!.nativeSessionId).not.toBe(first.nativeSessionId);
    expect(asked.count(), "requests for the session").toBe(0);
  }, 240_000);

  boxIt("ends at once when it is stopped while it waits, and has not touched the box", async () => {
    const { first } = await heldElsewhere();
    let release!: () => void, closing = false;
    const held = new Promise<void>(resolve => { release = resolve; });
    // The holder hears the request, and its save takes longer than the person waits.
    t.provider.refuse = async ({ direction, to }) => {
      if (direction === "out" && to.includes("/failover-backups/")) { closing = true; await held; }
      return false;
    };
    try {
      await t.say(WORDS);
      await expect.poll(() => closing, { timeout: 60_000 }).toBe(true);
      const run = (await second())!;
      expect(await starts(run.id)).toEqual([]);
      await t.heartbeat.cancelRun(run.id, "Cancelled by a user");
      await t.heartbeat.drainActiveRunExecutions();
      expect((await second())!.status).toBe("cancelled");
      expect(await starts(run.id)).toEqual([]);
      expect(await closedRecord(first.id), "the holder is still saving").toBeUndefined();
    } finally { release(); }
    await expect.poll(() => closedRecord(first.id), { timeout: 30_000 }).toBeTruthy();
  }, 240_000);

  boxIt.each([["while it starts", startWait], ["while it waits", 0]])(
    "still closes the session when the run that asked for it is stopped %s", async (_when, wait) => {
    warmHolderStartWait.ms = wait;
    const { other, first } = await heldElsewhere();
    const lock = await t.db.$client.reserve();
    let asked = false, stopped: Promise<unknown> = Promise.resolve();
    const unsubscribe = subscribeDatabaseWork(t.db, DELIVERY_QUEUES.nativeWarmOwnerHandover, event => { if (event === "settled") asked = true; });
    try {
      await lock`select pg_advisory_lock(4711)`;
      await t.say(WORDS);
      await expect.poll(() => asked, { timeout: 60_000, interval: 20 }).toBe(true);
      const run = (await second())!;
      if (wait === 0) await expect.poll(() => starts(run.id), { timeout: 60_000, interval: 20 }).toContainEqual(expect.stringContaining("waiting"));
      // The Stop is ending the run when the holder, which suspends its Runner, looks at the run that comes after it.
      await t.db.execute(sql.raw(`create function slow_stop() returns trigger language plpgsql as $$ begin
        if new.id = '${run.id}' and new.status = 'cancelled' then perform pg_advisory_xact_lock(4711); end if;
        return new; end $$`));
      await t.db.execute(sql`create trigger slow_stop before update on heartbeat_runs for each row execute function slow_stop()`);
      // A Runner that has suspended does not connect again: a connection the holder drops now is its last.
      t.provider.answers = () => false;
      stopped = other.stop(run.id);
      await expect.poll(async () => (await t.db.execute(sql`select pid from pg_stat_activity where datname = current_database()
        and wait_event_type = 'Lock' and query like '%"heartbeat_runs"%for share%'`)).length, { timeout: 30_000, interval: 20 }).toBe(1);
      expect((await second())!.status).toBe("running");
    } finally {
      unsubscribe();
      await lock`select pg_advisory_unlock_all()`;
      lock.release();
      await stopped;
      await t.db.execute(sql`drop function if exists slow_stop() cascade`);
    }
    await expect.poll(() => closedRecord(first.id), { timeout: 15_000 }).toBeTruthy();
    t.provider.answers = () => true;
    // A run that waits has the box already. Its release is a sweep's work, and none runs here.
    if (wait === 0) return;
    await t.say("And May?", {}, other.wakeup);
    await expect.poll(async () => (await t.runs()).map(run => run.status), { timeout: 60_000 }).toEqual(["succeeded", "cancelled", "succeeded"]);
    expect((await t.opens()).map(open => open.event), "it goes on in the same conversation").toEqual(["start", "resume"]);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
  }, 240_000);
});
