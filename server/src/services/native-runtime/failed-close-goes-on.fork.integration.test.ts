// Fork: the close of a warm conversation failed for good, and its sandbox was stopped with the last turn unsaved. The next run goes on from
// the sandbox's own disk.
// Real queue, worker, PostgreSQL, routes, executor and Runner. The sandbox provider and the model are stand-ins.
import { appendFile, chmod, cp } from "node:fs/promises";
import { dirname, join, relative } from "node:path";
import { and, eq, like } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { startMaintenancePostgresProxy } from "../../__tests__/helpers/maintenance/postgres-proxy.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";

const WORDS = "Can you look at April as well?", ENTRY = "AGENTS.md";

describeEmbeddedPostgres("a warm conversation whose close failed for good, in a sandbox that was stopped", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let proxy: Awaited<ReturnType<typeof startMaintenancePostgresProxy>> | undefined;
  afterEach(async () => {
    signal("SIGCONT");
    await t?.close();
    await proxy?.stop();
    proxy = undefined;
  });

  const box = () => [...t.boxes.values()].at(-1)!;
  const signal = (name: "SIGSTOP" | "SIGCONT") => { for (const each of t?.boxes.values() ?? []) each.signalRunners(name); };
  const answered = (timeout = 45_000) => expect.poll(() => t.heard(WORDS), { timeout, interval: 250 }).toBe(1);

  /** One finished turn whose conversation is saved nowhere but in the sandbox. */
  async function unsavedTurn(idleTimeoutMs?: number, during?: () => Promise<void>) {
    t = await refusingSandboxTask(fixture, { agentFiles: true, controllerDatabaseUrl: proxy?.url, idleTimeoutMs });
    // As the server itself writes it, so that a version put back is the same file again.
    await chmod(join(t.agentFiles, ENTRY), 0o600);
    vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "false");
    Object.assign(t.provider, { reopenRecordedFolder: true, uploadsReplaceReadOnly: true, bootsAnew: true });
    if (during) await t.hold("answer");
    const turn = t.wake();
    if (during) {
      await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1);
      await during();
      await t.release("answer");
    }
    const [first] = await turn;
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    expect(await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).toEqual([]);
    return first!;
  }
  /** The model changes its agent's own files, and the server's disk refuses the write. Nobody can say what became of it, so the call is
   * rejected: the model gets no answer, and the server breaks with the Runner and dials it again. */
  async function rejectedCall() {
    await t.calls("read_agent_instructions", {});
    await expect.poll(async () => (await t.toolAnswers()).length, { timeout: 25_000 }).toBe(1);
    const baseRevisionId = /"revision\\*":\{.*?"id\\*":\\*"([0-9a-f-]{36})/.exec((await t.toolAnswers())[0]!)?.[1];
    expect(baseRevisionId).toBeTruthy();
    let dials = 0;
    t.provider.answers = () => { dials++; return true; };
    await chmod(t.agentFiles, 0o500);
    try {
      await t.calls("update_agent_instructions", { entryFile: ENTRY, content: "Check the ledger twice.\n", baseRevisionId });
      await expect.poll(() => dials, { timeout: 30_000 }).toBeGreaterThan(0);
    } finally { await chmod(t.agentFiles, 0o700); }
    expect(await t.toolAnswers()).toHaveLength(1);
  }
  async function personWrites() {
    await t.say(WORDS);
    await t.heartbeat.resumeQueuedRuns();
    await answered();
    await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded");
  }
  /** The same conversation, and the model knew each turn before. */
  async function wentOn(first: typeof heartbeatRuns.$inferSelect) {
    expect((await t.runs()).at(-1)!.nativeSessionId).toBe(first.nativeSessionId);
    expect(new Set((await t.opens()).map(open => open.thread)).size).toBe(1);
    expect((await t.turns()).map(turn => turn.before)).toEqual((await t.turns()).map((_, before) => before));
  }

  /** Each start that fell on the other server has written down that its sandbox is stopped. Before that, the next run waits a minute. */
  const stopsAreWrittenDown = async () => {
    const fallen = (await t.runs()).slice(1).map(run => run.id);
    await expect.poll(async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.issueId, t.issueId)))
      .filter(lease => fallen.includes(lease.heartbeatRunId!))
      .every(lease => lease.releasedAt !== null && lease.status !== "active" && lease.status !== "pending_cleanup"), { timeout: 30_000 }).toBe(true);
  };
  const theirAgentFiles = () => join(dirname(t.controller), "server0", "home", relative(process.env.PAPERCLIP_HOME!, t.agentFiles));
  /** How many commands this server has written down for the conversation's Runner. A close begins with one. */
  const commands = async () => (await t.db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints)
    .where(and(eq(nativeRunnerCheckpoints.issueId, t.issueId), like(nativeRunnerCheckpoints.part, "command:%")))).length;

  boxIt.each(["a journal write", "a live Runner", "a write past the idle retries"])("keeps the other server waiting for %s", async reason => {
    const live = reason === "a live Runner", late = reason === "a write past the idle retries";
    // Stop the old controller's next journal write before its first row lock.
    // Holding that lock instead would also block the close receipt itself.
    let held = false, holdWrite = false, inspections = 0, checkedSuccessor = false;
    let open!: () => void;
    const gate = new Promise<void>(resolve => { open = resolve; });
    if (!live) proxy = await startMaintenancePostgresProxy(fixture.current.temporary.connectionString, false, query => {
      // After the first requested probe, the owner checks for a recorded
      // successor only if it could not release on the process scan alone.
      if (late && inspections >= 5 && query.sql.includes("max(owner_event.created_at)")) checkedSuccessor = true;
      if (holdWrite && !held && query.sql.includes('"checkpoint_owner"')) {
        held = true;
        return gate;
      }
    });
    const first = await unsavedTurn(late ? 8_000 : undefined);
    if (late) signal("SIGSTOP");
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, work, { directDatabaseUrl: fixture.current.temporary.connectionString });
    await signals.ready();
    try {
      holdWrite = late;
      t.provider.loseCommand = args => {
        if (args.includes("paperclip-runner-session-inspect")) inspections++;
        if (late) return args.includes("paperclip-runner-port-holders") || (args.includes("paperclip-runner-session-inspect") && inspections <= 4);
        if (live && args.includes("paperclip-runner-signal")) return true;
        if (!args.includes("paperclip-runner-monitor")) return false;
        holdWrite = true;
        return true;
      };
      const other = await t.otherServer();
      await cp(t.agentFiles, theirAgentFiles(), { recursive: true });
      if (!late) t.provider.inspect = () => "stopped";
      if (late) {
        // No successful suspend and no process proof during the four idle
        // attempts. Only the peer's request can now see that the box stopped.
        await expect.poll(() => held && inspections >= 4, { timeout: 70_000 }).toBe(true);
        box().halt();
      } else if (live) {
        // The monitor and its stop signal get no answer. The process is
        // still there, and the sandbox's independent inspection can see it.
        signal("SIGSTOP");
        t.provider.answers = () => false;
        box().cut();
        await expect.poll(async () => (await t.db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents)
          .where(eq(heartbeatRunEvents.runId, first.id))).some(event => event.message?.includes("state=closed")),
        { timeout: 90_000 }).toBe(true);
      } else {
        box().halt();
        await expect.poll(() => held, { timeout: 90_000 }).toBe(true);
      }
      void t.say(WORDS, {}, other.wakeup).catch(() => undefined);
      const closed = async () => (await t.db.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, first.id)))[0]?.detail?.warmSessionClosed;
      // Hold past the first repeated rejection. The peer needs both proofs.
      await expect.poll(async () => Boolean(await closed()) || (late ? checkedSuccessor : inspections >= (live ? 3 : 4)),
        { timeout: 90_000 }).toBe(true);
      expect(await closed()).toBeFalsy();
      expect(await t.heard(WORDS)).toBe(0);
      const events = await t.db.select({ type: heartbeatRunEvents.eventType, payload: heartbeatRunEvents.payload })
        .from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, first.id));
      expect(events).toContainEqual(expect.objectContaining({ type: "native.warm_session_close_failed",
        payload: expect.objectContaining(late ? { failureKind: "runner_did_not_stop" } : { closeReason: "probe_transport_failed" }) }));
      if (live) {
        expect(box().runners()).toBe(1);
        box().halt();
        t.provider.answers = () => true;
      }
      t.provider.loseCommand = undefined;
      t.provider.inspect = undefined;
      open();
      // A peer's next request is rate limited to once a minute.
      if (late) await expect.poll(closed, { timeout: 85_000 }).toBeTruthy();
      await answered();
      await expect.poll(async () => (await t.runs()).map(run => run.status), { timeout: 60_000 }).toEqual(["succeeded", "succeeded"]);
      await wentOn(first);
    } finally {
      open();
      await signals.stop();
      await work.stop();
    }
  }, 600_000);

  // The other server's start fails twice, and the second one has the sandbox awake for a moment. If this server tries to bring its Runner
  // back just then, it finds the sandbox stopped again. These cases leave out a Runner that does come back and is stopped before its first
  // note is confirmed: no server goes on from that, with this change or without it.
  boxIt.each(["that server", "that server after the idle retries", "this server, and the agent's files have changed",
    "this server, after it has tried to bring its Runner back"])(
    "goes on when another server has stopped the sandbox under it, and the next run is on %s", async next => {
    const late = next.endsWith("idle retries"), tries = next.endsWith("Runner back");
    // The process monitor has its own 30 s probe budget. Give it time
    // to record the stopped box before the controller's idle close.
    const first = await unsavedTurn(late ? 60_000 : undefined);
    if (late) t.provider.inspect = () => t.running.size ? "active" : "stopped";
    let missed = 0;
    t.provider.onUnreachedCommand = args => { if (args.includes("paperclip-runner-session-inspect")) missed++; };
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, work, { directDatabaseUrl: fixture.current.temporary.connectionString });
    await signals.ready();
    let refused = 0;
    t.provider.around = async (args, run) => {
      if (!args.includes("paperclip-runner-launch")) return run();
      refused++;
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat request failed: the box is stopped" });
    };
    if (tries) {
      // Here it always tries: its look at the Runner waits until the second start has the sandbox awake, and the second stop waits for the try.
      let stops = 0;
      t.provider.before = async (method, id) => {
        if (method === "environmentExecute" && stops === 1) await expect.poll(() => t.running.has(id!), { timeout: 60_000 }).toBe(true);
      };
      t.provider.stop = async () => { if (++stops === 2) await expect.poll(() => refused, { timeout: 60_000 }).toBeGreaterThan(0); };
    }
    try {
      // The other server can't read the agent's files. Its start fails before a Runner, and it stops the sandbox.
      const other = await t.otherServer();
      void t.say("Check February.", {}, other.wakeup).catch(() => undefined);
      await expect.poll(async () => (await t.runs()).slice(1).map(run => run.status), { timeout: 120_000 }).toEqual(["failed", "failed"]);
      await stopsAreWrittenDown();
      await expect.poll(() => box().runners(), { timeout: 60_000 }).toBe(0);
      if (tries) expect(refused).toBeGreaterThan(0);
      Object.assign(t.provider, { around: undefined, before: undefined, stop: undefined });
      // The first idle close and all three quick retries find the box asleep.
      if (late) {
        await expect.poll(() => missed, { timeout: 150_000 }).toBeGreaterThanOrEqual(4);
        t.provider.inspect = undefined;
      }
      if (next.startsWith("that server")) {
        // Now it can, and somebody writes there again. This server still holds the conversation, and only it can let go.
        await cp(t.agentFiles, theirAgentFiles(), { recursive: true });
        const since = Date.now();
        void t.say(WORDS, {}, other.wakeup).catch(() => undefined);
        await expect.poll(async () => [await t.heard(WORDS), (await t.runs()).at(-1)!.status],
          { timeout: 45_000, interval: 250 }).toEqual([1, "succeeded"]);
        console.info("Other server answered and finished", { missed, ms: Date.now() - since });
      } else {
        // This server's connection to the Runner gives up by itself. The changed files make its next run close the old session before all else.
        await expect.poll(async () => (await t.db.select({ message: heartbeatRunEvents.message }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, first.id)))
          .some(event => event.message?.includes("state=closed")), { timeout: 120_000 }).toBe(true);
        // The sandbox was just woken for that run, and is slow to say what is left in it.
        t.provider.needs = command => command.includes("paperclip-runner-session-inspect") ? 6_000 : 0;
        await appendFile(join(t.agentFiles, ENTRY), "And twice in April.\n");
        await personWrites();
      }
      await wentOn(first);
      expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "failed", "failed", "succeeded"]);
      expect(t.boxes.size).toBe(1);
    } finally {
      await signals.stop();
      await work.stop();
    }
  }, 600_000);

  // The first close and the three quick ones after it can't save the conversation, for the sandbox can't be reached. Each could still be
  // tried again. The next one gets through, finds a Runner that never suspended, and fails for good: only then is its writer done.
  boxIt.each([
    ["the provider was out for a while", "that server", ""],
    ["another server stopped the sandbox as the close began", "that server", ""],
    ["another server stopped the sandbox as the close began", "this server", ""],
    // Nobody writes for a rejected call any more, so it holds nobody up. Its Runner can't be taken up once it is gone, as ever: with it
    // the conversation ends. While the Runner lives, the other server gets it with the conversation, but only when this one has given up.
    ["another server stopped the sandbox as the close began", "this server", ", after a rejected tool call"],
    ["the provider was out for a while", "that server", ", after a rejected tool call"],
    // The next run began a journal of its own: no answer is owed any more, and this server lets go as if there had been no such call.
    ["the provider was out for a while", "that server", ", after a rejected tool call and one more turn"],
    // The database works again before anybody writes. Nothing writes this server's journal after its close, so the last write stays failed.
    ["another server stopped the sandbox as the close began", "this server", ", and no write of its journal got through meanwhile"],
  ])("goes on after a close that failed for good only when it was tried again: %s, and the next run is on %s%s", async (why, next, call) => {
    const stopped = why.startsWith("another server"), rejected = call.includes("rejected"), settled = call.endsWith("one more turn"), owed = rejected && !settled;
    const unwritten = call.includes("no write");
    let breakWrites = false, broken = 0, firstFailed = false, triedAgain = 0;
    if (unwritten) proxy = await startMaintenancePostgresProxy(fixture.current.temporary.connectionString, false, query => {
      if (!breakWrites || !query.sql.includes('"checkpoint_owner"')) return;
      broken++;
      if (firstFailed) triedAgain++;
      return Promise.reject(new Error("the connection to the database broke"));
    });
    // The other server's start has to fall before this server's idle time is over, and a second turn has to begin before it.
    let first = await unsavedTurn(stopped || settled ? 30_000 : 8_000, rejected ? rejectedCall : undefined);
    if (settled) {
      await t.say("Check May.");
      const last = (await t.drain()).at(-1)!;
      expect(last).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
      first = last;
    }
    const earlier = (await t.runs()).length - 1;
    // A close reads the Runner's saved state in the sandbox: the first one many times, each later one once.
    t.provider.onUnreachedCommand = args => { if (firstFailed && args[1]?.startsWith("test -f '")) triedAgain++; };
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, work, { directDatabaseUrl: fixture.current.temporary.connectionString });
    await signals.ready();
    try {
      if (!stopped) {
        t.provider.outage = true;
        box().cut();
      }
      const before = await commands(), other = await t.otherServer();
      if (stopped) {
        // The other server can't read the agent's files, so its start falls, and it stops the sandbox. The Runner freezes, and is gone
        // once this server's close has begun.
        let stops = 0, inTime = false;
        t.provider.stop = async () => {
          if (++stops > 1) return;
          inTime = await commands() === before;
          signal("SIGSTOP");
          await expect.poll(commands, { timeout: 60_000, interval: 50 }).toBeGreaterThan(before);
          breakWrites = unwritten;
        };
        void t.say("Check February.", {}, other.wakeup).catch(() => undefined);
        await expect.poll(async () => (await t.runs()).slice(1).map(run => run.status), { timeout: 120_000 }).toEqual(["failed", "failed"]);
        expect(inTime, "the stop was asked for before the close began").toBe(true);
      }
      await expect.poll(async () => (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, first.id),
        eq(heartbeatRunEvents.eventType, "native.warm_session_close_failed")))).length, { timeout: 90_000 }).toBe(1);
      firstFailed = true;
      await expect.poll(() => triedAgain, { timeout: 60_000 }).toBeGreaterThanOrEqual(3);
      t.provider.outage = breakWrites = false;
      if (unwritten) expect(broken, "writes of the journal that failed").toBeGreaterThan(0);
      if (stopped) await stopsAreWrittenDown();
      if (next === "that server") {
        await cp(t.agentFiles, theirAgentFiles(), { recursive: true });
        void t.say(WORDS, {}, other.wakeup).catch(() => undefined);
        await answered(owed ? 150_000 : undefined);
        await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded");
      } else {
        await appendFile(join(t.agentFiles, ENTRY), "And twice in April.\n");
        await personWrites();
      }
      const lost = owed && stopped;
      if (!lost) await wentOn(first);
      expect((await t.runs()).slice(earlier).map(run => run.status)).toEqual(["succeeded", ...(stopped ? ["failed", "failed"] : []), ...(lost ? ["failed"] : []), "succeeded"]);
      expect(t.boxes.size).toBe(1);
      expect(box().runners(), "one Runner in the sandbox").toBeLessThanOrEqual(1);
    } finally {
      t.provider.outage = false;
      await signals.stop();
      await work.stop();
    }
  }, 600_000);
});
