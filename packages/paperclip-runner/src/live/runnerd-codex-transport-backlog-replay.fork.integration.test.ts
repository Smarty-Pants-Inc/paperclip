// A Runner that reattaches after a long absence sends every event it committed meanwhile. The transport takes them as fast as
// the driver reads and the transcript keeps them, so the notification queue's bound never ends the session.
import { describe, expect, it, vi } from "vitest";
import { makeDriver } from "../drivers/codex/codex-app-server-driver.test-support.js";
import { backlog, identity, output, range, readThrough, session, type Bundle } from "../../test/support/runner-backlog-session.js";

describe("a reattach with a committed backlog", () => {
  it.each([
    { name: "3,000 events", count: 3_000, bytes: 40 },
    { name: "1,200 events over 4 MiB", count: 1_200, bytes: 4_000 },
    { name: "20,000 events", count: 20_000, bytes: 40 },
  ])("delivers $name in order, once each, and the session goes on", async ({ count, bytes }) => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(count, bytes));
    const last = runner.lastSourceSeq;

    const failures: string[] = [];
    let attached: Bundle | null = null;
    while (attached === null && failures.length < 3) {
      const bundle = attach(applied(acked));
      try {
        await bundle.transport.request("thread/read", {});
        attached = bundle;
      } catch (error) {
        failures.push(String(error));
        await bundle.detachControllerForRestart();
        await restore();
      }
    }
    expect(failures).toEqual([]);
    const second = attached!;
    const notifications = second.transport.notifications()[Symbol.asyncIterator]();
    const seen = await readThrough(notifications, last);
    expect(seen).toEqual(range(acked, last));

    runner.emit(output(0));
    expect(await readThrough(notifications, last + 1)).toEqual([last + 1]);
  }, 120_000);

  it("delivers a short backlog in one pass, before the driver asks for anything", async () => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(1_000));
    const second = attach(applied(acked));
    await second.transport.request("thread/read", {});
    const notifications = second.transport.notifications()[Symbol.asyncIterator]();
    // Every read is answered from the queue: no task runs between two of them, so no later slice could have filled it.
    let passes = 0;
    const nextTask = setImmediate(() => { passes += 1; });
    const seen = await readThrough(notifications, runner.lastSourceSeq);
    clearImmediate(nextTask);
    expect(passes).toBe(0);
    expect(seen).toEqual(range(acked, runner.lastSourceSeq));
  }, 60_000);

  it("neither loses nor repeats an event when a second controller takes over during the replay", async () => {
    const count = 9_000;
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    // Items only: a streamed delta is in no checkpoint, so a controller that is lost takes the ones it acknowledged with it.
    runner.emit(...backlog(count).filter(event => event.eventType !== "item.delta"));
    const last = runner.lastSourceSeq;
    const second = attach(applied(acked));
    await second.transport.request("thread/read", {});
    const reached = acked + 1_500;
    const before = await readThrough(second.transport.notifications()[Symbol.asyncIterator](), reached);
    await second.detachControllerForRestart();
    await restore();
    // What the first replay did not reach is still the Runner's, or in the journal.
    const third = attach(applied(reached));
    await third.transport.request("thread/read", {});
    const after = await readThrough(third.transport.notifications()[Symbol.asyncIterator](), last);
    // The event the transcript last applied is delivered again, as at every exact reattach.
    expect([...before, ...after.slice(1)]).toEqual(range(acked, last));
    expect(after[0]).toBe(reached);
  }, 120_000);

  it("keeps the order when the Runner goes on producing during the replay", async () => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(5_000));
    const second = attach(applied(acked));
    await second.transport.request("thread/read", {});
    const notifications = second.transport.notifications()[Symbol.asyncIterator]();
    const seen = await readThrough(notifications, acked + 700);
    runner.emit(...backlog(2_500));
    seen.push(...await readThrough(notifications, acked + 4_900));
    runner.emit(...backlog(300));
    seen.push(...await readThrough(notifications, runner.lastSourceSeq));
    expect(seen).toEqual(range(acked, runner.lastSourceSeq));
  }, 60_000);

  it.each([1_500, 7_000])("delivers every event once when the connection breaks after %i of 9,000", async (sent) => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(9_000));
    runner.cutAfterSourceSeq = acked + sent;
    const second = attach(applied(acked));
    const reading = second.transport.request("thread/read", {});
    await vi.waitFor(() => expect(runner.cutAfterSourceSeq).toBeNull(), { timeout: 10_000 });
    void runner.reconnect();
    await reading;
    const seen = await readThrough(second.transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
    expect(seen).toEqual(range(acked, runner.lastSourceSeq));
  }, 60_000);

  it("delivers the backlog of a Runner that lost its connection under a controller that stayed", async () => {
    const { runner, first } = await session();
    const notifications = first.transport.notifications()[Symbol.asyncIterator]();
    const start = runner.lastSourceSeq;
    await readThrough(notifications, start);
    runner.disconnect();
    runner.emit(...backlog(9_000));
    void runner.reconnect();
    expect(await readThrough(notifications, runner.lastSourceSeq)).toEqual(range(start + 1, runner.lastSourceSeq));
  }, 60_000);

  it.each([3_000, 20_000])("waits for a driver that never reads %i events, and an interrupt and a stop still get through", async (count) => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(count));
    const last = runner.lastSourceSeq;
    const second = attach(applied(acked));
    await second.transport.request("thread/read", {});
    if (count > 4_096) {
      // The journal keeps what nobody has read, so the Runner is still holding the rest.
      await vi.waitFor(() => expect(runner.ackedSourceSeq).toBeGreaterThan(acked + 2_000));
      expect(runner.ackedSourceSeq).toBeLessThan(acked + 4_096);
    }
    const interruptedAt = performance.now();
    await second.transport.request("turn/interrupt", {});
    const interruptMs = performance.now() - interruptedAt;
    const closingAt = performance.now();
    await second.transport.close();
    const closeMs = performance.now() - closingAt;
    expect(runner.executed.filter(type => ["turn.interrupt", "runner.suspend"].includes(type))).toEqual(["turn.interrupt", "runner.suspend"]);
    expect(runner.alive).toBe(false);
    expect(runner.ackedSourceSeq).toBeGreaterThan(last);
    expect(interruptMs).toBeLessThan(10_000);
    expect(closeMs).toBeLessThan(10_000);
  }, 60_000);

  it("stops a replay nobody reads without a command before the stop", async () => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(20_000));
    const second = attach(applied(acked));
    await second.transport.request("thread/read", {});
    const closingAt = performance.now();
    await second.transport.close();
    expect(performance.now() - closingAt).toBeLessThan(10_000);
    expect(runner.executed.at(-1)).toBe("runner.suspend");
  }, 60_000);

  it.each([3_000, 20_000])("finds the turn that ended while no controller was attached, %i events back", async (count) => {
    const { root, runner, first, attach, applied, restore } = await session();
    const turnId = runner.activeTurnId!;
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(count));
    runner.completeTurn();
    const last = runner.lastSourceSeq;
    const second = attach({ ...applied(acked), resumeActiveTurnId: turnId });
    const driver = makeDriver([], { transportFactory: () => second.transport });
    const recovery = await driver.recoverSession({ runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, driverSessionId: runner.threadId,
      providerSessionId: runner.providerSessionId, activeTurnId: turnId, lastSourceSequence: 0, workingDirectory: root } as never);
    if (!recovery.recovered || recovery.session === undefined) throw new Error(recovery.reason);
    // The transcript's writer: the Runner may forget what it has taken.
    for await (const event of recovery.session.events()) if (event.eventType === "turn.completed") break;
    await vi.waitFor(() => expect(runner.ackedSourceSeq).toBe(last), { timeout: 10_000 });
    expect(second.evidence().diagnostics.filter(message => /bound exceeded|too many events|window advanced/.test(message))).toEqual([]);
  }, 60_000);

  it("reattaches to a relaunched Runner whose resumed session is reported behind its backlog", async () => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(9_000));
    runner.restoresProvider = true;
    const second = attach({ ...applied(acked), adoptExistingRunner: undefined, resumeProviderSession: undefined, runnerProcessLauncher: runner.launch });
    await second.transport.request("thread/read", {});
    const seen = await readThrough(second.transport.notifications()[Symbol.asyncIterator](), acked + 9_000);
    expect(seen).toEqual(range(acked, acked + 9_000));
  }, 60_000);

  it.each([
    { provider: "codex" }, { provider: "opencode" }, { provider: "pi_rpc" }, { provider: "acpx", acpxAgent: "claude" },
  ] as const)("serves %o", async (profile) => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(6_000));
    const second = attach({ ...applied(acked), ...profile });
    await second.transport.request("thread/read", {});
    const seen = await readThrough(second.transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
    expect(seen).toEqual(range(acked, runner.lastSourceSeq));
  }, 60_000);
});

describe("live events", () => {
  it.each(["a first session", "a session whose replay has ended"])("still end %s that a driver leaves unread past the queue's bound", async (kind) => {
    const { runner, first, attach, applied, restore } = await session();
    let transport = first.transport;
    if (kind !== "a first session") {
      await first.detachControllerForRestart();
      await restore();
      const acked = runner.ackedSourceSeq;
      runner.emit(...backlog(3_000));
      const second = attach(applied(acked));
      await second.transport.request("thread/read", {});
      transport = second.transport;
      await readThrough(transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
      // The delivery task that finds nothing left ends the replay.
      await new Promise<void>(resolveTask => setImmediate(() => setImmediate(resolveTask)));
    }
    runner.emit(...backlog(2_100));
    await vi.waitFor(() => expect(transport.request("turn/interrupt", {})).rejects.toThrow("PRP provider notification queue bound exceeded"), { timeout: 10_000 });
  }, 60_000);
});
