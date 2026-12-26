// A Runner that reattaches after a long absence sends every event it committed meanwhile. The transport takes them as fast as
// the driver reads and the transcript keeps them, so the notification queue's bound never ends the session.
import type { SyntheticEvent } from "../../test/support/synthetic-runner-peer.js";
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
      await vi.waitFor(() => expect(runner.ackedSourceSeq).toBeGreaterThan(acked + 2_000), { timeout: 10_000 });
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
  it.each(["a first session", "a session whose replay has ended"])("wait with the Runner of %s when a driver leaves more of them unread than its queue holds", async (kind) => {
    const { runner, first, attach, applied, restore, core } = await session();
    let transport = first.transport, read = runner.lastSourceSeq;
    if (kind === "a first session") await readThrough(transport.notifications()[Symbol.asyncIterator](), read);
    else {
      await first.detachControllerForRestart();
      await restore();
      const acked = runner.ackedSourceSeq;
      runner.emit(...backlog(3_000));
      const second = attach(applied(acked));
      await second.transport.request("thread/read", {});
      transport = second.transport;
      read = runner.lastSourceSeq;
      await readThrough(transport.notifications()[Symbol.asyncIterator](), read);
      // The delivery task that finds nothing left ends the replay.
      await new Promise<void>(resolveTask => setImmediate(() => setImmediate(resolveTask)));
    }
    runner.emit(...backlog(2_100));
    await vi.waitFor(() => expect(core().holdsEvents).toBe(true), { timeout: 10_000 });
    // The Runner keeps the rest, and a command is answered all the same.
    expect(runner.ackedSourceSeq).toBeLessThan(runner.lastSourceSeq);
    await transport.request("turn/steer", { input: [{ type: "text", text: "Go on." }] });
    const last = runner.lastSourceSeq;
    expect((await readThrough(transport.notifications()[Symbol.asyncIterator](), last)).filter(sourceSeq => sourceSeq > read)).toEqual(range(read + 1, last));
  }, 60_000);

  // The driver's copy of an event is larger than the Runner's: some carry their text three times.
  it.each(["item.completed", "item.delta", "tool.execution.completed"].flatMap(eventType => [40, 4_200].map(bytes => ({ eventType, bytes }))))(
    "wait with the Runner while a controller that takes over looks something up: 3,000 $eventType of $bytes bytes", async ({ eventType, bytes }) => {
      const { runner, first, attach, restore, core } = await session();
      const text = "x\"\n".repeat(bytes / 3);
      const live = (index: number): SyntheticEvent => ({ eventType, payload: eventType === "tool.execution.completed"
        ? { schema: "paperclip.tool.execution.v1", executionId: `tool-${index}`, transport: "process", operation: "execute", name: "check", target: null, namespace: null,
          readOnly: null, status: "completed", durationMs: null, exitCode: 0, progress: null, output: text, outputBytes: text.length, outputTruncated: false, outputDigest: `sha256:${"a".repeat(64)}` }
        : { provider: "codex", itemId: `message-${index}`, kind: "agentMessage", status: "completed", channel: "progress", text } });
      runner.emit({ eventType: "item.completed", payload: { itemId: "first", kind: "agentMessage", status: "completed", text: "Starting." } });
      await vi.waitFor(() => expect(runner.ackedSourceSeq).toBe(runner.lastSourceSeq), { timeout: 10_000 });
      await first.detachControllerForRestart();
      await restore();
      const acked = runner.ackedSourceSeq;
      const { transport } = attach({ recordedTurnItemIds: async (_turnId, itemIds) => {
        runner.emit(...Array.from({ length: 3_000 }, (_, index) => live(index)));
        await vi.waitFor(() => expect(core().holdsEvents).toBe(true), { timeout: 20_000 });
        return itemIds;
      } });
      await transport.request("thread/read", {});
      expect(await readThrough(transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq)).toEqual(range(acked + 1, runner.lastSourceSeq));
    }, 60_000);

  // A streamed event is in no checkpoint. The server that is lost right after it has stored some, and before the Runner had heard of
  // it, leaves a transcript ahead of both; the Runner sends them again.
  it.each([
    { run: "a first run", attached: false, sameRunner: true }, { run: "a run that began with a run.attach", attached: true, sameRunner: true },
    { run: "a run whose transcript names another Runner's events", attached: false, sameRunner: false },
  ])("passes over the streamed events that only the transcript holds, and over no other: $run", async ({ attached, sameRunner }) => {
    const { runner, first, attach, restore, core } = await session();
    if (attached) {
      const { commandId } = core().queueCommand("run.attach", {}, undefined, true);
      await vi.waitFor(() => { expect(core().getCommand(commandId)?.status).toBe("completed"); }, { timeout: 10_000 });
    }
    await vi.waitFor(() => { expect(runner.ackedSourceSeq).toBe(runner.lastSourceSeq); }, { timeout: 10_000 });
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq, stored = acked + 33;
    runner.emit(...Array.from({ length: 80 }, (_, index): SyntheticEvent => index % 20 === 19
      ? { eventType: "usage.reported", payload: { usage: { inputTokens: index, outputTokens: index, totalTokens: 2 * index } } }
      : { eventType: "item.delta", payload: { itemId: "answer", kind: "agentMessage", text: `<${index}>` } }), output(0));
    const named = (sourceSeq: number) => `${sameRunner ? "synthetic" : "another"}:${sourceSeq}`;
    const second = attach({
      applicationFrontier: async () => ({ sourceSeq: stored, sourceEventId: named(stored), committed: [] }),
      appliedRunnerEvents: async (after: number) => range(after + 1, stored).map(named),
    });
    await second.transport.request("thread/read", {});
    const seen = await readThrough(second.transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
    // The last one it stored comes again: its canonical events may be there in part, and the driver tells which.
    expect(seen).toEqual(range(sameRunner ? stored : acked + 1, runner.lastSourceSeq));
  }, 60_000);
});
