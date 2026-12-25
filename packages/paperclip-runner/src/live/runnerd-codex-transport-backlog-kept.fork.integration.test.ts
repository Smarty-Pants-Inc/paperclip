// What a Runner has been told is saved must reach the driver, under the turn it belongs to: when the next run attaches, when
// the next turn starts, when the turn ended meanwhile, and when this controller is lost as well.
import { describe, expect, it, vi } from "vitest";
import type { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import type { PrpEvent } from "../protocol/replay-contract.js";
import { runnerDeliveryOf } from "../drivers/codex/app-server-transport.js";
import { semanticInputSha256 } from "../drivers/semantic-tool-receipt.js";
import { makeDriver } from "../drivers/codex/codex-app-server-driver.test-support.js";
import type { SyntheticEvent } from "../../test/support/synthetic-runner-peer.js";
import { backlog, identity, range, readThrough, session, type Bundle, type Notifications } from "../../test/support/runner-backlog-session.js";

type AttachOptions = NonNullable<Parameters<Awaited<ReturnType<typeof session>>["attach"]>[0]>;

/** Finished items: every one is in the journal's checkpoint and becomes one event of the run's transcript. */
const items = (count: number, bytes = 40): SyntheticEvent[] => Array.from({ length: count }, (_, index) => ({ eventType: "item.completed",
  payload: { itemId: `command-${index}`, kind: "commandExecution", status: "completed", text: "x".repeat(bytes) } }));
const deltas = (count: number, bytes = 40): SyntheticEvent[] => Array.from({ length: count }, (_, index) => ({ eventType: "item.delta",
  payload: { itemId: `message-${index}`, kind: "agentMessage", text: "x".repeat(bytes) } }));
const nextRun = { runId: "run-next", turnId: "turn-next", itemId: "item-next" };

/** Where a run of Runner events is not contiguous, as "after 5: 9 (3 missing)". */
const gaps = (seen: number[]) => seen.flatMap((sourceSeq, index) => index === 0 || sourceSeq === seen[index - 1]! + 1 ? []
  : [`after ${seen[index - 1]}: ${sourceSeq} (${sourceSeq - seen[index - 1]! - 1} missing)`]);

/** The Runner worked, and perhaps ended its turn, while no controller was attached; the next controller is about to look. */
async function absence(events: SyntheticEvent[], ended: boolean, extra: AttachOptions = {}) {
  const worked = await session();
  const { runner, first, attach, applied, restore } = worked;
  const turnId = runner.activeTurnId!;
  await first.detachControllerForRestart();
  await restore();
  const acked = runner.ackedSourceSeq;
  runner.emit(...events);
  if (ended) runner.completeTurn();
  const last = runner.lastSourceSeq;
  const second = attach({ ...applied(acked), resumeActiveTurnId: turnId, ...extra });
  return { ...worked, turnId, acked, last, second, notifications: second.transport.notifications()[Symbol.asyncIterator]() };
}

async function recover(second: Bundle, input: { root: string; turnId: string; runner: { threadId: string; providerSessionId: string } }) {
  const driver = makeDriver([], { transportFactory: () => second.transport });
  const recovery = await driver.recoverSession({ runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, driverSessionId: input.runner.threadId,
    providerSessionId: input.runner.providerSessionId, activeTurnId: input.turnId, lastSourceSequence: 0, workingDirectory: input.root } as never);
  if (!recovery.recovered || recovery.session === undefined) throw new Error(`not recovered: ${recovery.reason}`);
  return recovery.session;
}

const tasks = async (count: number) => { for (let index = 0; index < count; index += 1) await new Promise<void>(resolve => { setImmediate(resolve); }); };

/** Until the Runner has cut its connection and the controller has handled what came over it, and a few tasks more. */
async function connectionLost(runner: { cutAfterSourceSeq: number | null }, core: () => DurablePrpControlPlane): Promise<void> {
  await vi.waitFor(() => {
    expect(runner.cutAfterSourceSeq).toBeNull();
    expect(core().activeRunnerConnectionCount()).toBe(0);
  }, { timeout: 10_000 });
  await core().flushCheckpoint();
  await tasks(20);
}

/** Until the Runner's cursor has come to rest: at its last event, or where the controller leaves the rest with it. */
async function cursorAtRest(runner: { ackedSourceSeq: number; lastSourceSeq: number }): Promise<void> {
  let seen = -1, same = 0;
  await vi.waitFor(() => {
    same = runner.ackedSourceSeq === seen ? same + 1 : 0;
    seen = runner.ackedSourceSeq;
    expect(seen === runner.lastSourceSeq || same >= 10).toBe(true);
  }, { timeout: 20_000, interval: 50 });
}

/** The Runner events delivered until `last` is among them, each with the turn it was delivered under. */
async function readTurns(notifications: Notifications, last: number): Promise<Array<{ sourceSeq: number; turnId: unknown }>> {
  const seen: Array<{ sourceSeq: number; turnId: unknown }> = [];
  while (seen.at(-1)?.sourceSeq !== last) {
    const next = await notifications.next();
    if (next.done) throw new Error("notifications ended");
    const delivery = runnerDeliveryOf(next.value), params = next.value.params as { turnId?: unknown; turn?: { id?: unknown } };
    if (delivery) seen.push({ sourceSeq: delivery.sourceSeq, turnId: params.turn?.id ?? params.turnId });
  }
  return seen;
}

describe("the next run attaches before the driver has read the last one's backlog", () => {
  it.each([
    { unread: 1_500, read: 0 }, { unread: 1_500, read: 100 },
    { unread: 2_500, read: 0 }, { unread: 6_000, read: 0 }, { unread: 6_000, read: 749 }, { unread: 20_000, read: 0 },
  ])("delivers $unread events, $read of them read before it, then the new run's", async ({ unread, read }) => {
    const { runner, second, acked, last, notifications } = await absence(items(unread), true);
    await second.transport.request("thread/read", {});
    const seen = read > 0 ? await readThrough(notifications, acked + read - 1) : [];
    await second.transport.attachRun!(nextRun);
    expect(runner.leftRunsAt).toEqual([last]);
    runner.emit(...items(1));
    // The new run counts from 1 again, so its first event ends the read whether or not the old run's are all there.
    seen.push(...await readThrough(notifications, 1));
    expect(gaps(seen.slice(0, -1).concat(last + 1))).toEqual([]);
    expect(seen).toEqual([...range(acked, last), 1]);
  }, 40_000);

  it("delivers all of a live stream as well, of which the Runner had kept a part because it was unread", async () => {
    const { runner, core, second, last: away, notifications } = await absence(items(1), false);
    await second.transport.request("thread/read", {});
    await readThrough(notifications, away);
    runner.emit(...items(3_000));
    await vi.waitFor(() => expect(core().holdsEvents).toBe(true), { timeout: 10_000 });
    runner.completeTurn();
    const last = runner.lastSourceSeq;
    await second.transport.attachRun!(nextRun);
    expect(runner.leftRunsAt).toEqual([last]);
    runner.emit(...items(1));
    expect(await readThrough(notifications, 1)).toEqual([...range(away + 1, last), 1]);
  }, 40_000);

  it.each([1_500, 2_500])("delivers all %i when the Runner signs in for the new run only after run.attach has returned", async (unread) => {
    let returned!: () => void;
    const attached = new Promise<void>(resolve => { returned = resolve; });
    const { runner, second, acked, last, notifications } = await absence(items(unread), true, {
      measureOperation: async (label, work) => { const value = await work(); if (label === "runner.attach.command") returned(); return value; },
    });
    // The attachment goes on in the same task as the return, and the Runner's sign-in needs the socket: a later task.
    runner.beforeRotation = () => attached.then(() => new Promise<void>(resolve => { setImmediate(resolve); }));
    await second.transport.request("thread/read", {});
    await second.transport.attachRun!(nextRun);
    runner.emit(...items(1));
    expect(await readThrough(notifications, 1)).toEqual([...range(acked, last), 1]);
  }, 40_000);

  it("does not give up a Runner that is still handing its events over when the time for its answer is over", async () => {
    // The answer lies behind all of them, and they come for longer than the second it may take.
    const { runner, second, acked, notifications } = await absence(items(6_000), false, { runnerReconnectGraceMs: 1_000 });
    runner.pace = { events: 100, ms: 40 };
    await second.transport.request("thread/read", {});
    runner.completeTurn();
    const last = runner.lastSourceSeq;
    const asked = performance.now();
    await second.transport.attachRun!(nextRun);
    expect(performance.now() - asked).toBeGreaterThan(1_000);
    expect(runner.leftRunsAt).toEqual([last]);
    runner.pace = null;
    runner.emit(...items(1));
    expect(await readThrough(notifications, 1)).toEqual([...range(acked, last), 1]);
  }, 60_000);

  /** The Runner hands over so many events, ten at a time, and is asked for the next run. The controller's clock runs sixty times as fast. */
  async function askedWhileItHandsOver(events: number) {
    const worked = await absence(items(events), false, { runnerReconnectGraceMs: 60_000 });
    const { runner, second } = worked, last = runner.lastSourceSeq, now = Date.now.bind(Date), asked = now();
    runner.pace = { events: 10, ms: 40 };
    await second.transport.request("thread/read", {});
    const clock = vi.spyOn(Date, "now").mockImplementation(() => asked + (now() - asked) * 60);
    return { ...worked, last, asked, clockBack: () => clock.mockRestore() };
  }

  it("waits for a Runner that can tell only behind its events that the turn has ended, for longer than the 60 seconds it has for an answer", async () => {
    const { runner, second, last, asked, clockBack } = await askedWhileItHandsOver(500);
    runner.onAllAcknowledged = () => runner.completeTurn();
    try {
      await second.transport.attachRun!(nextRun);
      expect(Date.now() - asked).toBeGreaterThan(60_000);
      expect(runner.leftRunsAt).toEqual([last + 1]);
    } finally { clockBack(); }
  }, 40_000);

  it.each([
    { comes: "nothing more comes", events: 500, ends: "60 seconds after the last event" },
    { comes: "one event after the other comes for more than 5 minutes", events: 5_000, ends: "after the 5 minutes that a replay may take, and 60 seconds" },
  ])("gives up a Runner whose turn does not end and of which $comes: $ends", async ({ events, comes }) => {
    const { runner, core, second, last, asked, clockBack } = await askedWhileItHandsOver(events);
    try {
      await expect(second.transport.attachRun!(nextRun)).rejects.toThrow('native_runner_warm_attachment_not_quiescent: ["active_turn"]');
      const quiet = comes === "nothing more comes", ended = Date.now(), counted = quiet ? core().committedEventProgressAt()! : asked + 300_000;
      expect(ended - counted).toBeGreaterThanOrEqual(60_000);
      expect(ended - counted).toBeLessThan(150_000);
      if (quiet) {
        expect(counted - asked, "they came for longer than it has for its answer").toBeGreaterThan(60_000);
        expect(runner.ackedSourceSeq).toBe(last);
      } else expect(runner.ackedSourceSeq).toBeLessThan(last);
      expect(runner.leftRunsAt).toEqual([]);
    } finally { clockBack(); }
  }, 40_000);

  it.each([3_000, 6_000])("delivers all %i when the turn ended after the reattach and nobody has read any", async (unread) => {
    const { runner, second, acked, notifications } = await absence(items(unread), false);
    await second.transport.request("thread/read", {});
    await cursorAtRest(runner);
    runner.completeTurn();
    // The Runner reports what it finds while it attaches as the old run's last events, and answers run.attach once they are
    // acknowledged as well; the driver reads when the next run is attached.
    runner.onAttach = () => items(6);
    const last = runner.lastSourceSeq + 6;
    await second.transport.attachRun!(nextRun);
    expect(runner.leftRunsAt).toEqual([last]);
    runner.emit(...items(1));
    expect(await readThrough(notifications, 1)).toEqual([...range(acked, last), 1]);
  }, 40_000);
});

describe("the next run attaches while the Runner cannot tell yet that the last one's turn has ended", () => {
  it("takes the Runner's outbox first, and delivers all of it", async () => {
    const { runner, second, acked, notifications } = await absence(items(6_000), false);
    await second.transport.request("thread/read", {});
    await cursorAtRest(runner);
    const working = runner.lastSourceSeq;
    expect(runner.ackedSourceSeq).toBeLessThan(working);
    runner.onAllAcknowledged = () => runner.completeTurn();
    await second.transport.attachRun!(nextRun);
    expect(runner.leftRunsAt).toEqual([working + 1]);
    runner.emit(...items(1));
    expect(await readThrough(notifications, 1)).toEqual([...range(acked, working + 1), 1]);
  }, 40_000);
});

const finishCall = (input: Record<string, unknown>): SyntheticEvent => ({ eventType: "semantic_tool.input", priority: 0, payload: { semantic_tool: {
  schema: "paperclip.prp.semantic_tool.v1", schemaVersion: 1, phase: "input", callId: "finish-1", operationId: "paperclip_finish", input, idempotencyKey: null,
  content: { digest: `sha256:${semanticInputSha256(input)}`, redactionDisposition: "digest_only", references: [] },
  correlation: { runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId } } } });

describe("a finish call that is mapped again after a take-over", () => {
  it("keeps what is live behind it in the journal until it is mapped, when the next turn is asked for first", async () => {
    const { runner, first, attach, applied, restore, core } = await session();
    const turnId = runner.activeTurnId!;
    first.transport.setServerRequestHandler(async () => ({ success: true, contentItems: [{ type: "inputText", text: "{}" }] }));
    runner.emit(finishCall({ summary: "Done." }));
    const call = runner.lastSourceSeq;
    await vi.waitFor(() => expect(core().store.state.commands.at(-1)).toMatchObject({ type: "semantic_tool.result", status: "completed" }), { timeout: 5_000 });
    await first.detachControllerForRestart();
    await restore();
    const second = attach({ ...applied(call - 1), resumeActiveTurnId: turnId });
    second.transport.setServerRequestHandler(async () => ({ success: true, contentItems: [] }));
    await second.transport.request("thread/read", {});
    runner.emit(...items(6_000));
    runner.completeTurn();
    const last = runner.lastSourceSeq;
    await vi.waitFor(() => expect(core().holdsEvents).toBe(true), { timeout: 10_000 });
    const starting = second.transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] });
    await cursorAtRest(runner);
    const seen = await readTurns(second.transport.notifications()[Symbol.asyncIterator](), last + 1);
    const { turn } = await starting as { turn: { id: string } };
    expect(seen.map(event => event.sourceSeq)).toEqual(range(call - 1, last + 1).filter(sourceSeq => sourceSeq !== call));
    expect(seen.filter(event => event.turnId === turn.id).map(event => event.sourceSeq)).toEqual([last + 1]);
  }, 40_000);

  it("does not keep the events behind it from the driver when the next run attaches first", async () => {
    const { runner, first, attach, applied, restore, core } = await session();
    const turnId = runner.activeTurnId!;
    first.transport.setServerRequestHandler(async () => ({ success: true, contentItems: [{ type: "inputText", text: "{}" }] }));
    runner.emit(finishCall({ summary: "Done." }));
    const call = runner.lastSourceSeq;
    await vi.waitFor(() => expect(core().store.state.commands.at(-1)).toMatchObject({ type: "semantic_tool.result", status: "completed" }), { timeout: 5_000 });
    await first.detachControllerForRestart();
    await restore();
    runner.emit(...items(1_500));
    runner.completeTurn();
    const last = runner.lastSourceSeq;
    // The transcript ends before the call, so its outcome is mapped once more, and what follows waits until the driver is there.
    const second = attach({ ...applied(call - 1), resumeActiveTurnId: turnId });
    second.transport.setServerRequestHandler(async () => ({ success: true, contentItems: [] }));
    await second.transport.request("thread/read", {});
    await second.transport.attachRun!(nextRun);
    runner.emit(...items(5));
    const notifications = second.transport.notifications()[Symbol.asyncIterator]();
    const seen = await readThrough(notifications, 1);
    seen.push(...await readThrough(notifications, 5));
    expect(seen).toEqual([...range(call - 1, last).filter(sourceSeq => sourceSeq !== call), ...range(1, 5)]);
  }, 30_000);
});

describe("the next turn starts before the driver has read the last one's backlog", () => {
  it.each([
    { count: 1_000, told: "completed" }, { count: 1_500, told: "completed" },
    // More than the queue would hold of a live stream: the driver is to read the end before it asks for more.
    { count: 3_000, told: "inProgress" },
  ])("answers turn/start at once and leaves $count events under the turn they belong to", async ({ count, told }) => {
    const { runner, second, turnId, acked, last, notifications } = await absence(items(count), true, { turnStartTimeoutMs: 5_000 });
    expect(await second.transport.request("thread/read", {})).toMatchObject({ thread: { turns: [{ id: turnId, status: told }] } });
    runner.onTurnStart = () => items(3);
    const started = await second.transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] }) as { turn: { id: string } };
    expect(started.turn.id).not.toBe(turnId);
    const seen = await readTurns(notifications, last + 4);
    expect(seen.map(event => event.sourceSeq)).toEqual(range(acked, last + 4));
    expect(seen.filter(event => event.turnId !== turnId).map(event => event.sourceSeq)).toEqual(range(last + 1, last + 4));
  }, 40_000);

  it("leaves them under it as well when the driver begins to read while turn/start waits", async () => {
    const { runner, second, turnId, acked, last, notifications } = await absence(items(1_500), true);
    await second.transport.request("thread/read", {});
    const starting = second.transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] });
    await vi.waitFor(() => expect(runner.ackedSourceSeq).toBeGreaterThan(last), { timeout: 10_000 });
    const seen = await readTurns(notifications, last + 1);
    await starting;
    expect(seen.map(event => event.sourceSeq)).toEqual(range(acked, last + 1));
    expect(seen.filter(event => event.turnId !== turnId).map(event => event.sourceSeq)).toEqual([last + 1]);
  }, 40_000);

  it("leaves them under it as well when the connection is down as the next turn is asked for", async () => {
    const { runner, first, core } = await session();
    const turnId = runner.activeTurnId!, notifications = first.transport.notifications()[Symbol.asyncIterator]();
    const start = runner.lastSourceSeq;
    await readThrough(notifications, start);
    runner.disconnect();
    runner.emit(...items(3_000));
    runner.completeTurn();
    const last = runner.lastSourceSeq;
    runner.cutAfterSourceSeq = start + 1_200;
    void runner.reconnect();
    await connectionLost(runner, core);
    const starting = first.transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] });
    await tasks(20);
    void runner.reconnect();
    const seen = await readTurns(notifications, last + 1);
    await starting;
    expect(seen.map(event => event.sourceSeq)).toEqual(range(start + 1, last + 1));
    expect(seen.filter(event => event.turnId !== turnId).map(event => event.sourceSeq)).toEqual([last + 1]);
  }, 40_000);

  it("starts no turn while the Runner still keeps a part of the last one's backlog, and then under the right turns", async () => {
    const { runner, second, turnId, acked, last, notifications } = await absence(items(9_000), true, { turnStartTimeoutMs: 1_500 });
    // The end of the turn is behind more than the journal holds: the driver is told that the turn is still running.
    const read = await second.transport.request("thread/read", {}) as { thread: { turns: unknown[] } };
    expect(read.thread.turns).toEqual([{ id: turnId, status: "inProgress" }]);
    const start = () => second.transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] }) as Promise<{ turn: { id: string } }>;
    await expect(start()).rejects.toThrow("native_turn_start_backlog_unread");
    // Only the turn before: the Runner was not asked for another.
    expect(runner.executed.filter(type => type === "turn.start")).toHaveLength(1);
    expect(runner.ackedSourceSeq).toBeLessThan(last);
    const starting = start();
    const seen = await readTurns(notifications, last + 1);
    await starting;
    expect(seen.map(event => event.sourceSeq)).toEqual(range(acked, last + 1));
    expect(seen.filter(event => event.turnId !== turnId).map(event => event.sourceSeq)).toEqual([last + 1]);
  }, 40_000);

  it("waits for a slow reader for as long as it reads, however long that takes", async () => {
    const { runner, second, turnId, acked, last, notifications } = await absence(items(9_000), true, { turnStartTimeoutMs: 1_500 });
    await second.transport.request("thread/read", {});
    const asked = performance.now(), starting = second.transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] }) as Promise<{ turn: { id: string } }>;
    let refused: unknown = null, started = false;
    void starting.then(() => { started = true; }, error => { refused = error; });
    const seen: Array<{ sourceSeq: number; turnId: unknown }> = [];
    // Slower than the 1,500 ms allow in all, and never that long without a read.
    while (seen.at(-1)?.sourceSeq !== last && refused === null) {
      seen.push(...await readTurns(notifications, Math.min(last, (seen.at(-1)?.sourceSeq ?? acked) + 100)));
      if (!started) await new Promise(resolve => { setTimeout(resolve, 40); });
    }
    expect(refused).toBeNull();
    expect(performance.now() - asked).toBeGreaterThan(1_500);
    seen.push(...await readTurns(notifications, last + 1));
    const { turn } = await starting;
    expect(seen.map(event => event.sourceSeq)).toEqual(range(acked, last + 1));
    expect(seen.filter(event => event.turnId !== turnId)).toEqual([{ sourceSeq: last + 1, turnId: turn.id }]);
  }, 60_000);

  it("waits for a Runner that is still handing over what it kept, however long that takes", async () => {
    const { runner, second, turnId, last: before, notifications } = await absence(items(10), false, { turnStartTimeoutMs: 1_000 });
    await second.transport.request("thread/read", {});
    await readThrough(notifications, before);
    runner.disconnect();
    runner.emit(...items(3_000));
    runner.completeTurn();
    const last = runner.lastSourceSeq, signIns = runner.resumedAt.length;
    runner.pace = { events: 100, ms: 60 };
    void runner.reconnect();
    await vi.waitFor(() => expect(runner.resumedAt.length).toBeGreaterThan(signIns), { timeout: 10_000 });
    const asked = performance.now(), { turn } = await second.transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] }) as { turn: { id: string } };
    expect(performance.now() - asked).toBeGreaterThan(1_000);
    const seen = await readTurns(notifications, last + 1);
    expect(seen.map(event => event.sourceSeq)).toEqual(range(before + 1, last + 1));
    expect(seen.filter(event => event.turnId !== turnId)).toEqual([{ sourceSeq: last + 1, turnId: turn.id }]);
  }, 60_000);
});

describe("the next turn starts before the driver has read the live end of the last one", () => {
  describe.each(["while it starts", "once it has started"])("and reads it %s", reading => it.each([
    // With 16,383 the end of the turn is the last event that may lie unread.
    { count: 1_810, bytes: 22, ended: true }, { count: 16_383, bytes: 22, ended: true }, { count: 39, bytes: 40_000, ended: true }, { count: 6_000, bytes: 40, ended: true }, { count: 500, bytes: 22_000, ended: true },
    // The Runner tells of the end only after the start was asked for.
    { count: 1_810, bytes: 22, ended: false },
    // All of it is on its way when the start is asked for.
    { count: 1_000, bytes: 22, ended: true, arrives: false },
  ])("leaves every piece under its turn: %o", async ({ count, bytes, ended, arrives = true }) => {
    const { runner, first, core } = await session();
    const turnId = runner.activeTurnId!, notifications = first.transport.notifications()[Symbol.asyncIterator]();
    const before = runner.lastSourceSeq;
    await readThrough(notifications, before);
    runner.emit(...deltas(count, bytes));
    if (ended) runner.completeTurn();
    if (arrives) await vi.waitFor(() => expect(core().holdsEvents || runner.ackedSourceSeq === runner.lastSourceSeq).toBe(true), { timeout: 10_000 });
    runner.onTurnStart = () => deltas(3);
    const starting = first.transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] }) as Promise<{ turn: { id: string } }>;
    if (!ended) runner.completeTurn();
    const last = runner.lastSourceSeq;
    if (reading === "once it has started") await starting;
    const seen = await readTurns(notifications, last + 4);
    expect(seen.map(event => event.sourceSeq)).toEqual(range(before + 1, last + 4));
    expect([...new Set(seen.filter(event => event.sourceSeq <= last).map(event => event.turnId))]).toEqual([turnId]);
    const { turn } = await starting;
    expect([...new Set(seen.filter(event => event.sourceSeq > last).map(event => event.turnId))]).toEqual([turn.id]);
  }, 20_000));
});

describe("what is unread of a live turn when another one is there", () => {
  it("is mapped as well when it lies behind a backlog that the next start waits for", async () => {
    const { runner, second, turnId, acked, last, notifications } = await absence(items(9_000), true);
    await second.transport.request("thread/read", {});
    // Live, and behind all that the Runner brought: a turn that the provider began itself.
    runner.startOwnTurn("own-turn");
    runner.emit(...items(300));
    runner.completeTurn();
    const starting = second.transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] }) as Promise<{ turn: { id: string } }>;
    const seen = await readTurns(notifications, last + 303);
    const { turn } = await starting;
    expect(seen.map(event => event.sourceSeq)).toEqual(range(acked, last + 303));
    expect([...new Set(seen.map(event => event.turnId))]).toEqual([turnId, "own-turn", turn.id]);
  }, 40_000);

  const live = async (events: SyntheticEvent[], held = true) => {
    const worked = await session();
    const notifications = worked.first.transport.notifications()[Symbol.asyncIterator](), before = worked.runner.lastSourceSeq;
    await readThrough(notifications, before);
    worked.runner.emit(...events);
    if (held) await vi.waitFor(() => expect(worked.core().holdsEvents).toBe(true), { timeout: 10_000 });
    return { ...worked, notifications, before, turnId: worked.runner.activeTurnId! };
  };
  it("is mapped before it leaves the journal when far more of it than the journal holds has arrived", async () => {
    const { runner, core, first, notifications, before, turnId } = await live(items(9_000));
    runner.completeTurn();
    await vi.waitFor(() => expect(core().arrivedEvents(new Set(["turn.completed"]))).toHaveLength(1), { timeout: 10_000 });
    const last = runner.lastSourceSeq, starting = goOn(first);
    const seen = await readTurns(notifications, last + 1);
    expect(seen.map(event => event.sourceSeq)).toEqual(range(before + 1, last + 1));
    expect([...byTurn(seen)]).toEqual([[turnId, last - before], [(await starting).turn.id, 1]]);
  }, 40_000);

  const goOn = (first: Bundle) => first.transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] }) as Promise<{ turn: { id: string } }>;
  const byTurn = (seen: Array<{ turnId: unknown }>) => seen.reduce((turns, { turnId }) => turns.set(turnId, (turns.get(turnId) ?? 0) + 1), new Map<unknown, number>());

  it.each([{ count: 30_000, bytes: 22 }, { count: 900, bytes: 40_000 }])("starts no turn while more than may lie unread is left of it, and starts one when it is read: %o", async ({ count, bytes }) => {
    const { runner, first, core, notifications, before, turnId } = await live(deltas(count, bytes));
    runner.completeTurn();
    const last = runner.lastSourceSeq, starting = goOn(first);
    let answered = false;
    void starting.then(() => { answered = true; }, () => { answered = true; });
    await cursorAtRest(runner);
    // The rest stays with the Runner, which was not asked for another turn.
    expect(runner.ackedSourceSeq).toBeLessThan(last);
    expect(core().holdsEvents).toBe(true);
    expect([answered, runner.executed.filter(type => type === "turn.start").length]).toEqual([false, 1]);
    const seen = await readTurns(notifications, last + 1);
    const { turn } = await starting;
    expect(seen.map(event => event.sourceSeq)).toEqual(range(before + 1, last + 1));
    expect([...byTurn(seen)]).toEqual([[turnId, last - before], [turn.id, 1]]);
  }, 40_000);

  it("starts no turn whose own start would find no room in the journal behind it", async () => {
    const { runner, first, core } = await session();
    const turnId = runner.activeTurnId!, notifications = first.transport.notifications()[Symbol.asyncIterator]();
    runner.emit(...items(1_500));
    await readThrough(notifications, runner.lastSourceSeq);
    const before = runner.lastSourceSeq;
    // The connection breaks, so there is a backlog, and what comes in behind it waits with it. The end of the turn is the last that fits.
    runner.disconnect();
    runner.emit(...items(8));
    void runner.reconnect();
    await cursorAtRest(runner);
    runner.emit(...items(3_060));
    runner.completeTurn();
    const last = runner.lastSourceSeq;
    await vi.waitFor(() => expect(runner.ackedSourceSeq).toBe(last), { timeout: 10_000 });
    expect(core().holdsEvents).toBe(false);
    const starting = goOn(first);
    await tasks(1_000);
    expect(runner.executed.filter(type => type === "turn.start")).toHaveLength(1);
    const seen = await readTurns(notifications, last + 1);
    expect(seen.map(event => event.sourceSeq)).toEqual(range(before + 1, last + 1));
    expect([...byTurn(seen)]).toEqual([[turnId, last - before], [(await starting).turn.id, 1]]);
  }, 40_000);

  it.each([{ silently: false }, { silently: true }])("keeps its turn when the turn was stopped and the next one is asked for: %o", async ({ silently }) => {
    const { runner, first, core, notifications, before, turnId } = await live(items(3_000));
    runner.stopsSilently = silently;
    const { commandId } = core().queueCommand("turn.stop", {}, undefined, true);
    await vi.waitFor(() => expect(core().getCommand(commandId)?.status).toBe("completed"), { timeout: 20_000 });
    const last = runner.lastSourceSeq, asked = performance.now(), { turn } = await goOn(first);
    // An end that will not come is not waited for.
    expect(performance.now() - asked).toBeLessThan(4_500);
    const seen = await readTurns(notifications, last + 1);
    expect(seen.map(event => event.sourceSeq)).toEqual(range(before + 1, last + 1));
    expect([...byTurn(seen)]).toEqual([[turnId, last - before], [turn.id, 1]]);
  }, 40_000);

  it("does not end the session when a call of its last events waits for its place among them, and the next turn is asked for", async () => {
    const { runner, first, notifications, before, turnId } = await live(items(3_000));
    const called: unknown[] = [];
    first.transport.setServerRequestHandler(async request => { called.push(request.id); return { success: true, contentItems: [{ type: "inputText", text: "{}" }] }; });
    runner.emit(finishCall({ summary: "Done." }));
    const call = runner.lastSourceSeq, starting = goOn(first);
    await cursorAtRest(runner);
    // The Runner's part is done; the driver is given the call when it has read what comes before.
    expect([runner.ackedSourceSeq, called]).toEqual([call, []]);
    const seen = await readTurns(notifications, call - 1);
    await vi.waitFor(() => { void notifications.next(); expect(called).toEqual(["finish-1"]); }, { timeout: 20_000 });
    await vi.waitFor(() => expect(runner.executed).toContain("semantic_tool.result"), { timeout: 20_000 });
    runner.completeTurn();
    await starting;
    expect(seen.map(event => event.sourceSeq)).toEqual(range(before + 1, call - 1));
    expect([...byTurn(seen).keys()]).toEqual([turnId]);
  }, 40_000);

  it("keeps its turn when a turn that the provider began itself has come and gone behind it, and the next one is asked for", async () => {
    const { runner, first, notifications, before, turnId, saving } = await live(items(3_000));
    runner.completeTurn();
    const last = runner.lastSourceSeq;
    runner.startOwnTurn("own-turn");
    runner.emit(...items(40));
    runner.completeTurn();
    saving.tasks = 200;
    const { turn } = await goOn(first);
    const seen = await readTurns(notifications, last + 43);
    expect(seen.map(event => event.sourceSeq)).toEqual(range(before + 1, last + 43));
    expect([...byTurn(seen)]).toEqual([[turnId, last - before], ["own-turn", 42], [turn.id, 1]]);
  }, 40_000);

  it.each([
    { count: 3_000, held: true }, { count: 1_000, held: false },
  ])("keeps its turn when the driver asks for the thread while a turn is running that the provider began itself: %o", async ({ count, held }) => {
    const { runner, first, notifications, before, turnId, saving } = await live(items(count), held);
    // The answer comes before the database has saved what is ahead of it.
    saving.tasks = 200;
    runner.completeTurn();
    const last = runner.lastSourceSeq;
    runner.startOwnTurn("own-turn");
    runner.emit(...items(3));
    await first.transport.request("thread/read", {});
    const seen = await readTurns(notifications, last + 4);
    expect(seen.map(event => event.sourceSeq)).toEqual(range(before + 1, last + 4));
    expect([...byTurn(seen)]).toEqual([[turnId, last - before], ["own-turn", 4]]);
  }, 40_000);
});

describe("a live stream that nobody has ever asked for", () => {
  it("goes on: the Runner does not wait for a reader who may never come", async () => {
    const { runner } = await session();
    runner.emit(...deltas(9_000));
    await vi.waitFor(() => expect(runner.ackedSourceSeq).toBe(runner.lastSourceSeq), { timeout: 20_000 });
  }, 40_000);
});

describe("a turn that ended while no controller was attached", () => {
  it.each([
    { count: 1_500, bytes: 40 }, { count: 3_300, bytes: 4_000 }, { count: 9_000, bytes: 40 }, { count: 20_000, bytes: 40 },
  ])("ends in the driver's events after all $count of its deltas of $bytes bytes", async ({ count, bytes }) => {
    const { root, runner, second, turnId } = await absence(deltas(count, bytes), true);
    const driving = await recover(second, { root, turnId, runner });
    const seen: PrpEvent[] = [];
    for await (const event of driving.events()) {
      seen.push(event);
      if (event.eventType === "turn.completed") break;
    }
    const written = seen.filter(event => event.eventType === "item.delta");
    expect(written.length).toBe(count);
    expect(written.map(event => event.itemId)).toEqual(Array.from({ length: count }, (_, index) => `message-${index}`));
    expect(new Set(written.map(event => event.turnId))).toEqual(new Set([turnId]));
  }, 60_000);
});

describe("a further turn that the provider began itself while no controller was attached", () => {
  it.each([
    { count: 1_500, provider: "acpx", acpxAgent: "claude", providerStartedTurns: true },
    { count: 3_000, provider: "acpx", acpxAgent: "claude", providerStartedTurns: true },
    { count: 9_000, provider: "acpx", acpxAgent: "claude", providerStartedTurns: true },
    { count: 3_000, provider: "codex" }, { count: 9_000, provider: "codex" },
    // The connection breaks after so many: before the Runner has told which turn is running, and after.
    { count: 3_000, provider: "codex", brokenAfter: [1_200] }, { count: 3_000, provider: "codex", brokenAfter: [1_200, 2_000] },
  ] as Array<{ count: number; brokenAfter?: number[] } & AttachOptions>)("comes after the end of the one before it: %o", async ({ count, brokenAfter = [], ...profile }) => {
    const { runner, first, attach, applied, restore, core } = await session();
    const turnId = runner.activeTurnId!;
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...items(count));
    runner.completeTurn({ awaitingProviderTurn: true });
    const ended = runner.lastSourceSeq;
    runner.startOwnTurn("own-turn");
    runner.emit(...items(40));
    if (brokenAfter.length > 0) runner.cutAfterSourceSeq = acked + brokenAfter[0]!;
    const second = attach({ ...applied(acked), ...profile, resumeActiveTurnId: turnId });
    const read = async () => (await second.transport.request("thread/read", {}) as { thread: { turns: Array<{ id: string; status: string }> } }).thread.turns
      .map(turn => `${turn.id === turnId ? "first" : turn.id} ${turn.status}`);
    // Behind a long backlog the driver learns of the end, and of the turn after it, when it reads them.
    const told = read();
    for (const [index] of brokenAfter.entries()) {
      await connectionLost(runner, core);
      const next = brokenAfter[index + 1];
      if (next !== undefined) runner.cutAfterSourceSeq = acked + next;
      void runner.reconnect();
    }
    expect(await told).toEqual(count > 2_048 ? ["first inProgress"] : ["first completed", "own-turn inProgress"]);
    const notifications = second.transport.notifications()[Symbol.asyncIterator]();
    const seen = await readTurns(notifications, runner.lastSourceSeq);
    expect(await read()).toEqual(["first completed", "own-turn inProgress"]);
    expect([...new Set(seen.map(event => event.sourceSeq))]).toEqual(range(acked, runner.lastSourceSeq));
    expect([...new Set(seen.filter(event => event.sourceSeq <= ended).map(event => event.turnId))]).toEqual([turnId]);
    expect([...new Set(seen.filter(event => event.sourceSeq > ended).map(event => event.turnId))]).toEqual(["own-turn"]);
  }, 40_000);
});

describe("a turn that ended among the last events the journal has room for", () => {
  it.each([4_030, 4_085])("is told as running, not the one after it, %i events back", async (count) => {
    const { runner, first, attach, applied, restore, saving } = await session();
    const turnId = runner.activeTurnId!;
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...items(count));
    runner.completeTurn();
    runner.startOwnTurn("own-turn");
    runner.emit(...items(3_000));
    saving.tasks = 40;
    const second = attach({ ...applied(acked), resumeActiveTurnId: turnId });
    const { thread } = await second.transport.request("thread/read", {}) as { thread: { turns: unknown[] } };
    expect(thread.turns).toEqual([{ id: turnId, status: "inProgress" }]);
    const seen = await readTurns(second.transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
    expect([...new Set(seen.map(event => event.sourceSeq))]).toEqual(range(acked, runner.lastSourceSeq));
    expect(seen.filter(event => event.sourceSeq > acked + count + 1 && event.turnId !== "own-turn")).toEqual([]);
    expect(seen.filter(event => event.sourceSeq <= acked + count + 1 && event.turnId !== turnId)).toEqual([]);
  }, 40_000);
});

describe("a question that was answered while no controller was attached", () => {
  // The last ones fall among the events that the journal has just room for.
  it.each([1_000, 9_000, 4_030, 4_045, 4_060, 4_075, 4_085])("is not asked again when its answer is %i events behind it, unlike one that is still open", async (count) => {
    const asked = (requestId: string): SyntheticEvent => ({ eventType: "runtime_request.created", priority: 0, payload: { request: { requestId, type: "input",
      requestKind: "user_input", itemId: `${requestId}-item`, origin: { method: "item/tool/requestUserInput" }, input: { schema: "paperclip.question_set.v1",
        questions: [{ id: "color", header: "Color", question: "Which color?", prompt: "Which color?", type: "text",
          options: [{ id: "red", label: "Red", description: "r" }, { id: "blue", label: "Blue", description: "b" }], required: true }] } } } });
    const { second, runner, acked } = await absence([asked("answered"), asked("open"), ...items(count),
      { eventType: "runtime_request.resolved", payload: { requestId: "answered", requestKind: "user_input", requestType: "input" } }, ...items(3_000)], false);
    await second.transport.request("thread/read", {});
    if (count > 4_096) expect(runner.ackedSourceSeq).toBeLessThan(acked + count);
    expect(second.transport.takeRestoredRuntimeRequests!().map(request => request.id)).toEqual(["open"]);
  }, 40_000);
});

describe("a driver that does not read", () => {
  it("leaves the Runner what the journal has no room for, and nothing that the journal holds", async () => {
    const { runner, second, acked, last, notifications, core } = await absence(items(9_000), false);
    await second.transport.request("thread/read", {});
    await cursorAtRest(runner);
    // The journal holds 4,096 events, from the first of the session on.
    expect(core().store.state.committedEvents.at(-1)!.sourceSeq).toBe(4_096);
    expect(runner.ackedSourceSeq).toBe(4_096);
    expect(await readThrough(notifications, last)).toEqual(range(acked, last));
  }, 40_000);
});

describe("a second controller is lost during the replay", () => {
  it.each(["turn/steer", "turn/interrupt"])("leaves the next one every event, although a %s was answered early in it", async (method) => {
    const { runner, second, acked, notifications, attach, applied, restore } = await absence(items(9_000), false);
    await second.transport.request("thread/read", {});
    const reached = acked + 186;
    const before = await readThrough(notifications, reached);
    await second.transport.request(method, method === "turn/steer" ? { input: [{ type: "text", text: "One more thing." }] } : {});
    await cursorAtRest(runner);
    // It was answered; what nobody has read stays with the Runner.
    expect(runner.ackedSourceSeq).toBeLessThan(reached + 4_096);
    await second.detachControllerForRestart();
    await restore();
    // One more event ends the read whether or not those before it are all there.
    runner.emit(...items(1));
    const third = attach(applied(reached));
    await third.transport.request("thread/read", {});
    const after = await readThrough(third.transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
    // The event the transcript last applied is delivered again, as at every exact reattach.
    expect(gaps([...before, ...after.slice(1)])).toEqual([]);
    expect([...before, ...after.slice(1)]).toEqual(range(acked, runner.lastSourceSeq));
  }, 60_000);

  it.each([500, 2_838])("leaves the next one every event after the %ith, the last the transcript has kept", async (kept) => {
    const { root, runner, second, turnId, acked, attach, restore } = await absence(items(9_000), false);
    const driving = await recover(second, { root, turnId, runner });
    // The driver maps as fast as it can; the consumer that writes the transcript is slower and holds the event it took last.
    const consumer = driving.events()[Symbol.asyncIterator]();
    const transcript: PrpEvent[] = [];
    type Named = PrpEvent & { runnerDelivery?: { sourceEventId: string; sourceSeq: number; ordinal: number } };
    const named = () => transcript.findLast(event => (event as Named).runnerDelivery) as Named | undefined;
    while ((named()?.runnerDelivery?.sourceSeq ?? 0) < acked + kept) transcript.push((await consumer.next()).value as PrpEvent);
    const frontier = named()!.runnerDelivery!;
    await cursorAtRest(runner);
    await second.detachControllerForRestart();
    await restore();
    runner.emit(...items(1));
    const third = attach({ applicationFrontier: async () => ({ sourceEventId: frontier.sourceEventId, sourceSeq: frontier.sourceSeq, committed: [] }) });
    await third.transport.request("thread/read", {});
    const after = await readThrough(third.transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
    expect(gaps([frontier.sourceSeq, ...after.slice(1)])).toEqual([]);
    expect(after).toEqual(range(frontier.sourceSeq, runner.lastSourceSeq));
  }, 60_000);

  it.each([
    { count: 1_500, ahead: 0 }, { count: 9_000, ahead: 0 },
    // The transcript's writer has this many streamed events on their way to the database when the server is lost.
    { count: 9_000, ahead: 256 },
  ])("leaves the next one every item of $count events when the transcript's last event was a streamed one, $ahead before the driver's", async ({ count, ahead }) => {
    // A streamed event is in no checkpoint, so the journal that the next controller restores does not hold the transcript's last.
    const { runner, second, acked, notifications, attach, applied, restore } = await absence(backlog(count), false);
    await second.transport.request("thread/read", {});
    const streamed = acked + 1 + 7 + 8 * 100;
    const before = await readThrough(notifications, streamed);
    if (ahead > 0) await readThrough(notifications, streamed + ahead);
    await cursorAtRest(runner);
    await second.detachControllerForRestart();
    await restore();
    runner.emit(...items(1));
    const third = attach(applied(streamed));
    await third.transport.request("thread/read", {});
    const after = await readThrough(third.transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
    const seen = new Set([...before, ...after]);
    const isStreamed = (sourceSeq: number) => (sourceSeq - acked - 1) % 8 === 7;
    expect(range(acked, runner.lastSourceSeq).filter(sourceSeq => !seen.has(sourceSeq) && !isStreamed(sourceSeq))).toEqual([]);
    expect(after).toEqual([...after].sort((a, b) => a - b));
    expect(after[0]).toBe(streamed + 1);
  }, 60_000);

  it("leaves the next one all that is unread when what was read last left nothing in the transcript", async () => {
    const { runner, second, acked, notifications, attach, applied, restore } = await absence(items(12_000), false);
    await second.transport.request("thread/read", {});
    const named = acked + 100, reached = named + 5_000;
    const before = await readThrough(notifications, reached);
    await cursorAtRest(runner);
    await second.detachControllerForRestart();
    await restore();
    // The event that the transcript names last has left the journal; nothing that nobody has read has.
    const third = attach(applied(named));
    await third.transport.request("thread/read", {});
    const after = await readThrough(third.transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
    expect(after[0]).toBeLessThanOrEqual(reached + 1);
    expect(gaps(after)).toEqual([]);
    expect(before.at(-1)).toBe(reached);
  }, 60_000);
});

describe("a controller is lost while it goes on to the next run", () => {
  // It has then taken all of the old run's output in, for the Runner goes on only when that is acknowledged, and the journal holds 4,096 of it.
  // A few more than it holds: then only some of the oldest have left it.
  it.each([{ count: 6_300, before: "the transcript reached the 500th" }, { count: 2_500, before: "the transcript reached the 500th" }, { count: 6_300, before: "the transcript had any" },
    ...[4_090, 4_091, 4_092, 4_093, 4_094, 4_096].map(count => ({ count, before: "the transcript had any" }))])(
    "and the next one names what neither the transcript nor the journal has, when $before of $count events", async ({ count, before }) => {
    const { runner, second, acked, last, notifications, nextRun: registration, attach, applied, restore, core } = await absence(items(count), true);
    await second.transport.request("thread/read", {});
    const reached = acked + 500;
    await readThrough(notifications, reached);
    registration.registered = new Promise(() => undefined);
    void second.transport.attachRun!(nextRun).catch(() => undefined);
    await vi.waitFor(() => expect(core().store.state.ackedSourceSeq).toBe(last), { timeout: 20_000 });
    await second.detachControllerForRestart();
    await restore();
    registration.registered = null;
    const named: Array<{ from: number; through: number }> = [], none = before.endsWith("any");
    const third = attach({ ...(none ? { applicationFrontier: async () => ({ sourceEventId: "", sourceSeq: 0, committed: [] }) } : applied(reached)),
      onJournalGap: gap => { named.push(gap); } });
    await third.transport.request("thread/read", {});
    // The journal keeps the newest, and of what came before only a few that tell how the session stands.
    const held = new Set(core().store.state.committedEvents.map(event => event.sourceSeq));
    const lost = range(none ? 1 : reached + 1, last).filter(sourceSeq => !held.has(sourceSeq));
    expect(lost.length > 1_000).toBe(count === 6_300);
    if (count === 4_096) expect(lost.length).toBeGreaterThan(0);
    expect(named).toEqual(lost.length === 0 ? [] : [{ from: lost[0], through: lost.at(-1) }]);
    if (none) return;
    // What it names is what is missing, and no more.
    const after = await readThrough(third.transport.notifications()[Symbol.asyncIterator](), last);
    expect(range(reached + 1, last).filter(sourceSeq => !after.includes(sourceSeq))).toEqual(lost);
  }, 60_000);
});

// The next controller comes for the next run, and finds the Runner still in the old one: it leaves that run while it starts.
describe("a controller that leaves the old run while it starts", () => {
  it("holds the new run's events back again when nobody reads them", async () => {
    const { runner, first, attach, restore, core } = await session();
    runner.completeTurn();
    await vi.waitFor(() => expect(runner.ackedSourceSeq).toBe(runner.lastSourceSeq), { timeout: 20_000 });
    await first.detachControllerForRestart();
    await restore();
    const second = attach({ prpIdentity: { ...identity, ...nextRun }, resumeActiveTurnId: undefined, onStagedRunAttachment: async () => undefined });
    await second.transport.request("thread/read", {});
    expect(runner.leftRunsAt).toHaveLength(1);
    const notifications = second.transport.notifications()[Symbol.asyncIterator]();
    runner.emit(...items(1));
    await readThrough(notifications, runner.lastSourceSeq);
    runner.emit(...deltas(30_000, 22));
    await cursorAtRest(runner);
    expect(core().holdsEvents).toBe(true);
    expect(runner.ackedSourceSeq).toBeLessThan(runner.lastSourceSeq);
  }, 60_000);
});

// A conversation that goes on in a new run: that run's journal begins with a run.attach.
describe("a run that began with a run.attach is taken over", () => {
  const attachedRun = async (count: number, streamed = 0, after = 0) => {
    const worked = await session();
    const { commandId } = worked.core().queueCommand("run.attach", {}, undefined, true);
    await vi.waitFor(() => expect(worked.core().getCommand(commandId)?.status).toBe("completed"), { timeout: 20_000 });
    const live = worked.first.transport.notifications()[Symbol.asyncIterator]();
    for (let sent = 0; sent < count; sent += 200) {
      worked.runner.emit(...items(200));
      await readThrough(live, worked.runner.lastSourceSeq);
    }
    if (streamed > 0) {
      worked.runner.emit({ eventType: "item.completed", payload: { itemId: "whole", kind: "agentMessage", status: "completed", text: "The whole message." } });
      worked.runner.emit(...deltas(streamed), ...items(after));
      await readThrough(live, worked.runner.lastSourceSeq);
    }
    await vi.waitFor(() => expect(worked.runner.ackedSourceSeq).toBe(worked.runner.lastSourceSeq), { timeout: 20_000 });
    await worked.first.detachControllerForRestart();
    await worked.restore();
    return worked;
  };

  it.each([
    { read: 1_800, unread: 1 }, { read: 3_000, unread: 1 }, { read: 6_000, unread: 1 }, { read: 3_000, unread: 2_500 },
  ])("after $read events that were read, and gives the driver only the $unread that were not", async ({ read, unread }) => {
    const { runner, attach, applied } = await attachedRun(read);
    const last = runner.lastSourceSeq;
    const { transport } = attach(applied(last));
    // The conversation is known without the events that told of it.
    expect(await transport.request("thread/read", {})).toMatchObject({ thread: { id: runner.threadId, sessionId: runner.providerSessionId } });
    runner.emit(...items(unread));
    // The last event the transcript names comes again, as for every other run.
    expect(await readThrough(transport.notifications()[Symbol.asyncIterator](), last + unread)).toEqual(range(last, last + unread));
  }, 40_000);

  it("after its transcript when that is ahead of the journal, whose checkpoint keeps no streamed event", async () => {
    const { runner, attach, applied } = await attachedRun(200, 1_000);
    const last = runner.lastSourceSeq;
    const { transport } = attach(applied(last));
    await transport.request("thread/read", {});
    runner.emit(...items(5));
    expect(await readThrough(transport.notifications()[Symbol.asyncIterator](), last + 5)).toEqual(range(last + 1, last + 5));
  }, 40_000);

  it("and is given a finished message again that its transcript lacks", async () => {
    const { runner, attach, applied } = await attachedRun(200, 1_000);
    const last = runner.lastSourceSeq, asked: string[] = [];
    const { transport } = attach({ ...applied(last), recordedTurnItemIds: async (_turnId, itemIds) => { asked.push(...itemIds); return []; } });
    await transport.request("thread/read", {});
    const { value } = await transport.notifications()[Symbol.asyncIterator]().next();
    expect(asked).toEqual(["whole"]);
    expect(value).toMatchObject({ method: "item/completed", params: { item: { id: "whole", text: "The whole message." } } });
  }, 40_000);

  it("and is given a finished message again that its transcript lacks before the last event it names", async () => {
    const { runner, attach, applied } = await attachedRun(200, 1, 3);
    const last = runner.lastSourceSeq;
    const { transport } = attach({ ...applied(last), recordedTurnItemIds: async () => [] });
    await transport.request("thread/read", {});
    runner.emit(...items(1));
    const notifications = transport.notifications()[Symbol.asyncIterator]();
    expect((await notifications.next()).value).toMatchObject({ method: "item/completed", params: { item: { id: "whole", text: "The whole message." } } });
    expect(await readThrough(notifications, last + 1)).toEqual([last, last + 1]);
  }, 40_000);

  it("with a Runner that was started again, when only the journal names the conversation", async () => {
    const { runner, attach, applied } = await attachedRun(200);
    const last = runner.lastSourceSeq;
    const { transport } = attach({ ...applied(last), adoptExistingRunner: undefined, resumeProviderSession: undefined, runnerProcessLauncher: runner.launch });
    expect(await transport.request("thread/read", {})).toMatchObject({ thread: { id: runner.threadId, sessionId: runner.providerSessionId } });
    runner.emit(...items(5));
    expect(await readThrough(transport.notifications()[Symbol.asyncIterator](), last + 5)).toEqual(range(last, last + 5));
  }, 40_000);

  it("as a whole when nobody knows how far its transcript is", async () => {
    const { runner, attach } = await attachedRun(3_000);
    const last = runner.lastSourceSeq;
    const { transport } = attach({ applicationFrontier: async () => null });
    await transport.request("thread/read", {});
    runner.emit(...items(1));
    expect((await readThrough(transport.notifications()[Symbol.asyncIterator](), last + 1)).slice(-3_001)).toEqual(range(last - 2_999, last + 1));
  }, 40_000);
});

// A server writes the end of the turn into the run's transcript, and is stopped before it has saved what follows from it. The checkpoint of the
// next one still names the turn as running, and whoever reads its events waits for that end.
describe("a turn whose end the transcript has, and the checkpoint has not", () => {
  it.each([
    { began: "with its own start", attached: false }, { began: "with a run.attach", attached: true },
  ])("ends for the next consumer too, once, in a run that began $began", async ({ attached }) => {
    const { root, runner, core, first, attach, applied, restore } = await session();
    if (attached) {
      const { commandId } = core().queueCommand("run.attach", {}, undefined, true);
      await vi.waitFor(() => expect(core().getCommand(commandId)?.status).toBe("completed"), { timeout: 20_000 });
    }
    const turnId = runner.activeTurnId!;
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...items(3));
    runner.completeTurn();
    const last = runner.lastSourceSeq;
    const through = async (bundle: Bundle) => {
      const seen: PrpEvent[] = [];
      for await (const event of (await recover(bundle, { root, turnId, runner })).events()) {
        seen.push(event);
        if (event.eventType === "turn.completed") break;
      }
      return seen;
    };
    // This server hears all of it and writes it down. Nothing of that gets into the save which the next one begins with.
    const second = attach(applied(acked));
    const written = await through(second);
    const ends = written.filter(event => event.runnerDelivery?.sourceSeq === last);
    expect(ends.map(event => event.eventType)).toEqual(expect.arrayContaining(["turn.completed"]));
    await vi.waitFor(() => expect(runner.ackedSourceSeq).toBe(last), { timeout: 20_000 });
    await second.detachControllerForRestart();
    await restore();
    const heard = await through(attach({ applicationFrontier: async () => ({ sourceEventId: `synthetic:${last}`, sourceSeq: last,
      committed: ends.map(event => ({ eventType: event.eventType, ordinal: event.runnerDelivery!.ordinal, turnId: event.turnId, itemId: event.itemId })) }) }));
    expect(heard.filter(event => /^(turn|run)\./.test(event.eventType)).map(event => [event.eventType, event.turnId ?? null, event.payload.status ?? event.payload.runTerminalState]))
      .toEqual(ends.filter(event => /^(turn|run)\./.test(event.eventType)).map(event => [event.eventType, event.turnId ?? null, event.payload.status ?? event.payload.runTerminalState]));
    expect(heard.filter(event => event.runnerDelivery !== undefined).map(event => event.eventType), "nothing else of the Runner is told again").toEqual(["turn.completed"]);
  }, 60_000);
});
