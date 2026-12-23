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

describe("a finish call that is mapped again after a take-over", () => {
  it("does not keep the events behind it from the driver when the next run attaches first", async () => {
    const { runner, first, attach, applied, restore, core } = await session();
    const turnId = runner.activeTurnId!, input = { summary: "Done." };
    first.transport.setServerRequestHandler(async () => ({ success: true, contentItems: [{ type: "inputText", text: "{}" }] }));
    runner.emit({ eventType: "semantic_tool.input", priority: 0, payload: { semantic_tool: { schema: "paperclip.prp.semantic_tool.v1", schemaVersion: 1, phase: "input",
      callId: "finish-1", operationId: "paperclip_finish", input, idempotencyKey: null,
      content: { digest: `sha256:${semanticInputSha256(input)}`, redactionDisposition: "digest_only", references: [] },
      correlation: { runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId } } } });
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

// A conversation that goes on in a new run: that run's journal begins with a run.attach.
describe("a run that began with a run.attach is taken over", () => {
  const attachedRun = async (count: number, streamed = 0, after = 0) => {
    const worked = await session();
    const { commandId } = worked.core().queueCommand("run.attach", {}, undefined, true);
    await vi.waitFor(() => expect(worked.core().getCommand(commandId)?.status).toBe("completed"));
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
    await vi.waitFor(() => expect(worked.runner.ackedSourceSeq).toBe(worked.runner.lastSourceSeq));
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
