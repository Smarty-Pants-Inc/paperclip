// A controller takes over a Runner in the middle of a turn, and what fills the driver's queue are small streamed pieces: the text
// of messages and the output of commands. Nobody reads before the driver has its session. The real Runner, its provider scripted.
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { NativeProviderRecoveryDeadlineError } from "../contracts/native-session-backend.js";
import { decodeDurablePrpCheckpoint, type DurablePrpCheckpoint, type DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { makeDriver } from "../drivers/codex/codex-app-server-driver.test-support.js";
import type { PrpEvent } from "../protocol/replay-contract.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary } from "../../test/support/runnerd-transport.js";

const provider = resolve(import.meta.dirname, "../../test/fixtures/fake-streaming-codex-app-server.mjs");
const identity = {
  runnerInstanceId: "runner-streamed", environmentLeaseId: "lease-streamed", runId: "run-streamed",
  normalizedSessionId: "session-streamed", turnId: "turn-streamed", itemId: "item-streamed",
};
const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

type Plan = { workTurn?: 2; steady?: true; bytes: number; perItem: number; parts: Array<{ pieces: number; by: "message" | "helper" | "both" }> };
type Outbox = Array<{ eventType: string; byteSize: number; envelope: { payload: { payload: Record<string, unknown> } } }>;
type TransportOptions = Parameters<typeof createCapabilityRunnerdCodexTransport>[0];

/** The run a conversation goes on in, after a first run with one short turn. A new Runner is started for it, and attached to it. */
const nextRun = { runId: "run-streamed-2", turnId: "turn-streamed-2", itemId: "item-streamed-2" };

/** A Runner whose provider is in the middle of a turn, and no controller attached unless the first one `stays`. `open(part)` lets the provider write that part. */
async function working(plan: Plan, { stays = false } = {}) {
  const root = await mkdtemp(join(tmpdir(), "runnerd-streamed-")), gates = join(root, "gates");
  await mkdir(gates);
  const server = createServer();
  let authority: DurablePrpControlPlane | null = null, routeOwner: object | null = null, core!: DurablePrpControlPlane;
  let online = true;
  server.on("upgrade", (request, socket, head) => {
    if (authority && online) authority.handleUpgrade(request, socket, "/runner", head);
    else socket.destroy();
  });
  await new Promise<void>(resolveListen => server.listen(0, "127.0.0.1", resolveListen));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a listener");
  let checkpoint: DurablePrpCheckpoint | null = null, pid: number | null = null;
  const bundles: Array<ReturnType<typeof createCapabilityRunnerdCodexTransport>> = [];
  cleanups.push(async () => {
    // A test can have started a second Runner. Each writes to its directory until it is gone.
    const pids = new Set([pid, ...bundles.map(bundle => bundle.evidence().runnerPid)]);
    for (const bundle of bundles) await bundle.detachControllerForRestart().catch(() => undefined);
    for (const runner of pids) if (runner) {
      const signal = (name: NodeJS.Signals | 0) => { try { return process.kill(-runner, name); } catch { return false; } };
      signal("SIGKILL");
      await vi.waitFor(() => expect(signal(0)).toBe(false), { timeout: 10_000 });
    }
    server.closeAllConnections();
    await new Promise<void>(resolveClose => server.close(() => resolveClose()));
    await rm(root, { recursive: true, force: true });
  });
  const options = {
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: process.execPath, codexArgs: [provider, gates, JSON.stringify(plan)],
    stateDirectory: root, prpIdentity: identity,
    lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 }, runnerReconnectGraceMs: 60_000,
    controlPlaneRegistration: async (next: DurablePrpControlPlane) => {
      // A warm attachment registers the same control plane again, for the run it attaches.
      if (next !== core) next.setCheckpointPersistence(async saved => { checkpoint = saved; });
      const owner = routeOwner = {};
      authority = core = next;
      return { connectUrl: `ws://127.0.0.1:${address.port}/runner`, release: () => { if (routeOwner === owner) authority = null; } };
    },
  };
  /** What the next controller finds: the checkpoint the last one saved in the database, not its files. */
  const restore = async () => {
    await rm(join(root, "control-plane"), { recursive: true, force: true });
    decodeDurablePrpCheckpoint(checkpoint!.records).restoreSessionDirectory(root);
  };
  let first = createCapabilityRunnerdCodexTransport(options);
  bundles.push(first);
  const opened = (await first.transport.request("thread/start", { cwd: root, dynamicTools: [] })).thread as { id: string; sessionId: string };
  const startTurn = async () => (await first.transport.request("turn/start", { input: [{ type: "text", text: "Work for a while." }] })).turn as { id: string };
  let turn = await startTurn();
  if (plan.workTurn === 2) {
    await vi.waitFor(() => expect(core.store.state.committedEvents.map(event => event.eventType)).toContain("turn.completed"), { timeout: 10_000 });
    await first.transport.close();
    await restore();
    first = createCapabilityRunnerdCodexTransport({ ...options, prpIdentity: { ...identity, ...nextRun }, resumeDynamicTools: [],
      resumeProviderSession: { driverSessionId: opened.id, providerSessionId: opened.sessionId } });
    bundles.push(first);
    await first.transport.request("thread/read", {});
    turn = await startTurn();
  }
  pid = first.evidence().runnerPid;
  const startedAt = first.transport.processInfo!().startedAt;
  // The Runner reads a helper's work only while a controller is attached, and knows the helper from here on.
  await vi.waitFor(() => expect(core.store.state.committedEvents.map(event => event.eventType)).toContain("tool.execution.completed"), { timeout: 10_000 });
  if (!stays) await first.detachControllerForRestart();
  const runnerState = async () => JSON.parse(await readFile(join(root, "runner", "runner-state.json"), "utf8")) as { nextSourceSeq: number; ackedSourceSeq: number; outbox: Outbox };
  /** Until `check` holds, for as long as the Runner gets on: a debug Runner on a full machine needs long, and only one that stands still for 20 seconds has failed. */
  const whileItWorks = async (check: () => unknown) => {
    for (let at = "", since = Date.now(); ;) {
      try { return await check(); } catch (error) {
        const { nextSourceSeq, ackedSourceSeq } = await runnerState(), now = `${nextSourceSeq} ${ackedSourceSeq}`;
        if (now !== at) [at, since] = [now, Date.now()];
        else if (Date.now() - since > 20_000) throw error;
        await new Promise(resolveWait => { setTimeout(resolveWait, 100); });
      }
    }
  };
  return {
    first, turn, opened, runnerState, whileItWorks, core: () => core,
    /** The Runner's connection breaks, and the server takes no other until it is `backOnline`. */
    offline: () => { online = false; core.disconnectActiveRunner(); },
    backOnline: () => { online = true; },
    /** The last controller is gone; the Runner is not. */
    leave: () => bundles.at(-1)!.detachControllerForRestart(),
    open: (part: number) => writeFile(join(gates, `part-${part}`), ""),
    began: (part: number) => vi.waitFor(() => readFile(join(gates, `began-${part}`)), { timeout: 10_000 }),
    /** Until the event with this piece is in the journal, or the Runner has been left waiting with an event. */
    arrivedOrHeld: (piece: number) => vi.waitFor(() => expect(core.holdsEvents
      || JSON.stringify(core.store.state.committedEvents.slice(-3).map(event => event.envelope)).includes(`<${piece}>`)).toBe(true), { timeout: 60_000, interval: 50 }),
    takeOver: async ({ onSpawn, signal, ...extra }: Partial<TransportOptions> & { onSpawn?: () => Promise<void>; signal?: AbortSignal } = {}) => {
      await restore();
      const next = createCapabilityRunnerdCodexTransport({
        ...options, ...(plan.workTurn === 2 ? { prpIdentity: { ...identity, ...nextRun } } : {}), resumeDynamicTools: [], resumeActiveTurnId: turn.id,
        resumeProviderSession: { driverSessionId: opened.id, providerSessionId: opened.sessionId },
        runnerProcessLauncher: () => { throw new Error("duplicate runner spawn attempted"); },
        adoptExistingRunner: { pid: pid!, processGroupId: pid, startedAt, signal: () => true,
          isAlive: () => { try { process.kill(pid!, 0); return true; } catch { return false; } } },
        ...extra,
      });
      bundles.push(next);
      return makeDriver([], { transportFactory: () => next.transport, ...(onSpawn ? { onSpawn } : {}) }).recoverSession({
        runId: core.store.state.identity.runId, normalizedSessionId: identity.normalizedSessionId, driverSessionId: opened.id, providerSessionId: opened.sessionId,
        activeTurnId: turn.id, lastSourceSequence: 0, workingDirectory: root } as never, signal ? { signal } : undefined);
    },
  };
}

/** What the Runner keeps for the next controller, by kind. */
function kinds(outbox: Outbox): Record<string, number> {
  const counted: Record<string, number> = {};
  for (const event of outbox) counted[event.eventType] = (counted[event.eventType] ?? 0) + 1;
  return counted;
}
const bytes = (outbox: Outbox, streamed: boolean) => outbox.filter(event => (event.eventType === "item.delta") === streamed).reduce((sum, event) => sum + event.byteSize, 0);

const numbers = (text: unknown) => (String(text).match(/<\d+>/g) ?? []).map(number => Number(number.slice(1, -1)));
const upTo = (count: number) => Array.from({ length: count }, (_, index) => index);

async function readTurn(events: AsyncIterator<PrpEvent>): Promise<PrpEvent[]> {
  const turn: PrpEvent[] = [];
  while (turn.at(-1)?.eventType !== "turn.completed") {
    const next = await events.next();
    if (next.done) throw new Error("the session's events ended");
    turn.push(next.value);
  }
  return turn;
}
const payloadOf = (event: PrpEvent) => event.payload as Record<string, unknown>;
/** The pieces in the order the driver told them. */
const pieces = (events: PrpEvent[]) => events.flatMap(event => event.eventType === "item.delta" ? numbers(payloadOf(event).text)
  : event.eventType === "tool.execution.progressed" ? numbers(payloadOf(event).output) : []);
/** The first piece of every item that finished, and how many a finished message holds. The Runner cuts a command's whole output at 4,000 characters. */
const finished = (events: PrpEvent[]) => events.filter(event => event.eventType === "tool.execution.completed"
  || (event.eventType === "item.completed" && payloadOf(event).kind === "agentMessage"))
  .map(event => ({ message: event.eventType === "item.completed", held: numbers(payloadOf(event).output ?? payloadOf(event).text) })).filter(({ held }) => held.length > 0);

async function goesOn(recovery: Awaited<ReturnType<Awaited<ReturnType<typeof working>>["takeOver"]>>, opened: { id: string; sessionId: string },
  open: (part: number) => Promise<void>, count: number, perItem: number, { from = 0, turns = 2, again = false } = {}) {
  expect(recovery.reason ?? "recovered").toBe("recovered");
  await open(1);
  const session = recovery.session!, events = session.events()[Symbol.asyncIterator]();
  const turn = await readTurn(events);
  // A journal keeps no streamed piece, so after a takeover that gave up the pieces it had read are gone; every finished item is told all the same.
  const streamed = pieces(turn);
  expect(streamed).toEqual(upTo(count).slice(again ? count - streamed.length : from));
  expect(finished(turn).map(({ held }) => held[0])).toEqual(upTo(Math.ceil(count / perItem)).map(item => item * perItem).filter(first => first >= from));
  for (const { message, held } of finished(turn)) if (message) expect(held).toEqual(upTo(perItem).map(index => held[0]! + index));
  // The conversation goes on.
  expect(session.ids()).toMatchObject({ driverSessionId: opened.id, providerSessionId: opened.sessionId });
  await session.attachRun!({ runId: "run-streamed-next" });
  await session.startTurn({ message: { role: "user", text: "Go on." } });
  expect((await readTurn(session.events()[Symbol.asyncIterator]())).filter(event => event.eventType === "item.completed").map(event => payloadOf(event).text)).toContain(`This is turn ${turns} of the conversation.`);
}

describe("a takeover in the middle of a turn", () => {
  it.each([
    { size: "3,000 small pieces", tries: 3, plan: { bytes: 24, perItem: 300, parts: [{ pieces: 3_000, by: "message" }, { pieces: 600, by: "both" }] } },
    { size: "5 MB in 1,280 pieces", tries: 3, plan: { bytes: 4_096, perItem: 32, parts: [{ pieces: 1_280, by: "message" }, { pieces: 64, by: "both" }] } },
    // As a journal shows it that keeps no streamed piece: 1,500 events and 1.6 MB, under both of the queue's bounds.
    { size: "750 pieces between 1,500 other events", tries: 3, plan: { bytes: 480, perItem: 1, parts: [{ pieces: 750, by: "message" }, { pieces: 40, by: "both" }] } },
  ] satisfies Array<{ size: string; tries: number; plan: Plan }>)("goes on after the Runner has kept $size", async ({ plan, tries }) => {
    const { opened, runnerState, whileItWorks, open, takeOver, leave } = await working(plan);
    const count = plan.parts[0]!.pieces, items = count / plan.perItem;
    await open(0);
    await whileItWorks(async () => expect(kinds((await runnerState()).outbox)).toEqual({ "item.started": items, "item.delta": count, "item.completed": items }));
    const { outbox } = await runnerState();
    // Without the streamed pieces it would have fitted.
    if (plan.perItem === 1) expect(bytes(outbox, false)).toBeLessThan(2 * 1024 * 1024);
    let recovery = await takeOver(), tried = 1;
    // A debug Runner on a full machine can need more than a command's 30 seconds for so many pieces; the next try goes on from there, as a server's does.
    for (; tried < tries && recovery.reason?.includes("session.snapshot timed out"); tried += 1) {
      await leave();
      recovery = await takeOver({ applicationFrontier: async () => ({ sourceEventId: "", sourceSeq: 0, committed: [] }) });
    }
    await goesOn(recovery, opened, open, count + plan.parts[1]!.pieces, plan.perItem, { again: tried > 1 });
  }, 400_000);

  // Without a controller the Runner stops reading at the first thing its helper does. All the rest comes in one burst after the
  // sign-in, as live output, while the controller waits for its database and the driver has no session yet.
  describe.each([
    { size: "3,000 small pieces", plan: { bytes: 24, perItem: 300, parts: [{ pieces: 3_000, by: "helper" }, { pieces: 600, by: "both" }] } },
    { size: "5 MB in 1,280 pieces", plan: { bytes: 4_096, perItem: 32, parts: [{ pieces: 1_280, by: "helper" }, { pieces: 64, by: "both" }] } },
  ] satisfies Array<{ size: string; plan: Plan }>)("of whose helper $size come in", ({ plan }) => {
    const count = plan.parts[0]!.pieces;
    it.each(["looks up what the transcript has", "saves who owns the Runner"])("goes on when that is while it $0", async (waits) => {
      const { opened, runnerState, open, began, takeOver, arrivedOrHeld } = await working(plan);
      await open(0);
      await began(0);
      expect((await runnerState()).outbox).toEqual([]);
      const recovery = await takeOver(waits === "saves who owns the Runner" ? { onSpawn: () => arrivedOrHeld(count - 1).then(() => undefined) }
        : { recordedTurnItemIds: async (_turnId, itemIds) => { await arrivedOrHeld(count - 1); return itemIds; } });
      await goesOn(recovery, opened, open, count + plan.parts[1]!.pieces, plan.perItem);
    }, 150_000);
  });

  // A kept conversation goes on in a new run: the Runner is attached to that run, whose journal begins with it.
  it("gives the driver only what is new when the run is not the conversation's first one", async () => {
    const plan: Plan = { workTurn: 2, bytes: 24, perItem: 300, parts: [{ pieces: 2_400, by: "helper" }, { pieces: 600, by: "both" }] };
    const { opened, core, open, takeOver, leave } = await working(plan);
    expect(core().store.state.commands.map(command => [command.type, command.status])).toContainEqual(["run.attach", "completed"]);
    await open(0);
    // The second controller reads all of the first part, and the transcript keeps it.
    const second = await takeOver({ applicationFrontier: async () => ({ sourceEventId: "", sourceSeq: 0, committed: [] }) });
    expect(second.reason ?? "recovered").toBe("recovered");
    const events = second.session!.events()[Symbol.asyncIterator](), read: PrpEvent[] = [];
    while (read.at(-1)?.eventType !== "tool.execution.completed" || numbers(payloadOf(read.at(-1)!).output)[0] !== 2_100) {
      const next = await events.next();
      if (next.done) throw new Error("the session's events ended");
      read.push(next.value);
    }
    expect(pieces(read)).toEqual(upTo(2_400));
    await leave();
    const last = read.at(-1)!, { sourceEventId, sourceSeq, ordinal } = last.runnerDelivery!;
    const third = await takeOver({ applicationFrontier: async () => ({ sourceEventId, sourceSeq,
      committed: [{ eventType: last.eventType, ordinal, turnId: last.turnId!, itemId: last.itemId! }] }) });
    await goesOn(third, opened, open, 3_000, plan.perItem, { from: 2_400, turns: 3 });
  }, 150_000);

  describe("whose driver never gets its session", () => {
    const plan: Plan = { bytes: 24, perItem: 300, parts: [{ pieces: 3_000, by: "helper" }, { pieces: 600, by: "both" }] };
    const nothingRead = { applicationFrontier: async () => ({ sourceEventId: "", sourceSeq: 0, committed: [] }) };

    it("leaves the Runner and every event to the next controller when its time runs out", async () => {
      const { opened, core, open, began, takeOver, arrivedOrHeld } = await working(plan);
      await open(0);
      await began(0);
      const recovering = new AbortController();
      await expect(takeOver({ signal: recovering.signal, recordedTurnItemIds: async () => {
        await arrivedOrHeld(2_999);
        expect(core().holdsEvents).toBe(true);
        recovering.abort(new NativeProviderRecoveryDeadlineError(1));
        return new Promise(() => undefined);
      } })).rejects.toThrow("native session provider recovery timed out after 1ms");
      await goesOn(await takeOver(nothingRead), opened, open, 3_600, plan.perItem);
    }, 150_000);

    it("ends with the reason when its database fails, and the next controller finds every finished item", async () => {
      const { opened, runnerState, core, open, began, takeOver, arrivedOrHeld } = await working(plan);
      await open(0);
      await began(0);
      expect((await takeOver({ onSpawn: async () => {
        await arrivedOrHeld(2_999);
        expect(core().holdsEvents).toBe(true);
        throw new Error("the database is gone");
      } })).reason).toContain("the database is gone");
      // Nothing holds the Runner: it has handed over all it had, and suspended the conversation.
      expect(await runnerState()).toMatchObject({ lifecycle: "suspended", outbox: [] });
      const recovery = await takeOver({ ...nothingRead, adoptExistingRunner: undefined, runnerProcessLauncher: undefined });
      expect(recovery.reason ?? "recovered").toBe("recovered");
      expect(recovery.session!.ids()).toMatchObject({ driverSessionId: opened.id, providerSessionId: opened.sessionId });
      const seen: PrpEvent[] = [];
      for await (const event of recovery.session!.events()) {
        seen.push(event);
        if (event.eventType === "turn.failed") break;
      }
      const told = pieces(seen);
      expect(told.length).toBeGreaterThan(1_500);
      expect(told).toEqual(upTo(told.length));
      expect(finished(seen).map(({ held }) => held[0])).toEqual(upTo(Math.floor(told.length / plan.perItem)).map(item => item * plan.perItem));
    }, 60_000);
  });
});

// The driver may ask for the next turn before it has read the last one's end. The Runner's answer names the new turn, and lies
// behind all that the Runner still keeps of the old one.
describe("the next turn is asked for while the end of a live one is unread", () => {
  it.each([
    { reading: "while it starts", size: "1,800 small pieces", toldOfTheEnd: true, plan: { bytes: 18, perItem: 180, parts: [{ pieces: 1_800, by: "message" }] } },
    { reading: "once it has started", size: "1,800 small pieces", toldOfTheEnd: true, plan: { bytes: 18, perItem: 180, parts: [{ pieces: 1_800, by: "message" }] } },
    // So much is held that the Runner has not taken the end of the turn from its provider yet.
    { reading: "once it has started", size: "6 MB in 1,500 pieces", toldOfTheEnd: false, plan: { bytes: 4_096, perItem: 30, parts: [{ pieces: 1_500, by: "message" }] } },
  ] satisfies Array<{ reading: string; size: string; toldOfTheEnd: boolean; plan: Plan }>)("leaves $size under the turn they belong to when the driver reads them $reading", async ({ reading, plan, toldOfTheEnd }) => {
    const { first, turn, core, open, runnerState, whileItWorks } = await working(plan, { stays: true });
    const count = plan.parts[0]!.pieces, notifications = first.transport.notifications()[Symbol.asyncIterator]();
    await notifications.next();
    await open(0);
    await whileItWorks(() => expect(core().holdsEvents).toBe(true));
    if (toldOfTheEnd) await whileItWorks(async () => expect(kinds((await runnerState()).outbox)).toHaveProperty(["turn.completed"], 1));
    const starting = first.transport.request("turn/start", { input: [{ type: "text", text: "Go on." }] }).then(answer => (answer.turn as { id: string }).id);
    if (reading === "once it has started") await starting;
    const under = new Map<string, number[]>(), ended: string[] = [];
    while (ended.length < 2) {
      const { method, params } = (await notifications.next()).value;
      const { turnId, delta, turn: named } = params as { turnId: string; delta?: string; turn?: { id: string } };
      if (method === "item/agentMessage/delta") under.set(turnId, [...under.get(turnId) ?? [], ...numbers(delta)]);
      if (method === "turn/completed") ended.push(named!.id);
    }
    expect([...under].map(([turnId, told]) => [turnId, told.length])).toEqual([[turn.id, count]]);
    expect(under.get(turn.id)).toEqual(upTo(count));
    expect(ended).toEqual([turn.id, await starting]);
  }, 300_000);
});

// What the provider writes while the server takes nothing waits with the provider: a connected Runner takes no more than 128 events that
// are not acknowledged, and one that has lost its connection stops when its own outbox is full.
describe("the server takes nothing in the middle of a live turn", () => {
  const small: Plan = { steady: true, bytes: 24, perItem: 500, parts: [{ pieces: 7_000, by: "message" }, { pieces: 500, by: "message" }] };
  const large: Plan = { steady: true, bytes: 4_096, perItem: 50, parts: [{ pieces: 6_000, by: "message" }, { pieces: 50, by: "message" }] };
  const total = (plan: Plan) => plan.parts.reduce((sum, part) => sum + part.pieces, 0);

  /** Its reader stands still. Whatever comes in after that stays with the Runner and the provider. */
  async function readerStands(plan: Plan) {
    const run = await working(plan), recovery = await run.takeOver();
    expect(recovery.reason ?? "recovered").toBe("recovered");
    if (plan === large) run.offline();
    await run.open(0);
    if (plan === large) {
      await run.whileItWorks(async () => expect(await run.runnerState()).toMatchObject({ lifecycle: "backpressure" }));
      const { outbox } = await run.runnerState();
      expect(bytes(outbox, true) + bytes(outbox, false)).toBeGreaterThan(14 * 1024 * 1024);
      run.backOnline();
    }
    await run.whileItWorks(() => expect(run.core().holdsEvents).toBe(true));
    return { ...run, recovery };
  }

  it.each([
    { state: "its connection holds", plan: small }, { state: "its connection was broken and the Runner's outbox is full", plan: large },
  ])("goes on with every piece once when its reader reads again and $state", async ({ plan }) => {
    const { recovery, opened, open, runnerState } = await readerStands(plan);
    if (plan === small) expect((await runnerState()).outbox.length).toBeLessThan(256);
    await goesOn(recovery, opened, open, total(plan), plan.perItem);
  }, 400_000);
});
