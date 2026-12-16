// Fork-only cases for the controller's committed-event window index (kept apart from the upstream-mirrored tests).
// - The id filter answers "can this event id be in the window?" without a walk. It may hold too many ids, never
//   too few, so a replayed id and a reused id get exactly today's outcome; the cases below drive the real #event
//   path over the real wire and compare with what the linear scan decided.
// - Writers that replace or edit the window without a delta (direct assignment, in-place edits, clones) leave the
//   index stale, and the next read rebuilds it.
// - Per-event work no longer walks the window: the reads of retained events per committed event are the same at a
//   window of 100 and of 4,000.
import { createCipheriv, createDecipheriv, createHash, createHmac } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";

import { afterEach, expect, it } from "vitest";

import { DurablePrpControlPlane, durableRecoveryInternals, firstCommittedEventAfter, forkWindowIndexInternals } from "./durable-prp-control-plane.js";
import type { DurableRecoveryCommittedEvent, DurableRecoveryIdentity } from "./prp-transport-types.js";

const identity: DurableRecoveryIdentity = {
  runnerInstanceId: "runner-fork-window-index",
  environmentLeaseId: "environment-fork-window-index",
  runId: "00000000-0000-4000-8000-000000000561",
  normalizedSessionId: "session-fork-window-index",
  turnId: "turn-fork-window-index",
  itemId: "item-fork-window-index",
};
const expectedRunnerVersion = "0.3.0";
const expectedRunnerDigest = `sha256:${"a".repeat(64)}`;

type Frame = Record<string, unknown>;

function framed(domain: string, parts: readonly Buffer[]): Buffer {
  const values: Buffer[] = [Buffer.from(domain), Buffer.from([0])];
  for (const part of parts) {
    const length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(part.length));
    values.push(length, part);
  }
  return Buffer.concat(values);
}
const digest = (domain: string, parts: readonly Buffer[]) => createHash("sha256").update(framed(domain, parts)).digest();
const hmac = (key: Buffer, domain: string, parts: readonly Buffer[]) =>
  createHmac("sha256", key).update(framed(domain, parts)).digest();

function nonce(prefix: "P3C1" | "P3S1", counter: number): Buffer {
  const value = Buffer.alloc(12);
  value.write(prefix, 0, "ascii");
  value.writeBigUInt64BE(BigInt(counter), 4);
  return value;
}

interface Runner {
  send(value: Frame): void;
  /** The next decrypted frame, or null once the controller closed the connection. */
  next(timeoutMs?: number): Promise<Frame | null>;
  close(): void;
}

// Synthetic runner process boundary; authentication and the encrypted wire are real.
// Kept local to this file rather than exported from the controller.
async function connectRunner(core: DurablePrpControlPlane, token: string, acknowledgedSourceSeq = 0): Promise<Runner> {
  const credential = Buffer.from(token);
  const authKey = digest("paperclip-runner-auth-key-v1", [credential]);
  const credentialId = `sha256:${digest("paperclip-runner-credential-id-v1", [credential]).toString("hex")}`;
  const socket = new WebSocket(core.connectUrl);
  const queued: Array<Frame | null> = [];
  const waiters: Array<(frame: Frame | null) => void> = [];
  const publish = (frame: Frame | null) => {
    const waiter = waiters.shift();
    if (waiter) waiter(frame);
    else queued.push(frame);
  };
  const nextRaw = (timeoutMs = 5_000): Promise<Frame | null> => {
    if (queued.length > 0) return Promise.resolve(queued.shift()!);
    return new Promise((resolveFrame, rejectFrame) => {
      const timer = setTimeout(() => rejectFrame(new Error("runner frame timed out")), timeoutMs);
      waiters.push((frame) => { clearTimeout(timer); resolveFrame(frame); });
    });
  };
  socket.addEventListener("message", (event) => publish(JSON.parse(String(event.data)) as Frame));
  socket.addEventListener("close", () => publish(null));
  await new Promise<void>((resolveOpen, rejectOpen) => {
    socket.addEventListener("open", () => resolveOpen(), { once: true });
    socket.addEventListener("error", () => rejectOpen(new Error("runner socket failed")), { once: true });
  });
  socket.send(JSON.stringify({ protocol: "paperclip.runner", version: 1, kind: "auth_hello", payload: {
    credentialId, clientNonce: "client-nonce-fork-window-index", protocolMin: 1, protocolMax: 1,
    warmTransitionVersion: 1, recoveryCursorVersion: 1,
    resume: { ackedSourceSeq: acknowledgedSourceSeq, nextSourceEventSeq: acknowledgedSourceSeq + 1 },
    ...identity, runnerVersion: expectedRunnerVersion, runnerDigest: expectedRunnerDigest,
  } }));
  const challenge = (await nextRaw())!.payload as Frame;
  const { serverProof, ...challengeFields } = challenge;
  const canonical = Buffer.from(durableRecoveryInternals.canonicalJson(challengeFields));
  expect(serverProof).toBe(hmac(authKey, "paperclip-runner-server-proof-v1", [canonical]).toString("hex"));
  const clientProof = hmac(authKey, "paperclip-runner-client-proof-v1", [canonical, Buffer.from(String(serverProof))]).toString("hex");
  socket.send(JSON.stringify({ protocol: "paperclip.runner", version: challenge.selectedVersion, kind: "auth_response",
    payload: { credentialId, clientNonce: challenge.clientNonce, serverNonce: challenge.serverNonce, clientProof } }));
  const binding = digest("paperclip-runner-session-binding-v1",
    [canonical, Buffer.from(String(serverProof)), Buffer.from(clientProof)]);
  const sessionId = `sha256:${binding.toString("hex")}`;
  const aad = (direction: "client_to_core" | "core_to_client", counter: number) =>
    Buffer.from(`paperclip.runner.secure-frame.v1\0${sessionId}\0${direction}\0${counter}`);
  const toClient = hmac(authKey, "paperclip-runner-core-to-client-key-v1", [binding]);
  const toCore = hmac(authKey, "paperclip-runner-client-to-core-key-v1", [binding]);
  let receiveCounter = 0;
  let sendCounter = 0;
  const next = async (timeoutMs?: number): Promise<Frame | null> => {
    const frame = await nextRaw(timeoutMs);
    if (frame === null) return null;
    const sealed = Buffer.from(String(frame.ciphertext), "hex");
    const decipher = createDecipheriv("aes-256-gcm", toClient, nonce("P3S1", receiveCounter));
    decipher.setAAD(aad("core_to_client", receiveCounter));
    decipher.setAuthTag(sealed.subarray(-16));
    const opened = JSON.parse(Buffer.concat([decipher.update(sealed.subarray(0, -16)), decipher.final()]).toString("utf8")) as Frame;
    receiveCounter += 1;
    return opened;
  };
  expect(await next()).toMatchObject({ kind: "welcome" });
  return {
    send(value) {
      const cipher = createCipheriv("aes-256-gcm", toCore, nonce("P3C1", sendCounter));
      cipher.setAAD(aad("client_to_core", sendCounter));
      const ciphertext = Buffer.concat([cipher.update(JSON.stringify(value)), cipher.final(), cipher.getAuthTag()]);
      socket.send(JSON.stringify({ schema: "paperclip.runner.secure-frame.v1", counter: sendCounter, ciphertext: ciphertext.toString("hex") }));
      sendCounter += 1;
    },
    next,
    close: () => socket.close(),
  };
}

function eventFrame(sourceSeq: number, sourceEventId = `fork-index-${sourceSeq}`, text = "x", eventType = "item.completed"): Frame {
  return {
    protocol: "paperclip.runner", version: 1, kind: "event",
    runnerInstanceId: identity.runnerInstanceId, environmentLeaseId: identity.environmentLeaseId,
    runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId,
    payload: {
      sourceSeq, sourceEventId, sourceInstanceId: identity.runnerInstanceId, sourceKind: "runner",
      runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId,
      eventType, schema: "paperclip.prp.event.v1", schemaVersion: 1, priority: 1,
      emittedAt: "2026-12-15T19:00:00.000Z",
      payload: { provider: "codex", itemId: `item-${sourceSeq}`, kind: "agentMessage", text },
    },
  };
}

/** The ACK for `sourceSeq`, or null when the controller closed the connection instead. */
async function ackOrClose(runner: Runner, sourceSeq: number): Promise<Frame | null> {
  for (;;) {
    const frame = await runner.next();
    if (frame === null) return null;
    if (frame.kind === "ack" && Number((frame.payload as Frame).ackedSourceSeq) >= sourceSeq) return frame;
  }
}

type IndexedStore = { state: { committedEvents: DurableRecoveryCommittedEvent[] };
  eventIndexFor(events: readonly DurableRecoveryCommittedEvent[]): { mayContain(id: string): boolean } | null };

const roots: string[] = [];
const cores: DurablePrpControlPlane[] = [];
afterEach(async () => {
  for (const core of cores.splice(0)) await core.stop().catch(() => undefined);
  for (const root of roots.splice(0)) rmSync(root, { recursive: true, force: true });
});

function controller(options: { onCommittedEvent?: (event: unknown) => Promise<void>; onProtocolIntegrityError?: (error: Error) => void } = {}) {
  const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-window-index-"));
  roots.push(root);
  const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest,
    onCommittedEvent: options.onCommittedEvent ?? (async () => undefined), onProtocolIntegrityError: options.onProtocolIntegrityError });
  cores.push(core);
  return core;
}

it("keeps today's outcome for a new id, an exact replay, a reused id at a new seq and a conflicting replay", async () => {
  const integrity: Error[] = [];
  const core = controller({ onProtocolIntegrityError: error => { integrity.push(error); } });
  await core.start();
  let runner = await connectRunner(core, core.issueBootstrapTicket(60_000));
  for (let seq = 1; seq <= 40; seq += 1) {
    runner.send(eventFrame(seq));
    expect(await ackOrClose(runner, seq)).not.toBeNull();
  }
  // An exact replay of a retained event is acknowledged again and counted as a delivery, as before.
  runner.send(eventFrame(10));
  expect(await ackOrClose(runner, 40)).not.toBeNull();
  expect(core.store.state.committedEvents.find(event => event.sourceSeq === 10)?.deliveryCount).toBe(2);
  expect(core.store.state.ackedSourceSeq).toBe(40);

  // A new seq that reuses a retained id is refused (event_sequence_mismatch closes the connection), as before.
  runner.send(eventFrame(41, "fork-index-10"));
  expect(await ackOrClose(runner, 41)).toBeNull();
  expect(core.store.state.ackedSourceSeq).toBe(40);
  expect(core.store.state.committedEvents.filter(event => event.sourceEventId === "fork-index-10")).toHaveLength(1);
  runner.close();

  // A replay of a retained id with other bytes is a protocol integrity fault, as before.
  runner = await connectRunner(core, core.issueBootstrapTicket(60_000), 40);
  runner.send(eventFrame(11, "fork-index-11", "changed"));
  expect(await ackOrClose(runner, 41)).toBeNull();
  expect(integrity.map(error => (error as Error & { reason?: string }).reason)).toEqual(["source_event_replay_conflict"]);
  runner.close();
}, 30_000);

it("refuses a reused id after a writer replaced the window without a delta", async () => {
  const core = controller();
  await core.start();
  const runner = await connectRunner(core, core.issueBootstrapTicket(60_000));
  for (let seq = 1; seq <= 5; seq += 1) {
    runner.send(eventFrame(seq));
    expect(await ackOrClose(runner, seq)).not.toBeNull();
  }
  // Upstream's own tests assign the window directly. The index bound to the old array must not survive it.
  const replaced = core.store.state.committedEvents.map(event => ({ ...event, sourceEventId: `replaced-${event.sourceSeq}` }));
  core.store.state.committedEvents = replaced;
  runner.send(eventFrame(6, "replaced-3"));
  expect(await ackOrClose(runner, 6)).toBeNull();
  expect(core.store.state.ackedSourceSeq).toBe(5);
  runner.close();
}, 30_000);

it("never says an id is absent while the window holds it, through deltas and every kind of out-of-band write", async () => {
  const core = controller();
  await core.start();
  const store = core.store as unknown as IndexedStore & {
    commit(candidate: unknown, checkpointRequired?: boolean, delta?: unknown): void; save(options?: unknown): void };
  let seed = 7;
  const random = () => { seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648; return seed / 2_147_483_648; };
  let nextSeq = 1;
  const make = (seq: number, id = `random-${seq}`): DurableRecoveryCommittedEvent => ({ sourceSeq: seq, sourceEventId: id,
    eventType: "item.completed", priority: 1, envelope: eventFrame(seq, id) as never, deliveryCount: 1, logicalEffectCount: 1 });
  for (let step = 0; step < 1_500; step += 1) {
    const state = store.state as never as { committedEvents: DurableRecoveryCommittedEvent[]; ackedSourceSeq: number };
    const events = state.committedEvents;
    const roll = random();
    if (roll < 0.55 || events.length === 0) { // an append, sometimes with an eviction from anywhere in the window
      const added = make(nextSeq, random() < 0.05 && events.length > 0 ? events[Math.floor(random() * events.length)]!.sourceEventId : undefined);
      nextSeq += 1;
      const next = [...events];
      let evicted: DurableRecoveryCommittedEvent | undefined;
      if (next.length >= 64) evicted = next.splice(Math.floor(random() * next.length), 1)[0];
      next.push(added);
      store.commit({ ...state, committedEvents: next, ackedSourceSeq: added.sourceSeq }, true, { kind: "append", added, ...(evicted ? { evicted } : {}) });
    } else if (roll < 0.7) { // a replay replaces one object in a copy
      const at = Math.floor(random() * events.length);
      const previous = events[at]!;
      const updated = { ...previous, deliveryCount: previous.deliveryCount + 1 };
      const next = [...events];
      next[at] = updated;
      store.commit({ ...state, committedEvents: next }, true, { kind: "replay", previous, updated });
    } else if (roll < 0.78) { // in-place compaction splice, then an unhinted save (command-journal compaction)
      events.splice(Math.floor(random() * events.length), 1);
      store.save();
    } else if (roll < 0.84) { // an in-place push with no save (upstream test fixtures)
      events.push(make(nextSeq));
      nextSeq += 1;
    } else if (roll < 0.88) { // an in-place edit of one event's id, then an unhinted save
      events[Math.floor(random() * events.length)]!.sourceEventId = `edited-${step}`;
      store.save();
    } else if (roll < 0.93) { // a clone committed without a delta
      store.commit(structuredClone(state));
    } else if (roll < 0.96) { // the window emptied in place (run identity rotation)
      Object.assign(state, { committedEvents: [] });
    } else { // direct assignment of a new array (upstream test fixtures)
      state.committedEvents = events.map(event => ({ ...event }));
    }
    const current = store.state.committedEvents;
    const index = store.eventIndexFor(current)!;
    const retained = new Set(current.map(event => event.sourceEventId));
    for (const event of current) expect(index.mayContain(event.sourceEventId)).toBe(true);
    for (let probe = 0; probe < 4; probe += 1) {
      const id = `random-${Math.floor(random() * (nextSeq + 8))}`;
      if (retained.has(id)) expect(index.mayContain(id)).toBe(true);
    }
    expect(store.eventIndexFor([...current])).toBeNull();
  }
}, 120_000);

type CountedField = "sourceEventId" | "sourceSeq" | "eventType";

/**
 * Retained events whose counted fields count every read, so a walk of the window shows up as reads. The counted
 * fields are not enumerable, so the state file's JSON write (which walks every event by design) does not count.
 */
function countedWindow(size: number, reads: { count: number }, fields: readonly CountedField[]): DurableRecoveryCommittedEvent[] {
  return Array.from({ length: size }, (_, index) => {
    const sourceSeq = index + 1;
    const values = { sourceSeq, sourceEventId: `fork-index-${sourceSeq}`, eventType: "item.completed" };
    const event = { priority: 1, envelope: eventFrame(sourceSeq), deliveryCount: 1, logicalEffectCount: 1 } as Record<string, unknown>;
    for (const key of ["sourceSeq", "sourceEventId", "eventType"] as const) {
      if (fields.includes(key)) Object.defineProperty(event, key, { enumerable: false, get: () => { reads.count += 1; return values[key]; } });
      else event[key] = values[key];
    }
    return event as unknown as DurableRecoveryCommittedEvent;
  });
}

async function readsPerEvent(window: number, fields: readonly CountedField[]): Promise<number> {
  const core = controller();
  const reads = { count: 0 };
  await core.start();
  const runner = await connectRunner(core, core.issueBootstrapTicket(60_000));
  // Seed the window in place, as upstream's fixtures do, once the attach (which commits a clone) is done.
  const state = core.store.state as never as { committedEvents: DurableRecoveryCommittedEvent[]; ackedSourceSeq: number };
  state.committedEvents = countedWindow(window, reads, fields);
  state.ackedSourceSeq = window;
  const send = async (seq: number) => { runner.send(eventFrame(seq)); expect(await ackOrClose(runner, seq)).not.toBeNull(); };
  for (let seq = window + 1; seq <= window + 4; seq += 1) await send(seq); // warm: the index is built once here
  const before = reads.count;
  const events = 40;
  for (let seq = window + 5; seq < window + 5 + events; seq += 1) await send(seq);
  // The seeded events are still the counted objects, so the count above saw every read of them.
  expect(Object.getOwnPropertyDescriptor(core.store.state.committedEvents[0]!, fields[0]!)?.get).toBeTypeOf("function");
  runner.close();
  return (reads.count - before) / events;
}

it("reads no more retained event ids per committed event at a window of 4,000 than at 100", async () => {
  const small = await readsPerEvent(100, ["sourceEventId"]);
  const large = await readsPerEvent(4_000, ["sourceEventId"]);
  // The duplicate check and the replay check each read every retained id once per event: 200 at 100, 8,000 at 4,000.
  expect(large).toBeLessThanOrEqual(small + 2);
  expect(large).toBeLessThan(10);
}, 60_000);

// ---- Order-dependent searches: the pump's next event, the publication barrier, the eviction choice ----

// Today's linear forms, as the upstream lines this change replaces wrote them.
const ANCHORS = new Set(["harness.ready", "session.started", "session.resumed", "turn.started", "turn.completed",
  "turn.failed", "turn.cancelled", "turn.interrupted", "run.result.proposed", "usage.reported"]);
const streaming = (event: DurableRecoveryCommittedEvent) =>
  event.priority !== 0 && (event.eventType === "item.delta" || event.eventType === "usage.reported");
const linearFirstAfter = (events: readonly DurableRecoveryCommittedEvent[], seq: number) => events.findIndex(event => event.sourceSeq > seq);
const linearBarrier = (events: readonly DurableRecoveryCommittedEvent[], acked: number) =>
  events.findIndex(event => event.sourceSeq > acked && !streaming(event));
// A semantic input with no call id is always unsettled (unsettledSemanticInput); no other type is.
function linearEviction(events: readonly DurableRecoveryCommittedEvent[]): number {
  const latest = new Map<string, DurableRecoveryCommittedEvent>();
  for (const event of events) if (ANCHORS.has(event.eventType)) latest.set(event.eventType, event);
  return events.findIndex(event => latest.get(event.eventType) !== event && event.eventType !== "semantic_tool.input");
}
const evictionState = (events: DurableRecoveryCommittedEvent[]) =>
  ({ identity, commands: [], committedEvents: events }) as never as Parameters<typeof forkWindowIndexInternals.evictionCandidate>[0];

const TYPES = ["item.completed", "item.completed", "item.completed", "item.delta", "item.delta", "tool.execution.progressed",
  "usage.reported", "turn.started", "turn.completed", "session.started", "harness.ready", "semantic_tool.input"];
function randomWindow(random: () => number, size: number, ordered: boolean): DurableRecoveryCommittedEvent[] {
  let seq = Math.floor(random() * 50);
  const events = Array.from({ length: size }, () => {
    seq += 1 + (random() < 0.2 ? Math.floor(random() * 30) : 0); // holes, as streamed deltas leave after a restore
    const sourceSeq = ordered ? seq : Math.floor(random() * size * 2);
    return { sourceSeq, sourceEventId: `random-${sourceSeq}-${Math.floor(random() * 1e9)}`, eventType: TYPES[Math.floor(random() * TYPES.length)]!,
      priority: (random() < 0.1 ? 0 : random() < 0.5 ? 1 : 2) as 0 | 1 | 2, envelope: {}, deliveryCount: 1, logicalEffectCount: 1 };
  });
  return events;
}
function seeded(seed: number) {
  return () => { seed = (seed * 1_103_515_245 + 12_345) % 2_147_483_648; return seed / 2_147_483_648; };
}

it("finds the same next event, barrier and eviction as the linear scans, on ordered and unordered windows", () => {
  const random = seeded(11);
  for (let round = 0; round < 400; round += 1) {
    const ordered = round % 5 !== 4;
    const events = randomWindow(random, 1 + Math.floor(random() * 300), ordered);
    const index = forkWindowIndexInternals.windowIndex(events);
    const proven = forkWindowIndexInternals.isProvenAscendingWindow(events);
    if (ordered) expect(proven).toBe(true);
    const top = events.reduce((max, event) => Math.max(max, event.sourceSeq), 0);
    for (let probe = 0; probe < 20; probe += 1) {
      const seq = Math.floor(random() * (top + 10)) - 5;
      expect(forkWindowIndexInternals.firstCommittedEventIndexAfter(events, seq)).toBe(linearFirstAfter(events, seq));
      expect(firstCommittedEventAfter(events, seq)).toBe(events[linearFirstAfter(events, seq)]);
      expect(forkWindowIndexInternals.publicationBarrier(events, seq)).toBe(linearBarrier(events, seq));
    }
    expect(forkWindowIndexInternals.evictionCandidate(evictionState(events), index)).toBe(linearEviction(events));
    // A copy has no proof, so it takes the scans; same answers.
    const copy = [...events];
    expect(forkWindowIndexInternals.isProvenAscendingWindow(copy)).toBe(false);
    expect(forkWindowIndexInternals.publicationBarrier(copy, top - 3)).toBe(linearBarrier(copy, top - 3));
  }
});

it("keeps the eviction choice and the order proof exact while a full window takes appends, evictions and replays", () => {
  const random = seeded(23);
  let events = randomWindow(random, 600, true);
  const index = forkWindowIndexInternals.windowIndex(events);
  let seq = events.at(-1)!.sourceSeq;
  for (let step = 0; step < 3_000; step += 1) {
    if (random() < 0.15) { // a replay replaces one object in a copy
      const at = Math.floor(random() * events.length);
      const previous = events[at]!, updated = { ...previous, deliveryCount: previous.deliveryCount + 1 };
      const next = [...events];
      next[at] = updated;
      expect(index.advance(next, { kind: "replay", previous, updated })).toBe(true);
      events = next;
    } else { // an append at the cap evicts the candidate both forms agree on
      const expected = linearEviction(events);
      expect(forkWindowIndexInternals.evictionCandidate(evictionState(events), index)).toBe(expected);
      seq += 1 + (random() < 0.1 ? 3 : 0);
      const added = { sourceSeq: seq, sourceEventId: `append-${seq}`, eventType: TYPES[Math.floor(random() * TYPES.length)]!,
        priority: 1 as const, envelope: {}, deliveryCount: 1, logicalEffectCount: 1 };
      const next = [...events];
      const evicted = expected >= 0 ? next.splice(expected, 1)[0] : undefined;
      next.push(added);
      expect(index.advance(next, { kind: "append", added, ...(evicted ? { evicted } : {}) })).toBe(true);
      events = next;
    }
    expect(forkWindowIndexInternals.isProvenAscendingWindow(events)).toBe(true);
  }
  // An append below the last sequence withdraws the proof; the scans answer from then on.
  const low = { ...events[0]!, sourceEventId: "low", sourceSeq: events[0]!.sourceSeq - 1 };
  const next = [...events, low];
  expect(index.advance(next, { kind: "append", added: low })).toBe(true);
  expect(forkWindowIndexInternals.isProvenAscendingWindow(next)).toBe(false);
  expect(forkWindowIndexInternals.evictionCandidate(evictionState(next), index)).toBe(linearEviction(next));
});

it("withdraws an order proof when the index is rebuilt on, or dropped from, a window edited in place", async () => {
  const make = (seq: number): DurableRecoveryCommittedEvent => ({ sourceSeq: seq, sourceEventId: `stale-${seq}`,
    eventType: "item.completed", priority: 1, envelope: {}, deliveryCount: 1, logicalEffectCount: 1 });
  const answers = (events: readonly DurableRecoveryCommittedEvent[]) => {
    for (let cursor = 0; cursor <= 5; cursor += 1) {
      expect(forkWindowIndexInternals.firstCommittedEventIndexAfter(events, cursor)).toBe(linearFirstAfter(events, cursor));
      expect(firstCommittedEventAfter(events, cursor)).toBe(events[linearFirstAfter(events, cursor)]);
      expect(forkWindowIndexInternals.publicationBarrier(events, cursor)).toBe(linearBarrier(events, cursor));
    }
  };
  // A fresh unordered window is never proven.
  const fresh = [1, 3, 2, 4].map(seq => make(seq));
  forkWindowIndexInternals.windowIndex(fresh);
  expect(forkWindowIndexInternals.isProvenAscendingWindow(fresh)).toBe(false);
  answers(fresh);
  // A proven window, its interior swapped in place (same length and ends), then the index rebuilt: the stale proof
  // goes, and cursor 2 finds seq 3 (index 1) as the scan does, not seq 4.
  const swapped = [1, 2, 3, 4].map(seq => make(seq));
  forkWindowIndexInternals.windowIndex(swapped);
  expect(forkWindowIndexInternals.isProvenAscendingWindow(swapped)).toBe(true);
  [swapped[1], swapped[2]] = [swapped[2]!, swapped[1]!];
  forkWindowIndexInternals.windowIndex(swapped);
  expect(forkWindowIndexInternals.isProvenAscendingWindow(swapped)).toBe(false);
  expect(forkWindowIndexInternals.firstCommittedEventIndexAfter(swapped, 2)).toBe(1);
  answers(swapped);

  // Through the store: an interior swap followed by an unhinted save(), or by a commit() of the same state object,
  // drops the index and revokes the proof at once, before any rebuild; the rebuild then finds the window unordered.
  const core = controller();
  await core.start();
  const store = core.store as unknown as IndexedStore & {
    commit(candidate: unknown, checkpointRequired?: boolean, delta?: unknown): void; save(options?: unknown): void };
  for (const write of ["save", "commit"] as const) {
    let state = store.state as never as { committedEvents: DurableRecoveryCommittedEvent[]; ackedSourceSeq: number };
    const base = state.ackedSourceSeq;
    store.commit({ ...state, committedEvents: [], ackedSourceSeq: base });
    for (let seq = base + 1; seq <= base + 4; seq += 1) {
      state = store.state as never as typeof state;
      const added = make(seq);
      store.commit({ ...state, committedEvents: [...state.committedEvents, added], ackedSourceSeq: seq }, true, { kind: "append", added });
    }
    const events = store.state.committedEvents;
    expect(store.eventIndexFor(events)).not.toBeNull();
    expect(forkWindowIndexInternals.isProvenAscendingWindow(events)).toBe(true);
    [events[1], events[2]] = [events[2]!, events[1]!];
    if (write === "save") store.save();
    else store.commit(store.state);
    expect(store.state.committedEvents).toBe(events);
    expect(forkWindowIndexInternals.isProvenAscendingWindow(events)).toBe(false);
    expect(forkWindowIndexInternals.firstCommittedEventIndexAfter(events, base + 2)).toBe(1);
    expect(store.eventIndexFor(events)).not.toBeNull(); // rebuilt from a full pass
    expect(forkWindowIndexInternals.isProvenAscendingWindow(events)).toBe(false);
    expect(forkWindowIndexInternals.firstCommittedEventIndexAfter(events, base + 2)).toBe(1);
    expect(firstCommittedEventAfter(events, base + 2)).toBe(events.find(event => event.sourceSeq > base + 2));
  }
}, 30_000);

it("withdraws the order proof when an unhinted save() adopts a pending file-backed event after an interior edit", async () => {
  // The file-backed commit of seq 5 is held at its staged write: commitEvent() has set the pending event and built
  // its candidate (binding the index to the proven window 1..4) before its first await. In that gap, with no wait,
  // the window's interior is swapped in place (same length and ends) and an unhinted save() adopts the pending
  // event from the edited window. The save must not carry the old index or proof forward: [1, 3, 2, 4, 5] is not
  // ascending, so it must not be proven, and the searches must give the scan's answers.
  const core = controller();
  await core.start();
  type PendingStore = IndexedStore & { save(options?: unknown): void; commitEvent(...args: unknown[]): Promise<boolean> };
  const store = core.store as unknown as PendingStore;
  const seqs = () => store.state.committedEvents.map(event => event.sourceSeq);
  const runner = await connectRunner(core, core.issueBootstrapTicket(60_000));
  for (let seq = 1; seq <= 4; seq += 1) {
    runner.send(eventFrame(seq));
    expect(await ackOrClose(runner, seq)).not.toBeNull();
  }
  const events = store.state.committedEvents;
  expect(events.map(event => event.sourceSeq)).toEqual([1, 2, 3, 4]);
  expect(forkWindowIndexInternals.isProvenAscendingWindow(events)).toBe(true);

  const commitEvent = store.commitEvent.bind(store);
  let adoptedBySave: number[] | null = null;
  store.commitEvent = (...args: unknown[]) => {
    const held = commitEvent(...args); // runs up to the staged write's first await
    if (adoptedBySave === null) {
      expect(store.state.committedEvents).toBe(events); // still pending: nothing published yet
      [events[1], events[2]] = [events[2]!, events[1]!];
      store.save();
      adoptedBySave = seqs(); // the save published the pending candidate itself
    }
    return held;
  };
  runner.send(eventFrame(5));
  expect(await ackOrClose(runner, 5)).not.toBeNull();
  expect(adoptedBySave).toEqual([1, 3, 2, 4, 5]);

  const window = store.state.committedEvents;
  expect(seqs()).toEqual([1, 3, 2, 4, 5]);
  expect(core.store.state.ackedSourceSeq).toBe(5);
  expect(forkWindowIndexInternals.isProvenAscendingWindow(window)).toBe(false);
  for (let cursor = 0; cursor <= 5; cursor += 1) {
    expect(forkWindowIndexInternals.firstCommittedEventIndexAfter(window, cursor)).toBe(linearFirstAfter(window, cursor));
    expect(forkWindowIndexInternals.publicationBarrier(window, cursor)).toBe(linearBarrier(window, cursor));
  }
  expect(firstCommittedEventAfter(window, 2)?.sourceSeq).toBe(3); // a stale proof answers 4
  // The index the next read uses is built from a full pass of the edited window, not carried over.
  expect(store.eventIndexFor(window)).not.toBeNull();
  expect(forkWindowIndexInternals.isProvenAscendingWindow(window)).toBe(false);
  runner.close();
}, 30_000);

it("reads O(log n) events per search on a proven window of 4,000 and every event on an unproven one", () => {
  const reads = { count: 0 };
  const events = countedWindow(4_000, reads, ["sourceSeq", "sourceEventId", "eventType"]);
  const state = evictionState(events);
  const index = forkWindowIndexInternals.windowIndex(events);
  reads.count = 0;
  for (let k = 0; k < 100; k += 1) forkWindowIndexInternals.firstCommittedEventIndexAfter(events, 3_900 + k); // the pump's repeated searches
  expect(reads.count / 100).toBeLessThanOrEqual(14);
  reads.count = 0;
  expect(forkWindowIndexInternals.publicationBarrier(events, 3_990)).toBe(3_990);
  expect(reads.count).toBeLessThanOrEqual(20);
  forkWindowIndexInternals.evictionCandidate(state, index); // the anchors are gathered once, then kept per append
  reads.count = 0;
  for (let k = 0; k < 2; k += 1) forkWindowIndexInternals.evictionCandidate(state, index); // both eviction calls of one event
  expect(reads.count).toBeLessThanOrEqual(8);
  const unproven = [...events];
  reads.count = 0;
  forkWindowIndexInternals.firstCommittedEventIndexAfter(unproven, 3_999);
  expect(reads.count).toBeGreaterThanOrEqual(4_000);
});

it("hands readers a proven window over the real wire, in file and external persistence, with a checkpoint write held", async () => {
  const typeOf = (seq: number) => seq % 7 === 0 ? "item.delta" : "item.completed"; // item.delta at priority 2 streams
  const seqs = (events: readonly DurableRecoveryCommittedEvent[]) => events.map(event => event.sourceSeq);
  const through = (last: number) => Array.from({ length: last }, (_, index) => index + 1);
  const pumpAgrees = (events: readonly DurableRecoveryCommittedEvent[]) => {
    expect(forkWindowIndexInternals.isProvenAscendingWindow(events)).toBe(true);
    // The pump's search on what it reads gives the scan's answer at every cursor.
    for (let cursor = 0; cursor <= 301; cursor += 1) expect(firstCommittedEventAfter(events, cursor)).toBe(events.find(event => event.sourceSeq > cursor));
  };
  const send = (runner: Runner, seq: number) => {
    const frame = eventFrame(seq, undefined, "x", typeOf(seq));
    ((frame.payload as Frame).priority as number) = typeOf(seq) === "item.delta" ? 2 : 1;
    runner.send(frame);
  };

  // File persistence: every event is durable when committed, so readers see the whole window.
  {
    const core = controller();
    await core.start();
    const runner = await connectRunner(core, core.issueBootstrapTicket(60_000));
    for (let seq = 1; seq <= 300; seq += 1) { send(runner, seq); expect(await ackOrClose(runner, seq)).not.toBeNull(); }
    expect(seqs(core.store.state.committedEvents)).toEqual(through(300));
    pumpAgrees(core.store.state.committedEvents);
    runner.close();
    await core.stop();
  }

  // External persistence with the checkpoint write after seq 249 held open. A signal, not a wait: the persistence
  // callback says when it has entered the held write. That write starts from an acknowledgement after seq 250 or later
  // was committed (the controller acknowledges a burst once its inbound queue drains, then waits for the write
  // before reading on), so at entry the working window holds 250 and more, and readers must not see past 249.
  let hold = false;
  let entered!: () => void;
  const enteredHeld = new Promise<void>(done => { entered = done; });
  let release: (() => void) | null = null;
  let highestCommitted = 0;
  const core = controller({ onCommittedEvent: async event => {
    highestCommitted = Math.max(highestCommitted, Number((event as { sourceSeq?: number }).sourceSeq)); } });
  core.setCheckpointPersistence(async () => {
    if (!hold) return;
    await new Promise<void>(done => { release = done; entered(); });
  });
  await core.start();
  const runner = await connectRunner(core, core.issueBootstrapTicket(60_000));
  try {
    for (let seq = 1; seq <= 249; seq += 1) { send(runner, seq); expect(await ackOrClose(runner, seq)).not.toBeNull(); }
    expect(core.store.state.ackedSourceSeq).toBe(249);
    hold = true;
    for (let seq = 250; seq <= 300; seq += 1) send(runner, seq);
    await enteredHeld;
    expect(highestCommitted).toBeGreaterThanOrEqual(250);
    // Seq 250 is the first durable (non-streaming) event above the published cursor 249: readers see exactly 1..249
    // and cursor 249 while the working window behind them already holds 250 and more.
    expect(typeOf(250)).toBe("item.completed");
    const visible = core.store.state.committedEvents;
    expect(seqs(visible)).toEqual(through(249));
    expect(core.store.state.ackedSourceSeq).toBe(249);
    pumpAgrees(visible);
  } finally {
    hold = false;
    (release as (() => void) | null)?.();
  }
  // Released: the waiting checkpoint carries the rest, and readers see the window through 300.
  expect(await ackOrClose(runner, 300)).not.toBeNull();
  expect(seqs(core.store.state.committedEvents)).toEqual(through(300));
  expect(core.store.state.ackedSourceSeq).toBe(300);
  pumpAgrees(core.store.state.committedEvents);
  runner.close();
  await core.stop();
}, 60_000);

it("evicts the same events as the linear scan once a run's window is full, over the real wire", async () => {
  const core = controller();
  core.setCheckpointPersistence(async () => undefined);
  await core.start();
  const runner = await connectRunner(core, core.issueBootstrapTicket(60_000));
  const typeOf = (seq: number) => seq === 1 ? "harness.ready" : seq % 97 === 0 ? "turn.started" : seq % 89 === 0 ? "turn.completed" : "item.completed";
  const mirror: DurableRecoveryCommittedEvent[] = [];
  for (let seq = 1; seq <= 4_096 + 300; seq += 1) {
    const eventType = typeOf(seq);
    runner.send(eventFrame(seq, undefined, "x", eventType));
    expect(await ackOrClose(runner, seq), `event ${seq}`).not.toBeNull();
    if (mirror.length >= 4_096) mirror.splice(linearEviction(mirror), 1);
    mirror.push({ sourceSeq: seq, sourceEventId: `fork-index-${seq}`, eventType, priority: 1, envelope: {}, deliveryCount: 1, logicalEffectCount: 1 });
  }
  expect(core.store.state.committedEvents.map(event => event.sourceSeq)).toEqual(mirror.map(event => event.sourceSeq));
  runner.close();
}, 120_000);

it("reads no more retained events per committed event at the cap than below it", async () => {
  const small = await readsPerEvent(100, ["sourceSeq", "sourceEventId", "eventType"]);
  const capped = await readsPerEvent(4_096, ["sourceSeq", "sourceEventId", "eventType"]);
  // Before: both eviction passes read every event type at the cap, on top of the two id scans (> 16,000 reads).
  expect(capped).toBeLessThan(50);
  expect(capped).toBeLessThanOrEqual(small + 30);
}, 60_000);
