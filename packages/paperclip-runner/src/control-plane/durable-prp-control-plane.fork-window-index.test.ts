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

import { DurablePrpControlPlane, durableRecoveryInternals } from "./durable-prp-control-plane.js";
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

function controller(options: { onCommittedEvent?: () => Promise<void>; onProtocolIntegrityError?: (error: Error) => void } = {}) {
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
