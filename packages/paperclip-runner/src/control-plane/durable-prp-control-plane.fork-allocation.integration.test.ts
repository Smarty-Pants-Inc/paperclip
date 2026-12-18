// Fork-only cases for the work the control plane does per inbound event and per queued command. Kept apart from the
// upstream-mirrored test file. Real plane, real socket, real encrypted wire; the plane runs as the controller does, with its
// checkpoints going to the persistence callback.
// - A full event window costs no more work per event than an empty one.
// - Characters cloned (structuredClone) and serialized (JSON.stringify) by the plane's own functions, per event and per command.
// - Never-OK guards: the checkpoint records and frames of a fixed run are unchanged (golden), secure frames are on the wire as the
//   text JSON.stringify writes, a queued command stays isolated from its caller, and canonicalJsonEqual agrees with canonicalJson.
import { createCipheriv, createDecipheriv, createHash, createHmac } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { Duplex } from "node:stream";
import { resolve } from "node:path";

import { expect, it, vi, describe } from "vitest";

import { DurablePrpControlPlane, decodeDurablePrpCheckpoint, durablePrpWorkCounters, durableRecoveryInternals, durableWireInternals } from "./durable-prp-control-plane.js";
import type { DurableRecoveryIdentity } from "./prp-transport-types.js";

const identity: DurableRecoveryIdentity = {
  runnerInstanceId: "runner-fork-allocation",
  environmentLeaseId: "environment-fork-allocation",
  runId: "00000000-0000-4000-8000-000000000403",
  normalizedSessionId: "session-fork-allocation",
  turnId: "turn-fork-allocation",
  itemId: "item-fork-allocation",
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
  /** Every frame the runner received after the handshake, decrypted. */
  readonly received: Frame[];
  /** The text of every frame as it arrived on the wire, handshake included. */
  readonly raw: string[];
  readonly leaseToken: string | null;
  send(value: Frame): void;
  /** The next frame, or null once the controller closed the connection. */
  next(timeoutMs?: number): Promise<Frame | null>;
  nextCommand(timeoutMs?: number): Promise<Frame | null>;
  close(): void;
}

// Synthetic runner process boundary; authentication and the encrypted wire are
// real. Kept local to this file rather than exported from the controller.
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
  const raw: string[] = [];
  socket.addEventListener("message", (event) => { raw.push(String(event.data)); publish(JSON.parse(String(event.data)) as Frame); });
  socket.addEventListener("close", () => publish(null));
  await new Promise<void>((resolveOpen, rejectOpen) => {
    socket.addEventListener("open", () => resolveOpen(), { once: true });
    socket.addEventListener("error", () => rejectOpen(new Error("runner socket failed")), { once: true });
  });
  socket.send(JSON.stringify({ protocol: "paperclip.runner", version: 1, kind: "auth_hello", payload: {
    credentialId, clientNonce: "client-nonce-fork-allocation", protocolMin: 1, protocolMax: 1,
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
  const received: Frame[] = [];
  const next = async (timeoutMs?: number): Promise<Frame | null> => {
    const frame = await nextRaw(timeoutMs);
    if (frame === null) return null;
    expect(frame.counter).toBe(receiveCounter);
    const sealed = Buffer.from(String(frame.ciphertext), "hex");
    const decipher = createDecipheriv("aes-256-gcm", toClient, nonce("P3S1", receiveCounter));
    decipher.setAAD(aad("core_to_client", receiveCounter));
    decipher.setAuthTag(sealed.subarray(-16));
    const opened = JSON.parse(Buffer.concat([decipher.update(sealed.subarray(0, -16)), decipher.final()]).toString("utf8")) as Frame;
    receiveCounter += 1;
    received.push(opened);
    return opened;
  };
  const welcome = await next();
  expect(welcome).toMatchObject({ kind: "welcome" });
  const leaseToken = (welcome!.payload as Frame).connectionLeaseToken;
  return {
    received,
    raw,
    leaseToken: typeof leaseToken === "string" ? leaseToken : null,
    send(value) {
      const cipher = createCipheriv("aes-256-gcm", toCore, nonce("P3C1", sendCounter));
      cipher.setAAD(aad("client_to_core", sendCounter));
      const ciphertext = Buffer.concat([cipher.update(JSON.stringify(value)), cipher.final(), cipher.getAuthTag()]);
      socket.send(JSON.stringify({ schema: "paperclip.runner.secure-frame.v1", counter: sendCounter, ciphertext: ciphertext.toString("hex") }));
      sendCounter += 1;
    },
    next,
    async nextCommand(timeoutMs) {
      for (;;) {
        const frame = await next(timeoutMs);
        if (frame === null || frame.kind === "command") return frame;
      }
    },
    close: () => socket.close(),
  };
}


/** A runner event frame; `eventType` and `payload` as the case needs. */
function eventFrame(sourceSeq: number, eventType = "harness.diagnostic", payload: Record<string, unknown> = {}): Frame {
  return {
    protocol: "paperclip.runner", version: 1, kind: "event",
    runnerInstanceId: identity.runnerInstanceId, environmentLeaseId: identity.environmentLeaseId,
    runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId,
    payload: {
      sourceSeq, sourceEventId: `event-${sourceSeq}`, sourceInstanceId: identity.runnerInstanceId, sourceKind: "runner",
      runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId,
      eventType, schema: "paperclip.prp.event.v1", schemaVersion: 1, priority: 0,
      emittedAt: "2026-12-15T07:00:00.000Z", payload,
    },
  };
}

function commandResult(command: { commandId: string; type: string; controllerSeq: number }): Frame {
  return { protocol: "paperclip.runner", version: 1, kind: "command_result",
    payload: { commandId: command.commandId, commandType: command.type, controllerSeq: command.controllerSeq, status: "completed", result: { status: "completed" } } };
}

const commandPayload = (index: number, size = 2_000) => ({ callId: `call-${index}`, operationId: "get_task_context", input: {}, sourceEventId: `event-${index}`,
  sourceEventType: "semantic_tool.input", correlation: {}, result: { text: "r".repeat(size) } });

describe("control plane work per event", () => {
  it("does work per inbound event that stays flat when the event window is full, and evicts the same events", async () => {
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-window-work-"));
    const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest });
    const eventAt = (sourceSeq: number) => {
      const envelope = eventFrame(sourceSeq, sourceSeq === 1 ? "harness.ready" : "harness.diagnostic");
      const event = envelope.payload as Record<string, unknown>;
      return {
        sourceSeq, sourceEventId: String(event.sourceEventId), eventType: String(event.eventType), priority: 0 as const,
        envelope, deliveryCount: 1, logicalEffectCount: 1 as const,
      };
    };
    core.store.state.committedEvents = Array.from({ length: 4096 }, (_, index) => eventAt(index + 1));
    core.store.state.ackedSourceSeq = 4096;
    writeFileSync(core.store.path, JSON.stringify(core.store.state), { mode: 0o600 });
    try {
      await core.start();
      const runner = await connectRunner(core, core.issueBootstrapTicket(), 4096);
      const send = async (sourceSeq: number) => {
        runner.send(eventAt(sourceSeq).envelope);
        expect(await runner.next()).toMatchObject({ kind: "ack", payload: { ackedSourceSeq: sourceSeq } });
      };
      await send(4097);
      durablePrpWorkCounters.eventIndexBuilds = 0;
      durablePrpWorkCounters.evictionScanSteps = 0;
      for (let sourceSeq = 4098; sourceSeq <= 4296; sourceSeq += 1) await send(sourceSeq);
      // The window is full: the oldest event that is not the latest of an anchor type goes first, so the first
      // event (the only harness.ready) stays and the second to 200th are gone.
      const kept = core.store.state.committedEvents;
      expect(kept).toHaveLength(4096);
      expect(kept[0]!.sourceSeq).toBe(1);
      expect(kept[1]!.sourceSeq).toBe(202);
      expect(kept.at(-1)!.sourceSeq).toBe(4296);
      // 199 events at a window of 4,096: an index rebuild or a scan of the window per event would be ~800,000 steps.
      expect(durablePrpWorkCounters.eventIndexBuilds).toBe(0);
      expect(durablePrpWorkCounters.evictionScanSteps).toBeLessThanOrEqual(199 * 16);
      runner.close();
    } finally {
      await core.stop();
      rmSync(root, { recursive: true, force: true });
    }
  }, 60_000);
});

// ---- Allocation per inbound event and per queued command ----------------------------------------------------------------------
// The controller serves many sessions on one thread; every clone and every JSON.stringify of a record is garbage it must collect.
// This counts the characters cloned (structuredClone) and serialized (JSON.stringify) BY the control plane's own source, by function,
// on a real plane over a real socket in the controller's own mode (checkpoints go to the persistence callback, not to a state file).
type WorkRow = { calls: number; chars: number };
let workBucket = "";
async function measureControlPlaneWork<T>(run: () => Promise<T>): Promise<{ value: T; rows: Map<string, WorkRow> }> {
  const rows = new Map<string, WorkRow>();
  const realClone = globalThis.structuredClone, realStringify = JSON.stringify;
  let busy = false;
  const note = (kind: string, chars: number) => {
    const frame = new Error().stack!.split("\n").slice(3).find(line => line.includes("durable-prp-control-plane.ts"));
    if (!frame) return;
    const name = /at (?:async )?(\S+) \(/.exec(frame)?.[1] ?? "?";
    const key = `${workBucket}|${kind} ${name}`;
    const row = rows.get(key) ?? { calls: 0, chars: 0 };
    row.calls += 1; row.chars += chars; rows.set(key, row);
  };
  (globalThis as { structuredClone: unknown }).structuredClone = (value: unknown, options?: Parameters<typeof structuredClone>[1]) => {
    if (!busy) { busy = true; try { note("clone", realStringify(value)?.length ?? 0); } finally { busy = false; } }
    return realClone(value, options);
  };
  (JSON as { stringify: unknown }).stringify = (...args: Parameters<typeof JSON.stringify>) => {
    const out = realStringify(...args);
    if (!busy && typeof out === "string") { busy = true; try { note("stringify", out.length); } finally { busy = false; } }
    return out;
  };
  workBucket = "";
  try { return { value: await run(), rows }; }
  finally { (globalThis as { structuredClone: unknown }).structuredClone = realClone; (JSON as { stringify: unknown }).stringify = realStringify; }
}
/** Characters by rows whose bucket and "<kind> <function>" name match. */
const chars = (rows: Map<string, WorkRow>, match: (name: string, bucket: string) => boolean) =>
  [...rows].filter(([key]) => match(key.slice(key.indexOf("|") + 1), key.slice(0, key.indexOf("|")))).reduce((sum, [, row]) => sum + row.chars, 0);

const NORMALIZE = [[/\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z/g, "<time>"], [/\b1[0-9]{12}\b/g, "<ms>"], [/[0-9a-f]{24,}/g, "<hex>"], [/[A-Za-z0-9_-]{40,}/g, "<token>"]] as const;
const normalized = (text: string) => NORMALIZE.reduce((out, [pattern, to]) => out.replace(pattern, to), text);


/** One real plane, its persisted checkpoint records and the frames its runner decrypts, for a fixed run of events then commands.
 * `bucket` names, per command, the bucket the work of that command is counted in. */
async function allocationScenario(events: number, commands: number, bucket: (command: number) => string = () => "") {
  const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-allocation-"));
  const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest });
  // The stored checkpoint after the last write, by record (how writes were batched does not matter), and the frames in order.
  const records: Record<string, string> = {}, frames: string[] = [];
  core.setCheckpointPersistence(async saved => {
    if (saved.reset) for (const key of Object.keys(records)) delete records[key];
    for (const [key, text] of saved.changedRecords) records[key] = normalized(text);
    for (const key of saved.removedRecords) delete records[key];
  });
  try {
    await core.start();
    const runner = await connectRunner(core, core.issueBootstrapTicket());
    for (let seq = 1; seq <= events; seq += 1) {
      workBucket = "event";
      runner.send(eventFrame(seq, "harness.diagnostic", { text: "e".repeat(400) }));
      frames.push(normalized(JSON.stringify(await runner.next())));
    }
    for (let index = 1; index <= commands; index += 1) {
      workBucket = bucket(index);
      core.queueCommand("semantic_tool.result", commandPayload(index), undefined, true);
      frames.push(normalized(JSON.stringify(await runner.nextCommand())));
    }
    workBucket = "";
    runner.close();
    return { records, frames };
  } finally {
    await core.stop();
    rmSync(root, { recursive: true, force: true });
  }
}

describe("control plane allocation", () => {
  const EVENTS = 100, COMMANDS = 80;
  it("does no canonicalJson work for an inbound event", async () => {
    const { rows } = await measureControlPlaneWork(() => allocationScenario(EVENTS, 0));
    expect(chars(rows, (name, at) => at === "event" && name.includes("canonicalJson"))).toBe(0);
  }, 60_000);
  it("sends the frames it builds without cloning them first", async () => {
    const { rows } = await measureControlPlaneWork(() => allocationScenario(EVENTS, COMMANDS, () => "command"));
    expect(chars(rows, (name, at) => at !== "" && name.startsWith("clone ") && name.includes("#sendJson"))).toBe(0);
  }, 60_000);
  it("serializes a queued command once for its size check and its checkpoint record", async () => {
    const { rows } = await measureControlPlaneWork(() => allocationScenario(0, COMMANDS, () => "command"));
    // Each command is about 2,400 characters; the size check and the checkpoint record are the same text.
    const serialized = chars(rows, (name, at) => at === "command" && name.startsWith("stringify ")
      && (name.includes("queueCommand") || name.includes("CheckpointRecordCache.record")));
    expect(serialized / COMMANDS).toBeLessThanOrEqual(1.2 * 2_400);
  }, 60_000);
  it("keeps the event it hands its consumers as the journal's copy, not a clone of it", async () => {
    const { rows } = await measureControlPlaneWork(() => allocationScenario(EVENTS, 0));
    expect(chars(rows, (name, at) => at === "event" && name.startsWith("clone "))).toBe(0);
  }, 60_000);
  it("costs about half the characters it cloned and serialized per event and per command", async () => {
    const events = await measureControlPlaneWork(() => allocationScenario(EVENTS, 0));
    const commands = await measureControlPlaneWork(() => allocationScenario(0, COMMANDS, () => "command"));
    // Counting only the work of each event or command (not the handshake). Before: 6,008 characters per event (a 1.1 KB event,
    // acknowledged one at a time) and 21,317 per command (a 2.4 KB command). Half is 3,004 and 10,659; what remains
    // per event is its checkpoint record and the acknowledgement, and per command its clone, record and frame.
    expect(chars(events.rows, (_, at) => at === "event") / EVENTS).toBeLessThanOrEqual(2_000);
    expect(chars(commands.rows, (_, at) => at === "command") / COMMANDS).toBeLessThanOrEqual(10_659);
  }, 120_000);
});

describe("control plane outputs", () => {
  it("compares values as canonicalJson does, without building it", () => {
    const { canonicalJson, canonicalJsonEqual } = durableRecoveryInternals;
    const values: unknown[] = [null, true, false, 0, -0, 1, 1.5, "", "a", [], {}, [1, 2], [2, 1], { a: 1, b: 2 }, { b: 2, a: 1 }, { a: 1 }, { a: 1, b: [1, { c: null }] },
      { b: [1, { c: null }], a: 1 }, { a: 1, b: [1, { c: 0 }] }, [{ a: 1 }], { 0: "x" }, ["x"], { a: { b: { c: { d: 1 } } } }, { a: { b: { c: { d: 2 } } } }];
    for (const left of values) for (const right of values)
      expect(canonicalJsonEqual(left, right), `${JSON.stringify(left)} ${JSON.stringify(right)}`).toBe(canonicalJson(left) === canonicalJson(right));
    // What canonicalJson refuses it is refused here too, whatever the other side is.
    const refused: unknown[] = [undefined, Number.NaN, Number.POSITIVE_INFINITY, new Date(0), { a: undefined }, [undefined], Object.assign([1], { length: 2 }), new Map()];
    for (const bad of refused) for (const other of [bad, {}, "a", 1, null]) {
      const direct = () => canonicalJson(bad) === canonicalJson(other);
      const compared = () => canonicalJsonEqual(bad, other);
      let expected: boolean | string, actual: boolean | string;
      try { expected = direct(); } catch (error) { expected = (error as Error).message; }
      try { actual = compared(); } catch (error) { actual = (error as Error).message; }
      expect(actual, String(bad)).toEqual(expected);
    }
    const cyclic: Record<string, unknown> = {}; cyclic.self = cyclic;
    expect(() => canonicalJsonEqual(cyclic, cyclic)).toThrow(/durable_prp_canonical_json/);
    let deep: unknown = 1; for (let level = 0; level < 70; level += 1) deep = [deep];
    expect(() => canonicalJsonEqual(deep, deep)).toThrow(/durable_prp_canonical_json_too_large/);
  });
  it("writes the same checkpoint records and sends the same frames as before for a fixed run", async () => {
    const run = await allocationScenario(30, 12);
    const golden = new URL("../../test/fixtures/control-plane-allocation-golden.json", import.meta.url);
    if (process.env.UPDATE_CONTROL_PLANE_GOLDEN === "1") writeFileSync(golden, `${JSON.stringify(run, null, 1)}\n`);
    expect(run).toEqual(JSON.parse(readFileSync(golden, "utf8")));
  }, 60_000);
  it("puts each secure frame on the wire as the text JSON.stringify writes, whatever its length class", async () => {
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-wire-"));
    const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest });
    core.setCheckpointPersistence(async () => undefined);
    try {
      await core.start();
      const runner = await connectRunner(core, core.issueBootstrapTicket());
      runner.raw.length = 0;
      // About 10, 2,000, 30,000 and 120,000 characters of payload: the 1-, 2- and 8-byte WebSocket length forms.
      for (const [index, size] of [10, 2_000, 30_000, 120_000].entries()) {
        const text = "é𝄞".repeat(size / 2);
        const queued = core.queueCommand("semantic_tool.result", { ...commandPayload(index, 0), result: { text } }, `wire-${index}`, true);
        const frame = await runner.nextCommand(10_000);
        expect(((frame!.payload as { payload: { result: { text: string } } }).payload).result.text).toBe(text);
        runner.send(commandResult(queued));
        await vi.waitFor(() => expect(core.commandOutcome(queued.commandId)?.status).toBe("completed"), { timeout: 10_000, interval: 10 });
      }
      expect(runner.raw.length).toBeGreaterThanOrEqual(4);
      for (const text of runner.raw) {
        const parsed = JSON.parse(text) as Record<string, unknown>;
        expect(Object.keys(parsed)).toEqual(["schema", "counter", "ciphertext"]);
        expect(text).toBe(JSON.stringify(parsed));
      }
      runner.close();
    } finally {
      await core.stop();
      rmSync(root, { recursive: true, force: true });
    }
  }, 60_000);
  it("runs events, a replay and a restart on a journal whose events its consumer has frozen", async () => {
    // The journal and the consumer share the event: a consumer that writes to it would corrupt the journal. Here the consumer
    // deep-freezes it, so a write by the plane (or by anything else holding it) throws instead of passing silently.
    const freeze = (value: unknown): void => {
      if (value === null || typeof value !== "object" || Object.isFrozen(value)) return;
      Object.freeze(value);
      for (const child of Object.values(value)) freeze(child);
    };
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-frozen-"));
    const committed: string[] = [];
    const options = { stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest,
      onCommittedEvent: async (event: { sourceEventId: string }) => { freeze(event); committed.push(event.sourceEventId); } };
    const core = new DurablePrpControlPlane(options);
    try {
      await core.start();
      const runner = await connectRunner(core, core.issueBootstrapTicket());
      for (let seq = 1; seq <= 12; seq += 1) {
        runner.send(eventFrame(seq, "harness.diagnostic", { text: `event ${seq}`, nested: { list: [seq] } }));
        expect(await runner.next()).toMatchObject({ kind: "ack", payload: { ackedSourceSeq: seq } });
      }
      // The same event again: the plane compares it with the frozen journal copy, tells its consumer again and journals nothing new.
      runner.send(eventFrame(5, "harness.diagnostic", { text: "event 5", nested: { list: [5] } }));
      expect(await runner.next()).toMatchObject({ kind: "ack", payload: { ackedSourceSeq: 12 } });
      expect(committed).toHaveLength(13);
      expect(core.store.state.committedEvents).toHaveLength(12);
      expect(core.store.state.committedEvents.every(entry => Object.isFrozen(entry.envelope.payload))).toBe(true);
      runner.close();
    } finally {
      await core.stop();
    }
    // A restarted plane reads the same journal back and takes the next event.
    const reopened = new DurablePrpControlPlane(options);
    try {
      await reopened.start();
      expect(reopened.store.state.committedEvents).toHaveLength(12);
      const runner = await connectRunner(reopened, reopened.issueBootstrapTicket(), 12);
      runner.send(eventFrame(13, "harness.diagnostic", { text: "event 13" }));
      expect(await runner.next()).toMatchObject({ kind: "ack", payload: { ackedSourceSeq: 13 } });
      runner.close();
    } finally {
      await reopened.stop();
      rmSync(root, { recursive: true, force: true });
    }
  }, 60_000);
  it("frames text for the wire as before at every length form, including the 7-bit one a short secure frame would use", async () => {
    const { RawWebSocketWireConnection } = durableWireInternals;
    // The framing the wire used before the payload was written into one buffer: a payload buffer, a header array, one concat.
    const reference = (text: string): Buffer => {
      const payload = Buffer.from(text);
      const header: number[] = [0x81];
      if (payload.length <= 125) header.push(payload.length);
      else if (payload.length <= 0xffff) header.push(126, (payload.length >>> 8) & 0xff, payload.length & 0xff);
      else {
        const length = BigInt(payload.length);
        header.push(127);
        for (let shift = 56n; shift >= 0n; shift -= 8n) header.push(Number((length >> shift) & 0xffn));
      }
      return Buffer.concat([Buffer.from(header), payload]);
    };
    const written: Buffer[] = [];
    const socket = new Duplex({ read() {}, write(chunk: Buffer, _encoding, done) { written.push(Buffer.from(chunk)); done(); } });
    const wire = new RawWebSocketWireConnection(socket);
    try {
      // Lengths at and around each form's edges, in ASCII and in multi-byte text (the length counted is bytes, not characters).
      const texts = ["", "{}", "x".repeat(124), "x".repeat(125), "x".repeat(126), "x".repeat(127), "é".repeat(62), "é".repeat(63), "𝄞".repeat(31), "𝄞".repeat(32),
        "x".repeat(65_535), "x".repeat(65_536), "é𝄞".repeat(40_000)];
      for (const text of texts) wire.sendText(text);
      expect(written.map(chunk => chunk.length)).toEqual(texts.map(text => reference(text).length));
      for (const [index, text] of texts.entries()) expect(written[index]!.equals(reference(text)), `text ${index} (${Buffer.byteLength(text)} bytes)`).toBe(true);
      // The 7-bit form: one length byte.
      expect(written[1]!.toString("hex")).toBe("8102" + Buffer.from("{}").toString("hex"));
      wire.sendJson({ a: 1 });
      expect(written.at(-1)!.equals(reference('{"a":1}'))).toBe(true);
    } finally {
      wire.close();
      socket.destroy();
    }
  });
  it("settles a live tool call whose handler edited its input, with the journal input's digest and the journal unchanged", async () => {
    // The journal keeps the event's input; the handler gets the call. An edit by the handler must reach neither the journal record
    // (which a restart re-checks against the runner's digest) nor the digest the result is bound to.
    const sha = (value: unknown) => createHash("sha256").update(durableRecoveryInternals.canonicalJson(value)).digest("hex");
    const input = { args: { n: 1, tags: ["a"] } };
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-live-input-"));
    const handler = vi.fn(async (call: { input: unknown }) => {
      const edited = call.input as { args: { n: number; tags: string[] }; added?: boolean };
      edited.args.n = 2; edited.args.tags.push("b"); edited.added = true;
      return { result: { ok: true } };
    });
    const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest, onSemanticToolInput: handler });
    try {
      await core.start();
      const runner = await connectRunner(core, core.issueBootstrapTicket());
      runner.send(eventFrame(1, "semantic_tool.input", { semantic_tool: {
        schema: "paperclip.prp.semantic_tool.v1", schemaVersion: 1, phase: "input", callId: "call-live-input", operationId: "list_agents",
        correlation: { runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId },
        idempotencyKey: null, content: { digest: `sha256:${sha(input)}`, redactionDisposition: "digest_only", references: [] }, input } }));
      expect(await runner.next()).toMatchObject({ kind: "ack" });
      await vi.waitFor(() => expect(core.store.state.commands.some(command => command.type === "semantic_tool.result")).toBe(true), { timeout: 5_000, interval: 10 });
      expect(handler).toHaveBeenCalledOnce();
      const journaled = (core.store.state.committedEvents[0]!.envelope.payload as { payload: { semantic_tool: { input: unknown } } }).payload.semantic_tool.input;
      expect(journaled).toEqual(input);
      const result = core.store.state.commands.find(command => command.type === "semantic_tool.result")!;
      expect(result.payload.inputDigest).toBe(sha(input));
      // The runner answers the result command; the call is then settled against the journal's input.
      const delivered = await runner.nextCommand(5_000);
      expect(delivered).toMatchObject({ kind: "command", payload: { type: "semantic_tool.result" } });
      runner.send(commandResult(result));
      await vi.waitFor(() => expect(core.commandOutcome(result.commandId)?.status).toBe("completed"), { timeout: 5_000, interval: 10 });
      expect(core.semanticToolResultsSettled()).toBe(true);
      runner.close();
    } finally {
      await core.stop();
      rmSync(root, { recursive: true, force: true });
    }
  }, 30_000);
  it("keeps a command's payload isolated from the caller after it is queued", async () => {
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-isolation-"));
    const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest });
    try {
      core.setCheckpointPersistence(async () => undefined);
      const payload = commandPayload(1, 6);
      payload.result.text = "before";
      const queued = core.queueCommand("semantic_tool.result", payload, undefined, false);
      payload.result.text = "after";
      expect((queued.payload.result as { text: string }).text).toBe("before");
    } finally {
      await core.stop();
      rmSync(root, { recursive: true, force: true });
    }
  });
});

// ---- Completed tool results ---------------------------------------------------------------------------------------------------------
// A tool's answer (up to ~510 KB) is journaled in its semantic_tool.result command and kept, in the journal, in its published copy and in
// its checkpoint record, long after the runner acknowledged it. Nothing reads an acknowledged answer's body again except the retained-session
// check of a finished run's paperclip_finish / paperclip_block result, so only the other answers are compacted to a marker with their digest.
describe("completed tool results", () => {
  const sha = (value: unknown) => createHash("sha256").update(durableRecoveryInternals.canonicalJson(value)).digest("hex");
  const BIG = 300_000;

  /** One live call: the runner sends the input, the plane's handler answers, the runner receives the result command and (if `acknowledge`) answers it. */
  async function answeredCall(core: DurablePrpControlPlane, runner: Runner, call: { callId: string; operationId: string; sourceSeq: number; result: unknown }, acknowledge: boolean) {
    const input = { args: { id: call.callId } };
    runner.send(eventFrame(call.sourceSeq, "semantic_tool.input", { semantic_tool: {
      schema: "paperclip.prp.semantic_tool.v1", schemaVersion: 1, phase: "input", callId: call.callId, operationId: call.operationId,
      correlation: { runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId },
      idempotencyKey: null, content: { digest: `sha256:${sha(input)}`, redactionDisposition: "digest_only", references: [] }, input } }));
    expect(await runner.next()).toMatchObject({ kind: "ack" });
    const delivered = await runner.nextCommand(10_000);
    expect(delivered).toMatchObject({ kind: "command", payload: { type: "semantic_tool.result" } });
    const command = core.store.state.commands.find(entry => entry.payload.callId === call.callId)!;
    if (acknowledge) {
      runner.send(commandResult(command));
      await vi.waitFor(() => expect(core.commandOutcome(command.commandId)?.status).toBe("completed"), { timeout: 10_000, interval: 10 });
    }
    return { command, input };
  }


  /** `database` stands for the server's checkpoint rows; `loadable` is whether the persistence can read a record back; `failures.next` makes the next write fail. */
  async function withPlane<T>(answers: Record<string, unknown>, body: (core: DurablePrpControlPlane, runner: Runner, records: Map<string, string>, root: string,
    failures: { next: number; resets: number }) => Promise<T>, loadable = true) {
    const failures = { next: 0, resets: 0 };
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-compaction-"));
    const records = new Map<string, string>();
    const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest,
      onSemanticToolInput: async call => ({ result: answers[call.callId] }) });
    core.setCheckpointPersistence(async saved => {
      if (failures.next > 0) { failures.next -= 1; throw new Error("database unavailable"); }
      if (saved.reset) { records.clear(); failures.resets += 1; }
      for (const [key, text] of saved.changedRecords) records.set(key, text);
      for (const key of saved.removedRecords) records.delete(key);
    }, loadable ? { loadRecord: async (_runId, part) => records.get(part) ?? null } : undefined);
    try {
      await core.start();
      const runner = await connectRunner(core, core.issueBootstrapTicket());
      const out = await body(core, runner, records, root, failures);
      runner.close();
      return out;
    } finally {
      await core.stop();
      rmSync(root, { recursive: true, force: true });
    }
  }

  it("holds a completed, acknowledged 300 KB tool result as its digest in memory while the persisted record stays whole", async () => {
    const result = { text: "r".repeat(BIG), rows: [1, 2, 3] };
    await withPlane({ "call-big": result }, async (core, runner, records) => {
      const { command } = await answeredCall(core, runner, { callId: "call-big", operationId: "get_task_context", sourceSeq: 1, result }, true);
      await core.flushCheckpoint();
      const journaled = core.store.state.commands.find(entry => entry.commandId === command.commandId)!;
      expect(JSON.stringify(journaled).length).toBeLessThan(4_096);
      // The marker names the whole payload by its digest and the whole command by its size.
      expect(journaled.payload.result).toMatchObject({ compacted: true, digest: expect.stringMatching(/^[0-9a-f]{64}$/) });
      expect((journaled.payload.result as { bytes: number }).bytes).toBeGreaterThan(BIG);
      expect(journaled.payload.payloadDigest).toBe((journaled.payload.result as { digest: string }).digest);
      expect(journaled.payload).toMatchObject({ callId: "call-big", operationId: "get_task_context", isError: false, inputDigest: sha({ args: { id: "call-big" } }) });
      expect(journaled.status).toBe("completed");
      // What the database holds, read back through the decoder the server uses: the command, completed, with its whole answer.
      const decoded = decodeDurablePrpCheckpoint(new Map(records));
      const stored = JSON.parse(decoded.records.get(`command:${journaled.controllerSeq}`)!) as { status: string; payload: { result: unknown; callId: string } };
      expect(stored.status).toBe("completed");
      expect(stored.payload.callId).toBe("call-big");
      expect(stored.payload.result).toEqual(result);
    });
  }, 60_000);

  it("writes the whole record again when the checkpoint is rewritten in full after a failed write", async () => {
    const result = { text: "r".repeat(BIG) };
    await withPlane({ "call-rewrite": result }, async (core, runner, records, _root, failures) => {
      const { command } = await answeredCall(core, runner, { callId: "call-rewrite", operationId: "get_task_context", sourceSeq: 1, result }, true);
      await core.flushCheckpoint();
      const key = `command:${command.controllerSeq}`;
      expect(JSON.parse(records.get(key)!).payload.result).toEqual(result);
      // The next write fails; the one after it replaces the whole checkpoint, and must not write the view for the command.
      failures.next = 1;
      runner.send(eventFrame(2, "harness.diagnostic", { text: "forces a write" }));
      await runner.next(3_000).catch(() => null);
      await vi.waitFor(async () => { await core.flushCheckpoint().catch(() => undefined); expect(failures.next).toBe(0); }, { timeout: 10_000, interval: 20 });
      await core.flushCheckpoint().catch(() => undefined);
      await vi.waitFor(() => expect(failures.resets).toBeGreaterThan(1), { timeout: 10_000, interval: 20 });
      expect(JSON.parse(records.get(key)!).payload.result).toEqual(result);
      expect(core.store.state.commands.find(entry => entry.commandId === command.commandId)!.payload.result).toMatchObject({ compacted: true });
    });
  }, 60_000);

  it("never hands out a view as a record: the full record set of a later checkpoint refuses rather than write the marker", async () => {
    const result = { text: "r".repeat(BIG) };
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-compaction-view-"));
    const seen: Array<{ reset: boolean; records: () => ReadonlyMap<string, string> }> = [];
    const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest, onSemanticToolInput: async () => ({ result }) });
    core.setCheckpointPersistence(async saved => { seen.push({ reset: saved.reset, records: () => saved.records }); }, { loadRecord: async () => null });
    try {
      await core.start();
      const runner = await connectRunner(core, core.issueBootstrapTicket());
      await answeredCall(core, runner, { callId: "call-view", operationId: "get_task_context", sourceSeq: 1, result }, true);
      await core.flushCheckpoint();
      runner.send(eventFrame(2, "harness.diagnostic", { text: "later write" }));
      expect(await runner.next()).toMatchObject({ kind: "ack" });
      await core.flushCheckpoint();
      const delta = seen.filter(entry => !entry.reset).at(-1)!;
      expect(() => delta.records()).toThrow(/record_not_whole/);
      runner.close();
    } finally {
      await core.stop();
      rmSync(root, { recursive: true, force: true });
    }
  }, 60_000);

  it("keeps the answer whole in memory when the persistence cannot read a record back", async () => {
    const result = { text: "r".repeat(BIG) };
    await withPlane({ "call-nolload": result }, async (core, runner) => {
      const { command } = await answeredCall(core, runner, { callId: "call-nolload", operationId: "get_task_context", sourceSeq: 1, result }, true);
      expect(core.store.state.commands.find(entry => entry.commandId === command.commandId)!.payload.result).toEqual(result);
    }, false);
  }, 60_000);

  it("compacts a result holding a Date and more than 10,000 values, and keeps the runner connected", async () => {
    const result = { text: "r".repeat(BIG), when: new Date(0), many: Array.from({ length: 12_000 }, (_, index) => index) };
    await withPlane({ "call-wide": result }, async (core, runner, records) => {
      const { command } = await answeredCall(core, runner, { callId: "call-wide", operationId: "get_task_history", sourceSeq: 1, result }, true);
      expect(core.commandOutcome(command.commandId)?.status).toBe("completed");
      expect(core.store.state.commands.find(entry => entry.commandId === command.commandId)!.payload.result).toMatchObject({ compacted: true });
      await core.flushCheckpoint();
      expect(JSON.parse(records.get(`command:${command.controllerSeq}`)!).payload.result.many).toHaveLength(12_000);
      runner.send(eventFrame(2, "harness.diagnostic", { text: "after" }));
      expect(await runner.next()).toMatchObject({ kind: "ack", payload: { ackedSourceSeq: 2 } });
    });
  }, 60_000);

  it("writes records the checkpoint decoder accepts and reads back unchanged, and leaves a small answer as it is", async () => {
    const big = { text: "r".repeat(BIG) }, small = { ok: true };
    await withPlane({ "call-decode-big": big, "call-decode-small": small }, async (core, runner, records) => {
      const bigCall = await answeredCall(core, runner, { callId: "call-decode-big", operationId: "get_task_context", sourceSeq: 1, result: big }, true);
      const smallCall = await answeredCall(core, runner, { callId: "call-decode-small", operationId: "get_task_context", sourceSeq: 2, result: small }, true);
      await core.flushCheckpoint();
      // What the database holds decodes (the server restores controller state from it) and re-captures the same records.
      const decoded = decodeDurablePrpCheckpoint(new Map(records));
      for (const [key, text] of records) expect(decoded.records.get(key), key).toBe(text);
      expect(core.store.state.commands.find(entry => entry.commandId === smallCall.command.commandId)!.payload.result).toEqual(small);
      expect(JSON.stringify(core.store.state.commands.find(entry => entry.commandId === bigCall.command.commandId)!.payload).length).toBeLessThan(4_096);
    });
  }, 60_000);

  it.each([
    ["a NaN", () => ({ text: "r".repeat(BIG), n: Number.NaN })],
    ["an undefined member", () => ({ text: "r".repeat(BIG), gone: undefined })],
    ["a Date and a Map", () => ({ text: "r".repeat(BIG), when: new Date(0), map: new Map([[1, 2]]) })],
    ["a deeply nested value", () => { let deep: unknown = "x"; for (let level = 0; level < 80; level += 1) deep = { deep }; return { text: "r".repeat(BIG), deep }; }],
  ])("settles a result holding %s: the runner's answer is accepted and the call settles, whatever is kept of the body", async (_name, make) => {
    const result = make();
    await withPlane({ "call-odd": result }, async (core, runner) => {
      const { command } = await answeredCall(core, runner, { callId: "call-odd", operationId: "get_task_context", sourceSeq: 1, result }, true);
      expect(core.commandOutcome(command.commandId)?.status).toBe("completed");
      expect(core.semanticToolResultsSettled()).toBe(true);
      // The connection survived the acknowledgement: the next event is taken.
      runner.send(eventFrame(2, "harness.diagnostic", { text: "after" }));
      expect(await runner.next()).toMatchObject({ kind: "ack", payload: { ackedSourceSeq: 2 } });
    });
  }, 60_000);

  it("never compacts a result the runner has not acknowledged, or a terminal paperclip_finish / paperclip_block result", async () => {
    const finish = { success: true, summary: "s".repeat(BIG) };
    const pending = { text: "p".repeat(BIG) };
    await withPlane({ "call-finish": finish, "call-block": finish, "call-pending": pending }, async (core, runner) => {
      const done = await answeredCall(core, runner, { callId: "call-finish", operationId: "paperclip_finish", sourceSeq: 1, result: finish }, true);
      const blocked = await answeredCall(core, runner, { callId: "call-block", operationId: "paperclip_block", sourceSeq: 2, result: finish }, true);
      const waiting = await answeredCall(core, runner, { callId: "call-pending", operationId: "get_task_context", sourceSeq: 3, result: pending }, false);
      await core.flushCheckpoint();
      const byId = (id: string) => core.store.state.commands.find(entry => entry.commandId === id)!;
      expect(byId(done.command.commandId).payload.result).toEqual(finish);
      expect(byId(blocked.command.commandId).payload.result).toEqual(finish);
      expect(byId(waiting.command.commandId).status).toBe("pending");
      expect(byId(waiting.command.commandId).payload.result).toEqual(pending);
    });
  }, 60_000);

  it("keeps the call settled and answers a replay of the same call and result, while a different result still conflicts, after compaction", async () => {
    const result = { text: "r".repeat(BIG) };
    await withPlane({ "call-replay": result }, async (core, runner) => {
      const { command } = await answeredCall(core, runner, { callId: "call-replay", operationId: "get_task_context", sourceSeq: 1, result }, true);
      expect(core.semanticToolResultsSettled()).toBe(true);
      const { result: _body, payloadDigest: _digest, ...metadata } = command.payload;
      const again = core.queueCommand("semantic_tool.result", { ...metadata, result }, command.commandId, true);
      expect(again.commandId).toBe(command.commandId);
      expect(core.store.state.commands.filter(entry => entry.commandId === command.commandId)).toHaveLength(1);
      expect(() => core.queueCommand("semantic_tool.result", { ...metadata, result: { text: "different" } }, command.commandId, true))
        .toThrow(/replay conflicts/);
      expect(core.semanticToolResultsSettled()).toBe(true);
    });
  }, 60_000);

  it("tells a replay that differs only by a literal __proto__ key from the call it replays, after compaction", async () => {
    const result = { text: "r".repeat(BIG) };
    await withPlane({ "call-proto": result }, async (core, runner) => {
      const { command } = await answeredCall(core, runner, { callId: "call-proto", operationId: "get_task_context", sourceSeq: 1, result }, true);
      const { result: _body, payloadDigest: _digest, ...metadata } = command.payload;
      // An own property named __proto__ (what JSON.parse makes), which an object literal assignment would turn into a prototype instead.
      const withProto = JSON.parse(`{"text":${JSON.stringify(result.text)},"__proto__":{"polluted":true}}`) as Record<string, unknown>;
      expect(Object.keys(withProto)).toContain("__proto__");
      expect(() => core.queueCommand("semantic_tool.result", { ...metadata, result: withProto }, command.commandId, true)).toThrow(/replay conflicts/);
      // The same call and result is still answered as a replay.
      expect(core.queueCommand("semantic_tool.result", { ...metadata, result }, command.commandId, true).commandId).toBe(command.commandId);
    });
  }, 60_000);

  it("is settled and takes the next event after a restart from the compacted journal", async () => {
    const result = { text: "r".repeat(BIG) };
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-compaction-restart-"));
    const options = { stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest, onSemanticToolInput: async () => ({ result }) };
    const core = new DurablePrpControlPlane(options);
    try {
      await core.start();
      const runner = await connectRunner(core, core.issueBootstrapTicket());
      await answeredCall(core, runner, { callId: "call-restart", operationId: "get_task_context", sourceSeq: 1, result }, true);
      await core.flushCheckpoint();
      runner.close();
    } finally {
      await core.stop();
    }
    const reopened = new DurablePrpControlPlane(options);
    try {
      await reopened.start();
      expect(reopened.semanticToolResultsSettled()).toBe(true);
      const runner = await connectRunner(reopened, reopened.issueBootstrapTicket(), 1);
      runner.send(eventFrame(2, "harness.diagnostic", { text: "after restart" }));
      expect(await runner.next()).toMatchObject({ kind: "ack", payload: { ackedSourceSeq: 2 } });
      runner.close();
    } finally {
      await reopened.stop();
      rmSync(root, { recursive: true, force: true });
    }
  }, 60_000);
});

describe("control plane memory", () => {
  const collect = async (): Promise<number> => {
    const { setFlagsFromString } = await import("node:v8");
    const { runInNewContext } = await import("node:vm");
    setFlagsFromString("--expose-gc");
    const gc = runInNewContext("gc") as () => void;
    for (let round = 0; round < 3; round += 1) { gc(); await new Promise(resolveTick => setTimeout(resolveTick, 10)); }
    return process.memoryUsage().heapUsed;
  };
  it("keeps no checkpoint record text for the commands of a plane nothing persists a checkpoint for", async () => {
    // A local runner target has no checkpoint persistence: the journal is its state file. Nothing ever writes a checkpoint, so nothing would
    // ever drop a record's text; the plane must not build it. Each command's own copy of its payload is what the journal holds.
    const COMMANDS = 400, SIZE = 20_000;
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-no-persistence-"));
    const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest });
    try {
      await core.start();
      const before = await collect();
      for (let index = 1; index <= COMMANDS; index += 1) core.queueCommand("semantic_tool.result", commandPayload(index, SIZE));
      expect(core.store.state.commands).toHaveLength(COMMANDS);
      const retained = (await collect()) - before;
      // The payloads alone are COMMANDS x SIZE; the command's serialized text would be a second copy of each.
      expect(retained / (COMMANDS * SIZE)).toBeLessThan(1.5);
    } finally {
      await core.stop();
      rmSync(root, { recursive: true, force: true });
    }
  }, 120_000);
});


