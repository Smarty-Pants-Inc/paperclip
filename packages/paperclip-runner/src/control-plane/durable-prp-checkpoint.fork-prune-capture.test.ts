// Fork-only regression cases for the incremental checkpoint capture (upstream a3a590b9, #1753).
// Kept apart from the upstream-mirrored test files. Both cases fail without the fork's fix:
// - A3: a credential prune made by a refused hello must reach the persisted header.
// - A4: a capture that fails partway must not leave a baseline the next capture reuses.
import { createHash } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { connect, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { resolve } from "node:path";

import { expect, it, vi } from "vitest";

import {
  DurablePrpControlPlane,
  durableRecoveryInternals,
  type DurablePrpCheckpoint,
  type DurablePrpControlPlaneStore,
} from "./durable-prp-control-plane.js";
import type { DurableRecoveryIdentity } from "./prp-transport-types.js";

const identity: DurableRecoveryIdentity = {
  runnerInstanceId: "runner-fork-prune-capture-1",
  environmentLeaseId: "environment-fork-prune-capture-1",
  runId: "00000000-0000-4000-8000-000000000301",
  normalizedSessionId: "session-fork-prune-capture-1",
  turnId: "turn-fork-prune-capture-1",
  itemId: "item-fork-prune-capture-1",
};
const expectedRunnerVersion = "0.3.0";
const expectedRunnerDigest = `sha256:${"a".repeat(64)}`;

/** Applies each saved write set, as the server's checkpoint table does. */
function appliedCheckpoint(): { saved: Map<string, string>; persist: (checkpoint: DurablePrpCheckpoint) => Promise<void> } {
  const saved = new Map<string, string>();
  return {
    saved,
    persist: async checkpoint => {
      if (checkpoint.reset) saved.clear();
      for (const key of checkpoint.removedRecords) saved.delete(key);
      for (const [key, value] of checkpoint.changedRecords) saved.set(key, value);
    },
  };
}

function fullCapture(state: DurablePrpControlPlaneStore["state"]): Map<string, string> {
  return new Map(durableRecoveryInternals.captureCheckpoint(state, expectedRunnerVersion, expectedRunnerDigest).records);
}

it("persists a credential prune made by a refused hello, which has no save of its own", async () => {
  // #authorizeHello prunes expired tickets and leases in place and can return before any save(). The
  // incremental capture must still re-serialise the header, or the pruned credential stays in the checkpoint.
  const root = mkdtempSync(resolve(tmpdir(), "runner-checkpoint-prune-"));
  const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest });
  const working = core.store;
  const { saved, persist } = appliedCheckpoint();
  core.setCheckpointPersistence(persist);
  try {
    await core.start();
    const ticket = credentialMaterial(core.issueBootstrapTicket(1_000));
    await core.flushCheckpoint();
    expect(saved.get("header")).toContain(ticket.credentialId);

    vi.spyOn(Date, "now").mockReturnValue(Date.now() + 5_000);
    const { socket, reader } = await upgradeSocket(core.connectUrl);
    sendMaskedJson(socket, authHello(credentialMaterial("bootstrap_unknown_credential").credentialId));
    expect(await reader.next()).toBeNull();
    socket.destroy();
    expect(working.state.tickets[ticket.credentialId]).toBeUndefined();

    // The next save marks only the commands as changed.
    core.queueCommand("session.snapshot", {}, "after-prune");
    await core.flushCheckpoint();
    expect(saved.get("header")).not.toContain(ticket.credentialId);
    expect(saved).toEqual(fullCapture(working.state));
  } finally {
    vi.restoreAllMocks();
    await core.stop();
    rmSync(root, { recursive: true, force: true });
  }
});

it("rebuilds every checkpoint section after a capture fails partway", async () => {
  // A capture consumes the dirty marks before it serialises. If it throws, the next capture must not
  // reuse the sections that the failed capture should have replaced.
  const root = mkdtempSync(resolve(tmpdir(), "runner-checkpoint-capture-failure-"));
  const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest });
  const working = core.store as DurablePrpControlPlaneStore & { save(): void };
  const { saved, persist } = appliedCheckpoint();
  core.setCheckpointPersistence(persist);
  try {
    core.queueCommand("session.snapshot", {}, "before-failure");
    await core.flushCheckpoint();

    working.state.malformedFrames += 1;
    working.save();
    const stringify = JSON.stringify;
    let failed = false;
    vi.spyOn(JSON, "stringify").mockImplementation(((value: unknown, ...rest: unknown[]) => {
      if (!failed && isRecord(value) && value.schema === "paperclip.runner.controller-checkpoint.v2") {
        failed = true;
        throw new Error("simulated_capture_failure");
      }
      return stringify(value, ...(rest as []));
    }) as typeof JSON.stringify);
    expect(() => core.flushCheckpoint()).toThrow("simulated_capture_failure");
    vi.restoreAllMocks();

    // The next save marks only the commands as changed.
    core.queueCommand("session.snapshot", {}, "after-failure");
    await core.flushCheckpoint();
    expect(JSON.parse(saved.get("header")!).state.malformedFrames).toBe(1);
    expect(saved).toEqual(fullCapture(working.state));
  } finally {
    vi.restoreAllMocks();
    await core.stop();
    rmSync(root, { recursive: true, force: true });
  }
});

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

// Minimal Runner-side transport for an unauthenticated hello (same wire format as durable-prp-control-plane.test.ts).
function domainDigest(domain: string, parts: readonly Buffer[]): Buffer {
  const digest = createHash("sha256").update(domain).update(Buffer.from([0]));
  for (const part of parts) {
    const length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(part.length));
    digest.update(length).update(part);
  }
  return digest.digest();
}

function credentialMaterial(token: string): { credentialId: string } {
  const bytes = Buffer.from(token);
  return { credentialId: `sha256:${domainDigest("paperclip-runner-credential-id-v1", [bytes]).toString("hex")}` };
}

function authHello(credentialId: string): Record<string, unknown> {
  return {
    protocol: "paperclip.runner", version: 1, kind: "auth_hello",
    payload: {
      credentialId, clientNonce: "client-nonce-test", protocolMin: 1, protocolMax: 1,
      warmTransitionVersion: 1, recoveryCursorVersion: 1, resume: { ackedSourceSeq: 0, nextSourceEventSeq: 1 },
      ...identity, runnerVersion: expectedRunnerVersion, runnerDigest: expectedRunnerDigest,
    },
  };
}

class ServerFrameReader {
  #buffer = Buffer.alloc(0);
  #frames: Array<Record<string, unknown> | null> = [];
  #waiters: Array<(value: Record<string, unknown> | null) => void> = [];

  constructor(socket: Socket) {
    socket.on("data", (chunk: Buffer) => {
      this.#buffer = Buffer.concat([this.#buffer, chunk]);
      this.#drain();
    });
    socket.once("close", () => this.#publish(null));
  }

  next(timeoutMs = 2_000): Promise<Record<string, unknown> | null> {
    const queued = this.#frames.shift();
    if (queued !== undefined) return Promise.resolve(queued);
    return new Promise((resolveFrame, rejectFrame) => {
      const timer = setTimeout(() => rejectFrame(new Error("Server WebSocket frame timed out.")), timeoutMs);
      this.#waiters.push(value => {
        clearTimeout(timer);
        resolveFrame(value);
      });
    });
  }

  #publish(value: Record<string, unknown> | null): void {
    const waiter = this.#waiters.shift();
    if (waiter) waiter(value);
    else this.#frames.push(value);
  }

  #drain(): void {
    while (this.#buffer.length >= 2) {
      let length = this.#buffer[1]! & 0x7f;
      let cursor = 2;
      if (length === 126) {
        if (this.#buffer.length < 4) return;
        length = this.#buffer.readUInt16BE(2);
        cursor = 4;
      } else if (length === 127) {
        if (this.#buffer.length < 10) return;
        length = Number(this.#buffer.readBigUInt64BE(2));
        cursor = 10;
      }
      if (this.#buffer.length < cursor + length) return;
      const payload = this.#buffer.subarray(cursor, cursor + length);
      this.#buffer = this.#buffer.subarray(cursor + length);
      this.#publish(JSON.parse(payload.toString("utf8")) as Record<string, unknown>);
    }
  }
}

async function upgradeSocket(url: string): Promise<{ socket: Socket; reader: ServerFrameReader }> {
  const parsed = new URL(url);
  const socket = await new Promise<Socket>((resolveSocket, rejectSocket) => {
    const candidate = connect(Number(parsed.port), parsed.hostname);
    let response = Buffer.alloc(0);
    const onData = (chunk: Buffer): void => {
      response = Buffer.concat([response, chunk]);
      if (response.indexOf("\r\n\r\n") < 0) return;
      candidate.off("data", onData);
      const status = Number(response.toString("utf8").match(/^HTTP\/1\.1 (\d{3})/)?.[1]);
      if (status !== 101) {
        candidate.destroy();
        rejectSocket(new Error(`WebSocket upgrade returned ${String(status)}`));
      } else {
        resolveSocket(candidate);
      }
    };
    candidate.once("error", rejectSocket);
    candidate.once("connect", () => {
      candidate.write([
        `GET ${parsed.pathname} HTTP/1.1`, `Host: ${parsed.host}`, "Upgrade: websocket", "Connection: Upgrade",
        "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==", "Sec-WebSocket-Version: 13", "\r\n",
      ].join("\r\n"));
    });
    candidate.on("data", onData);
  });
  return { socket, reader: new ServerFrameReader(socket) };
}

function sendMaskedJson(socket: Socket, value: unknown): void {
  const payload = Buffer.from(JSON.stringify(value));
  const mask = Buffer.from([0x11, 0x22, 0x33, 0x44]);
  const header: number[] = [0x81];
  if (payload.length <= 125) header.push(0x80 | payload.length);
  else if (payload.length <= 0xffff) header.push(0x80 | 126, payload.length >>> 8, payload.length & 0xff);
  else {
    const length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(payload.length));
    header.push(0x80 | 127, ...length);
  }
  const masked = Buffer.from(payload);
  for (let index = 0; index < masked.length; index += 1) masked[index] = masked[index]! ^ mask[index % mask.length]!;
  socket.write(Buffer.concat([Buffer.from(header), mask, masked]));
}
