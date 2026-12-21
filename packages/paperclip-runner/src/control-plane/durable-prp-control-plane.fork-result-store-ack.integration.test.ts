// Fork-only case: the server result-store acknowledgement reaches semantic_tool.result.
// Kept apart from the upstream-mirrored test files.
import { createCipheriv, createDecipheriv, createHash, createHmac } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";

import { expect, it, vi } from "vitest";

import { DurablePrpControlPlane, durableRecoveryInternals } from "./durable-prp-control-plane.js";
import type { DurableRecoveryIdentity } from "./prp-transport-types.js";

const identity: DurableRecoveryIdentity = {
  runnerInstanceId: "runner-fork-result-ack",
  environmentLeaseId: "environment-fork-result-ack",
  runId: "00000000-0000-4000-8000-000000000403",
  normalizedSessionId: "session-fork-result-ack",
  turnId: "turn-fork-result-ack",
  itemId: "item-fork-result-ack",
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
  socket.addEventListener("message", (event) => publish(JSON.parse(String(event.data)) as Frame));
  socket.addEventListener("close", () => publish(null));
  await new Promise<void>((resolveOpen, rejectOpen) => {
    socket.addEventListener("open", () => resolveOpen(), { once: true });
    socket.addEventListener("error", () => rejectOpen(new Error("runner socket failed")), { once: true });
  });
  socket.send(JSON.stringify({ protocol: "paperclip.runner", version: 1, kind: "auth_hello", payload: {
    credentialId, clientNonce: "client-nonce-fork-recovery-input", protocolMin: 1, protocolMax: 1,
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


const input = () => ({ query: { limit: 25 } });
const sha256 = (value: unknown) => createHash("sha256").update(durableRecoveryInternals.canonicalJson(value)).digest("hex");

function semanticInputEvent(sourceSeq = 1): Frame {
  const value = input();
  return {
    protocol: "paperclip.runner", version: 1, kind: "event",
    runnerInstanceId: identity.runnerInstanceId, environmentLeaseId: identity.environmentLeaseId,
    runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId,
    payload: {
      sourceSeq, sourceEventId: `semantic-event-${sourceSeq}`, sourceInstanceId: identity.runnerInstanceId, sourceKind: "runner",
      runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId,
      eventType: "semantic_tool.input", schema: "paperclip.prp.event.v1", schemaVersion: 1, priority: 0,
      emittedAt: "2026-12-15T07:00:00.000Z",
      payload: { semantic_tool: {
        schema: "paperclip.prp.semantic_tool.v1", schemaVersion: 1, phase: "input",
        callId: "call-result-store-ack", operationId: "get_task_context",
        correlation: { runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId },
        idempotencyKey: null,
        content: { digest: `sha256:${sha256(value)}`, redactionDisposition: "digest_only", references: [] },
        input: value,
      } },
    },
  };
}

it("carries the server's result body acknowledgement on semantic_tool.result", async () => {
  const root = mkdtempSync(resolve(tmpdir(), "paperclip-fork-result-store-ack-"));
  const acknowledgement = { sha256: "a".repeat(64), bytes: 20_000, artifactId: "asset-1" };
  const core = new DurablePrpControlPlane({ stateDirectory: root, identity,
    expectedRunnerVersion, expectedRunnerDigest,
    onSemanticToolInput: async () => ({ result: { content: "x".repeat(20_000) }, resultStoreAcknowledgement: acknowledgement }) });
  let runner: Runner | undefined;
  try {
    await core.start();
    runner = await connectRunner(core, core.issueBootstrapTicket());
    runner.send(semanticInputEvent());
    expect(await runner.next()).toMatchObject({ kind: "ack" });
    const command = await runner.nextCommand();
    expect(command).toMatchObject({ kind: "command", payload: { type: "semantic_tool.result",
      payload: { resultStoreAcknowledgement: acknowledgement } } });
    const commandPayload = command!.payload as Frame;
    runner.send({ protocol: "paperclip.runner", version: 1, kind: "command_result", payload: {
      commandId: commandPayload.commandId, commandType: commandPayload.type, controllerSeq: commandPayload.controllerSeq,
      status: "completed", result: { status: "delivered", callId: "call-result-store-ack" },
    } });
    await vi.waitFor(() => expect(core.semanticToolResultsSettled()).toBe(true));
  } finally {
    runner?.close();
    await core.stop();
    rmSync(root, { recursive: true, force: true });
  }
});
