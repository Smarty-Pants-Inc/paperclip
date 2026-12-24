// A synthetic Runner on the far side of a real control-plane socket: the handshake, the proofs and the encrypted frames are the
// controller's own, only the process on the other end is a test. Fork-only; the same client the runner package's fork cases use.
import { createCipheriv, createDecipheriv, createHash, createHmac } from "node:crypto";
import { durableRecoveryInternals } from "../../../../packages/paperclip-runner/src/control-plane/durable-prp-control-plane.js";

export type Frame = Record<string, unknown>;
export interface SyntheticIdentity {
  runnerInstanceId: string; environmentLeaseId: string; runId: string; normalizedSessionId: string; turnId: string; itemId: string;
}
export interface SyntheticRunner {
  readonly received: Frame[];
  readonly leaseToken: string | null;
  send(value: Frame): void;
  /** The next frame, or null once the controller closed the connection. */
  next(timeoutMs?: number): Promise<Frame | null>;
  nextCommand(timeoutMs?: number): Promise<Frame>;
  /** Answers a command frame as completed with this result. */
  answer(command: Frame, result: Record<string, unknown>): void;
  /** Sends an event and waits until the controller's acknowledged cursor has reached it. */
  sendEvent(identity: SyntheticIdentity, sourceSeq: number, eventType: string, payload: Record<string, unknown>): Promise<void>;
  close(): Promise<void>;
}

const framed = (domain: string, parts: readonly Buffer[]): Buffer => {
  const values: Buffer[] = [Buffer.from(domain), Buffer.from([0])];
  for (const part of parts) {
    const length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(part.length));
    values.push(length, part);
  }
  return Buffer.concat(values);
};
const digest = (domain: string, parts: readonly Buffer[]) => createHash("sha256").update(framed(domain, parts)).digest();
const hmac = (key: Buffer, domain: string, parts: readonly Buffer[]) => createHmac("sha256", key).update(framed(domain, parts)).digest();
const nonce = (prefix: "P3C1" | "P3S1", counter: number): Buffer => {
  const value = Buffer.alloc(12);
  value.write(prefix, 0, "ascii");
  value.writeBigUInt64BE(BigInt(counter), 4);
  return value;
};

export async function connectSyntheticRunner(
  connectUrl: string, token: string, identity: SyntheticIdentity, runner: { version: string; digest: string }, acknowledgedSourceSeq = 0,
  warmTransitionId?: string,
): Promise<SyntheticRunner> {
  const credential = Buffer.from(token);
  const authKey = digest("paperclip-runner-auth-key-v1", [credential]);
  const credentialId = `sha256:${digest("paperclip-runner-credential-id-v1", [credential]).toString("hex")}`;
  const socket = new WebSocket(connectUrl);
  const queued: Array<Frame | null> = [];
  const waiters: Array<(frame: Frame | null) => void> = [];
  const publish = (frame: Frame | null) => { const waiter = waiters.shift(); if (waiter) waiter(frame); else queued.push(frame); };
  const nextRaw = (timeoutMs = 5_000): Promise<Frame | null> => {
    if (queued.length > 0) return Promise.resolve(queued.shift()!);
    return new Promise((resolveFrame, rejectFrame) => {
      const timer = setTimeout(() => rejectFrame(new Error("runner frame timed out")), timeoutMs);
      waiters.push(frame => { clearTimeout(timer); resolveFrame(frame); });
    });
  };
  socket.addEventListener("message", event => publish(JSON.parse(String(event.data)) as Frame));
  socket.addEventListener("close", () => publish(null));
  await new Promise<void>((resolveOpen, rejectOpen) => {
    socket.addEventListener("open", () => resolveOpen(), { once: true });
    socket.addEventListener("error", () => rejectOpen(new Error("runner socket failed")), { once: true });
  });
  socket.send(JSON.stringify({ protocol: "paperclip.runner", version: 1, kind: "auth_hello", payload: {
    credentialId, clientNonce: "client-nonce-synthetic", protocolMin: 1, protocolMax: 1, warmTransitionVersion: 1, recoveryCursorVersion: 1,
    ...(warmTransitionId === undefined ? {} : { warmTransitionId }),
    resume: { ackedSourceSeq: acknowledgedSourceSeq, nextSourceEventSeq: acknowledgedSourceSeq + 1 }, ...identity, runnerVersion: runner.version, runnerDigest: runner.digest,
  } }));
  const challenge = (await nextRaw())!.payload as Frame;
  const { serverProof, ...challengeFields } = challenge;
  const canonical = Buffer.from(durableRecoveryInternals.canonicalJson(challengeFields));
  if (serverProof !== hmac(authKey, "paperclip-runner-server-proof-v1", [canonical]).toString("hex")) throw new Error("controller proof mismatch");
  const clientProof = hmac(authKey, "paperclip-runner-client-proof-v1", [canonical, Buffer.from(String(serverProof))]).toString("hex");
  socket.send(JSON.stringify({ protocol: "paperclip.runner", version: challenge.selectedVersion, kind: "auth_response",
    payload: { credentialId, clientNonce: challenge.clientNonce, serverNonce: challenge.serverNonce, clientProof } }));
  const binding = digest("paperclip-runner-session-binding-v1", [canonical, Buffer.from(String(serverProof)), Buffer.from(clientProof)]);
  const sessionId = `sha256:${binding.toString("hex")}`;
  const aad = (direction: "client_to_core" | "core_to_client", counter: number) =>
    Buffer.from(`paperclip.runner.secure-frame.v1\0${sessionId}\0${direction}\0${counter}`);
  const toClient = hmac(authKey, "paperclip-runner-core-to-client-key-v1", [binding]);
  const toCore = hmac(authKey, "paperclip-runner-client-to-core-key-v1", [binding]);
  let receiveCounter = 0, sendCounter = 0;
  const received: Frame[] = [];
  const next = async (timeoutMs?: number): Promise<Frame | null> => {
    const frame = await nextRaw(timeoutMs);
    if (frame === null) return null;
    if (frame.counter !== receiveCounter) throw new Error("secure frame out of order");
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
  if (welcome?.kind !== "welcome") throw new Error("controller did not welcome the runner");
  const leaseToken = ((welcome.payload as Frame).connectionLeaseToken as string | null | undefined) ?? null;
  const send = (value: Frame) => {
    const cipher = createCipheriv("aes-256-gcm", toCore, nonce("P3C1", sendCounter));
    cipher.setAAD(aad("client_to_core", sendCounter));
    const ciphertext = Buffer.concat([cipher.update(JSON.stringify(value)), cipher.final(), cipher.getAuthTag()]);
    socket.send(JSON.stringify({ schema: "paperclip.runner.secure-frame.v1", counter: sendCounter, ciphertext: ciphertext.toString("hex") }));
    sendCounter += 1;
  };
  const nextCommand = async (timeoutMs?: number): Promise<Frame> => {
    for (;;) {
      const frame = await next(timeoutMs);
      if (frame === null) throw new Error("controller closed the connection");
      if (frame.kind === "command") return frame;
    }
  };
  return {
    received, leaseToken, send, next, nextCommand,
    answer(command, result) {
      const body = command.payload as { commandId: string; type?: string; commandType?: string; controllerSeq: number };
      send({ protocol: "paperclip.runner", version: 1, kind: "command_result",
        payload: { commandId: body.commandId, commandType: body.commandType ?? body.type, controllerSeq: body.controllerSeq, status: "completed", result } });
    },
    async sendEvent(who, sourceSeq, eventType, payload) {
      send({ protocol: "paperclip.runner", version: 1, kind: "event",
        runnerInstanceId: who.runnerInstanceId, environmentLeaseId: who.environmentLeaseId, runId: who.runId,
        normalizedSessionId: who.normalizedSessionId, turnId: who.turnId, itemId: who.itemId,
        payload: { sourceSeq, sourceEventId: `semantic-event-${sourceSeq}`, sourceInstanceId: who.runnerInstanceId, sourceKind: "runner",
          runId: who.runId, normalizedSessionId: who.normalizedSessionId, turnId: who.turnId, itemId: who.itemId, eventType,
          schema: "paperclip.prp.event.v1", schemaVersion: 1, priority: 0, emittedAt: "2026-12-15T07:00:00.000Z", payload } });
      for (;;) {
        const frame = await next();
        if (frame === null) throw new Error("controller closed the connection");
        // A replayed event is answered with the cursor it already reached, which can be past it.
        if (frame.kind === "ack" && ((frame.payload as { ackedSourceSeq?: number }).ackedSourceSeq ?? 0) >= sourceSeq) return;
      }
    },
    close: () => new Promise<void>(resolveClose => {
      if (socket.readyState === WebSocket.CLOSED) { resolveClose(); return; }
      socket.addEventListener("close", () => resolveClose(), { once: true });
      socket.close();
    }),
  };
}
