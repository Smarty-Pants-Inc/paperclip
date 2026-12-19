// A Paperclip tool result larger than one PRP command must still answer its
// call. The live and recovery result paths settle it with a bounded,
// non-retryable error that never carries the result, and the tool is never
// dispatched again. Kept apart from durable-prp-control-plane.test.ts so that
// file stays as upstream ships it.
import { createCipheriv, createDecipheriv, createHash, createHmac } from "node:crypto";
import { chmodSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";

import { describe, expect, it, vi } from "vitest";

import { DurablePrpControlPlane, durableRecoveryInternals } from "./durable-prp-control-plane.js";
import type { DurableRecoveryIdentity } from "./prp-transport-types.js";

const identity: DurableRecoveryIdentity = {
  runnerInstanceId: "runner-oversized-result",
  environmentLeaseId: "environment-oversized-result",
  runId: "00000000-0000-4000-8000-000000000124",
  normalizedSessionId: "session-oversized-result",
  turnId: "turn-oversized-result",
  itemId: "item-oversized-result",
};
const expectedRunnerVersion = "0.3.0";
const expectedRunnerDigest = `sha256:${"a".repeat(64)}`;

// Over one PRP command (maxCommandBytes, 522,240 bytes with its envelope).
const marker = "PRIVATE-OVERSIZED-RESULT-";
const oversizedResult = () => ({ z: "λ", privateContent: marker.repeat(Math.ceil(600_000 / marker.length)), a: 1 });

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
async function connectRunner(core: DurablePrpControlPlane, token: string, acknowledgedSourceSeq = 0, origin = identity): Promise<Runner> {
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
    credentialId, clientNonce: "client-nonce-oversized-result", protocolMin: 1, protocolMax: 1,
    warmTransitionVersion: 1, recoveryCursorVersion: 1,
    resume: { ackedSourceSeq: acknowledgedSourceSeq, nextSourceEventSeq: acknowledgedSourceSeq + 1 },
    ...origin, runnerVersion: expectedRunnerVersion, runnerDigest: expectedRunnerDigest,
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

function semanticInputEvent(sourceSeq = 1): Frame {
  const input = {};
  return {
    protocol: "paperclip.runner", version: 1, kind: "event",
    runnerInstanceId: identity.runnerInstanceId, environmentLeaseId: identity.environmentLeaseId,
    runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId,
    payload: {
      sourceSeq, sourceEventId: `semantic-event-${sourceSeq}`, sourceInstanceId: identity.runnerInstanceId, sourceKind: "runner",
      runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId,
      eventType: "semantic_tool.input", schema: "paperclip.prp.event.v1", schemaVersion: 1, priority: 0,
      emittedAt: "2026-12-11T10:08:01.785Z",
      payload: { semantic_tool: {
        schema: "paperclip.prp.semantic_tool.v1", schemaVersion: 1, phase: "input",
        callId: "call-oversized", operationId: "list_agents",
        correlation: { runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, turnId: identity.turnId, itemId: identity.itemId },
        idempotencyKey: null,
        content: {
          digest: `sha256:${createHash("sha256").update(durableRecoveryInternals.canonicalJson(input)).digest("hex")}`,
          redactionDisposition: "digest_only", references: [],
        },
        input,
      } },
    },
  };
}

/** The runner accepts the result, as runnerd does, and the controller records it. */
async function acceptResult(core: DurablePrpControlPlane, runner: Runner, command: Frame): Promise<void> {
  const payload = command.payload as Frame;
  runner.send({ protocol: "paperclip.runner", version: 1, kind: "command_result", payload: {
    commandId: payload.commandId, commandType: payload.type, controllerSeq: payload.controllerSeq,
    status: "completed", result: { status: "delivered", callId: (payload.payload as Frame).callId },
  } });
  await vi.waitFor(() => expect(core.commandOutcome(String(payload.commandId))?.status).toBe("completed"));
}

function expectBoundedErrorResult(command: Frame | null, custody: boolean): void {
  // Before the fix the controller sent nothing and closed the connection
  // (null here); the provider then waited on its own 300 s transport timer.
  expect(command).toMatchObject({ kind: "command", payload: { type: "semantic_tool.result", payload: {
    callId: "call-oversized", operationId: "list_agents", isError: true,
    result: { error: { code: "semantic_tool_result_too_large", retryable: false } },
  } } });
  const result = ((command!.payload as Frame).payload as Frame).result as { error: Record<string, unknown> };
  expect(Object.keys(result)).toEqual(["error"]);
  expect(Object.keys(result.error).sort()).toEqual(["code", "message", "retryable"]);
  expect(result.error.message).toMatch(/^list_agents completed, but its result is larger than one tool result can carry/);
  expect(Buffer.byteLength(JSON.stringify(command))).toBeLessThan(4_096);
  const bytes = Buffer.from(JSON.stringify(oversizedResult()));
  const payload = (command!.payload as Frame).payload as Frame;
  if (custody) expect(payload.originalNotReturned).toEqual({
    bytes: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex"),
  });
  else expect(payload).not.toHaveProperty("originalNotReturned");
}

function expectNoContent(core: DurablePrpControlPlane, runner: Runner): void {
  for (const text of [
    JSON.stringify(core.store.state),
    JSON.stringify(core.semanticToolSettlementDiagnostics()),
    JSON.stringify(runner.received),
  ]) {
    expect(text).not.toContain(marker);
    expect(text).not.toContain("privateContent");
  }
}

describe("semantic tool output custody", () => {
  it.each([true, false])("binds the exact original input before first dispatch; projection succeeds: %s", async allowed => {
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-projection-"));
    const seen: unknown[] = [];
    let dispatches = 0;
    const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest,
      requireToolOutputAdmissions: true,
      onSemanticToolInput: async () => { dispatches++; return { result: { ok:true } }; },
    });
    core.setCheckpointPersistence(async checkpoint => {
      for (const admission of checkpoint.toolOutputAdmissions ?? []) {
        expect(checkpoint.changedRecords.has("event:1")).toBe(true);
        expect(dispatches).toBe(0);
        seen.push(admission);
        if (!allowed) throw new Error("projection_refused");
      }
    }, {toolOutputAdmissions:true});
    let peer: Runner | undefined;
    try {
      await core.start();
      peer = await connectRunner(core, core.issueBootstrapTicket());
      const frame = semanticInputEvent();
      const semantic = (frame.payload as {payload:{semantic_tool:unknown}}).payload.semantic_tool;
      peer.send(frame);
      const command = await peer.nextCommand();
      expect(seen).toEqual([{ runId:identity.runId, runnerInstanceId:identity.runnerInstanceId, normalizedSessionId:identity.normalizedSessionId,
        turnId:identity.turnId, itemId:identity.itemId, callId:"call-oversized", operationId:"list_agents", sourceEventId:"semantic-event-1",
        inputDigest:createHash("sha256").update("{}").digest("hex"),
        inputEventSha256:createHash("sha256").update(durableRecoveryInternals.canonicalJson(semantic)).digest("hex") }]);
      expect(dispatches).toBe(allowed ? 1 : 0);
      if (!allowed) {
        expect(command).toBeNull();
        expect(peer.received.some(frame => frame.kind === "ack")).toBe(false);
      } else {
        await acceptResult(core,peer,command!);
        peer.send(frame);
        await vi.waitFor(()=>expect(core.store.state.replayDeliveries).toBe(1));
        expect(seen).toHaveLength(1);
        expect(dispatches).toBe(1);
      }
    } finally { peer?.close(); await core.stop(); rmSync(root,{recursive:true,force:true}); }
  });

  it("a checkpoint writer's capability alone never opts another transport in", async () => {
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-unrelated-provider-"));
    const projections: unknown[] = [];
    const core = new DurablePrpControlPlane({ stateDirectory:root, identity, expectedRunnerVersion, expectedRunnerDigest,
      onSemanticToolInput:async()=>({result:{ok:true}}) });
    core.setCheckpointPersistence(async saved => { projections.push(...saved.toolOutputAdmissions ?? []); }, {toolOutputAdmissions:true});
    let peer: Runner | undefined;
    try {
      await core.start();
      peer = await connectRunner(core,core.issueBootstrapTicket());
      peer.send(semanticInputEvent());
      await acceptResult(core,peer,(await peer.nextCommand())!);
      expect(projections).toEqual([]);
    } finally { peer?.close(); await core.stop(); rmSync(root,{recursive:true,force:true}); }
  });

  it("does not dispatch a custody-enabled turn if the server omitted persistence", async () => {
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-no-projection-"));
    let calls = 0;
    const core = new DurablePrpControlPlane({stateDirectory:root,identity,expectedRunnerVersion,expectedRunnerDigest,
      requireToolOutputAdmissions:true, onSemanticToolInput:async()=>{calls++;return {result:{}};}});
    let peer: Runner | undefined;
    try {
      await core.start();
      peer = await connectRunner(core,core.issueBootstrapTicket());
      peer.send(semanticInputEvent());
      expect(await peer.nextCommand()).toBeNull();
      expect(calls).toBe(0);
    } finally { peer?.close(); await core.stop(); rmSync(root,{recursive:true,force:true}); }
  });

  it.each([false, true])("requires the controller's committed pin and original bytes before cold reuse (group reader: %s)", async group => {
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-custody-pin-"));
    const outputs = resolve(root, "trace-custody/tool-outputs-v1");
    if (group) {
      mkdirSync(outputs, {recursive:true,mode:0o700});
      chmodSync(outputs,0o2750);
    }
    const original = { z: "δ".repeat(1100), a: true };
    const originalBytes = Buffer.from(JSON.stringify(original));
    const serde = Buffer.from(JSON.stringify({ a: true, z: original.z }));
    const runnerDigest = { serdeBytes: serde.length, serdeSha256: createHash("sha256").update(serde).digest("hex") };
    const before = { home: process.env.PAPERCLIP_HOME, enabled: process.env.PAPERCLIP_TOOL_OUTPUT_CUSTODY };
    process.env.PAPERCLIP_HOME = root;
    process.env.PAPERCLIP_TOOL_OUTPUT_CUSTODY = "1";
    const core = new DurablePrpControlPlane({ stateDirectory: resolve(root, "plane"), identity, expectedRunnerVersion, expectedRunnerDigest,
      requireToolOutputAdmissions:true, onSemanticToolInput: async () => ({ result: original }) });
    let started!: () => void, release!: () => void;
    const writing = new Promise<void>(resolve => { started = resolve; });
    const released = new Promise<void>(resolve => { release = resolve; });
    core.setCheckpointPersistence(async checkpoint => {
      const text = checkpoint.records.get("command:1");
      if (text && JSON.parse(text).status === "failed") {
        started(); await released;
        writeFileSync(resolve(root, "stored.json"), text, {mode:0o600});
      }
    }, {toolOutputAdmissions:true});
    let runner: Runner | undefined;
    try {
      await core.start();
      runner = await connectRunner(core, core.issueBootstrapTicket());
      runner.send(semanticInputEvent());
      const command = (await runner.nextCommand())!.payload as Frame;
      runner.send({ protocol: "paperclip.runner", version: 1, kind: "command_result", payload: {
        commandId: command.commandId, commandType: command.type, controllerSeq: command.controllerSeq,
        status: "failed", result: { code: "command_execution_failed", classification: "tool_output_custody_write_failed",
          message: "tool_output_custody_write_failed", runnerDigest, custodyKind: "inline_result", disposition: "delivered" },
      } });
      await writing;
      expect(core.semanticToolResultsHeld?.(identity.runId) ?? false).toBe(false);
      const dir = resolve(root, "trace-custody/tool-outputs-v1", createHash("sha256").update(identity.normalizedSessionId).digest("hex"), identity.runId);
      const ledger = () => readFileSync(resolve(dir, "manifest-controller.jsonl"), "utf8").trim().split("\n").map(line => JSON.parse(line));
      expect(ledger().map(line => line.state)).toEqual(["staging", "staged"]);
      release(); await core.flushCheckpoint();
      const pinned = JSON.parse(readFileSync(resolve(root, "stored.json"), "utf8"));
      const event = semanticInputEvent().payload as {payload: {semantic_tool: unknown}};
      const inputEventSha256 = createHash("sha256").update(durableRecoveryInternals.canonicalJson(event.payload.semantic_tool)).digest("hex");
      expect(pinned.status).toBe("failed");
      expect(pinned.payload.result).toEqual(original);
      expect(pinned.toolOutputHold).toMatchObject({ failure: "local_writer", runId: identity.runId, commandId: command.commandId,
        inputEventSha256, representation: "js_json_stringify_v1", runnerDigest, bodyBytes: originalBytes.length,
        bodySha256: createHash("sha256").update(originalBytes).digest("hex") });
      expect(statSync(resolve(root,"trace-custody")).mode & 0o7777).toBe(0o700);
      // A setgid directory with the wrong group is not a custody-reader grant.
      const shared = group && statSync(outputs).gid === 2701;
      for (const path of [dir, resolve(dir,"pending"), resolve(dir,"manifest-controller.jsonl"),resolve(dir,pinned.toolOutputHold.pendingPath)]) {
        const st = statSync(path);
        expect(st.mode & 0o7777).toBe(st.isDirectory() ? (shared ? 0o2750 : 0o700) : (shared ? 0o640 : 0o600));
        if (shared) expect(st.gid).toBe(2701);
      }
      const record = JSON.parse(readFileSync(resolve(dir,pinned.toolOutputHold.pendingPath),"utf8"));
      expect(Buffer.from(record.body,"base64").equals(originalBytes)).toBe(true);
      expect(record.inputEventSha256).toBe(inputEventSha256);
      expect(record).toMatchObject({ kind: "inline_result", disposition: "delivered" });
      const manifest = ledger();
      expect(manifest[0].inputEventSha256).toBe(inputEventSha256);
      expect(manifest[0].identity).not.toHaveProperty("inputEventSha256");
      expect(manifest.map(line=>line.state)).toEqual(["staging","staged","pinned"]);
      expect(manifest.every(line=>line.intentId===pinned.toolOutputHold.intentId)).toBe(true);
      expect(core.semanticToolResultsHeld(identity.runId)).toBe(true);
      expect(core.semanticToolResultsHeld("another-run")).toBe(false);
      expect(core.semanticToolResultsSettled()).toBe(false);

      // A cold successor has its own authority and no access to A's bearer.
      const next = { ...identity, runId: "00000000-0000-4000-8000-000000000125", runnerInstanceId: "next-runner" };
      const successor = new DurablePrpControlPlane({ stateDirectory: resolve(root, "next"), identity: next, expectedRunnerVersion, expectedRunnerDigest, requireToolOutputAdmissions:true });
      successor.setCheckpointPersistence(async cp => writeFileSync(resolve(root, "next-header"), cp.records.get("header")!), {toolOutputAdmissions:true});
      let peer: Runner | undefined;
      try {
        await successor.start();
        peer = await connectRunner(successor, successor.issueBootstrapTicket(), 0, next);
        const expiry = { runId: identity.runId, commandId: command.commandId, sourceEventId: pinned.payload.sourceEventId,
          callId: pinned.payload.callId, operationId: pinned.payload.operationId, disposition: "expired_after_hold" };
        const attach = async (entries: Frame[], status = "completed") => {
          const sent = successor.queueCommand("run.attach", {}, undefined, true);
          const wire = (await peer!.nextCommand())!.payload as Frame;
          expect(wire.commandId).toBe(sent.commandId);
          peer!.send({protocol:"paperclip.runner",version:1,kind:"command_result",payload:{
            commandId: sent.commandId, commandType: sent.type, controllerSeq: sent.controllerSeq,
            status, result:{expiredAfterHold:entries},
          }});
          await vi.waitFor(() => expect(successor.commandOutcome(sent.commandId)?.status).toBe(status));
          await successor.flushCheckpoint();
        };
        await attach([expiry], "failed");
        await attach([{ ...expiry, sourceEventId: "different" }]);
        expect(ledger()).toEqual(manifest);
        await attach([expiry, expiry]);
        const disposition = ledger().slice(manifest.length);
        expect(disposition).toHaveLength(1);
        expect(disposition[0]).toEqual({state:"disposition",intentId:pinned.toolOutputHold.intentId,
          runId:identity.runId,commandId:command.commandId,admissionKeySha256:pinned.toolOutputHold.admissionKeySha256,
          disposition:"expired_after_hold",at:expect.any(String)});
        expect(core.semanticToolResultsHeld(identity.runId)).toBe(true);
        expect(core.semanticToolResultsSettled()).toBe(false);
      } finally { peer?.close(); await successor.stop(); }
    } finally {
      release(); runner?.close(); await core.stop();
      if (before.home === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME=before.home;
      if (before.enabled === undefined) delete process.env.PAPERCLIP_TOOL_OUTPUT_CUSTODY; else process.env.PAPERCLIP_TOOL_OUTPUT_CUSTODY=before.enabled;
      rmSync(root,{ recursive:true, force:true });
    }
  });
});

describe("oversized semantic tool result", () => {
  it.each([false,true])("answers the live call with a bounded error, without its content or a redispatch (custody %s)", async custody => {
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-oversized-live-"));
    const dispatch = vi.fn(async () => ({ result: oversizedResult() }));
    const recover = vi.fn(async () => ({ result: oversizedResult() }));
    const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest,
      requireToolOutputAdmissions:custody, onSemanticToolInput: dispatch, recoverSemanticToolInput: recover });
    if (custody) core.setCheckpointPersistence(async cp => {
      writeFileSync(resolve(root,"checkpoint.json"),JSON.stringify([...cp.records]));
    },{toolOutputAdmissions:true});
    let runner: Runner | undefined;
    try {
      await core.start();
      runner = await connectRunner(core, core.issueBootstrapTicket());
      runner.send(semanticInputEvent());
      const command = await runner.nextCommand();
      expectBoundedErrorResult(command,custody);
      expect(core.store.state.commands).toHaveLength(1);
      expect(core.semanticToolSettlementDiagnostics()).toMatchObject({ persistenceFailed: false, failures: [] });
      // The runner stays connected; the error ends only this call.
      expect(core.activeRunnerConnectionCount()).toBe(1);
      await acceptResult(core, runner, command!);
      expect(core.semanticToolResultsSettled()).toBe(true);
      expect(core.semanticToolSettlementDiagnostics()).toMatchObject({ persistenceFailed: false, failures: [], pending: [] });
      // The tool already ran: neither recovery nor dispatch asks for it again.
      await core.recoverPendingSemanticInputs();
      expect(dispatch).toHaveBeenCalledOnce();
      expect(recover).not.toHaveBeenCalled();
      expect(core.store.state.commands).toHaveLength(1);
      expectNoContent(core, runner);
    } finally {
      runner?.close();
      await core.stop();
      rmSync(root, { recursive: true, force: true });
    }
  });

  it.each([false,true])("answers a recovered call with a bounded error, without its content or a redispatch (custody %s)", async custody => {
    const root = mkdtempSync(resolve(tmpdir(), "paperclip-oversized-recovery-"));
    const options = { stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest };
    // The first controller admits the call; it is replaced before the call returns.
    const original = new DurablePrpControlPlane({ ...options, onSemanticToolInput: () => new Promise(() => undefined) });
    await original.start();
    const first = await connectRunner(original, original.issueBootstrapTicket());
    first.send(semanticInputEvent());
    expect(await first.next()).toMatchObject({ kind: "ack" });
    await original.stop();
    await original.drainPendingConnectionProcessing();
    original.retireSemanticToolCallbacks();
    first.close();

    const redispatch = vi.fn(async () => ({ result: { ok: true } }));
    const recover = vi.fn(async () => ({ result: oversizedResult() }));
    const replacement = new DurablePrpControlPlane({ ...options, requireToolOutputAdmissions:custody, onSemanticToolInput: redispatch, recoverSemanticToolInput: recover });
    if (custody) replacement.setCheckpointPersistence(async cp => {
      writeFileSync(resolve(root,"checkpoint.json"),JSON.stringify([...cp.records]));
    },{toolOutputAdmissions:true});
    let runner: Runner | undefined;
    try {
      await replacement.start();
      runner = await connectRunner(replacement, first.leaseToken!, 1);
      // Before the fix this pass threw command_payload_too_large and left the call unanswered.
      await replacement.recoverPendingSemanticInputs();
      expect(recover).toHaveBeenCalledOnce();
      const command = await runner.nextCommand();
      expectBoundedErrorResult(command,custody);
      await acceptResult(replacement, runner, command!);
      expect(replacement.semanticToolResultsSettled()).toBe(true);
      await replacement.recoverPendingSemanticInputs();
      expect(recover).toHaveBeenCalledOnce();
      expect(redispatch).not.toHaveBeenCalled();
      expect(replacement.store.state.commands).toHaveLength(1);
      expectNoContent(replacement, runner);
    } finally {
      runner?.close();
      await replacement.stop();
      rmSync(root, { recursive: true, force: true });
    }
  });
});
