import {
  createCipheriv,
  createDecipheriv,
  createHash,
  createHmac,
} from "node:crypto";
import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { connect, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { resolve } from "node:path";

import { describe, expect, it } from "vitest";

import {
  DurablePrpControlPlane,
  captureLegacyDurablePrpCheckpoint,
  decodeDurablePrpCheckpoint,
  inspectDurablePrpCheckpointHeader,
  inspectStagedRunAttachmentHeader,
  type DurablePrpCheckpoint,
  type DurableRecoveryIdentity,
} from "../index.js";

// Fork: the checkpoint reader accepts a split completed-warm-transition-command part, so a later
// build may write that shape. These fork-only cases live here to keep the upstream test file as base.

const identity: DurableRecoveryIdentity = {
  runnerInstanceId: "runner-test-1",
  environmentLeaseId: "environment-test-1",
  runId: "00000000-0000-4000-8000-000000000001",
  normalizedSessionId: "session-test-1",
  turnId: "turn-test-1",
  itemId: "item-test-1",
};
const expectedRunnerVersion = "0.3.0";
const expectedRunnerDigest = `sha256:${"a".repeat(64)}`;

function domainDigest(domain: string, parts: readonly Buffer[]): Buffer {
  const digest = createHash("sha256")
    .update(domain)
    .update(Buffer.from([0]));
  for (const part of parts) {
    const length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(part.length));
    digest.update(length).update(part);
  }
  return digest.digest();
}

function domainHmac(
  key: Buffer,
  domain: string,
  parts: readonly Buffer[],
): Buffer {
  const digest = createHmac("sha256", key)
    .update(domain)
    .update(Buffer.from([0]));
  for (const part of parts) {
    const length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(part.length));
    digest.update(length).update(part);
  }
  return digest.digest();
}

function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (typeof value === "object" && value !== null) {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record)
      .sort()
      .map((key) => `${JSON.stringify(key)}:${canonicalJson(record[key])}`)
      .join(",")}}`;
  }
  return JSON.stringify(value);
}

function credentialMaterial(token: string): {
  credentialId: string;
  authKey: Buffer;
} {
  const bytes = Buffer.from(token);
  const authKey = domainDigest("paperclip-runner-auth-key-v1", [bytes]);
  return {
    credentialId: `sha256:${domainDigest("paperclip-runner-credential-id-v1", [bytes]).toString("hex")}`,
    authKey,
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

  next(timeoutMs: number | null = 2_000): Promise<Record<string, unknown> | null> {
    const queued = this.#frames.shift();
    if (queued !== undefined) return Promise.resolve(queued);
    return new Promise((resolveFrame, rejectFrame) => {
      const timer = timeoutMs === null ? undefined : setTimeout(
        () => rejectFrame(new Error("Server WebSocket frame timed out.")),
        timeoutMs,
      );
      this.#waiters.push((value) => {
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
      this.#publish(
        JSON.parse(payload.toString("utf8")) as Record<string, unknown>,
      );
    }
  }
}

async function upgradeSocket(url: string): Promise<{
  socket: Socket;
  reader: ServerFrameReader;
}> {
  const parsed = new URL(url);
  const socket = await new Promise<Socket>((resolveSocket, rejectSocket) => {
    const candidate = connect(Number(parsed.port), parsed.hostname);
    let response = Buffer.alloc(0);
    const onData = (chunk: Buffer): void => {
      response = Buffer.concat([response, chunk]);
      const boundary = response.indexOf("\r\n\r\n");
      if (boundary < 0) return;
      candidate.off("data", onData);
      const status = Number(
        response.toString("utf8").match(/^HTTP\/1\.1 (\d{3})/)?.[1],
      );
      if (status !== 101) {
        candidate.destroy();
        rejectSocket(new Error(`WebSocket upgrade returned ${String(status)}`));
      } else {
        resolveSocket(candidate);
      }
    };
    candidate.once("error", rejectSocket);
    candidate.once("connect", () => {
      candidate.write(
        [
          `GET ${parsed.pathname} HTTP/1.1`,
          `Host: ${parsed.host}`,
          "Upgrade: websocket",
          "Connection: Upgrade",
          "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==",
          "Sec-WebSocket-Version: 13",
          "\r\n",
        ].join("\r\n"),
      );
    });
    candidate.on("data", onData);
  });
  return { socket, reader: new ServerFrameReader(socket) };
}

function sendMaskedJson(socket: Socket, value: unknown): void {
  const payload = Buffer.from(JSON.stringify(value));
  const mask = Buffer.from([0x11, 0x22, 0x33, 0x44]);
  const header: number[] = [0x81];
  if (payload.length <= 125) {
    header.push(0x80 | payload.length);
  } else if (payload.length <= 0xffff) {
    header.push(0x80 | 126, payload.length >>> 8, payload.length & 0xff);
  } else {
    const length = Buffer.alloc(8);
    length.writeBigUInt64BE(BigInt(payload.length));
    header.push(0x80 | 127, ...length);
  }
  const masked = Buffer.from(payload);
  for (let index = 0; index < masked.length; index += 1) {
    masked[index] = masked[index]! ^ mask[index % mask.length]!;
  }
  socket.write(Buffer.concat([Buffer.from(header), mask, masked]));
}

interface AuthenticatedClient {
  socket: Socket;
  reader: ServerFrameReader;
  authKey: Buffer;
  sessionId: string;
  sendCounter: bigint;
  receiveCounter: bigint;
  leaseToken: string | null;
  welcome: Record<string, unknown>;
}

function authHello(
  credentialId: string,
  selectedIdentity: DurableRecoveryIdentity = identity,
): Record<string, unknown> {
  return {
    protocol: "paperclip.runner",
    version: 1,
    kind: "auth_hello",
    payload: {
      credentialId,
      clientNonce: "client-nonce-test",
      protocolMin: 1,
      protocolMax: 1,
      warmTransitionVersion: 1,
      recoveryCursorVersion: 1,
      resume: { ackedSourceSeq: 0, nextSourceEventSeq: 1 },
      ...selectedIdentity,
      runnerVersion: expectedRunnerVersion,
      runnerDigest: expectedRunnerDigest,
    },
  };
}

function secureNonce(prefix: "P3C1" | "P3S1", counter: bigint): Buffer {
  const nonce = Buffer.alloc(12);
  nonce.write(prefix, 0, "ascii");
  nonce.writeBigUInt64BE(counter, 4);
  return nonce;
}

function secureAad(
  client: AuthenticatedClient,
  direction: "client_to_core" | "core_to_client",
  counter: bigint,
): Buffer {
  return Buffer.from(
    `paperclip.runner.secure-frame.v1\0${client.sessionId}\0${direction}\0${counter}`,
  );
}

function sendSecure(
  client: AuthenticatedClient,
  value: Record<string, unknown>,
): void {
  const binding = Buffer.from(client.sessionId.slice("sha256:".length), "hex");
  const key = domainHmac(
    client.authKey,
    "paperclip-runner-client-to-core-key-v1",
    [binding],
  );
  const counter = client.sendCounter;
  const cipher = createCipheriv(
    "aes-256-gcm",
    key,
    secureNonce("P3C1", counter),
  );
  cipher.setAAD(secureAad(client, "client_to_core", counter));
  const encrypted = Buffer.concat([
    cipher.update(Buffer.from(JSON.stringify(value))),
    cipher.final(),
    cipher.getAuthTag(),
  ]);
  sendMaskedJson(client.socket, {
    schema: "paperclip.runner.secure-frame.v1",
    counter: Number(counter),
    ciphertext: encrypted.toString("hex"),
  });
  client.sendCounter += 1n;
}

async function receiveSecure(
  client: AuthenticatedClient,
  frameTimeoutMs: number | null = 2_000,
): Promise<Record<string, unknown> | null> {
  const frame = await client.reader.next(frameTimeoutMs);
  if (frame === null) return null;
  const counter = BigInt(frame.counter as number);
  expect(counter).toBe(client.receiveCounter);
  const binding = Buffer.from(client.sessionId.slice("sha256:".length), "hex");
  const key = domainHmac(
    client.authKey,
    "paperclip-runner-core-to-client-key-v1",
    [binding],
  );
  const sealed = Buffer.from(String(frame.ciphertext), "hex");
  const decipher = createDecipheriv(
    "aes-256-gcm",
    key,
    secureNonce("P3S1", counter),
  );
  decipher.setAAD(secureAad(client, "core_to_client", counter));
  decipher.setAuthTag(sealed.subarray(-16));
  const value = JSON.parse(
    Buffer.concat([
      decipher.update(sealed.subarray(0, -16)),
      decipher.final(),
    ]).toString("utf8"),
  ) as Record<string, unknown>;
  client.receiveCounter += 1n;
  return value;
}

async function authenticate(
  controlPlane: DurablePrpControlPlane,
  token: string,
  selectedIdentity: DurableRecoveryIdentity = identity,
  runnerDigest = expectedRunnerDigest,
  warmTransitionId?: string,
  withoutWarmCapability = false,
  protocolMax = 1,
  acknowledgedSourceSeq = 0,
  runnerVersion = expectedRunnerVersion,
): Promise<AuthenticatedClient | null> {
  const { socket, reader } = await upgradeSocket(controlPlane.connectUrl);
  const material = credentialMaterial(token);
  const hello = authHello(material.credentialId, selectedIdentity);
  (hello.payload as Record<string, unknown>).protocolMax = protocolMax;
  (hello.payload as Record<string, unknown>).resume = { ackedSourceSeq: acknowledgedSourceSeq, nextSourceEventSeq: acknowledgedSourceSeq + 1 };
  (hello.payload as Record<string, unknown>).runnerDigest = runnerDigest;
  (hello.payload as Record<string, unknown>).runnerVersion = runnerVersion;
  if (warmTransitionId !== undefined)
    (hello.payload as Record<string, unknown>).warmTransitionId =
      warmTransitionId;
  if (withoutWarmCapability)
    delete (hello.payload as Record<string, unknown>).warmTransitionVersion;
  sendMaskedJson(socket, hello);
  const challenge = await reader.next();
  if (challenge === null) return null;
  const challengePayload = challenge.payload as Record<string, unknown>;
  const serverProof = challengePayload.serverProof;
  if (typeof serverProof !== "string") throw new Error("Missing server proof.");
  const canonicalPayload = { ...challengePayload };
  delete canonicalPayload.serverProof;
  const canonicalChallenge = canonicalJson(canonicalPayload);
  const expectedServerProof = domainHmac(
    material.authKey,
    "paperclip-runner-server-proof-v1",
    [Buffer.from(canonicalChallenge)],
  ).toString("hex");
  expect(serverProof).toBe(expectedServerProof);
  const clientProof = domainHmac(
    material.authKey,
    "paperclip-runner-client-proof-v1",
    [Buffer.from(canonicalChallenge), Buffer.from(serverProof)],
  ).toString("hex");
  sendMaskedJson(socket, {
    protocol: "paperclip.runner",
    version: challengePayload.selectedVersion,
    kind: "auth_response",
    payload: {
      credentialId: material.credentialId,
      clientNonce: challengePayload.clientNonce,
      serverNonce: challengePayload.serverNonce,
      clientProof,
    },
  });
  const binding = domainDigest("paperclip-runner-session-binding-v1", [
    Buffer.from(canonicalChallenge),
    Buffer.from(serverProof),
    Buffer.from(clientProof),
  ]);
  const client: AuthenticatedClient = {
    socket,
    reader,
    authKey: material.authKey,
    sessionId: `sha256:${binding.toString("hex")}`,
    sendCounter: 0n,
    receiveCounter: 0n,
    leaseToken: null,
    welcome: {},
  };
  const welcome = await receiveSecure(client);
  if (welcome === null) return null;
  expect(welcome.kind).toBe("welcome");
  client.welcome = welcome;
  const leaseToken = (welcome.payload as Record<string, unknown>)
    .connectionLeaseToken;
  client.leaseToken = typeof leaseToken === "string" ? leaseToken : null;
  return client;
}

describe("DurablePrpControlPlane", () => {
  async function captureCompletedWarmTransitionCheckpoint(staged = false): Promise<{
    records: Map<string, string>;
    state: Record<string, unknown>;
  }> {
    const root = mkdtempSync(resolve(tmpdir(), "runner-completed-warm-part-"));
    const nextIdentity: DurableRecoveryIdentity = {
      ...identity,
      runId: "00000000-0000-4000-8000-000000000099",
      turnId: "turn-completed-warm-part",
      itemId: "item-completed-warm-part",
    };
    const options = {
      stateDirectory: resolve(root, "control-plane"),
      identity,
      expectedRunnerVersion,
      expectedRunnerDigest,
    };
    let core: DurablePrpControlPlane | undefined;
    let peer: AuthenticatedClient | null = null;
    let successor: AuthenticatedClient | null = null;
    try {
      core = new DurablePrpControlPlane(options);
      const template = { provider: { kind: "mock", run: "next" }, authorizedTools: {} };
      if (staged) core.stageRunAttachment(nextIdentity, template);
      await core.start();
      peer = await authenticate(core, core.issueBootstrapTicket());
      expect(peer).not.toBeNull();
      const oldToken = peer!.leaseToken!;
      const command = core.queueCommand(
        "run.attach",
        {
          ...template,
          paperclipNextAuthority: {
            identity: nextIdentity,
            connection: { mode: "connect", connectUrl: core.connectUrl },
          },
        },
        "command-completed-warm-attach",
        true,
      );
      await expect(receiveSecure(peer!)).resolves.toMatchObject({
        kind: "command",
        payload: { commandId: command.commandId },
      });
      const result = {
        commandId: command.commandId,
        commandType: command.type,
        controllerSeq: command.controllerSeq,
        status: "completed",
        result: { attached: true },
      };
      sendSecure(peer!, {
        protocol: "paperclip.runner",
        version: 1,
        kind: "command_result",
        payload: result,
      });
      const ack = await receiveSecure(peer!);
      const receipt = (ack!.payload as Record<string, unknown>)
        .warmTransition as Record<string, unknown>;
      const transitionId = receipt.transitionId as string;
      peer!.socket.destroy();
      peer = null;
      await core.stop();
      core = new DurablePrpControlPlane(options);
      let checkpoint!: DurablePrpCheckpoint;
      if (staged) core.setCheckpointPersistence(async saved => { checkpoint = saved; });
      await core.start();
      successor = await authenticate(
        core,
        oldToken,
        nextIdentity,
        expectedRunnerDigest,
        transitionId,
      );
      expect(successor).not.toBeNull();
      sendSecure(successor!, {
        protocol: "paperclip.runner",
        version: 1,
        kind: "warm_transition_activated",
        payload: { transitionId },
      });
      await expect(receiveSecure(successor!)).resolves.toMatchObject({
        kind: "warm_transition_activated_ack",
        payload: { transitionId },
      });
      const savedRoot = staged ? resolve(root, "snapshot") : root;
      if (staged) {
        await core.flushCheckpoint();
        checkpoint.restoreSessionDirectory(savedRoot);
      }
      const contents = readFileSync(resolve(savedRoot, "control-plane", "control-plane-state.json"), "utf8");
      const state = JSON.parse(contents) as Record<string, unknown>;
      expect(state.completedWarmTransition).toBeDefined();
      expect(state.warmTransition).toBeUndefined();
      const saved = staged ? checkpoint : captureLegacyDurablePrpCheckpoint(contents, nextIdentity);
      return {
        records: new Map(saved.records),
        state: { ...state, checkpointEventPolicy: "control-v1" },
      };
    } finally {
      peer?.socket.destroy();
      successor?.socket.destroy();
      await core?.stop();
      rmSync(root, { recursive: true, force: true });
    }
  }

  function splitCompletedWarmTransitionCheckpoint(
    records: ReadonlyMap<string, string>,
  ): Map<string, string> {
    const split = new Map(records);
    const header = JSON.parse(split.get("header")!) as {
      hasCompletedWarmTransitionCommandPart?: unknown;
      state: Record<string, unknown>;
    };
    const completed = header.state.completedWarmTransition as {
      receipt: unknown;
      command: unknown;
    };
    expect(completed.command).toBeDefined();
    expect(completed.receipt).toBeDefined();
    split.set(
      "completed-warm-transition-command",
      JSON.stringify(completed.command),
    );
    header.hasCompletedWarmTransitionCommandPart = true;
    header.state.completedWarmTransition = { receipt: completed.receipt };
    split.set("header", JSON.stringify(header));
    return split;
  }

  it("recognizes a completed staged attachment in both inline and split headers after restart", async () => {
    const { records, state } = await captureCompletedWarmTransitionCheckpoint(true);
    const split = splitCompletedWarmTransitionCheckpoint(records);
    const inline = JSON.parse(records.get("header")!);
    const header = JSON.parse(split.get("header")!);
    const { receipt } = header.state.completedWarmTransition;
    const wrongSource = structuredClone(header);
    wrongSource.state.stagedRunAttachment.sourceIdentity.turnId = "other-turn";
    const wrongTarget = structuredClone(header);
    wrongTarget.state.identity = header.state.stagedRunAttachment.sourceIdentity;
    const wrongCommand = structuredClone(header);
    wrongCommand.state.stagedRunAttachment.commandId = "other-attachment";
    const badReceipt = structuredClone(header);
    badReceipt.state.completedWarmTransition.receipt.resultDigest = "0".repeat(64);
    const duplicate = { ...inline, hasCompletedWarmTransitionCommandPart: true };
    const unflagged = structuredClone(header);
    delete unflagged.hasCompletedWarmTransitionCommandPart;

    // Start a fresh reader with only the saved headers, not the controller or its command records.
    const [original, separated, ...invalid] = JSON.parse(execFileSync(process.execPath, [
      "--import", "tsx", "--input-type=module", "--eval", `
        import { readFileSync } from "node:fs";
        import { inspectDurablePrpCheckpointHeader, inspectStagedRunAttachmentHeader } from "./src/index.ts";
        const headers = JSON.parse(readFileSync(0, "utf8"));
        process.stdout.write(JSON.stringify(headers.map(header => ({
          identity: inspectDurablePrpCheckpointHeader(header),
          staged: inspectStagedRunAttachmentHeader(header),
        }))));
      `,
    ], {
      cwd: new URL("../../", import.meta.url),
      input: JSON.stringify([
        inline, header, wrongCommand, wrongSource, wrongTarget, badReceipt, duplicate, unflagged,
        { ...header, hasCompletedWarmTransitionCommandPart: false },
      ].map(value => JSON.stringify(value))),
      encoding: "utf8",
    }));
    expect(original.identity).toEqual(state.identity);
    expect(original.staged).toEqual({
      phase: "completed", receipt, protocolIdentity: state.identity,
      attachment: state.stagedRunAttachment, runnerVersion: expectedRunnerVersion, runnerDigest: expectedRunnerDigest,
    });
    expect.soft(separated.identity, "inspectDurablePrpCheckpointHeader").toEqual(original.identity);
    expect.soft(separated.staged, "inspectStagedRunAttachmentHeader").toEqual(original.staged);
    expect(invalid).toHaveLength(7);
    for (const refused of invalid) expect.soft(refused).toEqual({ identity: null, staged: null });

    // After a runner upgrade both forms still name the conversation, and neither is staged evidence.
    for (const change of [{ runnerVersion: "0.4.0" }, { runnerDigest: "sha256:" + "b".repeat(64) }]) {
      for (const [form, saved] of [["inline", inline], ["split", header]] as const) {
        const upgraded = JSON.stringify({ ...saved, ...change });
        expect.soft(inspectDurablePrpCheckpointHeader(upgraded), form).toEqual(state.identity);
        expect.soft(inspectStagedRunAttachmentHeader(upgraded), form).toBeNull();
      }
    }

    // Header evidence cannot substitute for a missing or mismatched command at restore.
    expect([...decodeDurablePrpCheckpoint(split).records]).toEqual([...records]);
    split.delete("completed-warm-transition-command");
    expect(() => decodeDurablePrpCheckpoint(split)).toThrow("native_runner_checkpoint_incomplete");
    const command = inline.state.completedWarmTransition.command;
    command.payload.provider.run = "different";
    split.set("completed-warm-transition-command", JSON.stringify(command));
    expect(() => decodeDurablePrpCheckpoint(split)).toThrow("native_runner_checkpoint_invalid");
  });

  it("restores a split completed-warm-transition command part", async () => {
    const { records, state } = await captureCompletedWarmTransitionCheckpoint();
    const header = JSON.parse(records.get("header")!) as {
      hasCompletedWarmTransitionCommandPart?: unknown;
      state: Record<string, unknown>;
    };
    expect(header.hasCompletedWarmTransitionCommandPart).toBeUndefined();
    expect(header.state.completedWarmTransition).toMatchObject({
      receipt: expect.any(Object),
      command: expect.any(Object),
    });
    expect(records.has("completed-warm-transition-command")).toBe(false);

    const decoded = decodeDurablePrpCheckpoint(
      splitCompletedWarmTransitionCheckpoint(records),
    );
    expect([...decoded.records.entries()]).toEqual([...records.entries()]);
    const projection = mkdtempSync(
      resolve(tmpdir(), "runner-completed-warm-restore-"),
    );
    try {
      decoded.restoreSessionDirectory(projection);
      expect(
        JSON.parse(
          readFileSync(
            resolve(projection, "control-plane", "control-plane-state.json"),
            "utf8",
          ),
        ),
      ).toEqual(state);
    } finally {
      rmSync(projection, { recursive: true, force: true });
    }
  });

  it("refuses malformed completed-warm-transition command parts", async () => {
    const { records } = await captureCompletedWarmTransitionCheckpoint();
    const split = splitCompletedWarmTransitionCheckpoint(records);
    const withHeader = (
      mutate: (header: {
        hasCompletedWarmTransitionCommandPart?: unknown;
        state: Record<string, unknown>;
      }) => void,
    ): Map<string, string> => {
      const changed = new Map(split);
      const header = JSON.parse(changed.get("header")!) as {
        hasCompletedWarmTransitionCommandPart?: unknown;
        state: Record<string, unknown>;
      };
      mutate(header);
      changed.set("header", JSON.stringify(header));
      return changed;
    };
    const originalHeader = JSON.parse(records.get("header")!) as {
      state: Record<string, unknown>;
    };

    expect(() =>
      decodeDurablePrpCheckpoint(withHeader((header) => {
        header.hasCompletedWarmTransitionCommandPart = false;
      })),
    ).toThrow("native_runner_checkpoint_invalid");
    expect(() =>
      decodeDurablePrpCheckpoint(withHeader((header) => {
        header.hasCompletedWarmTransitionCommandPart = "true";
      })),
    ).toThrow("native_runner_checkpoint_invalid");
    expect(() =>
      decodeDurablePrpCheckpoint(withHeader((header) => {
        header.state.completedWarmTransition =
          originalHeader.state.completedWarmTransition;
      })),
    ).toThrow("native_runner_checkpoint_invalid");
    expect(() =>
      decodeDurablePrpCheckpoint(withHeader((header) => {
        delete header.state.completedWarmTransition;
      })),
    ).toThrow("native_runner_checkpoint_invalid");

    const missingPart = new Map(split);
    missingPart.delete("completed-warm-transition-command");
    expect(() => decodeDurablePrpCheckpoint(missingPart)).toThrow(
      "native_runner_checkpoint_incomplete",
    );
  });

  it("restores an old-shape completed-warm-transition header byte-identically", async () => {
    const { records, state } = await captureCompletedWarmTransitionCheckpoint();
    const decoded = decodeDurablePrpCheckpoint(records);
    expect([...decoded.records.entries()]).toEqual([...records.entries()]);
    const projection = mkdtempSync(
      resolve(tmpdir(), "runner-completed-warm-old-shape-"),
    );
    try {
      decoded.restoreSessionDirectory(projection);
      const restored = JSON.parse(
        readFileSync(
          resolve(projection, "control-plane", "control-plane-state.json"),
          "utf8",
        ),
      );
      expect(restored).toEqual(state);
    } finally {
      rmSync(projection, { recursive: true, force: true });
    }
  });
});
