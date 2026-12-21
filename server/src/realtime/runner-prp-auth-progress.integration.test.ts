// Black-box integration for the PRP sign-in stage reported by the real control
// plane over a real WebSocket wire. The stage may name a frame only after that
// frame was actually dispatched, never while it is still queued behind the
// durable checkpoint write or after a disconnect dropped it.
import { createHash, createHmac, randomUUID } from "node:crypto";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { resolve } from "node:path";
import { WebSocket, WebSocketServer } from "ws";
import { describe, expect, it } from "vitest";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { connectRunnerPrpIngress, WsJsonWireConnection } from "./runner-prp-outbound.js";

const identity = {
  runnerInstanceId: "runner-auth-progress",
  environmentLeaseId: "lease-auth-progress",
  runId: "00000000-0000-4000-8000-000000000481",
  normalizedSessionId: "session-auth-progress",
  turnId: "turn-auth-progress",
  itemId: "item-auth-progress",
};
interface AuthProgressAttachment {
  isAuthenticated(): boolean;
  authProgress?(): { stage: string | null } | undefined;
}

const expectedRunnerVersion = "0.3.0";
const expectedRunnerDigest = `sha256:${"a".repeat(64)}`;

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
function canonicalJson(value: unknown): string {
  if (value === null || typeof value !== "object") return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  const object = value as Record<string, unknown>;
  return `{${Object.keys(object).sort().map(key => `${JSON.stringify(key)}:${canonicalJson(object[key])}`).join(",")}}`;
}

function helloFor(ticket: string) {
  const credential = Buffer.from(ticket);
  const authKey = digest("paperclip-runner-auth-key-v1", [credential]);
  const credentialId = `sha256:${digest("paperclip-runner-credential-id-v1", [credential]).toString("hex")}`;
  return {
    authKey,
    credentialId,
    frame: {
      protocol: "paperclip.runner", version: 1, kind: "auth_hello",
      payload: {
        credentialId, clientNonce: "client-nonce-auth-progress", protocolMin: 1, protocolMax: 1,
        warmTransitionVersion: 1, recoveryCursorVersion: 1,
        resume: { ackedSourceSeq: 0, nextSourceEventSeq: 1 },
        ...identity, runnerVersion: expectedRunnerVersion, runnerDigest: expectedRunnerDigest,
      },
    },
  };
}

async function waitForCondition(condition: () => boolean, label: string, timeoutMs = 5_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!condition()) {
    if (Date.now() >= deadline) throw new Error(`timed out waiting for ${label}`);
    await new Promise(resolve => setTimeout(resolve, 5));
  }
}

async function openFixture(persist: (checkpoint: unknown) => Promise<void>) {
  const root = mkdtempSync(resolve(tmpdir(), "prp-auth-progress-"));
  const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest });
  const ticket = core.issueBootstrapTicket(60_000);
  core.setCheckpointPersistence(persist as never);
  const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
  await new Promise<void>(resolveOpen => server.once("listening", () => resolveOpen()));
  let attachment: AuthProgressAttachment | null = null;
  server.on("connection", (socket) => {
    attachment = core.attachWireConnection(new WsJsonWireConnection(socket));
  });
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("fixture server missing address");
  const client = new WebSocket(`ws://127.0.0.1:${address.port}`);
  await new Promise<void>((resolveOpen, rejectOpen) => {
    client.once("open", () => resolveOpen());
    client.once("error", rejectOpen);
  });
  await waitForCondition(() => attachment !== null, "server attachment");
  const close = async () => {
    client.terminate();
    await new Promise<void>(resolveClose => server.close(() => resolveClose()));
    await core.stop().catch(() => undefined);
    rmSync(root, { recursive: true, force: true });
  };
  return { core, ticket, client, attachment: attachment!, close };
}

function nextMessage(client: WebSocket, timeoutMs = 5_000): Promise<Record<string, unknown>> {
  return new Promise((resolveMessage, rejectMessage) => {
    const timer = setTimeout(() => rejectMessage(new Error("frame timed out")), timeoutMs);
    client.once("message", (data) => {
      clearTimeout(timer);
      resolveMessage(JSON.parse(String(data)) as Record<string, unknown>);
    });
    client.once("close", () => {
      clearTimeout(timer);
      rejectMessage(new Error("connection closed before frame"));
    });
  });
}

function send(client: WebSocket, value: unknown): void {
  client.send(JSON.stringify(value));
}

describe("PRP sign-in progress over the real wire", () => {
  it("does not claim challenge_sent when the peer disconnects before the queued challenge is dispatched", async () => {
    let releaseFirst!: () => void;
    const firstGate = new Promise<void>(resolveGate => { releaseFirst = resolveGate; });
    let firstPersistStarted!: () => void;
    const persistStarted = new Promise<void>(resolveStarted => { firstPersistStarted = resolveStarted; });
    let persistCalls = 0;
    const fixture = await openFixture(async () => {
      persistCalls += 1;
      if (persistCalls === 1) {
        firstPersistStarted();
        await firstGate;
      }
    });
    try {
      const hello = helloFor(fixture.ticket);
      send(fixture.client, hello.frame);
      await persistStarted;
      expect(fixture.attachment.authProgress!()?.stage).toBe("auth_hello_received");
      fixture.client.terminate();
      await waitForCondition(() => !fixture.attachment.isAuthenticated() && fixture.client.readyState === WebSocket.CLOSED, "client close");
      await new Promise(resolveTick => setTimeout(resolveTick, 50));
      expect(fixture.attachment.authProgress!()?.stage).toBe("auth_hello_received");
      releaseFirst();
      await new Promise(resolveTick => setTimeout(resolveTick, 50));
      expect(fixture.attachment.authProgress!()?.stage).toBe("auth_hello_received");
    } finally {
      releaseFirst();
      await fixture.close();
    }
  }, 30_000);

  it("does not claim welcome_sent when the peer disconnects while the welcome waits behind the checkpoint write", async () => {
    let releaseSecond!: () => void;
    const secondGate = new Promise<void>(resolveGate => { releaseSecond = resolveGate; });
    let secondPersistStarted!: () => void;
    const secondStarted = new Promise<void>(resolveStarted => { secondPersistStarted = resolveStarted; });
    let persistCalls = 0;
    const fixture = await openFixture(async () => {
      persistCalls += 1;
      if (persistCalls === 2) {
        secondPersistStarted();
        await secondGate;
      }
    });
    try {
      const hello = helloFor(fixture.ticket);
      const challengePromise = nextMessage(fixture.client);
      send(fixture.client, hello.frame);
      const challenge = (await challengePromise).payload as Record<string, unknown>;
      const { serverProof, ...challengeFields } = challenge;
      const canonical = Buffer.from(canonicalJson(challengeFields));
      const clientProof = hmac(hello.authKey, "paperclip-runner-client-proof-v1", [canonical, Buffer.from(String(serverProof))]).toString("hex");
      const authResponse = {
        protocol: "paperclip.runner", version: challenge.selectedVersion, kind: "auth_response",
        payload: {
          credentialId: hello.credentialId, clientNonce: challenge.clientNonce,
          serverNonce: challenge.serverNonce, clientProof,
        },
      };
      send(fixture.client, authResponse);
      await secondStarted;
      expect(fixture.attachment.authProgress!()?.stage).toBe("auth_response_received");
      fixture.client.terminate();
      await waitForCondition(() => fixture.client.readyState === WebSocket.CLOSED, "client close");
      await new Promise(resolveTick => setTimeout(resolveTick, 50));
      expect(fixture.attachment.authProgress!()?.stage).toBe("auth_response_received");
      releaseSecond();
      await new Promise(resolveTick => setTimeout(resolveTick, 50));
      expect(fixture.attachment.authProgress!()?.stage).toBe("auth_response_received");
    } finally {
      releaseSecond();
      await fixture.close();
    }
  }, 30_000);

  it("reports welcome_sent, not auth_response_received, when reconnects are exhausted after the welcome was dispatched", async () => {
    const root = mkdtempSync(resolve(tmpdir(), "prp-auth-exhausted-"));
    const core = new DurablePrpControlPlane({ stateDirectory: root, identity, expectedRunnerVersion, expectedRunnerDigest });
    const ticket = core.issueBootstrapTicket(60_000);
    let releaseWelcomePersist!: () => void;
    const welcomePersistGate = new Promise<void>(resolveGate => { releaseWelcomePersist = resolveGate; });
    let welcomePersistStarted!: () => void;
    const welcomePersist = new Promise<void>(resolveStarted => { welcomePersistStarted = resolveStarted; });
    let persistCalls = 0;
    core.setCheckpointPersistence(async () => {
      persistCalls += 1;
      if (persistCalls === 2) {
        welcomePersistStarted();
        await welcomePersistGate;
      }
    });
    const server = new WebSocketServer({ host: "127.0.0.1", port: 0 });
    await new Promise<void>(resolveOpen => server.once("listening", () => resolveOpen()));
    const activeSockets = new Set<WebSocket>();
    let connectionCount = 0;
    let resolveWelcomeReceived!: () => void;
    const welcomeReceived = new Promise<void>(resolveFrame => { resolveWelcomeReceived = resolveFrame; });
    server.on("connection", (socket) => {
      activeSockets.add(socket);
      socket.once("close", () => activeSockets.delete(socket));
      connectionCount += 1;
      if (connectionCount > 1) return;
      const hello = helloFor(ticket);
      let authResponseSent = false;
      socket.on("message", (data) => {
        const frame = JSON.parse(String(data)) as Record<string, unknown>;
        if (frame.kind === "auth_challenge") {
          const challenge = frame.payload as Record<string, unknown>;
          const { serverProof, ...challengeFields } = challenge;
          const canonical = Buffer.from(canonicalJson(challengeFields));
          const clientProof = hmac(hello.authKey, "paperclip-runner-client-proof-v1", [canonical, Buffer.from(String(serverProof))]).toString("hex");
          authResponseSent = true;
          socket.send(JSON.stringify({
            protocol: "paperclip.runner", version: challenge.selectedVersion, kind: "auth_response",
            payload: {
              credentialId: hello.credentialId, clientNonce: challenge.clientNonce,
              serverNonce: challenge.serverNonce, clientProof,
            },
          }));
          return;
        }
        if (authResponseSent) {
          authResponseSent = false;
          resolveWelcomeReceived();
        }
      });
      socket.send(JSON.stringify(hello.frame));
    });
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("exhausted fixture server missing address");
    let authenticated!: () => void;
    const authenticatedOnce = new Promise<void>(resolveAuthenticated => { authenticated = resolveAuthenticated; });
    const endpoint = {
      kind: "ssh_loopback_websocket" as const,
      websocketUrl: `ws://127.0.0.1:${address.port}`,
      secretHeaders: [],
      generation: "generation-auth-exhausted",
      refresh: async () => endpoint,
      close: async () => undefined,
    };
    const handle = connectRunnerPrpIngress({
      authority: core,
      endpoint,
      startupDeadlineMs: 5_000,
      recoveryGraceMs: 500,
      random: () => 0,
      onStateChange: (state) => { if (state === "authenticated") authenticated(); },
    });
    try {
      await authenticatedOnce;
      await welcomePersist;
      releaseWelcomePersist();
      await welcomeReceived;
      for (const socket of activeSockets) socket.close(1000);
      await expect(handle.failure).rejects.toMatchObject({
        signInProgress: { stage: "welcome_sent", outcome: "deadline" },
      });
    } finally {
      releaseWelcomePersist();
      await handle.close().catch(() => undefined);
      for (const socket of activeSockets) socket.terminate();
      await new Promise<void>(resolveClose => server.close(() => resolveClose()));
      await core.stop().catch(() => undefined);
      rmSync(root, { recursive: true, force: true });
    }
  }, 30_000);

});
