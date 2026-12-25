import { createHash, randomBytes } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:net";
import { request as httpRequest } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import type { DurablePrpCheckpoint, DurablePrpControlPlane, PrpWireConnection, RunnerProcessHandle, TransportCloseReason } from "../control-plane/durable-prp-control-plane.js";
import { createCapabilityRunnerdCodexTransport, readRunnerdArtifactBinding } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";
import { createPrivateHostControlFixture } from "../../test/support/private-host-control.js";
import { CodexAppServerDriver } from "../drivers/codex/codex-app-server-driver.js";
import { createCodexTaskEnvelope } from "../contracts/codex.js";
import type { PersistedHarnessSession } from "../contracts/harness-driver.js";

const digest = (value: string) => createHash("sha256").update(value).digest("hex");
const read = async (path: string) => JSON.parse(await readFile(path, "utf8"));
const parkId = (source: Record<string, unknown>) =>
  `park_${digest(JSON.stringify(Object.fromEntries(Object.entries(source).sort(([a], [b]) => a.localeCompare(b)))))}`;

/** The controller's side of a listening Runner route (as runnerd-codex-transport-release-resume.test.ts). */
async function nativeWire(port: number, path: string): Promise<PrpWireConnection> {
  return new Promise((resolve, reject) => {
    const request = httpRequest({ hostname: "127.0.0.1", port, path, headers: {
      Connection: "Upgrade", Upgrade: "websocket", "Sec-WebSocket-Version": "13", "Sec-WebSocket-Key": randomBytes(16).toString("base64"),
    } });
    request.on("error", () => reject(new Error("Fixture listener unavailable")));
    request.on("response", response => { response.resume(); reject(new Error("Fixture listener upgrade refused")); });
    request.setTimeout(1_000, () => request.destroy(new Error("Fixture listener timeout")));
    request.on("upgrade", (_response, socket, head) => {
      request.setTimeout(0);
      let buffer = Buffer.alloc(0), handler: ((value: unknown) => void) | undefined;
      const pending: unknown[] = [], closed = new Set<(reason: TransportCloseReason) => void>();
      const send = (opcode: number, payload: Buffer) => {
        const mask = randomBytes(4), bytes = Buffer.from(payload);
        for (let index = 0; index < bytes.length; index++) bytes[index] ^= mask[index % 4]!;
        const header = Buffer.alloc(payload.length < 126 ? 2 : payload.length < 65_536 ? 4 : 10);
        header[0] = 0x80 | opcode;
        if (header.length === 2) header[1] = 0x80 | payload.length;
        else if (header.length === 4) { header[1] = 0xfe; header.writeUInt16BE(payload.length, 2); }
        else { header[1] = 0xff; header.writeBigUInt64BE(BigInt(payload.length), 2); }
        socket.write(Buffer.concat([header, mask, bytes]));
      };
      const consume = (chunk: Buffer) => {
        buffer = Buffer.concat([buffer, chunk]);
        while (buffer.length >= 2) {
          if ((buffer[0]! & 0x80) === 0 || (buffer[1]! & 0x80) !== 0) { socket.destroy(); return; }
          let length = buffer[1]! & 0x7f, offset = 2;
          if (length === 126) { if (buffer.length < 4) return; length = buffer.readUInt16BE(2); offset = 4; }
          else if (length === 127) {
            if (buffer.length < 10) return;
            const size = buffer.readBigUInt64BE(2);
            if (size > 4_194_304n) { socket.destroy(); return; }
            length = Number(size); offset = 10;
          }
          if (buffer.length < offset + length) return;
          const opcode = buffer[0]! & 0x0f, payload = buffer.subarray(offset, offset + length);
          buffer = buffer.subarray(offset + length);
          if (opcode === 8) { socket.destroy(); return; }
          if (opcode === 9) { send(10, payload); continue; }
          if (opcode !== 1) continue;
          try { const value: unknown = JSON.parse(payload.toString("utf8")); if (handler) handler(value); else pending.push(value); }
          catch { socket.destroy(); return; }
        }
      };
      socket.on("data", consume);
      socket.on("close", () => { for (const close of closed) close({ message: "fixture route closed" }); });
      socket.on("error", () => {});
      resolve({ sendJson: value => send(1, Buffer.from(JSON.stringify(value))), close: () => socket.destroy(),
        onJson: receive => { handler = receive; for (const value of pending.splice(0)) receive(value); },
        onClose: close => { closed.add(close); } });
      consume(head);
    });
    request.end();
  });
}

/**
 * Ours: custody of a released Runner's claim. When a controller adopts a released Runner, the claim issues a
 * bootstrap ticket and flushes the controller checkpoint before it asks for the Runner back. The adopted resume then
 * skips its own flush after the claim (it is redundant). That is safe only while the claim leaves nothing unsaved:
 * right after the claim, the externally persisted checkpoint must already hold everything the controller committed.
 */
it.skipIf(process.platform === "win32")("leaves nothing unsaved after an adopted Runner's claim", async () => {
  const root = await mkdtemp(join(tmpdir(), "runner-claim-custody-"));
  const listener = createServer();
  await new Promise<void>(resolve => listener.listen(0, "127.0.0.1", resolve));
  const address = listener.address();
  if (!address || typeof address === "string") throw new Error("Fixture listener unavailable");
  const port = address.port;
  await new Promise<void>(resolve => listener.close(() => resolve()));
  const fixture = createPrivateHostControlFixture();
  const identity = { runnerInstanceId: "retained-runner", environmentLeaseId: "retained-lease", runId: "source-run",
    normalizedSessionId: "retained-session", turnId: "source-turn", itemId: "source-item" };
  const binary = defaultCapabilityRunnerdBinary();
  const runnerFile = join(root, "runner/runner-state.json");
  let authority: DurablePrpControlPlane | undefined;
  let claimantRunId = identity.runId;
  let handle: RunnerProcessHandle | undefined;
  let adopting = false;
  const sockets = new Set<PrpWireConnection>();
  // The adopted controller saves its checkpoint externally, as the server does (native-runner-checkpoint.ts).
  const saved = new Map<DurablePrpControlPlane, DurablePrpCheckpoint[]>();
  const leftAfterClaim: number[] = [];
  const registration = async (core: DurablePrpControlPlane, source = core.store.state.identity) => {
    authority = core;
    if (adopting && !saved.has(core)) {
      const writes: DurablePrpCheckpoint[] = [];
      saved.set(core, writes);
      core.setCheckpointPersistence(async checkpoint => { writes.push(checkpoint); });
    }
    let socket: PrpWireConnection | undefined;
    return {
      connection: { mode: "listen" as const, listenAddress: "0.0.0.0" as const, listenPort: port, listenPath: `/api/runner/v1/connect/${source.runId}` },
      activate: async () => {
        const deadline = Date.now() + 5_000;
        while (Date.now() < deadline) {
          let candidate: PrpWireConnection;
          try { candidate = await nativeWire(port, `/api/runner/v1/connect/${source.runId}`); }
          catch { await new Promise(resolve => setTimeout(resolve, 10)); continue; }
          sockets.add(candidate);
          socket = candidate;
          const attachment = core.attachWireConnection(candidate);
          await vi.waitFor(() => expect(attachment.isAuthenticated()).toBe(true), { timeout: 5_000 });
          return;
        }
        throw new Error("Fixture source authentication timed out");
      },
      checkpoint: async () => { await fixture.close(); },
      release: async () => { socket?.close(); },
    };
  };
  const pair = {
    release: vi.fn(async (source: typeof identity) => {
      const state = await read(runnerFile);
      const result = await fixture.request({ op: "park", id: parkId(source), identity: source,
        lastControllerCommandSeq: state.lastControllerCommandSeq, ackedSourceSeq: state.ackedSourceSeq });
      if (result.status !== "parked") throw new Error("Fixture park receipt unavailable");
    }),
    resume: vi.fn(async (source: typeof identity, ticket: string) => {
      const result = await fixture.request({ op: "claim", id: `claim_${claimantRunId}`, parkId: parkId(source), bootstrapTicket: ticket });
      if (result.status !== "claimed") throw new Error("Fixture claim receipt unavailable");
      return "resumed" as const;
    }),
  };
  const launch = vi.fn((spec: Parameters<typeof fixture.launch>[0]) => {
    handle = fixture.launch(spec);
    return handle;
  });
  // Right after the claim step, a flush must have nothing left to write.
  const measureOperation = async <T>(phase: string, work: () => Promise<T>): Promise<T> => {
    const result = await work();
    if (phase === "runner.resume.claim_released") {
      const writes = saved.get(authority!)!, before = writes.length;
      await authority!.flushCheckpoint();
      leftAfterClaim.push(writes.length - before);
    }
    return result;
  };
  const options = { runnerBinary: binary, runnerArtifact: readRunnerdArtifactBinding(binary), stateDirectory: root,
    codexCommand: fakeCodex, codexArgs: fakeCodexArgs(root), prpIdentity: identity,
    get authorityRunId() { return claimantRunId; }, lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 },
    runnerProcessLauncher: launch, controlPlaneRegistration: registration, releaseResume: pair, measureOperation };
  let bundle = createCapabilityRunnerdCodexTransport(options);
  try {
    const opened = await bundle.transport.request("thread/start", { cwd: root, dynamicTools: [] });
    const threadId = String((opened.thread as { id: string }).id);
    const terminal = (async () => { for await (const event of bundle.transport.notifications()) if (event.method === "turn/completed") return; })();
    await bundle.transport.request("turn/start", { input: [{ type: "text", text: "Complete the fixture turn" }] });
    await terminal;
    await vi.waitFor(async () => expect(await bundle.transport.release!()).toEqual(identity), { timeout: 5_000 });
    await vi.waitFor(() => expect(authority?.activeRunnerConnectionCount()).toBe(0));

    claimantRunId = "claimant-run";
    await bundle.transport.detachControllerForRestart!();
    adopting = true;
    bundle = createCapabilityRunnerdCodexTransport({ ...options, get authorityRunId() { return claimantRunId; },
      releaseResume: { ...pair, releasedSource: identity },
      adoptExistingRunner: { pid: handle!.child.pid ?? null, processGroupId: handle!.processGroupId ?? null,
        startedAt: handle!.startedAt ?? null, isAlive: () => handle!.isExitConfirmed?.() === false,
        signal: () => { handle!.child.kill("SIGKILL"); return true; } },
      resumeProviderSession: { driverSessionId: threadId, providerSessionId: threadId },
    });
    const driver = new CodexAppServerDriver({ conversationMode: "direct",
      taskEnvelope: createCodexTaskEnvelope({ objective: "Complete the fixture turn", contractRevision: "fixture", criteria: [] }),
      transportFactory: () => bundle.transport, workingDirectoryAuthority: "remote_runner", environment: { PAPERCLIP_WORKSPACE_CWD: root } });
    const original = opened.thread as { sessionId: string; providerIdentity?: PersistedHarnessSession["providerIdentity"] };
    const recovered = await driver.recoverSession({ driverKind: "codex_app_server", driverSessionId: threadId,
      providerSessionId: original.sessionId, providerIdentity: original.providerIdentity,
      runId: identity.runId, normalizedSessionId: identity.normalizedSessionId });
    expect(recovered.recovered, recovered.reason).toBe(true);

    // The claim ran once, saved its ticket through the external checkpoint, and left nothing unsaved.
    expect(pair.resume).toHaveBeenCalledOnce();
    expect(saved.get(authority!)!.length).toBeGreaterThan(0);
    expect(leftAfterClaim).toEqual([0]);
  } finally {
    for (const socket of sockets) socket.close();
    await bundle.transport.close().catch(() => undefined);
    await fixture.close();
    await rm(root, { recursive: true, force: true });
  }
}, 30_000);
