// Fork-only guards. Upstream's sandbox-callback-bridge.test.ts stays byte for byte.
//
// Guards: the bridge in an agent's computer asks the system for any free port, and the system can give it the Runner's
// own. The real bridge program and the real shell commands run here; only the system's answer is a stand-in.
import { execFile } from "node:child_process";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { afterEach, expect, it, vi } from "vitest";

import type { CommandManagedRuntimeRunner } from "./command-managed-runtime.js";
import { startAdapterExecutionTargetPaperclipBridge } from "./execution-target.js";
import { PAPERCLIP_RUNNER_INGRESS_PORT } from "./runner-connectivity.js";
import { createSandboxCallbackBridgeAsset, startSandboxCallbackBridgeServer } from "./sandbox-callback-bridge.js";

const cleanups: Array<() => Promise<unknown>> = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

/** The system gives the Runner's port the first `gives` times it is asked for any free one. */
const SYSTEM = `import { appendFileSync } from "node:fs";
import net from "node:net";
const { listen, address } = net.Server.prototype;
let gives = Number(process.env.SYSTEM_GIVES);
net.Server.prototype.listen = function (port, ...rest) {
  appendFileSync(process.env.SYSTEM_ASKED, port + "\\n");
  this.runners = port === ${PAPERCLIP_RUNNER_INGRESS_PORT} || (port === 0 && gives-- > 0);
  return listen.call(this, this.runners ? 0 : port, ...rest);
};
net.Server.prototype.address = function () {
  const real = address.call(this);
  return this.runners && real ? { ...real, port: ${PAPERCLIP_RUNNER_INGRESS_PORT} } : real;
};
`;

const executeWith = (env: Record<string, string>): CommandManagedRuntimeRunner["execute"] => (input) => new Promise((resolve) => {
  const child = execFile(input.command, input.args ?? [], { cwd: input.cwd, timeout: input.timeoutMs, env: { ...process.env, ...input.env, ...env } },
    (error, stdout, stderr) => resolve({ exitCode: error ? (typeof error.code === "number" ? error.code : null) : 0,
      signal: null, timedOut: error?.killed === true, stdout, stderr, pid: null, startedAt: "" }));
  child.stdin!.on("error", () => undefined);
  child.stdin!.end(input.stdin ?? "");
});

async function start(gives: number, port?: number) {
  const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-port-"));
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  const system = path.join(root, "system.mjs"), asked = path.join(root, "asked");
  await writeFile(system, SYSTEM);
  const execute = executeWith({ NODE_OPTIONS: `--import=${system}`, SYSTEM_GIVES: String(gives), SYSTEM_ASKED: asked });
  const bridgeAsset = await createSandboxCallbackBridgeAsset();
  cleanups.push(bridgeAsset.cleanup);
  const outcome = await startSandboxCallbackBridgeServer({ runner: { execute }, remoteCwd: root, assetRemoteDir: path.join(root, "server"),
    queueDir: path.join(root, "queue"), bridgeToken: "the-secret-word", bridgeAsset, port })
    .then((bridge) => { cleanups.push(bridge.stop); return { bridge, error: "" }; }, (error: Error) => ({ bridge: null, error: error.message }));
  return { ...outcome, asked: (await readFile(asked, "utf8")).trim().split("\n").map(Number) };
}

it("is given the Runner's port twice: it gives it back, asks again and comes up elsewhere", async () => {
  const { bridge, error, asked } = await start(2);
  expect(error).toBe("");
  expect(bridge!.port).not.toBe(PAPERCLIP_RUNNER_INGRESS_PORT);
  expect(asked).toEqual([0, 0, 0]);
  expect((await fetch(bridge!.baseUrl)).status, "it answers there: no token, no entry").toBe(401);
}, 30_000);

it("is given the Runner's port each time: it ends with a clear word, without its token", async () => {
  const { bridge, error, asked } = await start(Number.MAX_SAFE_INTEGER);
  expect(bridge).toBeNull();
  expect(error).toContain(`the system gave the Runner's port ${PAPERCLIP_RUNNER_INGRESS_PORT} each of 10 times`);
  expect(error).not.toContain("the-secret-word");
  expect(asked).toEqual(Array(10).fill(0));
}, 30_000);

it("keeps a port that was named on purpose, whichever it is", async () => {
  const { bridge, asked } = await start(0, PAPERCLIP_RUNNER_INGRESS_PORT);
  expect(bridge!.port).toBe(PAPERCLIP_RUNNER_INGRESS_PORT);
  expect(asked).toEqual([PAPERCLIP_RUNNER_INGRESS_PORT]);
}, 30_000);

it("does not name the Runner's port to the HTTP/2 bridge when the server's own system gives it", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-bridge-port-"));
  cleanups.push(() => rm(root, { recursive: true, force: true }));
  vi.spyOn(net.Server.prototype, "address").mockReturnValueOnce({ address: "127.0.0.1", family: "IPv4", port: PAPERCLIP_RUNNER_INGRESS_PORT });
  cleanups.push(async () => { vi.restoreAllMocks(); });
  let named: string | undefined;
  const bridge = await startAdapterExecutionTargetPaperclipBridge({ runId: "run-port", adapterKey: "codex", runtimeRootDir: null, hostApiToken: "token",
    hostApiUrl: "http://127.0.0.1:1", enableSandboxDuplexBridge: true,
    target: { kind: "remote", transport: "sandbox", remoteCwd: root, streamRunLogs: false,
      effectiveCapabilities: { reusableLeases: true, nativeSyncIn: false, nativeSyncOut: false, persistentProcessSessions: false,
        independentControlCommands: true, incrementalSessionOutput: false, concurrentSyncOperations: false, duplexCommandStream: true,
        runnerWebSocketIngress: false },
      runner: { execute: executeWith({}), openDuplexChannel: async ({ command }) => {
        named = /PAPERCLIP_BRIDGE_PORT='?(\d+)/.exec(command.join(" "))?.[1];
        throw new Error("no channel here");
      } } } });
  cleanups.push(() => bridge!.stop());
  expect(Number(named)).toBeGreaterThan(0);
  expect(Number(named)).not.toBe(PAPERCLIP_RUNNER_INGRESS_PORT);
}, 30_000);
