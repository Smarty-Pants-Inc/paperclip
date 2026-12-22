// Fork: the server waits up to 120 s only for a Runner that it reaches at a sandbox provider's own address, so only that
// Runner's one-use sign-in ticket lives 150 s. The real drivers register the way in, the real transport makes the ticket,
// and the real control plane holds the ticket's end time that these cases read.
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { RunnerIngressEndpoint } from "@paperclipai/adapter-utils/runner-connectivity";
import { createCapabilityRunnerdCodexTransport } from "@paperclipai/paperclip-runner/live";
import type { DurablePrpControlPlane, RunnerExecutionDriver } from "../../vendor/paperclip-runner/index.js";
import { registerLocalRuntimeApiServer } from "../../runtime-api.js";
import { createNativeRunnerExecutionDriver } from "./native-runner-execution-driver.js";
import { createPluginRunnerTaskOwner } from "./plugin-runner-task.js";

type Register = NonNullable<RunnerExecutionDriver["controlPlaneRegistration"]>;
type RunnerExit = { code: number | null; signal: NodeJS.Signals | null; stdout: string; stderr: string };

const debugDir = resolve(import.meta.dirname, "../../../../packages/paperclip-runner/runner/target/debug");
const runnerBinary = join(debugDir, "paperclip-runnerd"), fakeCodex = join(debugDir, "fake-codex-app-server");

/** What the newest ticket has left of its life, in seconds, rounded up to ten: it was made a moment ago. */
const secondsLeft = (core: DurablePrpControlPlane) =>
  Math.ceil((Object.values(core.store.state.tickets).at(-1)!.expiresAtUnixMs - Date.now()) / 10_000) * 10;

const endpoint = (kind: RunnerIngressEndpoint["kind"], websocketUrl: string): RunnerIngressEndpoint => {
  const own: RunnerIngressEndpoint = { kind, websocketUrl, secretHeaders: [], generation: "1", refresh: async () => own, close: async () => undefined };
  return own;
};
const sshTarget = { kind: "remote", transport: "ssh", remoteCwd: "/workspace", spec: { host: "192.0.2.10", port: 22, username: "runner",
  remoteWorkspacePath: "/workspace", remoteCwd: "/workspace", privateKey: null, knownHosts: null, strictHostKeyChecking: true } } as AdapterExecutionTarget;
const sandboxTarget = { kind: "remote", transport: "sandbox", remoteCwd: "/workspace", leaseId: "lease",
  effectiveCapabilities: { runnerWebSocketIngress: true },
  getRunnerIngressEndpoint: async () => endpoint("authenticated_websocket", "wss://sandbox.example.test/runner") } as unknown as AdapterExecutionTarget;

/** The product's own registration for each way in. No case dials: the Runner never reports its start. */
const ways: Record<string, (runId: string) => Register> = {
  "a sandbox provider's address": runId => createNativeRunnerExecutionDriver({ target: sandboxTarget, binding: { companyId: "company", runId },
    runnerIngressAuthorized: true, prepareRemote: async () => undefined, processStarted: new Promise(() => undefined) }).controlPlaneRegistration!,
  "a plug-in's provider address": runId => {
    const owner = createPluginRunnerTaskOwner({ taskId: "task", projectIds: [], harness: "codex", pollMs: 1,
      task: (async () => ({ kind: "accepted", taskId: "task" })) as never });
    return authority => owner.registration(authority, runId);
  },
  "a direct connection": runId => createNativeRunnerExecutionDriver({ target: sshTarget, binding: { companyId: "company", runId },
    runnerPublicUrl: "wss://core.example.test", prepareRemote: async () => undefined }).controlPlaneRegistration!,
  "an SSH tunnel": runId => createNativeRunnerExecutionDriver({ target: sshTarget, binding: { companyId: "company", runId },
    prepareRemote: async () => undefined, processStarted: new Promise(() => undefined),
    acquireSshRunnerIngress: async () => ({ remotePort: 43_128,
      ingress: endpoint("ssh_loopback_websocket", `ws://127.0.0.1:43128/api/runner/v1/connect/${runId}`) }) }).controlPlaneRegistration!,
  "this machine": runId => createNativeRunnerExecutionDriver({ target: { kind: "local" }, binding: { companyId: "company", runId } }).controlPlaneRegistration!,
};

describe.skipIf(!existsSync(runnerBinary) || !existsSync(fakeCodex))("sign-in ticket lifetime by way in", () => {
  // The server's own listener, which a direct or local Runner is told to connect to.
  const listener = createServer();
  beforeAll(async () => {
    registerLocalRuntimeApiServer(listener);
    await new Promise<void>(done => listener.listen(0, "127.0.0.1", done));
  });
  afterAll(() => new Promise<void>(done => { listener.close(() => done()); }));
  const cleanups: Array<() => Promise<unknown>> = [];
  afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

  async function stateRoot() {
    const root = await mkdtemp(join(tmpdir(), "ticket-way-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    return root;
  }
  const identity = (runId: string) => ({ runnerInstanceId: `runner-${runId}`, environmentLeaseId: "lease", runId,
    normalizedSessionId: `session-${runId}`, turnId: "turn", itemId: "item" });

  it.each([
    ["a sandbox provider's address", 150],
    ["a plug-in's provider address", 150],
    ["a direct connection", 60],
    ["an SSH tunnel", 60],
    ["this machine", 60],
  ] as const)("a Runner launched for %s gets a ticket of %i s, and so does its fresh ticket after a slow launch", async (way, seconds) => {
    const runId = randomUUID(), root = await stateRoot(), register = ways[way]!(runId);
    let core!: DurablePrpControlPlane;
    let report!: (tickets: { launch: number; refreshed: number }) => void;
    const tickets = new Promise<{ launch: number; refreshed: number }>(done => { report = done; });
    const { transport } = createCapabilityRunnerdCodexTransport({ runnerBinary, codexCommand: fakeCodex, stateDirectory: root,
      closeGraceMs: 1_000, prpIdentity: identity(runId),
      controlPlaneRegistration: (authority, ...rest) => { core = authority; return register(authority, ...rest); },
      // Stands in for the box: it reads the two tickets a launch can use and starts nothing.
      runnerProcessLauncher: spec => {
        const launch = secondsLeft(core);
        void spec.refreshBootstrapTicket!().then(() => report({ launch, refreshed: secondsLeft(core) }));
        let exit!: (result: RunnerExit) => void;
        const completion = new Promise<RunnerExit>(done => { exit = done; });
        return { child: { pid: undefined, exitCode: null, signalCode: null,
          kill: () => { exit({ code: null, signal: "SIGTERM", stdout: "", stderr: "" }); return true; } } as never, completion, restart: null };
      },
    });
    cleanups.push(() => transport.close().catch(() => undefined));
    const start = transport.request("thread/start", { cwd: root }).then(() => { throw new Error("A Runner that never started answered"); });
    start.catch(() => undefined);
    expect(await Promise.race([tickets, start])).toEqual({ launch: seconds, refreshed: seconds });
    expect(Object.values(core.store.state.tickets).at(-1)).toMatchObject({ usedAt: null, identity: identity(runId) });
  }, 30_000);

  it.each([
    ["a sandbox provider's address", "authenticated_websocket", 150],
    ["an SSH tunnel", "ssh_loopback_websocket", 60],
    ["a way that is not named", undefined, 60],
  ] as const)("a real Runner started again inside a live run, or for a resumed one, keeps the ticket time of %s", async (_way, ingressKind, seconds) => {
    const runId = randomUUID(), root = await stateRoot();
    let core!: DurablePrpControlPlane;
    const open = (resume?: { id: string; sessionId: string }) => {
      const bundle = createCapabilityRunnerdCodexTransport({ runnerBinary, codexCommand: fakeCodex, stateDirectory: root, closeGraceMs: 5_000,
        codexArgs: ["--state-file", join(root, "fake-codex-state.json")], prpIdentity: identity(runId), runnerReconnectGraceMs: 20_000,
        lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 },
        ...(resume ? { resumeProviderSession: { driverSessionId: resume.id, providerSessionId: resume.sessionId } } : {}),
        controlPlaneRegistration: async authority => {
          core = authority;
          await authority.start();
          return { ...(ingressKind ? { ingressKind } : {}), release: () => undefined };
        } });
      cleanups.push(() => bundle.transport.close().catch(() => undefined));
      return bundle;
    };
    const first = open();
    const thread = (await first.transport.request("thread/start", { cwd: root })).thread as { id: string; sessionId: string };
    const used = Object.values(core.store.state.tickets).at(-1)!;
    expect(used.usedAt).not.toBeNull();
    expect(secondsLeft(core)).toBe(seconds);

    const connections = core.store.state.connectionCount;
    process.kill(first.evidence().runnerPid!, "SIGKILL");
    await expect.poll(() => core.store.state.connectionCount, { timeout: 15_000 }).toBeGreaterThan(connections);
    expect(Object.values(core.store.state.tickets).at(-1)!.recordId).not.toBe(used.recordId);
    expect(secondsLeft(core)).toBe(seconds);

    await first.transport.close();
    const saved = core;
    const second = open(thread);
    await second.transport.request("thread/read", {});
    expect(core).not.toBe(saved);
    expect(secondsLeft(core)).toBe(seconds);
  }, 60_000);
});
