// Fork: a one-use sign-in ticket must outlive the server's whole wait for the Runner it launched, on every way in. These
// cases use the real transport, the real drivers and a real Runner on the real clock. A healthy start that is only slow
// must sign in with its first ticket. A longer ticket is still for one use, one run, and no longer than its end.
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { mkdtemp, rm } from "node:fs/promises";
import { connect, createServer, type AddressInfo, type Socket } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { RunnerIngressEndpoint } from "@paperclipai/adapter-utils/runner-connectivity";
import { createCapabilityRunnerdCodexTransport } from "@paperclipai/paperclip-runner/live";
import { connectSyntheticRunner } from "./helpers/synthetic-prp-runner.js";
import type { DurablePrpControlPlane, RunnerExecutionDriver } from "../vendor/paperclip-runner/index.js";
import { createNativeRunnerExecutionDriver } from "../services/native-runtime/native-runner-execution-driver.js";

type Register = NonNullable<RunnerExecutionDriver["controlPlaneRegistration"]>;

const debugDir = resolve(import.meta.dirname, "../../../packages/paperclip-runner/runner/target/debug");
const runnerBinary = join(debugDir, "paperclip-runnerd"), fakeCodex = join(debugDir, "fake-codex-app-server");

describe.skipIf(!existsSync(runnerBinary) || !existsSync(fakeCodex))("the sign-in ticket of a launched Runner", () => {
  const cleanups: Array<() => unknown> = [];
  afterEach(async () => { vi.useRealTimers(); for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

  function launch(root: string, runId: string, register: Register, onSpawn?: () => void) {
    let core!: DurablePrpControlPlane, launches = 0;
    const identity = { runnerInstanceId: `runner-${runId}`, environmentLeaseId: "lease", runId, normalizedSessionId: `session-${runId}`, turnId: "turn", itemId: "item" };
    const { transport } = createCapabilityRunnerdCodexTransport({ runnerBinary, codexCommand: fakeCodex, stateDirectory: root, closeGraceMs: 3_000,
      codexArgs: ["--state-file", join(root, "fake-codex-state.json")], lifecyclePolicy: { mode: "warm", idleTimeoutMs: 600_000 }, prpIdentity: identity,
      controlPlaneRegistration: (authority, ...rest) => { core = authority; launches += 1; return register(authority, ...rest); },
      onSpawn: async () => onSpawn?.() });
    cleanups.push(() => transport.close().catch(() => undefined));
    const outcome = transport.request("thread/start", { cwd: root }).then(value => ({ thread: (value.thread as { id: string }).id, error: null as string | null }),
      (error: unknown) => ({ thread: null, error: String((error as Error).message).split("\n")[0]! }));
    return { outcome, identity, core: () => core, launches: () => launches, tickets: () => Object.values(core.store.state.tickets) };
  }
  async function stateRoot() {
    const root = await mkdtemp(join(tmpdir(), "launch-ticket-"));
    cleanups.push(() => rm(root, { recursive: true, force: true }));
    return root;
  }
  async function freePort() {
    const probe = createServer();
    await new Promise<void>(done => probe.listen(0, "127.0.0.1", done));
    const { port } = probe.address() as AddressInfo;
    await new Promise<void>(done => probe.close(() => done()));
    return port;
  }

  it("signs in a Runner behind an SSH tunnel whose forward is ready 63 s after the launch", async () => {
    const root = await stateRoot(), runId = randomUUID(), runnerPort = await freePort(), forwardPort = await freePort();
    // The tunnel's end on this machine: nothing listens there until the forward is ready.
    const sockets = new Set<Socket>();
    const forward = createServer(socket => {
      const far = connect(runnerPort, "127.0.0.1");
      for (const end of [socket, far]) { sockets.add(end); end.on("error", () => undefined); }
      socket.pipe(far).pipe(socket);
      socket.once("close", () => far.destroy()); far.once("close", () => socket.destroy());
    });
    let launchedAt = 0, ready: ReturnType<typeof setTimeout> | undefined, started!: () => void;
    const processStarted = new Promise<void>(done => { started = done; });
    cleanups.push(() => { clearTimeout(ready); for (const socket of sockets) socket.destroy(); forward.close(); });
    const target = { kind: "remote", transport: "ssh", remoteCwd: root, spec: { host: "192.0.2.10", port: 22, username: "runner",
      remoteWorkspacePath: root, remoteCwd: root, privateKey: null, knownHosts: null, strictHostKeyChecking: true } } as AdapterExecutionTarget;
    const run = launch(root, runId, createNativeRunnerExecutionDriver({ target, binding: { companyId: "company", runId },
      prepareRemote: async () => undefined, processStarted, acquireSshRunnerIngress: async ({ path }) => {
        const ingress: RunnerIngressEndpoint = { kind: "ssh_loopback_websocket", websocketUrl: `ws://127.0.0.1:${forwardPort}${path}`,
          secretHeaders: [], generation: "1", refresh: async () => ingress, close: async () => undefined };
        return { remotePort: runnerPort, ingress };
      } }).controlPlaneRegistration!, () => {
      launchedAt = Date.now();
      ready = setTimeout(() => forward.listen(forwardPort, "127.0.0.1"), 63_000);
      started();
    });
    expect(await run.outcome).toEqual({ thread: "codex-thread-1", error: null });
    expect(Date.now() - launchedAt).toBeGreaterThanOrEqual(63_000);
    expect({ launches: run.launches(), tickets: run.tickets().length }).toEqual({ launches: 1, tickets: 1 });
  }, 160_000);

  it("signs in a local Runner whose first checkpoint takes 62 s to save", async () => {
    let saves = 0, slow: ReturnType<typeof setTimeout> | undefined, launchedAt = 0;
    cleanups.push(() => clearTimeout(slow));
    const run = launch(await stateRoot(), randomUUID(), async authority => {
      await authority.start();
      authority.setCheckpointPersistence(() => ++saves > 1 ? Promise.resolve() : new Promise<void>(done => { slow = setTimeout(done, 62_000); }));
      return { connection: { mode: "connect", connectUrl: authority.connectUrl }, release: () => undefined };
    }, () => { launchedAt = Date.now(); });
    expect(await run.outcome).toEqual({ thread: "codex-thread-1", error: null });
    const [ticket] = run.tickets();
    // It was made before the checkpoint that saved it, and has more than a whole ordinary start left.
    expect(ticket!.expiresAtUnixMs - launchedAt).toBeGreaterThan(60_000);
    expect({ launches: run.launches(), tickets: run.tickets().length }).toEqual({ launches: 1, tickets: 1 });
  }, 110_000);

  it.each([
    ["used a second time", { again: true }],
    ["used for another run", { otherRun: true }],
    ["used after its end", { late: true }],
  ] as const)("refuses a launch ticket that is %s", async (_name, use: { again?: boolean; otherRun?: boolean; late?: boolean }) => {
    const root = await stateRoot(), runId = randomUUID();
    let token!: string, core!: DurablePrpControlPlane;
    // Stands in for the box: it takes the launch's own ticket and starts nothing.
    let exit!: (result: { code: number | null; signal: NodeJS.Signals | null; stdout: string; stderr: string }) => void;
    const completion = new Promise<Parameters<typeof exit>[0]>(done => { exit = done; });
    const identity = { runnerInstanceId: "runner", environmentLeaseId: "lease", runId, normalizedSessionId: "session", turnId: "turn", itemId: "item" };
    const launched = new Promise<void>(done => {
      const { transport } = createCapabilityRunnerdCodexTransport({ runnerBinary, codexCommand: fakeCodex, stateDirectory: root, closeGraceMs: 1_000, prpIdentity: identity,
        controlPlaneRegistration: async authority => { core = authority; await authority.start(); return { release: () => undefined }; },
        runnerProcessLauncher: spec => {
          token = spec.environment.PAPERCLIP_RUNNER_BOOTSTRAP_TICKET!;
          done();
          return { child: { pid: undefined, exitCode: null, signalCode: null,
            kill: () => { exit({ code: null, signal: "SIGTERM", stdout: "", stderr: "" }); return true; } } as never, completion, restart: null };
        } });
      cleanups.push(() => transport.close().catch(() => undefined));
      transport.request("thread/start", { cwd: root }).catch(() => undefined);
    });
    await launched;
    const [ticket] = Object.values(core.store.state.tickets);
    const signIn = (who = identity) => connectSyntheticRunner(core.connectUrl, token, who, { version: ticket!.runnerVersion, digest: ticket!.runnerDigest });
    if (use.again) {
      // The first use is in the ticket's last seconds, so it also shows that the ticket lives up to its end.
      vi.useFakeTimers({ toFake: ["Date"], now: ticket!.expiresAtUnixMs - 5_000 });
      const runner = await signIn();
      runner.close();
      await expect(signIn()).rejects.toThrow();
      expect(core.store.state.connectionCount).toBe(1);
    } else {
      if (use.late) vi.useFakeTimers({ toFake: ["Date"], now: ticket!.expiresAtUnixMs + 1 });
      await expect(signIn(use.otherRun ? { ...identity, runId: randomUUID() } : identity)).rejects.toThrow();
      expect(core.store.state.connectionCount).toBe(0);
      // Another run's try used nothing up: the ticket still signs in its own run.
      if (use.otherRun) (await signIn()).close();
      expect(core.store.state.connectionCount).toBe(use.otherRun ? 1 : 0);
    }
  }, 30_000);
});
