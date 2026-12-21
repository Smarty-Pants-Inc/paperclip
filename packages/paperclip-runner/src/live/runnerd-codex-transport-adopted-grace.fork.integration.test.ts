import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Duplex } from "node:stream";
import { expect, it, vi } from "vitest";
import { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { codexSemanticToolSpecs } from "../drivers/codex/codex-app-server-driver.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

type AdoptedOverride = {
  runnerReconnectGraceMs?: number;
  isAlive: () => Promise<boolean> | boolean;
};

async function createAdoptedRunnerFixture() {
  const stateDirectory = await mkdtemp(join(tmpdir(), "runnerd-adopt-grace-"));
  const server = createServer();
  let authority: DurablePrpControlPlane | null = null;
  const sockets = new Set<Duplex>();
  let acceptUpgrades = true;
  let holdAdoptedReady = false;
  let readyGate: Promise<void> | undefined;
  let releaseReadyGate: (() => void) | undefined;
  server.on("upgrade", (request, socket, head) => {
    if (!acceptUpgrades || authority === null) {
      socket.destroy();
      return;
    }
    sockets.add(socket as Duplex);
    socket.once("close", () => sockets.delete(socket as Duplex));
    authority.handleUpgrade(request, socket, "/runner", head);
  });
  await new Promise<void>((resolveListen) => server.listen(0, "127.0.0.1", resolveListen));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected adoption test listener");
  const registration = async (next: DurablePrpControlPlane) => {
    authority = next;
    const holds = holdAdoptedReady;
    if (holds && !readyGate) {
      readyGate = new Promise<void>((resolveReady) => { releaseReadyGate = resolveReady; });
    }
    return {
      connectUrl: `ws://127.0.0.1:${address.port}/runner`,
      ...(holds ? { ready: () => readyGate! } : {}),
      release: async () => { if (authority === next) authority = null; },
    };
  };
  const identity = {
    runnerInstanceId: "runner-adopted-grace",
    environmentLeaseId: "lease-adopted-grace",
    runId: "run-adopted-grace",
    normalizedSessionId: "session-adopted-grace",
    turnId: "turn-adopted-grace",
    itemId: "item-adopted-grace",
  };
  const options = {
    runnerBinary: defaultCapabilityRunnerdBinary(),
    codexCommand: fakeCodex,
    codexArgs: fakeCodexArgs(stateDirectory),
    stateDirectory,
    prpIdentity: identity,
    lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 },
    controlPlaneRegistration: registration,
  };
  const first = createCapabilityRunnerdCodexTransport(options);
  let runnerPid: number | null = null;
  let runnerStartedAt: string | null = null;
  let openedThread: Record<string, unknown> = {};
  let adopted: ReturnType<typeof createCapabilityRunnerdCodexTransport> | null = null;
  try {
    const opened = await first.transport.request("thread/start", {
      cwd: tmpdir(),
      dynamicTools: codexSemanticToolSpecs(),
    });
    openedThread = opened.thread as Record<string, unknown>;
    runnerPid = first.evidence().runnerPid;
    runnerStartedAt = first.transport.processInfo!().startedAt;
    expect(runnerPid).toEqual(expect.any(Number));
    await first.detachControllerForRestart();
    const controlPlaneStatePath = join(stateDirectory, "control-plane", "control-plane-state.json");
    const controlPlaneState = JSON.parse(await readFile(controlPlaneStatePath, "utf8")) as {
      committedEvents: Array<{ eventType: string }>;
    };
    controlPlaneState.committedEvents = controlPlaneState.committedEvents.filter(
      (event) => !["harness.ready", "session.started", "session.resumed"].includes(event.eventType),
    );
    await writeFile(controlPlaneStatePath, `${JSON.stringify(controlPlaneState, null, 2)}\n`, { mode: 0o600 });
  } catch (error) {
    await rm(stateDirectory, { recursive: true, force: true }).catch(() => undefined);
    server.closeAllConnections();
    await new Promise<void>((resolveClose) => server.close(() => resolveClose()));
    throw error;
  }
  const createAdopted = (override: AdoptedOverride) => {
    const { isAlive, ...rest } = override;
    adopted = createCapabilityRunnerdCodexTransport({
      ...options,
      ...rest,
      resumeProviderSession: {
        driverSessionId: String(openedThread.id),
        providerSessionId: String(openedThread.sessionId),
      },
      runnerProcessLauncher: () => {
        throw new Error("duplicate runner spawn attempted");
      },
      adoptExistingRunner: {
        pid: runnerPid!,
        processGroupId: runnerPid!,
        startedAt: runnerStartedAt,
        signal: () => true,
        isAlive,
      },
    });
    return adopted;
  };
  const cleanup = async () => {
    await adopted?.transport.close().catch(() => undefined);
    if (runnerPid !== null) {
      try { process.kill(-runnerPid, "SIGKILL"); }
      catch {
        try { process.kill(runnerPid, "SIGKILL"); }
        catch { /* The runner already exited. */ }
      }
    }
    for (const socket of sockets) socket.destroy();
    server.closeAllConnections();
    if (server.listening) {
      await new Promise<void>((resolveClose) => server.close(() => resolveClose()));
    }
    await rm(stateDirectory, { recursive: true, force: true });
  };
  return {
    options,
    get authority() { return authority; },
    get runnerPid() { return runnerPid; },
    holdAdoptedReady: () => { holdAdoptedReady = true; },
    denyUpgrades: () => { acceptUpgrades = false; },
    allowUpgrades: () => { acceptUpgrades = true; },
    releaseReady: () => { releaseReadyGate?.(); },
    dropConnections: () => { for (const socket of [...sockets]) socket.destroy(); },
    createAdopted,
    cleanup,
  };
}

it("keeps an adopted runner with no connection when one liveness probe throws and the next one succeeds", async () => {
  const fixture = await createAdoptedRunnerFixture();
  const probeError = new Error("fixture liveness probe unavailable");
  const probeOutcomes: Array<"throw" | "alive" | "exited"> = [];
  try {
    fixture.denyUpgrades();
    fixture.holdAdoptedReady();
    const adopted = fixture.createAdopted({
      runnerReconnectGraceMs: 60_000,
      isAlive: () => {
        if (probeOutcomes.length === 0) {
          probeOutcomes.push("throw");
          return Promise.reject(probeError);
        }
        const alive = process.kill(fixture.runnerPid!, 0);
        probeOutcomes.push(alive ? "alive" : "exited");
        return alive;
      },
    });
    const request = adopted.transport.request("thread/read", {});
    const outcome = request.then(
      (value) => ({ ok: true as const, value }),
      (error) => ({ ok: false as const, error }),
    );
    await vi.waitFor(() => expect(probeOutcomes).toContain("throw"), { timeout: 5_000 });
    fixture.allowUpgrades();
    fixture.releaseReady();
    const result = await outcome;
    expect(result.ok, result.ok ? "" : String(result.error)).toBe(true);
    if (!result.ok) return;
    expect(result.value).toEqual(expect.objectContaining({
      thread: expect.objectContaining({ id: "codex-thread-1" }),
    }));
    expect(probeOutcomes.slice(1)).toContain("alive");
  } finally {
    await fixture.cleanup();
  }
}, 30_000);

it("refuses an adopted runner whose liveness probe keeps throwing past the reconnect grace", async () => {
  const fixture = await createAdoptedRunnerFixture();
  let rejectLiveness = false;
  const probeError = new Error("fixture liveness probe unavailable");
  try {
    const adopted = fixture.createAdopted({
      runnerReconnectGraceMs: 5_000,
      isAlive: () => {
        if (rejectLiveness) return Promise.reject(probeError);
        try {
          return process.kill(fixture.runnerPid!, 0);
        } catch {
          return false;
        }
      },
    });
    await expect(adopted.transport.request("thread/read", {})).resolves.toEqual(
      expect.objectContaining({ thread: expect.objectContaining({ id: "codex-thread-1" }) }),
    );
    await vi.waitFor(() => expect(fixture.authority?.activeRunnerConnectionCount()).toBe(1), { timeout: 5_000 });
    fixture.denyUpgrades();
    fixture.dropConnections();
    await vi.waitFor(() => expect(fixture.authority?.activeRunnerConnectionCount()).toBe(0), { timeout: 5_000 });
    rejectLiveness = true;
    await vi.waitFor(() => {
      expect(adopted.evidence().diagnostics.join("\n")).toContain("native_adopted_runner_identity_unverifiable");
    }, { timeout: 10_000 });
    await expect(adopted.transport.request("thread/read", {})).rejects.toThrow("native_adopted_runner_identity_unverifiable");
  } finally {
    await fixture.cleanup();
  }
}, 30_000);

it("refuses an adopted runner at once when its liveness probe reads not alive", async () => {
  const fixture = await createAdoptedRunnerFixture();
  let probeCalls = 0;
  try {
    fixture.denyUpgrades();
    fixture.holdAdoptedReady();
    const adopted = fixture.createAdopted({
      runnerReconnectGraceMs: 60_000,
      isAlive: () => {
        probeCalls += 1;
        return false;
      },
    });
    const request = adopted.transport.request("thread/read", {});
    await expect(request).rejects.toThrow("native_adopted_runner_exited");
    expect(probeCalls).toBeGreaterThanOrEqual(1);
    expect(adopted.evidence().runnerExited).toBe(true);
  } finally {
    await fixture.cleanup();
  }
}, 30_000);

it("refuses a request made inside the probe error window instead of serving it", async () => {
  const fixture = await createAdoptedRunnerFixture();
  const probeError = new Error("fixture liveness probe unavailable");
  let rejectLiveness = false;
  let probeErrors = 0;
  try {
    const adopted = fixture.createAdopted({
      runnerReconnectGraceMs: 60_000,
      isAlive: () => {
        if (rejectLiveness) {
          probeErrors += 1;
          return Promise.reject(probeError);
        }
        try {
          return process.kill(fixture.runnerPid!, 0);
        } catch {
          return false;
        }
      },
    });
    await expect(adopted.transport.request("thread/read", {})).resolves.toEqual(
      expect.objectContaining({ thread: expect.objectContaining({ id: "codex-thread-1" }) }),
    );
    await vi.waitFor(() => expect(fixture.authority?.activeRunnerConnectionCount()).toBe(1), { timeout: 5_000 });
    fixture.denyUpgrades();
    fixture.dropConnections();
    await vi.waitFor(() => expect(fixture.authority?.activeRunnerConnectionCount()).toBe(0), { timeout: 5_000 });
    rejectLiveness = true;
    await vi.waitFor(() => expect(probeErrors).toBeGreaterThanOrEqual(1), { timeout: 5_000 });
    const before = fixture.authority!.store.state.commands
      .filter((command) => command.type === "session.snapshot")
      .map((command) => ({ commandId: command.commandId, status: command.status }));
    await expect(adopted.transport.request("thread/read", {})).rejects.toThrow(probeError.message);
    const after = fixture.authority!.store.state.commands
      .filter((command) => command.type === "session.snapshot")
      .map((command) => ({ commandId: command.commandId, status: command.status }));
    expect(after).toHaveLength(before.length + 1);
    expect(after.at(-1)?.status).toBe("pending");
  } finally {
    await fixture.cleanup();
  }
}, 30_000);
