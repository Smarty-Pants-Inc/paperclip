import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Duplex } from "node:stream";
import { expect, it, vi } from "vitest";
import { DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { codexSemanticToolSpecs } from "../drivers/codex/codex-app-server-driver.js";
import { ADOPTED_RUNNER_POLL_MS, createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

type AdoptedOverride = {
  runnerReconnectGraceMs?: number;
  isAlive: () => Promise<boolean> | boolean;
};

async function createAdoptedRunnerFixture(...codexFlags: string[]) {
  const stateDirectory = await mkdtemp(join(tmpdir(), "runnerd-adopt-grace-"));
  const server = createServer();
  let authority: DurablePrpControlPlane | null = null;
  const sockets = new Set<Duplex>();
  let acceptUpgrades = true;
  let holdAdoptedReady = false;
  let readyGate: Promise<void> | undefined;
  let releaseReadyGate: (() => void) | undefined;
  let liveness: { intervalMs: number; timeoutMs: number } | undefined;
  server.on("upgrade", (request, socket, head) => {
    if (!acceptUpgrades || authority === null) {
      socket.destroy();
      return;
    }
    sockets.add(socket as Duplex);
    socket.once("close", () => sockets.delete(socket as Duplex));
    authority.handleUpgrade(request, socket, "/runner", head, liveness);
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
    codexArgs: fakeCodexArgs(stateDirectory, ...codexFlags),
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
    /** How soon the next connections are closed when the Runner says nothing. */
    closeSilentConnections: (after: { intervalMs: number; timeoutMs: number }) => { liveness = after; },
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

// An adopted, verified Runner loses its connection while its liveness probe starts failing. A probe error proves
// neither exit nor life: a request made then waits, and its caller hears one outcome, the one that really happened.
async function disconnectedAdoptedRunner(options: { graceMs?: number; codexFlags?: string[]; startTurn?: boolean } = {}) {
  const fixture = await createAdoptedRunnerFixture(...(options.codexFlags ?? []));
  const probe = { mode: "alive" as "alive" | "error" | "exited", errors: 0 };
  const adopted = fixture.createAdopted({
    runnerReconnectGraceMs: options.graceMs ?? 60_000,
    isAlive: () => {
      if (probe.mode === "error") {
        probe.errors += 1;
        return Promise.reject(new Error("fixture liveness probe unavailable"));
      }
      return probe.mode === "exited" ? false : process.kill(fixture.runnerPid!, 0);
    },
  });
  try {
    await adopted.transport.request("thread/read", {});
    await vi.waitFor(() => expect(fixture.authority?.activeRunnerConnectionCount()).toBe(1), { timeout: 5_000 });
    const authority = fixture.authority!;
    const turn = options.startTurn
      ? (await adopted.transport.request("turn/start", { input: [{ type: "text", text: "Wait for my message" }] })).turn as { id: string }
      : null;
    fixture.denyUpgrades();
    fixture.dropConnections();
    await vi.waitFor(() => expect(authority.activeRunnerConnectionCount()).toBe(0), { timeout: 5_000 });
    probe.mode = "error";
    const reconnect = async () => {
      fixture.allowUpgrades();
      await vi.waitFor(() => expect(authority.activeRunnerConnectionCount()).toBe(1), { timeout: 10_000 });
    };
    const statuses = (type: string) => authority.store.state.commands.filter((command) => command.type === type).map((command) => command.status);
    // Several probes fail while the request waits.
    const probesFail = async () => {
      const before = probe.errors;
      await vi.waitFor(() => expect(probe.errors).toBeGreaterThan(before + 2), { timeout: 10_000 });
    };
    return { fixture, adopted, probe, turn, reconnect, statuses, probesFail };
  } catch (error) {
    await fixture.cleanup();
    throw error;
  }
}

/** Follows one request without letting it reject unobserved. */
function follow(request: Promise<unknown>) {
  const state = { settled: false, ok: false, message: "" };
  const done = request.then(() => { state.ok = true; }, (error) => { state.message = String((error as Error).message); })
    .finally(() => { state.settled = true; });
  return { state, done };
}

it("keeps an edit waiting through probe errors and applies it once, with one answer, on reconnect", async () => {
  const { fixture, adopted, probe, reconnect, statuses, probesFail } = await disconnectedAdoptedRunner();
  try {
    const edit = follow(adopted.transport.request("thread/goal/set", { objective: "Edited while disconnected", status: "paused" }));
    await probesFail();
    expect(edit.state.settled, edit.state.message).toBe(false);
    // The probe still fails when the Runner returns: its authenticated connection is the proof.
    expect(probe.mode).toBe("error");
    await reconnect();
    await edit.done;
    expect(edit.state).toEqual({ settled: true, ok: true, message: "" });
    expect(statuses("session.goal.set")).toEqual(["completed"]);
    await expect(adopted.transport.request("thread/goal/get", {})).resolves.toEqual(expect.objectContaining({
      goal: expect.objectContaining({ objective: "Edited while disconnected" }) }));
  } finally {
    await fixture.cleanup();
  }
}, 40_000);

it("delivers a person's message once when it is sent, and sent again, inside the window", async () => {
  const { fixture, adopted, probe, turn, reconnect, statuses, probesFail } = await disconnectedAdoptedRunner({
    codexFlags: ["--linger-after-turn-start"], startTurn: true });
  try {
    const send = () => follow(adopted.transport.request("turn/steer", { expectedTurnId: turn!.id, correlationId: "message-1",
      input: [{ type: "text", text: "Change direction" }] }));
    const first = send();
    await probesFail();
    expect(first.state.settled, first.state.message).toBe(false);
    probe.mode = "alive";
    const again = send();
    await reconnect();
    await Promise.all([first.done, again.done]);
    expect([first.state, again.state]).toEqual([{ settled: true, ok: true, message: "" }, { settled: true, ok: true, message: "" }]);
    expect(statuses("turn.steer")).toEqual(["completed"]);
  } finally {
    await fixture.cleanup();
  }
}, 60_000);

it("keeps a turn start waiting through probe errors and starts it once on reconnect", async () => {
  const { fixture, adopted, reconnect, statuses, probesFail } = await disconnectedAdoptedRunner();
  try {
    const start = follow(adopted.transport.request("turn/start", { input: [{ type: "text", text: "Go on" }] }));
    await probesFail();
    expect(start.state.settled, start.state.message).toBe(false);
    await reconnect();
    await start.done;
    expect(start.state).toEqual({ settled: true, ok: true, message: "" });
    expect(statuses("turn.start")).toEqual(["completed"]);
  } finally {
    await fixture.cleanup();
  }
}, 60_000);

it("fails a waiting request at once when the Runner is proven exited", async () => {
  const { fixture, adopted, probe, probesFail } = await disconnectedAdoptedRunner();
  try {
    const edit = follow(adopted.transport.request("thread/goal/set", { objective: "Never applied", status: "paused" }));
    await probesFail();
    expect(edit.state.settled).toBe(false);
    probe.mode = "exited";
    await vi.waitFor(() => expect(edit.state.settled).toBe(true), { timeout: 5_000 });
    expect(edit.state.ok).toBe(false);
    expect(edit.state.message).toMatch(/runnerd exited|native_adopted_runner_exited/);
  } finally {
    await fixture.cleanup();
  }
}, 40_000);

it("fails a waiting request when the grace ends with the Runner still unverified", async () => {
  const { fixture, adopted, probesFail } = await disconnectedAdoptedRunner({ graceMs: 5_000 });
  try {
    const edit = follow(adopted.transport.request("thread/goal/set", { objective: "Never applied", status: "paused" }));
    await probesFail();
    await vi.waitFor(() => expect(edit.state.settled).toBe(true), { timeout: 12_000 });
    expect(edit.state.ok).toBe(false);
    expect(edit.state.message).toContain("native_adopted_runner_identity_unverifiable");
  } finally {
    await fixture.cleanup();
  }
}, 40_000);

it("probes a Runner it cannot verify only at the monitor's pace, however many requests wait", async () => {
  const { fixture, adopted, probe, reconnect } = await disconnectedAdoptedRunner();
  try {
    const waiting = ["First", "Second", "Third"].map((objective) =>
      follow(adopted.transport.request("thread/goal/set", { objective, status: "paused" })));
    await vi.waitFor(() => expect(probe.errors).toBeGreaterThan(0), { timeout: 5_000 });
    const from = Date.now(), before = probe.errors;
    await vi.waitFor(() => expect(Date.now() - from).toBeGreaterThanOrEqual(10_000), { timeout: 15_000 });
    // The monitor's own probes, and at most one from each wait that was already under way.
    const allowed = Math.ceil((Date.now() - from) / ADOPTED_RUNNER_POLL_MS) + waiting.length + 1;
    expect(probe.errors - before).toBeLessThanOrEqual(allowed);
    expect(waiting.map(({ state }) => state.settled)).toEqual([false, false, false]);
    probe.mode = "alive";
    await reconnect();
    await Promise.all(waiting.map(({ done }) => done));
    expect(waiting.map(({ state }) => state.ok)).toEqual([true, true, true]);
  } finally {
    await fixture.cleanup();
  }
}, 60_000);

/** An adopted Runner that connected before any probe of it had an answer. It stays connected for longer than the whole grace. */
async function longConnectedUnprobedRunner(graceMs: number) {
  const fixture = await createAdoptedRunnerFixture();
  const probe = { mode: "error" as "error" | "exited", errors: 0 };
  fixture.closeSilentConnections({ intervalMs: 1_000, timeoutMs: 4_000 });
  fixture.denyUpgrades();
  fixture.holdAdoptedReady();
  const adopted = fixture.createAdopted({
    runnerReconnectGraceMs: graceMs,
    isAlive: () => {
      if (probe.mode === "exited") return false;
      probe.errors += 1;
      return Promise.reject(new Error("fixture liveness probe unavailable"));
    },
  });
  try {
    const opened = adopted.transport.request("thread/read", {});
    await vi.waitFor(() => expect(fixture.authority).not.toBeNull(), { timeout: 5_000 });
    const authority = fixture.authority!;
    fixture.allowUpgrades();
    await vi.waitFor(() => expect(authority.activeRunnerConnectionCount()).toBe(1), { timeout: 10_000 });
    fixture.releaseReady();
    await opened;
    const connectedAt = Date.now();
    await vi.waitFor(() => expect(Date.now() - connectedAt).toBeGreaterThan(graceMs), { timeout: graceMs + 5_000 });
    expect(authority.activeRunnerConnectionCount()).toBe(1);
    const breakConnection = async () => {
      probe.errors = 0;
      fixture.denyUpgrades();
      fixture.dropConnections();
      await vi.waitFor(() => expect(authority.activeRunnerConnectionCount()).toBe(0), { timeout: 5_000 });
      return Date.now();
    };
    return { fixture, adopted, probe, authority, breakConnection };
  } catch (error) {
    await fixture.cleanup();
    throw error;
  }
}

it("gives a long connected Runner that was never probed the whole grace at its first break, and goes on when it returns", async () => {
  const { fixture, adopted, probe, authority, breakConnection } = await longConnectedUnprobedRunner(6_000);
  try {
    await breakConnection();
    const edit = follow(adopted.transport.request("thread/goal/set", { objective: "Edited while disconnected", status: "paused" }));
    await vi.waitFor(() => expect(probe.errors).toBeGreaterThan(5), { timeout: 10_000 });
    expect(edit.state.settled, edit.state.message).toBe(false);
    fixture.allowUpgrades();
    await vi.waitFor(() => expect(authority.activeRunnerConnectionCount()).toBe(1), { timeout: 10_000 });
    await edit.done;
    expect(edit.state).toEqual({ settled: true, ok: true, message: "" });
  } finally {
    await fixture.cleanup();
  }
}, 60_000);

it("still gives up a long connected Runner when the grace after its first break is over", async () => {
  const graceMs = 5_000, { fixture, adopted, breakConnection } = await longConnectedUnprobedRunner(graceMs);
  try {
    const brokeAt = await breakConnection();
    const edit = follow(adopted.transport.request("thread/goal/set", { objective: "Never applied", status: "paused" }));
    await edit.done;
    const took = Date.now() - brokeAt;
    expect(edit.state.message).toContain("native_adopted_runner_identity_unverifiable");
    // The window began at the last look that saw it connected.
    expect(took).toBeGreaterThanOrEqual(graceMs - 2 * ADOPTED_RUNNER_POLL_MS);
    expect(took).toBeLessThan(graceMs + 5_000);
  } finally {
    await fixture.cleanup();
  }
}, 60_000);

it("does not wait for a long connected Runner that is proven exited at its first break", async () => {
  const { fixture, adopted, probe, breakConnection } = await longConnectedUnprobedRunner(6_000);
  try {
    probe.mode = "exited";
    const brokeAt = await breakConnection();
    await vi.waitFor(() => expect(adopted.evidence().runnerExited).toBe(true), { timeout: 5_000 });
    expect(Date.now() - brokeAt).toBeLessThan(3_000);
  } finally {
    await fixture.cleanup();
  }
}, 60_000);

it("gives up a long connected Runner that froze, when the grace after its connection was closed is over", async () => {
  const graceMs = 5_000, { fixture, adopted, probe, authority } = await longConnectedUnprobedRunner(graceMs);
  try {
    // The process stands still. Nobody closes its connection but the server's own ping, and it could dial again at any time.
    probe.errors = 0;
    process.kill(fixture.runnerPid!, "SIGSTOP");
    await vi.waitFor(() => expect(authority.activeRunnerConnectionCount()).toBe(0), { timeout: 10_000, interval: 50 });
    const closedAt = Date.now();
    expect(probe.errors).toBeLessThanOrEqual(1);
    const edit = follow(adopted.transport.request("thread/goal/set", { objective: "Never applied", status: "paused" }));
    await edit.done;
    const took = Date.now() - closedAt;
    expect(edit.state.message).toContain("native_adopted_runner_identity_unverifiable");
    expect(took).toBeGreaterThanOrEqual(graceMs - 2 * ADOPTED_RUNNER_POLL_MS);
    expect(took).toBeLessThan(graceMs + 5_000);
  } finally {
    await fixture.cleanup();
  }
}, 60_000);
