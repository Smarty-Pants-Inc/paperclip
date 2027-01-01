import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { Duplex } from "node:stream";
import { expect, it, vi } from "vitest";
import { DurablePrpControlPlane, spawnRunner } from "./durable-prp-control-plane.js";

const identity = {
  runnerInstanceId: "runner-sign-in", environmentLeaseId: "lease-sign-in", runId: "run-sign-in",
  normalizedSessionId: "session-sign-in", turnId: "turn-sign-in", itemId: "item-sign-in",
};
const runnerVersion = "0.3.0";
const runnerDigest = `sha256:${"a".repeat(64)}`;

it.each([false, true])("ends a pong-only connection after two timely ticks (server stalled: %s)", async stalled => {
  const root = mkdtempSync(join(tmpdir(), "runner-sign-in-"));
  const core = new DurablePrpControlPlane({
    stateDirectory: root, identity, expectedRunnerVersion: runnerVersion, expectedRunnerDigest: runnerDigest,
  });
  const server = createServer();
  let socket!: Duplex;
  server.on("upgrade", (request, peer, head) => {
    socket = peer;
    core.handleUpgrade(request, peer, "/runner", head);
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  try {
    vi.useFakeTimers({ toFake: ["Date", "setInterval", "clearInterval"] });
    const client = new WebSocket(`ws://127.0.0.1:${(server.address() as { port: number }).port}/runner`);
    await new Promise<void>((resolve, reject) => {
      client.onopen = () => resolve();
      client.onerror = reject;
    });
    // No application messages. The WebSocket itself answers the server's pings.
    const tick = async () => {
      const result = Promise.race([
        once(socket, "data").then(([chunk]) => chunk[0] & 0x0f),
        once(socket, "close").then(() => "closed"),
      ]);
      vi.advanceTimersByTime(20_000);
      return result;
    };
    expect(await tick()).toBe(0x0a);
    if (stalled) {
      vi.setSystemTime(Date.now() + 60_000);
      expect(await tick()).toBe(0x0a);
      expect(await tick()).toBe(0x0a);
    }
    expect(await tick()).toBe("closed");
  } finally {
    vi.useRealTimers();
    await core.stop();
    server.close();
    rmSync(root, { recursive: true, force: true });
  }
});

it("admits a slow Runner, lets admission finish past the deadline and accepts its reconnect", async () => {
  const root = mkdtempSync(join(tmpdir(), "runner-admission-"));
  const server = createServer();
  let socket!: Duplex;
  let upgrades = 0;
  const core = new DurablePrpControlPlane({
    stateDirectory: join(root, "core"), identity, expectedRunnerVersion: runnerVersion, expectedRunnerDigest: runnerDigest,
    beforeAuthenticatedConnection: async () => {
      // Hold durable admission after proof verification through two more heartbeats.
      for (let i = 0; i < 2; i++) await once(socket, "data");
    },
  });
  server.on("upgrade", (request, peer, head) => {
    upgrades++;
    socket = peer;
    core.handleUpgrade(request, peer, "/runner", head, { intervalMs: 500, timeoutMs: 90_000 });
    // Deliver the Runner's hello only after the first ping, still within its challenge budget.
    peer.pause();
    setTimeout(() => peer.resume(), 650);
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const runner = spawnRunner({
    connectUrl: `ws://127.0.0.1:${(server.address() as { port: number }).port}/runner`,
    stateDirectory: join(root, "runner"), identity, ticket: core.issueBootstrapTicket(),
    runnerVersion, runnerDigest, maxOutboxBytes: 16 * 1024 * 1024, p0ReserveBytes: 1024 * 1024,
  });
  try {
    for (const count of [1, 2]) {
      if (count === 2) core.disconnectActiveRunner();
      await vi.waitFor(() => expect(core.store.state.connectionCount).toBe(count), { timeout: 5_000 });
      expect(core.activeRunnerConnectionCount()).toBe(1);
      expect(upgrades).toBe(count);
    }
  } finally {
    runner.child.kill("SIGKILL");
    await runner.completion;
    await core.stop();
    server.close();
    rmSync(root, { recursive: true, force: true });
  }
}, 15_000);
