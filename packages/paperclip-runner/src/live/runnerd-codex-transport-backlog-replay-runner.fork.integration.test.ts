// The real Runner's side of runnerd-codex-transport-backlog-replay: its own outbox, its own replay in one pass, and its
// provider still producing behind it. In its own file so that Vitest runs the two side by side.
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, it, vi } from "vitest";
import { decodeDurablePrpCheckpoint, type DurablePrpCheckpoint, type DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { runnerDeliveryOf } from "../drivers/codex/app-server-transport.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

const identity = {
  runnerInstanceId: "runner-backlog", environmentLeaseId: "lease-backlog", runId: "run-backlog",
  normalizedSessionId: "session-backlog", turnId: "turn-backlog", itemId: "item-backlog",
};

it("reattaches the real Runner to the backlog its provider produced while no controller was attached", async () => {
  const root = await mkdtemp(join(tmpdir(), "runnerd-real-backlog-"));
  const server = createServer();
  let authority: DurablePrpControlPlane | null = null;
  server.on("upgrade", (request, socket, head) => {
    if (authority) authority.handleUpgrade(request, socket, "/runner", head);
    else socket.destroy();
  });
  await new Promise<void>(resolveListen => server.listen(0, "127.0.0.1", resolveListen));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a listener");
  let checkpoint: DurablePrpCheckpoint | null = null;
  const options = {
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, stateDirectory: root, prpIdentity: identity,
    codexArgs: fakeCodexArgs(root, "--split-event-burst", "--split-event-prefix-count", "4096"),
    lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 }, runnerReconnectGraceMs: 60_000,
    controlPlaneRegistration: async (next: DurablePrpControlPlane) => {
      next.setCheckpointPersistence(async saved => { checkpoint = saved; });
      authority = next;
      return { connectUrl: `ws://127.0.0.1:${address.port}/runner`, release: () => { if (authority === next) authority = null; } };
    },
  };
  const dynamicTools = [{ name: "get_task_context", description: "Read the task.", inputSchema: { type: "object", properties: {}, additionalProperties: false } }];
  const first = createCapabilityRunnerdCodexTransport(options);
  let second: ReturnType<typeof createCapabilityRunnerdCodexTransport> | undefined;
  let pid: number | null = null;
  try {
    const opened = (await first.transport.request("thread/start", { cwd: root, dynamicTools })).thread as { id: string; sessionId: string };
    pid = first.evidence().runnerPid;
    const startedAt = first.transport.processInfo!().startedAt;
    const turn = (await first.transport.request("turn/start", { input: [{ type: "text", text: "Produce a long output." }] })).turn as { id: string };
    await first.detachControllerForRestart();
    const runnerState = async () => JSON.parse(await readFile(join(root, "runner", "runner-state.json"), "utf8")) as { nextSourceSeq: number; outbox: unknown[] };
    // More than the notification queue holds. The provider is still producing: the rest follows the replay as live output.
    await vi.waitFor(async () => expect((await runnerState()).outbox.length).toBeGreaterThan(2_600), { timeout: 90_000, interval: 250 });
    const last = (await runnerState()).nextSourceSeq - 1;

    await rm(join(root, "control-plane"), { recursive: true, force: true });
    decodeDurablePrpCheckpoint(checkpoint!.records).restoreSessionDirectory(root);
    second = createCapabilityRunnerdCodexTransport({
      ...options, resumeDynamicTools: dynamicTools, resumeActiveTurnId: turn.id,
      resumeProviderSession: { driverSessionId: opened.id, providerSessionId: opened.sessionId },
      runnerProcessLauncher: () => { throw new Error("duplicate runner spawn attempted"); },
      adoptExistingRunner: { pid: pid!, processGroupId: pid, startedAt, signal: () => true,
        isAlive: () => { try { process.kill(pid!, 0); return true; } catch { return false; } } },
    });
    const calls: unknown[] = [];
    second.transport.setServerRequestHandler(async (request) => { calls.push(request.params); return { success: true, contentItems: [] }; });
    await second.transport.request("thread/read", {});
    const notifications = second.transport.notifications()[Symbol.asyncIterator]();
    const deltas: string[] = [];
    const seen: number[] = [];
    for (;;) {
      const next = await notifications.next();
      if (next.done) throw new Error("notifications ended");
      const delivery = runnerDeliveryOf(next.value);
      if (delivery) seen.push(delivery.sourceSeq);
      if (next.value.method === "item/agentMessage/delta") deltas.push(String(next.value.params?.delta));
      if (next.value.method === "turn/completed") break;
    }
    expect(calls).toHaveLength(1);
    // Everything from the first event after the lost controller's cursor, once and in order, then the turn's live end.
    const distinct = [...new Set(seen)];
    expect(distinct).toEqual([...distinct].sort((a, b) => a - b));
    expect(distinct.at(-1)).toBeGreaterThan(last);
    const replayed = deltas.join("").match(/first-\d+/g)!.map(text => Number(text.slice(6)));
    expect(replayed).toEqual(Array.from({ length: 4_096 - replayed[0]! }, (_, index) => replayed[0]! + index));
    expect(replayed.length).toBeGreaterThan(2_048);
  } finally {
    await second?.transport.close().catch(() => undefined);
    await first.detachControllerForRestart().catch(() => undefined);
    if (pid !== null) { try { process.kill(-pid, "SIGKILL"); } catch { /* It has exited. */ } }
    server.closeAllConnections();
    await new Promise<void>(resolveClose => server.close(() => resolveClose()));
    await rm(root, { recursive: true, force: true });
  }
}, 120_000);
