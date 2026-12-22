// The real Runner's side of runnerd-codex-transport-backlog-replay and -kept: its own outbox, its own replay in one pass, its
// provider still producing behind it, and its own way to the next run. In its own file so that Vitest runs them side by side.
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, expect, it, vi } from "vitest";
import { decodeDurablePrpCheckpoint, type DurablePrpCheckpoint, type DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { runnerDeliveryOf } from "../drivers/codex/app-server-transport.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex, fakeCodexArgs } from "../../test/support/runnerd-transport.js";

const identity = {
  runnerInstanceId: "runner-backlog", environmentLeaseId: "lease-backlog", runId: "run-backlog",
  normalizedSessionId: "session-backlog", turnId: "turn-backlog", itemId: "item-backlog",
};
const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

/** A Runner whose provider writes `deltas` in one burst, asks for a tool and ends its turn, with no controller from the start of it. */
async function detachedRunner(deltas: number) {
  const root = await mkdtemp(join(tmpdir(), "runnerd-real-backlog-"));
  const server = createServer();
  let authority: DurablePrpControlPlane | null = null, routeOwner: object | null = null;
  server.on("upgrade", (request, socket, head) => {
    if (authority) authority.handleUpgrade(request, socket, "/runner", head);
    else socket.destroy();
  });
  await new Promise<void>(resolveListen => server.listen(0, "127.0.0.1", resolveListen));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a listener");
  let checkpoint: DurablePrpCheckpoint | null = null;
  let pid: number | null = null;
  const bundles: Array<ReturnType<typeof createCapabilityRunnerdCodexTransport>> = [];
  cleanups.push(async () => {
    for (const bundle of bundles.slice(1).reverse()) await bundle.transport.close().catch(() => undefined);
    await bundles[0]?.detachControllerForRestart().catch(() => undefined);
    if (pid !== null) { try { process.kill(-pid, "SIGKILL"); } catch { /* It has exited. */ } }
    server.closeAllConnections();
    await new Promise<void>(resolveClose => server.close(() => resolveClose()));
    await rm(root, { recursive: true, force: true });
  });
  const options = {
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, stateDirectory: root, prpIdentity: identity,
    codexArgs: fakeCodexArgs(root, "--split-event-burst", "--split-event-prefix-count", String(deltas)),
    lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 }, runnerReconnectGraceMs: 60_000,
    controlPlaneRegistration: async (next: DurablePrpControlPlane) => {
      // A warm attachment registers the same control plane again, for the run it attaches.
      if (next !== authority) next.setCheckpointPersistence(async saved => { checkpoint = saved; });
      const owner = routeOwner = {};
      authority = next;
      return { connectUrl: `ws://127.0.0.1:${address.port}/runner`, release: () => { if (routeOwner === owner) authority = null; } };
    },
  };
  const dynamicTools = [{ name: "get_task_context", description: "Read the task.", inputSchema: { type: "object", properties: {}, additionalProperties: false } }];
  const first = createCapabilityRunnerdCodexTransport(options);
  bundles.push(first);
  const opened = (await first.transport.request("thread/start", { cwd: root, dynamicTools })).thread as { id: string; sessionId: string };
  pid = first.evidence().runnerPid;
  const startedAt = first.transport.processInfo!().startedAt;
  const turn = (await first.transport.request("turn/start", { input: [{ type: "text", text: "Produce a long output." }] })).turn as { id: string };
  await first.detachControllerForRestart();
  return {
    runnerState: async () => JSON.parse(await readFile(join(root, "runner", "runner-state.json"), "utf8")) as { nextSourceSeq: number; outbox: unknown[] },
    journal: () => authority!.store.state,
    /** The next controller, with what the last one saved. */
    reattach: async () => {
      await rm(join(root, "control-plane"), { recursive: true, force: true });
      decodeDurablePrpCheckpoint(checkpoint!.records).restoreSessionDirectory(root);
      const second = createCapabilityRunnerdCodexTransport({
        ...options, resumeDynamicTools: dynamicTools, resumeActiveTurnId: turn.id,
        resumeProviderSession: { driverSessionId: opened.id, providerSessionId: opened.sessionId },
        runnerProcessLauncher: () => { throw new Error("duplicate runner spawn attempted"); },
        adoptExistingRunner: { pid: pid!, processGroupId: pid, startedAt, signal: () => true,
          isAlive: () => { try { process.kill(pid!, 0); return true; } catch { return false; } } },
      });
      bundles.push(second);
      const calls: unknown[] = [];
      second.transport.setServerRequestHandler(async (request) => { calls.push(request.params); return { success: true, contentItems: [] }; });
      await second.transport.request("thread/read", {});
      return { second, calls, notifications: second.transport.notifications()[Symbol.asyncIterator]() };
    },
  };
}

/** The numbers in the provider's burst, "first-0first-1…", as the driver got them. */
const written = (deltas: string[]) => (deltas.join("").match(/first-\d+/g) ?? []).map(text => Number(text.slice(6)));

it("reattaches the real Runner to the backlog its provider produced while no controller was attached", async () => {
  const { runnerState, reattach } = await detachedRunner(4_096);
  // More than the notification queue holds. The provider is still producing: the rest follows the replay as live output.
  await vi.waitFor(async () => expect((await runnerState()).outbox.length).toBeGreaterThan(2_600), { timeout: 90_000, interval: 250 });
  const last = (await runnerState()).nextSourceSeq - 1;
  const { calls, notifications } = await reattach();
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
  const replayed = written(deltas);
  expect(replayed).toEqual(Array.from({ length: 4_096 - replayed[0]! }, (_, index) => replayed[0]! + index));
  expect(replayed.length).toBeGreaterThan(2_048);
}, 120_000);

it("takes the real Runner to the next run while all 2,500 deltas of the last one are unread", async () => {
  const count = 2_500;
  const { runnerState, journal, reattach } = await detachedRunner(count);
  // The provider has written its burst and waits for the answer to its tool call.
  await vi.waitFor(async () => expect((await runnerState()).outbox.length).toBeGreaterThan(count - 200), { timeout: 90_000, interval: 250 });
  const { second, notifications } = await reattach();
  const deltas: string[] = [], seen: number[] = [];
  const next = async () => {
    const notification = await notifications.next();
    if (notification.done) throw new Error("notifications ended");
    const delivery = runnerDeliveryOf(notification.value);
    if (delivery) seen.push(delivery.sourceSeq);
    if (notification.value.method === "item/agentMessage/delta") deltas.push(String(notification.value.params?.delta));
    return notification.value.method;
  };
  await vi.waitFor(() => expect(journal().committedEvents.some(event => event.eventType === "turn.completed")).toBe(true), { timeout: 60_000, interval: 50 });
  // The driver reads only when the next run is attached, and the Runner attaches it only when its outbox is acknowledged.
  await second.transport.attachRun!({ runId: "run-next", turnId: "turn-next", itemId: "item-next" });
  expect(journal().identity.runId).toBe("run-next");
  while (await next() !== "turn/completed");
  const distinct = [...new Set(seen)];
  expect(distinct).toEqual([...distinct].sort((a, b) => a - b));
  const replayed = written(deltas);
  expect(replayed).toEqual(Array.from({ length: count - replayed[0]! }, (_, index) => replayed[0]! + index));
  expect(replayed.length).toBeGreaterThan(count - 200);
  // The Runner serves the next run.
  expect(await second.transport.request("thread/read", {})).toMatchObject({ thread: { id: expect.any(String) } });
}, 180_000);
