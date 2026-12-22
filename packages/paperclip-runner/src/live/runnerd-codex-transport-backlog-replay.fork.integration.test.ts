// A Runner that reattaches after a long absence sends every event it committed meanwhile. The transport hands them to the
// driver in slices that wait for the driver to read, so the notification queue's bound never ends the session.
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach, describe, expect, it, vi } from "vitest";
import { decodeDurablePrpCheckpoint, type DurablePrpCheckpoint, type DurablePrpControlPlane } from "../control-plane/durable-prp-control-plane.js";
import { runnerDeliveryOf, type CodexRpcNotification } from "../drivers/codex/app-server-transport.js";
import { makeDriver } from "../drivers/codex/codex-app-server-driver.test-support.js";
import { SyntheticRunnerPeer, type SyntheticEvent } from "../../test/support/synthetic-runner-peer.js";
import { createCapabilityRunnerdCodexTransport } from "./runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex } from "../../test/support/runnerd-transport.js";

const identity = {
  runnerInstanceId: "runner-backlog", environmentLeaseId: "lease-backlog", runId: "run-backlog",
  normalizedSessionId: "session-backlog", turnId: "turn-backlog", itemId: "item-backlog",
};
type Bundle = ReturnType<typeof createCapabilityRunnerdCodexTransport>;
type Notifications = AsyncIterator<CodexRpcNotification>;

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

/** A working turn's output: commands that start and finish, and now and then a streamed delta, which no checkpoint keeps. */
const output = (index: number, bytes = 40): SyntheticEvent => index % 8 === 7
  ? { eventType: "item.delta", payload: { itemId: "answer", kind: "agentMessage", text: "x".repeat(bytes) } }
  : { eventType: index % 2 === 0 ? "item.started" : "item.completed", payload: { itemId: `command-${index >> 1}`, kind: "commandExecution",
    status: index % 2 === 0 ? "inProgress" : "completed", text: "x".repeat(bytes) } };
const backlog = (count: number, bytes?: number) => Array.from({ length: count }, (_, index) => output(index, bytes));

async function session() {
  const root = await mkdtemp(join(tmpdir(), "runnerd-backlog-"));
  const runner = new SyntheticRunnerPeer(identity, join(root, "runner"));
  let core!: DurablePrpControlPlane;
  const bundles: Bundle[] = [];
  let checkpoint: DurablePrpCheckpoint | null = null;
  cleanups.push(async () => {
    for (const bundle of bundles) await bundle.detachControllerForRestart().catch(() => undefined);
    runner.exit();
    await rm(root, { recursive: true, force: true });
  });
  const options = {
    runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: fakeCodex, stateDirectory: root, prpIdentity: identity,
    lifecyclePolicy: { mode: "warm" as const, idleTimeoutMs: 60_000 },
    environment: { HOME: root, PATH: "/usr/bin:/bin" }, sourceCodexHome: join(root, "absent-source-home"),
    readRunnerState: runner.durableState,
  };
  const registration = (adopted: boolean) => async (next: DurablePrpControlPlane) => {
    core = next;
    next.setCheckpointPersistence(async saved => { checkpoint = saved; });
    await next.start();
    return { connectUrl: next.connectUrl, release: () => undefined,
      ...(adopted ? { activate: async () => { void runner.connect(next.connectUrl); } } : {}) };
  };
  const first = createCapabilityRunnerdCodexTransport({ ...options, controlPlaneRegistration: registration(false), runnerProcessLauncher: runner.launch });
  bundles.push(first);
  await first.transport.request("thread/start", { cwd: root, dynamicTools: [] });
  await first.transport.request("turn/start", { input: [{ type: "text", text: "Work through a long stop." }] });
  /** What a restarted controller finds: in production the control plane's saved checkpoint, not its files. */
  const restore = async () => {
    if (checkpoint === null) return;
    await rm(join(root, "control-plane"), { recursive: true, force: true });
    decodeDurablePrpCheckpoint(checkpoint.records).restoreSessionDirectory(root);
  };
  const attach = (extra: Partial<Parameters<typeof createCapabilityRunnerdCodexTransport>[0]> = {}) => {
    const bundle = createCapabilityRunnerdCodexTransport({
      ...options, controlPlaneRegistration: registration(!("adoptExistingRunner" in extra)), resumeDynamicTools: [], resumeActiveTurnId: runner.activeTurnId,
      resumeProviderSession: { driverSessionId: runner.threadId, providerSessionId: runner.providerSessionId },
      runnerProcessLauncher: () => { throw new Error("duplicate runner spawn attempted"); },
      adoptExistingRunner: { pid: process.pid, processGroupId: null, startedAt: new Date(0).toISOString(), signal: () => true, isAlive: () => runner.alive },
      ...extra,
    });
    bundles.push(bundle);
    return bundle;
  };
  /** The run's transcript holds everything through this Runner event, as the database reports it to the next controller. */
  const applied = (sourceSeq: number) => ({ applicationFrontier: async () => ({ sourceEventId: `synthetic:${sourceSeq}`, sourceSeq, committed: [] }) });
  return { root, applied, runner, first, attach, restore, core: () => core };
}

/** Read until the notification of `lastSourceSeq`; the Runner events delivered, in order. */
async function readThrough(notifications: Notifications, lastSourceSeq: number): Promise<number[]> {
  const seen: number[] = [];
  while (seen.at(-1) !== lastSourceSeq) {
    const next = await notifications.next();
    if (next.done) throw new Error(`notifications ended after Runner event ${seen.at(-1) ?? "none"}`);
    const delivery = runnerDeliveryOf(next.value);
    if (delivery !== undefined) seen.push(delivery.sourceSeq);
  }
  return seen;
}
const range = (from: number, through: number) => Array.from({ length: through - from + 1 }, (_, index) => from + index);

describe("a reattach with a committed backlog", () => {
  it.each([
    { name: "3,000 events", count: 3_000, bytes: 40 },
    { name: "1,200 events over 4 MiB", count: 1_200, bytes: 4_000 },
    { name: "20,000 events", count: 20_000, bytes: 40 },
  ])("delivers $name in order, once each, and the session goes on", async ({ count, bytes }) => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(count, bytes));
    const last = runner.lastSourceSeq;

    const failures: string[] = [];
    let attached: Bundle | null = null;
    while (attached === null && failures.length < 3) {
      const bundle = attach(applied(acked));
      try {
        await bundle.transport.request("thread/read", {});
        attached = bundle;
      } catch (error) {
        failures.push(String(error));
        await bundle.detachControllerForRestart();
        await restore();
      }
    }
    expect(failures).toEqual([]);
    const second = attached!;
    const notifications = second.transport.notifications()[Symbol.asyncIterator]();
    const seen = await readThrough(notifications, last);
    expect(seen).toEqual(range(acked, last));

    runner.emit(output(0));
    expect(await readThrough(notifications, last + 1)).toEqual([last + 1]);
  }, 120_000);

  it("delivers a short backlog in one pass, before the driver asks for anything", async () => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(1_000));
    const second = attach(applied(acked));
    await second.transport.request("thread/read", {});
    const notifications = second.transport.notifications()[Symbol.asyncIterator]();
    // Every read is answered from the queue: no task runs between two of them, so no later slice could have filled it.
    let passes = 0;
    const nextTask = setImmediate(() => { passes += 1; });
    const seen = await readThrough(notifications, runner.lastSourceSeq);
    clearImmediate(nextTask);
    expect(passes).toBe(0);
    expect(seen).toEqual(range(acked, runner.lastSourceSeq));
  }, 60_000);

  it("neither loses nor repeats an event when a second controller takes over during the replay", async () => {
    const count = 9_000;
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    // Items only: a streamed delta is in no checkpoint, so a controller that is lost takes the ones it acknowledged with it.
    runner.emit(...backlog(count).filter(event => event.eventType !== "item.delta"));
    const last = runner.lastSourceSeq;
    const second = attach(applied(acked));
    await second.transport.request("thread/read", {});
    const reached = acked + 1_500;
    const before = await readThrough(second.transport.notifications()[Symbol.asyncIterator](), reached);
    await second.detachControllerForRestart();
    await restore();
    // What the first replay did not reach is still the Runner's, or in the journal.
    const third = attach(applied(reached));
    await third.transport.request("thread/read", {});
    const after = await readThrough(third.transport.notifications()[Symbol.asyncIterator](), last);
    // The event the transcript last applied is delivered again, as at every exact reattach.
    expect([...before, ...after.slice(1)]).toEqual(range(acked, last));
    expect(after[0]).toBe(reached);
  }, 120_000);

  it("keeps the order when the Runner goes on producing during the replay", async () => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(5_000));
    const second = attach(applied(acked));
    await second.transport.request("thread/read", {});
    const notifications = second.transport.notifications()[Symbol.asyncIterator]();
    const seen = await readThrough(notifications, acked + 700);
    runner.emit(...backlog(2_500));
    seen.push(...await readThrough(notifications, acked + 4_900));
    runner.emit(...backlog(300));
    seen.push(...await readThrough(notifications, runner.lastSourceSeq));
    expect(seen).toEqual(range(acked, runner.lastSourceSeq));
  }, 60_000);

  it.each([1_500, 7_000])("delivers every event once when the connection breaks after %i of 9,000", async (sent) => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(9_000));
    runner.cutAfterSourceSeq = acked + sent;
    const second = attach(applied(acked));
    const reading = second.transport.request("thread/read", {});
    await vi.waitFor(() => expect(runner.cutAfterSourceSeq).toBeNull(), { timeout: 10_000 });
    void runner.reconnect();
    await reading;
    const seen = await readThrough(second.transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
    expect(seen).toEqual(range(acked, runner.lastSourceSeq));
  }, 60_000);

  it("delivers the backlog of a Runner that lost its connection under a controller that stayed", async () => {
    const { runner, first } = await session();
    const notifications = first.transport.notifications()[Symbol.asyncIterator]();
    const start = runner.lastSourceSeq;
    await readThrough(notifications, start);
    runner.disconnect();
    runner.emit(...backlog(9_000));
    void runner.reconnect();
    expect(await readThrough(notifications, runner.lastSourceSeq)).toEqual(range(start + 1, runner.lastSourceSeq));
  }, 60_000);

  it.each([3_000, 20_000])("waits for a driver that never reads %i events, and an interrupt and a stop still get through", async (count) => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(count));
    const last = runner.lastSourceSeq;
    const second = attach(applied(acked));
    await second.transport.request("thread/read", {});
    if (count > 4_096) {
      // The journal keeps what nobody has read, so the Runner is still holding the rest.
      await vi.waitFor(() => expect(runner.ackedSourceSeq).toBeGreaterThan(acked + 2_000));
      expect(runner.ackedSourceSeq).toBeLessThan(acked + 4_096);
    }
    const interruptedAt = performance.now();
    await second.transport.request("turn/interrupt", {});
    const interruptMs = performance.now() - interruptedAt;
    const closingAt = performance.now();
    await second.transport.close();
    const closeMs = performance.now() - closingAt;
    expect(runner.executed.filter(type => ["turn.interrupt", "runner.suspend"].includes(type))).toEqual(["turn.interrupt", "runner.suspend"]);
    expect(runner.alive).toBe(false);
    expect(runner.ackedSourceSeq).toBeGreaterThan(last);
    expect(interruptMs).toBeLessThan(10_000);
    expect(closeMs).toBeLessThan(10_000);
  }, 60_000);

  it("stops a replay nobody reads without a command before the stop", async () => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(20_000));
    const second = attach(applied(acked));
    await second.transport.request("thread/read", {});
    const closingAt = performance.now();
    await second.transport.close();
    expect(performance.now() - closingAt).toBeLessThan(10_000);
    expect(runner.executed.at(-1)).toBe("runner.suspend");
  }, 60_000);

  it.each([3_000, 20_000])("finds the turn that ended while no controller was attached, %i events back", async (count) => {
    const { root, runner, first, attach, applied, restore } = await session();
    const turnId = runner.activeTurnId!;
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(count));
    runner.completeTurn();
    const last = runner.lastSourceSeq;
    const second = attach({ ...applied(acked), resumeActiveTurnId: turnId });
    const driver = makeDriver([], { transportFactory: () => second.transport });
    const recovery = await driver.recoverSession({ runId: identity.runId, normalizedSessionId: identity.normalizedSessionId, driverSessionId: runner.threadId,
      providerSessionId: runner.providerSessionId, activeTurnId: turnId, lastSourceSequence: 0, workingDirectory: root } as never);
    expect(recovery).toMatchObject({ recovered: true });
    await vi.waitFor(() => expect(runner.ackedSourceSeq).toBe(last), { timeout: 10_000 });
    expect(second.evidence().diagnostics.filter(message => /bound exceeded|too many events|window advanced/.test(message))).toEqual([]);
  }, 60_000);

  it("reattaches to a relaunched Runner whose resumed session is reported behind its backlog", async () => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(9_000));
    runner.restoresProvider = true;
    const second = attach({ ...applied(acked), adoptExistingRunner: undefined, resumeProviderSession: undefined, runnerProcessLauncher: runner.launch });
    await second.transport.request("thread/read", {});
    const seen = await readThrough(second.transport.notifications()[Symbol.asyncIterator](), acked + 9_000);
    expect(seen).toEqual(range(acked, acked + 9_000));
  }, 60_000);

  it.each([
    { provider: "codex" }, { provider: "opencode" }, { provider: "pi_rpc" }, { provider: "acpx", acpxAgent: "claude" },
  ] as const)("serves %o", async (profile) => {
    const { runner, first, attach, applied, restore } = await session();
    await first.detachControllerForRestart();
    await restore();
    const acked = runner.ackedSourceSeq;
    runner.emit(...backlog(6_000));
    const second = attach({ ...applied(acked), ...profile });
    await second.transport.request("thread/read", {});
    const seen = await readThrough(second.transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
    expect(seen).toEqual(range(acked, runner.lastSourceSeq));
  }, 60_000);
});

describe("live events", () => {
  it.each(["a first session", "a session whose replay has ended"])("still end %s that a driver leaves unread past the queue's bound", async (kind) => {
    const { runner, first, attach, applied, restore } = await session();
    let transport = first.transport;
    if (kind !== "a first session") {
      await first.detachControllerForRestart();
      await restore();
      const acked = runner.ackedSourceSeq;
      runner.emit(...backlog(3_000));
      const second = attach(applied(acked));
      await second.transport.request("thread/read", {});
      transport = second.transport;
      await readThrough(transport.notifications()[Symbol.asyncIterator](), runner.lastSourceSeq);
      // The delivery task that finds nothing left ends the replay.
      await new Promise<void>(resolveTask => setImmediate(() => setImmediate(resolveTask)));
    }
    runner.emit(...backlog(2_100));
    await vi.waitFor(() => expect(transport.request("turn/interrupt", {})).rejects.toThrow("PRP provider notification queue bound exceeded"), { timeout: 10_000 });
  }, 60_000);
});
