// A session whose Runner goes on working while no controller is attached, for the tests of the backlog it hands over then.
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { afterEach } from "vitest";
import { decodeDurablePrpCheckpoint, type DurablePrpCheckpoint, type DurablePrpControlPlane } from "../../src/control-plane/durable-prp-control-plane.js";
import { runnerDeliveryOf, type CodexRpcNotification } from "../../src/drivers/codex/app-server-transport.js";
import { createCapabilityRunnerdCodexTransport } from "../../src/live/runnerd-codex-transport.js";
import { defaultCapabilityRunnerdBinary, fakeCodex } from "./runnerd-transport.js";
import { SyntheticRunnerPeer, type SyntheticEvent } from "./synthetic-runner-peer.js";

export const identity = {
  runnerInstanceId: "runner-backlog", environmentLeaseId: "lease-backlog", runId: "run-backlog",
  normalizedSessionId: "session-backlog", turnId: "turn-backlog", itemId: "item-backlog",
};
export type Bundle = ReturnType<typeof createCapabilityRunnerdCodexTransport>;
export type Notifications = AsyncIterator<CodexRpcNotification>;

const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => { for (const cleanup of cleanups.splice(0).reverse()) await cleanup(); });

/** A working turn's output: commands that start and finish, and now and then a streamed delta, which no checkpoint keeps. */
export const output = (index: number, bytes = 40): SyntheticEvent => index % 8 === 7
  ? { eventType: "item.delta", payload: { itemId: "answer", kind: "agentMessage", text: "x".repeat(bytes) } }
  : { eventType: index % 2 === 0 ? "item.started" : "item.completed", payload: { itemId: `command-${index >> 1}`, kind: "commandExecution",
    status: index % 2 === 0 ? "inProgress" : "completed", text: "x".repeat(bytes) } };
export const backlog = (count: number, bytes?: number) => Array.from({ length: count }, (_, index) => output(index, bytes));

export async function session() {
  const root = await mkdtemp(join(tmpdir(), "runnerd-backlog-"));
  const runner = new SyntheticRunnerPeer(identity, join(root, "runner"));
  let core!: DurablePrpControlPlane;
  const bundles: Bundle[] = [];
  let checkpoint: DurablePrpCheckpoint | null = null;
  /** How many tasks the database takes to save a checkpoint. */
  const saving = { tasks: 0 };
  /** While this is set, the registration of the next run on the same control plane is not answered. */
  const nextRun: { registered: Promise<void> | null } = { registered: null };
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
    // A warm attachment registers the same control plane again, for the run it attaches.
    if (next === core) {
      await nextRun.registered;
      return { connectUrl: next.connectUrl, release: () => undefined };
    }
    core = next;
    next.setCheckpointPersistence(async saved => {
      for (let task = 0; task < saving.tasks; task += 1) await new Promise<void>(resolve => { setImmediate(resolve); });
      checkpoint = saved;
    });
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
  return { root, saving, nextRun, applied, runner, first, attach, restore, core: () => core };
}

/** Read until the notification of `lastSourceSeq`; the Runner events delivered, in order. */
export async function readThrough(notifications: Notifications, lastSourceSeq: number): Promise<number[]> {
  const seen: number[] = [];
  while (seen.at(-1) !== lastSourceSeq) {
    const next = await notifications.next();
    if (next.done) throw new Error(`notifications ended after Runner event ${seen.at(-1) ?? "none"}`);
    const delivery = runnerDeliveryOf(next.value);
    if (delivery !== undefined) seen.push(delivery.sourceSeq);
  }
  return seen;
}
export const range = (from: number, through: number) => Array.from({ length: through - from + 1 }, (_, index) => from + index);
