// Fork: a Runner has fallen silent, and the server stops its sandbox. From then on nobody asks that sandbox again and again whether the
// Runner still lives in it, or whether it has saved its state: the message that waits is heard sooner. A sandbox that is being woken refuses
// with the same words, and is asked until it answers. Real queue, worker, PostgreSQL, executor, Runner and server passes. The provider is a
// stand-in at its plug-in's RPC edge. As the real one, it refuses every command to a stopped sandbox.
import { randomUUID } from "node:crypto";
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { environmentLeases, environments } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { resolveEnvironmentExecutionTarget } from "../environment-execution-target.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { prepareStoppedSandboxForRecovery, prepareUnconfirmedSourceSandboxStop } from "../sandbox-stop-and-retain.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { registerOwnershipReconciliationWork } from "./native-finalization-reconciler.js";
import { readRemoteRunnerRecoveryProbe } from "./remote-runner-recovery-probe.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a message after the server has stopped a silent Runner's sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task, frozen: number[] = [];
  let stopServer = async () => {}, woken = () => false;
  const signal = (name: NodeJS.Signals) => { for (const pid of frozen) try { process.kill(pid, name); } catch { /* already gone */ } };
  afterEach(async () => {
    signal("SIGCONT");
    frozen = [];
    await stopServer();
    await t?.close();
  });

  /** The box's processes with this in their command line neither answer nor end. */
  function freeze(named: string) {
    const network = readlinkSync(`/proc/${[...t.boxes.values()].at(-1)!.pid}/ns/net`);
    const found = readdirSync("/proc").filter(id => /^\d+$/.test(id)).filter(id => {
      try { return readlinkSync(`/proc/${id}/ns/net`) === network && readFileSync(`/proc/${id}/cmdline`, "utf8").includes(named); } catch { return false; }
    }).map(Number);
    expect(found, named).not.toEqual([]);
    frozen.push(...found);
    signal("SIGSTOP");
  }

  /** From now on a stopped box refuses every command until it is started again, and says so when it is asked. */
  function stoppedMeansStopped() {
    const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: any) => Promise<unknown> };
    const call = manager.call, asleep = new Set<string>(), refused: { what: string }[] = [];
    manager.call = async (plugin, method, params) => {
      const id = params.providerLeaseId ?? params.lease?.providerLeaseId;
      if (asleep.has(id) && !woken()) {
        if (method === "environmentInspectLease") return { state: "stopped", providerLeaseId: id };
        if (["environmentExecute", "environmentSyncIn", "environmentSyncOut", "environmentRunnerIngressEndpoint"].includes(method)) {
          refused.push({ what: String(params.args?.[2] ?? params.args?.[1] ?? method) });
          throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat request failed: the box is stopped" });
        }
      }
      // Somebody has woken it, and the stand-in is told so in the provider's own way: it refuses commands to a stopped sandbox, too.
      if (asleep.has(id)) await call(plugin, "environmentResumeLease", params);
      const answer = await call(plugin, method, params);
      if (method === "environmentStopLease") asleep.add(id);
      if (method === "environmentResumeLease") asleep.delete(id);
      return answer;
    };
    return refused;
  }

  /** The server's own background work on a task's runs, as index.ts registers it. Nobody presses anything. */
  async function startServer() {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const run = () => true, { heartbeat } = t;
    const passes = [registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
      sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
      registerOwnershipReconciliationWork(t.db as never, work, run), heartbeat.registerResidualRecoveryWork(work, run),
      heartbeat.registerIssueStateRecoveryWork(work, run), heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    stopServer = async () => { stopServer = async () => {}; await work.stop(); };
  }

  const heard = async (words: string) => (await t.model()).filter(entry => entry.event === "turn" && entry.text!.includes(words)).length;

  /** A run whose Runner falls silent in its turn. The server ends it and stops its sandbox. */
  async function stoppedByServer() {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const refused = stoppedMeansStopped();
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    freeze("pi-app-server-proxy");
    await t.say("Check April too.");
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await t.runs()).at(-1)!.resultJson?.firstTurnDispatchCommitted, { timeout: 60_000 }).toBe(true);
    freeze("paperclip-runnerd");
    const silent = (await t.runs()).at(-1)!;
    await t.heartbeat.cancelRun(silent.id, "A newer change replaced this run");
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, silent.id));
    await prepareUnconfirmedSourceSandboxStop(t.db, lease!);
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    return { refused, leaseId: lease!.id };
  }

  boxIt("is heard without the server asking the stopped sandbox again and again", async () => {
    const { refused } = await stoppedByServer();
    const said = Date.now();
    await t.say("Only May, please.");
    await startServer();
    await expect.poll(async () => [(await t.runs()).at(-1)!.status, await heard("Only May, please.")], { timeout: 180_000, interval: 250 })
      .toEqual(["succeeded", 1]);
    const asked = (what: string) => refused.filter(command => command.what.includes(what)).length;
    process.stdout.write(`ASKED ${JSON.stringify({ heardAfterMs: Date.now() - said, monitor: asked("paperclip-runner-monitor"), state: asked("/runner-state.json"), all: refused.length })}\n`);
    expect.soft(asked("paperclip-runner-monitor"), "whether the Runner still lives").toBeLessThan(4);
    expect.soft(asked("/runner-state.json"), "whether it has saved its state").toBeLessThan(4);
  }, 400_000);

  boxIt("control: a sandbox that somebody wakes is asked until it answers", async () => {
    const { refused, leaseId } = await stoppedByServer();
    const own = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0]!;
    const lease = await own();
    expect(hasRemoteTerminationReceipt(lease), "the receipt of the server's own stop").toBe(true);
    const [environment] = await t.db.select().from(environments).where(eq(environments.id, t.environmentId));
    const target = await resolveEnvironmentExecutionTarget({ db: t.db, companyId: t.companyId, adapterType: "paperclip_runner", environment: environment!, leaseId,
      leaseMetadata: lease.metadata, lease: lease as never, environmentRuntime: environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }) });
    if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner) throw new Error("No sandbox target");
    const { runner } = target;
    /** The questions that it takes until the answer, or until nobody asks any more. The sandbox is up again after the third one. */
    async function ask() {
      const before = refused.length;
      woken = () => refused.length - before >= 3;
      const answer = await readRemoteRunnerRecoveryProbe({ runner, stage: "process_verification", deadline: Date.now() + 20_000, readOnly: true,
        request: { command: "sh", args: ["-c", "echo awake"], bypassSession: true } }).then(result => result.stdout.trim(), () => "refused");
      woken = () => false;
      return [answer, refused.length - before];
    }
    expect(await ask(), "stopped by the server, and nobody has it").toEqual(["refused", 1]);
    // The next run of the task has taken the same sandbox.
    const next = randomUUID();
    await t.db.insert(environmentLeases).values({ ...lease, id: next, status: "active", acquiredAt: new Date(), releasedAt: null, cleanupStatus: null, metadata: {} });
    expect(await ask(), "the next run wakes it").toEqual(["awake", 3]);
    await t.db.update(environmentLeases).set({ status: "expired", releasedAt: new Date() }).where(eq(environmentLeases.id, next));
    expect(await ask(), "the next run's lease ended, and nobody has seen the sandbox stop since").toEqual(["awake", 3]);
    await t.db.delete(environmentLeases).where(eq(environmentLeases.id, next));
    expect(await ask(), "and has let it go").toEqual(["refused", 1]);
    expect(await prepareStoppedSandboxForRecovery(t.db, lease)).not.toBeNull();
    expect(await ask(), "file recovery wakes it").toEqual(["awake", 3]);
  }, 400_000);
});
