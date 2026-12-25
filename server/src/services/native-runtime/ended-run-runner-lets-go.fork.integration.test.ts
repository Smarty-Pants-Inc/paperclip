// Fork: a sandbox falls asleep in the middle of a turn. The server gives that run up, for good. Then the sandbox is woken for the next start
// and comes back with its programs: the old Runner goes on with a turn that nobody waits for, on the agent's account, and every new start
// in that sandbox was turned away because of it. Real queue, worker, PostgreSQL, executor, Runner and server passes. The provider and the
// model are stand-ins.
import { existsSync, readdirSync, readFileSync, readlinkSync } from "node:fs";
import { join, posix } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { activityLog, environmentLeases, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { registerOwnershipReconciliationWork } from "./native-finalization-reconciler.js";
import { retireSandboxRunnerPortHolders, sandboxRunnerLineageEnded } from "./sandbox-runner-port-holders.js";

const APRIL = "Check April too.", MAY = "Only May, please.";

describeEmbeddedPostgres("a sandbox that wakes with the program of a run that was given up", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopServer = async () => {}, asleep = false, wakes = true;
  const box = () => [...t.boxes.entries()][0]!;
  /** Every program in the first sandbox but its own first ones. */
  const programs = () => {
    const { pid } = box()[1], network = readlinkSync(`/proc/${pid}/ns/net`);
    return readdirSync("/proc").filter(id => /^\d+$/.test(id) && Number(id) !== pid).filter(id => {
      try { return readlinkSync(`/proc/${id}/ns/net`) === network && !readFileSync(`/proc/${id}/cmdline`, "utf8").startsWith("bwrap"); } catch { return false; }
    }).map(Number);
  };
  const signal = (name: NodeJS.Signals) => { for (const pid of programs()) try { process.kill(pid, name); } catch { /* already gone */ } };
  afterEach(async () => {
    if (t) signal("SIGCONT");
    await stopServer();
    await t?.close();
  });

  /** From now on this provider puts the first sandbox to sleep with its programs, and a wake lets them go on where they were. */
  function keepsPrograms() {
    const manager = t.pluginWorkerManager as unknown as { call: (plugin: string, method: string, params: any) => Promise<unknown> }, call = manager.call, first = box()[0];
    const refuse = (message: string) => { throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message }); };
    manager.call = async (plugin, method, params) => {
      if ((params.providerLeaseId ?? params.lease?.providerLeaseId) !== first) return call(plugin, method, params);
      if (method === "environmentStopLease" || method === "environmentReleaseLease") {
        asleep = true;
        signal("SIGSTOP");
        return { state: "stopped", providerLeaseId: first };
      }
      if (method === "environmentResumeLease" && !wakes) refuse("resume refused");
      if (method === "environmentResumeLease" && asleep) { asleep = false; signal("SIGCONT"); }
      if (asleep && method === "environmentInspectLease") return { state: "stopped", providerLeaseId: first };
      if (asleep && ["environmentExecute", "environmentSyncIn", "environmentSyncOut", "environmentRunnerIngressEndpoint"].includes(method)) refuse("Boat request failed: the box is stopped");
      return call(plugin, method, params);
    };
  }

  /** The server's own background work on a task's runs, as index.ts registers it. */
  async function startServer() {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const run = () => true, { heartbeat } = t;
    const passes = [registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
      sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
      registerOwnershipReconciliationWork(t.db as never, work, run), heartbeat.registerResidualRecoveryWork(work, run),
      heartbeat.registerIssueStateRecoveryWork(work, run), heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerNativeWorkspaceFinalizationWork(work, run), heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    stopServer = async () => { stopServer = async () => {}; await work.stop(); };
  }

  const finalization = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
  const report = async () => (await t.runs()).map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId} ${run.error ?? ""}`).join("\n");

  /** A run whose sandbox fell asleep in the middle of its turn, until the server has given it up or called it off. The sandbox sleeps, its Runner in it. */
  async function givenUp(calledOff = false) {
    asleep = false;
    wakes = true;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    keepsPrograms();
    await t.endlessTurns(true);
    await t.say(APRIL);
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(2);
    await t.endlessTurns(false);
    const run = (await t.runs()).find(candidate => candidate.id !== first!.id)!;
    asleep = true;
    signal("SIGSTOP");
    // It can't be woken for a while, so each of the server's tries falls.
    wakes = false;
    if (calledOff) await t.heartbeat.cancelRun(run.id, "A newer change replaced this run");
    await expect.poll(async () => (await t.runs()).find(({ id }) => id === run.id)!.status, { timeout: 300_000, interval: 500 }).not.toBe("running");
    await startServer();
    await expect.poll(async () => {
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60_000));
      return [(await finalization(run.id)).phase, (await t.runs()).find(({ id }) => id === run.id)!.status];
    }, { timeout: 300_000, interval: 1_000 }).toEqual(["terminal_failure", calledOff ? "cancelled" : "failed"]);
    expect(box()[1].runners(), "its Runner sleeps with the sandbox").toBe(1);
    wakes = true;
    return { first: first!, run };
  }
  const runnerDirectory = (session: string) => readdirSync(box()[1].outside("/box"), { recursive: true, encoding: "utf8" })
    .find(path => path.endsWith("/runner/runner-process.identity") && path.includes(session))!;

  boxIt.each([["the server gave up", false], ["the server called off", true]] as const)(
    "lets the next start go on in it after a run that %s: the old Runner is ended, its conversation stays, and the new run's log says where", async (_how, calledOff) => {
    const { run } = await givenUp(calledOff);
    await t.say(MAY);
    await expect.poll(async () => [(await t.runs()).at(-1)!.status, await t.heard(MAY)], { timeout: 300_000, interval: 250 }).toEqual(["succeeded", 1])
      .catch(async error => { throw new Error(`${(error as Error).message}\n${await report()}`); });
    const last = (await t.runs()).at(-1)!;
    expect(last.id).not.toBe(run.id);
    // In the same sandbox, at the first try, and only its own Runner is left there.
    expect((await t.runs()).filter(({ errorCode }) => errorCode === "native_predecessor_retirement_unproven"), await report()).toEqual([]);
    expect(t.boxes.size).toBe(1);
    expect(box()[1].runners()).toBe(1);
    const [ended] = await t.db.select().from(activityLog).where(and(eq(activityLog.companyId, t.companyId), eq(activityLog.action, "native.runner_port_holder_retired"), eq(activityLog.runId, last.id)));
    expect(ended).toMatchObject({ details: { holderRunId: run.id, holderStatus: calledOff ? "cancelled" : "failed", outcome: "stopped", lineage: expect.stringMatching(/^(ended|unattributed_orphan)$/) } });
    // What the old Runner had got to is still where it was, and the new run's log names the place.
    const conversation = (ended!.details as { conversation: string }).conversation;
    const kept = readdirSync(box()[1].outside(conversation), { recursive: true, encoding: "utf8" }).find(path => path.endsWith("session.jsonl"))!;
    expect(readFileSync(join(box()[1].outside(conversation), kept), "utf8")).toContain(APRIL);
    expect((await t.heartbeat.readLog(last.id, { limitBytes: 4_000_000 })).content).toContain(`Its conversation, up to where it was stopped, is in ${conversation}.`);
  }, 1_000_000);

  boxIt("is not touched while its run may go on: it waits for another try, a server holds it, its sandbox was not given back, or it is another agent's", async () => {
    const { first, run } = await givenUp();
    await stopServer();
    await t.pluginWorkerManager.call("", "environmentResumeLease", { providerLeaseId: box()[0], config: {} } as never);
    const target = { execute: ({ command, args, timeoutMs }: { command: string; args?: string[]; timeoutMs?: number }) =>
      t.pluginWorkerManager.call("", "environmentExecute", { providerLeaseId: box()[0], command, args, timeoutMs } as never) };
    const marker = `/box/${runnerDirectory("")}`, runtimeRoot = posix.resolve(marker, "../../../..");
    const start = (agentId: string = t.agentId) => retireSandboxRunnerPortHolders({ db: t.db, companyId: t.companyId, agentId, runId: first.id, runner: target as never, runtimeRoot,
      ownSessionRoot: posix.join(runtimeRoot, "sessions", "new"), providerLeaseId: box()[0], retireInProcess: async () => false });
    const set = (values: Partial<typeof nativeRunFinalizations.$inferInsert>) => t.db.update(nativeRunFinalizations).set(values).where(eq(nativeRunFinalizations.runId, run.id));
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, run.id));
    const states: Array<[string, () => Promise<unknown>, () => Promise<unknown>, string?]> = [
      ["waits for another try", () => set({ phase: "retryable_failure" }), () => set({ phase: "terminal_failure" })],
      ["is tried again", () => set({ phase: "observed" }), () => set({ phase: "terminal_failure" })],
      ["a server holds it", () => set({ leaseOwner: "another-server", leaseExpiresAt: new Date(Date.now() + 60_000) }), () => set({ leaseOwner: null, leaseExpiresAt: null })],
      ["its sandbox was not given back", () => t.db.update(environmentLeases).set({ status: "active", releasedAt: null }).where(eq(environmentLeases.id, lease!.id)),
        () => t.db.update(environmentLeases).set({ status: lease!.status, releasedAt: lease!.releasedAt }).where(eq(environmentLeases.id, lease!.id))],
      ["it runs", () => t.db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, run.id)), () => t.db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, run.id))],
      ["another agent starts", async () => {}, async () => {}, "11111111-1111-4111-8111-111111111111"],
    ];
    for (const [what, before, after, agent] of states) {
      await before();
      await expect(start(agent), what).rejects.toThrow("runner_port_holder_owner_not_settled");
      expect(box()[1].runners(), what).toBe(1);
      await after();
    }
    // Nothing of these holds: it is ended.
    expect(await start()).toEqual([run.id]);
    expect(box()[1].runners()).toBe(0);
    // Its journal was used up by that. Whoever asks later whether everything of it has ended still gets the answer, also on the kept copy alone.
    const noted = await t.db.select().from(activityLog).where(and(eq(activityLog.companyId, t.companyId), eq(activityLog.action, "native.runner_port_holder_retired")));
    expect(noted.map(({ details }) => details)).toContainEqual(expect.objectContaining({ holderRunId: run.id, lineage: "ended" }));
    const allEnded = () => sandboxRunnerLineageEnded({ db: t.db, companyId: t.companyId, runner: target as never, runtimeRoot });
    const receipts = and(eq(activityLog.companyId, t.companyId), eq(activityLog.action, "native.runner_lineage_reaped"), eq(activityLog.entityId, run.id));
    expect(await t.db.select().from(activityLog).where(receipts)).toHaveLength(1);
    expect(await allEnded()).toBe(true);
    await t.db.delete(activityLog).where(receipts);
    expect(await allEnded()).toBe(true);
    expect(existsSync(box()[1].outside(marker))).toBe(true);
  }, 1_000_000);
});
