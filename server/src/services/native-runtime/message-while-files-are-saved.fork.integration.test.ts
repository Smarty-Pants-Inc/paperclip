// Fork: a person writes after a run that the server stopped or that broke off: the new run carries the permission to go on after it. It finds the
// task's folder still held by the save of the stopped run's files. The message waits for that save, and when it is over, or the files are given up,
// it is heard, once, by itself.
// Real queue, worker, PostgreSQL, executor, Runner and server passes. The provider is a stand-in at its plug-in's RPC edge.
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { and, eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agentWakeupRequests, environmentLeases, heartbeatRuns, issueRecoveryActions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { prepareUnconfirmedSourceSandboxStop } from "../sandbox-stop-and-retain.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { registerOwnershipReconciliationWork } from "./native-finalization-reconciler.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a message that goes on after a stopped run, while something still holds the task's folder", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task, frozen: number[] = [];
  let stopServer = async () => {};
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

  const holds = () => t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
  const waiting = async () => (await t.db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.agentId, t.agentId))).filter(wake => ["queued", "deferred_issue_execution"].includes(wake.status)).length;
  const report = async () => JSON.stringify({ runs: (await t.runs()).map(run => [run.id, run.status, run.errorCode, run.error]),
    holds: (await holds()).map(hold => [hold.cause, hold.status, hold.outcome, (hold.evidence as any).explicitUserContinuation?.runId, Boolean((hold.evidence as any).executionReconciliation)]) });

  /** The server stops a turn while its Runner is silent, and it has ended. The sandbox is stopped, and that is confirmed. */
  async function stoppedTurn() {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    freeze("pi-app-server-proxy");
    await t.say("Check April too.");
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await t.runs()).at(-1)!.resultJson?.firstTurnDispatchCommitted, { timeout: 60_000 }).toBe(true);
    freeze("paperclip-runnerd");
    const stopped = (await t.runs()).at(-1)!;
    await t.heartbeat.cancelRun(stopped.id, "A newer change replaced this run");
    await t.heartbeat.drainActiveRunExecutions();
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, stopped.id));
    await prepareUnconfirmedSourceSandboxStop(t.db, lease!);
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    return stopped;
  }
  const mine = async () => (await t.runs()).filter(run => run.contextSnapshot?.issueId === t.issueId);
  /** The run found the folder held by the save of the stopped run's files, and waits. Or it came just before that save, and is answered. */
  const busyOr = (words: string) => expect.poll(async () => (await mine()).some(run => run.errorCode === "workspace_busy") || await t.heard(words) > 0,
    { timeout: 120_000, interval: 100 }).toBe(true);
  /** The time of the next look at the folder comes, again and again. */
  const answered = async (words: string) => {
    await expect.poll(async () => {
      await t.db.update(heartbeatRuns).set({ scheduledRetryAt: new Date() }).where(and(eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "scheduled_retry")));
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      return [(await mine()).at(-1)!.status, await t.heard(words)];
    }, { timeout: 180_000, interval: 1_000 }).toEqual(["succeeded", 1]).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    await expect.poll(waiting, { timeout: 60_000, message: "nothing of it waits any more" }).toBe(0);
    expect(await t.heard(words), await report()).toBe(1);
  };
  boxIt.each([["are saved", false], ["are lost with the box", true]] as const)("is heard once by itself when the stopped run's files %s", async (_how, lost) => {
    // Words of its own in each case: the cases share a database.
    const words = lost ? "Only May, please." : "Only June, please.";
    const stopped = await stoppedTurn();
    await t.say(words);
    expect((await mine()).at(-1)!.contextSnapshot?.explicitUserContinuation, await report()).toMatchObject({ previousRunId: stopped.id });
    if (lost) for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
    // Now the server comes to the stopped run's files, while the new run prepares its start: it finds the folder held by their save.
    await startServer();
    await answered(words);
  }, 400_000);

  boxIt("is heard once with a second message that came while it waited", async () => {
    const words = "Only July, please.", more = "And August too, please.";
    await stoppedTurn();
    await t.say(words);
    await startServer();
    await busyOr(words);
    await t.say(more);
    await answered(more);
    expect(await t.heard(words), await report()).toBe(1);
  }, 400_000);
});
