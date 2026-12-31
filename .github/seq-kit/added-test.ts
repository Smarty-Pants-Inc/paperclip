// Fork: a message that was admitted, and then taken back because the stopped run's files had to be saved first, is still heard by itself, also
// when those files can never be saved. Real queue, worker, PostgreSQL, executor, Runner and server passes. The provider is a stand-in at its
// plug-in's RPC edge.
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agentWakeupRequests, environmentLeases, issueRecoveryActions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { getExecutionBlocker } from "../execution-blocker.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { prepareUnconfirmedSourceSandboxStop } from "../sandbox-stop-and-retain.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { registerOwnershipReconciliationWork } from "./native-finalization-reconciler.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;

describeEmbeddedPostgres("a message taken back while the stopped run's files are saved", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Task, frozen: number[] = [];
  let stopServer = async () => {};
  const signal = (name: NodeJS.Signals) => { for (const pid of frozen) try { process.kill(pid, name); } catch { /* already gone */ } };
  afterEach(async () => {
    signal("SIGCONT");
    frozen = [];
    resetProcessRunAdmissionForTests();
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

  /** The server's own background work on a task's runs, as index.ts registers it. Nobody presses anything. It comes to the stopped run's files
   * first, and starts runs again only when their save holds the task: that order is what takes the message back. */
  async function startServer() {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const run = () => true, { heartbeat } = t;
    stopServer = async () => { stopServer = async () => {}; await work.stop(); };
    const passes = [registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, run),
      registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
      sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      registerOwnershipReconciliationWork(t.db as never, work, run), heartbeat.registerResidualRecoveryWork(work, run),
      heartbeat.registerIssueStateRecoveryWork(work, run), heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    await Promise.all(passes.map(pass => pass.ready));
    await expect.poll(async () => Boolean(await getExecutionBlocker(t.db, t.companyId, t.issueId)), { timeout: 60_000, message: "the save holds the task" })
      .toBe(true).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    resetProcessRunAdmissionForTests();
    await heartbeat.resumeQueuedRuns();
  }

  const holds = () => t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
  const waiting = async () => (await t.db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.agentId, t.agentId))).filter(wake => ["queued", "deferred_issue_execution"].includes(wake.status)).length;
  const report = async () => JSON.stringify({ runs: (await t.runs()).map(run => [run.id, run.status, run.errorCode, run.error]),
    holds: (await holds()).map(hold => [hold.cause, hold.status, hold.outcome, (hold.evidence as any).explicitUserContinuation?.runId, Boolean((hold.evidence as any).executionReconciliation)]) });

  boxIt.each([["are lost with the box", true], ["are saved", false]] as const)("is heard once by itself when the files %s", async (_how, lost) => {
    // Words of its own: the cases share a database, and a task that a red case left behind goes on in the next one's model.
    const words = lost ? "Only May, please." : "Only June, please.";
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
    expect((await t.runs()).at(-1)).toMatchObject({ id: stopped.id, status: "cancelled" });
    // Its execution ends too. Until then his next message would wait and never get the run that is taken back below.
    await t.heartbeat.drainActiveRunExecutions();

    // The box is stopped and that is confirmed: his message is admitted at once.
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, stopped.id));
    await prepareUnconfirmedSourceSandboxStop(t.db, lease!);
    await expect.poll(async () => {
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      return hasRemoteTerminationReceipt((await t.db.select().from(environmentLeases).where(eq(environmentLeases.id, lease!.id)))[0]!);
    }, { timeout: 60_000, message: "the box is given back, with the receipt of its stop" }).toBe(true);
    // The server that takes it in is just being replaced, so its run waits for the next one.
    closeProcessRunAdmission();
    await t.say(words);
    const admitted = (await t.runs()).at(-1)!;
    expect(admitted.status, await report()).toBe("queued");
    expect(admitted.contextSnapshot?.explicitUserContinuation, await report()).toMatchObject({ previousRunId: stopped.id });
    if (lost) for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }

    // Only now does the server come to the stopped run's files. It can't fetch them before the message is taken back.
    let takenBack = false;
    t.provider.refuse = () => !takenBack;
    await startServer();
    await expect.poll(async () => (await t.runs()).find(run => run.id === admitted.id)!.errorCode, { timeout: 180_000, message: "it is taken back for the files" })
      .toBe("execution_reconciliation_required");
    takenBack = true;
    if (lost) await expect.poll(async () => (await holds()).some(hold => (hold.evidence as any).executionReconciliation), { timeout: 60_000,
      message: "the server gives the files up" }).toBe(true).catch(() => process.stdout.write("NOTGIVENUP\n"));
    const since = Date.now();
    for (let n = 0; n < 130; n++) { process.stdout.write(`STATE ${Math.round((Date.now() - since) / 1000)} s heard ${await t.heard(words)} waiting ${await waiting()} ${await report()} actions ${JSON.stringify((await holds()).map(hold => [hold.kind, hold.nextAction?.slice?.(0, 120) ?? null, Object.keys(hold.evidence as object)]))}\n`);
      if ((await t.heard(words)) === 1 && (await t.runs()).at(-1)!.status === "succeeded") break; await new Promise(go => setTimeout(go, 10_000)); }

    await expect.poll(async () => [(await t.runs()).at(-1)!.status, await t.heard(words)], { timeout: 120_000, interval: 250 })
      .toEqual(["succeeded", 1]).catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
    await expect.poll(waiting, { timeout: 60_000, message: "nothing of it waits any more" }).toBe(0);
    expect(await t.heard(words), await report()).toBe(1);
  }, 1_700_000);
});
