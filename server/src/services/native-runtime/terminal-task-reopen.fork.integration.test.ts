// One controller holds the warm session. The board closes and reopens the task on a second process.
// Real Postgres, queue, controller, Runner and session files; Boat acknowledges destroy with a stop.
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, heartbeatRunEvents, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

const REOPEN = "Check June as well.";
const deadline = { timeout: 60_000 };
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Run = Awaited<ReturnType<Task["runs"]>>[number];

describeEmbeddedPostgres("Reopen and send after Boat stopped the sandbox", () => {
  let t: Task, controller: Awaited<ReturnType<Task["otherServer"]>>, stopSignals: () => Promise<void>;
  // Close the processes before nativeRestartFixture's afterEach disconnects their database.
  afterEach(async () => { await stopSignals?.(); await t?.close(); }, 60_000);
  const fixture = nativeRestartFixture();
  objectStorage(fixture);

  beforeEach(async () => {
    t = await refusingSandboxTask(fixture, { awaitReview: true });
    t.provider.destroyOnlyStops = true;
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: e => { throw e; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
    controller = await t.otherServer();
  }, 90_000);

  const status = async () => (await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)))[0]?.status;
  const lease = async (run: Run) => (await t.db.select().from(environmentLeases).where(and(
    eq(environmentLeases.companyId, t.companyId), eq(environmentLeases.heartbeatRunId, run.id))))[0]!;
  const saves = () => t.db.select().from(nativeHarnessBackups).where(and(
    eq(nativeHarnessBackups.issueId, t.issueId), eq(nativeHarnessBackups.status, "current")));

  async function answered(index: number) {
    await expect.poll(async () => (await t.runs())[index]?.status, deadline).toBe("succeeded");
    // The claim may still be settling after success. The idle save is independent of this drain.
    await controller.drain();
    return (await t.runs())[index]!;
  }

  async function turnTime(run: Run) {
    const [turn] = await t.db.select({ at: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents).where(and(
      eq(heartbeatRunEvents.runId, run.id), eq(heartbeatRunEvents.eventType, "turn.started")));
    return turn!.at.getTime();
  }

  async function saved(run: Run) {
    await expect.poll(async () => (await saves()).map(row => row.runId), deadline).toEqual([run.id]);
    const [copy] = await saves();
    await expect.poll(async () => (await lease(run)).metadata?.nativeHarnessBackup, deadline)
      .toMatchObject({ manifestSha256: copy!.manifestSha256, normalizedSessionId: run.nativeSessionId });
    const stamp = (await lease(run)).metadata!.nativeHarnessBackup as { completedAt: string };
    expect(Date.parse(stamp.completedAt)).toBeGreaterThan(await turnTime(run));
    return stamp;
  }

  const turns = async () => (await t.turns()).map(({ thread, before }) => ({ thread, before }));

  async function closeAndReopen(run: Run, terminal: "done" | "cancelled", unsaved = false) {
    const board = sandboxBoard(t.db, t.pluginWorkerManager, t);
    const source = await lease(run);
    const history = await turns();
    expect(history).toHaveLength((await t.runs()).length);
    const thread = history[0]!.thread;
    expect(history).toEqual(history.map((_, before) => ({ thread, before })));
    expect(await status()).toBe("in_review");
    await board.close(terminal);
    expect(await status()).toBe(terminal);
    // PATCH schedules the teardown. A stop-only claim is dispatched by the cleanup sweep.
    await expect.poll(async () => (await lease(run)).failureReason, deadline)
      .toMatch(/^(issue_terminal_(done|cancelled)|sandbox_stop_pending)$/);
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await expect.poll(async () => (await lease(run)).metadata?.remoteExecutionTermination, deadline)
      .toMatchObject({ state: "stopped", confirmedAt: expect.any(String) });
    const stopped = await lease(run);
    if (!unsaved) expect(stopped).toMatchObject({ status: "expired", failureReason: `issue_terminal_${terminal}` });
    const cleanup = t.cleanup.filter(call => call.providerLeaseId === source.providerLeaseId).map(call => call.method);
    expect.soft(cleanup).toEqual([unsaved ? "environmentStopLease" : "environmentDestroyLease"]);

    await board.comment(REOPEN, true);
    // Don't drain a running controller: that would disarm its timed handoff. If restore fails,
    // drive ordinary assigned-work recovery and observe the answer, not just the failed attempt.
    await expect.poll(async () => {
      const last = (await t.runs()).at(-1)!;
      if (last.id === run.id) return false;
      if (last.status === "failed") {
        await t.heartbeat.drainActiveRunExecutions();
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
        await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
        // Run the ordinary recovery pass past its waiting period without a real-clock delay.
        await settleUnrecoverableExecutions(t.db, new Date(Date.now() + 60 * 60_000));
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      }
      return last.status === "succeeded";
    }, { timeout: 120_000, interval: 500 }).toBe(true);
    await t.heartbeat.drainActiveRunExecutions();
    const runs = await t.runs(), last = runs.at(-1)!;
    const after = await turns();
    const replies = (await t.turns()).filter(turn => turn.text?.includes(REOPEN));
    expect(replies).toHaveLength(1);
    const reply = replies[0]!;
    // A native ID can survive the loss of the model's thread. Observe the actual input and tool
    // advertisement, not the controller's intended configuration. Don't log the prompt itself.
    const read = reply.text!.match(/Read your previous session \(runs: [^)]+\)/)?.[0] ?? null;
    const offered = reply.tools?.includes("read_previous_session");
    console.log("REOPEN", JSON.stringify({ terminal, unsaved, cleanup, lease: stopped.status, reason: stopped.failureReason,
      runs: runs.map(r => ({ id: r.id, status: r.status, session: r.nativeSessionId, error: r.error })), turns: after,
      read, offered, previousUnavailable: reply.text!.includes("Your previous session exists but cannot be opened"),
      toolsSeen: reply.tools?.length }));
    if (reply.thread !== thread) {
      expect(reply.before).toBe(0);
      expect(reply.tools).toContain("paperclip_finish");
    }
    const target = await lease(last);
    if (unsaved) expect.soft(target.providerLeaseId, "reuse the only disk with unsaved turns").toBe(source.providerLeaseId);
    else expect(target.providerLeaseId).not.toBe(source.providerLeaseId);
    expect.soft(last.nativeSessionId).toBe(run.nativeSessionId);
    expect(after).toEqual([...history, { thread, before: history.length }]);
  }

  realProcessIt.each(["done", "cancelled"] as const)("restores the complete conversation after %s", async terminal => {
    await controller.comment("Check March.");
    const run = await answered(0);
    await saved(run);
    await closeAndReopen(run, terminal);
  }, 240_000);
});
