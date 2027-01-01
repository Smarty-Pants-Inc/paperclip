// One controller holds the warm session. The board closes and reopens the task on a second process.
// Real Postgres, queue, controller, Runner and session files; Boat acknowledges a destroy with a stop.
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { environmentLeases, heartbeatRunEvents, issues, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";

const REOPEN = "Check June as well.";
const deadline = { timeout: 60_000 };
type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
type Run = Awaited<ReturnType<Task["runs"]>>[number];

describeEmbeddedPostgres("Reopen a done task whose first save overlapped the next run", () => {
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
  const turns = async () => (await t.turns()).map(({ thread, before }) => ({ thread, before }));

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
  }

  realProcessIt.each([
    { save: "succeeds", unsaved: false },
    { save: "fails", unsaved: true },
  ])("keeps both turns when the next run's own save $save", async ({ unsaved }) => {
    let saving = false, refused = false;
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    t.provider.refuse = async transfer => {
      if (transfer.direction !== "out" || !transfer.to.includes("/failover-backups/")) return false;
      if (!saving) {
        saving = true;
        await gate;
      }
      if (unsaved && (await t.turns()).length === 2) {
        refused = true;
        return true;
      }
      return false;
    };

    // Hold the first download while the person comments. Delay the environment lookup just long
    // enough for run 2 to be claimed before the save, but take the lease after it. No invented stamps.
    let first: Run;
    try {
      await controller.comment("Check March.");
      first = await answered(0);
      await expect.poll(() => saving, deadline).toBe(true);
      await t.db.transaction(async tx => {
        await tx.execute(sql`lock table environments in access exclusive mode`);
        await controller.comment("Check April.");
        await expect.poll(async () => (await t.runs())[1]?.startedAt, deadline).toBeInstanceOf(Date);
        release();
        await saved(first);
      });
    } finally { release(); }

    const second = await answered(1);
    const predecessor = await lease(first), source = await lease(second);
    expect(source.providerLeaseId).toBe(predecessor.providerLeaseId);
    expect(second.nativeSessionId).toBe(first.nativeSessionId);
    expect(await t.heard("Check April.")).toBe(1);
    const inherited = predecessor.metadata!.nativeHarnessBackup as { completedAt: string };
    const completed = Date.parse(inherited.completedAt);
    expect(completed).toBeGreaterThan(second.startedAt!.getTime());
    expect(completed).toBeLessThan(await turnTime(second));
    if (unsaved) {
      await expect.poll(() => refused, deadline).toBe(true);
      expect((await saves()).map(row => row.runId)).toEqual([first.id]);
      expect((await lease(second)).metadata?.nativeHarnessBackup).toEqual(inherited);
    } else await saved(second);

    const board = sandboxBoard(t.db, t.pluginWorkerManager, t);
    const history = await turns(), thread = history[0]!.thread;
    expect(history).toEqual([{ thread, before: 0 }, { thread, before: 1 }]);
    expect(await status()).toBe("in_review");
    await board.close("done");
    expect(await status()).toBe("done");
    // PATCH schedules the teardown. A stop-only claim is dispatched by the cleanup sweep.
    await expect.poll(async () => (await lease(second)).failureReason, deadline)
      .toMatch(/^(issue_terminal_done|sandbox_stop_pending)$/);
    await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    await expect.poll(async () => (await lease(second)).metadata?.remoteExecutionTermination, deadline)
      .toMatchObject({ state: "stopped", confirmedAt: expect.any(String) });
    if (!unsaved) expect(await lease(second)).toMatchObject({ status: "expired", failureReason: "issue_terminal_done" });
    expect.soft(t.cleanup.filter(call => call.providerLeaseId === source.providerLeaseId).map(call => call.method))
      .toEqual([unsaved ? "environmentStopLease" : "environmentDestroyLease"]);

    // Only run 2's save failed. The next start copies that turn out of the kept sandbox before it goes on.
    t.provider.refuse = () => false;
    await board.comment(REOPEN, true);
    await expect.poll(async () => (await t.runs())[2]?.status, { timeout: 120_000, interval: 500 }).toBe("succeeded");
    await t.heartbeat.drainActiveRunExecutions();
    expect(await t.heard(REOPEN)).toBe(1);
    const last = (await t.runs())[2]!, target = await lease(last);
    if (unsaved) expect.soft(target.providerLeaseId, "reuse the only disk with the unsaved turn").toBe(source.providerLeaseId);
    else expect(target.providerLeaseId).not.toBe(source.providerLeaseId);
    expect.soft(last.nativeSessionId).toBe(second.nativeSessionId);
    expect(await turns()).toEqual([...history, { thread, before: 2 }]);
  }, 240_000);
});
