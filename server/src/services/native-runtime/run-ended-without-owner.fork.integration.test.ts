// Fork: a start fails, and its server is killed after it has ended the run's native record and before it has given the run its control deadline.
// Nothing ended such a run: the task said "working" for ever, and Retry and new messages waited behind it. Real queue, PostgreSQL, executor, storage
// client and a second server process that is killed; the sandbox provider and the model are stand-ins.
import { once } from "node:events";
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { heartbeatRuns, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES, PluginWorkspaceOperationError, workspaceOperationErrorData } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { executionControlSchedule } from "../execution-control-work.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE } from "./native-runner-ownership.js";

const WORDS = "Check April too.", NEXT = "Check May as well.", MINUTE = 60_000;
// Servers that don't share their work look the sandbox's process number up among their own processes, don't find it and end the run themselves.
const SHARED = process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true";

describeEmbeddedPostgres("a running run whose native record has ended", () => {
  const fixture = nativeRestartFixture(), store = objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const ago = (minutes: number) => new Date(Date.now() - minutes * MINUTE);

  /** A run in this state, except for what a case changes, and the periodic work of two servers at the same moment. */
  async function ended(record: Partial<typeof nativeRunFinalizations.$inferInsert> = {}, change: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const { db, issueId, runId } = await fixture.seedRun(randomUUID());
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", recoveryState: "blocked", failureCode: "storage_unavailable", updatedAt: ago(6), ...record })
      .where(eq(nativeRunFinalizations.runId, runId));
    // As after a turn in a sandbox: the number of its process says nothing on this machine.
    await db.update(heartbeatRuns).set({ processPid: process.pid, processHostHash: "remote", ...change }).where(eq(heartbeatRuns.id, runId));
    return { db, run: async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!,
      holds: () => db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)),
      pass: (at = new Date()) => Promise.all([reconcileAbandonedExecutionControl(db, at), reconcileAbandonedExecutionControl(db, at)]) };
  }

  it("gets its deadline once, and ends once", async () => {
    const { run, holds, pass } = await ended(), now = new Date();
    await pass(now);
    const deadline = (await run()).executionControlDeadlineAt;
    expect(deadline).toEqual(new Date(now.getTime() + MINUTE));
    await pass(new Date(now.getTime() + MINUTE / 2));
    expect(await run()).toMatchObject({ status: "running", executionControlDeadlineAt: deadline });
    await pass(new Date(now.getTime() + MINUTE));
    expect(await run()).toMatchObject({ status: "failed", executionControlDeadlineAt: null });
    expect(await holds()).toHaveLength(1);
  });

  it.each([
    ["ended less than five minutes ago", { updatedAt: ago(4) }, {}],
    ["has a next try", { nextAttemptAt: ago(-1) }, {}],
    ["has an owner", { leaseOwner: "another server", leaseExpiresAt: ago(-1) }, {}],
    ["is still being saved", { phase: "workspace_finalizing" }, {}],
    ["is left to a person", {}, { errorCode: NATIVE_OWNERSHIP_UNVERIFIED_ERROR_CODE, nativePhase: "terminal_failure" }],
  ] as const)("is left alone when it %s", async (_what, record, change) => {
    const { run, pass } = await ended(record, change);
    await pass();
    expect(await run()).toMatchObject({ status: "running", executionControlDeadlineAt: null });
  });

  it("wakes the periodic work when its time comes", async () => {
    const { db, run } = await ended({ updatedAt: ago(4) });
    const others = await db.update(heartbeatRuns).set({ status: "failed" }).where(sql`${heartbeatRuns.status} = 'running' and ${heartbeatRuns.id} <> ${(await run()).id}`).returning();
    expect(others.length).toBeGreaterThan(0);
    expect(await executionControlSchedule(db).finalization()).toBeCloseTo(ago(-1).getTime(), -4);
  });

  boxIt.each(["the sandbox provider refuses the start", "the saved conversation is gone from the storage"])("is ended after its server was killed, and the person is answered: %s", async why => {
    const t = await refusingSandboxTask(fixture);
    try {
      t.provider.reopenRecordedFolder = true;
      await t.say("Check March.");
      expect((await t.drain()).at(-1)?.status).toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(save => save.status), { timeout: 30_000 }).toContain("current");
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      await expect.poll(async () => (await runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId })).length, { timeout: 20_000 }).toBe(1);
      for (const [id, box] of t.boxes) { t.boxes.delete(id); await box.stop(); }

      let failing = true;
      if (why.includes("storage")) store.refuse = (method, path) => failing && method === "GET" && path.includes("native-harness-backups") ? 404 : false;
      else t.provider.refuse = async ({ direction }) => {
        const claimed = failing && direction === "in" && (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.issueId, t.issueId))).some(record => record.leaseOwner);
        if (claimed) throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Not ready", data: workspaceOperationErrorData(new PluginWorkspaceOperationError("runtime_unavailable")) });
        return false;
      };
      // The write that gives the failed run its deadline doesn't come back before the server is dead.
      await t.db.execute(sql.raw(`create function never_written() returns trigger language plpgsql as 'begin perform pg_sleep(600); return new; end';
        create trigger never_written before update on heartbeat_runs for each row when (new.execution_control_deadline_at is not null) execute function never_written()`));
      const waiting = async () => [...await t.db.execute<{ pid: number }>(sql`select pid from pg_stat_activity where datname = current_database() and wait_event = 'PgSleep'`)];
      const other = await t.otherServer(), dead = once(other.child, "exit");
      void t.say(WORDS, {}, other.wakeup).catch(() => undefined);
      await expect.poll(async () => (await waiting()).length, { timeout: 120_000, interval: 20 }).toBe(1);
      other.child.kill("SIGKILL");
      await dead;
      for (const { pid } of await waiting()) await t.db.execute(sql`select pg_terminate_backend(${pid})`);
      await t.db.execute(sql.raw("drop trigger never_written on heartbeat_runs; drop function never_written()"));
      failing = false;
      const cutOff = (await t.runs()).at(-1)!;
      expect(cutOff, "with the process number of the turn before").toMatchObject({ status: "running", executionControlDeadlineAt: null, processPid: expect.any(Number) });
      expect((await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, cutOff.id)))[0]).toMatchObject({ phase: "terminal_failure", leaseOwner: null, nextAttemptAt: null });

      // The periodic work of the server that is left, 60 seconds later each time.
      let minute = 0;
      const pass = async () => {
        const later = new Date(Date.now() + ++minute * MINUTE);
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await t.heartbeat.sweepStaleIssueLocks();
        await reconcileAbandonedExecutionControl(t.db, later);
        await settleUnrecoverableExecutions(t.db, later);
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await t.heartbeat.promoteDueScheduledRetries(later);
        await t.drain();
        return { ended: (await t.runs()).find(run => run.id === cutOff.id)!.status, answered: await t.heard(WORDS) };
      };
      await expect.poll(pass, { timeout: 240_000, interval: 100, message: "the run ends" }).toMatchObject({ ended: SHARED ? "failed" : "interrupted" });
      if (SHARED) await expect.poll(pass, { timeout: 240_000, interval: 100, message: "the message is answered by itself" }).toEqual({ ended: "failed", answered: 1 });
      await t.say(NEXT);
      expect((await t.drain()).at(-1)!.status).toBe("succeeded");
      expect([await t.heard(WORDS), await t.heard(NEXT)]).toEqual([1, 1]);
    } finally {
      delete store.refuse;
      await t.close();
    }
  }, 600_000);
});
