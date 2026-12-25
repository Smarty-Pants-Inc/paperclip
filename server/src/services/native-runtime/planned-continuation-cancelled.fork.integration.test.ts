// Fork: a planned continuation after the per-run tool-call limit runs in the same conversation, and its turn is then ended by the Runner as
// cancelled. The run still carried the reason it was planned for, as if the server itself had failed it. When the task was held until the run's
// result was committed, it was then continued from its saved files alone, in a new conversation, although the old one was saved. Real queue, worker, PostgreSQL, object store, executor and Runner;
// only the provider and the model are stand-ins.
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, vi } from "vitest";
import { issueRecoveryActions, issues, nativeHarnessBackups } from "@paperclipai/db";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { deliverReconciledExecutions, settleCommittedResultNativeTerminalHolds, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { NATIVE_TERMINAL_HOLD_CAUSE } from "./native-terminal-hold.js";
import { NATIVE_TOOL_CALL_LIMIT_CODE } from "./native-tool-call-limit.js";

describeEmbeddedPostgres("a planned continuation whose turn is ended as cancelled", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  describe.each([["one server", ""], ["servers that share the work", "true"]])("%s", (_servers, shared) => {
    let t: Awaited<ReturnType<typeof refusingSandboxTask>>, alone: undefined | (() => Promise<void>);
    beforeEach(async () => {
      if (!boxSupported) return;
      vi.stubEnv("PAPERCLIP_EXPERIMENTAL_WARM_CHECKPOINT", "true");
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
      t = await refusingSandboxTask(fixture, { ownProcesses: true });
      vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared);
      if (shared) alone = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
      t.provider.reopenRecordedFolder = true;
    });
    afterEach(async () => { await alone?.(); alone = undefined; await t?.close(); });
    const ended = () => expect.poll(async () => (await t.drain()).filter(run => ["queued", "running"].includes(run.status)).length, { timeout: 120_000 }).toBe(0);

    boxIt("goes on in the same conversation", async () => {
      await t.say("Check March.");
      await ended();
      const [first] = await t.runs();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
        { timeout: 60_000 }).toContain("current");
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await t.limitNextTurn();
      await t.say("Check April too.");
      await expect.poll(async () => (await t.drain())[2]?.scheduledRetryReason ?? null, { timeout: 120_000 }).toBe(NATIVE_TOOL_CALL_LIMIT_CODE);
      await t.cutNextTurn();
      // The server's own passes, and first of all the one that looks for tasks nobody works on. Nobody writes.
      const work = async () => {
        await t.heartbeat.promoteDueScheduledRetries(new Date());
        await ended();
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await settleCommittedResultNativeTerminalHolds(t.db, new Date());
        await settleUnrecoverableExecutions(t.db, new Date());
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
        await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
        await ended();
      };
      // As the server does when a run is over and its result isn't committed yet: it holds the task, and lets it go once the result stands.
      const planned = (await t.runs())[2]!;
      let held: Promise<unknown> | undefined;
      const hold = setInterval(() => { void t.turns().then(turns => {
        if (held || turns.length < 3) return;
        held = t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog", status: "active", ownerType: "system",
          cause: NATIVE_TERMINAL_HOLD_CAUSE, fingerprint: `execution:${planned.id}`, evidence: { runId: planned.id }, nextAction: "The run's result isn't committed yet." }).then(() => undefined);
      }).catch(() => undefined); }, 10);
      try {
        await advanceStoredTime(t.db, 60_000);
        await work();
      } finally { clearInterval(hold); }
      await held;
      expect((await t.holds()).filter(action => action.fingerprint === `execution:${planned.id}`), "the task was held, and let go").toMatchObject([{ status: "resolved" }]);
      const cut = (await t.runs())[2]!;
      expect(cut, cut.error ?? "the planned one").toMatchObject({ status: "cancelled", nativeSessionId: first!.nativeSessionId });
      for (let pass = 0; pass < 8 && !(await t.runs()).slice(3).some(run => run.status === "succeeded"); pass++) {
        await advanceStoredTime(t.db, 5 * 60_000);
        await work();
      }
      const runs = await t.runs(), seen = [...(await t.holds()).map(action => `hold ${action.cause} ${action.status} ${action.outcome}`), ...runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} fresh=${run.contextSnapshot?.forceFreshSession ?? "-"} ${run.contextSnapshot?.source}`)].join("\n");
      expect(runs.slice(3).at(-1)?.status, seen).toBe("succeeded");
      expect.soft(runs.at(-1)!.nativeSessionId, seen).toBe(first!.nativeSessionId);
      expect.soft(cut.errorCode, "why it was planned isn't why it ended").toBe("cancelled");
      expect.soft(cut.error).not.toContain("tool-call limit");
    }, 420_000);
  });
});
