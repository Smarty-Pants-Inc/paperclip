// Fork: a planned continuation after the per-run tool-call limit runs in the same conversation, and the provider then ends its turn as cancelled.
// The run still carried the reason it was planned for, as if the server itself had failed it. The server holds the task after such an end and lets
// it go again. Then it continued the task from its saved files alone, in a new conversation, although the old one was saved. Real queue, worker,
// PostgreSQL, object store, executor and Runner; only the provider and the model are stand-ins.
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, vi } from "vitest";
import { issues, nativeHarnessBackups } from "@paperclipai/db";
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
      await t.cutNextTurn("cancelled");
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
      const planned = (await t.runs())[2]!;
      await advanceStoredTime(t.db, 60_000);
      await work();
      const cut = (await t.runs())[2]!;
      expect(cut, cut.error ?? "the planned one").toMatchObject({ id: planned.id, status: "cancelled", nativeSessionId: first!.nativeSessionId });
      for (let pass = 0; pass < 8 && !(await t.runs()).slice(3).some(run => run.status === "succeeded"); pass++) {
        await advanceStoredTime(t.db, 5 * 60_000);
        await work();
      }
      expect((await t.holds()).filter(action => action.cause === NATIVE_TERMINAL_HOLD_CAUSE), "the server held the task itself, and let it go").toMatchObject([
        { status: "resolved", fingerprint: `native-continuation:${planned.id}`, returnOwnerAgentId: t.agentId }]);
      const runs = await t.runs(), seen = [...(await t.holds()).map(action => `hold ${action.cause} ${action.status} ${action.outcome}`), ...runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} fresh=${run.contextSnapshot?.forceFreshSession ?? "-"} ${run.contextSnapshot?.source}`)].join("\n");
      expect(runs.slice(3).at(-1)?.status, seen).toBe("succeeded");
      expect.soft(runs.at(-1)!.nativeSessionId, seen).toBe(first!.nativeSessionId);
      expect.soft(cut.errorCode, "why it was planned isn't why it ended").toBe("cancelled");
      expect.soft(cut.error).not.toContain("tool-call limit");
    }, 420_000);
  });
});
