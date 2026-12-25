// Fork: the Runner ends by itself in the middle of a turn. The sandbox and the server live on. The turn left no result, so the next start is
// refused in that sandbox before it has claimed anything. That start kept the conversation, the one after it had to open exactly this one, and
// was refused as well: the task stood still until somebody pressed Retry. Real queue, worker, PostgreSQL, object store, executor and Runner; only
// the provider and the model are stand-ins.
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, vi } from "vitest";
import { heartbeatRunEvents, issues, nativeHarnessBackups } from "@paperclipai/db";
import { advanceStoredTime } from "../../__tests__/helpers/advance-stored-time.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("the Runner ends in the middle of a turn", () => {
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

    boxIt.each(["the server began by itself", "a person's message began"])("goes on by itself after a turn that %s", async began => {
      await t.say("Check March.");
      await ended();
      const [first] = await t.runs();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
        { timeout: 60_000 }).toContain("current");
      // The task isn't finished: the server goes on with it by itself.
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await t.endlessNextTurn();
      const wake = began.startsWith("a person") ? t.say(WORDS) : t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system",
        reason: "issue_continuation_needed", requestedByActorType: "system", requestedByActorId: null, payload: { issueId: t.issueId },
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_continuation_needed", source: "issue.continuation" } });
      void Promise.resolve(wake).catch(() => undefined);
      await expect.poll(async () => { void t.heartbeat.resumeQueuedRuns(); return (await t.turns()).length; }, { timeout: 90_000 }).toBe(2);
      const cut = (await t.runs())[1]!;
      await expect.poll(async () => (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, cut.id),
        eq(heartbeatRunEvents.eventType, "turn.started")))).length, { timeout: 60_000 }).toBeGreaterThan(0);
      for (const box of t.boxes.values()) box.crashRunner();
      await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 150_000 }).toBe("failed");
      expect((await t.runs())[1]!.errorCode).toBe("native_runner_process_exited");
      // Nobody writes and nobody presses anything: only the server's own passes work, for half an hour of its time.
      const answered = async () => (await t.runs()).slice(2).some(run => run.status === "succeeded");
      for (let pass = 0; pass < 12 && !await answered(); pass++) {
        await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
        await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
        await settleUnrecoverableExecutions(t.db, new Date());
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.promoteDueScheduledRetries(new Date());
        await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId, issueId: t.issueId });
        await ended();
        if (pass % 4 === 3) await advanceStoredTime(t.db, 10 * 60_000);
      }
      const runs = await t.runs(), seen = [...runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.nativeSessionId?.slice(0, 6)} ${run.error ?? ""}`),
        ...(await t.holds()).map(hold => `hold ${hold.cause} ${hold.status} ${hold.outcome ?? "-"} ${hold.ownerType}`)].join("\n");
      expect(runs.at(-1)!.status, seen).toBe("succeeded");
      expect.soft(runs.filter(run => run.errorCode === "native_checkpoint_resume_refused"), seen).toEqual([]);
      expect.soft((await t.holds()).filter(hold => hold.status === "active"), seen).toEqual([]);
      if (began.startsWith("a person")) expect.soft((await t.turns()).at(-1)!.text, seen).toContain(WORDS);
    }, 420_000);
  });
});
