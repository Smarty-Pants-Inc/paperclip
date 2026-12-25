// The server has the journal of the lost turn, but its sandbox and last save are gone.
// A board message must reach the same conversation on the turn named in the notice.
import { randomUUID } from "node:crypto";
import { readFile, rename } from "node:fs/promises";
import { join } from "node:path";
import { and, desc, eq, sql } from "drizzle-orm";
import { expect } from "vitest";
import { agents, environmentLeases, heartbeatRuns, issueComments, nativeHarnessBackups, nativeRunFinalizations, nativeRunnerCheckpoints } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { getStorageService } from "../../storage/index.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { LOST_SAVE, MOST_TRIES } from "./unread-saved-conversation.fork.js";

describeEmbeddedPostgres("starting from an earlier save on the server that saw the missing turn", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
  const current = async (t: Task) => (await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.issueId, t.issueId),
    eq(nativeHarnessBackups.status, "current"))))[0];
  async function turn(t: Task, words: string, on?: Awaited<ReturnType<Task["otherServer"]>>) {
    await t.say(words, {}, on?.wakeup);
    const last = (await t.drain()).at(-1)!;
    expect(last.status, last.error ?? words).toBe("succeeded");
    await expect.poll(async () => (await current(t))?.runId, { timeout: 30_000 }).toBe(last.id);
    return last;
  }

  async function withServer(work: (t: Task) => Promise<void>) {
    const t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const coordinator = process.env.PAPERCLIP_CROSS_PROCESS_WORK === "true" ? null
      : createDeliveryWorkCoordinator({ owner: t.db, crossProcessQueues: true, canRun: () => true, onError: error => { throw error; } });
    const signals = coordinator && deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    const delay = LOST_SAVE.secondLookMs;
    try {
      await signals?.ready();
      // Losses in earlier cases are not simultaneous with this one.
      await t.db.update(nativeRunFinalizations).set({ updatedAt: new Date(Date.now() - 3_600_000) })
        .where(sql`${nativeRunFinalizations.failureDetail} ? 'savedConversationUnread'`);
      LOST_SAVE.secondLookMs = 0;
      await work(t);
    } finally {
      LOST_SAVE.secondLookMs = delay;
      await signals?.stop();
      await coordinator?.stop();
      await t.close();
    }
  }

  async function endPrior(prior: Awaited<ReturnType<Task["otherServer"]>>) {
    const ended = new Promise(resolve => prior.child.once("exit", resolve));
    prior.child.kill("SIGKILL");
    await ended;
  }

  boxIt("does not promise a specific time on the last try without a sound comparison", async () => {
    await withServer(async t => {
      const prior = await t.otherServer({ sharesWork: true });
      const first = await turn(t, "Check March.", prior);
      await turn(t, "Check February.", prior);
      await endPrior(prior);
      const [kept, box] = [...t.boxes][0]!;
      box.halt();
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, kept)).orderBy(desc(environmentLeases.createdAt));
      // Cleanup is still deciding what to do with the sandbox. No other task can vouch for the store.
      await t.db.update(environmentLeases).set({ status: "pending_cleanup", cleanupStatus: "failed",
        metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupInFlight: true, pendingCleanupAttemptId: randomUUID(),
          pendingCleanupLeaseExpiresAtMs: Date.now() + 3_600_000 })}::jsonb` }).where(eq(environmentLeases.id, lease!.id));
      await getStorageService().deleteObject(t.companyId, String((await current(t))!.reference.objectKey));
      await sandboxBoard(t.db, t.pluginWorkerManager, t).comment("Check April too.", true);
      await expect.poll(async () => (await t.drain()).at(-1)?.status, { timeout: 30_000 }).toBe("scheduled_retry");
      const retry = (await t.runs()).at(-1)!;
      expect(retry.scheduledRetryReason).toBe("storage_unavailable_wait");
      await t.db.update(heartbeatRuns).set({ scheduledRetryAttempt: MOST_TRIES }).where(eq(heartbeatRuns.id, retry.id));
      await t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
      await expect.poll(async () => { await t.drain(); return (await t.holds()).at(-1)?.nextAction; }, { timeout: 30_000 })
        .toContain("The sandbox is kept.");
      const [last] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, retry.id));
      expect((await t.holds()).at(-1)?.nextAction).toContain("an earlier saved copy, or in a new conversation when none opens");
      expect(last?.failureDetail).toMatchObject({ sandboxGivenUp: true, wayOn: null });
      expect((await t.runs()).at(-1)?.nativeSessionId).toBe(first.nativeSessionId);
    });
  }, 240_000);

  boxIt.each(["kept", "absent"] as const)("selects the earlier journal with the last one %s on disk", async localState => {
    const control = await refusingSandboxTask(fixture);
    control.provider.reopenRecordedFolder = true;
    try { await turn(control, "Check another year."); } finally { await control.close(); }
    await withServer(async t => {
      await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"lifecycleMode":"per_turn"}'::jsonb` }).where(eq(agents.id, t.agentId));
      const first = await turn(t, "Check March."), saved = (await current(t))!;
      const last = await turn(t, "Check February.");
      expect(last.nativeSessionId).toBe(first.nativeSessionId);
      const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
      await expect.poll(async () => (await runtime.destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId })).length,
        { timeout: 30_000 }).toBe(1);
      for (const [id, box] of t.boxes) { t.boxes.delete(id); await box.stop(); }
      // Lose the file copies. In the control only, put the local journal aside too.
      const lost = (await current(t))!, root = join(t.controller, lost.scopeDigest);
      await rename(join(root, "failover-backups"), join(t.controller, "offline"));
      const local = JSON.parse(await readFile(join(root, "control-plane", "control-plane-state.json"), "utf8"));
      expect(local.identity.runId).toBe(last.id);
      if (localState === "absent") await rename(join(root, "control-plane"), join(t.controller, "offline-journal"));
      const journal = () => t.db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints)
        .where(and(eq(nativeRunnerCheckpoints.runId, last.id), eq(nativeRunnerCheckpoints.part, "header")));
      expect(await journal()).toHaveLength(1);
      await getStorageService().deleteObject(t.companyId, String(lost.reference.objectKey));
      const words = "Check April too.";
      await sandboxBoard(t.db, t.pluginWorkerManager, t).comment(words, true);
      await expect.poll(async () => {
        const runs = await t.drain();
        if (runs.some(run => run.error?.includes("native_runner_checkpoint_projection_held"))) return true;
        const later = new Date(Date.now() + 3_600_000);
        await settleUnrecoverableExecutions(t.db, later);
        await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
        await t.heartbeat.promoteDueScheduledRetries(later);
        return await t.heard(words) > 0;
      }, { timeout: 150_000 }).toBe(true);
      const runs = await t.drain(), final = runs.at(-1)!;
      const story = JSON.stringify(runs.map(run => [run.status, run.errorCode, run.error, run.runnerProfileJson?.lastSavedTurn]));
      const [decision] = await t.db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.issueId, t.issueId),
        sql`${nativeRunFinalizations.failureDetail}->>'savedConversationUnread' = 'earlier'`));
      expect(decision?.failureDetail, story).toMatchObject({ earlierSave: { backupId: saved.id, savedRunId: first.id } });
      expect(story).not.toContain("native_runner_checkpoint_projection_held");
      expect(final, story).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId,
        runnerProfileJson: { lastSavedTurn: { savedRunId: first.id, missingRunIds: expect.arrayContaining([last.id]), backupId: saved.id } } });
      const turns = await t.turns();
      expect(turns.map(turn => turn.before), story).toEqual([0, 1, 1]);
      expect(turns.at(-1)?.text).toContain("Check February.");
      expect(turns.at(-1)?.text).toContain(`You go on from the saved copy of this conversation from ${saved.createdAt.toISOString()}`);
      expect(new Set((await t.opens()).map(open => open.thread)).size, story).toBe(1);
      expect(await t.heard(words)).toBe(1);
      const comments = await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "system")));
      expect(comments.filter(comment => comment.body.includes(`goes on with its memory from ${saved.createdAt.toISOString()}`)), story).toHaveLength(1);
      expect(await journal()).toHaveLength(1);
    });
  }, 300_000);
});
