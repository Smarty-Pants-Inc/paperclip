import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { agents, agentTaskSessions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { warmSessionOwnerClosed } from "../services/native-runtime/native-restart-recovery.js";
import { notifyNativeStatusReassessment } from "../services/native-status-reassessment-notifications.js";
import { startCrossProcessWork } from "../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { idleWarmNativeSessionOwners, closeIdleWarmNativeSessionsForRestart } from "../services/native-runtime/native-session-executor.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";
import { longTaskConversation } from "./helpers/long-task-conversation.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt, waitForCondition } from "./helpers/native-restart.js";

describeEmbeddedPostgres("a controller without shared work", () => {
  const fixture = nativeRestartFixture();
  realProcessIt("starts a queued turn, hears a message during it and saves and retires its own warm session", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_SHARED_WORK", "1");
    const t = await longTaskConversation(fixture, { history: 0, bytes: 0, runs: 0, actionsPerRun: 0 });
    const { db, heartbeat, agentId, issueId } = t;
    const errors: unknown[] = [];
    const work = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, crossProcessQueues: true,
      onError: error => errors.push(error) });
    const disconnect = await startCrossProcessWork(db, fixture.current.temporary.connectionString);
    const older = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: e => errors.push(e) });
    const first = createRunStartHandover({ db, coordinator: older, bootId: randomUUID(), canDispatch: () => true, crossProcessWork: true });
    const starts = createRunStartHandover({ db, coordinator: work, canDispatch: () => true, crossProcessWork: true });
    registerRunStartHandover(starts);
    const release = Promise.withResolvers<void>();
    try {
      await db.update(agents).set({ adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "warm", idleTimeoutMs: 5000 } })
        .where(eq(agents.id, agentId));
      const entered = Promise.withResolvers<void>();
      t.hooks.beforeSelection = async () => { entered.resolve(); await release.promise; };
      await first.ready;
      await first.begin();
      await starts.ready;
      await t.wake((await t.say("Please check April.")).id);
      expect((await t.runs()).map(run => run.status)).toEqual(["queued"]);
      await starts.begin();
      expect(starts.readReadiness().peers).toHaveLength(1);
      const status = heartbeat.registerNativeStatusReassessmentWork(work, () => true);
      await status.ready;
      const revision = status.reconciliationSnapshot();
      await older.stop(); // Silent loss: leave the dispatch lease in the database.
      const early = heartbeat.registerQueuedRunDispatchWork(work, () => true);
      await early.ready;
      await heartbeat.registerRunDispatchWork(work, () => true, early).ready;
      await entered.promise;
      expect((await t.runs()).map(run => run.status)).toEqual(["running"]);
      const message = await t.say("And May too.");
      await t.wake(message.id);
      release.resolve();
      const held = () => idleWarmNativeSessionOwners().some(owner => owner.issueId === issueId);
      await waitForCondition("turn left a warm conversation", held, 45_000);
      await heartbeat.drainActiveRunExecutions();
      const runs = await t.runs(), turns = await t.turns();
      expect(runs.map(run => [run.status, run.error])).toEqual([["succeeded", null]]);
      expect(turns[0]?.text).toContain(message.body);
      const [saved] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, agentId));
      expect(saved?.lastRunId).toBe(runs[0]!.id);
      const [result] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runs[0]!.id));
      expect(result?.phase).toBe("committed");
      await waitForCondition("warm conversation retired when idle", async () => {
        const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runs[0]!.id));
        return !held() && warmSessionOwnerClosed(owner!);
      }, 30_000);
      expect(status.reconciliationSnapshot()).toEqual(revision);

      await db.transaction(async tx => {
        await tx.update(issues).set({ status: "blocked", statusVersion: sql`${issues.statusVersion} + 1` }).where(eq(issues.id, issueId));
        await notifyNativeStatusReassessment(tx, { companyId: t.companyId, issueId });
      });
      expect(status.reconciliationSnapshot()).toEqual(revision);
      await waitForCondition("successor reassessed the committed result", async () => {
        const [now] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runs[0]!.id));
        return !!now?.assessmentId && now.assessmentId !== result!.assessmentId;
      }, 55_000);
      expect(errors).toEqual([]);
    } finally {
      release.resolve();
      await heartbeat.drainActiveRunExecutions();
      await closeIdleWarmNativeSessionsForRestart();
      await first.stop();
      await older.stop();
      await starts.stop();
      registerRunStartHandover(null);
      await work.stop();
      await disconnect();
      vi.unstubAllEnvs();
    }
  }, 90_000);
});
