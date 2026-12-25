// A refused workspace save leaves files in the old sandbox. A replacement must neither discard them with the file hold
// nor keep them forever. Real board route, PostgreSQL, worker, Runner and cleanup; stand-ins for provider and model.
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { activityLog, agentWakeupRequests, environmentLeases, environments, heartbeatRuns, issueRecoveryActions, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { expireAbandonedWorkspaceFileHolds } from "../remote-workspace-abandoned-files-hold.js";
import { cleanUpReplacedSandboxes, nextReplacedSandboxCleanupAt } from "../replaced-sandbox-cleanup.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

const DAY = 86_400_000;

describeEmbeddedPostgres("the files of a refused save", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  /** The second turn was answered, and its files never came out of its sandbox. The server has given them up. */
  async function refusedTurn(t: Awaited<ReturnType<typeof refusingSandboxTask>>) {
    const { db, heartbeat, issueId, provider, pluginWorkerManager } = t;
    provider.reopenRecordedFolder = true;
    const [first] = await t.wake();
    expect(first?.status).toBe("succeeded");
    const saved = async () => (await db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, issueId)))
      .filter(row => row.status === "current").map(row => row.runId);
    await expect.poll(saved, { timeout: 30_000 }).toContain(first!.id);
    const box = [...t.boxes.keys()][0]!;
    provider.refuse = transfer => transfer.providerLeaseId === box && transfer.direction === "out" && !transfer.to.includes("/failover-backups/");
    await t.say("Check March again.");
    const second = (await t.drain()).at(-1)!;
    await expect.poll(saved, { timeout: 30_000 }).toContain(second.id);
    provider.refuse = transfer => transfer.providerLeaseId === box && transfer.direction === "out";
    const old = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, second.id)))[0]!;
    const run = async () => (await t.runs()).find(row => row.id === second.id)!;
    for (let i = 0; i < 5 && (await run()).status === "running"; i++) {
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, second.id));
      await heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await heartbeat.drainActiveRunExecutions();
    }
    expect(await run()).toMatchObject({ status: "failed", errorCode: "native_workspace_sync_out_retry_exhausted" });
    const runtime = environmentRuntimeService(db, { pluginWorkerManager });
    // The first recovery may still be working. Bring only the waits between its attempts forward.
    await expect.poll(async () => {
      await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{systemRecovery,nextAttemptAt}', '1'::jsonb)` })
        .where(sql`${issueRecoveryActions.sourceIssueId} = ${issueId} and ${issueRecoveryActions.evidence}#>>'{systemRecovery,state}' in ('scheduled', 'awaiting_evidence')`);
      await Promise.all(await reconcileRetainedWorkspaces(db, runtime, heartbeat.resumeRemoteStopComments, true) ?? []);
      return (await t.holds()).map(hold => (hold.evidence.systemRecovery as { state?: string })?.state);
    }, { timeout: 40_000, interval: 250 }).toContain("exhausted");
    await expect.poll(async () => (await old()).metadata?.replaceBeforeReuse, { timeout: 40_000 }).toMatchObject({ refusedSave: true, runId: second.id });
    return { box, second, old, run };
  }

  /** A person's comment, until it has its answer. */
  async function answered(t: Awaited<ReturnType<typeof refusingSandboxTask>>) {
    const { db, heartbeat, issueId, pluginWorkerManager } = t;
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] }; next(); });
    app.use("/api", issueRoutes(db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))), { pluginWorkerManager }));
    await request(app).post(`/api/issues/${issueId}/comments`).send({ body: "Check April too." }).expect(201);
    await expect.poll(async () => {
      const later = new Date(Date.now() + 60 * 60_000);
      await settleUnrecoverableExecutions(db, later);
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await heartbeat.promoteDueScheduledRetries(later);
      await heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) })
        .where(and(eq(agentWakeupRequests.agentId, t.agentId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      return (await t.drain()).at(-1)?.status;
    }, { timeout: 60_000, interval: 500 }).toBe("succeeded");
    expect(await t.heard("Check April too.")).toBe(1);
    expect(t.boxes.size).toBe(2);
  }

  boxIt.each([true, false])("stops the sandbox and ends the file hold after thirty more days (conversation saved by run end: %s)", async savedAtClose => {
    const t = await refusingSandboxTask(fixture);
    const { db, heartbeat, issueId } = t;
    try {
      const { box, second, old, run } = await refusedTurn(t);
      await answered(t);
      const source = await old();
      expect(source.metadata?.reusableSandboxKeptAfterReplacement).toBeTruthy();
      expect(source.metadata?.reusableSandboxKeptAfterReplacement).not.toHaveProperty("disposition");
      // Model both sides of the independent conversation fence with the real save and turn events. At equality the
      // save covers the ended run. In the other case the save precedes its end and the disk must stay even at expiry.
      if (savedAtClose) {
        const stamp = source.metadata?.nativeHarnessBackup as { completedAt: string };
        await db.update(heartbeatRuns).set({ finishedAt: new Date(stamp.completedAt) }).where(eq(heartbeatRuns.id, second.id));
      } else {
        // A recovery that left the provider awake and did not confirm a stop.
        t.running.add(box);
        await db.update(environmentLeases).set({ status: "retained", releasedAt: null,
          metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination' - 'sandboxStopAndRetainReceipt'` }).where(eq(environmentLeases.id, source.id));
      }
      const sweep = () => heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await sweep();
      expect.soft(t.running.has(box)).toBe(false);
      const end = new Date(Date.now() + 31 * DAY);
      expect(await expireAbandonedWorkspaceFileHolds(db, end)).toEqual({ expired: 1 });
      const [said] = await db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "workspace.abandoned_files_released")));
      expect.soft(said?.details?.summary).toMatch(savedAtClose ? /should still be there until \w+ \d+, \d{4}\.$/ : /The old sandbox is kept, stopped\.$/);
      const removed = () => db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "workspace.abandoned_files_removed")));
      await cleanUpReplacedSandboxes(db, new Date(+end + 29 * DAY));
      await sweep();
      expect(t.boxes.has(box)).toBe(true);
      expect(await removed()).toHaveLength(0);
      expect.soft(await nextReplacedSandboxCleanupAt(db, 0)).toBe(savedAtClose ? +end + 30 * DAY : null);
      // However long: the only copy of a turn stays.
      for (const day of savedAtClose ? [31] : [31, 61, 400]) {
        await cleanUpReplacedSandboxes(db, new Date(+end + day * DAY));
        await sweep();
        await sweep();
      }
      const lease = await old();
      const trace = { status: lease.status, reason: lease.failureReason, keys: Object.keys(lease.metadata ?? {}),
        end: (await run()).finishedAt, save: (lease.metadata?.nativeHarnessBackup as { completedAt?: string })?.completedAt,
        calls: t.cleanup.filter(call => call.providerLeaseId === box).map(call => call.method) };
      expect.soft(Date.parse(trace.save ?? "") >= trace.end!.getTime(), JSON.stringify(trace)).toBe(savedAtClose);
      expect.soft(t.boxes.has(box), JSON.stringify(trace)).toBe(!savedAtClose);
      if (!savedAtClose) expect.soft(t.cleanup.some(call => call.providerLeaseId === box && call.method === "environmentDestroyLease")).toBe(false);
      expect.soft(await removed()).toHaveLength(savedAtClose ? 1 : 0);
    } finally { await t.close(); }
  }, 200_000);

  boxIt("keeps to the day it named when the next start comes after it and the sandbox no longer fits its environment", async () => {
    const t = await refusingSandboxTask(fixture);
    const { db, heartbeat, issueId } = t;
    try {
      const { box, second, old } = await refusedTurn(t);
      // The save covers the ended run, so nothing but the files speaks for the sandbox.
      const saved = ((await old()).metadata?.nativeHarnessBackup as { completedAt: string }).completedAt;
      await db.update(heartbeatRuns).set({ finishedAt: new Date(saved) }).where(eq(heartbeatRuns.id, second.id));
      const end = new Date(Date.now() + 31 * DAY);
      expect(await expireAbandonedWorkspaceFileHolds(db, end)).toEqual({ expired: 1 });
      const [said] = await db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "workspace.abandoned_files_released")));
      expect(said?.details?.summary).toMatch(/should still be there until \w+ \d+, \d{4}, unless the task or its workspace is closed first\.$/);
      await db.update(environments).set({ config: sql`${environments.config} || '{"from":"box:second"}'::jsonb` }).where(eq(environments.id, t.environmentId));
      await answered(t);
      const sweep = () => heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await sweep();
      expect(t.boxes.has(box), "the day it named").toBe(true);
      expect((await old()).metadata?.reusableSandboxKeptAfterReplacement).toMatchObject({ replacementLeaseId: expect.any(String) });
      expect((await t.turns()).map(turn => turn.before), "the same conversation").toEqual([0, 1, 2]);
      await cleanUpReplacedSandboxes(db, new Date(+end + 29 * DAY));
      await sweep();
      expect(t.boxes.has(box)).toBe(true);
      expect(t.running.has(box)).toBe(false);
      await cleanUpReplacedSandboxes(db, new Date(+end + 30 * DAY));
      await sweep();
      expect(t.boxes.has(box)).toBe(false);
    } finally { await t.close(); }
  }, 200_000);
});
