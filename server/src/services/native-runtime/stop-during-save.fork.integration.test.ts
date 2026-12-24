// Fork: Pi completes a turn on Stop. A final save can still need the sandbox after the run is cancelled.
// Real Stop route, queue, Runner, database, workspace worker and lease sweep. Set the run's end as in the cancellation race.
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { agents, environmentLeases, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, provisionProcessWorkClaims, workspaceOperations } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../controller-instance-lease.js";
import { crossProcessWorkEnabled, startCrossProcessWork } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { committedRemoteWorkspaceFinalSave } from "../remote-workspaces.js";
import { createRunStartHandover, isRunControllerReady, registerRunStartHandover } from "../run-start-handover.js";
import { registerNativeCancellationDelivery } from "./native-cancellation-delivery.js";
import { registerNativeCommandTopics } from "./native-command-delivery.js";
import { nativeWorkspaceFinalizationWork } from "./native-workspace-finalization-work.js";

async function stop(t: Awaited<ReturnType<typeof refusingSandboxTask>>, runId: string) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
    next();
  });
  app.use("/api", agentRoutes(t.db));
  app.use(errorHandler);
  await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
}

describeEmbeddedPostgres("a cancelled turn with a save still due", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  boxIt.each(["no turn", "one refusal", "all attempts refused"] as const)("releases the sandbox as soon as the save ends: %s", async scenario => {
    const t = await refusingSandboxTask(fixture);
    const { companyId, db, heartbeat, pluginWorkerManager } = t;
    const errors: unknown[] = [];
    // A newer sandbox fixture already registers the controller and Stop delivery. Never register them twice.
    const startController = crossProcessWorkEnabled() && !isRunControllerReady();
    const work = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, crossProcessQueues: startController,
      onError: error => { errors.push(error); } });
    let starts: ReturnType<typeof createRunStartHandover> | undefined;
    let disconnect: (() => Promise<void>) | undefined, unregister: (() => void) | undefined;
    try {
      if (startController) {
        await provisionProcessWorkClaims(db);
        registerControllerInstanceDb(db);
        await registerControllerInstanceLeaseWork(db, work).ready;
        starts = createRunStartHandover({ db, coordinator: work, crossProcessWork: true, canDispatch: () => true });
        registerRunStartHandover(starts);
        await starts.ready;
        await starts.begin();
        await expect.poll(isRunControllerReady, { timeout: 30_000 }).toBe(true);
        unregister = registerNativeCommandTopics(db);
        disconnect = await startCrossProcessWork(db, fixture.current.temporary.connectionString);
        await registerNativeCancellationDelivery(db, work, { personStopRunCancellation: heartbeat }).ready;
      }
      t.provider.reopenRecordedFolder = true;
      await db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"idleTimeoutMs":60000}'::jsonb` }).where(eq(agents.id, t.agentId));
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      if (scenario === "no turn") {
        // Stop the next start while it unpacks a new provider package, before it can change any files.
        await t.upgradePack();
        let release!: () => void, preparing = false;
        const unpack = new Promise<void>(resolve => { release = resolve; });
        t.provider.needs = async command => {
          if (command.includes("tar --zstd --ignore-zeros")) { preparing = true; await unpack; }
          return 0;
        };
        await t.say("Check April.");
        const draining = t.drain();
        try {
          await expect.poll(() => preparing, { timeout: 90_000 }).toBe(true);
          const pending = (await t.runs()).at(-1)!;
          const pressed = stop(t, pending.id);
          await expect.poll(async () => (await t.runs()).at(-1)?.resultJson?.startupCancellation, { timeout: 30_000 }).toBeTruthy();
          release();
          await pressed;
          await draining;
          expect((await t.runs()).at(-1)?.status).toBe("cancelled");
          expect((await t.turns()).length).toBe(1);
          const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, pending.id));
          expect(coordinator?.resultId).toBeFalsy();
          await heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId });
          const leases = await db.select({ status: environmentLeases.status }).from(environmentLeases)
            .where(eq(environmentLeases.heartbeatRunId, pending.id));
          expect(leases).toEqual([{ status: "released" }]);
        } finally { release(); await draining; }
        return;
      }
      await t.answersStop();
      await t.endlessTurns(true);
      await t.writeMonthOnNextTurn();
      await t.say("Check April.");
      const draining = t.drain();
      await expect.poll(async () => (await t.turns()).length, { timeout: 90_000 }).toBe(2);
      const run = (await t.runs()).at(-1)!;
      const runId = run.id;
      const folder = remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
      const { leaseId, providerLeaseId, workspaceId } = folder;
      const lease = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0]!;
      const final = async () => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
      const ops = () => db.select({ status: workspaceOperations.status, stderr: workspaceOperations.stderrExcerpt })
        .from(workspaceOperations).where(and(eq(workspaceOperations.heartbeatRunId, runId), eq(workspaceOperations.phase, "workspace_finalize")))
        .orderBy(workspaceOperations.createdAt);
      const saved = () => committedRemoteWorkspaceFinalSave(db, { companyId, workspaceId, runId });
      await expect.poll(async () => (await db.select({ event: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, runId))).map(row => row.event), { timeout: 30_000 }).toContain("turn.started");
      await t.endlessTurns(false);
      const calls: string[] = [];
      let asleep = false, attempts = 0;
      t.provider.before = async (method, id) => {
        if (id !== providerLeaseId) return;
        if (method === "environmentResumeLease") { calls.push("resume"); asleep = false; }
        if (method === "environmentStopLease") { calls.push("stop"); asleep = true; }
        if (method === "environmentDestroyLease") calls.push("destroy");
      };
      t.provider.needs = async command => {
        if (command.includes("/archive.cjs") && command.includes("/workspace-snapshots/")) {
          const refuse = ++attempts === 1 || scenario === "all attempts refused";
          calls.push(asleep ? "archive asleep" : refuse ? "archive refused" : "archive awake");
          if (refuse || asleep) {
            throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Archive command unavailable" });
          }
        }
        return 0;
      };
      await stop(t, runId);
      await draining;
      // A confirmed Pi interrupt ends just the turn. If the run cancellation wins the race with its result,
      // the run itself is cancelled too. Put that end beside the real result, leaving the lease and the save untouched.
      await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", error: "Cancelled by a user", finishedAt: new Date(),
        resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ cancelledByActorType: "user", cancelledByUserId: t.owner })}::jsonb` })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "running")));
      const report = async () => JSON.stringify({ runId, calls, ops: await ops(), phase: (await final()).phase, failure: (await final()).failureCode,
        lease: (await lease()).status, runs: (await t.runs()).map(r => [r.status, r.errorCode]), errors: errors.map(String) });
      expect((await db.select({ event: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
        .where(eq(heartbeatRunEvents.runId, runId))).map(row => row.event)).toEqual(expect.arrayContaining(["turn.completed", "run.result.accepted"]));
      expect((await t.runs()).find(r => r.id === runId)?.status).toBe("cancelled");
      const sweep = async () => { await heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId, leaseId }); };
      const worker = nativeWorkspaceFinalizationWork(db, { environmentRuntime: environmentRuntimeService(db, { pluginWorkerManager }),
        pluginWorkerManager, onWorkspaceSettled: sweep });
      // Advance the stored retry deadline, not the sandbox lifetime or a lease. The real worker still admits and owns the save.
      const retry = async () => {
        const row = await final();
        expect(row, await report()).toMatchObject({ phase: "retryable_failure", leaseOwner: null, failureCode: "native_workspace_sync_out_failed" });
        expect(row.resultId).toBeTruthy();
        expect(row.nextAttemptAt).not.toBeNull();
        await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date() }).where(eq(nativeRunFinalizations.runId, runId));
        const [due] = await worker.load({ companyId, runId });
        expect(due, await report()).toBeDefined();
        await worker.check(due!);
      };
      expect(calls, await report()).toEqual(["archive refused"]);
      expect((await lease()).status).toBe("active");
      if (scenario === "one refusal") {
        await t.say("Now check May.");
        expect((await t.drain()).some(r => r.errorCode === "workspace_busy"), await report()).toBe(true);
        expect(await t.heard("Now check May.")).toBe(0);
      }
      await sweep();
      await retry();
      if (scenario === "all attempts refused") {
        expect((await lease()).status, await report()).toBe("active");
        await sweep();
        await retry();
        expect(await final()).toMatchObject({ phase: "terminal_failure", failureCode: "native_workspace_sync_out_retry_exhausted" });
        expect(calls, await report()).toEqual(["archive refused", "archive refused", "archive refused", "stop"]);
        expect((await lease()).status).toBe("released");
        expect(await saved()).toBeNull();
        expect(await t.holds()).toContainEqual(expect.objectContaining({ status: "active", ownerType: "board",
          cause: "native_workspace_sync_out_retry_exhausted", nextAction: expect.stringContaining("recovery") }));
        expect(errors).toEqual([]);
        return;
      }
      expect(await saved(), await report()).toBeTruthy();
      expect(calls).toContain("archive awake");
      expect(calls).not.toContain("stop");
      await sweep();
      expect((await lease()).status, await report()).toBe("released");
      const ready = () => true;
      const passes = [heartbeat.registerNativeResultCommitWork(work, ready), heartbeat.registerNativeEnvironmentSettlementWork(work, ready),
        heartbeat.registerDeferredReceiptWork(work, ready), heartbeat.registerRunDispatchWork(work, ready), heartbeat.registerResidualRecoveryWork(work, ready)];
      await Promise.all(passes.map(pass => pass.ready));
      await expect.poll(async () => t.heard("Now check May."), { timeout: 75_000 }).toBe(1)
        .catch(async error => { throw new Error(`${error.message}\n${await report()}`); });
      await t.drain();
      const last = (await t.runs()).at(-1)!;
      expect(last.status, await report()).toBe("succeeded");
      const next = remoteWorkspaceRunReferenceSchema.parse(last.runnerProfileJson?.remoteWorkspace);
      expect(await readFile(join(t.boxes.get(next.providerLeaseId)!.outside(next.remoteCwd), "month.txt"), "utf8")).toBe("March");
      expect(await t.heard("Now check May.")).toBe(1);
      expect(calls).not.toContain("destroy");
      expect(errors).toEqual([]);
    } finally {
      if (starts) { await starts.stop(); registerRunStartHandover(null); }
      await work.stop();
      if (startController) resetControllerInstanceLeaseForTests();
      await disconnect?.();
      unregister?.();
      await t.close();
    }
  }, 600_000);
});
