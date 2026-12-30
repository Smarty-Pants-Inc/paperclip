// Fork: somebody stops an agent's start while its program opens, and writes again a few seconds later. The stopped start can still
// hold the task then, so the message is laid aside. It must be heard by itself, once, when that start is over; and a Stop alone starts nothing.
// Real Stop and comment routes, queue, workers, PostgreSQL, executor and Runner. The sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { environmentLeases, issueComments, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { reconcileAbandonedExecutionControl } from "../execution-control-reconciliation.js";
import { executionControlSchedule, registerExecutionControlWork } from "../execution-control-work.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { deliverExecutionStatuses } from "../execution-status-delivery.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";

describeEmbeddedPostgres("a message right after a Stop", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const pause = (ms: number) => new Promise(done => setTimeout(done, ms));

  /** The server's own background work, as index.ts registers it: a message laid aside is taken up by it and by nothing else. */
  async function startServer(t: Awaited<ReturnType<typeof refusingSandboxTask>>) {
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined });
    const run = () => true, { heartbeat } = t;
    const next = executionControlSchedule(t.db);
    registerExecutionControlWork(work, [
      { queue: DELIVERY_QUEUES.executionFinalization, run: () => reconcileAbandonedExecutionControl(t.db), next: next.finalization },
      { queue: DELIVERY_QUEUES.executionStatus, run: () => deliverExecutionStatuses(t.db), next: next.status },
      { queue: DELIVERY_QUEUES.executionDisposition, run: () => settleUnrecoverableExecutions(t.db), next: next.disposition },
      { queue: DELIVERY_QUEUES.executionContinuation, run: () => deliverReconciledExecutions(t.db, heartbeat.wakeup), next: next.continuation },
      { queue: DELIVERY_QUEUES.executionPersonInput, run: async () => { await settleUnrecoverableExecutions(t.db);
        await deliverReconciledExecutions(t.db, heartbeat.wakeup); }, next: async () => null, spacingMs: 1_000 }], run);
    await Promise.all([
      registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
        sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
      registerWorkspaceRecoveryWork(t.db, work, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
        heartbeat.resumeRemoteStopComments, run),
      heartbeat.registerResidualRecoveryWork(work, run), heartbeat.registerIssueStateRecoveryWork(work, run),
      heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerNativeRunProjectionWork(work, run), heartbeat.registerUnsafeWorkspaceExportWork(work, run),
      heartbeat.registerCancelledWorkspacePreservationWork(work, run)].map(pass => pass.ready));
    return () => work.stop();
  }

  /** The owner of the task, or of the chat, with the real routes for Stop and comments. */
  async function personIn(t: Awaited<ReturnType<typeof refusingSandboxTask>>, place: "chat" | "task") {
    if (place === "chat") await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner,
      conversationState: "waiting", status: "in_review" }).where(eq(issues.id, t.issueId));
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never;
      next();
    }).use("/api", agentRoutes(t.db), issueRoutes(t.db, {} as never, { pluginWorkerManager: t.pluginWorkerManager })).use(errorHandler);
    const write = async (body: string) => expect((await request(app).post(`/api/issues/${t.issueId}/comments`)
      .send({ body, ...(place === "chat" ? { clientRequestId: randomUUID() } : {}) })).status).toBe(201);
    return { app, write };
  }

  // Whether the stopped start still holds the task when she writes is a toss. Each place is played twice, and she is heard either way.
  boxIt.each(["chat", "chat", "task", "task"] as const)("is heard once, by itself, after a Stop of the first start in a %s", async place => {
    const t = await refusingSandboxTask(fixture), stopServer = await startServer(t);
    try {
      t.provider.reopenRecordedFolder = true;
      const { app, write } = await personIn(t, place);
      await t.holdNextStart();
      await write("Check April.");
      await expect.poll(() => t.startIsHeld(), { timeout: 60_000 }).toBe(true);
      const [stopped] = await t.runs();
      expect((await request(app).post(`/api/heartbeat-runs/${stopped!.id}/cancel`).send({})).status).toBe(200);
      await pause(3_000);
      expect(await t.runs(), "the Stop starts nothing").toHaveLength(1);
      await write("Only May, please.");
      await write("And June.");
      // The stopped start lets go of the task after half a minute. She doesn't have to write once more.
      await expect.poll(() => t.heard("And June."), { timeout: 90_000, interval: 200 }).toBe(1);
      await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded");
      // The next round of the pass over messages laid aside finds nothing left.
      await pause(35_000);
      expect([await t.heard("Only May, please."), await t.heard("And June.")]).toEqual([1, 1]);
    } finally { await stopServer(); await t.close(); }
  }, 300_000);

  // What that Stop gave back to her is no request any more, though it still stands in the thread.
  boxIt.each([["chat", "at once"], ["task", "at once"], ["task", "after the clean-up"]] as const)(
    "brings the next message without the one she took back, in a %s (written %s)", async (place, when) => {
    const t = await refusingSandboxTask(fixture), stopServer = await startServer(t);
    try {
      t.provider.reopenRecordedFolder = true;
      const { app, write } = await personIn(t, place);
      await t.holdNextStart();
      await write("Check April.");
      await expect.poll(() => t.startIsHeld(), { timeout: 60_000 }).toBe(true);
      const stopped = (await t.runs())[0]!.id;
      expect((await request(app).post(`/api/heartbeat-runs/${stopped}/cancel`).send({})).status).toBe(200);
      if (when === "after the clean-up") await expect.poll(async () => {
        const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
        const leases = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, stopped));
        return !task!.executionRunId && leases.every(lease => lease.releasedAt && lease.status !== "pending_cleanup");
      }, { timeout: 120_000, interval: 200 }).toBe(true);
      await write("Check May.");
      await expect.poll(() => t.heard("Check May."), { timeout: 90_000, interval: 200 }).toBe(1);
      await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded");
      expect([await t.heard("Check April."), await t.heard("Check May.")]).toEqual([0, 1]);
      const [april] = await t.db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.body, "Check April.")));
      expect(april, "the thread keeps it").toMatchObject({ deletedAt: null });
      expect((await t.runs())[0]!.resultJson?.personStop).toMatchObject({ returned: [april!.id] });
    } finally { await stopServer(); await t.close(); }
  }, 300_000);
});
