// Fork: a person's message starts a run, and while that run still prepares, the person blocks the task. The start fails before
// any provider work, because the last session's files could not be saved. The server repeats such a start by itself, and on
// a blocked task too. But this block is newer than the message, so it stays, and the message waits until it is gone.
// Real routes, queue, worker, PostgreSQL, executor and Runner. The provider is a stand-in that refuses the transfers.
import { join } from "node:path";
import { writeFile } from "node:fs/promises";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect } from "vitest";
import { issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { registerOwnershipReconciliationWork } from "./native-finalization-reconciler.js";
import { warmIdleCloseRetryTiming, warmRetirementSaveWait } from "./native-session-executor.js";

const WORDS = "Check April too.";
const BLOCK = { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the legal review." } };

describeEmbeddedPostgres("a person's block while a run for their older message still prepares", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt("stays when that start fails, and the message is answered once after it", async () => {
    const t = await refusingSandboxTask(fixture, { agentFiles: true }), delaysMs = warmRetirementSaveWait.delaysMs, retryMs = warmIdleCloseRetryTiming.retryMs;
    const storage = createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http")));
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: true,
        memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never;
      next();
    });
    app.use("/api", issueRoutes(t.db, storage, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    // The server's own background work, as index.ts registers it.
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: () => undefined }), run = () => true, { heartbeat } = t;
    const workers = [registerOwnershipReconciliationWork(t.db, work, run, { enabled: async () => true }), registerEnvironmentCleanupWork(t.db, work, { canRun: run, minimumSpacingMs: 1_000,
      sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }), heartbeat.registerResidualRecoveryWork(work, run), heartbeat.registerIssueStateRecoveryWork(work, run),
      heartbeat.registerDeferredReceiptWork(work, run), heartbeat.registerRunDispatchWork(work, run),
      heartbeat.registerScheduledRetryCancellationWork(work, run), heartbeat.registerNativeWorkspaceFinalizationWork(work, run),
      heartbeat.registerNativeEnvironmentSettlementWork(work, run), heartbeat.registerNativeResultCommitWork(work, run),
      heartbeat.registerUnsafeWorkspaceExportWork(work, run), heartbeat.registerCancelledWorkspacePreservationWork(work, run)];
    const change = (body: object) => request(app).patch(`/api/issues/${t.issueId}`).send(body).expect(200);
    const until = (what: string, reached: () => Promise<boolean>) => expect.poll(reached, { timeout: 90_000, interval: 250, message: what }).toBe(true);
    try {
      warmRetirementSaveWait.delaysMs = [300, 300, 300];
      warmIdleCloseRetryTiming.retryMs = 500;
      await Promise.all(workers.map(worker => worker.ready));
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));
      await writeFile(join(t.agentFiles, "AGENTS.md"), "Check the ledger twice.\n");
      let blocked: Promise<unknown> | undefined;
      t.provider.refuse = async ({ direction }) => {
        const start = (await t.runs())[1];
        // Once the start has failed, the owed save gets through. Until then every next run would wait for it.
        if (direction !== "out" || !start || start.finishedAt) return false;
        await (blocked ??= change(BLOCK));
        return true;
      };
      await request(app).post(`/api/issues/${t.issueId}/comments`).send({ body: WORDS }).expect(201);
      const attempts = async () => (await t.runs()).slice(1);
      await until("the failed start and its retry", async () => (await attempts()).length === 2 && (await attempts()).every(run => run.finishedAt));
      const [failed, retry] = await attempts();
      expect(failed).toMatchObject({ status: "failed", error: expect.stringContaining("could not be retired") });
      expect(retry).toMatchObject({ status: "cancelled", startedAt: null, retryOfRunId: failed!.id, scheduledRetryReason: "interrupted_preparation" });
      expect((await request(app).get(`/api/issues/${t.issueId}`).expect(200)).body).toMatchObject(BLOCK);
      expect(await t.heard(WORDS)).toBe(0);

      await change({ status: "todo" });
      await until("the answer", async () => (await attempts()).at(-1)!.status === "succeeded");
      expect(await t.heard(WORDS)).toBe(1);
      expect(await attempts()).toHaveLength(3);
    } finally {
      warmRetirementSaveWait.delaysMs = delaysMs;
      warmIdleCloseRetryTiming.retryMs = retryMs;
      await work.stop();
      await t.close();
    }
  }, 300_000);
});
