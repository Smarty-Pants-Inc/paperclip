// A person's message is stopped before Pi sees it. When the next turn gets the words, it needs the picture too.
// The provider and model are stand-ins. The board Stop, queue, Runner, storage, workspace and transfers are real.
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, vi } from "vitest";
import { authUsers, companyMemberships, heartbeatRunEvents, issueComments, issues, provisionProcessWorkClaims } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { getStorageService } from "../../storage/index.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../controller-instance-lease.js";
import { crossProcessWorkEnabled, startCrossProcessWork } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { issueService } from "../issues.js";
import { createRunStartHandover, isRunControllerReady, registerRunStartHandover } from "../run-start-handover.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { registerNativeCancellationDelivery } from "./native-cancellation-delivery.js";
import { registerNativeCommandTopics } from "./native-command-delivery.js";
import { registerOwnershipReconciliationWork } from "./native-finalization-reconciler.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
const picture = Buffer.from("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==", "base64");
const april = "Check April in the picture.", may = "Check May too.";
const pathsIn = (text: string) => text.match(/\.paperclip-runtime\/inbound\/remote-[\da-f-]+\/content\.png/g) ?? [];

async function stagedFile(t: Task, path: string) {
  const run = (await t.runs()).at(-1)!;
  const folder = remoteWorkspaceRunReferenceSchema.parse(run.runnerProfileJson?.remoteWorkspace);
  return readFile(join(t.boxes.get(folder.providerLeaseId)!.outside(folder.remoteCwd), path));
}

async function say(t: Task, user: string, body: string, filename?: string) {
  const { db, issueId, companyId } = t;
  await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
  const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: user, body }).returning();
  if (filename) {
    const stored = await getStorageService().putFile({ companyId, namespace: `issues/${issueId}`, originalFilename: filename,
      contentType: "image/png", body: picture });
    await issueService(db).createAttachment({ issueId, issueCommentId: comment!.id, createdByUserId: user,
      provider: stored.provider, objectKey: stored.objectKey, contentType: stored.contentType, byteSize: stored.byteSize,
      sha256: stored.sha256, originalFilename: stored.originalFilename });
  }
  await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
    requestedByActorType: "user", requestedByActorId: user, payload: { issueId, commentId: comment!.id, mutation: "comment" },
    contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
}

async function stop(t: Task, runId: string) {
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

async function serve(t: Task, url: string) {
  const { db, heartbeat } = t, ready = () => true;
  // Only when the sandbox fixture did not already register this controller.
  const startController = crossProcessWorkEnabled() && !isRunControllerReady();
  const work = createDeliveryWorkCoordinator({ owner: db, canRun: ready, crossProcessQueues: startController, onError: error => { throw error; } });
  let starts: ReturnType<typeof createRunStartHandover> | undefined;
  let disconnect: (() => Promise<void>) | undefined, unregister: (() => void) | undefined;
  if (startController) {
    await provisionProcessWorkClaims(db);
    registerControllerInstanceDb(db);
    await registerControllerInstanceLeaseWork(db, work).ready;
    starts = createRunStartHandover({ db, coordinator: work, crossProcessWork: true, canDispatch: ready });
    registerRunStartHandover(starts);
    await starts.ready;
    await starts.begin();
    await expect.poll(isRunControllerReady, { timeout: 30_000 }).toBe(true);
    unregister = registerNativeCommandTopics(db);
    disconnect = await startCrossProcessWork(db, url);
    await registerNativeCancellationDelivery(db, work, { personStopRunCancellation: heartbeat }).ready;
  }
  const passes = [registerEnvironmentCleanupWork(db, work, { canRun: ready, minimumSpacingMs: 1_000,
    sweepPending: async backoffMs => { await heartbeat.sweepPendingCleanupLeases({ backoffMs }); } }),
    registerWorkspaceRecoveryWork(db, work, environmentRuntimeService(db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, ready),
    registerOwnershipReconciliationWork(db as never, work, ready), heartbeat.registerResidualRecoveryWork(work, ready),
    heartbeat.registerIssueStateRecoveryWork(work, ready), heartbeat.registerDeferredReceiptWork(work, ready), heartbeat.registerRunDispatchWork(work, ready),
    heartbeat.registerScheduledRetryCancellationWork(work, ready), heartbeat.registerNativeWorkspaceFinalizationWork(work, ready),
    heartbeat.registerNativeEnvironmentSettlementWork(work, ready), heartbeat.registerNativeResultCommitWork(work, ready),
    heartbeat.registerUnsafeWorkspaceExportWork(work, ready), heartbeat.registerCancelledWorkspacePreservationWork(work, ready)];
  await Promise.all(passes.map(pass => pass.ready));
  return async () => {
    if (starts) { await starts.stop(); registerRunStartHandover(null); }
    await work.stop();
    if (startController) resetControllerInstanceLeaseForTests();
    await disconnect?.();
    unregister?.();
  };
}

async function stopBeforeTurn(t: Task) {
  let release!: () => void, held = false;
  const gate = new Promise<void>(resolve => { release = resolve; });
  t.provider.before = async () => {
    if (!held) { const runs = await t.runs(); held = runs.length === 2 && runs[1]!.status === "running"; }
    if (held) await gate;
  };
  try {
    await say(t, t.owner, april, "ledger-april.png");
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(() => held, { timeout: 75_000 }).toBe(true);
    const pending = (await t.runs())[1]!;
    const pressed = stop(t, pending.id);
    await expect.poll(async () => {
      const row = (await t.runs())[1]!;
      return Boolean(row.resultJson?.startupCancellation || row.status === "cancelled");
    }, { timeout: 30_000 }).toBe(true);
    release();
    await pressed;
    await t.drain();
    expect((await t.runs())[1]!.status).toBe("cancelled");
    expect(await t.turns()).toHaveLength(1);
  } finally { release(); t.provider.before = undefined; }
}

describeEmbeddedPostgres("the picture of a message sent before Stop", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  boxIt.each(["carry", "both pictures", "full", "other writer", "kept turn"] as const)("delivers the next message: %s", async scenario => {
    const t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const end = await serve(t, fixture.current.temporary.connectionString);
    const limit = process.env.PAPERCLIP_MAX_STAGED_ATTACHMENTS;
    let held = false;
    try {
      await t.say("Check March.");
      const [first] = await t.drain();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      let oldPath: string | undefined, thread: string | undefined;
      if (scenario === "kept turn") {
        await t.endlessTurns(true);
        await t.answersStop();
        await say(t, t.owner, april, "ledger-april.png");
        const draining = t.drain();
        await expect.poll(async () => (await t.turns()).length, { timeout: 90_000 }).toBe(2);
        const turn = (await t.turns())[1]!, running = (await t.runs()).at(-1)!;
        thread = turn.thread;
        oldPath = pathsIn(turn.text!)[0];
        const original = oldPath ? await stagedFile(t, oldPath) : null;
        await expect.poll(async () => (await t.db.select({ event: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
          .where(eq(heartbeatRunEvents.runId, running.id))).map(row => row.event), { timeout: 30_000 }).toContain("turn.started");
        await t.endlessTurns(false);
        await stop(t, running.id);
        await draining;
        expect(original).toEqual(picture);
      } else await stopBeforeTurn(t);
      let writer = t.owner;
      if (scenario === "other writer") {
        writer = randomUUID();
        await t.db.insert(authUsers).values({ id: writer, name: "Another", email: `${writer}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
        await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "user", principalId: writer, status: "active", membershipRole: "owner" });
      }
      if (scenario === "full") vi.stubEnv("PAPERCLIP_MAX_STAGED_ATTACHMENTS", "1");
      await t.hold("answer"); held = true;
      const currentPicture = scenario === "full" || scenario === "both pictures";
      await say(t, writer, may, currentPicture ? "ledger-may.png" : undefined);
      void t.heartbeat.resumeQueuedRuns();
      await expect.poll(() => t.heard(may), { timeout: 150_000 }).toBe(1);
      const text = (await t.turns()).at(-1)!.text!;
      const paths = pathsIn(text);
      if (scenario === "kept turn") {
        expect((await t.turns()).at(-1)!.thread).toBe(thread);
        // Cleanup empties the old file in place. The old path still exists, but no longer supplies the picture.
        expect(await stagedFile(t, oldPath!)).toHaveLength(0);
        expect(paths).not.toContain(oldPath);
        expect(text.includes("earlier path no longer holds the file")).toBe(true);
      } else if (scenario !== "other writer") expect(text.includes(april)).toBe(true);
      const earlierPicture = scenario !== "full" && scenario !== "other writer";
      expect(text.includes("ledger-april.png")).toBe(earlierPicture);
      expect(text.includes("ledger-may.png")).toBe(currentPicture);
      expect(text.includes("attachment limit")).toBe(scenario === "full");
      expect(paths).toHaveLength(Number(earlierPicture) + Number(currentPicture));
      expect(new Set(paths).size).toBe(paths.length);
      for (const path of paths) expect(await stagedFile(t, path)).toEqual(picture);
      await t.release("answer"); held = false;
      await t.drain();
      expect((await t.runs()).at(-1)!.status).toBe("succeeded");
      expect(await t.heard(may)).toBe(1);
      if (scenario === "kept turn") {
        await t.say("Check June too.");
        await t.drain();
        const next = (await t.turns()).at(-1)!.text!;
        expect(next.includes("Check June too.")).toBe(true);
        expect(pathsIn(next)).toEqual([]);
      }
    } finally {
      if (held) await t.release("answer");
      vi.stubEnv("PAPERCLIP_MAX_STAGED_ATTACHMENTS", limit);
      await t.heartbeat.drainActiveRunExecutions();
      await end();
      await t.close();
    }
  }, 600_000);
});
