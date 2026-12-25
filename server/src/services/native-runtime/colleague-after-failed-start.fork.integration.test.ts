// Fork: a colleague's turn can finish on either side of the automatic addition of a saved message.
// Real board routes, queue, worker, Runner and PostgreSQL; only the sandbox and model are stand-ins.
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { agentWakeupRequests, authUsers, companyMemberships, issues } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { reconsiderQueuedCommentSteering } from "../../modules/wake-queue/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { instanceSettingsService } from "../instance-settings.js";

const saved = "Check April too.", next = "Check May too.";

describeEmbeddedPostgres("a colleague after a failed start", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.release("answer"); await t?.close(); });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
  });

  function board(userId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [t.companyId] };
      next();
    });
    const storage = createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http")));
    app.use("/api", issueRoutes(t.db, storage, { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    return request(app);
  }

  async function post(userId: string, action: "comments" | "retry", body: object) {
    const reply = await board(userId).post(`/api/issues/${t.issueId}/${action}`).send(body);
    expect(reply.status, reply.body.error).toBeLessThan(300);
    return reply.body.id as string;
  }

  const waiting = () => t.db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, t.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution")));

  async function anotherWriter() {
    const colleague = randomUUID();
    await t.db.insert(authUsers).values({ id: colleague, name: "Colleague", email: `${colleague}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: colleague, principalType: "user", status: "active", membershipRole: "owner" });
    return colleague;
  }

  async function failStart() {
    t.provider.refuseAcquire = true;
    const id = await post(t.owner, "comments", { body: saved });
    await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return (await t.runs())[0]?.status; }, { timeout: 60_000 }).toBe("failed");
    const [failed] = await t.drain();
    expect(await t.turns()).toEqual([]);
    expect(await waiting()).toMatchObject([{ requestedByActorId: t.owner, payload: { preDispatchInputOnly: true } }]);
    t.provider.refuseAcquire = false;
    return { id, failed };
  }

  for (const action of ["Retry", "message"]) boxIt.each(["before", "after"])(`${action} finishes %s the addition`, async order => {
    const colleague = await anotherWriter();
    const { id, failed } = await failStart();

    // Hold both sides. With the board's countdown on, automatic additions wait for a decision.
    const settings = instanceSettingsService(t.db);
    await settings.updateExperimental({ enableQueuedMessageSteerCountdown: true });
    const add = async () => {
      await settings.updateExperimental({ enableQueuedMessageSteerCountdown: false });
      await reconsiderQueuedCommentSteering(t.db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId });
    };
    await t.hold("answer");
    if (action === "Retry") await post(colleague, "retry", { observedRunId: failed!.id, idempotencyKey: randomUUID() });
    else await post(colleague, "comments", { body: next });
    await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return (await t.turns()).length; }, { timeout: 60_000 }).toBe(1);
    expect(await t.steers()).toEqual([]);
    if (order === "after") {
      await add();
      await expect.poll(async () => (await t.runs())[1]?.resultJson?.queuedSteeringAcknowledgements,
        { timeout: 30_000 }).toMatchObject({ [id]: { status: "acknowledged" } });
      expect(await t.steeredText()).toContain(saved);
    }
    await t.release("answer");
    await expect.poll(async () => (await t.drain()).some(run => ["queued", "running", "scheduled_retry"].includes(run.status)),
      { timeout: 90_000 }).toBe(false);
    if (order === "before") {
      await add();
      expect(await t.steers()).toEqual([]);
    }
    const runs = (await t.runs()).slice(1);
    expect(await waiting()).toEqual([]);
    if (action === "Retry") {
      expect(runs[0]!.contextSnapshot?.executionContinuation).toMatchObject({ objectiveSource: { kind: "comment", id } });
      expect(runs[0]!.runnerProfileJson?.nativeDeliveredContinuationMessages).toHaveProperty(id);
    }
    // Retry has the original request as its objective. A colleague's new message has it only as history:
    // unless the running turn took the addition, the author is still owed a turn.
    const owesTurn = action === "message" && order === "before";
    expect(runs.map(run => run.status)).toEqual(owesTurn ? ["succeeded", "succeeded"] : ["succeeded"]);
    expect((await t.turns())[0]!.text).toContain(action === "Retry" ? saved : next);
    if (owesTurn) {
      expect(runs[1]!.responsibleUserId).toBe(t.owner);
      expect(runs[1]!.contextSnapshot?.wakeCommentIds).toContain(id);
      expect((await t.turns())[1]!.text).toContain(saved);
    }
  }, 240_000);

  const countdown = (on: boolean) => instanceSettingsService(t.db).updateExperimental({ enableQueuedMessageSteerCountdown: on });
  const waitForTurn = (count: number) => expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return (await t.turns()).length; }, { timeout: 60_000 }).toBe(count);

  boxIt("a person's block holds the saved message when the colleague's turn ends", async () => {
    await failStart();
    const other = await anotherWriter();
    await countdown(true);
    await t.hold("answer");
    await post(other, "comments", { body: next });
    await waitForTurn(1);
    const turn = (await t.runs()).at(-1)!;
    // Completion saves the run's outcome, then finishes its wake, then releases the task. Hold just
    // that wake so that the person can block the task after the good turn but before release.
    await t.db.transaction(async tx => {
      await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.id, turn.wakeupRequestId!)).for("no key update");
      await t.release("answer");
      await expect.poll(async () => (await t.runs())[1]?.status, { timeout: 30_000 }).toBe("succeeded");
      await board(other).patch(`/api/issues/${t.issueId}`).send({ status: "blocked",
        unblockDescriptor: { owner: "board", action: "Wait for the report." } }).timeout(20_000).expect(200);
    });
    await expect.poll(async () => {
      const [task] = await t.db.select({ execution: issues.executionRunId }).from(issues).where(eq(issues.id, t.issueId));
      return task!.execution;
    }, { timeout: 30_000 }).not.toBe(turn.id);
    const runs = await t.drain();
    await countdown(false);
    expect(runs.map(run => run.status)).toEqual(["failed", "succeeded"]);
    expect(await waiting()).toMatchObject([{ requestedByActorId: t.owner, payload: { preDispatchInputOnly: true } }]);
    const queue = await board(t.owner).get(`/api/issues/${t.issueId}/queued-comments`).expect(200);
    expect(queue.body.entries).toMatchObject([{ comment: { body: saved } }]);
    expect(await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId))).toEqual([{ status: "blocked" }]);
  }, 240_000);
});
