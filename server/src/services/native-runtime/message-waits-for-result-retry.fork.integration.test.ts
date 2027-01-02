// Fork: a turn has ended and its files are saved, but the first try to write its result down failed. Its run already counts as succeeded, so
// another server took the person's next message at once. It could not use that turn's sandbox yet and failed, and nobody heard the message.
// Two real servers, PostgreSQL, executor and Runner. The database refuses the write; the retry comes at its own time, 30 seconds later.
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { heartbeatRunEvents, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { shareWork } from "../../__tests__/helpers/shared-work.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { notifyNativeResultCommit } from "../native-result-commit-notifications.js";
import { startTaskDrain, stopTaskDrain } from "../task-admission.js";

describeEmbeddedPostgres("a message right after a turn whose result could not be written down", () => {
  // Close both servers before the fixture closes their database clients.
  afterEach(async () => {
    await t?.close();
    stopTaskDrain();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip, words = "Check August as well.";
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    t = await refusingSandboxTask(fixture, { ownCompany: true, startServer: shareWork });
    t.provider.reopenRecordedFolder = true;
    await t.writeMonthOnNextTurn();
    await t.waitForInput();
  });

  const row = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0];

  function board() {
    const app = express(), storage = createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http")));
    app.use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", isInstanceAdmin: true, userId: t.owner, companyIds: [t.companyId] };
      next();
    });
    app.use("/api", issueRoutes(t.db, storage, { pluginWorkerManager: t.pluginWorkerManager }), agentRoutes(t.db), errorHandler);
    return request(app);
  }
  const write = () => board().post(`/api/issues/${t.issueId}/comments`).send({ body: words }).expect(201);

  /** The turn ends on this drained server, the first `refusals` writes of its result fail, and she writes at once. */
  async function messageAfterRefusedResult(refusals: number) {
    await t.say("Check March.");
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1);
    const first = (await t.runs())[0]!.id;
    await t.otherServer({ sharesWork: true });
    startTaskDrain();
    // The sequence advances although the refused transaction rolls back.
    await t.db.execute(sql`create sequence if not exists result_writes`);
    await t.db.execute(sql`alter sequence result_writes restart`);
    await t.db.execute(sql.raw(`create or replace function refuse_result() returns trigger language plpgsql as $$ begin
      if nextval('result_writes') <= ${refusals} then raise exception 'result write refused'; end if; return new; end $$`));
    await t.db.execute(sql.raw(`create or replace trigger refuse_result before update on native_run_finalizations for each row
      when (new.phase = 'committed' and new.run_id = '${first}') execute function refuse_result()`));
    await t.releaseAnswer();
    await t.heartbeat.drainActiveRunExecutions();
    await expect.poll(async () => [(await row(first))!.phase, (await t.runs())[0]!.status], { timeout: 30_000 }).toEqual(["retryable_failure", "succeeded"]);
    expect((await row(first))!.nextAttemptAt!.getTime()).toBeGreaterThan(Date.now() + 10_000);
    await write();
    return first;
  }
  const next = async () => (await t.runs())[1];

  boxIt("is heard once, in the same conversation, as soon as the result is written down", async () => {
    const first = await messageAfterRefusedResult(1);
    await expect.poll(async () => (await next())?.status, { timeout: 90_000, interval: 250 }).toBe("succeeded");
    expect(await t.heard(words)).toBe(1);
    const runs = await t.runs(), committed = await row(first), follower = await row(runs[1]!.id);
    expect(runs).toHaveLength(2);
    expect(runs[1]!.nativeSessionId).toBe(runs[0]!.nativeSessionId);
    expect(follower!.controllerBootId).not.toBe(currentControllerBootId());
    expect(committed!.phase).toBe("committed");
    expect(await t.turns()).toHaveLength(2);
  }, 240_000);

  boxIt("says that it waits, and a Stop ends the wait at once", async () => {
    await messageAfterRefusedResult(1_000);
    const lines = async () => (await t.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, (await next())!.id))).map(event => event.payload?.state);
    await expect.poll(async () => (await next())?.status === "running" && await lines(), { timeout: 25_000 }).toContain("saving_last_turn");
    const waits = (await next())!, look = (await row(waits.id))!.nextAttemptAt!.getTime();
    expect(look).toBeGreaterThan(Date.now() + 6_000);
    await board().post(`/api/heartbeat-runs/${waits.id}/cancel`).send({}).expect(200);
    await expect.poll(async () => (await next())!.status, { timeout: 5_000, interval: 100 }).toBe("cancelled");
    expect(Date.now()).toBeLessThan(look);
    expect(await t.heard(words)).toBe(0);
  }, 180_000);

  boxIt("does not wait when the result is written down and only the task's next decision is due later", async () => {
    await t.say("Check March.");
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1);
    const first = (await t.runs())[0]!.id;
    await t.otherServer({ sharesWork: true });
    startTaskDrain();
    await t.releaseAnswer();
    await t.heartbeat.drainActiveRunExecutions();
    await expect.poll(async () => (await row(first))!.phase, { timeout: 30_000 }).toBe("committed");
    const [later] = await t.db.update(nativeRunFinalizations).set({ phase: "retryable_failure", failureCode: "prior_status_preserved_no_live_path",
      nextAttemptAt: new Date(Date.now() + 600_000) }).where(eq(nativeRunFinalizations.runId, first)).returning();
    expect(later!.decisionId).toEqual(expect.any(String));
    await write();
    // As before: it does not sit in the queue for ten minutes, it is refused at once.
    await expect.poll(async () => (await next())?.status, { timeout: 45_000, interval: 250 }).toBe("failed");
    expect((await next())!.error).toContain("retained_sandbox_binding");
  }, 180_000);

  boxIt("does not wait for good when the result can never be written down", async () => {
    const first = await messageAfterRefusedResult(1_000);
    const due = async () => t.db.transaction(async tx => {
      await tx.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, first));
      await notifyNativeResultCommit(tx, { companyId: t.companyId, runId: first });
    });
    await expect.poll(async () => (await next())?.status, { timeout: 30_000 }).toBe("running");
    // The remaining tries come now, not at their own times: also those that were booked minutes ahead.
    for (const end = Date.now() + 60_000; Date.now() < end && (await row(first))!.phase !== "terminal_failure";) {
      if ((await row(first))!.phase === "retryable_failure") await due();
      await new Promise(resolve => setTimeout(resolve, 1_000));
    }
    expect((await row(first))!.phase).toBe("terminal_failure");
    await expect.poll(async () => (await next())!.status, { timeout: 90_000 }).not.toBe("running");
    expect(await t.heard(words)).toBe(0);
  }, 300_000);
});
