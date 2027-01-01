// Exercise a board message waiting on each side of a task lock, on a made-up company.
import { randomUUID } from "node:crypto";
import { execFile } from "node:child_process";
import { createRequire } from "node:module";
import { join } from "node:path";
import { promisify } from "node:util";
import express from "express";
import request from "supertest";
import { eq, sql } from "drizzle-orm";
import { expect, vi } from "vitest";
import { agents, companies, provisionProcessWorkClaims } from "@paperclipai/db";
import { emergencyButton, startServerWorkers } from "../../__tests__/helpers/emergency-stop-board.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { errorHandler } from "../../middleware/error-handler.js";
import { issueTreeControlRoutes } from "../../routes/issue-tree-control.js";
import { issueRoutes } from "../../routes/issues.js";
import { createAgentLifecycle } from "../agent-lifecycle.js";
import { getStorageService } from "../../storage/index.js";
import { getExecutionBlocker } from "../execution-blocker.js";
import { getCompanyStopStatus } from "../company-emergency-stop.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests } from "../controller-instance-lease.js";
import { registerCrossProcessWorkTopic, startCrossProcessWork } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { registerDbPluginWorkerManager } from "../plugin-worker-registry.js";
import { createRunStartHandover, registerRunStartHandover } from "../run-start-handover.js";
import { registerNativeCancellationDelivery } from "./native-cancellation-delivery.js";
import { registerNativeCommandTopics } from "./native-command-delivery.js";
import { registerPersonCommentWaitWork } from "./native-provider-turn-wait.js";

const deadline = { timeout: 90_000, interval: 250 };

describeEmbeddedPostgres("a waiting board message and a task lock", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  boxIt.each([
    ["idle", false, false],
    ["behind", false, false],
    ["joined", true, false],
    ["idle", true, false],
    ["joined", true, true],
    ["behind", true, false],
    ["behind", false, true],
    ["cancel", false, false],
  ] as const)("agent %s, emergency %s, explicit wake %s", async (state, emergency, wakeAgents) => {
    const t = await refusingSandboxTask(fixture, { ownCompany: true });
    const { db, companyId, agentId, issueId, pluginWorkerManager, owner, heartbeat } = t;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    registerDbPluginWorkerManager(db, pluginWorkerManager);
    t.provider.reopenRecordedFolder = true;
    // Start the controller and its delivery workers as in joinSplitServers.
    const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: error => console.error(error) });
    await provisionProcessWorkClaims(db);
    registerControllerInstanceDb(db);
    registerControllerInstanceLeaseWork(db, coordinator, { onLost: () => undefined });
    const topics = [registerNativeCommandTopics(db), registerCrossProcessWorkTopic(db, DELIVERY_QUEUES.queuedRunDispatch, { roles: ["controller"] })];
    const stopWork = await startCrossProcessWork(db, fixture.current.temporary.connectionString);
    const cancel = registerNativeCancellationDelivery(db, coordinator, { personStopRunCancellation: heartbeat });
    await cancel.ready;
    const handover = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true, onResume: () => undefined });
    registerRunStartHandover(handover);
    await handover.begin();
    const waits = registerPersonCommentWaitWork(db, coordinator);
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: owner, companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
      next();
    }).use("/api", issueRoutes(db, getStorageService(), { pluginWorkerManager }))
      .use("/api", issueTreeControlRoutes(db, { pluginWorkerManager }))
      .use(errorHandler);
    const board = request(app), path = "/api/issues/" + issueId;
    const write = (body: string) => board.post(path + "/comments").send({ body, clientRequestId: randomUUID() }).expect(201);
    const button = emergencyButton(db, companyId, owner);
    const lifecycle = async () => (await db.select().from(agents).where(eq(agents.id, agentId)))[0]!.lifecycleState;
    const message = "Check May.";
    const receipts = async () => [...await db.execute(sql`
      select status, reason, requested_by_actor_type as actor, run_id is not null as bound, error,
        payload#>>'{executionWait,trigger}' as trigger, payload#>>'{executionWait,savedAtPauseStop}' as saved,
        split_part(idempotency_key, ':', 1) like 'continuous-unanswered' as handback
      from agent_wakeup_requests where agent_id = ${agentId} order by requested_at`)];
    const report = async (stage: string, since = Date.now()) => {
      const view = (await board.get(path).expect(200)).body;
      console.info("LOCK-RESULT", JSON.stringify({ state, emergency, wakeAgents, stage, ms: Date.now() - since,
        status: view.status, interruption: view.interruption?.state, wakes: await receipts(),
        runs: (await t.runs()).map(r => [r.status, r.errorCode, !!r.resultJson?.treeHoldTurnStop, !!r.resultJson?.treeHoldResume]),
        turns: (await t.turns()).map(row => [row.thread.slice(-5), row.text?.includes("Check April."), row.text?.includes(message), row.text?.includes("Check June.")]) }));
    };
    let stopWorkers = async () => {};
    try {
      await t.say("Check March."); await t.drain();
      expect(await t.heard("Check March.")).toBe(1);
      stopWorkers = await startServerWorkers(t);
      if (state === "behind" || state === "joined") {
        await t.endlessTurns(true);
        await write("Check April.");
        await expect.poll(() => t.heard("Check April."), deadline).toBe(1);
      } else if (!emergency) {
        // A separate pause keeps an idle agent from starting before we lock its task.
        await createAgentLifecycle(db).pauseAgent(agentId);
        await expect.poll(lifecycle, deadline).toBe("paused");
      }
      const stop = async () => {
        await button("emergency-stop");
        await expect.poll(async () => (await getCompanyStopStatus(db, companyId)).verifiedStopped, { ...deadline, timeout: 150_000 }).toBe(true);
      };
      if (emergency && state === "idle") await stop();
      if (state === "behind") {
        // A different process accepts the comment. Pause before the steering worker takes it.
        await promisify(execFile)(process.execPath, ["--import", createRequire(import.meta.url).resolve("tsx"),
          join(import.meta.dirname, "../../__tests__/fixtures/board-comment-on-another-process.fork.ts"),
          companyId, issueId, owner, message], { timeout: 60_000, env: { ...process.env,
            DATABASE_URL: fixture.current.temporary.connectionString } });
      } else await write(message);
      if (state === "joined") {
        await expect.poll(async () => [...await db.execute(sql`select 1 from activity_log where company_id = ${companyId}
          and entity_id = ${issueId} and action = 'issue.queued_comment_steered'`)].length, deadline).toBe(1);
      } else {
        await expect.poll(async () => (await receipts()).some(w => w.status === "deferred_issue_execution" && !w.bound), deadline).toBe(true);
      }
      await report("message posted");
      if (emergency && state !== "idle") await stop();
      if (emergency && state !== "idle") {
        await expect.poll(async () => (await receipts()).some(w => w.status === "deferred_issue_execution" && !w.bound && w.saved === "true"), deadline).toBe(true);
      }
      await report("before lock");
      expect(await t.heard(message)).toBe(0);
      if (state === "cancel") {
        await board.post(path + "/tree-holds").send({ mode: "cancel" }).expect(201);
        expect((await board.get(path).expect(200)).body.status).toBe("cancelled");
        expect(await receipts()).toContainEqual(expect.objectContaining({
          status: "cancelled", error: "Cancelled because a subtree cancel operation was applied",
        }));
        await createAgentLifecycle(db).resumeAgent(agentId);
        await expect.poll(lifecycle, deadline).toBe("ready");
        await heartbeat.resumeDeferredExecutionReceipts({ companyId });
        await t.drain();
        expect(await t.heard(message)).toBe(0);
        await report("cancelled");
        return;
      }
      const held = await board.post(path + "/tree-holds").send({ mode: "pause", reason: null,
        releasePolicy: { strategy: "manual", note: "leaf_pause" }, expectedScope: "leaf" }).expect(201);
      const holdId = held.body.hold.id;
      await t.endlessTurns(false);
      if (emergency) await button("emergency-resume");
      else if (state === "idle") await createAgentLifecycle(db).resumeAgent(agentId);
      await expect.poll(lifecycle, deadline).toBe("ready");
      await expect.poll(async () => (await t.runs()).some(r => ["running", "queued"].includes(r.status)), deadline).toBe(false);
      const count = (await t.runs()).length;
      // For the long-lock comparison observe the entire window, failing immediately on a start.
      // In particular keep the lock across the recovery pass, not just agent readiness.
      const windowMs = state === "joined" && !wakeAgents ? 90_000 : 0;
      const until = Date.now() + Math.max(windowMs, Number(process.env.LOCK_OBSERVE_MS ?? 0));
      while (Date.now() < until) {
        const runs = await t.runs();
        if (runs.length !== count) await report("unexpected start under lock");
        expect(runs).toHaveLength(count);
        expect(await t.heard(message)).toBe(0);
        await new Promise(resolve => setTimeout(resolve, 500));
      }
      // Run a real receipt pass before unlock. A ready agent still cannot start this task.
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      await report("ready while locked");
      expect(await t.runs()).toHaveLength(count);
      expect.soft(await receipts()).toContainEqual(expect.objectContaining({ status: "deferred_issue_execution", bound: false, actor: "user" }));
      await board.post(path + "/comments").send({ body: "Refuse while locked.", clientRequestId: randomUUID() }).expect(409);
      expect(await t.heard(message)).toBe(0);
      const release = (wake: boolean) => board.post(path + "/tree-holds/" + holdId + "/release")
        .send({ reason: null, metadata: { wakeAgents: wake } });
      // The documented explicit-wake guard must still reject unreconciled work.
      // Releasing the hold alone does not authorize a replay of the interrupted run.
      const blocked = wakeAgents && await getExecutionBlocker(db, companyId, issueId);
      if (blocked) {
        const refused = await release(true).expect(409);
        expect(refused.body.error).toMatch(/Cannot wake/);
        expect((await board.get(path + "/tree-control/state").expect(200)).body.activePauseHold?.holdId).toBe(holdId);
        expect(await t.runs()).toHaveLength(count);
        await report("explicit wake refused; still locked");
      }
      const since = Date.now();
      const unlocked = await release(wakeAgents && !blocked).expect(200);
      expect(unlocked.body.wakeFailures ?? []).toHaveLength(0);
      await report("released", since);
      try {
        await expect.poll(() => t.heard(message), { timeout: 120_000, interval: 250 }).toBe(1);
      } catch (error) {
        await report("missed", since);
        await write("Check June.");
        await expect.poll(() => t.heard("Check June."), deadline).toBe(1);
        await report("after follow-up", since);
        throw error;
      }
      await report("heard", since);
      await expect.poll(async () => (await t.runs()).at(-1)?.status, deadline).toBe("succeeded");
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      await t.drain();
      await report("drained", since);
      expect(await t.runs()).toHaveLength(count + 1);
      expect(await t.heard(message)).toBe(1);
      expect(await t.heard("Refuse while locked.")).toBe(0);
    } catch (error) {
      console.info("CASE FAILED", state, emergency, String(error).slice(0, 350));
      throw error;
    } finally {
      if ((await t.runs()).some(r => r.status === "running")) await board.post(path + "/tree-holds").send({ mode: "pause" });
      await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
      waits.stop(); await stopWorkers();
      await db.update(companies).set({ status: "active", pauseReason: null, pausedAt: null, stopReason: null, stoppedAt: null }).where(eq(companies.id, companyId));
      registerRunStartHandover(null);
      await cancel.stop(); await stopWork();
      for (const forget of topics) forget();
      await coordinator.stop(); resetControllerInstanceLeaseForTests();
      await t.close(); vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    }
  }, 450_000);
});
