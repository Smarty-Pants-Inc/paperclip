// Fork: a start in an agent's chat falls while it is set up, and the person's message is saved. The server begins again by itself and the message is
// heard once; without a saved message nothing starts. Real queue, sweep, lifecycle worker, PostgreSQL, executor and Runner; sandbox, model and time are stand-ins.
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, agentWakeupRequests, approvals, issueApprovals, issues, issueThreadInteractions } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createLifecycleDriver } from "../agent-lifecycle-driver.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../agent-lifecycle.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { assignedWorkSweep } from "../recovery/assigned-work-sweep.js";

const A = "Check April too.", B = "Count the crates.";

describeEmbeddedPostgres("a chat whose start fell in its setup", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture, { codex: expect.getState().currentTestName!.includes("Codex") });
    await t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
  });
  afterEach(() => t?.close());

  const chat = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const open = async () => (await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status)).map(hold => hold.cause);
  const waiting = async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)))
    .filter(wake => wake.status === "deferred_issue_execution");
  /** The page's own requests, as the chat's person. */
  function page() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId] };
      next();
    });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "test-http"))), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use("/api", agentRoutes(t.db));
    app.use(errorHandler);
    return request(app);
  }
  const stop = (runId: string) => page().post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
  /** The server's own look at this chat, so many seconds after its last run has ended. Null: it doesn't look at it at all. */
  async function look(seconds: number) {
    const at = new Date((await t.runs()).at(-1)!.finishedAt!.getTime() + seconds * 1_000);
    const sweep = assignedWorkSweep(t.db, { enqueueWakeup: t.heartbeat.wakeup, now: () => at });
    if (!(await sweep.listSuspects({ companyId: t.companyId, issueId: t.issueId }, null, 10)).length) return null;
    const check = await sweep.checkIssue({ companyId: t.companyId, issueId: t.issueId });
    // A second start of its own is booked with the hold of the one before, and another worker sends it.
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.drain();
    return { outcome: check!.outcome, inSeconds: check!.retryAt && Math.round((check!.retryAt.getTime() - at.getTime()) / 1_000) };
  }
  /** No sandbox is to be had for her start. */
  async function falls(body: string, begin = async () => { await t.say(body); }, leaves: "blocked" | "in_progress" = "blocked") {
    const before = (await t.runs()).length;
    t.provider.refuseAcquire = true;
    await begin();
    await expect.poll(async () => (await t.drain()).slice(before).map(run => run.status), { timeout: 60_000 }).toEqual(["failed"]);
    t.provider.refuseAcquire = false;
    await expect.poll(async () => { await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId }); return (await chat()).status; }, { timeout: 30_000 }).toBe(leaves);
    expect(await open()).toEqual(leaves === "blocked" ? ["stranded_assigned_issue"] : []);
  }

  boxIt("begins again by itself after 90 seconds, also when that start falls too, and the message is heard once", async () => {
    await falls(A);
    expect(await look(80)).toEqual({ outcome: "settling", inSeconds: 10 });
    await falls(A, async () => { expect((await look(91))?.outcome).toBe("repaired"); });
    expect(await waiting()).toMatchObject([{ payload: { preDispatchInputOnly: true } }]);
    // Between two starts of its own the server leaves two minutes, then four.
    expect((await look(91))?.outcome).toBe("deferred_rate_limit");
    expect((await look(150))?.outcome).toBe("repaired");
    expect((await t.runs()).map(run => run.status)).toEqual(["failed", "failed", "succeeded"]);
    expect([await t.heard(A), await waiting(), await open(), (await chat()).status]).toEqual([1, [], [], "in_review"]);
    await t.say(B);
    await t.drain();
    expect([(await t.turns()).length, await t.heard(B)]).toEqual([2, 1]);
  }, 240_000);

  boxIt("begins again also when the message had waited behind a turn at work", async () => {
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { chatDelivery: "queue" } } }).where(eq(agents.id, t.agentId));
    await t.hold("answer");
    await t.say("Check March.");
    await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return (await t.turns()).length; }, { timeout: 60_000 }).toBe(1);
    await t.say(A);
    expect(await waiting()).toHaveLength(1);
    // The write with which the next run takes the chat falls once.
    await t.db.execute(sql.raw(`create sequence setups; create function falls() returns trigger language plpgsql as $$ begin
      if nextval('setups') = 1 then raise exception 'the setup falls here' using errcode = 'P0001'; end if; return new; end $$;
      create trigger falls before update on issues for each row when (new.checkout_run_id is not null and new.checkout_run_id is distinct from old.checkout_run_id) execute function falls()`));
    await t.release("answer");
    await expect.poll(async () => (await t.drain()).map(run => run.status), { timeout: 60_000 }).toEqual(["succeeded", "failed"]);
    await t.db.execute(sql.raw("drop trigger falls on issues; drop function falls; drop sequence setups"));
    for (let pass = 0; pass < 3; pass++) await t.heartbeat.reconcileStrandedAssignedIssues({ companyId: t.companyId });
    expect([(await chat()).status, await open()]).toEqual(["blocked", ["stranded_assigned_issue"]]);
    expect((await look(91))?.outcome).toBe("repaired");
    expect([await t.heard(A), (await t.turns()).length, await open(), await waiting()]).toEqual([1, 2, [], []]);
  }, 240_000);

  // None of them holds back a message that the person writes, so none holds back the second start for it.
  boxIt.each(["a question", "a confirmation", "an approval", "a planned check"] as const)("begins again also while %s is open in the chat", async what => {
    const { companyId, issueId, agentId } = t;
    if (what === "a question") await t.db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions", status: "pending", createdByAgentId: agentId,
      payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single", required: true, options: [{ id: "march", label: "March" }] }] } });
    if (what === "a confirmation") await t.db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "request_confirmation", status: "pending", createdByAgentId: agentId,
      payload: { version: 1, prompt: "Close the March ledger?" } });
    if (what === "an approval") {
      const [approval] = await t.db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending", requestedByAgentId: agentId, payload: { title: "Close March" } }).returning();
      await t.db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval!.id, linkedByAgentId: agentId });
    }
    if (what === "a planned check") await t.db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 86_400_000) }).where(eq(issues.id, issueId));
    await falls(A, undefined, what === "a planned check" ? "in_progress" : "blocked");
    expect((await look(91))?.outcome).toBe("repaired");
    expect([await t.heard(A), (await t.turns()).length, await open(), await waiting()]).toEqual([1, 1, [], []]);
  }, 240_000);

  boxIt("closes its card when the person's next message is answered together with the saved one", async () => {
    await falls(A);
    await t.say(B);
    await expect.poll(async () => (await t.drain()).map(run => run.status), { timeout: 60_000 }).toEqual(["failed", "succeeded"]);
    expect([(await t.turns()).length, await t.heard(A), await t.heard(B), await open()]).toEqual([1, 1, 1, []]);
  }, 240_000);

  boxIt("keeps the message while the agent is paused, and begins again after the Resume", async () => {
    await falls(A);
    const lifecycle = createAgentLifecycle(t.db), work = configureAgentLifecycle(t.db, createLifecycleDriver(t.db, {} as never));
    const state = async () => { await work.process(t.agentId); return (await t.db.select().from(agents).where(eq(agents.id, t.agentId)))[0]!.lifecycleState; };
    try {
      await lifecycle.pauseAgent(t.agentId);
      await expect.poll(state, { timeout: 30_000 }).toBe("paused");
      expect(await waiting()).toMatchObject([{ payload: { preDispatchInputOnly: true } }]);
      expect(await look(91)).toBeNull();
      await lifecycle.resumeAgent(t.agentId);
      await expect.poll(state, { timeout: 30_000 }).toBe("ready");
    } finally { await work.stop(); }
    expect((await look(91))?.outcome).toBe("repaired");
    expect([await t.heard(A), (await t.turns()).length, await open()]).toEqual([1, 1, []]);
  }, 240_000);

  boxIt("gives the message back when the person stops the server's own start, and starts nothing more", async () => {
    await falls(A);
    let press: Promise<unknown> | undefined;
    t.provider.before = async method => {
      if (method !== "environmentAcquireLease" || press) return;
      press = Promise.resolve(stop((await t.runs()).at(-1)!.id));
      await press;
    };
    expect((await look(91))?.outcome).toBe("repaired");
    expect([(await t.drain()).at(-1)!.resultJson?.personStop, await waiting()]).toMatchObject([{ returned: [(await t.runs())[0]!.contextSnapshot!.wakeCommentId] }, []]);
    for (const seconds of [91, 400]) expect([null, "ok"]).toContain((await look(seconds))?.outcome ?? null);
    expect((await t.runs()).map(run => run.status)).toEqual(["failed", "cancelled"]);
    // Her next message goes alone: the other one is hers to send again.
    const next = await t.say(B);
    expect((await t.drain()).at(-1)).toMatchObject({ status: "succeeded", contextSnapshot: { wakeCommentIds: [next.id] } });
  }, 240_000);

  boxIt.each(["the person took the message back with a Stop", "the person deleted the message", "a person blocked the chat", "the server saves no message, Codex"] as const)("starts nothing by itself when %s", async why => {
    await falls(A);
    const [fallen] = await t.runs();
    if (why.endsWith("Stop")) await stop(fallen!.id);
    if (why.includes("deleted")) await page().delete(`/api/issues/${t.issueId}/comments/${fallen!.contextSnapshot!.wakeCommentId}`).expect(200);
    if (why.includes("blocked")) await page().patch(`/api/issues/${t.issueId}`).send({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the report." } }).expect(200);
    for (const seconds of [91, 400]) expect([null, "ok"]).toContain((await look(seconds))?.outcome ?? null);
    expect((await t.runs()).length).toBe(1);
  }, 240_000);
});
