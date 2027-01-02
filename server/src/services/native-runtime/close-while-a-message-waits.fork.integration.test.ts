// Fork: a person writes on a task, and her message waits there. Then a run closes the task, another one or the task's own. That would end what is to bring
// her message, and nobody would hear her. It is refused, nothing on the task is stopped, and she is heard next, in the task's own conversation.
// Routes, queue, PostgreSQL, executor and Runner are the product's own; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, onTestFinished } from "vitest";
import { agents, agentWakeupRequests, companyMemberships, heartbeatRunEvents, heartbeatRuns, issues, issueThreadInteractions, principalPermissionGrants } from "@paperclipai/db";
import { stoppedTurnTiming } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { headlessQueuesEventsRoutes } from "../../routes/headless-queues-events.js";
import { issueRoutes } from "../../routes/issues.js";

const HERS = "Please add April as well.";

describeEmbeddedPostgres("a run that closes another task on which a person's message waits", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(() => t?.close());

  async function task(options: { codex?: boolean } = {}) {
    t = await refusingSandboxTask(fixture, options);
    t.provider.reopenRecordedFolder = true;
  }
  const app = (actor: object) => {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => { req.actor = { companyId: t.companyId, ...actor } as never; next(); });
    server.use("/api", headlessQueuesEventsRoutes(t.db, { heartbeat: t.heartbeat, deploymentMode: "authenticated" }), issueRoutes(t.db, {} as never, { pluginWorkerManager: t.pluginWorkerManager }));
    server.use(errorHandler);
    return server;
  };
  const asRun = (runId: string, agentId = t.agentId) => app({ type: "agent", source: "agent_jwt", agentId, runId, responsibleUserId: t.owner });
  const asHer = () => app({ type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false,
    memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] });
  const sheWrites = async () => expect((await request(asHer()).post(`/api/issues/${t.issueId}/comments`).send({ body: HERS })).status).toBe(201);
  const now = async (runId: string) => (await t.runs()).find(run => run.id === runId)!;
  /** A run of another agent that may manage running tasks and hand tasks over. */
  async function lead() {
    const id = randomUUID(), runId = randomUUID();
    const [worker] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    await t.db.insert(agents).values({ ...worker!, id, name: "Lead" });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "agent", principalId: id, status: "active", membershipRole: "member" });
    await t.db.insert(principalPermissionGrants).values((["tasks:manage_active_checkouts", "tasks:assign"] as const).map(permissionKey => ({ companyId: t.companyId, principalType: "agent" as const, principalId: id, permissionKey })));
    await t.db.insert(heartbeatRuns).values({ id: runId, companyId: t.companyId, agentId: id, status: "running", invocationSource: "on_demand", startedAt: new Date(), responsibleUserId: t.owner, contextSnapshot: {} });
    return { id, server: asRun(runId, id) };
  }
  /** The task's own run is at work, and its answer waits. A message that comes now waits for the next turn: this one doesn't take it in. */
  async function ownRunAtWork() {
    await t.refuseSteer();
    await t.waitForInput();
    await t.say("Check March.");
    await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return (await t.turns()).length; }, { timeout: 90_000, interval: 200 }).toBe(1);
    const own = (await t.runs())[0]!;
    await expect.poll(async () => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, own.id)))
      .some(({ type }) => type === "turn.accepted"), { timeout: 20_000 }).toBe(true);
    return own;
  }
  const herMessageWaits = () => expect.poll(async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)))
    .filter(wake => wake.status === "deferred_issue_execution").length, { timeout: 20_000 }).toBe(1);
  /** The task's own run goes on to its end, and then she is heard. */
  async function goesOnAndSheIsHeard(own: string) {
    await expect.poll(async () => { await t.drain(); return (await now(own)).status; }, { timeout: 60_000 }).not.toBe("running");
    expect(await now(own), "the task's own run").toMatchObject({ status: "succeeded", errorCode: null });
    await expect.poll(async () => { await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId }); await t.drain(); return t.heard(HERS); }, { timeout: 60_000 }).toBe(1);
  }
  const isRefused = (answer: { status: number; body: { details?: { code?: string } } }, code: unknown = "person_message_waits") =>
    expect({ status: answer.status, code: answer.body.details?.code }, JSON.stringify(answer.body).slice(0, 300)).toEqual({ status: 409, code });

  // The agent has one place, and a run on one of its tasks is in it. She writes on another task of the agent, and her message waits for the place.
  boxIt.each([["done", "nothing"], ["done", "a priority"], ["cancelled", "a priority"]] as const)(
    "is refused '%s', and she is heard next (it had saved %s there before)", async (status, before) => {
    await task();
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 1 } } }).where(eq(agents.id, t.agentId));
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await t.db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, t.issueId));

    const other = randomUUID();
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Another task", status: "in_progress", priority: "medium",
      assigneeAgentId: t.agentId, responsibleUserId: t.owner, createdByUserId: t.owner });
    await t.waitForInput();
    t.workOn(other);
    await t.say("And this one, please.");
    await expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return (await t.turns()).length; }, { timeout: 90_000, interval: 200 }).toBe(2);
    const run = asRun((await t.runs()).at(-1)!.id);
    if (before === "a priority") expect((await request(run).patch(`/api/issues/${t.issueId}`).send({ priority: "high" })).status).toBe(200);

    await sheWrites();
    await expect.poll(async () => (await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.agentId)))
      .filter(wake => wake.payload?.issueId === t.issueId && ["queued", "deferred_issue_execution"].includes(wake.status)).length, { timeout: 20_000 }).toBe(1);
    const closed = await request(run).patch(`/api/issues/${t.issueId}`).send({ status });

    t.workOn(t.issueId);
    await t.releaseAnswer();
    await expect.poll(async () => {
      await t.drain();
      await t.heartbeat.sweepStaleIssueLocks({ companyId: t.companyId });
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      return (await t.runs()).some(({ status: now }) => ["queued", "running"].includes(now)) ? -1 : t.heard(HERS);
    }, { timeout: 90_000, message: "she is heard once" }).toBe(1);
    // Where the change of the priority has made this run the task's holder, another rule refuses it: a native run closes no task that it holds.
    isRefused(closed, expect.stringMatching(before === "a priority" ? /^(person_message_waits|native_run_status_reported_by_finish)$/ : /^person_message_waits$/));
    const hers = (await t.runs()).at(-1)!;
    expect(hers).toMatchObject({ issueId: t.issueId, status: "succeeded", nativeSessionId: first!.nativeSessionId });
  }, 240_000);

  // A request that hands the task over stops the task's own run before the change is saved. When the change is refused, that run must go on.
  boxIt.each([["another agent", "hands the task over", "a message waits", 409, {}],
    ["another agent", "hands the task over and cancels it", "a message waits", 409, { status: "cancelled" }],
    ["another agent", "hands the task over and cancels it", "nobody waits", 200, { status: "cancelled" }],
    ["the person herself", "hands the task over and cancels it", "a message waits", 200, { status: "cancelled" }]] as const)(
    "%s %s in one request while its own run is at work and %s: %i", async (who, _what, waits, answer, body) => {
      await task();
      const { id: colleague, server } = await lead(), own = await ownRunAtWork();
      if (waits === "a message waits") { await sheWrites(); await herMessageWaits(); }
      const closed = await request(who === "another agent" ? server : asHer()).patch(`/api/issues/${t.issueId}`).send({ assigneeAgentId: colleague, ...body });
      await t.releaseAnswer();
      expect(closed.status, JSON.stringify(closed.body)).toBe(answer);
      if (answer === 409) return goesOnAndSheIsHeard(own.id);
      expect(closed.body).toMatchObject({ status: "cancelled", assigneeAgentId: colleague });
      await expect.poll(async () => (await now(own.id)).status, { timeout: 60_000 }).toBe("cancelled");
    }, 240_000);

  // So does a close without a hand-over, when the task's own run works towards a session goal: the goal is paused and the run stopped first.
  boxIt.each([["done", "a message waits"], ["cancelled", "a message waits"], ["done", "nobody waits"]] as const)(
    "a lead sets the task to '%s' while its own run works towards a session goal and %s", async (status, waits) => {
      await task({ codex: true });
      const { server } = await lead(), own = await ownRunAtWork();
      const goal = async () => (await request(asHer()).get(`/api/issues/${t.issueId}/runner-goal`)).body;
      const control = async (action: object) => {
        const answer = await request(asHer()).post(`/api/issues/${t.issueId}/runner-goal/actions`).send({ requestId: randomUUID(), agentId: t.agentId, expectedRevision: (await goal()).revision, ...action });
        expect(answer.status, JSON.stringify(answer.body)).toBe(202);
      };
      await control({ action: "create", objective: "Bring the list up to date" });
      await expect.poll(goal, { timeout: 20_000 }).toMatchObject({ goal: { status: "active" }, pendingAction: null });
      if (waits === "a message waits") { await sheWrites(); await herMessageWaits(); }
      // The stand-in for the model never says that its stopped turn has ended. The server waits two minutes for that.
      const limit = stoppedTurnTiming.limitMs;
      onTestFinished(() => { stoppedTurnTiming.limitMs = limit; });
      if (waits === "nobody waits") stoppedTurnTiming.limitMs = 3_000;
      const closed = await request(server).patch(`/api/issues/${t.issueId}`).send({ status });
      if (waits === "nobody waits") {
        expect(closed.status, JSON.stringify(closed.body)).toBe(200);
        expect(await now(own.id)).toMatchObject({ status: "cancelled", errorCode: "issue_terminalized" });
        expect(await goal()).toMatchObject({ goal: { status: "paused" } });
        return t.releaseAnswer();
      }
      expect((await now(own.id)).status, "the task's own run goes on").toBe("running");
      expect(await goal(), "its goal stands").toMatchObject({ goal: { status: "active" }, pendingAction: null });
      isRefused(closed);
      // The stand-in for the model can't go on with a goal by itself after its turn. So the person ends the goal here.
      await control({ action: "clear" });
      await expect.poll(goal, { timeout: 20_000 }).toMatchObject({ goal: null, pendingAction: null });
      await t.releaseAnswer();
      await goesOnAndSheIsHeard(own.id);
    }, 240_000);

  // The task's own run can't take her words in any more, and cancels the task. Nothing starts on a cancelled task. It is told so, and it can't get stuck: it ends
  // its turn as usual, here with a report that the task is done, and the server opens the task again for her.
  boxIt.each([["a message", "cancel"], ["an answer to a card", "cancel"], ["a message", "status"]] as const)("the task's own run cancels it while %s waits (by %s): it is refused, ends, and she is heard next", async (what, way) => {
    await task();
    const [card] = what === "a message" ? [] : await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, createdByAgentId: t.agentId, kind: "ask_user_questions", status: "pending",
      title: "Which month?", continuationPolicy: "wake_assignee", addresseeUserId: t.owner, payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", options: [{ id: "march", label: "March" }, { id: "april", label: HERS }],
        selectionMode: "single", required: true }] } }).returning();
    const own = await ownRunAtWork();
    if (card) expect((await request(asHer()).post(`/api/issues/${t.issueId}/interactions/${card.id}/respond`).send({ answers: [{ questionId: "month", optionIds: ["april"] }] })).status).toBe(200);
    else await sheWrites();
    await herMessageWaits();
    const server = request(asRun(own.id));
    if (way === "cancel") isRefused(await server.post(`/api/issues/${t.issueId}/cancel`).send({ reason: "Not needed any more.", force: true }));
    else isRefused(await server.patch(`/api/issues/${t.issueId}`).send({ status: "cancelled" }), "native_run_status_reported_by_finish");
    expect((await now(own.id)).status).toBe("running");
    await t.releaseAnswer();
    await goesOnAndSheIsHeard(own.id);
  }, 240_000);

  // The run that brings her message is at work already, but it has no sandbox yet, so her message has reached nobody.
  boxIt("a lead cancels the task while the run with her message still gets its sandbox", async () => {
    await task();
    const { server } = await lead();
    let asks!: () => void, goesOn!: () => void;
    const asked = new Promise<void>(resolve => { asks = resolve; }), go = new Promise<void>(resolve => { goesOn = resolve; });
    t.provider.before = async method => { if (method === "environmentAcquireLease") { asks(); await go; } };
    await sheWrites();
    void t.heartbeat.resumeQueuedRuns();
    await asked;
    const [hers] = await t.runs();
    expect(hers!.status).toBe("running");
    const closed = await request(server).patch(`/api/issues/${t.issueId}`).send({ status: "cancelled" });
    goesOn();
    isRefused(closed);
    await expect.poll(async () => { await t.drain(); return (await now(hers!.id)).status; }, { timeout: 90_000 }).toBe("succeeded");
    expect(await t.heard(HERS)).toBe(1);
  }, 240_000);
});
