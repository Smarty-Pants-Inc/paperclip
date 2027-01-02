// Fork: a person presses Steer, and the model says that it has taken the message only after the press has given up. Real queue,
// worker, PostgreSQL and Runner; only the provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, authUsers, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, runIdentityContexts } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { joinSplitServers } from "../../__tests__/helpers/split-server.fork.js";
import { createBoardQueuedCommentSteering } from "../../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { settleLateSteers } from "../../modules/wake-queue/adapters/late-steering-receipt.fork.js";
import { readBoardQueuedComments } from "../../modules/wake-queue/index.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { instanceSettingsService } from "../instance-settings.js";

type Wakeup = Awaited<ReturnType<typeof refusingSandboxTask>>["heartbeat"]["wakeup"];
const WORDS = "And April, please.";

describeEmbeddedPostgres("a message that a press of Steer has sent", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>), leave: undefined | (() => Promise<void>), ben: string;
  // Hooks run in list order: close the warm Runner before the database fixture closes its clients.
  afterEach(async () => {
    await t?.release("answer"); await t?.release("steer"); await leave?.(); leave = undefined; vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    await stopSignals?.(); await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  beforeEach(async () => {
    if (!boxSupported) return;
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
    ben = randomUUID();
    await t.db.insert(authUsers).values({ id: ben, name: "Ben", email: `${ben}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: ben, principalType: "user", status: "active", membershipRole: "owner" });
    await untilPressed(true);
  });

  const nameOf = (id: string | null) => id === t.owner ? "Anna" : id === ben ? "Ben" : id ? "other" : "nobody";
  const steered = async () => (await t.db.select({ person: runIdentityContexts.responsibleUserId, status: runIdentityContexts.status }).from(runIdentityContexts)
    .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, runIdentityContexts.runId)).where(and(eq(heartbeatRuns.agentId, t.agentId),
      eq(runIdentityContexts.cause, "steering")))).map(row => [nameOf(row.person), row.status]);
  const seen = async () => (await t.runs()).map(run => ({ run: run.id.slice(0, 8), status: run.status, error: run.error, person: nameOf(run.responsibleUserId),
    session: run.nativeSessionId?.slice(0, 8), reason: run.contextSnapshot?.wakeReason }));
  const show = async (label: string) => process.stdout.write(`KC ${label} ${JSON.stringify({ at: new Date().toISOString().slice(11, 23), runs: await seen(),
    steered: await steered(), model: (await t.model()).map(e => `${e.event} ${e.thread.slice(0, 9)}${e.event === "answer" ? ` ${e.text!.slice(0, 300)}` : ""}`) })}\n`);

  /** The person writes on the task while the turn runs. */
  async function writes(person: string, body: string, wakeup: (...wake: Parameters<Wakeup>) => Promise<unknown> = t.heartbeat.wakeup, sourceChannel?: "github") {
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body,
      metadata: sourceChannel ? { version: 1, sourceChannel, sections: [] } : null }).returning();
    void Promise.resolve(wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } })).catch(() => undefined);
    return comment!;
  }
  /** Anna's turn runs on, on this server or on the other one. */
  async function annasTurn(wakeup?: (...wake: Parameters<Wakeup>) => Promise<unknown>) {
    await t.hold("answer");
    void t.say("Check March.", {}, wakeup).then(() => wakeup ? undefined : t.drain()).catch(() => undefined);
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1).catch(async error => { await show("no turn"); throw error; });
    const [run] = await t.runs();
    await expect.poll(async () => (await t.db.select({ type: heartbeatRunEvents.eventType }).from(heartbeatRunEvents)
      .where(eq(heartbeatRunEvents.runId, run!.id))).map(event => event.type), { timeout: 15_000 }).toContain("turn.started");
    return run!;
  }

  /** The turn ends. Everything the server still has to do is done. */
  async function finish() {
    await t.release("answer");
    for (const end = Date.now() + 60_000; Date.now() < end;) {
      const runs = await t.drain();
      if (runs.every(run => !["queued", "running", "scheduled_retry"].includes(run.status))) break;
      await new Promise(resolve => setTimeout(resolve, 200));
    }
    await show("end");
    return t.runs();
  }
  const delivered = async () => ({ steered: (await t.steers()).filter(e => e.text!.includes(WORDS)).length, opened: await t.heard(WORDS) });

  /** Messages wait in the queue until their person presses Steer. */
  const untilPressed = (on: boolean) => instanceSettingsService(t.db).updateExperimental({ enableQueuedMessageSteerCountdown: on });
  /** The task as the person's page has it now, with the first waiting message, and what a press of Steer on it says. */
  async function pageOf(person: string, run: { id: string }) {
    const actor = { actorType: "user" as const, actorId: person, agentId: null, runId: null, agentApiKeyId: null };
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    const read = async () => readBoardQueuedComments({ executor: t.db, issue: issue!, activeRun: (await t.runs())[0]!, actor });
    await expect.poll(async () => (await read()).queueId, { timeout: 20_000 }).toBeTruthy();
    const { queueId, revision, entries } = await read();
    const pressed = [{ issue: issue!, actor, queueId: queueId!, revision, targetRunId: run.id, commentId: entries[0]!.comment.id }, { userId: person, source: "session" } as never] as const;
    return { pressed, press: () => createBoardQueuedCommentSteering(t.db)(...pressed)
      .then(() => "steered", error => String(error.code ?? error.details?.code ?? error.message)) };
  }

  const bensPage = (run: { id: string }) => pageOf(ben, run);
  /** Ben presses Steer. The model has his words and says nothing about them until the press has given up. */
  async function pressGivesUp(wakeup?: (...wake: Parameters<Wakeup>) => Promise<unknown>, person = ben, sourceChannel?: "github") {
    const run = await annasTurn(wakeup);
    await t.hold("steer");
    await writes(person, WORDS, undefined, sourceChannel);
    expect(await (await pageOf(person, run)).press()).toBe(crossProcessWorkEnabled() ? "native_steer_pending" : "steering_timeout");
    expect([(await t.steers()).length, await steered()]).toEqual([1, [[nameOf(person), "pending"]]]);
    return run;
  }
  const waiting = async () => (await t.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${t.issueId}`))).length;
  const heardOnce = async (run: { id: string }) => {
    expect((await finish()).map(row => [row.id, row.status, nameOf(row.responsibleUserId)])).toEqual([[run.id, "succeeded", "Ben"]]);
    expect(await delivered()).toEqual({ steered: 1, opened: 0 });
  };

  boxIt("records who pressed Steer even when someone else wrote the message and the receipt is late", async () => {
    if (crossProcessWorkEnabled()) await on("servers that share the work");
    const run = await annasTurn();
    await t.hold("steer");
    const comment = await writes(ben, WORDS);
    expect(await (await pageOf(t.owner, run)).press()).toBe(crossProcessWorkEnabled() ? "native_steer_pending" : "steering_timeout");
    await t.release("steer");
    await expect.poll(waiting, { timeout: 20_000 }).toBe(0);
    await heardOnce(run);
    const activity = await t.db.select({ actor: activityLog.actorId, details: activityLog.details }).from(activityLog)
      .where(and(eq(activityLog.companyId, t.companyId), eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.queued_comment_steered")));
    expect(activity).toMatchObject([{ actor: t.owner, details: { commentId: comment.id, targetRunId: run.id, duplicate: false } }]);
  }, 200_000);

  boxIt("waits no longer once the model has taken it, also when the press of Steer has given up", async () => {
    const run = await pressGivesUp();
    await t.release("steer");
    await expect.poll(waiting, { timeout: 15_000 }).toBe(0);
    expect(await steered()).toEqual([["Ben", "accepted"]]);
    // The task's history is written just after the message has left the queue.
    await expect.poll(() => t.db.select({ actor: activityLog.actorId, details: activityLog.details }).from(activityLog).where(and(eq(activityLog.companyId, t.companyId),
      eq(activityLog.entityId, t.issueId), eq(activityLog.action, "issue.queued_comment_steered"))), { timeout: 15_000 }).toMatchObject([{ actor: ben, details: { targetRunId: run.id, duplicate: false } }]);
    await heardOnce(run);
  }, 200_000);

  boxIt("is heard once when the turn ends together with the model's late answer", async () => {
    const run = await pressGivesUp();
    await t.release("answer");
    await t.release("steer");
    await heardOnce(run);
  }, 200_000);

  boxIt("goes on waiting, and is heard once, when the late answer is a refusal", async () => {
    const run = await pressGivesUp();
    await t.refuseSteer();
    await t.release("steer");
    await expect.poll(async () => (await t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, run.id),
      sql`${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'kind' = 'steering_acknowledgement'`))).length, { timeout: 3_000 }).toBe(0);
    expect(await waiting()).toBe(1);
    expect((await finish()).map(row => row.status)).toEqual(["succeeded", "succeeded"]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 200_000);

  /** The board's own Stop. */
  function stops(run: { id: string }) {
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    app.use("/api", agentRoutes(t.db), errorHandler);
    return request(app).post(`/api/heartbeat-runs/${run.id}/cancel`).send({}).then(response => response.status);
  }
  const receipts = async (run: { id: string }) => (await t.db.select({ at: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, run.id),
    sql`${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'kind' = 'steering_acknowledgement'`))).map(event => event.at);

  const SERVERS = ["one server", "servers that share the work"] as const;
  async function on(servers: (typeof SERVERS)[number]) {
    if (servers === "one server") return;
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString);
  }
  // Ben's message, or one that came in under Anna's own account from a conversation outside Paperclip: that one doesn't go back to her input box.
  boxIt.each(SERVERS.flatMap(servers => [["has read it", "Ben", servers], ["hands it back", "Ben", servers], ["has read it", "Anna from outside", servers], ["hands it back", "Anna from outside", servers]] as const))(
    "is answered in a run of its own when Anna stops the turn, and the late receipt comes after that: the model %s, written by %s, %s", async (how, writer, servers) => {
    await on(servers);
    if (how === "hands it back") await t.returnSteers();
    const outside = writer !== "Ben", run = await (outside ? pressGivesUp(undefined, t.owner, "github") : pressGivesUp()), stopped = stops(run);
    await expect.poll(async () => Boolean((await t.runs())[0]!.resultJson?.personStop), { timeout: 15_000 }).toBe(true);
    await t.release("steer");
    await expect.poll(async () => (await receipts(run)).length, { timeout: 25_000 }).toBe(1);
    await t.release("answer");
    expect(await stopped).toBe(200);
    // What the end of the stopped turn leaves to do comes a moment after it.
    await expect.poll(async () => (await finish()).slice(1).map(row => [row.status, nameOf(row.responsibleUserId)]), { timeout: 40_000, interval: 500 }).toEqual([["succeeded", outside ? "Anna" : "Ben"]]);
    expect(await delivered()).toEqual({ steered: 1, opened: 1 });
  }, 200_000);

  /** The task is a chat: Anna's opening and Ben's words get one answer. */
  const isChat = () => t.db.update(issues).set({ conversationAgentId: t.agentId, conversationUserId: t.owner, conversationState: "active" }).where(eq(issues.id, t.issueId));
  /** Its opening, and when the model took it: what decides afterwards whether an answer covers the two. */
  async function knowsItsOpening(run: { id: string }) {
    const [row] = (await t.runs()).filter(row => row.id === run.id), [ack] = Object.values(row!.resultJson?.queuedSteeringAcknowledgements as Record<string, Record<string, string>> ?? {});
    const [at] = await receipts(run);
    expect(ack).toMatchObject({ combinedOpeningId: row!.contextSnapshot!.wakeCommentId, acknowledgedAt: at!.toISOString() });
  }

  boxIt("is taken together with the turn's opening, at the time when the model took it", async () => {
    await isChat();
    const run = await pressGivesUp();
    await t.release("steer");
    await expect.poll(waiting, { timeout: 15_000 }).toBe(0);
    await knowsItsOpening(run);
    await finish();
  }, 200_000);

  // On servers that share the work the end of the run waits for this: there the press settles it under the lock of the run's owner.
  boxIt("goes on waiting when its press would settle it only after the end of the run", async () => {
    await isChat();
    const run = await annasTurn(), locker = createDb(fixture.current.temporary.connectionString, { maxConnections: 1 });
    await t.hold("steer");
    await writes(t.owner, WORDS);
    const said = (await pageOf(t.owner, run)).press();
    await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
    // The model has it, and what settles the press hangs at the task. Everybody else's questions are answered.
    await locker.execute(sql`begin`);
    await locker.execute(sql`select id from issues where id = ${t.issueId} for update`);
    await t.release("steer");
    await expect.poll(async () => (await receipts(run)).length, { timeout: 15_000 }).toBe(1);
    const hanging = async () => await t.db.execute(sql`select pid from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`) as unknown as Array<{ pid: number }>;
    // The two that follow the receipt: whose run it is now, and the queue.
    await expect.poll(async () => (await hanging()).length, { timeout: 8_000 }).toBe(2);
    const hung = await hanging();
    for (const { pid } of hung) process.kill(pid, "SIGSTOP");
    try {
      await locker.execute(sql`rollback`);
      await locker.$client.end();
      // Nothing of this agent starts after the turn.
      await t.db.update(agents).set({ status: "paused", pauseReason: "budget", pausedAt: new Date() }).where(eq(agents.id, t.agentId));
      await t.release("answer");
      await expect.poll(async () => (await t.runs())[0]!.status, { timeout: 60_000 }).toBe("succeeded");
      await expect.poll(async () => (await t.db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, run.id)))[0]?.status, { timeout: 20_000 }).toBe("completed");
      expect(await waiting()).toBe(1);
    } finally { for (const { pid } of hung) process.kill(pid, "SIGCONT"); }
    expect(await said).toBe("queued_comment_stale_target");
    // The press looks once more, without waiting for it. Then the agent may work again.
    await expect.poll(async () => (await steered())[0]?.[1]).toBe("accepted");
    await settleLateSteers(t.db, { companyId: t.companyId, issueId: t.issueId });
    expect(await waiting()).toBe(1);
  }, 200_000);

  boxIt.each([["is heard once", false], ["is taken together with the opening of a chat", true]] as const)("%s when the press comes to another server than the one that has the run", async (_name, chat) => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString);
    {
      if (chat) await isChat();
      const other = await t.otherServer(), run = await annasTurn(other.wakeup);
      await t.hold("steer");
      await writes(ben, WORDS);
      const said = (await bensPage(run)).press();
      await expect.poll(async () => (await t.steers()).length, { timeout: 30_000 }).toBe(1);
      expect(await said).not.toBe("steered");
      await t.release("steer");
      await expect.poll(waiting, { timeout: 20_000 }).toBe(0);
      if (chat) await knowsItsOpening(run);
      await t.release("answer");
      if (chat) return void await expect.poll(async () => (await t.runs()).every(row => !["queued", "running"].includes(row.status)), { timeout: 60_000 }).toBe(true);
      await expect.poll(async () => (await t.runs()).map(row => [row.id, row.status, nameOf(row.responsibleUserId)]), { timeout: 60_000 }).toEqual([[run.id, "succeeded", "Ben"]]);
      expect(await delivered()).toEqual({ steered: 1, opened: 0 });
    }
  }, 200_000);
});
