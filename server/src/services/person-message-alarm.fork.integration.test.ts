// test-budget:allow-standalone-db: fork-only file; the starts are refused by a trigger of its own (doc/fork/do-not-copy.md, rule 3).
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, isNull, like, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, chatActions, chatConversations, chatEndpoints, companies, companyMemberships, connectionIntentDeliveries, controllerInstances, createDb, heartbeatRunEvents, heartbeatRuns,
  issueComments, issueQuestionResponseDeliveries, issueRecoveryActions, issueRelations, issues, issueThreadInteractions, issueTreeHolds, nativeRunFinalizations, projects, toolApplications, toolConnections,
  withDedicatedDbConnection,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { connectionIntentBoardRoutes } from "../routes/connection-intents.js";
import { connectionIntentDeliveryService } from "./connection-intent-delivery.js";
import { errorHandler } from "../middleware/error-handler.js";
import { agentRoutes } from "../routes/agents.js";
import * as issueRouteModule from "../routes/issues.js";
import { steerCommittedQueuedComment } from "../modules/wake-queue/index.js";
import { stopActiveConversationWork } from "./chat-channels/inbound/stop.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { withUnheardMessages } from "./native-runtime/unheard-chat-messages.fork.js";
import { withdrawAnsweredStart } from "./native-runtime/alarm-answer.fork.js";
import { unansweredHandedInputs } from "./conversation-owed-input.js";
import { sendAgentChatMessage } from "./agent-chat-messages.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "./delivery-work-notifications.js";
import { heartbeatService } from "./heartbeat.js";
import { createHeartbeatLifecycle } from "./heartbeat/run-lifecycle.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { requestedRunCancellation } from "./run-cancellation.js";
import { issueTreeControlService } from "./issue-tree-control.js";
import { notifyQueuedRunDispatch } from "./run-dispatch-notifications.js";
import { selectSingletonLeaderBootId } from "./singleton-leader-lease.js";
import { logger } from "../middleware/logger.js";

// The same file runs on a version without the alarm: there every message below has to stay unheard.
const modulePath = "./person-message-alarm.js";
const alarmModule = await import(modulePath).catch(() => null) as typeof import("./person-message-alarm.js") | null;
const support = await getEmbeddedPostgresTestSupport();
const person = "board-person";

describe.skipIf(!support.supported)("a person's message that no turn has received after a minute", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    database = await startEmbeddedPostgresTestDatabase("person-message-alarm-");
    db = createDb(database.connectionString);
    // Loses each start after its message is saved, as a database error does; the route has answered by then.
    await db.execute(sql.raw(`create table lost_starts (on_now boolean not null); insert into lost_starts values (false); create sequence starts_lost;
      create function lose_start() returns trigger language plpgsql as $$ begin
        if (select on_now from lost_starts) then perform nextval('starts_lost'); raise exception 'the start got lost' using errcode = '23514'; end if; return new; end $$;
      create trigger lose_wake before insert on agent_wakeup_requests for each row execute function lose_start();
      create trigger lose_run before insert on heartbeat_runs for each row execute function lose_start()`));
  }, 120_000);
  // The alarm looks at the whole server: what one case leaves waiting must not ring in the next.
  afterEach(async () => { await loseStarts(false); await db.update(companies).set({ status: "archived" }); });
  afterAll(async () => { vi.unstubAllEnvs(); await db?.$client.end({ timeout: 0 }); await database?.cleanup(); });
  const loseStarts = (on: boolean) => db.execute(sql.raw(`update lost_starts set on_now = ${on}${on ? "; alter sequence starts_lost restart" : ""}`));
  /** Does what the person does while each start gets lost, and waits for that: a sequence counts on through a rollback. */
  async function losing<T>(act: () => Promise<T>, times = 1): Promise<T> {
    await loseStarts(true);
    const result = await act();
    await expect.poll(async () => (await db.execute<{ n: number }>(sql`select case when is_called then last_value else 0 end::int as n from starts_lost`))[0]!.n,
      { interval: 20, timeout: 20_000 }).toBeGreaterThanOrEqual(times);
    await loseStarts(false);
    return result;
  }

  /** An agent with a task (or a chat) that works for a lead. Each has its one place taken, so that a start is saved in line and no provider is asked. */
  async function team(input: { chat?: boolean } = {}) {
    const companyId = randomUUID(), leadId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), at = new Date();
    const prefix = `U${companyId.replaceAll("-", "").slice(0, 8)}`;
    await db.insert(companies).values({ id: companyId, name: "Alarm", issuePrefix: prefix, defaultResponsibleUserId: person });
    await db.insert(authUsers).values({ id: person, name: "Person", email: `${person}@example.test`, createdAt: at, updatedAt: at }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    const agent = { companyId, role: "engineer" as const, status: "idle" as const, adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } };
    await db.insert(agents).values({ ...agent, id: leadId, name: "Lead" });
    await db.insert(agents).values({ ...agent, id: agentId, name: "Worker", reportsTo: leadId });
    await db.insert(issues).values({ id: issueId, companyId, identifier: `${prefix}-1`, issueNumber: 1, title: "Count the boxes", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: person,
      ...(input.chat ? { conversationAgentId: agentId, conversationUserId: person, conversationState: "active" as const, createdByUserId: person } : {}) });
    await db.insert(heartbeatRuns).values([leadId, agentId].map(id => ({ companyId, agentId: id, status: "running" })));
    return { companyId, leadId, agentId, issueId };
  }
  type Team = Awaited<ReturnType<typeof team>>;

  /** What the person does on the page, through the page's own routes. */
  function page(t: Team) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: person, companyIds: [t.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] };
      next();
    });
    app.use("/api", issueRouteModule.issueRoutes(db, {} as never));
    app.use(errorHandler);
    return {
      write: async (body: string) => (await request(app).post(`/api/issues/${t.issueId}/comments`).send({ body, clientRequestId: randomUUID() }).expect(201)).body.id as string,
      accept: (id: string) => request(app).post(`/api/issues/${t.issueId}/interactions/${id}/accept`).send({}).expect(200),
      assign: (agentId: string) => request(app).patch(`/api/issues/${t.issueId}`).send({ assigneeAgentId: agentId }).expect(200),
      decide: (id: string) => request(app).post(`/api/issues/${t.issueId}/interactions/${id}/decision`).send({ value: { box: 3 }, summary: "The third box." }).expect(200),
      judge: (id: string, ...items: string[]) => request(app).post(`/api/issues/${t.issueId}/interactions/${id}/verdicts`).send({ verdicts: items.map(item => ({ id: item, verdict: "approve" })) }).expect(200),
    };
  }
  const alarm = () => {
    const heartbeat = heartbeatService(db);
    const routes = issueRouteModule as typeof issueRouteModule & { startForSavedAnswer?: (...input: never[]) => Promise<void> };
    return { wakeup: heartbeat.wakeup, endFormerStart: (runId: string) => heartbeat.cancelRun(runId, "The task has another agent now", { errorCode: "issue_reassigned", suppressImmediateRecovery: true }), startForAnswer: (answer: unknown, tx?: unknown, wakeup?: unknown) => routes.startForSavedAnswer!((tx ?? db) as never, (wakeup ? { wakeup } : heartbeat) as never, answer as never) };
  };
  /** One look of the alarm, so many seconds from now. Without an alarm nothing looks. */
  const look = (seconds: number, service = alarmModule?.personMessageAlarm(db, alarm())) => service?.look(new Date(Date.now() + seconds * 1000)) ?? Promise.resolve({ nextAt: null, held: 0 });

  /** The starts that bring this message or answer and are still to come. */
  const starts = async (t: Team, id: string) => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, t.agentId),
    eq(heartbeatRuns.status, "queued")))).filter(run => JSON.stringify(run.contextSnapshot).includes(id)).length
    + (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"))))
      .filter(wake => JSON.stringify(wake.payload).includes(id)).length;
  /** The server's own pass over saved messages. */
  const sweep = (t: Team) => heartbeatService(db).resumeDeferredExecutionReceipts({ companyId: t.companyId });
  const rows = async (t: Team, step: string) => (await db.select().from(activityLog).where(and(eq(activityLog.companyId, t.companyId),
    eq(activityLog.action, `issue.person_message_${step}`)))).map(row => row.details as Record<string, unknown>);
  /** What HQ did after a minute, and what it told somebody and when. */
  const acted = async (t: Team) => (await rows(t, "waiting")).filter(row => row.step === "acted");
  const told = async (t: Team) => (await rows(t, "waiting")).filter(row => row.step !== "acted");
  const leadTasks = (t: Team) => db.select().from(issues).where(and(eq(issues.companyId, t.companyId), eq(issues.originKind, "person_message_alarm")));

  /** A native turn that works on the task since `ago` seconds, with the driver's own log. */
  async function turn(t: Team, ago: number) {
    const runId = randomUUID(), startedAt = new Date(Date.now() - ago * 1000);
    await db.delete(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, t.agentId)));
    await db.insert(heartbeatRuns).values({ id: runId, companyId: t.companyId, agentId: t.agentId, status: "running", runtimeMode: "native", issueId: t.issueId, nativeIssueId: t.issueId,
      createdAt: startedAt, startedAt, responsibleUserId: person, contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, t.issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId: t.companyId, issueId: t.issueId, phase: "executing", controllerBootId: currentControllerBootId(),
      controllerGeneration: 0, leaseExpiresAt: new Date(Date.now() + 600_000) });
    let seq = 0;
    const log = (eventType: string, itemId?: string, kind?: string) => db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId, agentId: t.agentId, seq: ++seq,
      eventType, sourceEventId: `${runId}:${seq}`, payload: { prpEvent: { turnId: "turn-1", ...(itemId ? { itemId } : {}), payload: { ...(kind ? { kind } : {}) } } } });
    await log("turn.started");
    await log("item.started", "turn-1:input:opening", "userMessage");
    await log("item.started", "turn-1:m1:b0", "reasoning");
    return { runId, log,
      /** HQ has sent the message into the turn and the provider has accepted it: HQ's own step takes that over and cancels the message's start. */
      accept: async (id: string) => {
        const [wake] = (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"))))
          .filter(row => JSON.stringify(row.payload).includes(id));
        await db.update(heartbeatRuns).set({ resultJson: { automaticSteeringSends: [{ attemptId: randomUUID(), queueId: wake!.id, commentId: id, ownerBootId: currentControllerBootId(),
          ownerGeneration: 0, turnId: "turn-1", state: "pending", recordedAt: new Date().toISOString() }] } }).where(eq(heartbeatRuns.id, runId));
        await log("item.completed", `item:steer:${id}`, "steering_acknowledgement");
        await steerCommittedQueuedComment(db, { companyId: t.companyId, issueId: t.issueId, agentId: t.agentId, refused: new Set() });
        expect((await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id)))[0]!.status).toBe("cancelled");
      },
      end: async () => {
        await log("turn.completed");
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, t.issueId));
        await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running" });
      } };
  }

  it.each(["task", "chat"])("asks once more for a start that got lost between the message and its request (%s)", async where => {
    const t = await team({ chat: where === "chat" });
    // A chat's page is told of the error; the message is saved all the same.
    const id = await losing(async () => await page(t).write("Please count them again.").catch(() => null)
      ?? (await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, t.issueId)))[0]!.id);
    expect(await starts(t, id)).toBe(0);
    await look(50);
    expect({ starts: await starts(t, id), acted: await acted(t) }).toEqual({ starts: 0, acted: [] });
    await look(61);
    await sweep(t);
    expect(await starts(t, id)).toBe(1);
    const [first, ...more] = await acted(t);
    expect(more).toEqual([]);
    expect(first).toMatchObject({ messageId: id, askedAgain: true, reason: "It was saved, but its start got lost." });
    expect(Number(first!.waitedMs)).toBeGreaterThanOrEqual(60_000);
    // Its start is in line again: nobody is told before five minutes, in a chat before ten, or the person could get two answers.
    for (const seconds of [75, 90, 180, 240]) await look(seconds);
    expect({ told: await told(t), tasks: await leadTasks(t) }).toEqual({ told: [], tasks: [] });
    if (where === "chat") {
      for (const seconds of [302, 560]) await look(seconds);
      expect(await told(t)).toEqual([]);
    }
    await look(where === "chat" ? 602 : 302);
    await look(where === "chat" ? 630 : 330);
    await sweep(t);
    const [task, ...others] = await leadTasks(t);
    expect(others).toEqual([]);
    // In a chat he himself hears it first: only he can answer there.
    expect(task).toMatchObject(where === "chat" ? { assigneeAgentId: t.agentId, status: "todo", title: "Answer a waiting message" } : { assigneeAgentId: t.leadId, status: "todo", title: "A person's message to Worker waits" });
    if (where === "task") expect(task!.description).toContain("it asked for the message's start once more");
    expect(task!.description).not.toContain("count them again");
    expect({ starts: await starts(t, id), acted: (await acted(t)).length, told: (await told(t)).length }).toEqual({ starts: 1, acted: 1, told: 1 });
  }, 60_000);

  it("starts nothing twice when two servers look at the same moment", async () => {
    const t = await team();
    const id = await losing(() => page(t).write("Please count them again."));
    await Promise.all([look(61), look(61), look(62)]);
    await Promise.all([look(302), look(302), look(303)]);
    await sweep(t);
    expect({ starts: await starts(t, id), acted: (await acted(t)).length, told: (await told(t)).length, tasks: (await leadTasks(t)).length }).toEqual({ starts: 1, acted: 1, told: 1, tasks: 1 });
  }, 60_000);

  it("asks again for a message that a turn accepted in its last second and never read", async () => {
    const t = await team(), work = await turn(t, 600), id = await page(t).write("Stop at a hundred.");
    await expect.poll(() => starts(t, id), { interval: 50, timeout: 20_000 }).toBe(1);
    await work.accept(id);
    // While the turn lives it may still read the message: HQ writes it down, starts nothing and tells nobody yet.
    await look(61);
    expect(await told(t)).toEqual([]);
    expect(await acted(t)).toMatchObject([{ messageId: id, askedAgain: false, reason: expect.stringMatching(/^The running turn accepted it at .+, but hasn't read it yet\.$/) }]);
    expect(await starts(t, id)).toBe(0);
    await work.end();
    await sweep(t);
    expect(await starts(t, id)).toBe(0);
    await look(76);
    await look(91);
    await sweep(t);
    expect(await starts(t, id)).toBe(1);
    expect(await rows(t, "start_asked")).toMatchObject([{ messageId: id, reason: "A turn accepted it and ended without reading it." }]);
    expect((await acted(t)).length).toBe(1);
  }, 60_000);

  it("asks again for the start of a card that was accepted", async () => {
    const t = await team(), id = randomUUID();
    await db.insert(issueThreadInteractions).values({ id, companyId: t.companyId, issueId: t.issueId, kind: "request_confirmation", continuationPolicy: "wake_assignee",
      createdByAgentId: t.agentId, payload: { version: 1, prompt: "Shall I throw the old boxes away?" } as never });
    await losing(() => page(t).accept(id));
    expect(await starts(t, id)).toBe(0);
    await look(61);
    expect(await starts(t, id)).toBe(1);
    expect(await rows(t, "waiting")).toMatchObject([{ step: "acted", messageId: id, kind: "answer", askedAgain: true }]);
    await look(90);
    expect({ starts: await starts(t, id), rows: (await rows(t, "waiting")).length }).toEqual({ starts: 1, rows: 1 });
  }, 60_000);

  it("finds the message after a restart within the minute, and rests when nothing waits", async () => {
    const t = await team();
    // The old server saved the message 58 seconds ago and was gone before it asked for a start.
    const id = randomUUID(), sentAt = new Date(Date.now() - 58_000);
    await db.insert(issueComments).values({ id, companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body: "One more thing.", createdAt: sentAt, updatedAt: sentAt });
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
    const worker = alarmModule?.registerPersonMessageAlarmWork(db, coordinator, alarm(), () => true);
    try {
      await worker?.ready;
      // One start, and it becomes one turn in line.
      const inLine = () => db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "queued")));
      await expect.poll(async () => { await sweep(t); return [await starts(t, id), (await inLine()).length]; }, { interval: 250, timeout: 15_000 }).toEqual([1, 1]);
      await expect.poll(() => rows(t, "waiting").then(all => all.length), { interval: 50, timeout: 10_000 }).toBe(1);
      expect(Number((await rows(t, "waiting"))[0]!.waitedMs)).toBeLessThan(65_000);
      // Its turn reads it. From then on nothing is due, and nothing is asked of the database until the next message.
      const [run] = await inLine();
      await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", startedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
      await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: run!.id, agentId: t.agentId, seq: 1, eventType: "item.started", sourceEventId: "step", payload: { prpEvent: { itemId: "m1", payload: { kind: "reasoning" } } } });
      worker!.wake();
      await expect.poll(() => rows(t, "received").then(all => all.length), { interval: 100, timeout: 10_000 }).toBe(1);
      expect(Number((await rows(t, "received"))[0]!.tookMs)).toBeGreaterThan(58_000);
      const quietFor = async () => (await db.execute<{ ms: number }>(sql`select (extract(epoch from clock_timestamp() - max(query_start)) * 1000)::int as ms from pg_stat_activity
        where datname = current_database() and query not like '%pg_stat_activity%'`))[0]!.ms;
      await expect.poll(quietFor, { interval: 100, timeout: 10_000 }).toBeGreaterThan(900);
      // While its turn is at work only a slow look is due, in case nobody announces the turn's end.
      expect(coordinator.nextWakeAt()! - Date.now()).toBeGreaterThan(240_000);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
      worker!.wake();
      await expect.poll(() => coordinator.nextWakeAt(), { interval: 50, timeout: 5_000 }).toBeNull();
      await expect.poll(quietFor, { interval: 100, timeout: 10_000 }).toBeGreaterThan(900);
      // The next message wakes it by itself, for its own minute.
      await db.transaction(tx => insertIssueComment(tx, { companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body: "And one more." }));
      await expect.poll(() => coordinator.nextWakeAt(), { interval: 50, timeout: 5_000 }).not.toBeNull();
      expect(coordinator.nextWakeAt()! - Date.now()).toBeLessThanOrEqual(15_000);
    } finally { await coordinator.stop(); }
  }, 60_000);

  it.each(["read an hour ago", "entered, but no step since", "read by its own look at the task"])("tells a message that the working agent has read from one it hasn't: %s", async how => {
    const t = await team(), work = await turn(t, 3_600);
    const id = randomUUID(), sentAt = new Date(Date.now() - 3_000_000);
    await db.insert(issueComments).values({ id, companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body: "Use the blue ones.", createdAt: sentAt, updatedAt: sentAt });
    if (how.startsWith("read by")) await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: work.runId, agentId: t.agentId, seq: 900, eventType: "task_history.read",
      payload: { comments: { [id]: sentAt.toISOString() } } });
    else await work.log("item.started", `turn-1:input:${id}`, "userMessage");
    if (how.startsWith("read an")) await work.log("item.started", "turn-1:m2:b0", "reasoning");
    else await work.log("item.completed", "tool-1", "commandExecution");
    await look(0);
    await look(241);
    expect((await acted(t)).length).toBe(how.startsWith("entered") ? 1 : 0);
    expect((await leadTasks(t)).length).toBe(how.startsWith("entered") ? 1 : 0);
  }, 60_000);

  it.each(["the agent", "the task"])("doesn't ring while somebody has paused %s, and counts a new minute from the end of the pause", async what => {
    const t = await team();
    await losing(() => page(t).write("Please count them again."));
    const hold = randomUUID(), now = new Date();
    if (what === "the agent") await db.update(agents).set({ status: "paused", pauseReason: "manual", pausedAt: now }).where(eq(agents.id, t.agentId));
    else await db.insert(issueTreeHolds).values({ id: hold, companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", createdByActorType: "user", createdByUserId: person });
    const service = alarmModule?.personMessageAlarm(db, alarm());
    // Nothing rings, and no next look is due: the end of the pause wakes the alarm.
    expect(await look(61, service)).toEqual({ nextAt: null, held: 1 });
    expect(await look(4_000, service)).toEqual({ nextAt: null, held: 1 });
    const end = new Date(Date.now() + 4_000_000);
    if (what === "the agent") {
      await db.update(agents).set({ status: "idle", pauseReason: null, pausedAt: null }).where(eq(agents.id, t.agentId));
      await db.insert(activityLog).values({ companyId: t.companyId, actorType: "user", actorId: person, action: "agent.resumed", entityType: "agent", entityId: t.agentId, createdAt: end });
    } else await db.update(issueTreeHolds).set({ status: "released", releasedAt: end }).where(eq(issueTreeHolds.id, hold));
    expect((await look(4_030, service)).nextAt).toBeGreaterThan(0);
    expect(await rows(t, "waiting")).toEqual([]);
    await look(4_065, service);
    expect((await acted(t)).length).toBe(1);
  }, 60_000);

  it("leaves alone what owes nobody a turn: an agent's words, a closed task, a deleted message", async () => {
    const t = await team(), old = new Date(Date.now() - 120_000);
    const say = (values: Partial<typeof issueComments.$inferInsert>) => db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: "Done.", createdAt: old, updatedAt: old, ...values });
    await say({ authorType: "agent", authorAgentId: t.agentId });
    await say({ authorType: "user", authorUserId: person, derivedAuthorAgentId: t.agentId });
    await say({ authorType: "user", authorUserId: person, deletedAt: new Date() });
    await say({ authorType: "system" });
    const [closed] = await db.insert(issues).values({ companyId: t.companyId, title: "Old", status: "done", assigneeAgentId: t.agentId }).returning();
    await say({ issueId: closed!.id, authorType: "user", authorUserId: person });
    await db.insert(activityLog).values({ companyId: t.companyId, actorType: "user", actorId: person, action: "issue.updated", entityType: "issue", entityId: closed!.id, details: { status: "done" } });
    expect(await look(0)).toEqual({ nextAt: null, held: 0 });
    expect(await rows(t, "waiting")).toEqual([]);
  }, 60_000);

  it("rings for a message from Slack, and leaves its start to Slack's own line", async () => {
    const t = await team(), id = randomUUID(), endpointId = randomUUID(), sentAt = new Date(Date.now() - 61_000);
    await db.insert(issueComments).values({ id, companyId: t.companyId, issueId: t.issueId, authorType: "system", body: "Are they counted?", createdAt: sentAt, updatedAt: sentAt });
    await db.transaction(async tx => {
      // Only the message's own record is read; the connection behind it is left out.
      await tx.execute(sql`set local session_replication_role = replica`);
      await tx.insert(chatEndpoints).values({ id: endpointId, companyId: t.companyId, connectionId: randomUUID(), provider: "slack", publicId: endpointId, assignedAgentId: t.agentId });
      await tx.insert(chatActions).values({ companyId: t.companyId, endpointId, kind: "inbound_wakeup", providerActionId: id, status: "issued", payload: { issueId: t.issueId, commentId: id, agentId: t.agentId } });
    });
    let asked = 0;
    const stop = subscribeDeliveryWork(db, DELIVERY_QUEUES.chatInbound, () => { asked++; });
    await look(0);
    stop();
    expect(await rows(t, "waiting")).toMatchObject([{ step: "acted", messageId: id, askedAgain: false, reason: "It was saved, but its start got lost." }, { step: "told" }]);
    expect((await leadTasks(t))[0]!.description).toContain("it asked the connected chat's own line to bring the message once more");
    expect({ asked, starts: await starts(t, id) }).toEqual({ asked: 1, starts: 0 });
  }, 60_000);

  /** The start or turn that had the message ends badly, and nothing is planned after it. */
  const fails = async (t: Team, runId: string, ago: number, error = "adapter_failed") => {
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: error, finishedAt: new Date(Date.now() - ago * 1000) }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, t.issueId));
  };
  /** A message from `ago` seconds back whose turn began with it. */
  async function begun(t: Team, ago: number) {
    const id = randomUUID(), sentAt = new Date(Date.now() - ago * 1000);
    await db.insert(issueComments).values({ id, companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body: "How many are there?", clientRequestId: id, createdAt: sentAt, updatedAt: sentAt });
    const work = await turn(t, ago - 5);
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: id, wakeCommentIds: [id] } }).where(eq(heartbeatRuns.id, work.runId));
    await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "on_demand", status: "completed", runId: work.runId, requestedByActorType: "user", requestedByActorId: person,
      idempotencyKey: `conversation-comment:${id}`, payload: { issueId: t.issueId, commentId: id } });
    return { id, ...work };
  }

  it("gives an agent without a lead a new task for its own chat: the number and the minutes, no words and no fault", async () => {
    const t = await team({ chat: true });
    await db.update(agents).set({ reportsTo: null }).where(eq(agents.id, t.agentId));
    const id = await losing(async () => await page(t).write("My secret question.").catch(() => null)
      ?? (await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, t.issueId)))[0]!.id);
    for (const seconds of [62, 305, 560]) await look(seconds);
    expect(await leadTasks(t)).toEqual([]);
    await look(605);
    const [task, ...more] = await leadTasks(t);
    expect(more).toEqual([]);
    expect(task).toMatchObject({ assigneeAgentId: t.agentId, status: "todo", title: "Answer a waiting message" });
    expect(task!.description).toContain(id);
    expect(task!.description).toMatch(/no reply for 10 min/);
    // HQ takes the chat from the person whom the task belongs to.
    expect(task!.responsibleUserId).toBe(person);
    expect(task!.description).not.toMatch(/secret|lost|fail|error/i);
    expect(await told(t)).toMatchObject([{ messageId: id, reason: expect.any(String), toldAgentId: t.agentId }]);
  }, 60_000);

  it.each(["task", "chat"])("rings, and starts nothing, when a turn had read the message and broke off (%s)", async where => {
    const t = await team({ chat: where === "chat" }), had = await begun(t, 600);
    const service = alarmModule?.personMessageAlarm(db, alarm());
    // While the turn works, nothing rings: its end wakes the alarm.
    expect(await look(0, service)).toEqual({ nextAt: expect.any(Number), held: 1 });
    await fails(t, had.runId, 30);
    // What HQ itself writes for the broken turn is no reply.
    const [own] = await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: t.agentId, createdByRunId: had.runId, body: "The Pi run failed before it completed." }).returning();
    await db.update(heartbeatRuns).set({ resultJson: { presentationDecision: { chosenSource: "semantic_result_summary", commentId: own!.id } } }).where(eq(heartbeatRuns.id, had.runId));
    // HQ plans its own next try: that is the way on, so it stays quiet.
    const planned = randomUUID();
    await db.insert(heartbeatRuns).values({ id: planned, companyId: t.companyId, agentId: t.agentId, status: "scheduled_retry", scheduledRetryReason: "native_failed_turn_again", issueId: t.issueId, nativeIssueId: t.issueId,
      retryOfRunId: had.runId, contextSnapshot: { issueId: t.issueId } });
    await look(300, service);
    expect(await rows(t, "waiting")).toEqual([]);
    await fails(t, planned, 0);
    expect((await look(20, service)).nextAt).toBeGreaterThan(0);
    expect(await rows(t, "waiting")).toEqual([]);
    await look(65, service);
    await look(90, service);
    expect(await rows(t, "waiting")).toMatchObject([{ messageId: had.id, step: "broke", brokeOff: true, reason: "A turn had read it, but broke off without an answer. No other turn is at work or planned." }]);
    expect((await leadTasks(t))[0]!.description).toContain("it started nothing");
    expect(await starts(t, had.id)).toBe(0);
  }, 60_000);

  it("stays quiet when the turn that had the message ended well, also after an earlier one broke off", async () => {
    const t = await team(), had = await begun(t, 600);
    await fails(t, had.runId, 300);
    await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "succeeded", runtimeMode: "native", issueId: t.issueId, nativeIssueId: t.issueId,
      startedAt: new Date(Date.now() - 200_000), finishedAt: new Date(Date.now() - 100_000), contextSnapshot: { issueId: t.issueId } });
    expect(await look(0)).toEqual({ nextAt: null, held: 0 });
    expect(await rows(t, "waiting")).toEqual([]);
  }, 60_000);

  it.each(["task", "chat"])("after a start that failed before the model's first step, starts it again or says that HQ couldn't (%s)", async where => {
    const t = await team({ chat: where === "chat" }), had = await begun(t, 300);
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, had.runId));
    await fails(t, had.runId, 120, "sandbox_start_failed");
    await look(0);
    await sweep(t);
    const [first] = await acted(t), [rang, ...more] = await told(t), again = await starts(t, had.id);
    expect(more).toEqual([]);
    // Both get their start once more. In a chat nobody is told before that one has failed, too.
    expect(again).toBe(1);
    expect(first!.askedAgain).toBe(true);
    if (where === "chat") { expect([rang, await leadTasks(t)]).toEqual([undefined, []]); return; }
    // A start that failed is told at once, also when HQ could ask again.
    expect(rang).toMatchObject({ messageId: had.id, step: "told", reason: "Its turn ended before the model read it (sandbox_start_failed)." });
    // The ring never claims a start that isn't there.
    expect([first!.askedAgain, rang!.askedAgain]).toEqual([again === 1, again === 1]);
    expect((await leadTasks(t))[0]!.description).toContain(again ? "it asked for the message's start once more" : "it couldn't start it");
  }, 60_000);

  it("says that HQ couldn't for a message written between two tries to rescue the files of a turn that ended well", async () => {
    const t = await team(), work = await turn(t, 600);
    await work.end();
    // The rescue's own entry still names that turn, and the turn is a success by now: HQ's admission refuses the message for good.
    await db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-workspace:${work.runId}`, ownerType: "system", returnOwnerAgentId: t.agentId, status: "active", nextAction: "Saved work recovered. Send a message to continue.", evidence: { runId: work.runId } });
    const id = await page(t).write("And the green ones?");
    await expect.poll(() => starts(t, id), { interval: 50, timeout: 20_000 }).toBe(1);
    const held = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"))))
      .map(wake => (wake.payload?.executionWait as { reason?: string } | undefined)?.reason);
    await sweep(t);
    expect(await held()).toEqual(["source_unavailable"]);
    await look(61);
    await sweep(t);
    // Asking again doesn't free it, and nothing is started past the hold.
    expect(await held()).toEqual(["source_unavailable"]);
    await look(125);
    expect((await told(t)).map(row => row.step).sort()).toEqual(["couldnt", "told"]);
    expect(await starts(t, id)).toBe(1);
  }, 60_000);

  it("says that HQ couldn't when a start stays held and no turn is at work or planned", async () => {
    const t = await team(), id = randomUUID(), sentAt = new Date(Date.now() - 61_000);
    await db.insert(issueComments).values({ id, companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body: "And now?", createdAt: sentAt, updatedAt: sentAt });
    // As after a rescue of files between whose tries he wrote: a saved start that its hold never lets go.
    await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: t.issueId, commentId: id, executionWait: { reason: "execution_recovery", message: "Waiting for execution recovery. Your message is saved." }, _paperclipWakeContext: { issueId: t.issueId, wakeCommentIds: [id] } } });
    await look(0);
    expect(await told(t)).toMatchObject([{ step: "told", askedAgain: false, reason: "Waiting for execution recovery. Your message is saved." }]);
    await look(65);
    await look(90);
    expect((await told(t)).map(row => row.step).sort()).toEqual(["couldnt", "told"]);
    const [task] = await leadTasks(t);
    expect((await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.issueId, task!.id)))[0]!.body).toContain("it couldn't start it");
    expect(await starts(t, id)).toBe(1);
  }, 60_000);

  it("puts a second waiting message on the lead's open task, and says there when the first was received", async () => {
    const t = await team();
    const [first, second] = await losing(async () => [await page(t).write("The first."), await page(t).write("The second.")] as const, 2);
    await look(61);
    await look(305);
    const [task, ...more] = await leadTasks(t);
    expect(more).toEqual([]);
    const said = async () => (await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.issueId, task!.id)).orderBy(issueComments.createdAt)).map(row => row.body);
    expect(await said()).toEqual([expect.stringContaining(`#comment-${second}`)]);
    const work = await turn(t, 0);
    await work.log("item.started", `turn-1:input:${first}`, "userMessage");
    await work.log("item.started", "turn-1:m2:b0", "reasoning");
    await look(320);
    expect((await said()).at(-1)).toMatch(/^\*\*Worker\*\* received the message on .+ after \d+ seconds\.$/);
    expect(await rows(t, "received")).toMatchObject([{ messageId: first }]);
    // The lead's place is taken; the task's start is saved once for both.
    expect((await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, t.leadId), ne(heartbeatRuns.status, "running")))).length).toBe(1);
    expect((await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), like(agentWakeupRequests.idempotencyKey, "person-message:%")))).length).toBeLessThanOrEqual(2);
  }, 60_000);

  /** A message from `ago` seconds back, saved without a start. */
  async function lost(t: Team, ago = 61, values: Partial<typeof issueComments.$inferInsert> = {}) {
    const id = randomUUID(), sentAt = new Date(Date.now() - ago * 1000);
    await db.insert(issueComments).values({ id, companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: person, body: "How many are there?", createdAt: sentAt, updatedAt: sentAt, ...values });
    return id;
  }
  const change = (t: Team, status: string, actorType: "user" | "agent", actorId: string, ago = 0) => db.insert(activityLog).values({ companyId: t.companyId, actorType, actorId, action: "issue.updated",
    entityType: "issue", entityId: t.issueId, details: { status, _previous: { status: "in_progress" } }, createdAt: new Date(Date.now() - ago * 1000) });

  it.each(["the agent's budget", "a stop on the task by HQ itself", "the project's budget"])("rings when HQ itself holds the message: %s", async what => {
    const t = await team(), id = await lost(t), now = new Date();
    if (what.startsWith("the agent")) await db.update(agents).set({ status: "paused", pauseReason: "budget", pausedAt: now, lifecycleHolds: ["budget"] }).where(eq(agents.id, t.agentId));
    else if (what.startsWith("a stop")) await db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", createdByActorType: "system" });
    else {
      const [project] = await db.insert(projects).values({ companyId: t.companyId, name: "Boxes", pausedAt: now, pauseReason: "budget" }).returning();
      await db.update(issues).set({ projectId: project!.id }).where(eq(issues.id, t.issueId));
    }
    await look(0);
    await sweep(t);
    await look(65);
    // HQ's admission may put it in line all the same and refuse it later: then somebody hears it after the five minutes.
    await look(250);
    expect((await acted(t)).map(row => row.messageId)).toEqual([id]);
    expect((await told(t)).length).toBeGreaterThanOrEqual(1);
    expect((await leadTasks(t)).length).toBe(1);
  }, 60_000);

  it.each([["the agent", "a start"], ["another person", "no start"], ["the writer", "no ring"]] as const)("a task that %s finished before the message had its turn: %s", async (who, what) => {
    const t = await team(), id = await lost(t);
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, t.issueId));
    await change(t, "done", who === "the agent" ? "agent" : "user", who === "the agent" ? t.agentId : who === "the writer" ? person : "somebody-else", 30);
    await look(0);
    await sweep(t);
    expect({ starts: await starts(t, id), acted: (await acted(t)).length, told: (await told(t)).length })
      .toEqual({ starts: what === "a start" ? 1 : 0, acted: what === "no ring" ? 0 : 1, told: what === "no start" ? 1 : 0 });
    // HQ reopens what an agent finished, and never what a person did.
    expect((await db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId)))[0]!.status).toBe(what === "a start" ? "todo" : "done");
    if (what === "no start") expect((await leadTasks(t))[0]!.description).toContain("The task was finished before its turn.");
  }, 60_000);

  it.each([["before the cancel", 100, "another", 1], ["after the cancel", 61, "another", 0], ["before the writer's own cancel", 100, "writer", 0]] as const)("on a cancelled task it starts nothing: a message from %s", async (_name, ago, who, rings) => {
    const t = await team(), id = await lost(t, ago), at = new Date(Date.now() - 80_000);
    await db.update(issues).set({ status: "cancelled", cancelledAt: at }).where(eq(issues.id, t.issueId));
    await change(t, "cancelled", "user", who === "writer" ? person : "somebody-else", 80);
    expect(await look(0)).toEqual({ nextAt: null, held: 0 });
    await look(400);
    await sweep(t);
    expect({ starts: await starts(t, id), told: (await told(t)).length }).toEqual({ starts: 0, told: rings });
    if (rings) expect((await leadTasks(t))[0]!.description).toContain("it started nothing, because the task is cancelled");
  }, 60_000);

  it.each(["a start in line", "a saved start"])("starts the agent who has the task now, when %s is for the one before", async what => {
    const t = await team(), id = await lost(t), nextId = randomUUID(), wakeId = randomUUID();
    await db.insert(agents).values({ id: nextId, companyId: t.companyId, name: "Next", role: "engineer", status: "idle", adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, reportsTo: t.leadId });
    await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: nextId, status: "running" });
    const context = { issueId: t.issueId, taskId: t.issueId, source: "issue.comment", wakeReason: "issue_commented", commentId: id, wakeCommentId: id, wakeCommentIds: [id] };
    const runId = what === "a start in line" ? randomUUID() : null;
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: runId ? "queued" : "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: person, payload: { issueId: t.issueId, commentId: id, mutation: "comment", _paperclipWakeContext: context } });
    if (runId) {
      await db.insert(heartbeatRuns).values({ id: runId, companyId: t.companyId, agentId: t.agentId, status: "queued", issueId: t.issueId, wakeupRequestId: wakeId, responsibleUserId: person, contextSnapshot: context });
      await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, wakeId));
    }
    await db.update(issues).set({ assigneeAgentId: nextId }).where(eq(issues.id, t.issueId));
    await look(0);
    // Words that came with a task back off for half a minute, by HQ's own rule.
    await db.update(agentWakeupRequests).set({ requestedAt: sql`${agentWakeupRequests.requestedAt} - interval '40 seconds'`, updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '40 seconds'` }).where(eq(agentWakeupRequests.agentId, nextId));
    await sweep(t);
    await look(20);
    await sweep(t);
    // The new agent has exactly one start, for the person who wrote.
    const inLine = async (agentId: string) => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.status, "queued")))).filter(run => JSON.stringify(run.contextSnapshot).includes(id));
    expect((await inLine(nextId)).map(run => run.responsibleUserId)).toEqual([person]);
    // The former one never begins, also when his place gets free.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, t.agentId), eq(heartbeatRuns.status, "running")));
    await heartbeatService(db).resumeQueuedRuns();
    await sweep(t);
    if (runId) await expect.poll(async () => (await db.select({ status: heartbeatRuns.status, error: heartbeatRuns.errorCode }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0], { interval: 50, timeout: 20_000 }).toEqual({ status: "cancelled", error: "issue_reassigned" });
    expect((await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, t.agentId)))).filter(run => run.id !== runId && JSON.stringify(run.contextSnapshot).includes(id))).toEqual([]);
    expect(await acted(t)).toMatchObject([{ messageId: id, askedAgain: true, reason: "Its start is in line for the agent who had the task before." }]);
  }, 60_000);

  it.each([
    ["read", "succeeded", [1, 2], true], ["not known: the turn was cut off", "cancelled", [1], false], ["not known: no request after it", "succeeded", [1], false], ["not known: a model that reports no requests", "succeeded", [], false],
  ] as const)("asks once at the turn's end whether the message was really read: %s", async (name, status, requests, read) => {
    const t = await team(), work = await turn(t, 600), id = await lost(t, 100);
    let seq = 100;
    const log = (eventType: string, itemId: string | null, payload: Record<string, unknown>) => db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: work.runId, agentId: t.agentId, seq: ++seq, eventType,
      sourceEventId: `${work.runId}:${seq}`, payload: { prpEvent: { turnId: "turn-1", ...(itemId ? { itemId } : {}), payload } } });
    const usage = (n: number) => log("item.completed", `usage-${n}`, { kind: "usage", usage: { runDelta: { requests: n } } });
    if (requests.length) await usage(requests[0]!);
    await log("item.started", `turn-1:input:${id}`, { kind: "userMessage" });
    await log("item.started", "turn-1:m9:b0", { kind: "reasoning" });
    if (requests.length > 1) await usage(requests[1]!);
    const service = alarmModule?.personMessageAlarm(db, alarm());
    // While the turn works, its entry and the step after it are enough.
    await look(0, service);
    expect(await rows(t, "waiting")).toEqual([]);
    if (status === "succeeded") await log("run.result.accepted", null, {});
    await db.update(heartbeatRuns).set({ status, finishedAt: new Date() }).where(eq(heartbeatRuns.id, work.runId));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, t.issueId));
    await look(10, service);
    await look(25, service);
    await sweep(t);
    const again = await starts(t, id), notes = await acted(t);
    if (read) expect({ again, notes }).toEqual({ again: 0, notes: [] });
    else expect(notes).toMatchObject([{ messageId: id, reason: "A turn had it, but ended before it was clear that the model had read it." }]);
    // HQ's own rule takes an entry in a turn that ended well for a delivery and saves no second start; then the ring says so.
    if (!read) expect({ again, asked: notes[0]!.askedAgain, told: (await told(t)).length }).toEqual(name.includes("cut off") ? { again: 1, asked: true, told: 0 } : { again: 0, asked: false, told: 1 });
  }, 60_000);

  it.each(["in_review", "backlog"])("knows whether a message on a task in %s owes a turn, as the page's own route does", async status => {
    const t = await team();
    await db.update(issues).set({ status }).where(eq(issues.id, t.issueId));
    const heard = await page(t).write("Is it ready?");
    await expect.poll(() => starts(t, heard), { interval: 50, timeout: 10_000 }).toBe(1);
    const u = await team();
    await db.update(issues).set({ status }).where(eq(issues.id, u.issueId));
    const id = await losing(() => page(u).write("Is it ready?"));
    await look(61);
    await sweep(u);
    expect({ acted: (await acted(u)).length, starts: await starts(u, id) }).toEqual({ acted: 1, starts: 1 });
  }, 60_000);

  /** What Codex writes: a message is accepted, and neither the acceptance nor the input that follows it is named after the message. */
  async function acceptedUnnamed(t: Team, id: string) {
    const work = await turn(t, 600);
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, work.runId));
    await db.update(heartbeatRuns).set({ driverKind: "codex_app_server" }).where(eq(heartbeatRuns.id, work.runId));
    return { ...work, accepted: async () => {
      await work.log("item.completed", `turn-1:steer:${id}`, "steering_acknowledgement");
      const [ack] = await db.select({ seq: heartbeatRunEvents.seq }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, work.runId), like(sql`${heartbeatRunEvents.payload}#>>'{prpEvent,itemId}'`, "%:steer:%")));
      await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [id]: { status: "acknowledged", turnId: "turn-1", acknowledgedAt: new Date().toISOString(), afterEventSeq: ack!.seq } } } }).where(eq(heartbeatRuns.id, work.runId));
    } };
  }

  it.each([["it shows its inputs", true], ["it shows none", false]] as const)("doesn't take what an old command puts out for the model reading a new message, with a driver that names no input: %s", async (_name, shows) => {
    const t = await team(), id = await lost(t, 90), work = await acceptedUnnamed(t, id);
    if (shows) await work.log("item.started", "opening", "userMessage");
    await work.log("item.started", "words-1", "agentMessage");
    await work.log("item.started", "command-1", "commandExecution");
    await work.accepted();
    await work.log("item.delta", "command-1", "commandExecution");
    await work.log("item.delta", "words-1", "agentMessage");
    await work.log("item.completed", "command-1", "commandExecution");
    await look(0);
    expect(await acted(t)).toMatchObject([{ messageId: id, reason: expect.stringMatching(/accepted it at .+, but hasn't read it yet/) }]);
    // Then it takes the message in and goes on.
    if (shows) await work.log("item.started", "item-7", "userMessage");
    await work.log("item.started", "words-2", "agentMessage");
    await look(15);
    expect((await rows(t, "received")).map(row => row.messageId)).toEqual([id]);
  }, 60_000);

  it("starts a message again whose turn put out only an old command's words after accepting it, and then ended well", async () => {
    const t = await team(), id = await lost(t, 90), work = await acceptedUnnamed(t, id);
    await work.log("item.started", "opening", "userMessage");
    await work.log("item.started", "command-1", "commandExecution");
    await work.accepted();
    await work.log("item.delta", "command-1", "commandExecution");
    await work.end();
    await look(0);
    expect(await acted(t)).toMatchObject([{ messageId: id, reason: "A turn accepted it and ended without reading it." }]);
  }, 60_000);

  it("finds the message that waits behind five hundred others that were received", async () => {
    const t = await team(), base = Date.now() - 3_600_000, ids = Array.from({ length: 500 }, () => randomUUID()), runId = randomUUID();
    await db.insert(issueComments).values(ids.map((id, i) => ({ id, companyId: t.companyId, issueId: t.issueId, authorType: "user" as const, authorUserId: person, body: "One of many.", createdAt: new Date(base + i), updatedAt: new Date(base + i) })));
    await db.insert(heartbeatRuns).values({ id: runId, companyId: t.companyId, agentId: t.agentId, status: "succeeded", runtimeMode: "native", issueId: t.issueId, nativeIssueId: t.issueId, createdAt: new Date(base + 1_000), startedAt: new Date(base + 1_000),
      finishedAt: new Date(base + 60_000), contextSnapshot: { issueId: t.issueId, wakeCommentIds: ids } });
    await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId, agentId: t.agentId, seq: 1, eventType: "item.started", sourceEventId: "step", createdAt: new Date(base + 2_000), payload: { prpEvent: { itemId: "m1", payload: { kind: "reasoning" } } } });
    const id = await lost(t, 600);
    await look(0);
    expect((await acted(t)).map(row => row.messageId)).toEqual([id]);
  }, 60_000);

  it("isn't held up by the pauses of other tasks, and counts a new minute after one on a task above", async () => {
    const t = await team(), id = await lost(t, 70), at = (ago: number) => new Date(Date.now() - ago * 1000);
    const [other, above] = await db.insert(issues).values(["Another one", "The big one"].map(title => ({ companyId: t.companyId, title, status: "in_progress" as const, assigneeAgentId: t.agentId }))).returning();
    const hold = (rootIssueId: string, ago: number) => db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId, mode: "pause", status: "released", createdByActorType: "user", createdByUserId: person, releasedAt: at(ago) });
    await hold(other!.id, 20);
    await look(0);
    expect((await acted(t)).map(row => row.messageId)).toEqual([id]);
    const u = await team(), later = await lost(u, 70);
    const [aboveU] = await db.insert(issues).values({ companyId: u.companyId, title: above!.title, status: "in_progress", assigneeAgentId: u.agentId }).returning();
    await db.update(issues).set({ parentId: aboveU!.id }).where(eq(issues.id, u.issueId));
    await db.insert(issueTreeHolds).values({ companyId: u.companyId, rootIssueId: aboveU!.id, mode: "pause", status: "released", createdByActorType: "user", createdByUserId: person, releasedAt: at(20) });
    await look(0);
    expect(await acted(u)).toEqual([]);
    await look(45);
    expect((await acted(u)).map(row => row.messageId)).toEqual([later]);
  }, 60_000);

  it.each(["a server that ran all along", "a server that started since"])("doesn't lose a message behind a pause of three days: %s", async which => {
    const t = await team(), day = 24 * 3_600, id = await lost(t, 3 * day);
    const [hold] = await db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", createdByActorType: "user", createdByUserId: person, createdAt: new Date(Date.now() - 3 * day * 1000 - 60_000) }).returning();
    const service = alarmModule?.personMessageAlarm(db, alarm());
    if (which.includes("all along")) for (const ago of [2.99, 2, 1, 0.01]) await look(-ago * day, service);
    expect(await look(0, service)).toEqual({ nextAt: null, held: 1 });
    await db.update(issueTreeHolds).set({ status: "released", releasedAt: new Date() }).where(eq(issueTreeHolds.id, hold!.id));
    const next = which.includes("all along") ? service : alarmModule?.personMessageAlarm(db, alarm());
    await look(30, next);
    expect(await acted(t)).toEqual([]);
    await look(65, next);
    expect((await acted(t)).map(row => row.messageId)).toEqual([id]);
  }, 60_000);

  const card = async (t: Team, kind: "request_decision_view" | "request_item_verdicts", payload: Record<string, unknown>) => (await db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind,
    continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, payload: { version: 1, prompt: "Which box?", ...payload } as never }).returning())[0]!.id;

  it("asks again for the start of a card with a page of its own", async () => {
    const t = await team(), id = await card(t, "request_decision_view", { html: "<p>Boxes</p>" });
    await losing(() => page(t).decide(id));
    expect(await starts(t, id)).toBe(0);
    await look(61);
    expect(await starts(t, id)).toBe(1);
    expect(await acted(t)).toMatchObject([{ messageId: id, kind: "answer", askedAgain: true }]);
  }, 60_000);

  it("asks again for each answer to a card that is answered item by item, also while it's still open", async () => {
    const t = await team(), id = await card(t, "request_item_verdicts", { items: ["a", "b", "c"].map(item => ({ id: item, label: `Box ${item}` })) });
    let woken = 0;
    const stop = subscribeDeliveryWork(db, DELIVERY_QUEUES.personMessages ?? "person-messages" as never, () => { woken++; });
    await losing(() => page(t).judge(id, "a"));
    await expect.poll(() => woken, { interval: 50, timeout: 5_000 }).toBeGreaterThan(0);
    stop();
    expect((await db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions).where(eq(issueThreadInteractions.id, id)))[0]!.status).toBe("pending");
    await look(61);
    await look(80);
    const inLine = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), like(agentWakeupRequests.idempotencyKey, `interaction:${id}%`)))).map(wake => (wake.payload?.itemVerdicts as { newlyResolvedItemIds?: string[] } | undefined)?.newlyResolvedItemIds);
    expect(await inLine()).toEqual([["a"]]);
    await losing(() => page(t).judge(id, "b", "c"));
    await look(130);
    expect(await inLine()).toEqual(expect.arrayContaining([["a"], ["b", "c"]]));
    expect((await acted(t)).length).toBe(2);
  }, 60_000);

  it("gives an answer whose delivery failed for good back to its line, once", async () => {
    const t = await team(), id = randomUUID(), at = new Date(Date.now() - 61_000);
    await db.insert(issueThreadInteractions).values({ id, companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions", continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, status: "answered", resolvedByUserId: person, resolvedAt: at,
      payload: { version: 1, questions: [{ id: "q", prompt: "How many?", selectionMode: "text" }] } as never, result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: "Six" }] } as never });
    const [delivery] = await db.insert(issueQuestionResponseDeliveries).values({ companyId: t.companyId, issueId: t.issueId, interactionId: id, correlationId: id, payloadSha256: "0".repeat(64), status: "failed", errorCount: 5, lastErrorCode: "question_response_wake_failed" }).returning();
    const status = async () => (await db.select({ status: issueQuestionResponseDeliveries.status }).from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.id, delivery!.id)))[0]!.status;
    await look(0);
    expect([await status(), await acted(t)]).toMatchObject(["pending", [{ messageId: id, askedAgain: true }]]);
    await db.update(issueQuestionResponseDeliveries).set({ status: "failed" }).where(eq(issueQuestionResponseDeliveries.id, delivery!.id));
    await look(15);
    await look(90);
    expect(await status()).toBe("failed");
    expect((await told(t)).map(row => row.step)).toContain("told");
  }, 60_000);

  it("asks once, also when the server stopped before it could write that down and the start then failed", async () => {
    const t = await team(), id = await lost(t, 70);
    await look(0);
    expect(await starts(t, id)).toBe(1);
    // The server is gone between the start and its row, and the start fails before its first step.
    await db.delete(activityLog).where(and(eq(activityLog.companyId, t.companyId), like(activityLog.action, "issue.person_message_%")));
    await db.update(agentWakeupRequests).set({ status: "failed", error: "sandbox_start_failed" }).where(and(eq(agentWakeupRequests.companyId, t.companyId), like(agentWakeupRequests.idempotencyKey, "person-message:%")));
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "sandbox_start_failed", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.status, "queued")));
    for (const seconds of [5, 20, 40]) await look(seconds);
    expect((await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), like(agentWakeupRequests.idempotencyKey, "person-message:%")))).length).toBe(1);
    // It says that HQ has asked, and rings.
    expect(await told(t)).toMatchObject([{ messageId: id, step: "told", askedAgain: true }]);
  }, 60_000);

  it("doesn't try the same again at every look when no start can be saved", async () => {
    const t = await team(), id = randomUUID();
    await db.insert(issueThreadInteractions).values({ id, companyId: t.companyId, issueId: t.issueId, kind: "request_confirmation", continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, status: "accepted", resolvedByUserId: person,
      resolvedAt: new Date(Date.now() - 61_000), payload: { version: 1, prompt: "Shall I?" } as never });
    let tries = 0;
    const service = alarmModule?.personMessageAlarm(db, { ...alarm(), startForAnswer: async () => { tries++; } } as never);
    for (const seconds of [0, 15, 30, 45, 60, 75, 90]) await look(seconds, service);
    expect(tries).toBe(1);
  }, 60_000);

  it("rings for nobody when the turn receives the message, and ends well, while HQ looks", async () => {
    const t = await team(), had = await begun(t, 700);
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, had.runId));
    let reads = 0;
    const between = new Proxy(db, { get(target, name) {
      if (name !== "execute") { const value = Reflect.get(target, name); return typeof value === "function" ? value.bind(target) : value; }
      return async (query: never) => {
        const result = await target.execute(query);
        // The turn takes its step and succeeds right after the alarm has read that it hasn't.
        if ((result as unknown as Array<{ id?: string; heardAt?: string | null }>).some(row => row.id === had.id && "heardAt" in row) && !reads++) { await had.log("item.started", "turn-1:m2:b0", "agentMessage"); await had.end(); }
        return result;
      };
    } });
    const service = alarmModule?.personMessageAlarm(between, alarm());
    await look(0, service);
    await look(15, service);
    expect(reads).toBeGreaterThan(0);
    expect({ told: await told(t), tasks: await leadTasks(t), starts: await starts(t, had.id) }).toEqual({ told: [], tasks: [], starts: 0 });
  }, 60_000);

  it.each(["task", "chat"])("leaves a turn that has begun ten minutes for the model's first step (%s)", async where => {
    const t = await team({ chat: where === "chat" }), had = await begun(t, 90);
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, had.runId));
    // HQ acts after a minute all the same. Minute 9: nobody has heard of it, also from a server that has just started.
    for (const seconds of [0, 215, 330, 450]) await look(seconds);
    expect({ acted: (await acted(t)).length, told: await told(t), tasks: await leadTasks(t) }).toEqual({ acted: 1, told: [], tasks: [] });
    await look(515);
    expect(await told(t)).toMatchObject([{ messageId: had.id, step: "told", reason: expect.stringMatching(/^Its turn began at .+, but the model hasn't taken a first step\.$/) }]);
    expect(await starts(t, had.id)).toBe(0);
  }, 60_000);

  it("tells at once after a restart about a start that has been in line for longer than five minutes", async () => {
    const t = await team(), id = await lost(t, 660);
    await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: t.issueId, commentId: id, _paperclipWakeContext: { issueId: t.issueId, wakeCommentIds: [id] } } });
    await look(0);
    expect(await told(t)).toMatchObject([{ messageId: id, step: "told" }]);
  }, 60_000);

  it("says nothing about a fault to an agent without a lead, also after a start that failed", async () => {
    const t = await team({ chat: true }), had = await begun(t, 300);
    await db.update(agents).set({ reportsTo: null }).where(eq(agents.id, t.agentId));
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, had.runId));
    await fails(t, had.runId, 120, "sandbox_start_failed");
    await look(0);
    await failsAgain(t, had.id);
    await look(45);
    await look(110);
    const [task] = await leadTasks(t);
    const words = [task!.description, ...(await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.issueId, task!.id))).map(row => row.body)].join("\n");
    expect(words).toContain(had.id);
    expect(words).not.toMatch(/couldn't|start|turn|HQ|fail|ended/i);
  }, 60_000);

  it.each(["held", "failed"])("leaves alone an answer that a person's Stop holds, and one that went with a conversation ended by /new: %s", async status => {
    const t = await team(), id = randomUUID(), at = new Date(Date.now() - 400_000);
    await db.insert(issueThreadInteractions).values({ id, companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions", continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, status: "answered", resolvedByUserId: person, resolvedAt: at,
      payload: { version: 1, questions: [{ id: "q", prompt: "How many?", selectionMode: "text" }] } as never, result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: "Six" }] } as never });
    await db.insert(issueQuestionResponseDeliveries).values({ companyId: t.companyId, issueId: t.issueId, interactionId: id, correlationId: id, payloadSha256: "0".repeat(64), status, heldAt: at, answeringUserId: person,
      ...(status === "failed" ? { lastErrorCode: "conversation_session_reset" } : {}) });
    expect(await look(0)).toEqual({ nextAt: null, held: 0 });
    expect(await rows(t, "waiting")).toEqual([]);
  }, 60_000);

  it("starts the agent who has the task now for a card that was answered while the one before had it", async () => {
    const t = await team(), id = randomUUID(), nextId = randomUUID();
    await db.insert(agents).values({ id: nextId, companyId: t.companyId, name: "Next", role: "engineer", status: "idle", adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, reportsTo: t.leadId });
    await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: nextId, status: "running" });
    await db.insert(issueThreadInteractions).values({ id, companyId: t.companyId, issueId: t.issueId, kind: "request_confirmation", continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, status: "accepted", resolvedByUserId: person,
      resolvedAt: new Date(Date.now() - 61_000), payload: { version: 1, prompt: "Shall I?" } as never });
    await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person,
      createdAt: new Date(Date.now() - 61_000), requestedAt: new Date(Date.now() - 61_000), idempotencyKey: `interaction:${id}:accepted`, payload: { issueId: t.issueId, interactionId: id, interactionStatus: "accepted", mutation: "interaction" } });
    await db.update(issues).set({ assigneeAgentId: nextId }).where(eq(issues.id, t.issueId));
    await look(0);
    await sweep(t);
    await look(20);
    expect((await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.status, "queued")))).filter(run => JSON.stringify(run.contextSnapshot).includes(id)).map(run => run.agentId)).toEqual([nextId]);
    expect((await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, t.agentId))))).toEqual([{ status: "cancelled" }]);
  }, 60_000);

  it.each(["as it asks", "before it saves"])("starts a card's turn once when one server is held up %s, and the other's start fails meanwhile", async where => {
    const t = await team(), id = await card(t, "request_decision_view", { html: "<p>Boxes</p>" });
    await losing(() => page(t).decide(id));
    let free = () => {}, reached = () => {}, first = true;
    const gate = new Promise<void>(resolve => { free = resolve; }), there = new Promise<void>(resolve => { reached = resolve; });
    const wait = async () => { if (first) { first = false; reached(); await gate; } };
    const deps = alarm(), slowDb = new Proxy(db, { get(target, name) {
      const value = Reflect.get(target, name);
      if (typeof value !== "function") return value;
      return name === "transaction" && where === "before it saves" ? async (...input: never[]) => { await wait(); return (value as (...input: never[]) => unknown).apply(target, input); } : value.bind(target);
    } });
    const slow = alarmModule?.personMessageAlarm(slowDb, { ...deps, startForAnswer: async (...input: never[]) => { if (where === "as it asks") await wait(); return (deps.startForAnswer as (...input: never[]) => Promise<void>)(...input); } } as never);
    const quick = alarmModule?.personMessageAlarm(db, deps as never);
    const held = look(61, slow).then(() => {});
    await Promise.race([there, held]);
    const other = look(61, quick);
    // The other server either gets through, or waits for the first one at the task's lock.
    await Promise.race([other, new Promise(resolve => setTimeout(resolve, 3_000))]);
    const fail = async () => {
      await sweep(t);
      await db.update(agentWakeupRequests).set({ status: "failed", error: "sandbox_start_failed" }).where(and(eq(agentWakeupRequests.companyId, t.companyId), like(agentWakeupRequests.idempotencyKey, `interaction:${id}%`)));
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "sandbox_start_failed", finishedAt: new Date() }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.status, "queued")));
    };
    const asked = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), like(agentWakeupRequests.idempotencyKey, `interaction:${id}%`)))).length;
    if (await asked()) await fail();
    free();
    await Promise.all([held, other]);
    await fail();
    for (const seconds of [76, 91]) { await look(seconds, slow); await look(seconds, quick); }
    expect(await asked()).toBe(1);
  }, 60_000);

  it("asks nobody to answer a chat that has its answer, also when the turn's log doesn't show that the model read the message", async () => {
    const t = await team({ chat: true }), id = await lost(t, 400), work = await turn(t, 600);
    await db.update(agents).set({ reportsTo: null }).where(eq(agents.id, t.agentId));
    await work.log("item.started", `turn-1:input:${id}`, "userMessage");
    await work.log("item.started", "turn-1:m2:b0", "agentMessage");
    const [reply] = await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: t.agentId, createdByRunId: work.runId, body: "Six." }).returning();
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [id]: { status: "acknowledged", turnId: "turn-1", acknowledgedAt: new Date(Date.now() - 300_000).toISOString(), afterEventSeq: 3 } },
      continuousReplies: { one: { commentId: reply!.id, questionCommentIds: [id] } } } }).where(eq(heartbeatRuns.id, work.runId));
    await work.end();
    const service = alarmModule?.personMessageAlarm(db, alarm() as never);
    for (const seconds of [0, 61, 700]) await look(seconds, service);
    expect({ rows: await rows(t, "waiting"), tasks: await leadTasks(t), starts: await starts(t, id) }).toEqual({ rows: [], tasks: [], starts: 0 });
  }, 60_000);

  it.each([["and its start got lost", 1_500, "all along"], ["three days later, and its start got lost", 259_200, "since"], ["and its own start is in line", 1_500, "all along"]] as const)(
    "keeps a message on a task without an agent in view until somebody has the task: %s", async (what, ago, server) => {
    const t = await team();
    await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, t.issueId));
    const id = await lost(t, ago), service = alarmModule?.personMessageAlarm(db, alarm() as never);
    expect(await look(0, service)).toEqual({ nextAt: null, held: 0 });
    let woken = 0;
    const stop = subscribeDeliveryWork(db, DELIVERY_QUEUES.personMessages ?? "person-messages" as never, () => { woken++; });
    await losing(() => page(t).assign(t.agentId));
    // The assignment's own start doesn't name the message, but it brings the task's whole history.
    if (!what.includes("lost")) await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "queued", issueId: t.issueId, nativeIssueId: t.issueId, contextSnapshot: { issueId: t.issueId, wakeReason: "issue_assigned" } });
    await expect.poll(() => woken, { interval: 50, timeout: 5_000 }).toBeGreaterThan(0);
    stop();
    // As the assignment wakes it: his own start gets its minute first.
    const next = server === "since" ? alarmModule?.personMessageAlarm(db, alarm() as never) : service;
    expect((await look(1, next)).nextAt).toBeGreaterThan(0);
    expect(await acted(t)).toEqual([]);
    await look(80, next);
    await sweep(t);
    expect(await acted(t)).toMatchObject([{ messageId: id, askedAgain: what.includes("lost") }]);
    expect(await starts(t, id)).toBe(what.includes("lost") ? 1 : 0);
    expect(await told(t)).toEqual([]);
  }, 60_000);

  it("rings after the pause for a turn that had read the message and broke off, also when it looked during the pause", async () => {
    const t = await team(), had = await begun(t, 600);
    await fails(t, had.runId, 90);
    const [hold] = await db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", createdByActorType: "user", createdByUserId: person }).returning();
    const service = alarmModule?.personMessageAlarm(db, alarm() as never);
    expect(await look(0, service)).toEqual({ nextAt: null, held: 1 });
    await db.update(issueTreeHolds).set({ status: "released", releasedAt: new Date() }).where(eq(issueTreeHolds.id, hold!.id));
    await look(30, service);
    expect(await rows(t, "waiting")).toEqual([]);
    await look(65, service);
    expect(await rows(t, "waiting")).toMatchObject([{ messageId: had.id, step: "broke" }]);
  }, 60_000);

  it("doesn't take a message for settled after a long pause because another turn on its task ended well", async () => {
    const t = await team(), day = 24 * 3_600, id = await lost(t, 3 * day);
    await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "succeeded", runtimeMode: "native", issueId: t.issueId, nativeIssueId: t.issueId,
      startedAt: new Date(Date.now() - 2 * day * 1000), finishedAt: new Date(Date.now() - 2 * day * 1000 + 60_000), createdAt: new Date(Date.now() - 2 * day * 1000), contextSnapshot: { issueId: t.issueId } });
    await db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "released", createdByActorType: "user", createdByUserId: person, releasedAt: new Date(Date.now() - 70_000) });
    await look(0);
    expect((await acted(t)).map(row => row.messageId)).toEqual([id]);
  }, 60_000);

  it("doesn't say that HQ couldn't while the start is saved and waits", async () => {
    const t = await team(), id = await lost(t, 400);
    await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: t.issueId, commentId: id, _paperclipWakeContext: { issueId: t.issueId, wakeCommentIds: [id] } } });
    for (const seconds of [0, 65, 130]) await look(seconds);
    expect((await told(t)).map(row => row.step)).toEqual(["told"]);
  }, 60_000);

  it.each(["running", "cancelled"])("tells at once about a message that is held behind a Stop, while the stopped run reads %s", async status => {
    const t = await team(), id = await lost(t, 61), work = await turn(t, 600);
    await db.update(heartbeatRuns).set({ status, ...(status === "running" ? {} : { finishedAt: new Date(Date.now() - 100_000) }), resultJson: { personStop: { requestedAt: new Date(Date.now() - 120_000).toISOString(), userId: person } } }).where(eq(heartbeatRuns.id, work.runId));
    await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: t.issueId, commentId: id, executionWait: { reason: "workspace_repair_required", message: "The computer hasn't confirmed the Stop. Your message is saved." }, _paperclipWakeContext: { issueId: t.issueId, wakeCommentIds: [id] } } });
    await look(0);
    expect(await told(t)).toMatchObject([{ messageId: id, step: "told", askedAgain: false }]);
  }, 60_000);

  it("goes on with a look back that was cut off, and says so in the log", async () => {
    const t = await team(), recent = await lost(t, 600), older = await lost(t, 5 * 3_600);
    let parts = 0;
    const cut = new Proxy(db, { get(target, name) {
      const value = Reflect.get(target, name);
      if (typeof value !== "function") return value;
      // The third hour takes too long, once.
      return name !== "transaction" ? value.bind(target) : (run: (tx: { execute: (query: never) => Promise<unknown> }) => Promise<unknown>) => target.transaction(tx => run(new Proxy(tx, { get(inner, key) {
        const own = Reflect.get(inner, key);
        if (key !== "execute" || typeof own !== "function") return typeof own === "function" ? own.bind(inner) : own;
        return async (query: never) => {
          if (JSON.stringify(query, (_key, part) => part?.constructor?.name === "PgTable" ? undefined : part?.table ? undefined : part).includes("statement_timeout") && ++parts === 3) {
            await inner.execute(sql`select set_config('statement_timeout', '20', true)`);
            return inner.execute(sql`select pg_sleep(1)`);
          }
          return inner.execute(query);
        };
      } }) as never));
    } });
    const warn = vi.spyOn(logger, "warn"), service = alarmModule?.personMessageAlarm(cut as never, alarm() as never);
    try {
      const { nextAt } = await look(0, service);
      expect((await acted(t)).map(row => row.messageId)).toEqual([recent]);
      expect(nextAt! - Date.now()).toBeLessThanOrEqual(15_000);
      const said = warn.mock.calls.find(call => String(call[1]).includes("look back"));
      expect((said?.[0] as unknown as { left: unknown[] }).left).toHaveLength(23);
      await look(15, service);
      expect((await acted(t)).map(row => row.messageId).sort()).toEqual([recent, older].sort());
      expect(warn.mock.calls.filter(call => String(call[1]).includes("look back"))).toHaveLength(1);
    } finally { warn.mockRestore(); }
  }, 60_000);

  it.each([["and the second press counts", 30, 0], ["with only the first press known", null, 1], ["after the last press", 80, 1]] as const)("a message between two presses of Stop on the same turn: %s", async (_name, last, rings) => {
    const t = await team(), work = await turn(t, 600), id = await lost(t, 70), press = (ago: number) => new Date(Date.now() - ago * 1000).toISOString();
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(), resultJson: { personStop: { requestedAt: press(120), ...(last ? { lastPressedAt: press(last) } : {}), userId: person } } }).where(eq(heartbeatRuns.id, work.runId));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, t.issueId));
    await look(0);
    await sweep(t);
    expect({ acted: (await acted(t)).length, starts: await starts(t, id) }).toEqual({ acted: rings, starts: rings });
  }, 60_000);

  it.each(["message", "answer"])("brings a %s to the next agent when the task changes hands after HQ has asked for its start again", async kind => {
    const t = await team(), nextId = randomUUID();
    await db.insert(agents).values({ id: nextId, companyId: t.companyId, name: "Next", role: "engineer", status: "idle", adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, reportsTo: t.leadId });
    await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: nextId, status: "running" });
    const id = kind === "message" ? await losing(() => page(t).write("Please count them again.")) : await card(t, "request_decision_view", { html: "<p>Boxes</p>" });
    if (kind === "answer") await losing(() => page(t).decide(id));
    const service = alarmModule?.personMessageAlarm(db, alarm() as never);
    await look(61, service);
    await sweep(t);
    expect(await acted(t)).toMatchObject([{ messageId: id, askedAgain: true }]);
    await page(t).assign(nextId);
    for (const [seconds, looker] of [[76, service], [91, service], [106, undefined]] as const) { await look(seconds, looker); await sweep(t); }
    const forNext = [...(await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.agentId, nextId), eq(heartbeatRuns.status, "queued")))),
      ...(await db.select({ context: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, nextId), eq(agentWakeupRequests.status, "deferred_issue_execution"))))]
      .filter(row => JSON.stringify(row.context).includes(id));
    expect(forNext).toHaveLength(1);
    const alarmStarts = (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.agentId, nextId)))).filter(wake => JSON.stringify(wake.payload).includes(id));
    expect(alarmStarts).toHaveLength(1);
  }, 60_000);

  it("knows that an answer held by somebody else's Stop lies in a start in line", async () => {
    const t = await team(), id = randomUUID(), at = new Date(Date.now() - 100_000), wakeId = randomUUID();
    await db.insert(issueThreadInteractions).values({ id, companyId: t.companyId, issueId: t.issueId, kind: "ask_user_questions", continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, status: "answered", resolvedByUserId: person, resolvedAt: at,
      payload: { version: 1, questions: [{ id: "q", prompt: "How many?", selectionMode: "text" }] } as never, result: { version: 1, answers: [{ questionId: "q", optionIds: [], otherText: "Six" }] } as never });
    const [run] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "queued", issueId: t.issueId, nativeIssueId: t.issueId, contextSnapshot: { issueId: t.issueId, wakeReason: "issue_commented", stopHeldAnswerIds: [id] } }).returning();
    await db.insert(issueQuestionResponseDeliveries).values({ companyId: t.companyId, issueId: t.issueId, interactionId: id, correlationId: `question-response:${id}`, payloadSha256: "0".repeat(64), status: "reserved", heldAt: at, answeringUserId: person, targetRunId: run!.id });
    await db.insert(agentWakeupRequests).values({ id: wakeId, companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person, idempotencyKey: `question-response:${id}`,
      payload: { issueId: t.issueId, interactionId: id, mutation: "interaction", interactionKind: "ask_user_questions", interactionStatus: "answered", executionWait: { reason: "person_stop_answer", trigger: null, message: "Your answer is saved. The agent gets it when you send a message or continue the task." } } });
    await look(0);
    expect(await told(t)).toEqual([]);
    expect(await acted(t)).toMatchObject([{ messageId: id, reason: expect.stringMatching(/^Its turn has been waiting for a free place since/) }]);
    // In line for longer than five minutes: that is told, as for any other start.
    await look(210);
    expect(await told(t)).toMatchObject([{ messageId: id, step: "told", reason: expect.stringMatching(/^Its turn has been waiting/) }]);
  }, 60_000);

  /** The company's own service account writes on the page like a person, but it's none. */
  const SERVICE = "service-account";
  const withService = async (t?: Team) => { t ??= await team(); await db.update(companies).set({ serviceAccountUserIds: [SERVICE] }).where(eq(companies.id, t.companyId)); return t; };
  it.each([["the service account", "everyday use", false], ["the service account", "the look back", false], ["a person", "everyday use", true], ["a person", "the look back", true]] as const)(
    "a message from %s that has been in line for six minutes, in %s: heard is %s", async (who, when, heard) => {
    const t = await withService(), service = alarmModule?.personMessageAlarm(db, alarm() as never);
    const id = await lost(t, when === "everyday use" ? 0 : 360, { authorUserId: who === "a person" ? person : SERVICE });
    await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: who === "a person" ? person : SERVICE,
      payload: { issueId: t.issueId, commentId: id, _paperclipWakeContext: { issueId: t.issueId, wakeCommentIds: [id] } } });
    for (const seconds of when === "everyday use" ? [1, 61, 180, 360] : [0]) await look(seconds, service);
    expect({ told: (await told(t)).map(row => row.messageId), rows: (await rows(t, "waiting")).length, tasks: (await leadTasks(t)).length }).toEqual(heard ? { told: [id], rows: 2, tasks: 1 } : { told: [], rows: 0, tasks: 0 });
  }, 60_000);

  it.each([["the service account", 0], ["a person", 2]] as const)("counts the answers that %s gives on cards, whole or item by item: %s", async (who, count) => {
    const t = await withService(), by = who === "a person" ? person : SERVICE, at = new Date(Date.now() - 90_000);
    await db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "request_confirmation", continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, status: "accepted", resolvedByUserId: by, resolvedAt: at,
      payload: { version: 1, prompt: "Shall I?" } as never });
    await db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "request_item_verdicts", continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, status: "pending",
      payload: { version: 1, prompt: "Which?", items: [{ id: "a", label: "A" }, { id: "b", label: "B" }] } as never,
      result: { version: 1, outcome: "resolved", complete: false, items: [{ id: "a", verdict: "approve", resolvedByUserId: by, resolvedAt: at.toISOString() }] } as never });
    await look(0);
    expect((await acted(t)).length).toBe(count);
  }, 60_000);

  it("still counts a message from Slack that has no user, in a company with a service account", async () => {
    const t = await withService(), id = await lost(t, 61, { authorType: "system", authorUserId: null }), endpointId = randomUUID();
    await db.transaction(async tx => {
      await tx.execute(sql`set local session_replication_role = replica`);
      await tx.insert(chatEndpoints).values({ id: endpointId, companyId: t.companyId, connectionId: randomUUID(), provider: "slack", publicId: endpointId, assignedAgentId: t.agentId });
      await tx.insert(chatActions).values({ companyId: t.companyId, endpointId, kind: "inbound_wakeup", providerActionId: id, status: "issued", payload: { issueId: t.issueId, commentId: id, agentId: t.agentId } });
    });
    await look(0);
    expect((await acted(t)).map(row => row.messageId)).toEqual([id]);
  }, 60_000);

  it("takes the same login for a service account in one company and for a person in the other", async () => {
    const t = await withService(), u = await team();
    for (const each of [t, u]) await lost(each, 90, { authorUserId: SERVICE });
    await look(0);
    expect([(await acted(t)).length, (await acted(u)).length]).toEqual([0, 1]);
  }, 60_000);

  it("looks back on every server, whichever of them leads the others", async () => {
    const t = await team(), id = await lost(t, 600), own = currentControllerBootId();
    const peer = Array.from({ length: 200 }, () => randomUUID()).find(bootId => selectSingletonLeaderBootId([{ bootId: own, epoch: 1 }, { bootId, epoch: 2 }], "person_message_lookback") === bootId)!;
    await db.insert(controllerInstances).values([own, peer].map(bootId => ({ bootId, processSpace: "test", pid: 1, leaseExpiresAt: new Date(Date.now() + 600_000) }))).onConflictDoNothing();
    try {
      // Two that start at the same moment save each step once.
      await Promise.all([look(0), look(0)]);
      expect({ acted: (await acted(t)).map(row => row.messageId), starts: await starts(t, id) }).toEqual({ acted: [id], starts: 1 });
    } finally { await db.delete(controllerInstances); }
  }, 60_000);

  it("rings for a message on a finished task that nobody has answered, also when an agent has written something there since", async () => {
    const t = await team(), id = await lost(t, 600);
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, t.issueId));
    await change(t, "done", "agent", t.agentId, 20);
    await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: t.leadId, body: "Something else." });
    await look(0);
    expect((await acted(t)).map(row => row.messageId)).toEqual([id]);
  }, 60_000);

  it.each(["the end of a pause", "the end of a turn", "the task's first agent"])("doesn't lose %s that comes while a look is running", async what => {
    const t = await team(), had = what === "the end of a turn" ? await begun(t, 90) : null, id = had?.id ?? await lost(t, 90), control = issueTreeControlService(db);
    const [hold] = what !== "the end of a pause" ? [] : await db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", createdByActorType: "user", createdByUserId: person }).returning();
    if (what.includes("first agent")) await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, t.issueId));
    // The first look has read the message, and is held up at the next hour of its look back.
    let go = () => {}, reached = () => {}, first = true;
    const gate = new Promise<void>(resolve => { go = resolve; }), there = new Promise<void>(resolve => { reached = resolve; });
    // The look asks on a connection of its own: the one that was put back last.
    const own = await withDedicatedDbConnection(db, async on => on), real = own.transaction.bind(own);
    const spy = vi.spyOn(own, "transaction").mockImplementation((async (run: never, ...rest: never[]) => {
      if (first && String(run).includes("statement_timeout")) { first = false; reached(); await gate; }
      return real(run, ...rest);
    }) as never);
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { throw error; } });
    const worker = alarmModule?.registerPersonMessageAlarmWork(db, coordinator, alarm() as never, () => true);
    try {
      if (worker) await there;
      if (hold) await control.releaseHold(t.companyId, t.issueId, hold.id, { actor: { actorType: "user", actorId: person, userId: person } as never });
      else if (had) { await fails(t, had.runId, 0); await db.transaction(tx => notifyQueuedRunDispatch(tx, { companyId: t.companyId, agentId: t.agentId })); }
      else await losing(() => page(t).assign(t.agentId));
      go();
      await worker?.ready;
      // It looks once more by itself, and has the minute of that message before it.
      await expect.poll(() => coordinator.nextWakeAt() === null ? null : coordinator.nextWakeAt()! - Date.now() <= 60_000, { interval: 50, timeout: 5_000 }).toBe(true);
      expect(await rows(t, "waiting")).toEqual([]);
      expect(id).toBeTruthy();
    } finally { go(); spy.mockRestore(); await coordinator.stop(); }
  }, 60_000);

  /** A turn that had accepted the message, and a person's Stop on its run, as the server records it (cancellationResultJson). */
  async function stoppedRun(t: Team, id: string | null, stop: { ago: number; status?: "cancelled" | "failed"; finishedAgo?: number; by?: string | null; reason?: string; /** Its marks before the cancel. */ result?: Record<string, unknown>; /** All its marks, instead of a cancel's own. */ mark?: Record<string, unknown> }) {
    const work = await turn(t, 600), pressedAt = new Date(Date.now() - stop.ago * 1000), marks: Record<string, unknown> = stop.mark ?? { cancelledByActorType: "user", cancelledByUserId: stop.by === undefined ? person : stop.by, ...stop.result };
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, work.runId)),
      // Recorded at the press, whatever the run's end reads later.
      recorded = (stop.mark && !stop.reason ? {} : { cancellation: requestedRunCancellation(marks, stop.reason ?? "Cancelled by a user") }) as { cancellation?: Record<string, unknown> };
    await db.update(heartbeatRuns).set({ status: stop.status ?? "cancelled", errorCode: "cancelled", finishedAt: new Date(Date.now() - (stop.finishedAgo ?? stop.ago - 5) * 1000), resultJson: { ...marks, ...recorded, ...(recorded.cancellation ? { cancellation: { ...recorded.cancellation, recordedAt: pressedAt.toISOString() } } : {}),
      ...(id ? { queuedSteeringAcknowledgements: { [id]: { status: "acknowledged", turnId: "turn-1", acknowledgedAt: new Date(pressedAt.getTime() - 20_000).toISOString(), afterEventSeq: 3 } } } : {}) } }).where(eq(heartbeatRuns.id, work.runId));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, t.issueId));
    await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running" });
    return work.runId;
  }
  const heardOf = async (t: Team, id: string) => ({ acted: (await acted(t)).filter(row => row.messageId === id).length, starts: await starts(t, id) });

  it.each(["the run", "the run, which then reads failed", "a start that waits in line", "a planned next try", "the run, through Slack", "a turn at work on another server", "a turn at work", "a turn that had failed, before the next try", "the run, with the word stop in a chat", "the person's own Retry"])(
    "starts nothing again after a person's own Stop on %s, and hears what she writes afterwards", async what => {
    const t = await team(), id = await lost(t, 200);
    if (what.includes("line") || what.includes("next try")) {
      const context = { issueId: t.issueId, taskId: t.issueId, wakeCommentId: id, wakeCommentIds: [id] }, [wake] = await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented",
        status: "queued", requestedByActorType: "user", requestedByActorId: person, payload: { issueId: t.issueId, commentId: id } }).returning();
      const status = what.includes("line") ? "queued" : "scheduled_retry";
      const [run] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status, issueId: t.issueId, nativeIssueId: t.issueId, wakeupRequestId: wake!.id, contextSnapshot: context,
        ...(status === "scheduled_retry" ? { scheduledRetryAt: new Date(Date.now() + 600_000), scheduledRetryAttempt: 1, scheduledRetryReason: "transient_failure" } : {}) }).returning();
      // The call that the page's Stop makes (routes/agents.ts).
      await heartbeatService(db).cancelRun(run!.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: person } });
      expect((await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id)))[0]!.status).toBe("cancelled");
    } else if (what.includes("Retry")) {
      const runId = await stoppedRun(t, id, { ago: 100, status: "failed", by: null, result: { cancelledByActorType: undefined, cancelledByUserId: undefined } });
      await db.update(heartbeatRuns).set({ resultJson: { retirementRetryStop: { requestedAt: new Date(Date.now() - 100_000).toISOString(), userId: person } } }).where(eq(heartbeatRuns.id, runId));
    } else if (what === "a turn at work" || what.includes("had failed")) await stoppedRun(t, id, { ago: 100, status: what === "a turn at work" ? "cancelled" : "failed",
      mark: { personStop: { requestedAt: new Date(Date.now() - 100_000).toISOString(), userId: person } } });
    else if (what.includes("the word stop")) await stoppedRun(t, id, { ago: 100, reason: "Stopped from iMessage", mark: {} });
    else await stoppedRun(t, id, { ago: 100, status: what.includes("reads failed") ? "failed" : "cancelled", ...(what.includes("Slack") ? { by: null } : {}),
      ...(what.includes("another server") ? { reason: "Cancelled by a board operator", result: { cancelledByActorType: "board" } } : {}) });
    const later = what.includes("line") || what.includes("next try") ? null : await lost(t, 70);
    for (const seconds of [0, 20, 700]) await look(seconds);
    await sweep(t);
    expect(await heardOf(t, id)).toEqual({ acted: 0, starts: 0 });
    if (later) expect(await heardOf(t, later)).toEqual({ acted: 1, starts: 1 });
  }, 60_000);

  it.each([["somebody else stopped the run, by HQ's list of every press", { by: "somebody-else", result: { personStop: { requestedAt: new Date().toISOString(), userId: "somebody-else", byUser: { "somebody-else": new Date().toISOString() } } } }], ["she sent it at once, which breaks off the turn before", { result: { queuedCommentInterruptQueueId: "00000000-0000-4000-8000-000000000001", operatorInterrupted: true } }],
    ["another message interrupted the turn", { result: { operatorInterrupted: true } }], ["the task was changed", { result: { issueMutationStopId: "change-1" } }], ["a question was cancelled", { result: { cancelledInteractionId: "question-1" } }],
    ["a Stop found no turn, and its mark only holds what it gave back", { mark: { personStop: { requestedAt: new Date().toISOString(), userId: person, pending: [] } } }],
    ["the task was paused, and goes on", { reason: "Cancelled by a user's subtree pause" }], ["the task was paused in a turn at work, and goes on", { mark: { treeHoldTurnStop: { holdId: "hold-1" }, personStop: { requestedAt: new Date().toISOString(), userId: person } } }]] as const)(
    "still asks for a message's start when %s", async (_name, stop) => {
    const t = await team(), id = await lost(t, 200);
    await stoppedRun(t, id, { ago: 100, ...stop });
    await look(0);
    expect(await heardOf(t, id)).toEqual({ acted: 1, starts: 1 });
  }, 60_000);

  it.each([["she pressed again", person, 0], ["somebody else pressed again", "somebody-else", 1]] as const)("knows a press that came after the run had ended: %s", async (_name, lastUserId, heard) => {
    const t = await team(), at = Date.now() - 100_000;
    // The run ended 150 seconds ago, the message came 100 ago, and the last press within the same millisecond of the database's clock.
    await stoppedRun(t, null, { ago: 160, finishedAgo: 150, result: { personStop: { requestedAt: new Date(Date.now() - 160_000).toISOString(), userId: person, lastPressedAt: new Date(at).toISOString().replace("Z", "900Z"), lastUserId, byUser: { [lastUserId]: new Date(at).toISOString().replace("Z", "900Z") } } } });
    const id = await lost(t, 100);
    await db.execute(sql`update issue_comments set (created_at, updated_at) = (${new Date(at).toISOString().replace("Z", "400Z")}::timestamptz, ${new Date(at).toISOString().replace("Z", "400Z")}::timestamptz) where id = ${id}::uuid`);
    const after = await lost(t, 100);
    await db.execute(sql`update issue_comments set (created_at, updated_at) = (${new Date(at).toISOString().replace("Z", "950Z")}::timestamptz, ${new Date(at).toISOString().replace("Z", "950Z")}::timestamptz) where id = ${after}::uuid`);
    await look(0);
    expect([await heardOf(t, id), await heardOf(t, after)]).toEqual([{ acted: heard, starts: heard }, { acted: 1, starts: 1 }]);
  }, 60_000);

  /** A start that brought the message and failed `ago` seconds back, before the model's first step. */
  async function fellBefore(t: Team, sent: number, ago: number) {
    const had = await begun(t, sent);
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, had.runId));
    await fails(t, had.runId, ago, "sandbox_start_failed");
    // The agent's one place is taken, so that no start asks a provider.
    await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running" });
    return had;
  }
  /** HQ's own next try after it, as its planner writes it, due in so many seconds. */
  async function nextTry(runId: string, seconds: number) {
    const planned = await heartbeatService(db).scheduleBoundedRetry(runId, { random: () => 0 }) as { outcome: string; run: { id: string } };
    expect(planned, JSON.stringify(planned)).toMatchObject({ outcome: "scheduled" });
    await db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() + seconds * 1000) }).where(eq(heartbeatRuns.id, planned.run.id));
    return planned.run.id;
  }
  const chatOrTask = ["task", "chat"];

  it.each(chatOrTask)("tells nobody when one start failed and HQ's own next try answers (%s)", async where => {
    const t = await team({ chat: where === "chat" }), had = await fellBefore(t, 62, 1);
    // The first look comes between the start's fall and the planning of its next try.
    await look(0);
    expect(await told(t)).toEqual([]);
    const planned = await nextTry(had.runId, 60);
    for (const seconds of [15, 60, 120]) await look(seconds);
    expect([(await acted(t)).length, await told(t)]).toEqual([1, []]);
    await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", startedAt: new Date() }).where(eq(heartbeatRuns.id, planned));
    for (const [seq, eventType, itemId, kind] of [[1, "turn.started"], [2, "item.started", "turn-1:input:opening", "userMessage"], [3, "item.started", "turn-1:m1:b0", "reasoning"]] as const)
      await db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: planned, agentId: t.agentId, seq, eventType, sourceEventId: `${planned}:${seq}`, payload: { prpEvent: { turnId: "turn-1", ...(itemId ? { itemId } : {}), payload: { ...(kind ? { kind } : {}) } } } });
    for (const seconds of [135, 400, 700]) await look(seconds);
    expect([(await rows(t, "received")).length, await told(t), await leadTasks(t)]).toEqual([1, [], []]);
  }, 60_000);

  it.each(chatOrTask)("tells somebody at minute five when every start fails, and in a chat at minute ten (%s)", async where => {
    const t = await team({ chat: where === "chat" }), had = await fellBefore(t, 62, 40), second = await nextTry(had.runId, 30);
    for (const seconds of [0, 45]) await look(seconds);
    await db.update(heartbeatRuns).set({ status: "failed", runtimeMode: "native", nativeIssueId: t.issueId, errorCode: "sandbox_start_failed", finishedAt: new Date(), startedAt: new Date() }).where(eq(heartbeatRuns.id, second));
    await db.insert(nativeRunFinalizations).values({ runId: second, companyId: t.companyId, issueId: t.issueId, phase: "executing", controllerBootId: currentControllerBootId(), controllerGeneration: 0, leaseExpiresAt: new Date(Date.now() + 600_000) });
    await nextTry(second, 150);
    for (const seconds of [60, 120, 230]) await look(seconds);
    expect([(await acted(t)).length, await told(t)]).toEqual([1, []]);
    if (where === "chat") {
      for (const seconds of [240, 500]) await look(seconds);
      expect(await told(t)).toEqual([]);
    }
    await look(where === "chat" ? 540 : 240);
    expect(await told(t)).toMatchObject([{ messageId: had.id, step: "told", reason: expect.stringContaining("Its last start failed. The next one is planned for") }]);
  }, 60_000);

  it.each([["the next try is planned in an hour", 3600], ["no next try is planned", null]] as const)("tells somebody at once after a failed start when %s", async (_name, planned) => {
    const t = await team(), had = await fellBefore(t, 90, 40);
    if (planned) await nextTry(had.runId, planned);
    await look(0);
    expect(await told(t)).toMatchObject([{ messageId: had.id, step: "told" }]);
  }, 60_000);

  it("leaves a message to HQ's own restart after a pause of the task, and asks for it when that never came", async () => {
    for (const comes of [true, false]) {
      const t = await team(), id = await lost(t, 200), runId = await stoppedRun(t, id, { ago: 150, reason: "Cancelled by a user's subtree pause" });
      await db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "released", createdByActorType: "user", createdByUserId: person, releasedAt: new Date(Date.now() - 70_000) });
      // What Resume saves for the run that the pause has broken off (issue-tree-resume.ts).
      if (comes) await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "queued", issueId: t.issueId, nativeIssueId: t.issueId, contextSnapshot: { issueId: t.issueId, wakeReason: "issue_tree_resumed", source: "issue.tree_resume", interruptedRunId: runId } });
      await look(0);
      expect([comes, await starts(t, id)]).toEqual([comes, comes ? 0 : 1]);
    }
  }, 60_000);

  /** What HQ writes when a start has failed: its next try stands there and is no planned run yet (issue_recovery_actions). */
  const entry = (t: Team, runId: string, check?: { kind: string; seconds: number | null }) => db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog", cause: "runner_ingress_startup_failed",
    fingerprint: `native-workspace:${runId}`, ownerType: "system", returnOwnerAgentId: t.agentId, status: "active", nextAction: "Paperclip continues by itself.", evidence: { runId, ...(check ? { freshContinuationCheck: { kind: check.kind, reason: null, checks: 1, checkedAt: Date.now(), nextCheckAt: check.seconds === null ? null : Date.now() + check.seconds * 1000 } } : {}) } });

  it.each(["not looked at yet", "looked at again before minute five"].flatMap(how => chatOrTask.map(where => [how, where] as const)))("tells nobody before minute five, in a chat before minute ten, while HQ's own next try stands only in its list: %s (%s)", async (how, where) => {
    const t = await team({ chat: where === "chat" }), had = await fellBefore(t, 90, 40);
    await entry(t, had.runId, how.startsWith("not") ? undefined : { kind: "exact_recovery_pending", seconds: 30 });
    for (const seconds of [0, 15, 120, 200]) { await look(seconds); await sweep(t); }
    expect([(await acted(t)).length, await told(t)]).toEqual([1, []]);
    if (where === "chat") {
      for (const seconds of [212, 470]) await look(seconds);
      expect([await told(t), await starts(t, had.id)]).toEqual([[], 0]);
    }
    await look(where === "chat" ? 512 : 212);
    expect(await told(t)).toMatchObject([{ messageId: had.id, step: "told", reason: expect.any(String) }]);
  }, 60_000);

  it.each([["HQ waits 46 minutes", { kind: "backoff", seconds: 2760 }], ["the entry waits for a person", { kind: "person_owned", seconds: 60 }], ["HQ tries no more", { kind: "backoff", seconds: null }]] as const)("tells somebody at once after a failed start when %s", async (_name, check) => {
    const t = await team(), had = await fellBefore(t, 90, 40);
    await entry(t, had.runId, check);
    await look(0);
    expect(await told(t)).toMatchObject([{ messageId: had.id, step: "told" }]);
  }, 60_000);

  it.each([["was given back", {}, 0], ["was given back by a press that found no turn", { pending: [] }, 0], ["was given back, and its text was changed since", {}, 1],
    ["was given back, and the first presser wrote it and changed it since", {}, 1], ["belongs to a pause of the task", { pause: true }, 1], ["wasn't given back", { returned: false }, 1]] as const)(
    "after Stops by two people in turns: a message that %s", async (what, mark, heard) => {
    const t = await team(), first = what.includes("first presser"), id = await lost(t, 100, { authorUserId: first ? person : "other-person" }), at = (ago: number) => new Date(Date.now() - ago * 1000).toISOString();
    // She pressed, the other one pressed, she pressed again: the run keeps the first press and the last one, and the ids that went back.
    await stoppedRun(t, null, { ago: 130, finishedAgo: 120, result: { personStop: { requestedAt: at(130), userId: person, lastPressedAt: at(85), lastUserId: person, byUser: { [person]: at(85) }, ...("pending" in mark ? { pending: mark.pending } : {}),
      returned: "returned" in mark ? [] : [id], returnedSentAt: { [id]: at(100) } }, ...("pause" in mark ? { treeHoldTurnStop: { holdId: "hold-1" } } : {}) } });
    if (what.includes("changed")) await db.update(issueComments).set({ body: "How many green ones?", updatedAt: new Date(Date.now() - 75_000) }).where(eq(issueComments.id, id));
    const later = await lost(t, 70, { authorUserId: "other-person" });
    await look(0);
    await sweep(t);
    expect([await heardOf(t, id), await heardOf(t, later)]).toEqual([{ acted: heard, starts: heard }, { acted: 1, starts: 1 }]);
  }, 60_000);

  /** A linked person types /stop in the chat that is bound to the task: the server's own step, with the real cancel. */
  async function typedStop(t: Team, userId: string, beforeTimestamp?: Date) {
    const applicationId = randomUUID(), connectionId = randomUUID(), conversationId = randomUUID();
    await db.insert(toolApplications).values({ id: applicationId, companyId: t.companyId, name: "Slack", type: "rest_api" });
    await db.insert(toolConnections).values({ id: connectionId, companyId: t.companyId, applicationId, name: "Slack", uid: connectionId, connectionPurpose: "channel", transport: "chat_sdk" });
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId: t.companyId, connectionId, assignedAgentId: t.agentId, provider: "slack", publicId: connectionId, status: "active" }).returning();
    await db.insert(chatConversations).values({ id: conversationId, companyId: t.companyId, endpointId: endpoint!.id, issueId: t.issueId, externalConversationId: "chat-1", externalThreadId: "slack:chat-1", externalLabel: "DM", isDirectMessage: true, state: "active" });
    return stopActiveConversationWork(db, { endpoint: endpoint!, conversationId, issueId: t.issueId, principalId: "principal", beforeTimestamp, lockCurrentPrincipalAuthorization: async () => ({ allowed: true, userId }), heartbeat: heartbeatService(db) });
  }

  it.each(["a run", "starts that have no run yet", "starts that have no run yet, and then the text was changed"])("after one person's typed /stop still hears another person's earlier message, and starts nothing again for the one who stopped: %s", async what => {
    const t = await team(), own = await lost(t, 100), other = await lost(t, 90, { authorUserId: "other-person" });
    if (what === "a run") await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "queued", issueId: t.issueId, contextSnapshot: { issueId: t.issueId, wakeCommentId: own, wakeCommentIds: [own] } });
    else await db.insert(agentWakeupRequests).values([own, other].map(id => ({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution",
      requestedByActorType: "user", requestedByActorId: id === own ? person : "other-person", payload: { issueId: t.issueId, commentId: id } })));
    expect(await typedStop(t, person)).toMatchObject({ authorized: true, stoppedRuns: what === "a run" ? 1 : 0, cancelledWakeups: what === "a run" ? 0 : 2 });
    const changed = what.endsWith("changed"), after = await lost(t, 0);
    if (changed) await db.update(issueComments).set({ body: "How many green ones?", updatedAt: new Date() }).where(eq(issueComments.id, own));
    for (const seconds of [0, 65, 400]) await look(seconds);
    await sweep(t);
    expect([await heardOf(t, own), await heardOf(t, other), await heardOf(t, after)]).toEqual([changed ? { acted: 1, starts: 1 } : { acted: 0, starts: 0 }, { acted: 1, starts: 1 }, { acted: 1, starts: 1 }]);
  }, 60_000);

  it("knows a typed /stop also on a turn that then reads failed, because its files couldn't be saved", async () => {
    const t = await team(), own = await lost(t, 200), other = await lost(t, 190, { authorUserId: "other-person" }), work = await turn(t, 600);
    // What the stop and the native cancel have written on the run while it still closes (stop.ts, run-control.ts).
    await db.update(heartbeatRuns).set({ resultJson: { stoppedInChatByUserId: person, cancellation: requestedRunCancellation({}, "Stopped from chat"),
      nativeCancellation: { schema: "paperclip.native-cancellation.v1", scope: "run", reasonCode: "cancellation_run_only", runId: work.runId, companyId: t.companyId, issueId: t.issueId } } }).where(eq(heartbeatRuns.id, work.runId));
    await createHeartbeatLifecycle(db, {} as Parameters<typeof createHeartbeatLifecycle>[1]).setRunStatusIfRunning(work.runId, "failed", { errorCode: "workspace_sync_failed", finishedAt: new Date(), resultJson: { summary: "Not saved." } }).catch(() => null);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, work.runId)))[0]!.status).toBe("failed");
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, t.issueId));
    await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running" });
    await look(0);
    expect([(await heardOf(t, own)).acted, (await heardOf(t, other)).acted]).toEqual([0, 1]);
  }, 60_000);

  it.each([["five", 300], ["ten, once its turn has begun", 600]] as const)("looks again right at minute %s, when somebody has to be told", async (_name, due) => {
    const t = await team(), had = due === 300 ? await fellBefore(t, 90, 40) : await begun(t, 90);
    if (due === 300) await nextTry(had.runId, 30); else await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, had.runId));
    const [sent] = await db.select({ at: issueComments.createdAt }).from(issueComments).where(eq(issueComments.id, had.id));
    await look(0);
    const next = await look((sent!.at.getTime() - Date.now()) / 1000 + due - 1);
    expect([await told(t), next!.nextAt]).toEqual([[], sent!.at.getTime() + due * 1000]);
    await look((next!.nextAt! - Date.now()) / 1000);
    expect(await told(t)).toMatchObject([{ messageId: had.id, step: "told" }]);
  }, 60_000);

  // SMA-36773: before, such a message stayed unheard while the other task was open, without a card or a word to anybody.
  it.each([["native_provider_process_crashed", true], ["native_predecessor_retirement_unproven", true], ["storage_unavailable", false], ["native_warm_owner_handover_timeout", false]] as const)(
    "on a task that waits for another open task, a start that failed (%s, HQ's own hold: %s): the lead gets one task", async (code, hold) => {
      const t = await team(), had = await begun(t, 300), blocker = randomUUID();
      await db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Live work", status: "in_progress", assigneeAgentId: t.leadId, responsibleUserId: person });
      await db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
      await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, t.issueId));
      await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, had.runId));
      await fails(t, had.runId, 120, code);
      if (hold) await db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation",
        fingerprint: `native-run:${had.runId}`, ownerType: "system", returnOwnerAgentId: t.agentId, status: "active", nextAction: "HQ looks at the failed start.", evidence: { runId: had.runId } });
      for (const seconds of [0, 65, 200, 330, 700]) { await look(seconds); await sweep(t); }
      const lead = await leadTasks(t);
      expect(lead).toHaveLength(1);
      expect(lead[0]!.description).not.toContain("How many are there");
      const again = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.issueId, t.issueId), eq(heartbeatRuns.status, "queued")))).length;
      // HQ's hold keeps the start back. Then the lead's word is all there is.
      expect(again, "a second start is in line although the other task is open").toBe(hold ? 0 : 1);
      expect((await db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status).toBe("blocked");
    }, 60_000);

  it("tells nobody of a message whose writer types /stop while the alarm is about to tell", async () => {
    const t = await team(), id = await lost(t, 540);
    await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: t.issueId, commentId: id, executionWait: { reason: "operator_gate", message: "It waits." } } });
    let release = () => {}, held = () => {};
    const isHeld = new Promise<void>(resolve => { held = resolve; }), released = new Promise<void>(resolve => { release = resolve; });
    // Another server writes for this company just now: the alarm has read the message and waits for its turn to write.
    const other = db.transaction(async tx => { await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`person-message-alarm:${t.companyId}`}, 0))`); held(); await released; });
    await isHeld;
    const looking = look(0);
    try {
      await expect.poll(async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_locks where locktype = 'advisory' and not granted`))[0]!.n, { interval: 20, timeout: 20_000 }).toBeGreaterThan(0);
      expect(await typedStop(t, person)).toMatchObject({ authorized: true, stoppedRuns: 0, cancelledWakeups: 1 });
    } finally { release(); await other; }
    await looking;
    for (const seconds of [15, 75]) await look(seconds);
    expect([await rows(t, "waiting"), await leadTasks(t), await starts(t, id)]).toEqual([[], [], 0]);
  }, 60_000);

  it.each([["before his own press", 115, 0], ["after his own press, and then she pressed again", 95, 1]] as const)("goes by the writer's own press when he changed a message that was given back: %s", async (_name, changedAgo, heard) => {
    const t = await team(), id = await lost(t, 125, { authorUserId: "other-person" }), at = (ago: number) => new Date(Date.now() - ago * 1000).toISOString();
    await stoppedRun(t, null, { ago: 140, finishedAgo: 130, result: { personStop: { requestedAt: at(140), userId: person, lastPressedAt: at(85), lastUserId: person, byUser: { [person]: at(85), "other-person": at(110) }, returned: [id], returnedSentAt: { [id]: at(125) } } } });
    await db.update(issueComments).set({ body: "How many green ones?", updatedAt: new Date(at(changedAgo)) }).where(eq(issueComments.id, id));
    await look(0);
    expect(await heardOf(t, id)).toEqual({ acted: heard, starts: heard });
  }, 60_000);

  it.each(["given back", "stopped with a typed /stop before it had a run"])("hears a message that was %s once its text is changed, also in an alarm that has seen it stopped", async how => {
    const t = await team(), id = await lost(t, 100), service = alarmModule?.personMessageAlarm(db, alarm());
    if (how === "given back") await stoppedRun(t, null, { ago: 90, result: { personStop: { requestedAt: new Date(Date.now() - 90_000).toISOString(), userId: person, returned: [id] } } });
    else {
      await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person, payload: { issueId: t.issueId, commentId: id } });
      await typedStop(t, person);
    }
    // Nothing of it is due: such a message alone never makes the alarm look.
    expect((await look(0, service))!.nextAt).toBeNull();
    expect(await heardOf(t, id)).toEqual({ acted: 0, starts: 0 });
    await db.update(issueComments).set({ body: "How many green ones?", updatedAt: new Date() }).where(eq(issueComments.id, id));
    for (const seconds of [65, 80]) await look(seconds, service);
    expect(await heardOf(t, id)).toEqual({ acted: 1, starts: 1 });
  }, 60_000);

  /** The chat's start that the alarm has asked for fails as well. */
  async function failsAgain(t: Team, id: string) {
    await sweep(t);
    const runs = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.issueId, t.issueId), eq(heartbeatRuns.status, "queued")))).filter(run => JSON.stringify(run.contextSnapshot).includes(id));
    expect(runs).toHaveLength(1);
    await fails(t, runs[0]!.id, 40, "sandbox_start_failed");
    await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, runs[0]!.wakeupRequestId!));
    return runs[0]!;
  }
  /** The agent who was told writes in the chat, from a run of the alarm's own task. */
  async function answersFrom(t: Team, taskId: string, by: string = t.agentId, startedAgo = 0) {
    const at = new Date(Date.now() - startedAgo * 1000), [run] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: by, status: "succeeded", runtimeMode: "native", issueId: taskId, nativeIssueId: taskId, createdAt: at, startedAt: at, finishedAt: new Date(), contextSnapshot: { issueId: taskId } }).returning();
    await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: by, createdByRunId: run!.id, body: "There are twelve." });
  }
  /** The starts that this task of the alarm has had. */
  const startsOn = async (t: Team, taskId: string) => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, t.companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${taskId}`))).length;
  /** The agent's turn on the alarm's task writes in the person's chat with HQ's own tool. */
  async function writesInChat(t: Team, taskId: string, body = "There are twelve.") {
    const run = await worksOn(t, taskId);
    return says(t, run.id, body).finally(() => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id)));
  }
  const says = (t: Team, runId: string, body = "There are twelve.") => sendAgentChatMessage(db, { companyId: t.companyId, agentId: t.agentId, runId }, { body, idempotencyKey: `answer-${runId}-${body}` });
  /** The agent's turn on the alarm's task, at work. */
  async function worksOn(t: Team, taskId: string) {
    const [task] = await db.select().from(issues).where(eq(issues.id, taskId)), now = new Date();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", runtimeMode: "native", issueId: taskId, nativeIssueId: taskId, responsibleUserId: task!.responsibleUserId, createdAt: now, startedAt: now, contextSnapshot: { issueId: taskId } }).returning();
    await db.update(issues).set({ status: "in_progress", executionRunId: run!.id }).where(eq(issues.id, taskId));
    return run!;
  }
  /** A chat whose agent has no lead and has been told of a message, after two failed starts. */
  async function toldInChat() {
    const t = await team({ chat: true }), had = await fellBefore(t, 90, 40);
    await db.update(agents).set({ reportsTo: null }).where(eq(agents.id, t.agentId));
    await look(0);
    await failsAgain(t, had.id);
    await look(45);
    const [task] = await leadTasks(t);
    return { t, id: had.id, taskId: task!.id };
  }
  /** Another start of the chat for these messages, at work but before its first turn, or still waiting. */
  const chatStart = async (t: Team, ids: string[], status = "running", result?: Record<string, unknown>) => (await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status, runtimeMode: "native", issueId: t.issueId, nativeIssueId: t.issueId, responsibleUserId: person,
    ...(status === "running" ? { startedAt: new Date() } : {}), ...(result ? { resultJson: result } : {}), contextSnapshot: { issueId: t.issueId, conversationSessionGeneration: 0, wakeReason: "issue_recovery_action_restored", wakeCommentId: ids.at(-1), wakeCommentIds: ids } }).returning())[0]!;
  /** As the executor reserves the first turn (native-session-executor.ts): the task, then the run, then this. */
  const reserves = (t: Team, runId: string) => db.transaction(async tx => {
    await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, t.issueId)).for("update");
    const [run] = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).for("update");
    if (await withdrawAnsweredStart(tx as never, run!)) return false;
    await tx.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"firstTurnDispatchCommitted":true}'::jsonb` }).where(eq(heartbeatRuns.id, runId));
    return true;
  });
  const repliesIn = async (t: Team) => (await db.select().from(issueComments).where(and(eq(issueComments.issueId, t.issueId), eq(issueComments.authorType, "agent")))).length;
  const owes = async (t: Team, id: string) => (await unansweredHandedInputs(db, t.companyId, t.issueId, [id])).length;

  it.each(["with a lead", "without a lead"])("in a chat, starts a message again by itself after its start failed, and tells one time when that failed, too (%s)", async who => {
    const t = await team({ chat: true }), had = await fellBefore(t, 90, 40);
    if (who === "without a lead") await db.update(agents).set({ reportsTo: null }).where(eq(agents.id, t.agentId));
    for (const seconds of [0, 15, 30, 215, 280]) await look(seconds);
    // The message's own start, once, in the same conversation, and not a word to anybody while it's on its way.
    expect([await starts(t, had.id), await told(t), await leadTasks(t)]).toEqual([1, [], []]);
    const again = await failsAgain(t, had.id);
    expect(again.contextSnapshot).toMatchObject({ issueId: t.issueId, wakeCommentId: had.id, wakeCommentIds: [had.id] });
    expect(again.contextSnapshot?.forceFreshSession ?? false).toBe(false);
    for (const seconds of [45, 60, 120, 400]) { await look(seconds); await sweep(t); }
    const tasks = (await leadTasks(t)).sort((x, y) => x.createdAt.getTime() - y.createdAt.getTime());
    // He himself hears it first. The second word goes to his lead; without one it's only a line on that same task and starts nobody.
    expect([await starts(t, had.id), (await told(t)).map(row => row.step), tasks.map(task => task.assigneeAgentId)]).toEqual([0, ["told", "couldnt"], who === "without a lead" ? [t.agentId] : [t.agentId, t.leadId]]);
    for (const task of tasks) expect(await startsOn(t, task.id)).toBe(1);
    // His answer settles the message, also when his task is closed by then.
    expect(await owes(t, had.id)).toBe(1);
    await writesInChat(t, tasks[0]!.id);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, tasks[0]!.id));
    for (const seconds of [500, 700]) await look(seconds);
    expect([await owes(t, had.id), (await told(t)).length, (await leadTasks(t)).length]).toEqual([0, 2, tasks.length]);
    // What the person writes next comes alone: the old message isn't taken along as unheard.
    await db.update(heartbeatRuns).set({ issueId: t.issueId, responsibleUserId: person, runtimeMode: "native", nativeIssueId: t.issueId }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.status, "failed")));
    const later = await lost(t, 0), [chat] = await db.select().from(issues).where(eq(issues.id, t.issueId)), context = { issueId: t.issueId, wakeReason: "issue_commented", wakeCommentId: later, wakeCommentIds: [later] };
    const [next] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", issueId: t.issueId, nativeIssueId: t.issueId, responsibleUserId: person, contextSnapshot: context }).returning();
    expect(await withUnheardMessages(db, chat!, next!, context)).toBeNull();
  }, 60_000);

  it("in a chat, takes only the answer of the one who was told, from the alarm's own task and after he was told, for the message's own", async () => {
    const t = await team({ chat: true }), had = await fellBefore(t, 90, 40), other = randomUUID();
    await db.insert(issues).values({ id: other, companyId: t.companyId, title: "Other work", status: "in_progress", assigneeAgentId: t.agentId, responsibleUserId: person });
    await look(0);
    await failsAgain(t, had.id);
    await look(45);
    const [task] = await leadTasks(t);
    await answersFrom(t, other);
    await answersFrom(t, task!.id, t.leadId);
    // This run was at work already when he was told: its words are about something else.
    await answersFrom(t, task!.id, t.agentId, 30);
    expect(await owes(t, had.id)).toBe(1);
    await answersFrom(t, task!.id);
    expect(await owes(t, had.id)).toBe(0);
    // A message he hasn't been told of stays open.
    const next = await lost(t, 0);
    expect(await owes(t, next)).toBe(1);
  }, 60_000);

  it("in a chat, starts nothing again after a person's Stop on the start that had failed or on the one asked for", async () => {
    for (const when of ["before", "after"]) {
      const t = await team({ chat: true }), had = await fellBefore(t, 90, 40);
      const stops = (runId: string) => db.update(heartbeatRuns).set({ resultJson: { personStop: { requestedAt: new Date().toISOString(), userId: person } } }).where(eq(heartbeatRuns.id, runId));
      if (when === "before") await stops(had.runId);
      else { await look(0); await stops((await failsAgain(t, had.id)).id); }
      for (const seconds of [45, 120, 400]) { await look(seconds); await sweep(t); }
      expect([when, await starts(t, had.id), await told(t)]).toEqual([when, 0, []]);
    }
  }, 60_000);

  it("in a chat, starts a message again once, also when several servers look at the same moment", async () => {
    const t = await team({ chat: true }), had = await fellBefore(t, 90, 40);
    await Promise.all(Array.from({ length: 4 }, () => look(0)));
    await sweep(t);
    expect([await starts(t, had.id), await told(t)]).toEqual([1, []]);
  }, 60_000);

  it("asks its question on no connection of the server's own pool", async () => {
    const t = await team(), id = await lost(t, 400), asked: string[] = [];
    const pool = createDb(database.connectionString), client = pool.$client, unsafe = client.unsafe.bind(client);
    client.unsafe = ((text: string, ...rest: unknown[]) => { asked.push(text); return (unsafe as (...all: unknown[]) => unknown)(text, ...rest); }) as typeof client.unsafe;
    const begin = client.begin.bind(client);
    client.begin = ((...all: unknown[]) => { const run = all.pop() as (tx: Record<string, unknown>) => unknown; return (begin as (...rest: unknown[]) => unknown)(...all, (tx: { unsafe: (...rest: unknown[]) => unknown }) => {
      const inner = tx.unsafe.bind(tx); tx.unsafe = (text: unknown, ...rest: unknown[]) => { asked.push(String(text)); return inner(text, ...rest); }; return run(tx as never); }); }) as typeof client.begin;
    try {
      await alarmModule!.personMessageAlarm(pool, alarm()).look();
      expect([await starts(t, id), (await told(t)).length]).toEqual([1, 1]);
      expect(asked.length).toBeGreaterThan(5);
      expect(asked.filter(text => text.includes("with m as materialized"))).toEqual([]);
    } finally { await client.end({ timeout: 1 }); }
  }, 60_000);

  it("in a chat, takes out every other start for a message once the agent has answered it, and leaves the other messages theirs", async () => {
    const { t, id, taskId } = await toldInChat(), other = await lost(t, 0);
    const wake = async (ids: string[], payload: Record<string, unknown> = {}) => (await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "on_demand", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: t.issueId, commentId: ids.at(-1), ...payload, _paperclipWakeContext: { issueId: t.issueId, wakeCommentIds: ids } } }).returning())[0]!.id;
    const alone = await wake([id]), kept = await wake([id], { preDispatchInputOnly: true }), both = await wake([id, other]), planned = await chatStart(t, [id], "scheduled_retry"), queued = await chatStart(t, [id], "queued"), mixed = await chatStart(t, [id, other], "queued");
    expect(await writesInChat(t, taskId)).toMatchObject({ conversationId: t.issueId });
    const wakes = new Map((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, t.companyId))).map(row => [row.id, row])), runs = new Map((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, t.companyId))).map(row => [row.id, row.status]));
    expect([alone, kept, both].map(key => wakes.get(key)!.status)).toEqual(["cancelled", "cancelled", "deferred_issue_execution"]);
    // What was made for an open message, too, stays whole.
    expect((wakes.get(both)!.payload!._paperclipWakeContext as { wakeCommentIds: string[] }).wakeCommentIds).toEqual([id, other]);
    expect([planned, queued, mixed].map(run => runs.get(run.id))).toEqual(["cancelled", "cancelled", "queued"]);
    expect([await owes(t, id), await owes(t, other)]).toEqual([0, 1]);
  }, 60_000);

  it("in a chat, gives a message one answer when the agent writes and a turn of the chat begins: whoever comes second gives way", async () => {
    const first = await toldInChat(), start = await chatStart(first.t, [first.id]);
    await writesInChat(first.t, first.taskId);
    expect(await reserves(first.t, start.id)).toBe(false);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, start.id)))[0]!.resultJson).toMatchObject({ startupCancellation: { errorCode: "answered_from_alarm" } });
    expect(await repliesIn(first.t)).toBe(1);

    const second = await toldInChat(), turn = await chatStart(second.t, [second.id]);
    expect(await reserves(second.t, turn.id)).toBe(true);
    await expect(writesInChat(second.t, second.taskId)).rejects.toMatchObject({ status: 409, message: expect.stringContaining("taken up in the chat itself") });
    expect(await repliesIn(second.t)).toBe(0);
  }, 60_000);

  it("in a chat, gives a message one answer when both come in the same moment", async () => {
    const won = { agent: 0, turn: 0 };
    for (let round = 0; round < 6; round++) {
      const { t, id, taskId } = await toldInChat(), start = await chatStart(t, [id]);
      const [reserved, wrote] = await Promise.all([new Promise(resolve => setTimeout(resolve, round * 12)).then(() => reserves(t, start.id)), writesInChat(t, taskId).then(() => true, error => { if (error.status !== 409) throw error; return false; })]);
      expect([round, Number(reserved) + Number(wrote), await repliesIn(t)]).toEqual([round, 1, Number(wrote)]);
      won[reserved ? "turn" : "agent"]++;
    }
    console.log("OBS same moment", JSON.stringify(won));
  }, 120_000);

  it("in a chat, lets the agent add to his own answer, and refuses one from a second turn of that task", async () => {
    const { t, id, taskId } = await toldInChat();
    await writesInChat(t, taskId);
    await expect(writesInChat(t, taskId, "Twelve, I said.")).rejects.toMatchObject({ status: 409 });
    expect([await repliesIn(t), await owes(t, id)]).toEqual([1, 0]);
  }, 60_000);

  it("tells an agent of two people's messages in two tasks, each of which writes in its own person's chat", async () => {
    const { t, id, taskId } = await toldInChat(), mara = "other-chat-person", chatId = randomUUID(), at = new Date(), sentAt = new Date(Date.now() - 700_000), hers = randomUUID();
    await db.insert(authUsers).values({ id: mara, name: "Mara", email: `${mara}@example.test`, createdAt: at, updatedAt: at }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId: t.companyId, principalType: "user", principalId: mara, status: "active", membershipRole: "member" });
    await db.insert(issues).values({ id: chatId, companyId: t.companyId, title: "Chat", status: "in_progress", assigneeAgentId: t.agentId, responsibleUserId: mara, conversationAgentId: t.agentId, conversationUserId: mara, conversationState: "active", createdByUserId: mara });
    await db.insert(issueComments).values({ id: hers, companyId: t.companyId, issueId: chatId, authorType: "user", authorUserId: mara, body: "And how many green ones?", createdAt: sentAt, updatedAt: sentAt });
    await look(50);
    const tasks = await leadTasks(t), herTask = tasks.find(task => task.id !== taskId)!;
    expect(tasks.map(task => task.responsibleUserId).sort()).toEqual([person, mara].sort());
    expect(await writesInChat(t, herTask.id)).toMatchObject({ conversationId: chatId });
    expect(await writesInChat(t, taskId)).toMatchObject({ conversationId: t.issueId });
    expect([await owes(t, id), (await unansweredHandedInputs(db, t.companyId, chatId, [hers])).length]).toEqual([0, 0]);
  }, 60_000);

  it("in a chat, starts a message again whose failed start left it only to go along with some other start", async () => {
    const t = await team({ chat: true }), had = await fellBefore(t, 90, 80);
    await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "on_demand", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person,
      payload: { issueId: t.issueId, commentId: had.id, preDispatchInputOnly: true, preDispatchSourceRunId: had.runId, _paperclipWakeContext: { issueId: t.issueId, wakeCommentIds: [had.id] } } });
    await look(0);
    await sweep(t);
    expect((await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.status, "queued")))).filter(run => JSON.stringify(run.contextSnapshot).includes(had.id))).toHaveLength(1);
    expect(await told(t)).toEqual([]);
  }, 60_000);

  it.each(["task", "chat"].flatMap(where => ["the cancellation names only the last of them", "HQ has every press"].map(how => [where, how] as const)))("when two people pressed Stop on a turn that was ending, starts nothing that one of them may have stopped: %s, %s", async (where, how) => {
    const t = await team({ chat: where === "chat" }), at = (ago: number) => new Date(Date.now() - ago * 1000).toISOString();
    await db.update(agents).set({ reportsTo: null }).where(eq(agents.id, t.agentId));
    // Her turn was at work and her next message waited. She pressed, then the other one.
    const id = await lost(t, 110), every = how.startsWith("HQ") ? { personStop: { requestedAt: at(101), userId: person, lastPressedAt: at(100), lastUserId: "other-person", byUser: { [person]: at(101), "other-person": at(100) } } } : {};
    await stoppedRun(t, null, { ago: 100, by: "other-person", result: every });
    const after = await lost(t, 70, { clientRequestId: randomUUID() });
    for (const seconds of [0, 15, 400, 700]) { await look(seconds); await sweep(t); }
    expect(await starts(t, id)).toBe(0);
    expect((await heardOf(t, after)).starts).toBe(1);
    const words = (await told(t)).filter(row => row.messageId === id), tasks = await leadTasks(t);
    if (how.startsWith("HQ")) expect(words).toEqual([]);
    else {
      // Nobody knows whether she stopped it: somebody hears of it, and that a Stop came after it.
      expect(words.map(row => row.step)).toEqual(["told"]);
      expect(tasks[0]!.description).toMatch(/pressed Stop after it was sent/);
    }
  }, 60_000);

  it("starts nothing when such a Stop comes while the alarm is about to save the message's start", async () => {
    const t = await team(), id = await lost(t, 90), begun = new Date(Date.now() - 300_000);
    // A turn of the task is at work on something else. Starting a run takes the task's row, so it's there already.
    const [work] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", createdAt: begun, startedAt: begun, contextSnapshot: { issueId: t.issueId } }).returning();
    let release = () => {}, held = () => {};
    const isHeld = new Promise<void>(resolve => { held = resolve; }), released = new Promise<void>(resolve => { release = resolve; });
    const other = db.transaction(async tx => { await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, t.issueId)).for("update"); held(); await released; });
    await isHeld;
    const looking = look(0);
    try {
      await expect.poll(async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_locks where not granted`))[0]!.n, { interval: 20, timeout: 20_000 }).toBeGreaterThan(0);
      const marks = { cancelledByActorType: "user", cancelledByUserId: "other-person" };
      await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", finishedAt: new Date(), resultJson: { ...marks, cancellation: requestedRunCancellation(marks, "Cancelled by a user") } }).where(eq(heartbeatRuns.id, work!.id));
    } finally { release(); await other; }
    await looking;
    await sweep(t);
    expect(await starts(t, id)).toBe(0);
  }, 60_000);

  it.each([["a start that waits in line", 0], ["a start that waits in line", 120], ["a turn at work", 120]] as const)("knows a typed /stop on %s also when that server's clock is %s ms behind the database's", async (what, behind) => {
    const t = await team(), id = await lost(t, 5);
    // The message has its hour from the database, in microseconds.
    await db.execute(sql`update issue_comments set (created_at, updated_at) = (date_trunc('milliseconds', clock_timestamp()) + interval '450 microseconds', date_trunc('milliseconds', clock_timestamp()) + interval '450 microseconds') where id = ${id}::uuid`);
    const [said] = await db.execute<{ at: string }>(sql`select created_at::text as at from issue_comments where id = ${id}::uuid`), at = new Date(said!.at).getTime();
    if (what === "a turn at work") await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", issueId: t.issueId, createdAt: new Date(at - 60_000), startedAt: new Date(at - 60_000), contextSnapshot: { issueId: t.issueId } });
    else await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, source: "automation", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: person, payload: { issueId: t.issueId, commentId: id } });
    await new Promise(resolve => setTimeout(resolve, 40));
    vi.useFakeTimers({ toFake: ["Date"], now: at - behind });
    try { expect(await typedStop(t, person, new Date(at + 20))).toMatchObject(what === "a turn at work" ? { stoppedRuns: 1 } : { cancelledWakeups: 1 }); } finally { vi.useRealTimers(); }
    for (const seconds of [65, 400, 700]) await look(seconds);
    await sweep(t);
    expect([await starts(t, id), await told(t)]).toEqual([0, []]);
  }, 60_000);

  it("hears what she writes between her /stop and the moment in which a slow server stops the turn", async () => {
    const t = await team(), at = Date.now();
    await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "running", issueId: t.issueId, createdAt: new Date(at - 60_000), startedAt: new Date(at - 60_000), contextSnapshot: { issueId: t.issueId } });
    const id = await lost(t, 1);
    await typedStop(t, person, new Date(at - 3_000));
    await look(65);
    expect(await heardOf(t, id)).toEqual({ acted: 1, starts: 1 });
  }, 60_000);

  it("in a chat, refuses his answer also after another message was added to that task, until his turn knows of that one", async () => {
    const { t, id, taskId } = await toldInChat(), his = await worksOn(t, taskId), turn = await chatStart(t, [id]);
    expect(await reserves(t, turn.id)).toBe(true);
    await expect(says(t, his.id)).rejects.toMatchObject({ status: 409 });
    const next = await lost(t, 700);
    // The chat's own turn is at work: she wrote into it, and it never took this one.
    await look(0);
    const [added] = (await told(t)).filter(row => row.messageId === next);
    expect(added).toMatchObject({ toldIssueId: taskId, toldCommentId: expect.any(String) });
    await expect(says(t, his.id)).rejects.toMatchObject({ status: 409 });
    expect([await repliesIn(t), await owes(t, next)]).toEqual([0, 1]);
    await db.update(heartbeatRuns).set({ resultJson: { queuedSteeringAcknowledgements: { [String(added!.toldCommentId)]: { status: "acknowledged", turnId: "turn-1", acknowledgedAt: new Date(Date.now() - 1_000).toISOString() } } } }).where(eq(heartbeatRuns.id, his.id));
    await says(t, his.id, "And four green ones.");
    expect([await repliesIn(t), await owes(t, next)]).toEqual([1, 0]);
  }, 60_000);

  it("in a chat, says on the page that a message has been taken up once it's answered from the alarm's task", async () => {
    const { t, id, taskId } = await toldInChat();
    await writesInChat(t, taskId);
    await look(60);
    await look(75);
    expect(await rows(t, "received")).toMatchObject([{ messageId: id }]);
  }, 60_000);

  /** A chat whose agent has a lead: after two failed starts he himself is told, at second 45. */
  async function toldHimself() {
    const t = await team({ chat: true }), had = await fellBefore(t, 90, 40);
    await look(0);
    await failsAgain(t, had.id);
    await look(45);
    const [task, ...more] = await leadTasks(t);
    expect([task?.assigneeAgentId, task?.title, task?.responsibleUserId, more]).toEqual([t.agentId, "Answer a waiting message", person, []]);
    return { t, id: had.id, taskId: task!.id };
  }
  const ofLead = async (t: Team) => (await leadTasks(t)).filter(task => task.assigneeAgentId === t.leadId);

  it("in a chat, tells the agent himself first, and his lead once when there's no answer five minutes later", async () => {
    const { t, id } = await toldHimself();
    const next = await look(340);
    expect(await ofLead(t)).toEqual([]);
    // He isn't told later than that.
    expect(Math.round((next!.nextAt! - Date.now()) / 1000)).toBeLessThanOrEqual(346);
    await look(346);
    for (const seconds of [420, 700]) await look(seconds);
    const [task, ...more] = await ofLead(t);
    expect([more, task!.title, task!.status]).toEqual([[], "A person's message to Worker waits", "todo"]);
    expect(task!.description).toMatch(/told \*\*Worker\*\* to answer it from a task of his own.*no answer five minutes later/);
    expect(await startsOn(t, task!.id)).toBe(1);
    expect((await leadTasks(t)).filter(row => row.assigneeAgentId === t.agentId)).toHaveLength(1);
    expect(await owes(t, id)).toBe(1);
  }, 60_000);

  it("in a chat, tells his lead at once when the agent's start on that task fails, too", async () => {
    const { t, taskId } = await toldHimself(), run = await worksOn(t, taskId);
    await look(60);
    expect(await ofLead(t)).toEqual([]);
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "sandbox_start_failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
    for (const seconds of [75, 90, 500]) await look(seconds);
    const tasks = await ofLead(t);
    expect(tasks).toHaveLength(1);
    expect(tasks[0]!.description).toMatch(/his start for that failed, too/i);
  }, 60_000);

  it("in a chat, says nothing to the lead when the agent answers in time, and closes the matter on the lead's task when he answers later", async () => {
    const quick = await toldHimself();
    await writesInChat(quick.t, quick.taskId);
    for (const seconds of [60, 400, 700]) await look(seconds);
    expect([await ofLead(quick.t), await owes(quick.t, quick.id)]).toEqual([[], 0]);

    const late = await toldHimself();
    await look(346);
    const [task] = await ofLead(late.t);
    await writesInChat(late.t, late.taskId);
    for (const seconds of [360, 420]) await look(seconds);
    const lines = (await db.select().from(issueComments).where(eq(issueComments.issueId, task!.id))).map(row => row.body);
    expect(lines).toEqual([expect.stringMatching(/^\*\*Worker\*\* has answered the message/)]);
    expect([await ofLead(late.t).then(rows => rows.length), await owes(late.t, late.id)]).toEqual([1, 0]);
  }, 60_000);

  it("in a chat, tells the lead when HQ itself holds the agent, and when somebody's Stop may have been the writer's", async () => {
    const held = await team({ chat: true });
    await fellBefore(held, 90, 40);
    await db.update(agents).set({ status: "paused", pauseReason: "budget", pausedAt: new Date(), lifecycleHolds: ["budget"] }).where(eq(agents.id, held.agentId));
    for (const seconds of [0, 620]) await look(seconds);
    expect((await leadTasks(held)).map(task => task.assigneeAgentId)).toEqual([held.leadId]);

    const t = await team({ chat: true });
    await lost(t, 110);
    await stoppedRun(t, null, { ago: 100, by: "other-person" });
    for (const seconds of [0, 620]) await look(seconds);
    expect((await leadTasks(t)).map(task => task.assigneeAgentId)).toEqual([t.leadId]);
  }, 60_000);

  it.each(["before its start has a run", "once its start has a run"])("in a chat, HQ plans no next try of its own beside the start that the alarm has asked for: %s", async when => {
    const t = await team({ chat: true }), had = await fellBefore(t, 90, 40);
    await look(0);
    if (when.startsWith("once")) await sweep(t);
    expect(await starts(t, had.id)).toBe(1);
    const planned = await heartbeatService(db).scheduleBoundedRetry(had.runId, { random: () => 0 }) as { outcome: string };
    expect(planned.outcome).toBe("not_scheduled");
    expect(await starts(t, had.id)).toBe(1);
  }, 60_000);

  it("in a chat, lets the chat wait for the person only when none of the messages of its failed starts is open any more", async () => {
    const t = await team({ chat: true }), older = await lost(t, 700), newer = await lost(t, 690), at = new Date(Date.now() - 600_000);
    await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "failed", errorCode: "provider_exited", runtimeMode: "native", issueId: t.issueId, nativeIssueId: t.issueId, responsibleUserId: person, createdAt: at, startedAt: at, finishedAt: at,
      contextSnapshot: { issueId: t.issueId, conversationSessionGeneration: 0, wakeReason: "issue_commented", wakeCommentId: newer, wakeCommentIds: [older, newer] } });
    const answers = async (id: string) => {
      const taskId = randomUUID();
      await db.insert(issues).values({ id: taskId, companyId: t.companyId, title: "Answer a waiting message", identifier: `ALM-${id.slice(0, 8)}`, status: "in_progress", assigneeAgentId: t.agentId, responsibleUserId: person, originKind: "person_message_alarm", originId: t.agentId });
      await db.insert(activityLog).values({ companyId: t.companyId, actorType: "system", actorId: "person-message-alarm", action: "issue.person_message_waiting", entityType: "issue", entityId: t.issueId, agentId: t.agentId, details: { messageId: id, step: "told", toldAgentId: t.agentId, toldIssueId: taskId } });
      await writesInChat(t, taskId);
      const [chat] = await db.select({ status: issues.status, state: issues.conversationState }).from(issues).where(eq(issues.id, t.issueId));
      return chat;
    };
    // The alarm has both on its list: it has looked after them once.
    await look(0);
    expect((await acted(t)).map(row => row.messageId).sort()).toEqual([older, newer].sort());
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(heartbeatRuns.issueId, t.issueId), eq(heartbeatRuns.status, "queued")));
    await db.update(agentWakeupRequests).set({ status: "cancelled", finishedAt: new Date() }).where(and(eq(agentWakeupRequests.companyId, t.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    expect(await answers(newer)).toEqual({ status: "in_progress", state: "active" });
    expect(await owes(t, older)).toBe(1);
    expect(await answers(older)).toEqual({ status: "in_review", state: "waiting" });
  }, 60_000);

  it("in a chat, lets HQ's own recovery bring an older message before the chat waits for the person", async () => {
    const t = await team({ chat: true }), older = await lost(t, 50), newer = await lost(t, 40), at = new Date(Date.now() - 30_000);
    const [fell] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.agentId, status: "failed", errorCode: "provider_exited", runtimeMode: "native", issueId: t.issueId, nativeIssueId: t.issueId, responsibleUserId: person, createdAt: at, startedAt: at, finishedAt: at,
      contextSnapshot: { issueId: t.issueId, conversationSessionGeneration: 0, wakeReason: "issue_commented", wakeCommentId: newer, wakeCommentIds: [older, newer] } }).returning();
    await entry(t, fell!.id);
    // The alarm hasn't written the older one down yet: only HQ's recovery knows of it.
    const taskId = randomUUID();
    await db.insert(issues).values({ id: taskId, companyId: t.companyId, title: "Answer a waiting message", identifier: `ALM-${newer.slice(0, 8)}`, status: "in_progress", assigneeAgentId: t.agentId, responsibleUserId: person, originKind: "person_message_alarm", originId: t.agentId });
    await db.insert(activityLog).values({ companyId: t.companyId, actorType: "system", actorId: "person-message-alarm", action: "issue.person_message_waiting", entityType: "issue", entityId: t.issueId, agentId: t.agentId, details: { messageId: newer, step: "told", toldAgentId: t.agentId, toldIssueId: taskId } });
    await writesInChat(t, taskId);
    expect((await db.select().from(issues).where(eq(issues.id, t.issueId)))[0]).toMatchObject({ status: "in_progress", conversationState: "active" });
    expect(await owes(t, older)).toBe(1);
  }, 60_000);

  /** A card that asks for a connection, and the person's no to it through the page's own route. Nobody has handed it on yet. */
  async function connection(t: Team, input: { answer?: boolean; values?: Record<string, unknown>; payload?: Record<string, unknown> } = {}) {
    const id = randomUUID();
    await db.insert(issueThreadInteractions).values({ id, companyId: t.companyId, issueId: t.issueId, kind: "connection_intent", status: "pending", continuationPolicy: "wake_assignee", createdByAgentId: t.agentId, addresseeUserId: person,
      payload: { version: 1, serviceSlug: "notion", serviceName: "Notion", requestingAgentId: t.agentId, requestingAgentName: "Worker", phase: "requested", ...input.payload } as never, ...input.values });
    if (input.answer === false) return id;
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: person, companyIds: [t.companyId], isInstanceAdmin: false, memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never;
      next();
    }).use("/api", connectionIntentBoardRoutes(db, { wakeup: async () => null } as never)).use(errorHandler);
    await request(app).post(`/api/connection-intents/${id}/decline`).send({ reason: "Not this one" }).expect(200);
    return id;
  }
  /** HQ's own step that hands such answers on. It takes each one once a minute. */
  const handsOn = async () => {
    await db.update(connectionIntentDeliveries).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(isNull(connectionIntentDeliveries.deliveredAt));
    await connectionIntentDeliveryService(db, heartbeatService(db)).sweepPending();
  };
  const refused = (t: Team, id: string) => Promise.all([
    db.update(agentWakeupRequests).set({ status: "cancelled", error: "issue_not_in_progress", finishedAt: new Date() }).where(and(eq(agentWakeupRequests.companyId, t.companyId), like(agentWakeupRequests.idempotencyKey, `connection-intent:${id}:%`))),
    db.delete(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.status, "queued")))]);

  it("tells the lead once about the answer to a connection card that HQ doesn't hand on, because the task is blocked", async () => {
    const t = await team();
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, t.issueId));
    const id = await connection(t);
    for (const seconds of [30, 75, 150, 330, 700]) { await handsOn(); await look(seconds); }
    expect(await acted(t)).toMatchObject([{ messageId: id, kind: "answer", askedAgain: false }]);
    const [task, ...more] = await leadTasks(t);
    expect([task?.assigneeAgentId, more, await starts(t, id)]).toEqual([t.leadId, [], 0]);
    expect(task!.description).toMatch(/HQ hands it on only while the task is in progress or in review/);
  }, 60_000);

  it("gives HQ five minutes to hand on the answer to a connection card, and starts nothing beside that", async () => {
    const t = await team(), id = await connection(t);
    for (const seconds of [65, 240]) await look(seconds);
    expect({ acted: (await acted(t)).length, told: await told(t), starts: await starts(t, id) }).toEqual({ acted: 1, told: [], starts: 0 });
    await handsOn();
    for (const seconds of [250, 290]) await look(seconds);
    expect({ told: await told(t), starts: await starts(t, id) }).toEqual({ told: [], starts: 1 });
  }, 60_000);

  it("has the answer to a connection card handed on once more when its start was refused, and after that tells the lead", async () => {
    const t = await team(), id = await connection(t);
    await handsOn();
    expect(await starts(t, id)).toBe(1);
    await refused(t, id);
    await Promise.all([look(65), look(65)]);
    await handsOn();
    expect(await starts(t, id)).toBe(1);
    await refused(t, id);
    for (const seconds of [90, 200, 330]) { await look(seconds); await handsOn(); }
    expect({ starts: await starts(t, id), asked: (await rows(t, "start_asked")).length, tasks: (await leadTasks(t)).map(task => task.assigneeAgentId) }).toEqual({ starts: 0, asked: 1, tasks: [t.leadId] });
  }, 60_000);

  it("leaves out the answer to a connection card that starts nobody at HQ, and one whose writer has been told already", async () => {
    const t = await team(), past = { resolvedByUserId: person, resolvedAt: new Date(Date.now() - 90_000) }, off = { answer: false as const };
    await connection(t, { ...off, values: { ...past, status: "expired" } });
    await connection(t, { ...off, values: { ...past, status: "rejected" }, payload: { agentSetup: true } });
    await connection(t, { ...off, values: { ...past, status: "rejected" }, payload: { requestingAgentId: t.leadId } });
    // HQ has closed the matter without a start, for example because the answer is for a failure of before.
    const closed = await connection(t, { ...off, values: { ...past, status: "rejected" } });
    for (const row of await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, t.issueId)))
      await db.insert(connectionIntentDeliveries).values({ interactionId: row.id, companyId: t.companyId, ...(row.id === closed ? { deliveredAt: new Date() } : {}) });
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, t.issueId));
    const known = await connection(t);
    await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "system", body: "Your answer is saved, but it didn't start the agent.", clientRequestId: `answer-started-nobody:${known}` });
    for (const seconds of [0, 65, 330]) await look(seconds);
    expect({ rows: await rows(t, "waiting"), tasks: await leadTasks(t) }).toEqual({ rows: [], tasks: [] });
  }, 60_000);

  /** HQ's own "let this agent go", as a person presses it on the page. */
  async function letGo(t: Team, agentId: string) {
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: person, companyIds: [t.companyId], isInstanceAdmin: true, memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] } as never;
      next();
    }).use("/api", agentRoutes(db, {} as never)).use(errorHandler);
    await request(app).post(`/api/agents/${agentId}/terminate`).send({}).expect(200);
  }
  const boss = async (t: Team, name: string, reportsTo: string | null = null) => (await db.insert(agents).values({ companyId: t.companyId, name, reportsTo, role: "engineer", status: "idle", adapterType: "paperclip_runner", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).returning())[0]!.id;
  const hearers = async (t: Team) => [...new Set((await leadTasks(t)).map(task => task.assigneeAgentId))];

  it.each([["chat", "a lead"], ["chat", "no lead"], ["task", "no lead"]] as const)("goes on with everybody else's messages when the agent of one is let go (%s, %s)", async (where, lead) => {
    const t = await team({ chat: where === "chat" }), service = alarmModule?.personMessageAlarm(db, alarm());
    if (lead === "no lead") await db.update(agents).set({ reportsTo: null }).where(eq(agents.id, t.agentId));
    const id = where === "chat" ? (await fellBefore(t, 90, 40)).id : await lost(t, 90);
    await look(0, service);
    if (where === "chat") await failsAgain(t, id);
    await letGo(t, t.agentId);
    const warned = vi.spyOn(logger, "warn");
    await look(45, service);
    // Somebody in another company writes now, and that start gets lost.
    const other = await team(), theirs = await lost(other, 0);
    for (const seconds of [62, 77, 92, 400, 700]) await look(seconds, service);
    const failures = warned.mock.calls.filter(([said]) => (said as { messageId?: string }).messageId === id && "err" in (said as object));
    warned.mockRestore();
    expect([(await acted(other)).map(row => row.messageId), await starts(other, theirs)]).toEqual([[theirs], 1]);
    // Without a lead HQ has nobody to tell. The server's log says so once, not at every look.
    expect([await hearers(t), failures.length]).toEqual(lead === "a lead" ? [[t.leadId], 0] : [[], 1]);
  }, 60_000);

  it("tells the next one up whom HQ would give a task, when a manager above the agent is let go", async () => {
    const t = await team(), top = await boss(t, "Top"), gone = await boss(t, "Gone", top), service = alarmModule?.personMessageAlarm(db, alarm());
    await db.update(agents).set({ reportsTo: gone }).where(eq(agents.id, t.leadId));
    const id = await lost(t, 90);
    await look(0, service);
    await letGo(t, gone);
    const other = await team(), theirs = await lost(other, 0);
    for (const seconds of [62, 400]) await look(seconds, service);
    expect([await hearers(t), (await told(t)).map(row => row.messageId), await starts(other, theirs)]).toEqual([[top], expect.arrayContaining([id]), 1]);
  }, 60_000);

  it("tries a message that failed again at its next look", async () => {
    const t = await team(), id = await lost(t, 400), service = alarmModule?.personMessageAlarm(db, alarm());
    await db.execute(sql.raw(`create function no_alarm_task() returns trigger language plpgsql as $$ begin if new.origin_kind = 'person_message_alarm' then raise exception 'no room'; end if; return new; end $$; create trigger no_alarm_task before insert on issues for each row execute function no_alarm_task()`));
    try {
      const first = await look(0, service);
      expect(await told(t)).toEqual([]);
      expect(first!.nextAt! - Date.now()).toBeLessThanOrEqual(15_000);
    } finally { await db.execute(sql.raw("drop trigger no_alarm_task on issues; drop function no_alarm_task()")); }
    for (const seconds of [15, 30]) await look(seconds, service);
    expect([await hearers(t), (await told(t)).filter(row => row.messageId === id && row.step === "told").length]).toEqual([[t.leadId], 1]);
  }, 60_000);

  /** What HQ told whom, by its hour: the database gives rows in no fixed order. */
  const inOrder = async (t: Team) => (await told(t)).sort((a, b) => String(a.at).localeCompare(String(b.at)));
  /** An agent without a lead is told twice of the same message and closes both tasks without an answer. The second time is at second `at`. */
  async function toldTwice(where: "chat" | "task", named = true) {
    const first = where === "chat" ? await toldInChat() : await (async () => {
      const t = await team(), id = await lost(t, 400);
      await db.update(agents).set({ reportsTo: null }).where(eq(agents.id, t.agentId));
      await look(0);
      await failsAgain(t, id);
      await look(45);
      return { t, id, taskId: (await leadTasks(t))[0]!.id };
    })();
    const { t, id } = first, helper = await boss(t, "Helper"), other = await team();
    // The setting names one for each company. Another company's is nobody here.
    vi.stubEnv("PAPERCLIP_UNANSWERED_MESSAGE_AGENT_IDS", named ? ` ${other.leadId}, ${helper.toUpperCase()} ` : other.leadId);
    const closes = () => db.update(issues).set({ status: "done", completedAt: new Date() }).where(and(eq(issues.companyId, t.companyId), eq(issues.originKind, "person_message_alarm"), eq(issues.assigneeAgentId, t.agentId)));
    await closes();
    await look(110);
    const mine = (await leadTasks(t)).filter(task => task.assigneeAgentId === t.agentId);
    expect([mine.length, (await inOrder(t)).map(row => row.step)]).toEqual([2, ["told", "couldnt"]]);
    await closes();
    return { t, id, helper, tasks: mine, ofHelper: async () => (await leadTasks(t)).filter(task => task.assigneeAgentId === helper) };
  }
  afterEach(() => { vi.stubEnv("PAPERCLIP_UNANSWERED_MESSAGE_AGENT_IDS", ""); });

  it.each(["chat", "task"] as const)("tells the agent named for that, once, when an agent without a lead was told twice and there's no answer five minutes later (%s)", async where => {
    const { t, tasks, helper, ofHelper } = await toldTwice(where);
    const next = await look(400);
    expect(await ofHelper()).toEqual([]);
    expect(Math.round((next!.nextAt! - Date.now()) / 1000)).toBeLessThanOrEqual(411);
    await Promise.all([look(411), look(411)]);
    for (const seconds of [480, 900, 2_000]) await look(seconds);
    const [task, ...more] = await ofHelper();
    expect([more, task!.title, task!.status, await startsOn(t, task!.id)]).toEqual([[], "A person's message to Worker has no answer", "todo", 1]);
    for (const closed of tasks) expect(task!.description).toContain(`[${closed.identifier}]`);
    expect(task!.description).toMatch(/Person.*Worker.*closed without an answer/s);
    // None of her words, and no way into her chat.
    for (const row of await db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))) { expect(task!.description).not.toContain(row.body); if (where === "chat") expect(task!.description).not.toContain(`comment-${row.id}`); }
    expect((await inOrder(t)).map(row => [row.step, row.toldAgentId])).toEqual([["told", t.agentId], ["couldnt", t.agentId], ["last", helper]]);
    expect((await leadTasks(t)).length).toBe(3);
  }, 60_000);

  it("tells that agent nothing when the answer came before, and closes the matter on his task when it comes later", async () => {
    const quick = await toldTwice("chat");
    await writesInChat(quick.t, quick.tasks[1]!.id);
    for (const seconds of [411, 900]) await look(seconds);
    expect([await quick.ofHelper(), await owes(quick.t, quick.id)]).toEqual([[], 0]);

    const late = await toldTwice("chat");
    await look(411);
    const [task] = await late.ofHelper();
    await writesInChat(late.t, late.tasks[1]!.id);
    for (const seconds of [430, 490]) await look(seconds);
    expect((await db.select().from(issueComments).where(eq(issueComments.issueId, task!.id))).map(row => row.body)).toEqual([expect.stringMatching(/^\*\*Worker\*\* has answered the message/)]);
  }, 60_000);

  it("stays as it was when nobody is named for that company, or the agent has a lead", async () => {
    const { t, ofHelper } = await toldTwice("chat", false);
    for (const seconds of [411, 900]) await look(seconds);
    expect([await ofHelper(), (await inOrder(t)).map(row => row.step)]).toEqual([[], ["told", "couldnt"]]);

    const led = await team({ chat: true }), helper = await boss(led, "Helper"), had = await fellBefore(led, 90, 40);
    vi.stubEnv("PAPERCLIP_UNANSWERED_MESSAGE_AGENT_IDS", helper);
    await look(0);
    await failsAgain(led, had.id);
    for (const seconds of [45, 346, 700, 1_200]) await look(seconds);
    expect((await hearers(led)).sort()).toEqual([led.agentId, led.leadId].sort());
  }, 60_000);

  it.each([["the agent, who has no lead", "chat"], ["the agent, who has no lead", "task"], ["his only lead", "chat"], ["his only lead", "task"]] as const)("tells the agent named for that at once when HQ can give nobody else a task: %s is let go (%s)", async (who, where) => {
    const t = await team({ chat: where === "chat" }), helper = await boss(t, "Helper"), service = alarmModule?.personMessageAlarm(db, alarm());
    vi.stubEnv("PAPERCLIP_UNANSWERED_MESSAGE_AGENT_IDS", helper);
    if (who.startsWith("the agent")) await db.update(agents).set({ reportsTo: null }).where(eq(agents.id, t.agentId));
    const id = where === "chat" ? (await fellBefore(t, 90, 40)).id : await lost(t, 90);
    await look(0, service);
    await failsAgain(t, id);
    await letGo(t, who.startsWith("the agent") ? t.agentId : t.leadId);
    for (const seconds of [45, 120, 450, 700, 1_200]) await look(seconds, service);
    const [task, ...more] = await leadTasks(t);
    expect([more, task?.assigneeAgentId, task?.title]).toEqual([[], helper, "A person's message to Worker has no answer"]);
    expect(task!.description).toContain("can't give **Worker** a task");
  }, 60_000);
});
