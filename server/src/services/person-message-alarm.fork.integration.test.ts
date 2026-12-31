// test-budget:allow-standalone-db: fork-only file; the starts are refused by a trigger of its own (doc/fork/do-not-copy.md, rule 3).
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, like, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, chatActions, chatEndpoints, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns,
  issueComments, issueQuestionResponseDeliveries, issueRecoveryActions, issues, issueThreadInteractions, issueTreeHolds, nativeRunFinalizations, projects,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/error-handler.js";
import * as issueRouteModule from "../routes/issues.js";
import { steerCommittedQueuedComment } from "../modules/wake-queue/index.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { DELIVERY_QUEUES, subscribeDeliveryWork } from "./delivery-work-notifications.js";
import { heartbeatService } from "./heartbeat.js";
import { insertIssueComment } from "./issue-comment-writes.js";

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
      decide: (id: string) => request(app).post(`/api/issues/${t.issueId}/interactions/${id}/decision`).send({ value: { box: 3 }, summary: "The third box." }).expect(200),
      judge: (id: string, ...items: string[]) => request(app).post(`/api/issues/${t.issueId}/interactions/${id}/verdicts`).send({ verdicts: items.map(item => ({ id: item, verdict: "approve" })) }).expect(200),
    };
  }
  const alarm = () => {
    const heartbeat = heartbeatService(db);
    const routes = issueRouteModule as typeof issueRouteModule & { startForSavedAnswer?: (...input: never[]) => Promise<void> };
    return { wakeup: heartbeat.wakeup, startForAnswer: (answer: unknown) => routes.startForSavedAnswer!(db as never, heartbeat as never, answer as never) };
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
    // Its start is in line again: nobody is told before five minutes, or the person could get two answers.
    for (const seconds of [75, 90, 180, 240]) await look(seconds);
    expect({ told: await told(t), tasks: await leadTasks(t) }).toEqual({ told: [], tasks: [] });
    await look(302);
    await look(330);
    await sweep(t);
    const [task, ...others] = await leadTasks(t);
    expect(others).toEqual([]);
    expect(task).toMatchObject({ assigneeAgentId: t.leadId, status: "todo", title: "A person's message to Worker waits" });
    expect(task!.description).toContain("it asked for the message's start once more");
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
    await look(62);
    expect(await leadTasks(t)).toEqual([]);
    await look(305);
    const [task, ...more] = await leadTasks(t);
    expect(more).toEqual([]);
    expect(task).toMatchObject({ assigneeAgentId: t.agentId, status: "todo", title: "Answer a waiting message" });
    expect(task!.description).toContain(id);
    expect(task!.description).toMatch(/no reply for 5 min/);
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
    // A task gets its start once more. A chat has no way of its own to send a message a second time.
    expect(again).toBe(where === "task" ? 1 : 0);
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
    // The former agent's start is over, and the new one has exactly one, for the person who wrote.
    expect((await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId)))[0]!.status).toBe("cancelled");
    if (runId) expect((await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status).toBe("cancelled");
    const inLine = (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.status, "queued")))).filter(run => JSON.stringify(run.contextSnapshot).includes(id));
    expect(inLine.map(run => [run.agentId, run.responsibleUserId])).toEqual([[nextId, person]]);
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
    await look(65);
    const [task] = await leadTasks(t);
    const words = [task!.description, ...(await db.select({ body: issueComments.body }).from(issueComments).where(eq(issueComments.issueId, task!.id))).map(row => row.body)].join("\n");
    expect(words).toContain(had.id);
    expect(words).not.toMatch(/couldn't|start|turn|HQ|fail|ended/i);
  }, 60_000);
});
