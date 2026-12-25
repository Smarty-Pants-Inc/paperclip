import { randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { asc, desc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, agents, approvals, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueApprovals, issueComments, issueRelations, issues,
  provisionProcessWorkClaims } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { approvalRoutes } from "../routes/approvals.js";
import { issueRoutes } from "../routes/issues.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests, stopControllerInstanceLease,
  tickControllerInstanceLease } from "../services/controller-instance-lease.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// Fork. A run waits in the queue, and then a person sets its task to Blocked, often with what the task waits for. That run must not start:
// it moved the task to in progress and wiped the person's words. The real routes, queue and claim; the agent is a real process that leaves a
// mark each time it starts. It works on another task and takes one run at a time, so everything else waits until the test sets it free.
suite.each([["one process", false], ["work shared across processes", true]])("a person blocks a task whose run waits in the queue, %s", (_mode, shared) => {
  const PERSON = "blocking-person", OTHER = "other-person", WORDS = "Please add April.";
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let stopSharing: (() => Promise<void>) | null = null;
  /** As the server does when it starts: it takes its lease and then says that it starts runs. */
  async function share() {
    await provisionProcessWorkClaims(db);
    const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: error => { throw error; } });
    resetControllerInstanceLeaseForTests(); registerControllerInstanceDb(db); registerControllerInstanceLeaseWork(db, coordinator);
    await tickControllerInstanceLease();
    const starts = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true });
    registerRunStartHandover(starts); await starts.ready; await starts.begin();
    expect(starts.isReady(), "this server may start runs").toBe(true);
    stopSharing = async () => { registerRunStartHandover(null); await stopControllerInstanceLease(db).catch(() => undefined); await coordinator.stop(); };
  }
  beforeAll(async () => {
    if (shared) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-person-block-queued-");
    db = createDb(temporary.connectionString);
    for (const id of [PERSON, OTHER]) await db.insert(authUsers).values({ id, name: id, email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    if (shared) await share();
  }, 60_000);
  afterAll(async () => {
    if (db) await heartbeatService(db).drainActiveRunExecutions();
    await stopSharing?.();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
    vi.unstubAllEnvs();
  });

  let seq = 0, free = () => {};
  afterEach(() => free());
  async function setup() {
    seq += 1;
    const companyId = randomUUID(), workerId = randomUUID(), otherAgentId = randomUUID();
    const dir = mkdtempSync(join(tmpdir(), "mark-")), mark = join(dir, "started"), hold = join(dir, "hold");
    writeFileSync(hold, "");
    const script = `const fs=require("fs");fs.appendFileSync(${JSON.stringify(mark)},process.env.PAPERCLIP_RUN_ID+"\\n");(function w(){if(fs.existsSync(${JSON.stringify(hold)}))setTimeout(w,20)})()`;
    const row = { companyId, role: "engineer" as const, status: "idle" as const, adapterType: "process", permissions: {},
      adapterConfig: { command: process.execPath, args: ["-e", script], cwd: dir }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } } };
    await db.insert(companies).values({ id: companyId, name: `Blocked by hand ${seq}`, issuePrefix: `BH${seq}`, requireBoardApprovalForNewAgents: false, defaultDecisionOwnerUserId: PERSON });
    for (const principalId of [PERSON, OTHER]) await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values([{ ...row, id: workerId, name: "Worker" }, { ...row, id: otherAgentId, name: "Second worker" }]);
    const app = (actor: Record<string, unknown>) => {
      const a = express(); a.use(express.json()); a.use((req, _res, next) => { (req as any).actor = actor; next(); });
      a.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1])); a.use("/api", agentRoutes(db)); a.use("/api", approvalRoutes(db)); a.use(errorHandler); return a;
    };
    const board = (userId: string) => app({ type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true, memberships: [{ companyId, membershipRole: "owner", status: "active" }] });
    const started = () => existsSync(mark) ? readFileSync(mark, "utf8").trim().split("\n") : [];
    const task = async (values: Partial<typeof issues.$inferInsert> = {}) => (await db.insert(issues).values({ companyId, title: "Write the summary", status: "todo",
      assigneeAgentId: workerId, createdByUserId: PERSON, responsibleUserId: PERSON, originKind: "manual", ...values }).returning())[0]!;
    // The agent works on another task and takes one run at a time: everything else waits in the queue.
    const busyWith = await task({ title: "Another task" });
    await heartbeatService(db).wakeup(workerId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: busyWith.id },
      contextSnapshot: { issueId: busyWith.id, taskId: busyWith.id, wakeReason: "issue_assigned" } });
    await expect.poll(() => started().length, { timeout: 30_000 }).toBe(1);
    free = () => rmSync(hold, { force: true });
    const [busyRun] = await runsOf(busyWith.id);
    const asAgent = (agentId: string, runId: string) => app({ type: "agent", source: "agent_jwt", companyId, agentId, runId });
    return { companyId, workerId, otherAgentId, agent: asAgent(workerId, busyRun!.id), asAgent, board, person: board(PERSON), started, task, free, busyWith: busyWith.id, busyRun: busyRun!.id };
  }
  type T = Awaited<ReturnType<typeof setup>>;
  const runsOf = (issueId: string) => db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`).orderBy(asc(heartbeatRuns.createdAt));
  const now = async (id: string) => (await db.select().from(issues).where(eq(issues.id, id)))[0]!;
  const queued = (issueId: string, n = 1) => expect.poll(async () => (await runsOf(issueId)).filter(r => r.status === "queued").length, { timeout: 15_000 }).toBe(n);
  /** The queue is asked until this run has ended, and once more for whatever its end let go. */
  async function ended(runId: string) {
    const heartbeat = heartbeatService(db);
    await expect.poll(async () => { await heartbeat.resumeQueuedRuns();
      return (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status; },
    { timeout: 40_000, interval: 200 }).not.toMatch(/queued|running/);
    await heartbeat.drainActiveRunExecutions(); await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions();
  }
  /** The route sends the wake for a Blocked on finished tasks after its answer; it joins the run that waits already. */
  const blockedWakeJoined = (issueId: string) => expect.poll(async () => (await db.select({ status: agentWakeupRequests.status }).from(agentWakeupRequests)
    .where(sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId} and ${agentWakeupRequests.payload}->>'mutation' = 'blocked_dependency_restored'`))
    .map(wake => wake.status), { timeout: 15_000 }).toEqual(["coalesced"]);
  const ACTION = { owner: { userId: PERSON }, action: "Wait for my answer." };
  const patch = async (by: ReturnType<T["board"]>, id: string, body: Record<string, unknown>) => {
    const r = await request(by).patch(`/api/issues/${id}`).send(body); expect(r.status, JSON.stringify(r.body)).toBe(200); };
  const block = (t: T, id: string, body: Record<string, unknown> = {}) => patch(t.person, id, { status: "blocked", unblockDescriptor: ACTION, ...body });
  const say = async (by: ReturnType<T["board"]>, id: string, body: string) => {
    const r = await request(by).post(`/api/issues/${id}/comments`).send({ body }); expect(r.status, JSON.stringify(r.body)).toBe(201); return r.body.id as string; };

  const start = async (t: T, id: string) => {
    const r = await request(t.person).post(`/api/agents/${t.workerId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual", payload: { issueId: id } });
    expect(r.status, JSON.stringify(r.body)).toBe(202); };

  /** The awaited task is done: the run for it waits in the queue. */
  async function dependency(t: T) {
    const awaited = await t.task({ title: "Awaited task", assigneeAgentId: null }), task = await t.task();
    await patch(t.person, task.id, { status: "blocked", blockedByIssueIds: [awaited.id] });
    await patch(t.person, awaited.id, { status: "done" });
    await queued(task.id); return task.id;
  }
  async function assigned(t: T) {
    const task = await t.task({ assigneeAgentId: null });
    await patch(t.person, task.id, { assigneeAgentId: t.workerId });
    await queued(task.id); return task.id;
  }
  async function message(t: T, by = t.person) { const task = await t.task(); await say(by, task.id, WORDS); await queued(task.id); return task.id; }

  /** The person has set the task free again himself. The Blocked that follows sends a wake of its own, which joins the waiting run. */
  async function dependencyThenTodo(t: T) {
    const id = await dependency(t); await patch(t.person, id, { status: "todo" }); await queued(id); return id;
  }
  /** The run for the awaited task also carries a message. */
  async function dependencyAndMessage(t: T) { const id = await dependency(t); await say(t.person, id, WORDS); await queued(id); return id; }

  type Queue = (t: T) => Promise<string>;
  type Act = (t: T, id: string) => Promise<unknown>;
  const play = async (queue: Queue, act: Act) => {
    const t = await setup(), id = await queue(t), waiting = (await runsOf(id)).find(run => !run.finishedAt);
    await act(t, id);
    t.free(); await ended(waiting!.id);
    return { t, id, waiting: (await runsOf(id)).find(run => run.id === waiting!.id)!, task: await now(id), runs: await runsOf(id) };
  };

  it.each<[string, Queue, Act, string | null]>([
    ["the awaited task is done; Blocked, with what it waits for", dependency, (t, id) => block(t, id), ACTION.action],
    ["the awaited task is done; Blocked once more, without a word", dependency, (t, id) => patch(t.person, id, { status: "blocked" }), null],
    ["the awaited task is done; only what it waits for", dependency, (t, id) => patch(t.person, id, { unblockDescriptor: ACTION }), ACTION.action],
    ["the awaited task is done, the task free; Blocked", dependencyThenTodo, async (t, id) => { await block(t, id); await blockedWakeJoined(id); }, ACTION.action],
    ["the task is assigned; Blocked", assigned, (t, id) => block(t, id), ACTION.action],
    ["Blocked for a task first, then for a person", dependency, async (t, id) => {
      await patch(t.person, id, { status: "blocked", blockedByIssueIds: [(await t.task({ title: "Done before", status: "done", assigneeAgentId: null })).id] });
      await blockedWakeJoined(id); await block(t, id);
    }, ACTION.action],
  ])("starts nothing and keeps the task blocked: %s", async (_name, queue, act, action) => {
    const { t, task, waiting, runs } = await play(queue, act);
    expect({ status: task.status, action: task.unblockDescriptor?.action ?? null }).toEqual({ status: "blocked", action });
    expect(runs.map(run => [run.id === waiting.id, run.status, run.errorCode])).toEqual([[true, "cancelled", "issue_blocked"]]);
    expect(waiting.error).toContain("a person set the task to Blocked after this run was queued");
    expect(t.started().filter(id => runs.some(run => run.id === id)), "no process started for the task").toEqual([]);
  }, 90_000);

  /** A wake that waits behind the task's own run becomes a run only when that one ends. */
  async function behindOwnRun(t: T, ask: (id: string) => Promise<unknown>) {
    const id = t.busyWith; await ask(id);
    const wake = async () => (await db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`)
      .orderBy(desc(agentWakeupRequests.requestedAt)).limit(1))[0]!;
    await expect.poll(async () => (await wake()).status, { timeout: 15_000 }).toBe("deferred_issue_execution");
    const { id: wakeId } = await wake();
    await block(t, id);
    free(); await ended(t.busyRun);
    const run = async () => (await runsOf(id)).find(run => run.wakeupRequestId === wakeId);
    await expect.poll(async () => Boolean(await run()), { timeout: 30_000 }).toBe(true);
    await ended((await run())!.id);
    return { run: (await run())!, task: await now(id) };
  }

  it("starts nothing for a start that waited behind the task's own run when the person blocked it", async () => {
    const t = await setup(), { run, task } = await behindOwnRun(t, id => start(t, id));
    expect([run.status, run.errorCode, task.status, task.unblockDescriptor?.action]).toEqual(["cancelled", "issue_blocked", "blocked", ACTION.action]);
    expect(t.started()).not.toContain(run.id);
  }, 90_000);

  it("starts as before for another agent's comment that waited there", async () => {
    const t = await setup(), other = await t.task({ title: "The other agent's task", assigneeAgentId: t.otherAgentId });
    await heartbeatService(db).wakeup(t.otherAgentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: other.id },
      contextSnapshot: { issueId: other.id, taskId: other.id, wakeReason: "issue_assigned" } });
    await expect.poll(() => t.started().length, { timeout: 30_000 }).toBe(2);
    const [theirs] = await runsOf(other.id);
    const { run } = await behindOwnRun(t, id => say(t.asAgent(t.otherAgentId, theirs!.id), id, "My part is done."));
    expect(t.started()).toContain(run.id);
  }, 90_000);

  it.each<[string, Queue, Act]>([
    ["nobody blocks the task", dependency, async () => {}],
    ["the person takes the Blocked back", dependency, async (t, id) => { await block(t, id); await patch(t.person, id, { status: "todo" }); }],
    ["the person writes afterwards", dependency, async (t, id) => { await block(t, id); await say(t.person, id, "Now it can go on."); }],
    ["the person then approves what the agent asked for", dependency, async (t, id) => {
      const [approval] = await db.insert(approvals).values({ companyId: t.companyId, type: "request_board_approval", requestedByAgentId: t.workerId, status: "pending", payload: { title: "Send it" } }).returning();
      await db.insert(issueApprovals).values({ companyId: t.companyId, issueId: id, approvalId: approval!.id });
      await block(t, id);
      const r = await request(t.person).post(`/api/approvals/${approval!.id}/approve`).send({}); expect(r.status, JSON.stringify(r.body)).toBe(200);
    }],
    ["the person then presses Retry", dependency, async (t, id) => { await block(t, id);
      const r = await request(t.person).post(`/api/issues/${id}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: (await runsOf(id))[0]!.id });
      expect([r.status, r.body.accepted], JSON.stringify(r.body)).toEqual([202, true]); }],
    ["the person then presses Retry now on a planned run", async t => { const id = await assigned(t), before = new Date(Date.now() - 60_000);
      const [failed] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.workerId, issueId: id, status: "failed", invocationSource: "assignment",
        createdAt: before, startedAt: before, finishedAt: before, contextSnapshot: { issueId: id, taskId: id } }).returning();
      await db.update(heartbeatRuns).set({ retryOfRunId: failed!.id, status: "scheduled_retry", scheduledRetryAt: new Date(Date.now() + 3_600_000), scheduledRetryAttempt: 1, scheduledRetryReason: "transient_failure" })
        .where(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${id} and ${heartbeatRuns.finishedAt} is null`); return id; }, async (t, id) => { await block(t, id);
      const r = await request(t.person).post(`/api/issues/${id}/scheduled-retry/retry-now`).send({});
      expect([r.status, r.body.outcome], JSON.stringify(r.body)).toEqual([200, "promoted"]); }],
    ["the agent itself blocks the task", dependency, (t, id) => patch(t.agent, id, { status: "blocked", unblockDescriptor: { owner: { agentId: t.workerId }, action: "Look again." } })],
    ["the same request names a finished task to wait for", dependency, async (t, id) => block(t, id,
      { blockedByIssueIds: [(await t.task({ title: "Done before", status: "done", assigneeAgentId: null })).id] })],
    ["it carries the message of the person who blocks", message, (t, id) => block(t, id)],
    ["it carries another person's message", t => message(t, t.board(OTHER)), (t, id) => block(t, id)],
    ["it carries a message beside the awaited task's end", dependencyAndMessage, (t, id) => block(t, id)],
  ])("starts the waiting run as before: %s", async (_name, queue, act) => {
    const { t, waiting } = await play(queue, act);
    expect(t.started(), "the waiting run started").toContain(waiting.id);
    expect(waiting.status).toBe("succeeded");
  }, 90_000);

  it("gives the task to another agent whom the same request names", async () => {
    const { t, id, waiting, task } = await play(dependency, (t, id) => block(t, id, { assigneeAgentId: t.otherAgentId }));
    // The agent that had the task is busy, so the other one's wake ends the waiting run: nobody waits for that agent.
    expect([waiting.status, waiting.errorCode]).toEqual(["cancelled", "lock_released_on_reassignment"]);
    expect(task.assigneeAgentId).toBe(t.otherAgentId);
    const next = async () => (await runsOf(id)).find(run => run.agentId === t.otherAgentId);
    await expect.poll(async () => Boolean(await next()), { timeout: 15_000 }).toBe(true);
    await ended((await next())!.id);
    expect(t.started()).toContain((await next())!.id);
  }, 90_000);

  it.each([["the first agent is busy", false], ["the first agent has a place again", true]] as const)("a message that went along to another agent waits for the person's Blocked too, %s", async (_name, place) => {
    const t = await setup(), id = await message(t);
    const [other] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.otherAgentId, status: "running", startedAt: new Date() }).returning();
    await patch(t.person, id, { assigneeAgentId: t.otherAgentId });
    // The page's answer comes before the new agent's wake is saved. The person says Blocked after that.
    await expect.poll(async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.otherAgentId))).length, { timeout: 15_000 }).toBe(1);
    await block(t, id);
    // Only now: before, the message's own wake could still be on its way, and it would start the first agent.
    if (place) await db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 2, wakeOnDemand: true } } }).where(eq(agents.id, t.workerId));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, other!.id));
    t.free();
    const settle = async () => { const heartbeat = heartbeatService(db); for (let i = 0; i < 3; i++) { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); } };
    const next = async () => (await runsOf(id)).filter(run => run.agentId === t.otherAgentId);
    await expect.poll(async () => { await settle(); return (await next()).map(run => [run.status, run.errorCode]); }, { timeout: 15_000 }).toEqual([["cancelled", "issue_blocked"]]);
    expect((await now(id)).status).toBe("blocked");
    expect((await runsOf(id)).filter(run => run.startedAt)).toEqual([]);
    // Set free, the new agent begins, and hears what was written to the first one.
    await patch(t.person, id, { status: "todo" });
    await expect.poll(async () => { await settle(); return (await next())[1]?.status; }, { timeout: 15_000 }).toBe("succeeded");
    expect((((await next())[1]!.contextSnapshot?.paperclipWake as { comments: Array<{ body: string }> }).comments).map(comment => comment.body)).toEqual([WORDS]);
  }, 90_000);

  it.each([["goes along to another agent", false], ["doesn't, when the person stopped that run before", true]] as const)("a message that joined the waiting run of an assignment %s", async (_name, stopped) => {
    const t = await setup(), id = await assigned(t), heartbeat = heartbeatService(db);
    await say(t.person, id, WORDS);
    await expect.poll(async () => (await db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`)).map(wake => wake.status).sort(), { timeout: 15_000 }).toEqual(["coalesced", "queued"]);
    if (stopped) { const r = await request(t.person).post(`/api/heartbeat-runs/${(await runsOf(id))[0]!.id}/cancel`).send({}); expect(r.status, JSON.stringify(r.body)).toBe(200); }
    await patch(t.person, id, { assigneeAgentId: t.otherAgentId });
    t.free();
    const begun = async () => (await runsOf(id)).filter(run => run.agentId === t.otherAgentId && run.startedAt && run.contextSnapshot?.wakeReason !== "missing_issue_comment");
    await expect.poll(async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); return (await begun())[0]?.status; }, { timeout: 40_000 }).toBe("succeeded");
    expect((((await begun())[0]!.contextSnapshot?.paperclipWake as { comments?: Array<{ body: string }> } | undefined)?.comments ?? []).map(comment => comment.body)).toEqual(stopped ? [] : [WORDS]);
    expect((await runsOf(id)).filter(run => run.agentId === t.workerId && run.startedAt)).toEqual([]);
  }, 90_000);

  it.each([
    ["after Stop", true, false], ["without Stop", false, false], ["after Stop and a new message", true, true],
  ] as const)("what the third agent hears when the second never began: %s", async (_name, stop, writeAgain) => {
    const t = await setup(), id = await message(t), heartbeat = heartbeatService(db);
    const [third] = await db.insert(agents).values({ companyId: t.companyId, name: "Third worker", role: "engineer", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "0"], cwd: tmpdir() }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } } }).returning();
    const busy = await db.insert(heartbeatRuns).values([t.otherAgentId, third!.id].map(agentId => ({ companyId: t.companyId, agentId, status: "running", startedAt: new Date() }))).returning();
    const waiting = async (agentId: string) => (await runsOf(id)).find(run => run.agentId === agentId && run.status === "queued");
    const [original] = await runsOf(id);
    expect(original!.contextSnapshot?.wakeCommentIds).toHaveLength(1);
    await patch(t.person, id, { assigneeAgentId: t.otherAgentId });
    await expect.poll(async () => (await waiting(t.otherAgentId))?.contextSnapshot?.handedOverCommentIds, { timeout: 15_000 })
      .toEqual(original!.contextSnapshot?.wakeCommentIds);
    if (stop) await request(t.person).post(`/api/heartbeat-runs/${(await waiting(t.otherAgentId))!.id}/cancel`).send({}).expect(200);
    await patch(t.person, id, { assigneeAgentId: third!.id });
    await expect.poll(() => waiting(third!.id), { timeout: 15_000 }).toBeDefined();
    const receivingId = (await waiting(third!.id))!.id, more = "Please add May.";
    if (writeAgain) {
      const next = await say(t.person, id, more);
      await expect.poll(async () => (await waiting(third!.id))?.contextSnapshot?.wakeCommentIds, { timeout: 15_000 }).toContain(next);
    }
    for (const run of busy) await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
    t.free();
    const receiving = async () => (await runsOf(id)).find(run => run.id === receivingId);
    await expect.poll(async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); return (await receiving())?.status; }, { timeout: 40_000 }).toBe("succeeded");
    expect((await runsOf(id)).filter(run => run.startedAt && run.agentId !== third!.id)).toEqual([]);
    const wake = (await receiving())!.contextSnapshot?.paperclipWake as { comments?: Array<{ body: string }> };
    expect((wake.comments ?? []).map(comment => comment.body)).toEqual(writeAgain ? [more] : stop ? [] : [WORDS]);
  }, 90_000);

  it.each([false, true])("hands on a message named again by its author after Stop, unless stopped again: %s", async stoppedAgain => {
    const t = await setup(), id = await message(t), heartbeat = heartbeatService(db);
    const [original] = await runsOf(id), commentId = original!.contextSnapshot!.wakeCommentId as string;
    const stop = (runId: string) => request(t.person).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
    await stop(original!.id);
    // Repeat the message request itself. A plain task Retry names the run, not the message.
    await heartbeat.wakeup(t.workerId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: PERSON, payload: { issueId: id, commentId, mutation: "comment" },
      contextSnapshot: { issueId: id, taskId: id, commentId, wakeCommentId: commentId, source: "issue.comment", wakeReason: "issue_commented" } });
    await queued(id);
    const retried = (await runsOf(id)).find(run => run.status === "queued")!;
    expect(retried.contextSnapshot?.wakeCommentIds).toEqual([commentId]);
    if (stoppedAgain) await stop(retried.id);
    await patch(t.person, id, { assigneeAgentId: t.otherAgentId });
    t.free();
    const next = async () => (await runsOf(id)).find(run => run.agentId === t.otherAgentId);
    await expect.poll(async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); return (await next())?.status; }, { timeout: 40_000 }).toBe("succeeded");
    const wake = (await next())!.contextSnapshot?.paperclipWake as { comments?: Array<{ body: string }> };
    expect((wake.comments ?? []).map(comment => comment.body)).toEqual(stoppedAgain ? [] : [WORDS]);
  }, 90_000);

  it("hands the waiting messages on in the order the person chose", async () => {
    const t = await setup(), id = await message(t), list = `/api/issues/${id}/queued-comments`;
    const first = (await runsOf(id))[0]!.contextSnapshot!.wakeCommentId;
    const second = await say(t.person, id, "First check March.");
    await expect.poll(async () => (await runsOf(id))[0]!.contextSnapshot?.wakeCommentIds, { timeout: 15_000 }).toEqual([first, second]);
    const { queueId, revision } = (await request(t.person).get(list).expect(200)).body;
    await request(t.person).put(`${list}/order`).send({ queueId, revision, orderedCommentIds: [second, first] }).expect(200);
    expect((await runsOf(id))[0]!.contextSnapshot?.wakeCommentIds).toEqual([second, first]);
    await patch(t.person, id, { assigneeAgentId: t.otherAgentId });
    t.free();
    const next = async () => (await runsOf(id)).find(run => run.agentId === t.otherAgentId);
    await expect.poll(async () => (await next())?.status, { timeout: 40_000 }).toBe("succeeded");
    const wake = (await next())!.contextSnapshot?.paperclipWake as { comments: Array<{ body: string }> };
    expect(wake.comments.map(comment => comment.body)).toEqual(["First check March.", WORDS]);
  }, 90_000);

  it("a note written with the hand-over reaches the agent that gets the task back", async () => {
    const t = await setup(), id = await message(t), heartbeat = heartbeatService(db);
    const [other] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.otherAgentId, status: "running", startedAt: new Date() }).returning();
    const bodies = async (run: typeof heartbeatRuns.$inferSelect | undefined) => (await db.select({ id: issueComments.id, body: issueComments.body }).from(issueComments).where(eq(issueComments.issueId, id)))
      .filter(comment => (run?.contextSnapshot?.wakeCommentIds as string[] | undefined)?.includes(comment.id)).map(comment => comment.body).sort();
    const waiting = async (agentId: string) => bodies((await runsOf(id)).filter(run => run.agentId === agentId && run.status === "queued").at(-1));
    const NOTE = "Send it to the printer.", MORE = "In colour.";
    await patch(t.person, id, { assigneeAgentId: t.otherAgentId, comment: NOTE });
    await expect.poll(() => waiting(t.otherAgentId), { timeout: 15_000 }).toEqual([WORDS, NOTE].sort());
    await say(t.person, id, MORE);
    await expect.poll(() => waiting(t.otherAgentId), { timeout: 15_000 }).toEqual([WORDS, NOTE, MORE].sort());
    // The second agent hasn't begun. The page ends its waiting run before it gives the task back.
    await patch(t.person, id, { assigneeAgentId: t.workerId });
    await expect.poll(async () => (await runsOf(id)).filter(run => run.agentId === t.workerId && run.status === "queued").length, { timeout: 15_000 }).toBe(1);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, other!.id));
    t.free();
    const begun = async () => (await runsOf(id)).filter(run => run.startedAt && run.contextSnapshot?.wakeReason !== "missing_issue_comment");
    await expect.poll(async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); return (await begun())[0]?.status; }, { timeout: 40_000 }).toBe("succeeded");
    const heard = (await begun()).map(run => [run.agentId === t.workerId ? "first" : "second",
      ...((run.contextSnapshot?.paperclipWake as { comments?: Array<{ body: string }> } | undefined)?.comments ?? []).map(comment => comment.body)]);
    expect(heard.filter(([, ...messages]) => messages.length > 0)).toEqual([["first", WORDS, NOTE, MORE]]);
    expect(heard.filter(([agent]) => agent === "second")).toEqual([]);
  }, 90_000);

  // The messages went along to an agent that hasn't begun yet, and the person deletes some of them. The agent begins all the same, and hears the rest.
  const GONE = "Never mind.";
  type Way = "thread" | "queue" | "at the save";
  it.each<[string, string[], Way, "message" | "note" | "third"]>([
    ["one of two", [GONE, WORDS], "thread", "message"], ["the last one of two", [WORDS, GONE], "thread", "message"], ["one of two, in the list of waiting messages", [GONE, WORDS], "queue", "message"],
    ["the only one", [GONE], "thread", "message"], ["the only one, in the list of waiting messages", [GONE], "queue", "message"], ["both", [GONE, GONE], "thread", "message"],
    ["the only one, while the hand-over is being saved", [GONE], "at the save", "message"], ["the note sent with the hand-over", [GONE], "thread", "note"],
    ["one of two, by a third agent's turn", [GONE, WORDS], "thread", "third"],
  ])("a message that is deleted after the hand-over doesn't keep the next agent from starting: %s", async (_name, words, way, how) => {
    const t = await setup(), id = (await t.task()).id, heartbeat = heartbeatService(db), written: string[] = [];
    const [third] = await db.insert(agents).values({ companyId: t.companyId, name: "Third worker", role: "engineer", status: "idle", adapterType: "process", permissions: {},
      adapterConfig: { command: process.execPath, args: ["-e", "0"], cwd: tmpdir() }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } } }).returning();
    const busy = await db.insert(heartbeatRuns).values([t.otherAgentId, third!.id].map(agentId => ({ companyId: t.companyId, agentId, status: "running", startedAt: new Date() }))).returning();
    const requests = () => db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`);
    const waiting = async (agentId: string) => (await runsOf(id)).filter(run => run.agentId === agentId && run.status === "queued").map(run => run.contextSnapshot?.wakeCommentIds);
    if (how !== "note") for (const body of words) {
      written.push(await say(t.person, id, body));
      // The next message joins the run of the first one. The page ends that run itself at the hand-over and names it to the next agent's run.
      await expect.poll(async () => [await waiting(t.workerId), (await requests()).length], { timeout: 15_000 }).toEqual([[written], written.length]);
    }
    await patch(t.person, id, { assigneeAgentId: t.otherAgentId, ...(how === "note" ? { comment: GONE } : {}) });
    if (how === "note") written.push((await db.select().from(issueComments).where(eq(issueComments.issueId, id)))[0]!.id);
    await expect.poll(() => waiting(t.otherAgentId), { timeout: 15_000 }).toEqual([written]);
    if (how === "third") { await patch(t.person, id, { assigneeAgentId: third!.id }); await expect.poll(() => waiting(third!.id), { timeout: 15_000 }).toEqual([written]); }
    for (const [index, body] of words.entries()) if (body === GONE) {
      const list = `/api/issues/${id}/queued-comments`;
      if (way === "at the save") { await db.update(issueComments).set({ deletedAt: new Date(), body: "" }).where(eq(issueComments.id, written[index]!)); continue; }
      const { queueId, revision } = way === "queue" ? (await request(t.person).get(list)).body : { queueId: null, revision: null };
      const r = way === "queue" ? await request(t.person).delete(`${list}/${written[index]}`).send({ queueId, revision }) : await request(t.person).delete(`/api/issues/${id}/comments/${written[index]}`);
      expect(r.status, JSON.stringify(r.body)).toBe(200);
    }
    for (const run of busy) await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
    t.free();
    const next = async () => (await runsOf(id)).filter(run => run.agentId === (how === "third" ? third!.id : t.otherAgentId) && run.contextSnapshot?.wakeReason !== "missing_issue_comment");
    await expect.poll(async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); return (await next()).filter(run => run.finishedAt).length; }, { timeout: 40_000 }).toBeGreaterThan(0);
    const [run] = await next();
    expect([run!.status, run!.errorCode], run!.error ?? "").toEqual(["succeeded", null]);
    expect(((run!.contextSnapshot?.paperclipWake as { comments?: Array<{ body: string }> } | undefined)?.comments ?? []).map(comment => comment.body)).toEqual(words.filter(body => body !== GONE));
    expect((await now(id)).status).not.toBe("blocked");
  }, 90_000);

  it("a message that is deleted after the hand-over to a paused agent leaves nothing waiting, as when nobody had written", async () => {
    const t = await setup(), id = await message(t);
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.otherAgentId));
    await patch(t.person, id, { assigneeAgentId: t.otherAgentId });
    const requests = async () => (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, t.otherAgentId))).map(wake => wake.status);
    await expect.poll(requests, { timeout: 15_000 }).toEqual(["deferred_issue_execution"]);
    const [written] = await db.select().from(issueComments).where(eq(issueComments.issueId, id));
    const r = await request(t.person).delete(`/api/issues/${id}/comments/${written!.id}`); expect(r.status, JSON.stringify(r.body)).toBe(200);
    expect(await requests()).toEqual(["cancelled"]);
  }, 90_000);

  /** Somebody else gives the task away while her message waits. The second agent has had its first turn, and works elsewhere when she says something there. */
  async function messageLeftBehind(t: T) {
    const id = await message(t), heartbeat = heartbeatService(db);
    const written = (await runsOf(id))[0]!.contextSnapshot!.wakeCommentId as string;
    await patch(t.board(OTHER), id, { assigneeAgentId: t.otherAgentId });
    t.free();
    const theirs = async () => (await runsOf(id)).filter(run => run.agentId === t.otherAgentId);
    const settled = async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); };
    await expect.poll(async () => { await settled(); return (await theirs())[0]?.status; }, { timeout: 40_000 }).toBe("succeeded");
    const [busy] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.otherAgentId, status: "running", startedAt: new Date() }).returning();
    const own = async (key: string) => (await theirs()).find(run => run.contextSnapshot?.[key]);
    return { id, written, theirs, settled, own, begin: () => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busy!.id)),
      card: (kind: "confirmation" | "question" = "confirmation") => issueThreadInteractionService(db).create({ id, companyId: t.companyId }, kind === "confirmation"
        ? { kind: "request_confirmation", continuationPolicy: "wake_assignee", payload: { version: 1, prompt: "Shall I send it?" } }
        : { kind: "ask_user_questions", continuationPolicy: "wake_assignee", addresseeUserId: PERSON, payload: { version: 1, questions: [{ id: "month", prompt: "Which month?",
          selectionMode: "single", required: true, options: [{ id: "march", label: "March" }, { id: "april", label: "April" }] }] } }, { agentId: t.otherAgentId }) };
  }
  const heardIn = (run: typeof heartbeatRuns.$inferSelect | undefined) =>
    ((run?.contextSnapshot?.paperclipWake as { comments?: Array<{ body: string }> } | undefined)?.comments ?? []).map(comment => comment.body);

  it.each<[string, "accept" | "cancel" | "document", Way]>([
    ["she accepts a card", "accept", "thread"], ["she accepts a card, and the message is deleted while that is being saved", "accept", "at the save"],
    ["she takes a card back", "cancel", "thread"], ["she asks about a word in a document", "document", "thread"],
  ])("what the person says besides a waiting message isn't lost when she deletes that message: %s", async (_name, what, way) => {
    const t = await setup(), { id, written, settled, own, begin, card } = await messageLeftBehind(t);
    if (what === "document") await heartbeatService(db).wakeup(t.otherAgentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", allowRunCoalescing: false,
      requestedByActorType: "user", requestedByActorId: PERSON, payload: { issueId: id, annotationCommentId: randomUUID(), annotationReaction: "question", mutation: "annotation_reaction" },
      contextSnapshot: { issueId: id, taskId: id, annotationCommentId: randomUUID(), annotationReaction: "question", annotationReactionUserId: PERSON,
        source: "issue.document_annotation_reaction", wakeReason: "issue_commented" } });
    else { const r = await request(t.person).post(`/api/issues/${id}/interactions/${(await card(what === "cancel" ? "question" : "confirmation")).id}/${what}`).send({}); expect(r.status, JSON.stringify(r.body)).toBe(200); }
    const key = what === "document" ? "annotationCommentId" : "interactionId";
    await expect.poll(async () => (await own(key))?.status, { timeout: 15_000 }).toBe("queued");
    if (way === "at the save") await db.update(issueComments).set({ deletedAt: new Date(), body: "" }).where(eq(issueComments.id, written));
    else { const r = await request(t.person).delete(`/api/issues/${id}/comments/${written}`); expect(r.status, JSON.stringify(r.body)).toBe(200); }
    await begin();
    await expect.poll(async () => { await settled(); return (await own(key))?.finishedAt; }, { timeout: 40_000 }).toBeTruthy();
    const run = await own(key);
    expect([run!.status, run!.errorCode, heardIn(run)], run!.error ?? "").toEqual(["succeeded", null, []]);
  }, 90_000);

  it("a message that waits goes along with the person's next one, after an answer that didn't bring it", async () => {
    const t = await setup(), { id, theirs, settled, own, begin, card } = await messageLeftBehind(t), MORE = "And May, please.";
    await request(t.person).post(`/api/issues/${id}/interactions/${(await card()).id}/accept`).send({}).expect(200);
    await expect.poll(async () => (await own("interactionId"))?.status, { timeout: 15_000 }).toBe("queued");
    await begin();
    await expect.poll(async () => { await settled(); return (await own("interactionId"))?.status; }, { timeout: 40_000 }).toBe("succeeded");
    await say(t.person, id, MORE);
    await expect.poll(async () => { await settled(); return (await theirs()).filter(run => run.finishedAt).flatMap(heardIn); }, { timeout: 40_000 }).toContain(MORE);
    const told = (await theirs()).filter(run => run.contextSnapshot?.wakeReason !== "missing_issue_comment").map(heardIn).filter(words => words.length);
    expect(told).toEqual([[WORDS, MORE]]);
  }, 90_000);

  /** Somebody else gives the task away while her message waits, and the second agent works on it until the test sets it free. */
  async function secondAgentAtWork(t: T) {
    const id = await message(t), heartbeat = heartbeatService(db);
    const written = (await runsOf(id))[0]!.contextSnapshot!.wakeCommentId as string;
    await patch(t.board(OTHER), id, { assigneeAgentId: t.otherAgentId });
    const theirs = async () => (await runsOf(id)).filter(run => run.agentId === t.otherAgentId);
    await expect.poll(async () => { await heartbeat.resumeQueuedRuns(); return t.started().includes((await theirs())[0]?.id ?? ""); }, { timeout: 40_000 }).toBe(true);
    const saved = async () => (await db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id}
      and ${agentWakeupRequests.status} = 'deferred_issue_execution'`)).map(wake => (wake.payload?._paperclipWakeContext ?? {}) as Record<string, unknown>);
    const ended = async () => { t.free(); await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); };
    return { id, written, theirs, saved, ended };
  }
  const remove = async (t: T, id: string, comment: string, way: Way) => {
    if (way === "at the save") { await db.update(issueComments).set({ deletedAt: new Date(), body: "" }).where(eq(issueComments.id, comment)); return; }
    const r = await request(t.person).delete(`/api/issues/${id}/comments/${comment}`); expect(r.status, JSON.stringify(r.body)).toBe(200);
  };

  it.each<[string, Way]>([["on the page", "thread"], ["just before the agent begins", "at the save"]])(
    "a change of status that waits behind the agent's own run starts it also when the message that went along is deleted %s", async (_name, way) => {
      const t = await setup(), { id, written, theirs, saved, ended } = await secondAgentAtWork(t), [first] = await theirs();
      await block(t, id);
      await patch(t.person, id, { status: "todo" });
      await expect.poll(async () => (await saved()).map(context => context.wakeCommentIds), { timeout: 15_000 }).toEqual([[written]]);
      await remove(t, id, written, way);
      await expect.poll(async () => { await ended(); return (await theirs()).filter(run => run.id !== first!.id && run.contextSnapshot?.wakeReason === "issue_status_changed")
        .map(run => [run.status, run.errorCode, heardIn(run)]); }, { timeout: 40_000 }).toEqual([["succeeded", null, []]]);
    }, 90_000);

  it.each(["a question on a document", "a decision on an approval"])("%s that waits behind the agent's own run is not lost with a message that is deleted", async what => {
    const t = await setup(), { id, written, theirs, saved, ended } = await secondAgentAtWork(t), key = what === "a question on a document" ? "annotationCommentId" : "approvalId", value = randomUUID();
    const reason = key === "approvalId" ? "approval_approved" : "issue_commented";
    await heartbeatService(db).wakeup(t.otherAgentId, { source: "automation", triggerDetail: "system", reason, requestedByActorType: "user", requestedByActorId: PERSON,
      ...(key === "approvalId" ? { approvalDecisionWake: true } : { allowRunCoalescing: false }),
      payload: { issueId: id, [key]: value, ...(key === "approvalId" ? { approvalStatus: "approved" } : { annotationReaction: "question", mutation: "annotation_reaction" }) },
      contextSnapshot: { issueId: id, taskId: id, [key]: value, wakeReason: reason, ...(key === "approvalId" ? { source: "approval.approved", approvalStatus: "approved" }
        : { source: "issue.document_annotation_reaction", annotationReaction: "question", annotationReactionUserId: PERSON }) } });
    await expect.poll(async () => (await saved()).length, { timeout: 15_000 }).toBe(1);
    // Her change of status brings the message that still waited, and joins the request that is saved already.
    await block(t, id);
    await patch(t.person, id, { status: "todo" });
    await expect.poll(async () => (await saved()).some(context => (context.wakeCommentIds as string[] | undefined)?.includes(written)), { timeout: 15_000 }).toBe(true);
    await remove(t, id, written, "thread");
    await expect.poll(async () => { await ended(); return (await theirs()).filter(run => run.contextSnapshot?.[key] === value).map(run => [run.status, run.errorCode]); },
      { timeout: 40_000 }).toEqual([["succeeded", null]]);
  }, 90_000);

  it("a message that is edited after the hand-over reaches the next agent as it reads now", async () => {
    const t = await setup(), id = await message(t), heartbeat = heartbeatService(db), list = `/api/issues/${id}/queued-comments`;
    const [other] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.otherAgentId, status: "running", startedAt: new Date() }).returning();
    await patch(t.person, id, { assigneeAgentId: t.otherAgentId });
    const next = async () => (await runsOf(id)).filter(run => run.agentId === t.otherAgentId)[0];
    await expect.poll(async () => (await next())?.contextSnapshot?.wakeCommentIds, { timeout: 15_000 }).toHaveLength(1);
    const { queueId, revision, entries } = (await request(t.person).get(list)).body;
    const r = await request(t.person).patch(`${list}/${entries[0].comment.id}`).send({ queueId, revision, body: "Please add May." }); expect(r.status, JSON.stringify(r.body)).toBe(200);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, other!.id));
    t.free();
    await expect.poll(async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); return (await next())?.status; }, { timeout: 40_000 }).toBe("succeeded");
    expect(((await next())!.contextSnapshot?.paperclipWake as { comments: Array<{ body: string }> }).comments.map(comment => comment.body)).toEqual(["Please add May."]);
  }, 90_000);

  it("starts the agent when the person starts it on the task afterwards", async () => {
    const { t, id, waiting } = await play(dependency, async (t, id) => { await block(t, id); await start(t, id); });
    const own = async () => (await runsOf(id)).find(run => run.id !== waiting.id && run.invocationSource === "on_demand");
    await expect.poll(async () => Boolean(await own()), { timeout: 15_000 }).toBe(true);
    await ended((await own())!.id);
    expect(t.started()).toContain((await own())!.id);
  }, 90_000);

  it("starts the task again when the person moves it on, after its old run ended", async () => {
    const { t, id, waiting } = await play(dependency, (t, id) => block(t, id));
    expect(waiting.status).toBe("cancelled");
    await patch(t.person, id, { status: "todo" }); await expect.poll(async () => (await runsOf(id)).length, { timeout: 15_000 }).toBeGreaterThan(1);
    const next = (await runsOf(id)).find(run => run.id !== waiting.id)!;
    await ended(next.id);
    expect(t.started()).toContain(next.id);
  }, 90_000);

  /** The regular look for tasks whose awaited tasks are done, and whatever it starts. */
  async function look(id: string) {
    const heartbeat = heartbeatService(db);
    await heartbeat.reconcileResolvedDependencyWakes({ issueId: id });
    await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions();
  }
  const startedOf = async (t: T, id: string) => (await runsOf(id)).filter(run => t.started().includes(run.id) &&
    ["issue_blockers_resolved", "issue_status_changed"].includes(String(run.contextSnapshot?.wakeReason)));

  it.each<[string, Act, string | null]>([
    ["Blocked, with what it waits for", (t, id) => block(t, id), ACTION.action],
    ["Blocked once more, without a word", (t, id) => patch(t.person, id, { status: "blocked" }), null],
    ["only what it waits for", (t, id) => patch(t.person, id, { unblockDescriptor: ACTION }), ACTION.action],
  ])("the regular look for finished tasks doesn't start the task either, until the person sets it free: %s", async (_name, act, action) => {
    const { t, id } = await play(dependency, act);
    await look(id); await look(id);
    const task = await now(id);
    expect([task.status, task.unblockDescriptor?.action ?? null, (await runsOf(id)).length]).toEqual(["blocked", action, 1]);

    await patch(t.person, id, { status: "todo" });
    await expect.poll(async () => (await runsOf(id)).length, { timeout: 15_000 }).toBeGreaterThan(1);
    await ended((await runsOf(id))[1]!.id); await look(id);
    expect(await startedOf(t, id)).toHaveLength(1);
  }, 90_000);

  // The page sends only the list; another client can say Blocked with it.
  it.each([["with Blocked", { status: "blocked" }], ["only the task, as the page does", {}]])("the same finished task starts it when the person names that task again, %s", async (_how, said) => {
    const { t, id } = await play(dependency, (t, id) => block(t, id));
    await look(id);
    const [awaited] = await db.select().from(issueRelations).where(eq(issueRelations.relatedIssueId, id));
    await patch(t.person, id, { ...said, blockedByIssueIds: [awaited!.issueId] });
    await expect.poll(async () => (await runsOf(id)).length, { timeout: 15_000 }).toBeGreaterThan(1);
    await ended((await runsOf(id))[1]!.id);
    expect(await startedOf(t, id)).toHaveLength(1);
  }, 90_000);

  it("waits for a task that isn't done yet when the person only names it afterwards, and starts at its end", async () => {
    let next = "";
    const { t, id, waiting } = await play(dependency, async (t, id) => {
      await block(t, id);
      next = (await t.task({ title: "Not done yet", assigneeAgentId: null })).id;
      await patch(t.person, id, { blockedByIssueIds: [next] });
    });
    expect([waiting.status, (await now(id)).status]).toEqual(["cancelled", "blocked"]);
    await look(id);
    expect(t.started().filter(run => run === waiting.id), "nothing started before").toEqual([]);
    await patch(t.person, next, { status: "done" });
    await expect.poll(async () => (await runsOf(id)).length, { timeout: 15_000 }).toBeGreaterThan(1);
    await ended((await runsOf(id)).at(-1)!.id);
    expect(await startedOf(t, id)).toHaveLength(1);
  }, 90_000);
});
