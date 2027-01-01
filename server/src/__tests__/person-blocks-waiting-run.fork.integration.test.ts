import { randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { asc, desc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, agents, approvals, assets, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueApprovals, issueAttachments, issueComments, issueRelations, issues,
  provisionProcessWorkClaims } from "@paperclipai/db";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { approvalRoutes } from "../routes/approvals.js";
import { issueRoutes } from "../routes/issues.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests, stopControllerInstanceLease,
  tickControllerInstanceLease } from "../services/controller-instance-lease.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { heartbeatService } from "../services/heartbeat.js";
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
    return { companyId, workerId, otherAgentId, agent: asAgent(workerId, busyRun!.id), asAgent, board, person: board(PERSON), started, task, free, busyWith: busyWith.id, busyRun: busyRun!.id,
      /** The agent works on one more task: its runs wait at the same place again. */
      async workAgain() {
        writeFileSync(hold, "");
        const more = await task({ title: "One more task" }), before = started().length;
        await heartbeatService(db).wakeup(workerId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: more.id },
          contextSnapshot: { issueId: more.id, taskId: more.id, wakeReason: "issue_assigned" } });
        await expect.poll(() => started().length, { timeout: 30_000 }).toBe(before + 1);
        return asAgent(workerId, (await runsOf(more.id))[0]!.id);
      } };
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

  /** A person approves what the agent asked for on this task. */
  async function approve(t: T, id: string) {
    const [approval] = await db.insert(approvals).values({ companyId: t.companyId, type: "request_board_approval", requestedByAgentId: t.workerId, status: "pending", payload: { title: "Send it" } }).returning();
    await db.insert(issueApprovals).values({ companyId: t.companyId, issueId: id, approvalId: approval!.id });
    const r = await request(t.person).post(`/api/approvals/${approval!.id}/approve`).send({}); expect(r.status, JSON.stringify(r.body)).toBe(200);
  }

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
  /** An attempt on this task that failed a minute ago. */
  async function failedBefore(t: T, id: string) {
    const before = new Date(Date.now() - 60_000);
    return (await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.workerId, issueId: id, status: "failed", invocationSource: "assignment",
      createdAt: before, startedAt: before, finishedAt: before, contextSnapshot: { issueId: id, taskId: id } }).returning())[0];
  }
  /** The run that waits is a retry, planned for an hour later. */
  const plannedAgain = (queue: Queue): Queue => async t => {
    const id = await queue(t), failed = await failedBefore(t, id);
    await db.update(heartbeatRuns).set({ retryOfRunId: failed!.id, status: "scheduled_retry", scheduledRetryAt: new Date(Date.now() + 3_600_000), scheduledRetryAttempt: 1, scheduledRetryReason: "transient_failure" })
      .where(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${id} and ${heartbeatRuns.finishedAt} is null`);
    return id;
  };
  const blockThenRetryNow: Act = async (t, id) => {
    await block(t, id);
    const r = await request(t.person).post(`/api/issues/${id}/scheduled-retry/retry-now`).send({});
    expect([r.status, r.body.outcome], JSON.stringify(r.body)).toEqual([200, "promoted"]);
  };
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

  /** A wake waits behind the task's own run, the person blocks the task, and then that run ends. */
  async function behindOwnRun(t: T, ask: (id: string) => Promise<unknown>) {
    const id = t.busyWith; await ask(id);
    const wake = async () => (await db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`)
      .orderBy(desc(agentWakeupRequests.requestedAt)).limit(1))[0]!;
    await expect.poll(async () => (await wake()).status, { timeout: 15_000 }).toBe("deferred_issue_execution");
    const { id: wakeId } = await wake();
    await block(t, id);
    free(); await ended(t.busyRun);
    const run = async () => (await runsOf(id)).find(run => run.wakeupRequestId === wakeId);
    return { id, async started() {
      await expect.poll(async () => { await look(id); return Boolean(await run()); }, { timeout: 30_000 }).toBe(true);
      await ended((await run())!.id);
      return t.started().includes((await run())!.id);
    } };
  }

  it.each(["todo", "in_progress"])("keeps a start that waited behind the task's own run when the person blocked it, until the task is free: %s", async status => {
    const t = await setup(), { id, started } = await behindOwnRun(t, id => start(t, id));
    await look(id);
    expect((await runsOf(id)).map(run => run.id)).toEqual([t.busyRun]);
    expect(await now(id)).toMatchObject({ status: "blocked", unblockDescriptor: ACTION });
    await patch(t.person, id, { status });
    expect(await started()).toBe(true);
  }, 90_000);

  it("starts as before for another agent's comment that waited there", async () => {
    const t = await setup(), other = await t.task({ title: "The other agent's task", assigneeAgentId: t.otherAgentId });
    await heartbeatService(db).wakeup(t.otherAgentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: other.id },
      contextSnapshot: { issueId: other.id, taskId: other.id, wakeReason: "issue_assigned" } });
    await expect.poll(() => t.started().length, { timeout: 30_000 }).toBe(2);
    const [theirs] = await runsOf(other.id);
    const { started } = await behindOwnRun(t, id => say(t.asAgent(t.otherAgentId, theirs!.id), id, "My part is done."));
    expect(await started()).toBe(true);
  }, 90_000);

  it.each<[string, Queue, Act]>([
    ["nobody blocks the task", dependency, async () => {}],
    ["the person takes the Blocked back", dependency, async (t, id) => { await block(t, id); await patch(t.person, id, { status: "todo" }); }],
    ["the person writes afterwards", dependency, async (t, id) => { await block(t, id); await say(t.person, id, "Now it can go on."); }],
    ["the person then approves what the agent asked for", dependency, async (t, id) => { await block(t, id); await approve(t, id); }],
    ["the person then approves it, and the run carries their message", message, async (t, id) => { await block(t, id); await approve(t, id); }],
    ["the person then presses Retry", dependency, async (t, id) => { await block(t, id);
      const r = await request(t.person).post(`/api/issues/${id}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: (await runsOf(id))[0]!.id });
      expect([r.status, r.body.accepted], JSON.stringify(r.body)).toEqual([202, true]); }],
    ["the person then presses Retry now on a planned run", plannedAgain(assigned), blockThenRetryNow],
    ["the person then presses Retry now on a planned run that carries their message", plannedAgain(message), blockThenRetryNow],
    ["the agent itself moves the task with the message to the backlog", message, (t, id) => patch(t.agent, id, { status: "backlog" })],
    ["the agent itself blocks the task", dependency, (t, id) => patch(t.agent, id, { status: "blocked", unblockDescriptor: { owner: { agentId: t.workerId }, action: "Look again." } })],
    ["the same request names a finished task to wait for", dependency, async (t, id) => block(t, id,
      { blockedByIssueIds: [(await t.task({ title: "Done before", status: "done", assigneeAgentId: null })).id] })],
  ])("starts the waiting run as before: %s", async (_name, queue, act) => {
    const { t, waiting } = await play(queue, act);
    expect(t.started(), "the waiting run started").toContain(waiting.id);
    expect(waiting.status).toBe("succeeded");
  }, 90_000);

  it.each<[string, Queue]>([
    ["of the person who blocks", message],
    ["of another person", t => message(t, t.board(OTHER))],
    ["beside the awaited task's end", dependencyAndMessage],
  ])("keeps a message until the person sets the task free: %s", async (_name, queue) => {
    const { t, id, waiting, task } = await play(queue, (t, id) => block(t, id));
    expect([waiting.status, waiting.errorCode, task.status, task.unblockDescriptor?.action]).toEqual(["cancelled", "issue_blocked", "blocked", ACTION.action]);
    expect(t.started()).not.toContain(waiting.id);
    const [words] = await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, id));
    await patch(t.person, id, { status: "todo" });
    const next = async () => (await runsOf(id)).find(run => run.id !== waiting.id && JSON.stringify(run.contextSnapshot).includes(words!.id));
    await expect.poll(async () => Boolean(await next()), { timeout: 30_000 }).toBe(true);
    await ended((await next())!.id);
    expect(t.started()).toContain((await next())!.id);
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

  describe("a message that waits behind the Blocked", () => {
    const LINE = { reason: "task_blocked", message: "Your message waits: the task is set to Blocked." };
    const queue = async (t: T, id: string) => { const r = await request(t.person).get(`/api/issues/${id}/queued-comments`); expect(r.status, JSON.stringify(r.body)).toBe(200);
      return { messages: r.body.entries.map((entry: { comment: { id: string } }) => entry.comment.id), wait: r.body.executionWait ?? null }; };
    const carried = (run: { contextSnapshot: Record<string, unknown> | null }) => [...new Set([run.contextSnapshot?.wakeCommentIds ?? [], run.contextSnapshot?.wakeCommentId ?? []].flat())] as string[];
    /** The runs that started, without the server's own question afterwards what became of the task. */
    const starts = async (t: T, id: string) => (await runsOf(id)).filter(run => t.started().includes(run.id) && !["issue_disposition_repair", "issue_review_path_lost"].includes(String(run.contextSnapshot?.wakeReason)));
    const saved = async (id: string) => (await db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id} and ${agentWakeupRequests.status} = 'deferred_issue_execution'`)).length;
    /** Everything that is due has started and ended. */
    const settled = (t: T, id: string, reached: () => Promise<void>) => expect.poll(async () => { await look(id); return reached().then(() => "reached", (error: Error) => error.message); }, { timeout: 40_000, interval: 200 }).toBe("reached");

    /** Two people write, the task is blocked, and the agent gets free. */
    async function held(waitsFor?: string) {
      const t = await setup(), id = (await t.task()).id, first = await say(t.person, id, WORDS);
      await queued(id);
      const second = await say(t.board(OTHER), id, "And May."), [run] = await runsOf(id);
      await expect.poll(async () => carried((await runsOf(id))[0]!), { timeout: 15_000 }).toEqual([first, second]);
      const open = waitsFor ? (await t.task({ title: waitsFor, assigneeAgentId: null })).id : null;
      await (open ? patch(t.person, id, { status: "blocked", blockedByIssueIds: [open] }) : block(t, id));
      const before = await queue(t, id);
      t.free(); await ended(run!.id); await look(id);
      expect([(await runsOf(id)).map(run => run.status), (await now(id)).status, await saved(id)]).toEqual([["cancelled"], "blocked", 2]);
      const shown = { messages: [first, second], wait: LINE };
      expect([before, await queue(t, id)], "both writers see it from the Blocked on").toEqual([shown, shown]);
      return { t, id, first, second, open };
    }
    type Held = Awaited<ReturnType<typeof held>>;

    it.each<[string, (h: Held) => Promise<unknown>, string?]>([
      ["a person sets it to todo", ({ t, id }) => patch(t.person, id, { status: "todo" })],
      ["a person sets it to in progress", ({ t, id }) => patch(t.person, id, { status: "in_progress" })],
      ["a person sets it to in review", ({ t, id }) => patch(t.person, id, { status: "in_review" })],
      ["the agent itself sets it to todo from another task", async ({ t, id }) => { await patch(await t.workAgain(), id, { status: "todo" }); t.free(); }],
      ["the task it waits for is done", ({ t, open }) => patch(t.person, open!, { status: "done" }), "Awaited task"],
      // The run that never started is no attempt: Retry names the one that failed before it.
      ["a person presses Retry", async ({ t, id }) => { const failed = await failedBefore(t, id);
        const r = await request(t.person).post(`/api/issues/${id}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: failed!.id });
        expect([r.status, r.body.accepted], JSON.stringify(r.body)).toEqual([202, true]); }],
      ["a person approves what the agent asked for", ({ t, id }) => approve(t, id)],
      ["a person writes again", ({ t, id }) => say(t.person, id, "Now it can go on.")],
      ["a person sets it to done, which such a message reopens", ({ t, id }) => patch(t.person, id, { status: "done" })],
    ])("goes out once, in order, when %s", async (_name, out, waitsFor) => {
      const h = await held(waitsFor), { t, id, first, second } = h;
      await out(h);
      await settled(t, id, async () => expect((await starts(t, id)).flatMap(carried)).toEqual(expect.arrayContaining([first, second])));
      await settled(t, id, async () => expect([await saved(id), (await runsOf(id)).filter(run => ["queued", "running"].includes(run.status)).length]).toEqual([0, 0]));
      const runs = await starts(t, id);
      expect(runs.filter(run => !carried(run).length), "no start without a message").toEqual([]);
      expect(runs.flatMap(carried).filter(message => [first, second].includes(message)), "each once, the older one first").toEqual([first, second]);
      for (const run of runs) if (carried(run).length === 1) expect(run.responsibleUserId).toBe(carried(run)[0] === second ? OTHER : PERSON);
      expect(await queue(t, id)).toEqual({ messages: [], wait: null });
    }, 90_000);

    it("waits under its own writer's name, also when nothing is left of that person's request", async () => {
      const t = await setup(), id = (await t.task()).id, first = await say(t.person, id, WORDS);
      await queued(id);
      const second = await say(t.board(OTHER), id, "And May."), [run] = await runsOf(id);
      await expect.poll(async () => carried((await runsOf(id))[0]!), { timeout: 15_000 }).toEqual([first, second]);
      // No route leaves a run like that today. The run still has the message, and its request no longer says so.
      await db.update(agentWakeupRequests).set({ runId: null }).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id} and ${agentWakeupRequests.requestedByActorId} = ${OTHER}`);
      await block(t, id);
      t.free(); await ended(run!.id); await look(id);
      const waiting = await db.select({ by: agentWakeupRequests.requestedByActorId, message: sql<string>`${agentWakeupRequests.payload}->>'commentId'` }).from(agentWakeupRequests)
        .where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id} and ${agentWakeupRequests.status} = 'deferred_issue_execution'`);
      expect(new Set(waiting.map(row => `${row.by} ${row.message}`))).toEqual(new Set([`${PERSON} ${first}`, `${OTHER} ${second}`]));
      await patch(t.person, id, { status: "todo" });
      await settled(t, id, async () => expect((await starts(t, id)).flatMap(carried)).toEqual([first, second]));
      for (const row of await starts(t, id)) if (carried(row).length === 1) expect(row.responsibleUserId).toBe(carried(row)[0] === second ? OTHER : PERSON);
    }, 90_000);

    it("is asked for by name as soon as the task is open again, not at the next look at everything that waits", async () => {
      const { t, id } = await held(), asked = new Set<string>();
      const waiting = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${id} and ${agentWakeupRequests.status} = 'deferred_issue_execution'`);
      const stop = subscribeDatabaseWork(db, DELIVERY_QUEUES.deferredExecutionReceipts, (event, hints) => {
        if (event === "settled") for (const hint of hints ?? []) if (hint.startsWith("{")) asked.add(JSON.parse(hint).requestId);
      });
      await patch(t.person, id, { status: "in_progress" }).finally(stop);
      expect([...asked]).toEqual(expect.arrayContaining(waiting.map(request => request.id)));
    }, 90_000);

    it("waits in the backlog in the same way, and the page says so", async () => {
      const t = await setup(), id = await message(t), [run] = await runsOf(id), words = carried(run!);
      await patch(t.person, id, { status: "backlog" });
      const before = await queue(t, id);
      t.free(); await ended(run!.id); await look(id);
      const shown = { messages: words, wait: { ...LINE, message: "Your message waits: the task is in the backlog." } };
      expect([(await runsOf(id)).map(run => [run.status, run.errorCode]), (await now(id)).status, before, await queue(t, id)]).toEqual([[["cancelled", "issue_in_backlog"]], "backlog", shown, shown]);
      await patch(t.person, id, { status: "todo" });
      await settled(t, id, async () => expect([(await starts(t, id)).flatMap(carried), await queue(t, id)]).toEqual([words, { messages: [], wait: null }]));
    }, 90_000);

    // The history says when the task went to the backlog, and who moved it. Without that entry an older message would start its run there.
    it("is in the backlog only together with the history entry that says so", async () => {
      const t = await setup(), id = await message(t);
      let locked = () => {}, open = () => {};
      const isLocked = new Promise<void>(resolve => { locked = resolve; }), isOpen = new Promise<void>(resolve => { open = resolve; });
      const history = db.transaction(async tx => { await tx.execute(sql`lock table activity_log in exclusive mode`); locked(); await isOpen; });
      await isLocked;
      const moved = patch(t.person, id, { status: "backlog" });
      await expect.poll(async () => (await db.execute(sql`select 1 from pg_stat_activity where wait_event_type = 'Lock' and query ilike '%insert into "activity_log"%'`)).length,
        { timeout: 15_000 }).toBeGreaterThan(0).catch((error: unknown) => { open(); throw error; });
      const meanwhile = (await now(id)).status;
      open(); await Promise.all([history, moved]);
      expect([meanwhile, (await now(id)).status]).toEqual(["todo", "backlog"]);
      t.free();
    }, 90_000);

    it.each([["from the start", async (t: T) => (await t.task({ status: "backlog" })).id],
      ["since before it", async (t: T) => { const { id } = await t.task(); await patch(t.person, id, { status: "backlog" }); return id; }]] as const)("starts its run as before on a task that has been in the backlog %s", async (_since, task) => {
      const t = await setup(), id = await task(t), words = await say(t.person, id, WORDS);
      await queued(id); const [run] = await runsOf(id);
      t.free(); await ended(run!.id);
      expect([t.started().includes(run!.id), carried(run!)]).toEqual([true, [words]]);
    }, 90_000);

    it("ends with the task when a person cancels it", async () => {
      const { t, id } = await held();
      await patch(t.person, id, { status: "cancelled" });
      await settled(t, id, async () => expect(await saved(id)).toBe(0));
      expect([(await now(id)).status, await starts(t, id), await queue(t, id)]).toEqual(["cancelled", [], { messages: [], wait: null }]);
    }, 90_000);

    it("shows the line also behind the task's own run, and starts nothing when that one ends", async () => {
      const t = await setup(), id = t.busyWith, words = await say(t.person, id, WORDS);
      await expect.poll(async () => (await queue(t, id)).messages, { timeout: 15_000 }).toEqual([words]);
      await block(t, id);
      const before = await queue(t, id);
      t.free(); await ended(t.busyRun); await look(id);
      expect([(await runsOf(id)).length, (await now(id)).status]).toEqual([1, "blocked"]);
      expect([before, await queue(t, id)]).toEqual([{ messages: [words], wait: LINE }, { messages: [words], wait: LINE }]);
      await patch(t.person, id, { status: "todo" });
      await settled(t, id, async () => expect((await starts(t, id)).flatMap(carried)).toEqual([words]));
      expect(await queue(t, id)).toEqual({ messages: [], wait: null });
    }, 90_000);

    it("shows the line also for a message that joined a run for something else", async () => {
      const t = await setup(), id = await dependencyAndMessage(t), [words] = await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, id)), [run] = await runsOf(id);
      await expect.poll(async () => carried((await runsOf(id))[0]!), { timeout: 15_000 }).toEqual([words!.id]);
      await block(t, id);
      const before = await queue(t, id);
      t.free(); await ended(run!.id);
      expect([(await runsOf(id)).map(run => run.status), before, await queue(t, id)]).toEqual([["cancelled"], { messages: [words!.id], wait: LINE }, { messages: [words!.id], wait: LINE }]);
    }, 90_000);

    it("waits like a message when it is a decision on an approval, and goes out once", async () => {
      const t = await setup(), id = (await t.task()).id;
      await approve(t, id); await queued(id);
      await block(t, id); const [run] = await runsOf(id);
      t.free(); await ended(run!.id); await look(id);
      expect([(await runsOf(id)).map(run => run.status), (await now(id)).status, await saved(id)]).toEqual([["cancelled"], "blocked", 1]);
      await patch(t.person, id, { status: "in_progress" });
      const told = async () => (await starts(t, id)).filter(run => run.contextSnapshot?.approvalId);
      await settled(t, id, async () => expect([(await told()).length, await saved(id), (await runsOf(id)).filter(run => ["queued", "running"].includes(run.status)).length]).toEqual([1, 0, 0]));
      expect(await starts(t, id)).toHaveLength(1);
    }, 90_000);

    it("goes out at the end of the task it waits for also when something else joined its run last", async () => {
      const t = await setup(), id = (await t.task()).id, words = await say(t.person, id, WORDS);
      await queued(id); await approve(t, id);
      await expect.poll(async () => (await runsOf(id))[0]!.contextSnapshot?.wakeReason, { timeout: 15_000 }).toBe("approval_approved");
      const [run] = await runsOf(id), open = (await t.task({ title: "Awaited task", assigneeAgentId: null })).id;
      await patch(t.person, id, { status: "blocked", blockedByIssueIds: [open] });
      t.free(); await ended(run!.id); await look(id);
      expect([(await runsOf(id)).map(run => run.status), (await now(id)).status, await saved(id)]).toEqual([["cancelled"], "blocked", 2]);
      expect(await queue(t, id)).toEqual({ messages: [words], wait: LINE });
      await patch(t.person, open, { status: "done" });
      await settled(t, id, async () => expect([await saved(id), (await runsOf(id)).filter(run => ["queued", "running"].includes(run.status)).length]).toEqual([0, 0]));
      const runs = await starts(t, id);
      expect([runs.flatMap(carried), runs.filter(run => run.contextSnapshot?.approvalId).length]).toEqual([[words], 1]);
    }, 90_000);

    it.each([["with a note", null], ["naming an open task", "Awaited task"]])("waits also when its run is a retry that comes due behind the Blocked, %s", async (_how, names) => {
      const t = await setup(), id = await plannedAgain(message)(t), [words] = await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, id));
      const open = names ? (await t.task({ title: names, assigneeAgentId: null })).id : null;
      await (open ? patch(t.person, id, { status: "blocked", blockedByIssueIds: [open] }) : block(t, id));
      const retry = (await runsOf(id)).find(run => run.status === "scheduled_retry")!;
      await db.update(heartbeatRuns).set({ scheduledRetryAt: new Date(Date.now() - 1_000) }).where(eq(heartbeatRuns.id, retry.id));
      t.free(); await heartbeatService(db).promoteDueScheduledRetries(); await look(id);
      expect([(await runsOf(id)).find(run => run.id === retry.id)!.status, (await now(id)).status, await saved(id)]).toEqual(["cancelled", "blocked", 1]);
      expect(await queue(t, id)).toEqual({ messages: [words!.id], wait: LINE });
      await (open ? patch(t.person, open, { status: "done" }) : patch(t.person, id, { status: "in_progress" }));
      await settled(t, id, async () => expect([(await starts(t, id)).flatMap(carried), await saved(id)]).toEqual([[words!.id], 0]));
    }, 90_000);

    it("starts at once with the Blocked when both come in one save, with a file", async () => {
      const t = await setup(), id = await message(t), [waiting] = await runsOf(id);
      const [asset] = await db.insert(assets).values({ companyId: t.companyId, provider: "local_disk", objectKey: randomUUID(), contentType: "text/plain", byteSize: 4, sha256: "0".repeat(64), originalFilename: "may.txt", createdByUserId: PERSON }).returning();
      const [file] = await db.insert(issueAttachments).values({ companyId: t.companyId, issueId: id, assetId: asset!.id }).returning();
      await block(t, id, { comment: "Blocked, but look at May first.", attachmentIds: [file!.id] });
      await expect.poll(async () => carried((await runsOf(id))[0]!).length, { timeout: 15_000 }).toBe(2);
      t.free(); await ended(waiting!.id);
      expect(t.started()).toContain(waiting!.id);
    }, 90_000);

    it.each(["a start", "a message"])("doesn't hold up the end of a task that the person names afterwards: %s", async kept => {
      const t = await setup(), id = t.busyWith;
      const words = kept === "a start" ? (await start(t, id), null) : await say(t.person, id, WORDS);
      await expect.poll(() => saved(id), { timeout: 15_000 }).toBe(1);
      await block(t, id); t.free(); await ended(t.busyRun); await look(id);
      expect([(await runsOf(id)).length, await saved(id)]).toEqual([1, 1]);
      const awaited = (await t.task({ title: "Done before", status: "done", assigneeAgentId: null })).id;
      await patch(t.person, id, { status: "blocked", blockedByIssueIds: [awaited] });
      await settled(t, id, async () => expect([await saved(id), (await runsOf(id)).filter(run => ["queued", "running"].includes(run.status)).length]).toEqual([0, 0]));
      const later = (await starts(t, id)).slice(1);
      expect(later.filter(run => run.contextSnapshot?.wakeReason === "issue_blockers_resolved")).toHaveLength(1);
      expect(words ? later.flatMap(carried) : later.filter(run => run.contextSnapshot?.wakeReason !== "issue_blockers_resolved").length).toEqual(words ? [words] : 1);
    }, 90_000);
  });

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
