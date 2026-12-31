// Fork: a message starts a run of its own when its author isn't the person the waiting try works for, on both roads to the
// queue: the board's comment route, and a wake that doesn't pass it. Whatever becomes of the try, the message gets its run.
// Real PostgreSQL, route, planner, queue and worker; the agent's work is a small process.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { issueRoutes } from "../../routes/issues.js";
import { errorHandler } from "../../middleware/index.js";
import { findAutomaticSteeringHead, readBoardQueuedComments } from "../../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { buildExecutionContinuation } from "../execution-continuation.js";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./run-admission.js";

type Run = typeof heartbeatRuns.$inferSelect;
type TaskStatus = "in_progress" | "todo" | "in_review" | "blocked";
const DONE = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"];
const ids = (run: Run) => (run.contextSnapshot as { wakeCommentIds?: string[] }).wakeCommentIds ?? [];
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a message while another person's try waits", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, heartbeat: ReturnType<typeof heartbeatService>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("waiting-try-person-");
    db = createDb(temporary.connectionString);
    heartbeat = heartbeatService(db);
  }, 120_000);
  afterEach(async () => { resetProcessRunAdmissionForTests(); await heartbeat.drainActiveRunExecutions(); });
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await temporary?.cleanup(); });

  /** Her first run has failed and the server has planned the next one. No run starts until `go`. */
  async function planned(status: TaskStatus, options: { retryReason?: string; errorCode?: string; tryFails?: boolean } = {}) {
    closeProcessRunAdmission();
    const companyId = randomUUID(), agentId = randomUUID(), [she, he] = [`she-${randomUUID()}`, `he-${randomUUID()}`];
    await db.insert(companies).values({ id: companyId, name: "Company", issuePrefix: `W${companyId.replaceAll("-", "").slice(0, 7)}`, defaultResponsibleUserId: she });
    for (const id of [she!, he!]) {
      await db.insert(authUsers).values({ id, name: id, email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "admin" });
    }
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", options.tryFails ? "process.exit(1)" : "console.log('done')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    const [task] = await db.insert(issues).values({ companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: she }).returning();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: req.get("x-user"), companyIds: [companyId], isInstanceAdmin: false, source: "session",
        memberships: [{ companyId, membershipRole: "admin", status: "active" }] } as Express.Request["actor"];
      next();
    });
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    const scope = { companyId, agentId, issueId: task!.id };
    const wakes = () => db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)).orderBy(asc(agentWakeupRequests.createdAt));
    const runs = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(asc(heartbeatRuns.createdAt), asc(heartbeatRuns.id));
    const names = (wake: typeof agentWakeupRequests.$inferSelect, id: string) => JSON.stringify(wake.payload).includes(id);
    /** By the board's comment route, until its wake is admitted. */
    async function writes(person: string, body: string) {
      const res = await request(app).post(`/api/issues/${task!.id}/comments`).set("x-user", person).send({ body });
      expect(res.status, JSON.stringify(res.body)).toBe(201);
      await expect.poll(async () => (await wakes()).some(wake => names(wake, res.body.id) && (wake.runId || wake.status !== "queued")), { timeout: 15_000 }).toBe(true);
      return res.body.id as string;
    }
    /** By a wake that doesn't pass the board's route. */
    async function wakesWith(author: { user?: string; agent?: string }, body: string) {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId: task!.id, authorType: author.user ? "user" : "agent",
        authorUserId: author.user, authorAgentId: author.agent, body }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: author.user ? "user" : "agent", requestedByActorId: author.user ?? author.agent,
        payload: { issueId: task!.id, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId: task!.id, taskId: task!.id, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      return comment!.id;
    }
    const first = await writes(she!, "She asks.");
    const [source] = await runs(), now = new Date();
    await db.update(heartbeatRuns).set({ status: "failed", startedAt: now, finishedAt: now, errorCode: options.errorCode ?? "adapter_failed",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } }).where(eq(heartbeatRuns.id, source!.id));
    await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: now }).where(eq(agentWakeupRequests.id, source!.wakeupRequestId!));
    await db.update(issues).set({ status, executionRunId: source!.id }).where(eq(issues.id, task!.id));
    const plan = await heartbeat.scheduleBoundedRetry(source!.id, { delayMs: 3_600_000, maxAttempts: 1,
      retryReason: options.retryReason ?? "transient_failure" } as never);
    if (plan.outcome !== "scheduled") throw new Error(JSON.stringify(plan));
    /** The server's own work, until the run with this message has ended. */
    async function go(message: string) {
      resetProcessRunAdmissionForTests();
      await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 7_200_000));
      await expect.poll(async () => {
        await heartbeat.resumeQueuedRuns();
        await heartbeat.drainActiveRunExecutions();
        return (await runs()).some(run => ids(run).includes(message) && DONE.includes(run.status));
      }, { timeout: 20_000 }).toBe(true);
    }
    return { ...scope, she: she!, he: he!, first, planId: plan.run!.id, runs, wakes, writes, wakesWith, go };
  }
  type Case = Awaited<ReturnType<typeof planned>>;
  const seen = async (c: Case) => (await c.runs()).map(run => `${run.status}/${run.errorCode} for=${run.responsibleUserId === c.she ? "her" : "him"} started=${!!run.startedAt} retry=${!!run.retryOfRunId} messages=${ids(run).length}`).join("\n");

  /** His message has one started run, for him alone, and no run of hers took it in. */
  async function hasItsRun(c: Case, his: string[]) {
    const runs = await c.runs(), report = await seen(c), carrying = runs.filter(run => ids(run).some(id => his.includes(id)));
    expect(carrying, report).toHaveLength(1);
    expect(carrying[0], report).toMatchObject({ responsibleUserId: c.he, startedAt: expect.any(Date) });
    expect(ids(carrying[0]!), report).toEqual(his);
    expect((await c.wakes()).filter(wake => ["queued", "deferred_issue_execution"].includes(wake.status) && his.some(id => JSON.stringify(wake.payload).includes(id))),
      "nothing of his waits").toEqual([]);
    return carrying[0]!;
  }

  const roads = ["the board's route", "a wake past it"] as const, statuses = ["in_progress", "todo", "in_review", "blocked"] as const;
  it.each(roads.flatMap(road => statuses.flatMap(status => (["succeeds", "fails for good", "is stopped"] as const).map(end => [road, status, end] as const))))(
    "gets a run of its own: by %s, the task %s, and her try %s", async (road, status, end) => {
      const c = await planned(status, { tryFails: end === "fails for good" });
      const his = road === roads[0] ? await c.writes(c.he, "He asks.") : await c.wakesWith({ user: c.he }, "He asks.");
      const waiting = (await c.runs()).filter(run => !DONE.includes(run.status));
      for (const run of waiting) if (run.responsibleUserId === c.she) expect(ids(run), await seen(c)).not.toContain(his);
      if (end === "is stopped") await heartbeat.cancelRun(waiting.find(run => run.responsibleUserId === c.she)!.id, "Stopped by the board");
      await c.go(his);
      await hasItsRun(c, [his]);
    }, 60_000);

  it("gets a run of its own when her try is refused at its time", async () => {
    // This kind of try goes on only while the task is in progress.
    const c = await planned("in_progress", { retryReason: "max_turns_continuation" });
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, c.issueId));
    const his = await c.writes(c.he, "He asks.");
    await c.go(his);
    expect((await c.runs()).find(run => run.id === c.planId), await seen(c)).toMatchObject({ status: "cancelled", errorCode: "issue_not_in_progress" });
    await hasItsRun(c, [his]);
  }, 60_000);

  it("keeps two of his messages together, and her try opens without them", async () => {
    const c = await planned("todo");
    const his = [await c.writes(c.he, "He asks."), await c.writes(c.he, "He adds.")];
    const opening = async (run: Run) => (await buildExecutionContinuation({ db, companyId: c.companyId, issueId: c.issueId, agentId: c.agentId,
      runId: run.id, context: run.contextSnapshot!, summary: null, exposeLowTrustRaw: false }));
    const plan = (await c.runs()).find(run => run.id === c.planId)!;
    expect(await opening(plan)).toMatchObject({ objective: "She asks.", messages: [{ id: c.first }] });
    await c.go(his[1]!);
    const own = await hasItsRun(c, his);
    expect((await opening(own)).messages.map(message => message.id)).toEqual(expect.arrayContaining([c.first, ...his]));
  }, 60_000);

  it("a second server opens her retry after his comment commits but before its wake", async () => {
    const c = await planned("in_progress");
    const author = { companyId: c.companyId, issueId: c.issueId, authorType: "user" as const, authorUserId: c.he };
    const [older, his] = await db.insert(issueComments).values([
      { ...author, body: "Earlier context.", createdAt: new Date(0) }, { ...author, body: "His new request." },
    ]).returning();
    const other = createDb(temporary.connectionString);
    try {
      const [retry] = await other.update(heartbeatRuns).set({ status: "running", startedAt: new Date() })
        .where(eq(heartbeatRuns.id, c.planId)).returning();
      const opening = await buildExecutionContinuation({ db: other, companyId: c.companyId, issueId: c.issueId, agentId: c.agentId,
        runId: c.planId, context: retry!.contextSnapshot!, summary: null, exposeLowTrustRaw: false });
      expect(opening.messages.map(message => message.id)).toEqual([older!.id, c.first]);
      expect(opening.objective).toBe("She asks.");
      expect(JSON.stringify(opening)).not.toContain(his!.body);
    } finally { await other.$client.end(); }
  });

  it("neither automatic steering nor a retry's saved history spends his waiting message", async () => {
    const c = await planned("in_progress"), his = await c.writes(c.he, "He asks.");
    const [issue] = await db.update(issues).set({ executionRunId: c.planId }).where(eq(issues.id, c.issueId)).returning();
    const [retry] = await db.update(heartbeatRuns).set({ status: "running", runtimeMode: "native", startedAt: new Date(Date.now() + 1000) })
      .where(eq(heartbeatRuns.id, c.planId)).returning();
    expect.soft(await findAutomaticSteeringHead(db, issue!, retry!, false)).toBeNull();
    expect(await findAutomaticSteeringHead(db, issue!, { ...retry!, responsibleUserId: c.he }, false)).toMatchObject({ commentId: his });
    const board = await readBoardQueuedComments({ executor: db, issue: issue!, activeRun: retry!, steeringDisposition: "available",
      actor: { actorType: "user", actorId: c.he, agentId: null, agentApiKeyId: null, runId: null } });
    expect.soft(board.entries[0]).toMatchObject({ comment: { id: his }, automaticHold: "next_run" });
    // Even an older server that submitted the whole sentence did not start his run.
    const [comment] = await db.select().from(issueComments).where(eq(issueComments.id, his));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(Date.now() + 2000),
      contextSnapshot: { ...retry!.contextSnapshot, executionContinuation: { messages: [{ id: his, body: comment!.body }] } },
      runnerProfileJson: { nativeDeliveredContinuationMessages: { [his]: comment!.updatedAt.toISOString() } },
    }).where(eq(heartbeatRuns.id, c.planId));
    expect(await deliveredQueuedCommentIds(db, { companyId: c.companyId, issueId: c.issueId, agentId: c.agentId, commentIds: [his] })).toEqual(new Set());
  });

  it.each(roads)("still takes in her own second message by %s", async road => {
    const c = await planned("todo");
    const second = road === roads[0] ? await c.writes(c.she, "She adds.") : await c.wakesWith({ user: c.she }, "She adds.");
    expect(ids((await c.runs()).find(run => run.id === c.planId)!)).toEqual([c.first, second]);
    await c.go(second);
    expect((await c.runs()).filter(run => ids(run).includes(second)), await seen(c)).toHaveLength(1);
  }, 60_000);

  it("still takes in an agent's message and the system's wake", async () => {
    const c = await planned("todo"), peer = randomUUID();
    await db.insert(agents).values({ id: peer, companyId: c.companyId, name: "Peer", status: "idle" });
    const note = await c.wakesWith({ agent: peer }, "The peer reports.");
    await heartbeat.wakeup(c.agentId, { source: "automation", triggerDetail: "system", reason: "issue_status_changed", requestedByActorType: "system",
      payload: { issueId: c.issueId }, contextSnapshot: { issueId: c.issueId, taskId: c.issueId, wakeReason: "issue_status_changed" } });
    expect(ids((await c.runs()).find(run => run.id === c.planId)!)).toEqual([c.first, note]);
    expect(await c.runs()).toHaveLength(2);
    expect((await c.wakes()).filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
    await c.go(note);
    expect((await c.runs()).find(run => run.id === c.planId)).toMatchObject({ status: "succeeded", responsibleUserId: c.she });
  }, 60_000);

  it("still takes his message into a waiting run that is no retry, which then works for him", async () => {
    const c = await planned("todo");
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, c.planId));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, c.issueId));
    const second = await c.writes(c.she, "She asks again."), his = await c.writes(c.he, "He asks.");
    await c.go(his);
    const last = (await c.runs()).find(run => ids(run).includes(his))!;
    expect(ids(last), await seen(c)).toEqual([second, his]);
    expect(last).toMatchObject({ responsibleUserId: c.he, status: "succeeded" });
  }, 60_000);

  it("gets a run of its own when the waiting try names nobody, since the try works for the task's person as it starts", async () => {
    const c = await planned("todo");
    await db.update(heartbeatRuns).set({ responsibleUserId: null }).where(eq(heartbeatRuns.companyId, c.companyId));
    const his = await c.writes(c.he, "He asks.");
    await c.go(his);
    await hasItsRun(c, [his]);
    const plan = (await c.runs()).find(run => run.id === c.planId)!;
    expect(plan, await seen(c)).toMatchObject({ status: "succeeded", responsibleUserId: c.she });
    expect(ids(plan)).toEqual([c.first]);
  }, 60_000);

  it("still rechecks a usage wait at once when he writes", async () => {
    const c = await planned("todo", { retryReason: "provider_limit_wait", errorCode: "provider_limit_wait" });
    const at = async () => (await c.runs()).find(run => run.id === c.planId)!.scheduledRetryAt!.getTime();
    expect(await at()).toBeGreaterThan(Date.now() + 60_000);
    await c.writes(c.he, "He asks.");
    await expect.poll(at, { timeout: 10_000 }).toBeLessThanOrEqual(Date.now());
  }, 60_000);
});
