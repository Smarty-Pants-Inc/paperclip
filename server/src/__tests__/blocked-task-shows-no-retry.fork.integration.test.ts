import { randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issues, provisionProcessWorkClaims } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { registerControllerInstanceDb, registerControllerInstanceLeaseWork, resetControllerInstanceLeaseForTests, stopControllerInstanceLease,
  tickControllerInstanceLease } from "../services/controller-instance-lease.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// Fork. A run waits in the queue, a person sets its task to Blocked, and the run ends without having started. The person's own page must
// then show a blocked task, and no card that says something failed and offers Retry. The real routes, queue and claim; the agent is a real
// process that leaves a mark each time it starts. It works on another task and takes one run at a time, until the test sets it free.
suite.each([["one process", false], ["work shared across processes", true]])("the page of a task that a person blocked while its run waited, %s", (_mode, shared) => {
  const PERSON = "blocking-person";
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
    await db.insert(authUsers).values({ id: PERSON, name: PERSON, email: `${PERSON}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    if (shared) await share();
  }, 60_000);
  afterAll(async () => {
    if (db) await heartbeatService(db).drainActiveRunExecutions();
    await stopSharing?.();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
    vi.unstubAllEnvs();
  });

  let free = () => {};
  afterEach(() => free());
  async function setup() {
    const companyId = randomUUID(), workerId = randomUUID();
    const dir = mkdtempSync(join(tmpdir(), "mark-")), mark = join(dir, "started"), hold = join(dir, "hold");
    writeFileSync(hold, "");
    const script = `const fs = require("fs");
      const watcher = fs.watch(${JSON.stringify(dir)}, check);
      function check() { if (!fs.existsSync(${JSON.stringify(hold)})) watcher.close(); }
      fs.appendFileSync(${JSON.stringify(mark)}, process.env.PAPERCLIP_RUN_ID+"\\n");
      check();`;
    await db.insert(companies).values({ id: companyId, name: "Blocked by hand", issuePrefix: "BH" + companyId.slice(0, 8).toUpperCase(), requireBoardApprovalForNewAgents: false, defaultDecisionOwnerUserId: PERSON });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: workerId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "process", permissions: {},
      adapterConfig: { command: process.execPath, args: ["-e", script], cwd: dir }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1, wakeOnDemand: true } } });
    const person = express(); person.use(express.json());
    person.use((req, _res, next) => { (req as any).actor = { type: "board", source: "session", userId: PERSON, companyIds: [companyId], isInstanceAdmin: true,
      memberships: [{ companyId, membershipRole: "owner", status: "active" }] }; next(); });
    person.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1])); person.use(errorHandler);
    const started = () => existsSync(mark) ? readFileSync(mark, "utf8").trim().split("\n") : [];
    const task = async (values: Partial<typeof issues.$inferInsert> = {}) => (await db.insert(issues).values({ companyId, title: "Write the summary", status: "todo",
      assigneeAgentId: workerId, createdByUserId: PERSON, responsibleUserId: PERSON, originKind: "manual", ...values }).returning())[0]!;
    // The agent works on another task and takes one run at a time: everything else waits in the queue.
    const busyWith = await task({ title: "Another task" });
    await heartbeatService(db).wakeup(workerId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", payload: { issueId: busyWith.id },
      contextSnapshot: { issueId: busyWith.id, taskId: busyWith.id, wakeReason: "issue_assigned" } });
    await expect.poll(() => started().length, { timeout: 30_000 }).toBe(1);
    free = () => rmSync(hold, { force: true });
    return { companyId, workerId, person, started, task, free };
  }
  type T = Awaited<ReturnType<typeof setup>>;
  const runsOf = (issueId: string) => db.select().from(heartbeatRuns).where(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`).orderBy(asc(heartbeatRuns.createdAt));
  const now = async (id: string) => (await db.select().from(issues).where(eq(issues.id, id)))[0]!;
  const queued = (issueId: string) => expect.poll(async () => (await runsOf(issueId)).filter(r => r.status === "queued").length, { timeout: 15_000 }).toBe(1);
  /** The queue is asked until this run has ended, and once more for whatever its end let go. */
  async function ended(runId: string) {
    const heartbeat = heartbeatService(db);
    await expect.poll(async () => { await heartbeat.resumeQueuedRuns();
      return (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status; },
    { timeout: 40_000, interval: 200 }).not.toMatch(/queued|running/);
    await heartbeat.drainActiveRunExecutions(); await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions();
  }
  const patch = async (by: T["person"], id: string, body: Record<string, unknown>) => {
    const r = await request(by).patch(`/api/issues/${id}`).send(body); expect(r.status, JSON.stringify(r.body)).toBe(200); };
  const block = (t: T, id: string) => patch(t.person, id, { status: "blocked", unblockDescriptor: { owner: { userId: PERSON }, action: "Wait for my answer." } });
  const say = async (by: T["person"], id: string, body: string) => {
    const r = await request(by).post(`/api/issues/${id}/comments`).send({ body }); expect(r.status, JSON.stringify(r.body)).toBe(201); };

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
  type Queue = (t: T) => Promise<string>;
  /** The waiting run has ended without a start, because the person set the task to Blocked. */
  async function blockedByHand(queue: Queue) {
    const t = await setup(), id = await queue(t);
    const waiting = (await runsOf(id)).find(run => !run.finishedAt)!;
    await block(t, id); t.free(); await ended(waiting.id);
    expect((await runsOf(id)).map(run => [run.id, run.status, run.errorCode, run.startedAt])).toEqual([[waiting.id, "cancelled", "issue_blocked", null]]);
    expect((await now(id)).status).toBe("blocked");
    return { t, id };
  }
  /** What the task's own page and the task list are given for the card. */
  async function cards(t: T, id: string) {
    const page = await request(t.person).get(`/api/issues/${id}`), list = await request(t.person).get(`/api/companies/${t.companyId}/issues`);
    expect([page.status, list.status]).toEqual([200, 200]);
    return [page.body, (list.body as { id: string }[]).find(row => row.id === id)].map((row: any) =>
      ({ status: row.status, action: row.unblockDescriptor?.action, failed: row.interruption?.state === "failed",
        offersRetry: row.interruption?.canRetry === true, observed: row.interruption?.observedRunId ?? null }));
  }
  const waits: [string, Queue][] = [["for another task, which is done now", dependency], ["for its turn after the task was assigned", assigned]];

  it.each(waits)("shows no failure and offers no Retry for a run that never started: it waited %s", async (_name, queue) => {
    const { t, id } = await blockedByHand(queue);
    const blocked = { status: "blocked", action: "Wait for my answer.", failed: false, offersRetry: false, observed: null };
    expect(await cards(t, id)).toEqual([blocked, blocked]);
  }, 90_000);

  it.each(["a new assignment", "the server's replacement"])("still offers Retry for the earlier failure when %s never starts", async kind => {
    const t = await setup(), replacement = kind === "the server's replacement";
    const { id } = await t.task(replacement ? { status: "blocked" } : { assigneeAgentId: null });
    const before = new Date(Date.now() - 60_000);
    const [failed] = await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.workerId, issueId: id,
      invocationSource: "assignment", status: "failed", startedAt: before, createdAt: before, finishedAt: before,
      contextSnapshot: { issueId: id, taskId: id } }).returning();
    if (replacement) {
      // No person blocked it. The server checks the task again before starting its replacement.
      const reason = "native_safe_replacement";
      await db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: t.workerId, invocationSource: "automation",
        status: "queued", retryOfRunId: failed!.id, scheduledRetryReason: reason,
        contextSnapshot: { issueId: id, retryOfRunId: failed!.id, wakeReason: reason, retryReason: reason, forceFreshSession: true } });
    } else {
      await patch(t.person, id, { assigneeAgentId: t.workerId });
      await queued(id);
      await block(t, id);
    }
    const waiting = (await runsOf(id)).at(-1)!;
    t.free(); await ended(waiting.id);
    const cancelled = (await runsOf(id)).find(run => run.id === waiting.id)!;
    expect(cancelled).toMatchObject({ status: "cancelled", startedAt: null, errorCode: "issue_blocked" });
    if (replacement) expect(cancelled.error).toContain("before replacement dispatch");
    const earlier = { status: "blocked", failed: true, offersRetry: true, observed: failed!.id };
    expect(await cards(t, id)).toMatchObject([earlier, earlier]);
    const retry = await request(t.person).post(`/api/issues/${id}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: failed!.id });
    expect([retry.status, retry.body.accepted]).toEqual([202, true]);
  }, 90_000);

  it.each<[string, (t: T, id: string) => Promise<unknown>]>([
    ["sets it to todo", (t, id) => patch(t.person, id, { status: "todo" })],
    ["writes a message", (t, id) => say(t.person, id, "Now it can go on.")],
  ])("starts the work once when the person then %s", async (_name, act) => {
    const { t, id } = await blockedByHand(dependency);
    await act(t, id);
    // What the server asks for by itself when a turn left no decision is not a second start of this work.
    const asked = async () => (await runsOf(id)).slice(1).filter(run => run.contextSnapshot?.wakeReason !== "issue_disposition_repair");
    await expect.poll(async () => (await asked()).length, { timeout: 15_000 }).toBe(1);
    await ended((await asked())[0]!.id);
    expect((await asked()).map(run => [run.status, t.started().filter(started => started === run.id).length])).toEqual([["succeeded", 1]]);
    expect((await cards(t, id)).map(card => card.failed)).toEqual([false, false]);
  }, 90_000);
});
