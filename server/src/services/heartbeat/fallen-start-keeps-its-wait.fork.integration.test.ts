// Fork: a start that fell before its agent could begin has done nothing, but the task's next run stood at the back of the line, behind
// everybody who had come meanwhile. Now it goes on with the time the first one had waited. Real PostgreSQL, queue, worker and sweep; the
// sandbox provider is a stand-in at its plug-in's RPC edge.
import { randomUUID } from "node:crypto";
import { asc, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { heartbeatService } from "../heartbeat.js";
import { PluginWorkerUnavailableError } from "../plugin-worker-unavailable-error.js";
import { aliasedRun, queuedRunStalledSql } from "../recovery/stalled-queued-run-sql.js";
import { lineUpForSlots, readRunsWaitingForSlot, runSlotMemory, takeNextForSlot, waitsSinceSql } from "./run-slot-priority.js";

const ago = (minutes: number) => new Date(Date.now() - 60_000 * minutes);
type Priority = "critical" | "high" | "medium" | "low";
const newAgent = async (db: Db, companyId: string, patch: Partial<typeof agents.$inferInsert> = {}) => (await db.insert(agents).values({ companyId,
  name: randomUUID(), role: "engineer", status: "idle", adapterType: "process", adapterConfig: { command: "true" },
  runtimeConfig: { heartbeat: { maxConcurrentRuns: 9 } }, ...patch }).returning())[0]!.id;
/** A run of a task of its own that has waited for so many minutes. */
async function waits(db: Db, companyId: string, minutes: number, o: { agentId?: string; runId?: string; priority?: Priority; run?: object } = {}) {
  const agentId = o.agentId ?? await newAgent(db, companyId), issueId = randomUUID(), runId = o.runId ?? randomUUID();
  await db.insert(issues).values({ companyId, id: issueId, title: "Task", status: "todo", priority: o.priority ?? "medium", assigneeAgentId: agentId });
  await db.insert(heartbeatRuns).values({ companyId, agentId, id: runId, issueId, status: "queued", invocationSource: "automation", triggerDetail: "system",
    createdAt: ago(minutes), contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" }, ...o.run });
  return { agentId, issueId, runId };
}
/** Somebody has the only place. */
const takesThePlace = async (db: Db, companyId: string) => (await db.insert(heartbeatRuns).values({ companyId, agentId: await newAgent(db, companyId),
  status: "running", invocationSource: "automation", triggerDetail: "system", startedAt: new Date() }).returning())[0]!.id;
const ends = (db: Db, runId: string) => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));

describeEmbeddedPostgres("a start that falls on the way to its sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    t = await refusingSandboxTask(fixture);
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "1");
    // The case before may have left somebody in the only place.
    await t.db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]));
  });
  afterEach(async () => { await t?.close(); });

  const refused = () => new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "The call was refused before it was sent" });
  const stopped = () => new PluginWorkerUnavailableError({ pluginId: "boat", workerStatus: "stopped", message: "Plugin worker unavailable" });
  /** Two minutes later, when it no longer waits for the fallen run to settle. */
  async function check() {
    await advanceStoredTimeBesideWork(t.db, 120_000);
    await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
  }
  async function anotherAgentWrites() {
    const from = await newAgent(t.db, t.companyId);
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: from,
      body: "The numbers are in." }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "agent",
      requestedByActorId: from, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
  }
  const planned = () => t.heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 86_400_000));

  it.each([
    ["an agent", "the server's own check", refused, check],
    ["an agent", "a comment of another agent's", refused, anotherAgentWrites],
    ["an agent", "the planned retry", stopped, planned],
    // Her own words go before every task, and she still waits for the answer.
    ["a person", "the server's own check", refused, check],
    ["a person", "a comment of another agent's", refused, anotherAgentWrites],
    ["a person", "the planned retry", stopped, planned],
  ] as const)("comes back to its place in the line: asked for by %s, brought back by %s", async (who, _how, falls, comesBack) => {
    let fell = 0;
    t.provider.before = async method => {
      if (method !== "environmentAcquireLease") return;
      fell += 1;
      throw falls();
    };
    const first = await takesThePlace(t.db, t.companyId);
    await t.heartbeat.wakeup(t.agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      ...(who === "a person" ? { requestedByActorType: "user", requestedByActorId: t.owner } : { requestedByActorType: "system" }), payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_assigned" } });
    const [waited] = await t.runs();
    expect(waited, "it waits while the place is taken").toMatchObject({ status: "queued", startedAt: null });
    if (who === "an agent") await t.db.update(heartbeatRuns).set({ createdAt: ago(600) }).where(eq(heartbeatRuns.id, waited!.id));
    // Its turn comes, and the provider makes no sandbox for it. Meanwhile six others stand in the line: hours younger, or behind a person.
    await ends(t.db, first);
    await t.drain();
    expect((await t.runs())[0]).toMatchObject({ status: "failed", resultJson: { executionRecovery: { providerWorkStarted: false } } });
    expect(fell).toBe(1);
    const place = await takesThePlace(t.db, t.companyId), others = [];
    for (let n = 0; n < 6; n++) others.push((await waits(t.db, t.companyId, 300 - n, { priority: who === "a person" ? "critical" : "medium" })).runId);
    await comesBack();
    const next = (await t.runs()).at(-1)!;
    expect(next, "the next one waits").toMatchObject({ status: "queued", startedAt: null });
    expect(next.id).not.toBe(waited!.id);
    // The place is free again. Whoever starts first is the first in the line.
    await ends(t.db, place);
    const all = [next.id, ...others];
    await expect.poll(async () => {
      await t.heartbeat.resumeQueuedRuns();
      await t.heartbeat.drainActiveRunExecutions();
      return t.db.$count(heartbeatRuns, sql`${inArray(heartbeatRuns.id, all)} and ${isNotNull(heartbeatRuns.startedAt)}`);
    }, { timeout: 60_000 }).toBe(7);
    const started = await t.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(inArray(heartbeatRuns.id, all)).orderBy(asc(heartbeatRuns.startedAt));
    expect(started.map(run => all.indexOf(run.id))).toEqual([0, 1, 2, 3, 4, 5, 6]);
  }, 180_000);
});

describe("since when a run counts as waiting", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db, company: string, busy: string;
  beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("paperclip-fallen-start"); }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await database?.cleanup(); });
  beforeEach(async () => {
    db = createDb(database.connectionString, { maxConnections: 4 });
    await db.execute(sql`truncate table companies restart identity cascade`);
    company = (await db.insert(companies).values({ name: "Line", issuePrefix: "LI" }).returning())[0]!.id;
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "50");
    // An agent at work gets no place ahead of time: only the wait counts for what it has in the line.
    busy = await newAgent(db, company);
    await db.insert(heartbeatRuns).values({ companyId: company, agentId: busy, status: "running", invocationSource: "automation", triggerDetail: "system", startedAt: new Date() });
  });
  afterEach(async () => { vi.unstubAllEnvs(); await db.$client.end(); });

  const FELL = { status: "failed", errorCode: "setup_failed", resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } };
  /** An earlier run of this task: it came so many minutes ago, waited, and ended at once. */
  const earlier = (run: { issueId: string; agentId: string }, came: number, waited: number, o: object = {}) => db.insert(heartbeatRuns).values({
    companyId: company, agentId: run.agentId, issueId: run.issueId, invocationSource: "automation", triggerDetail: "system", createdAt: ago(came),
    startedAt: ago(came - waited), finishedAt: ago(came - waited), contextSnapshot: { issueId: run.issueId }, ...FELL, ...o });
  /** One that the check for passed-over runs took out of the line for a new one. */
  const GONE = { status: "cancelled", errorCode: "queued_run_stalled", startedAt: null, resultJson: null };
  /** A run that worked. */
  const WORKED = { status: "succeeded", errorCode: null, resultJson: null }, PERSON = "line-person";
  const person = () => db.insert(authUsers).values({ id: PERSON, name: "Person", email: "line-person@paperclip.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
  const request = async (run: { issueId: string }, by: object, minutes = 0) => (await db.insert(agentWakeupRequests).values({ companyId: company, agentId: busy,
    source: "automation", status: "failed", requestedAt: ago(minutes), payload: { issueId: run.issueId }, ...by }).returning())[0]!.id;
  const hers = async (run: { runId: string }) => (await line()).find(entry => entry.id === run.runId)!.person;
  const line = async () => lineUpForSlots(await readRunsWaitingForSlot(db, { cutoff: null }), new Set());
  /** Where a new run of ten minutes stands after these earlier ones: before those that waited longer than it, by minutes. */
  async function behind(tries: [came: number, waited: number, o?: object][]) {
    const marks = [700, 600, 500, 400, 300, 200, 100, 50, 5], ids = new Map<string, number>();
    for (const minutes of marks) ids.set((await waits(db, company, minutes, { agentId: busy })).runId, minutes);
    const its = await waits(db, company, 10, { agentId: busy });
    for (const [came, waited, o] of tries) await earlier(its, came, waited, o);
    const order = (await line()).map(run => run.id);
    return ids.get(order[order.indexOf(its.runId) - 1]!);
  }

  it.each<[string, [number, number, object?][], number]>([
    ["nothing before", [], 50],
    ["a fall after 590 minutes in the line", [[610, 599]], 700],
    ["one that waited 200 minutes and fell five days ago", [[7_200, 200]], 300],
    ["one that waited 480 minutes, of which the new one stood in the line, too", [[485, 480]], 500],
    ["two falls, together 420 minutes", [[440, 310], [125, 110]], 500],
    // Two runs of the agent can wait for one task side by side. That time counts once, and a younger one can go first.
    ["two falls that waited 200 of their minutes side by side", [[600, 360], [440, 210]], 400],
    ["two falls, of which one waited within the other's time", [[600, 300], [590, 250]], 400],
    ["a fall, and a younger start that went first and fell, too", [[610, 400], [8, 3]], 500],
    ["two falls, and a younger start that went first and fell as the third", [[630, 490], [100, 40], [8, 3]], 50],
    ["three falls in a row", [[640, 300], [330, 200], [125, 110]], 50],
    ["a fall after a turn that worked", [[640, 300, { status: "succeeded", errorCode: null, resultJson: null }], [330, 315]], 400],
    ["a turn that worked and failed", [[610, 599, { errorCode: "adapter_failed", resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: true } } }]], 50],
    ["a turn that failed and doesn't say so", [[610, 599, { errorCode: "adapter_failed", resultJson: null }]], 50],
    ["a fall, and then a turn that worked", [[640, 300], [330, 315, { status: "succeeded", errorCode: null, resultJson: null }]], 50],
    ["one that somebody stopped", [[610, 599, { status: "cancelled", errorCode: "cancelled" }]], 50],
    ["one that the sweep put a new one in the place of", [[300, 280, { status: "cancelled", errorCode: "queued_run_stalled", startedAt: null, resultJson: null }]], 300],
    ["two falls, and one between them that the sweep replaced", [[640, 200], [430, 150, { status: "cancelled", errorCode: "queued_run_stalled", startedAt: null, resultJson: null }], [270, 100]], 500],
    ["three falls, and one among them that the sweep replaced", [[640, 100], [530, 150, { status: "cancelled", errorCode: "queued_run_stalled", startedAt: null, resultJson: null }], [370, 100], [260, 100]], 50],
    ["one that never got its place", [[610, 599, { status: "cancelled", errorCode: "cancelled", startedAt: null, resultJson: null }]], 50],
  ])("%s", async (_what, tries, expected) => {
    expect(await behind(tries)).toBe(expected);
  });

  it("counts a person's request only until an agent could begin with it", async () => {
    await person();
    const its = await waits(db, company, 10, { agentId: busy });
    expect(await hers(its)).toBe(false);
    await earlier(its, 60, 1, { wakeupRequestId: await request(its, { requestedByActorType: "user", requestedByActorId: PERSON }) });
    expect(await hers(its)).toBe(true);
    await earlier(its, 50, 1);
    expect(await hers(its)).toBe(true);
    await earlier(its, 40, 1, { errorCode: "adapter_failed", resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: true } } });
    expect(await hers(its)).toBe(false);
    await earlier(its, 30, 1);
    expect(await hers(its)).toBe(false);
  });

  it.each<[string, [number, number, object][], number]>([
    ["only another agent's start fell", [[610, 599, {}]], 50],
    // The task went to another agent, who worked on it, and came back: that's new work.
    ["another agent has worked on the task since", [[200, 5, WORKED]], 50],
    ["another agent is at work on it", [[200, 5, { ...WORKED, status: "running", finishedAt: null }]], 50],
    // The other one's 150 minutes don't count.
    ["another agent's start fell since", [[200, 150, {}]], 500],
    ["another agent worked on it before the fall", [[600, 10, WORKED]], 500],
    ["another agent began only when the next run stood in the line", [[100, 95, WORKED]], 500],
  ])("knows whose wait it was: %s", async (what, others, expected) => {
    const other = await newAgent(db, company), own: [number, number][] = what.startsWith("only") ? [] : [[610, 400]];
    expect(await behind([...own, ...others.map(([came, waited, o]) => [came, waited, { ...o, agentId: other }] as [number, number, object])])).toBe(expected);
  });

  it("leaves a person's rank behind once another agent has worked on her task", async () => {
    await person();
    const critical = await waits(db, company, 240, { agentId: busy, priority: "critical" }), its = await waits(db, company, 10, { agentId: busy, priority: "low" });
    await earlier(its, 610, 400, { wakeupRequestId: await request(its, { requestedByActorType: "user", requestedByActorId: PERSON }) });
    expect((await line())[0]!.id).toBe(its.runId);
    await earlier(its, 200, 5, { ...WORKED, agentId: await newAgent(db, company) });
    expect(await hers(its)).toBe(false);
    expect((await line())[0]!.id).toBe(critical.runId);
  });

  it.each(["asked for it", "wrote into it", "asked for it, and the second try was its planned retry"])(
    "makes a new run nobody's own when a start fell that a person %s, another agent worked, and the second try fell, too", async how => {
      await person();
      const critical = await waits(db, company, 300, { agentId: busy, priority: "critical" }), its = await waits(db, company, 10, { agentId: busy, priority: "low" });
      const [said] = await db.insert(issueComments).values({ companyId: company, issueId: its.issueId, authorType: "user", authorUserId: PERSON,
        body: "And April, please.", createdAt: ago(605) }).returning();
      const [first] = await earlier(its, 610, 400, how.startsWith("wrote")
        ? { wakeupRequestId: await request(its, { requestedByActorType: "agent", requestedByActorId: busy }, 610),
          contextSnapshot: { issueId: its.issueId, wakeReason: "issue_commented", wakeCommentIds: [said!.id] } }
        : { wakeupRequestId: await request(its, { requestedByActorType: "user", requestedByActorId: PERSON }) }).returning();
      // The second try stood in the line before the other agent began, so it was still hers. What is made after it has fallen isn't.
      const second = { runId: randomUUID() };
      await earlier(its, 180, 90, { id: second.runId, status: "queued", startedAt: null, finishedAt: null, errorCode: null, resultJson: null,
        retryOfRunId: how.includes("planned retry") ? first!.id : null });
      await earlier(its, 135, 5, { ...WORKED, agentId: await newAgent(db, company) });
      expect(await hers(second)).toBe(true);
      await db.update(heartbeatRuns).set({ ...FELL, startedAt: ago(90), finishedAt: ago(90) }).where(eq(heartbeatRuns.id, second.runId));
      expect(await hers(its)).toBe(false);
      expect((await line())[0]!.id).toBe(critical.runId);
    });

  it("goes on with a turn of hers that was cut off when its retry fell, and then the check made the next run", async () => {
    await person();
    const its = await waits(db, company, 10, { agentId: busy });
    const [cut] = await earlier(its, 70, 1, { errorCode: "process_lost", resultJson: null,
      wakeupRequestId: await request(its, { requestedByActorType: "user", requestedByActorId: PERSON }) }).returning();
    expect(await hers(its)).toBe(false);
    await earlier(its, 60, 1, { retryOfRunId: cut!.id });
    expect(await hers(its)).toBe(true);
    await earlier(its, 40, 1, { ...WORKED, agentId: await newAgent(db, company) });
    expect(await hers(its)).toBe(false);
  });

  it("goes on with a person's request through a run that the sweep replaced, until somebody has worked on her task", async () => {
    await person();
    const its = await waits(db, company, 10, { agentId: busy });
    await earlier(its, 300, 10, { wakeupRequestId: await request(its, { requestedByActorType: "user", requestedByActorId: PERSON }) });
    await earlier(its, 280, 200, GONE);
    expect(await hers(its)).toBe(true);
    await earlier(its, 60, 5, { ...WORKED, agentId: await newAgent(db, company) });
    expect(await hers(its)).toBe(false);
  });

  it("goes on with what a person wrote into a start that fell, until an agent could read it", async () => {
    await person();
    const its = await waits(db, company, 10, { agentId: busy });
    // An agent's request stood in the line, and her comment joined it: the request isn't hers, her words are.
    const [said] = await db.insert(issueComments).values({ companyId: company, issueId: its.issueId, authorType: "user", authorUserId: PERSON,
      body: "And April, please.", createdAt: ago(65) }).returning();
    await earlier(its, 70, 10, { wakeupRequestId: await request(its, { requestedByActorType: "agent", requestedByActorId: busy }, 70),
      contextSnapshot: { issueId: its.issueId, wakeReason: "issue_commented", wakeCommentIds: [randomUUID(), said!.id] } });
    expect(await hers(its)).toBe(true);
    await earlier(its, 50, 1);
    expect(await hers(its)).toBe(true);
    await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, said!.id));
    expect(await hers(its)).toBe(false);
    await db.update(issueComments).set({ deletedAt: null }).where(eq(issueComments.id, said!.id));
    await earlier(its, 40, 1, WORKED);
    expect(await hers(its)).toBe(false);
  });

  it("ends a person's rank also for a run that waited already when the agent's other one went first and read her words", async () => {
    await person();
    const its = await waits(db, company, 10, { agentId: busy });
    await earlier(its, 60, 1, { wakeupRequestId: await request(its, { requestedByActorType: "user", requestedByActorId: PERSON }) });
    expect(await hers(its)).toBe(true);
    // Made after it, begun before it: first it falls, too, then it works.
    await earlier(its, 8, 1);
    expect(await hers(its)).toBe(true);
    await earlier(its, 6, 1, WORKED);
    expect(await hers(its)).toBe(false);
  });

  it("gives the longest wait's place to the one that fell, twice, and not to one that keeps falling", async () => {
    const old = await waits(db, company, 300, { agentId: busy }), its = await waits(db, company, 1, { agentId: busy });
    // Each of these goes first for another reason, but for the tenth place.
    for (let n = 0; n < 12; n++) await waits(db, company, 20);
    const tenth = async () => {
      const memory = { ...runSlotMemory(db), given: new Set(Array.from({ length: 9 }, () => randomUUID())) };
      return takeNextForSlot(await line(), memory, 10).id;
    };
    expect(await tenth()).toBe(old.runId);
    await earlier(its, 603, 600);
    expect(await tenth()).toBe(its.runId);
    await earlier(its, 2.5, 0.2);
    expect(await tenth()).toBe(its.runId);
    await earlier(its, 2, 0.2);
    expect(await tenth()).toBe(old.runId);
  });

  const LEFT = [false, "ok", "queued"], REPLACED = [true, "replaced_stalled_run", "cancelled"];
  /** Asks the sweep about a run that waits while only the server's own number limits the starts: whether it is stalled, what the
   * server's own check does, which starts nothing here itself, and what then becomes of the run. */
  async function sweeps(waiting: { issueId: string; runId: string }) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", undefined);
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    await person();
    await db.insert(companyMemberships).values({ companyId: company, principalType: "user", principalId: PERSON, status: "active", membershipRole: "operator" });
    await db.update(issues).set({ status: "in_progress", responsibleUserId: PERSON }).where(eq(issues.id, waiting.issueId));
    const service = heartbeatService(db, { runStartHandover: { isYielding: () => true, refreshIfStale: () => null } });
    return async () => {
      const [asked] = await db.select({ stalled: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) }).from(heartbeatRuns).where(eq(heartbeatRuns.id, waiting.runId));
      const outcome = (await service.checkAssignedWorkInvariant({ companyId: company, issueId: waiting.issueId }))?.outcome;
      return [asked!.stalled, outcome, (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waiting.runId)))[0]!.status];
    };
  }

  const asked = (run: { issueId: string }) => request(run, { requestedByActorType: "user", requestedByActorId: PERSON }, 300);
  it.each<[string, (run: { issueId: string; agentId: string }) => Promise<unknown>]>([
    ["had waited longer", run => earlier(run, 600, 569)],
    ["a person had asked for", async run => earlier(run, 300, 1, { wakeupRequestId: await asked(run) })],
    ["had got no computer", run => earlier(run, 300, 1, { errorCode: "environment_provider_unavailable" })],
  ])("leaves a waiting run in the line when starts came back and went before it that %s", async (_why, fell) => {
    const waiting = await waits(db, company, 200, { agentId: busy }), cameBack: Awaited<ReturnType<typeof waits>>[] = [], sweep = await sweeps(waiting);
    for (let n = 0; n < 5; n++) {
      const run = await waits(db, company, 30, { agentId: busy });
      await fell(run);
      cameBack.push(run);
    }
    // All five stand before it in the line, and they start one after the other.
    const order = (await line()).map(run => run.id);
    expect(order.at(-1)).toBe(waiting.runId);
    for (const [n, run] of cameBack.entries()) await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: ago(20 - n), finishedAt: ago(20 - n) })
      .where(eq(heartbeatRuns.id, run.runId));
    expect(await sweep()).toEqual(LEFT);
    // Had they been new, they would have passed it over, and it gets a new run.
    await db.delete(heartbeatRuns).where(sql`${inArray(heartbeatRuns.issueId, cameBack.map(run => run.issueId))} and ${heartbeatRuns.status} = 'failed'`);
    expect(await sweep()).toEqual(REPLACED);
  }, 60_000);

  // The sweep asks long after the starts, so it has to see the line as it was at each of them, down to its last rule. Five went
  // before a run that has waited 200 minutes; it gets a new one only when none of the five stood before it, by the line's order or
  // by the longest wait, which every tenth place goes to.
  type Waits = Awaited<ReturnType<typeof waits>>;
  const OWN_ID = "80000000-0000-4000-8000-000000000000", NO_COMPUTER = { errorCode: "environment_provider_unavailable" };
  const first = () => `0${randomUUID().slice(1)}`, last = () => `f${randomUUID().slice(1)}`;
  it.each<[string, number, (n: number, at: (minutes: number, ms?: number) => Date, waiting: Waits) => Promise<Waits>, ((run: Waits, n: number, waiting: Waits) => Promise<unknown>)?]>([
    ["with the time of a start that fell, all have waited exactly as long, and their IDs come first", 5, (n, at) => cameBackAt(n, at, 0, first())],
    ["one has waited exactly as long, and its ID comes first", 1, (n, at) => n < 4 ? isNew(at) : cameBackAt(n, at, 0, first())],
    ["one has waited exactly as long, and its ID comes last", 0, (n, at) => n < 4 ? isNew(at) : cameBackAt(n, at, 0, last())],
    ["one has waited a millisecond longer", 1, (n, at) => n < 4 ? isNew(at) : cameBackAt(n, at, -1, last())],
    ["one has waited a millisecond less", 0, (n, at) => n < 4 ? isNew(at) : cameBackAt(n, at, 1, first())],
    ["a younger start of each one's task had got no computer", 5, async n => {
      const run = await waits(db, company, 180 - n, { agentId: busy });
      await earlier(run, 170 - n, 2, NO_COMPUTER);
      return run;
    }],
    ["a younger start of each one's task got no computer only later", 0, n => waits(db, company, 180 - n, { agentId: busy }),
      (run, n) => earlier(run, 170 - n, 110, NO_COMPUTER)],
    ["a younger start of its own task got no computer only later", 5, async n => {
      const run = await waits(db, company, 100, { agentId: busy });
      await earlier(run, 600 - n, 300);
      return run;
    }, (_run, n, waiting) => n ? Promise.resolve() : earlier(waiting, 65, 2, NO_COMPUTER)],
    ["all have waited longer, but are less important", 5, async n => {
      const run = await waits(db, company, 100, { agentId: busy, priority: "low" });
      await earlier(run, 600 - n, 300);
      return run;
    }],
    ["all are more important, and a person's start of its own task falls only later", 5, () => waits(db, company, 100, { agentId: busy, priority: "high" }),
      async (_run, n, waiting) => n ? undefined : earlier(waiting, 66, 1, { wakeupRequestId: await request(waiting, { requestedByActorType: "user", requestedByActorId: PERSON }, 66) })],
    ["a person had asked for each one, and takes her message back only later", 5, (n, _at, _waiting) => herMessage(n, said => ({ payload: { commentId: said } }), () => ({})), run => takesBack(run)],
    ["a person had written into each one, and takes her words back only later", 5, (n, _at, _waiting) => herMessage(n, () => ({ requestedByActorType: "agent", requestedByActorId: busy }),
      said => ({ wakeCommentIds: [said] })), run => takesBack(run)],
    ["all have waited longer, while a start of its own task is still on its way, and falls only later", 5, async (n, _at, waiting) => {
      if (n === 0) await earlier(waiting, 300, 220, { status: "running", finishedAt: null, errorCode: null, resultJson: null });
      const run = await waits(db, company, 100, { agentId: busy });
      await earlier(run, 400 - n, 150);
      return run;
    }, (_run, n, waiting) => n ? Promise.resolve() : db.update(heartbeatRuns).set({ ...FELL, finishedAt: ago(60) })
      .where(sql`${heartbeatRuns.issueId} = ${waiting.issueId} and ${heartbeatRuns.status} = 'running'`)],
  ])("sees the line as it was when five went before a waiting run: %s", async (_what, before, comes, later) => {
    const now = Date.now(), at = (minutes: number, ms = 0) => new Date(now - 60_000 * minutes + ms);
    const waiting = await waits(db, company, 200, { agentId: busy, runId: OWN_ID, run: { createdAt: at(200) } }), five: Waits[] = [], sweep = await sweeps(waiting);
    // What its agent has at work began before all this, so only the five count.
    await db.update(heartbeatRuns).set({ startedAt: at(300) }).where(eq(heartbeatRuns.status, "running"));
    for (let n = 0; n < 5; n++) five.push(await comes(n, at, waiting));
    const order = await line(), its = order.find(run => run.id === waiting.runId)!;
    expect(five.filter(({ runId }) => order.some((run, place) => run.id === runId && (place < order.indexOf(its) || run.age < its.age)))).toHaveLength(before);
    for (const [n, run] of five.entries()) await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: at(75 - n), finishedAt: at(75 - n) })
      .where(eq(heartbeatRuns.id, run.runId));
    for (const [n, run] of five.entries()) await later?.(run, n, waiting);
    expect(await sweep()).toEqual(before ? LEFT : REPLACED);
    if (before) return;
    // Even then it loses no time: the new run stands where the old one stood.
    const marks = [await waits(db, company, 200, { agentId: busy, run: { createdAt: at(200, -1000) } }), await waits(db, company, 200, { agentId: busy, run: { createdAt: at(200, 1000) } })];
    const tasks: string[] = [marks[0]!.issueId, waiting.issueId, marks[1]!.issueId];
    expect((await line()).map(run => run.issueId).filter(id => tasks.includes(id!))).toEqual(tasks);
  }, 60_000);
  /** A low task's start that a person's message had come with fell, and its next run waits. */
  async function herMessage(n: number, by: (said: string) => { payload?: object; requestedByActorType?: string; requestedByActorId?: string }, context: (said: string) => object) {
    const run = await waits(db, company, 100, { agentId: busy, priority: "low" });
    const [said] = await db.insert(issueComments).values({ companyId: company, issueId: run.issueId, authorType: "user", authorUserId: PERSON, body: "And April, please.", createdAt: ago(150 - n) }).returning();
    const asks = by(said!.id);
    await earlier(run, 150, 3, { wakeupRequestId: await request(run, { requestedByActorType: "user", requestedByActorId: PERSON, ...asks, payload: { issueId: run.issueId, ...asks.payload } }, 151),
      contextSnapshot: { issueId: run.issueId, ...context(said!.id) } });
    return run;
  }
  const takesBack = (run: Waits) => db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.issueId, run.issueId));

  // The sweep only puts another run in its place: it's the same wait that goes on, whatever lies before it.
  const fell = async (run: Waits, times: number, o: object = {}) => { for (let n = 0; n < times; n++) await earlier(run, 245 + 45 * n, 10, n === times - 1 ? o : {}); };
  const hersToo = async (run: Waits) => ({ wakeupRequestId: await request(run, { requestedByActorType: "user", requestedByActorId: PERSON }, 700) });
  it.each<[string, number, boolean, (run: Waits) => Promise<unknown>]>([
    ["nothing", 200, false, () => Promise.resolve()],
    ["two falls", 220, false, run => fell(run, 2)],
    ["three falls, after which the time counts anew", 200, false, run => fell(run, 3)],
    ["four falls", 200, false, run => fell(run, 4)],
    ["three falls, of which another agent's work while it waited would leave only one", 200, false, async run => {
      for (const [came, waited] of [[254, 5], [215, 16], [206, 36]] as const) await earlier(run, came, waited);
      await earlier(run, 223, 30, { ...WORKED, agentId: await newAgent(db, company) });
    }],
    ["eight falls, the first of them of a person's start", 200, true, async run => fell(run, 8, await hersToo(run))],
    ["nine falls, the first of them of a person's start", 200, false, async run => fell(run, 9, await hersToo(run))],
    ["a fall of a person's start, and another agent's work while it waited", 210, true, async run => {
      await fell(run, 1, await hersToo(run));
      await earlier(run, 150, 5, { ...WORKED, agentId: await newAgent(db, company) });
    }],
    ["a person's words in it that no request of hers brought", 200, true, async run => {
      const [said] = await db.insert(issueComments).values({ companyId: company, issueId: run.issueId, authorType: "user", authorUserId: PERSON, body: "And April, please.", createdAt: ago(199) }).returning();
      await db.update(heartbeatRuns).set({ wakeupRequestId: await request(run, { requestedByActorType: "agent", requestedByActorId: busy }, 200),
        contextSnapshot: { issueId: run.issueId, taskId: run.issueId, wakeReason: "issue_commented", wakeCommentIds: [said!.id] } }).where(eq(heartbeatRuns.id, run.runId));
    }],
  ])("puts the new run where the replaced one stood, after %s", async (_what, minutes, isHers, before) => {
    const waiting = await waits(db, company, 200, { agentId: busy }), sweep = await sweeps(waiting), now = Date.now();
    await before(waiting);
    const place = async () => (await db.select({ id: heartbeatRuns.id, since: waitsSinceSql(heartbeatRuns, issues.id) }).from(heartbeatRuns)
      .innerJoin(issues, eq(issues.id, heartbeatRuns.issueId)).where(sql`${heartbeatRuns.issueId} = ${waiting.issueId} and ${heartbeatRuns.status} = 'queued'`))
      .map(row => ({ id: row.id, since: new Date(row.since).getTime() }))[0]!;
    const rank = async (id: string) => { const run = (await line()).find(one => one.id === id)!; return [run.rank, run.lift]; };
    const old = await place(), stood = await rank(old.id);
    expect(Math.round((now - old.since) / 60_000)).toBe(minutes);
    expect(await hers(waiting)).toBe(isHers);
    await db.update(heartbeatRuns).set({ startedAt: ago(300) }).where(eq(heartbeatRuns.status, "running"));
    for (let n = 0; n < 5; n++) await waits(db, company, 120 - n, { agentId: busy, priority: "low", run: { status: "succeeded", startedAt: ago(100 - n), finishedAt: ago(99 - n) } as object });
    expect(await sweep()).toEqual(REPLACED);
    const next = await place();
    expect(next.id).not.toBe(old.id);
    expect(next.since).toBe(old.since);
    expect(await rank(next.id)).toEqual(stood);
    expect(await hers({ runId: next.id })).toBe(isHers);
  }, 60_000);
  const isNew = (at: (minutes: number) => Date) => waits(db, company, 100, { agentId: busy, run: { createdAt: at(100) } });
  /** It waited 100 minutes and some, fell, and its next try has waited the rest of 200 minutes. */
  async function cameBackAt(n: number, at: (minutes: number, ms?: number) => Date, ms: number, runId: string) {
    const run = await waits(db, company, 100, { agentId: busy, runId, run: { createdAt: at(100 - n) } });
    await earlier(run, 350, 100, { createdAt: at(350, ms), startedAt: at(250 - n), finishedAt: at(250 - n) });
    return run;
  }
});
