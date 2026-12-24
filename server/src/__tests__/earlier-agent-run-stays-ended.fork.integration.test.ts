// test-budget:allow-standalone-db: fork-only caught RED for a previous agent's queued run; the owning suite is an upstream file that fork cases may not extend
import { randomUUID } from "node:crypto";
import { and, asc, eq, isNotNull, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns,
  issueComments, issues, userCompanyPreferences } from "@paperclipai/db";
import { crossProcessWorkEnabled } from "../services/cross-process-work.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { createRunStartHandover, registerRunStartHandover } from "../services/run-start-handover.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A task names the run that holds it. When that pointer is lost, the next wake looks for a run of the task that is still
// open and puts it back. The task can have another agent by then. Real queue, claim, PostgreSQL and agent processes.
describe("a queued run of the agent that had the task before", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const userId = "task-owner", colleagueId = "colleague";
  let companyCount = 0;
  let stop: (() => Promise<void>) | null = null;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("earlier-agent-run-");
    db = createDb(temporary.connectionString, { maxConnections: 6 });
    await db.insert(authUsers).values([[userId, "Task owner"], [colleagueId, "Colleague"]].map(([id, name]) => (
      { id: id!, name: name!, email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() })));
    if (!crossProcessWorkEnabled()) return;
    // With PAPERCLIP_CROSS_PROCESS_WORK=true only a server that holds the dispatch lease starts runs.
    const coordinator = createDeliveryWorkCoordinator({ owner: db, crossProcessQueues: true, canRun: () => true, onError: error => { throw error; } });
    const starts = createRunStartHandover({ db, coordinator, crossProcessWork: true, canDispatch: () => true });
    registerRunStartHandover(starts);
    stop = async () => { registerRunStartHandover(null); await starts.stop(); await coordinator.stop(); };
    await starts.ready;
    await starts.begin();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await stop?.();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  /** Three agents with one place each. Every place is taken, so that a wake leaves a queued run until `free`. */
  async function fixture() {
    const companyId = randomUUID(), issueId = randomUUID(), prefix = `EA${String.fromCharCode(65 + companyCount++)}`;
    const [first, second, third] = [randomUUID(), randomUUID(), randomUUID()];
    await db.insert(companies).values({ id: companyId, name: "Handed over", issuePrefix: prefix, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values([userId, colleagueId].map(principalId => ({ companyId, principalId, principalType: "user", status: "active", membershipRole: "owner" })));
    await db.insert(agents).values([first, second, third].map((id, index) => ({ id, companyId, name: `Worker ${index + 1}`, status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "console.log('task-turn')"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 1 } } })));
    await db.insert(issues).values({ id: issueId, companyId, identifier: `${prefix}-1`, issueNumber: 1, title: "Ship the notes", status: "todo",
      assigneeAgentId: first, responsibleUserId: userId });
    const busy = await db.insert(heartbeatRuns).values([first, second, third].map(agentId => (
      { companyId, agentId, status: "running", startedAt: new Date() }))).returning();
    const heartbeat = heartbeatService(db);
    const wake = (agentId: string) => heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      requestedByActorType: "user", requestedByActorId: userId, payload: { issueId, mutation: "update" }, contextSnapshot: { issueId, taskId: issueId, source: "issue.update" } });
    /** A person, the task's own if nobody is named, writes to its agent. */
    const write = async (agentId: string, body = "Please add April.", person = userId) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: person, body }).returning();
      const about = { issueId, commentId: comment!.id };
      return heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
        payload: { ...about, mutation: "comment" }, contextSnapshot: { ...about, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    };
    /** The way every change of a task goes. It also cancels what a person had asked of the agent before. */
    const give = (to: { assigneeAgentId: string | null; assigneeUserId: string | null }) => issueService(db).update(issueId, to);
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    /** The task gets another agent, and the pointer to its run is lost. */
    const handOver = (agentId: string, change: Partial<typeof issues.$inferInsert> = {}) => db.update(issues).set({ assigneeAgentId: agentId,
      executionRunId: null, executionAgentNameKey: null, executionLockedAt: null, ...change }).where(eq(issues.id, issueId));
    const free = async () => {
      for (const run of busy) await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
    };
    /** The task's runs in order: whose, how they ended, whether they ever started. */
    const runs = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), isNotNull(heartbeatRuns.issueId)))
      .orderBy(asc(heartbeatRuns.createdAt))).map(run => ({ agent: ([first, second, third] as string[]).indexOf(run.agentId) + 1, status: run.status, errorCode: run.errorCode,
      started: run.startedAt !== null }));
    /** What each run that started was told: whose it is, and the messages in its wake. The server's reminder of a missing report repeats them to
     * the same agent and gives it no new work, so it doesn't count. */
    const told = async () => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), isNotNull(heartbeatRuns.issueId), isNotNull(heartbeatRuns.startedAt)))
      .orderBy(asc(heartbeatRuns.createdAt))).filter(run => run.contextSnapshot?.wakeReason !== "missing_issue_comment").map(run => [([first, second, third] as string[]).indexOf(run.agentId) + 1,
      ...((run.contextSnapshot?.paperclipWake as { comments?: Array<{ body: string }> } | undefined)?.comments ?? []).map(comment => comment.body)]);
    const wakes = () => db.select({ agentId: agentWakeupRequests.agentId, status: agentWakeupRequests.status }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.companyId, companyId));
    return { companyId, issueId, first, second, third, wake, write, give, task, handOver, free, runs, told, wakes };
  }
  const ENDED = { status: "cancelled", errorCode: "lock_released_on_reassignment", started: false };

  it("never starts, and the task's agent works", async () => {
    const f = await fixture();
    expect(await f.wake(f.first)).toMatchObject({ agentId: f.first, status: "queued" });
    await f.handOver(f.second);
    expect(await f.wake(f.second)).toMatchObject({ agentId: f.second, status: "queued" });
    await f.free();
    const [earlier, ...present] = await f.runs();
    expect(earlier).toEqual({ agent: 1, ...ENDED });
    // The open task is continued after its first turn, by its own agent.
    expect(present[0]).toEqual({ agent: 2, status: "succeeded", errorCode: null, started: true });
    expect(present.filter(run => run.agent !== 2)).toEqual([]);
    // Its request ends with it, and nothing waits behind it.
    expect((await f.wakes()).filter(wake => wake.agentId === f.first || wake.status === "deferred_issue_execution")).toEqual([{ agentId: f.first, status: "cancelled" }]);
  }, 120_000);

  it.each([["paused", true], ["free", false], ["free, but the server is full", true], ["free, the server is full, but a person's own agent doesn't wait for that", false],
  ] as const)("ends early only when its agent can't take it up now: %s", async (state, early) => {
    const f = await fixture();
    await f.wake(f.first);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.agentId, f.first), eq(heartbeatRuns.status, "running")));
    if (state === "paused") await db.update(agents).set({ status: "paused", pauseReason: "manual", pausedAt: new Date() }).where(eq(agents.id, f.first));
    if (state.includes("own agent")) await db.insert(userCompanyPreferences).values({ companyId: f.companyId, userId, primaryAgentId: f.first, primaryAgentInitialized: true });
    await f.handOver(f.second);
    if (state.includes("is full")) vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", String(await db.$count(heartbeatRuns, eq(heartbeatRuns.status, "running"))));
    const present = await f.wake(f.second).finally(() => vi.unstubAllEnvs());
    if (early) {
      expect(present).toMatchObject({ agentId: f.second, status: "queued" });
      expect((await f.runs())[0]).toEqual({ agent: 1, ...ENDED });
    } else {
      // The earlier agent ends the run itself when it takes it up, and the wake that waited gets the task's one run.
      expect(present).toBeNull();
      expect((await f.wakes()).filter(wake => wake.agentId === f.second)).toMatchObject([{ status: "deferred_issue_execution" }]);
      await f.free();
      expect((await f.runs())[0]).toEqual({ agent: 1, status: "cancelled", errorCode: "issue_assignee_changed", started: false });
    }
    if (early) await f.free();
    const runs = await f.runs();
    expect(runs.filter(run => run.agent !== 1)[0]).toEqual({ agent: 2, status: "succeeded", errorCode: null, started: true });
    expect(runs.filter(run => run.agent === 1), "the earlier run and no other").toHaveLength(1);
    expect((await f.wakes()).filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
  }, 120_000);

  it("asks for no other database connection while it holds the task", async () => {
    const f = await fixture(), size = 3;
    await f.wake(f.first);
    await db.update(agents).set({ reportsTo: f.third }).where(eq(agents.id, f.first));
    await f.handOver(f.second);
    // As many wakes as the server has connections. All of them wait for the task, so none is left over.
    const small = createDb(temporary.connectionString, { maxConnections: size, applicationName: "crowded" });
    const heartbeat = heartbeatService(small);
    let settled = 0;
    const wakes: Promise<unknown>[] = [];
    try {
      await db.transaction(async tx => {
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("update");
        for (let index = 0; index < size; index++) wakes.push(heartbeat.wakeup(f.second, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
          requestedByActorType: "user", requestedByActorId: userId, payload: { issueId: f.issueId, mutation: "update" },
          contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.update" } }).finally(() => { settled += 1; }));
        void Promise.allSettled(wakes);
        await expect.poll(async () => Number((await db.execute<{ waiting: number }>(sql`select count(*)::int as waiting from pg_stat_activity
          where application_name = 'crowded' and wait_event_type = 'Lock'`))[0]!.waiting), { timeout: 30_000 }).toBe(size);
      });
      await expect.poll(() => settled, { timeout: 30_000, message: "every wake gets its turn" }).toBe(size);
      await Promise.all(wakes);
    } finally {
      await small.$client.end({ timeout: 1 });
      await Promise.allSettled(wakes);
    }
    expect((await f.runs()).map(run => [run.agent, run.status])).toEqual([[1, "cancelled"], [2, "queued"]]);
    await f.free();
    expect((await f.runs())[1]).toEqual({ agent: 2, status: "succeeded", errorCode: null, started: true });
  }, 120_000);

  it("does not hide a run that the task's agent already has", async () => {
    const f = await fixture();
    await f.wake(f.first);
    await f.handOver(f.second);
    // Two runs of earlier agents and one of the present agent are open, and none is named by the task.
    await db.insert(heartbeatRuns).values([{ agentId: f.third, at: 1 }, { agentId: f.second, at: 2 }].map(({ agentId, at }) => ({ companyId: f.companyId, agentId, issueId: f.issueId,
      status: "queued", invocationSource: "assignment", responsibleUserId: userId, createdAt: new Date(Date.now() + at),
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_assigned" } })));
    await f.wake(f.second);
    expect((await f.runs()).map(run => [run.agent, run.status])).toEqual([[1, "cancelled"], [3, "cancelled"], [2, "queued"]]);
    await f.free();
    expect((await f.runs())[2]).toEqual({ agent: 2, status: "succeeded", errorCode: null, started: true });
    expect((await f.runs()).filter(run => run.started && run.agent !== 2)).toEqual([]);
  }, 120_000);

  it.each([
    { run: "has started", status: "running", change: {} },
    { run: "is a review the task asks for", status: "queued", change: { status: "in_review" } },
  ])("keeps the task when it $run", async ({ status, change }) => {
    const f = await fixture();
    const [kept] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.first, issueId: f.issueId, status, invocationSource: "assignment",
      responsibleUserId: userId, ...(status === "running" ? { startedAt: new Date() } : {}),
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_assigned" } }).returning();
    const stageId = randomUUID();
    await f.handOver(f.second, { ...change, executionState: { status: "pending", currentStageId: stageId, currentStageIndex: 0, currentStageType: "review",
      currentParticipant: { type: "agent", agentId: f.first, userId: null }, returnAssignee: { type: "agent", agentId: f.second, userId: null },
      reviewRequest: null, completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null } });
    expect(await f.wake(f.second)).toBeNull();
    expect((await f.task()).executionRunId).toBe(kept!.id);
    expect(await f.runs()).toMatchObject([{ agent: 1, status }]);
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, kept!.id));
  }, 120_000);

  // Handing the task over cancels the person's request, not the run that waits with it.
  it.each([["at once", false, "second"], ["after a person had it", true, "second"], ["back to the same agent, after a person had it", true, "first"],
  ] as const)("a waiting message doesn't hold the task that is given to an agent: %s", async (_when, person, next) => {
    const f = await fixture();
    expect(await f.write(f.first)).toMatchObject({ agentId: f.first, status: "queued" });
    // Its agent has a free place again, but hasn't taken the run up yet.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(and(eq(heartbeatRuns.agentId, f.first), eq(heartbeatRuns.status, "running")));
    if (person) await f.give({ assigneeAgentId: null, assigneeUserId: userId });
    await f.give({ assigneeAgentId: f[next], assigneeUserId: null });
    await f.wake(f[next]);
    await f.free();
    await f.free();
    const [earlier, ...present] = await f.runs();
    expect(earlier).toEqual({ agent: 1, status: "cancelled", errorCode: "issue_assignee_changed", started: false });
    expect(present[0]).toEqual({ agent: next === "first" ? 1 : 2, status: "succeeded", errorCode: null, started: true });
    expect((await f.wakes()).filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
  }, 120_000);

  // The person told the task, not one agent. Whoever gets the task from that person next hears it, once.
  it.each([["waited in the queue", false], ["waited behind the agent's own work on the task", true]] as const)("the next agent hears a message that %s", async (_where, working) => {
    const f = await fixture();
    const own = working ? (await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.first, issueId: f.issueId, status: "running", startedAt: new Date(),
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId } }).returning())[0]! : null;
    if (own) await db.update(issues).set({ executionRunId: own.id }).where(eq(issues.id, f.issueId));
    await f.write(f.first);
    await f.write(f.first, "And May.");
    // The page stops the agent's work before it gives the task away.
    if (own) await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "issue_reassigned", finishedAt: new Date() }).where(eq(heartbeatRuns.id, own.id));
    await f.give({ assigneeAgentId: f.second, assigneeUserId: null });
    await f.wake(f.second);
    await f.free();
    await f.free();
    const heard = (await f.told()).filter(([, ...messages]) => messages.length > 0);
    expect(heard).toEqual([[2, "Please add April.", "And May."]]);
    // Given on once more, it isn't told again.
    await f.give({ assigneeAgentId: f.third, assigneeUserId: null });
    await f.wake(f.third);
    await f.free();
    expect((await f.told()).filter(([agent]) => agent === 3)).toContainEqual([3]);
    expect((await f.told()).filter(([, ...messages]) => messages.length > 0)).toEqual(heard);
  }, 120_000);

  it("the third agent hears it when the second never started", async () => {
    const f = await fixture();
    await f.write(f.first);
    for (const next of [f.second, f.third]) { await f.give({ assigneeAgentId: next, assigneeUserId: null }); await f.wake(next); }
    await f.free();
    await f.free();
    expect((await f.told()).filter(([, ...messages]) => messages.length > 0)).toEqual([[3, "Please add April."]]);
  }, 120_000);

  // A server without this rule cancelled the message and went on. The person has asked for other things since.
  it.each([["by the hand-over", false], ["by the next agent's wake", true]] as const)("a message that was left behind before, ended %s, isn't told as a new one after later work", async (_by, released) => {
    const f = await fixture();
    await f.write(f.first, "Use the old price list.");
    await f.give({ assigneeAgentId: f.second, assigneeUserId: null });
    if (released) await db.update(agentWakeupRequests).set({ error: "Execution lock released after issue reassigned to a different agent",
      finishedAt: new Date(Date.now() + 30) }).where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.first)));
    const requestedAt = new Date(Date.now() + 10), startedAt = new Date(Date.now() + 20);
    const about = { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_assigned" };
    const [later] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.second, issueId: f.issueId, status: "succeeded", invocationSource: "assignment",
      startedAt, finishedAt: startedAt, contextSnapshot: about }).returning();
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.second, source: "assignment", reason: "issue_assigned", status: "completed", runId: later!.id,
      requestedByActorType: "user", requestedByActorId: userId, requestedAt, createdAt: requestedAt, finishedAt: startedAt, payload: { issueId: f.issueId, _paperclipWakeContext: about } });
    await f.write(f.second, "Thank you. Now add May.");
    await f.free();
    await f.free();
    const heard = [[2, "Thank you. Now add May."]];
    expect((await f.told()).filter(([, ...messages]) => messages.length > 0)).toEqual(heard);
    // Nor when the task changes hands again, which ends every request of the task anew.
    for (const next of ["third", "first"] as const) {
      await f.give({ assigneeAgentId: f[next], assigneeUserId: null });
      await f.wake(f[next]);
      await f.free();
      await f.free();
    }
    expect((await f.told()).map(([agent]) => agent)).toEqual(expect.arrayContaining([1, 3]));
    expect((await f.told()).filter(([, ...messages]) => messages.length > 0)).toEqual(heard);
  }, 120_000);

  it("a message that a start took along and gave back goes along again", async () => {
    const f = await fixture();
    await f.write(f.first);
    await f.give({ assigneeAgentId: f.second, assigneeUserId: null });
    const taken = await f.wake(f.second);
    // Its start was given up before the agent heard anything (the run says that it returned its messages).
    await db.update(heartbeatRuns).set({ status: "cancelled", startedAt: new Date(Date.now() + 10), finishedAt: new Date(Date.now() + 20), resultJson: { savedReceiptReturned: true } }).where(eq(heartbeatRuns.id, taken!.id));
    await db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() }).where(eq(agentWakeupRequests.id, taken!.wakeupRequestId!));
    await f.give({ assigneeAgentId: f.third, assigneeUserId: null });
    await f.wake(f.third);
    await f.free();
    await f.free();
    expect((await f.told()).filter(([agent, ...messages]) => agent === 3 && messages.length > 0)).toEqual([[3, "Please add April."]]);
  }, 120_000);

  it("a message of somebody else, a withdrawn one and one that was answered don't go along", async () => {
    const f = await fixture();
    await f.write(f.first, "Already answered.");
    await f.free();
    expect(await f.told()).toContainEqual([1, "Already answered."]);
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.first, status: "running", startedAt: new Date() });
    await f.write(f.first, "From a colleague.", colleagueId);
    await f.write(f.first, "Never mind.");
    await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.body, "Never mind."));
    await f.give({ assigneeAgentId: f.second, assigneeUserId: null });
    await f.wake(f.second);
    await f.free();
    await f.free();
    const second = (await f.told()).filter(([agent]) => agent === 2);
    expect(second.length).toBeGreaterThan(0);
    expect(second.filter(([, ...messages]) => messages.length > 0)).toEqual([]);
  }, 120_000);
});
