import { fork, type ChildProcess } from "node:child_process";
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns, issueComments, issues, projects, statusDecisions, userCompanyPreferences, type Db } from "@paperclipai/db";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { logger } from "../../middleware/logger.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { agentDispatchLockKey, registerAgentDispatchDb } from "../agent-start-lock.js";
import { executionProjectionsForRuns } from "../execution-projection.js";
import { aliasedRun, queuedRunStalledSql } from "../recovery/stalled-queued-run-sql.js";
import { createHeartbeatQueue } from "./queue.js";
import { readRunsWaitingForSlot, runSlotMemory } from "./run-slot-priority.js";

// Every place on the server is taken and tasks wait. A place that becomes free went to whoever had waited longest, or to
// the agent that had just finished and had another task of its own; how important the task is did not count.
// Real PostgreSQL, the real queue and claim; only run execution is a stub, so a claimed run keeps its place until `ends`.
describe("a free place goes to the most important waiting task", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  let company: string, minutes: number;
  const user = "slot-priority-owner", children: ChildProcess[] = [];
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-slots-by-priority");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await database?.cleanup(); });
  beforeEach(async () => {
    db = createDb(database.connectionString, { maxConnections: 6 });
    await db.execute(sql`truncate table companies restart identity cascade`);
    await db.insert(authUsers).values({ id: user, name: "Owner", email: `${user}@paperclip.test`, createdAt: new Date(),
      updatedAt: new Date() }).onConflictDoNothing();
    company = (await db.insert(companies).values({ name: "Slots", issuePrefix: "SL", defaultResponsibleUserId: user }).returning())[0]!.id;
    await db.insert(companyMemberships).values({ companyId: company, principalType: "user", principalId: user,
      status: "active", membershipRole: "operator" });
    minutes = 600;
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "10");
  });
  afterEach(async () => {
    vi.unstubAllEnvs();
    registerAgentDispatchDb(null);
    await Promise.all(children.splice(0).map(async child => { const gone = once(child, "exit"); child.kill(); await gone; }));
    await db.$client.end();
  });

  type Priority = "critical" | "high" | "medium" | "low";
  const agent = async (patch: Partial<typeof agents.$inferInsert> = {}) => (await db.insert(agents).values({ companyId: company,
    name: randomUUID(), role: "engineer", status: "idle", adapterType: "process", adapterConfig: { command: "true" },
    runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, ...patch }).returning())[0]!.id;
  /** A run that waits for a place; each later one has waited a minute less. */
  async function waits(priority: Priority, o: { agentId?: string; asked?: string; run?: object; issue?: object } = {}) {
    const agentId = o.agentId ?? await agent(), issueId = randomUUID(), runId = randomUUID(), wakeId = randomUUID();
    await db.insert(issues).values({ companyId: company, id: issueId, title: priority, status: "todo", priority,
      assigneeAgentId: agentId, ...o.issue });
    if (o.asked) await db.insert(agentWakeupRequests).values({ companyId: company, id: wakeId, agentId, source: "on_demand",
      status: "queued", requestedByActorType: "user", requestedByActorId: user, payload: { issueId } });
    await db.insert(heartbeatRuns).values({ companyId: company, agentId, id: runId, issueId, status: "queued",
      invocationSource: "automation", triggerDetail: "system", wakeupRequestId: o.asked ? wakeId : null,
      createdAt: new Date(Date.now() - 60_000 * minutes--),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: o.asked ?? "issue_assigned" }, ...o.run });
    return { agentId, issueId, runId };
  }
  async function works(count: number) {
    return Promise.all(Array.from({ length: count }, async () => {
      const agentId = await agent();
      return (await db.insert(heartbeatRuns).values({ companyId: company, agentId, status: "running",
        invocationSource: "automation", triggerDetail: "system", startedAt: new Date() }).returning())[0]!;
    }));
  }
  function server(places: number, own = db) {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", String(places));
    const started: string[] = [], at = { closed: false };
    const deps = { ...createHeartbeatQueueTestDependencies(own), isRunAdmissionClosed: () => at.closed };
    deps.getAgent.mockImplementation(async id => (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue({} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>);
    deps.executeRun.mockImplementation(async id => { started.push(id); });
    const queue = createHeartbeatQueue(own, deps);
    const settle = async () => { while (deps.activeRunExecutionPromises.size) await Promise.allSettled([...deps.activeRunExecutionPromises]); };
    const drain = async () => { await queue.resumeQueuedRunsAfterDrain(); await settle(); };
    const ends = (runId: string) => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    /** What the end of a run does first: its agent looks for its own next one. */
    const endsTurn = async (run: { id?: string; runId?: string; agentId: string }) => {
      await ends(run.id ?? run.runId!);
      await queue.startNextQueuedRunForAgent(run.agentId);
      await settle();
    };
    return { at, deps, queue, started, settle, drain, ends, endsTurn };
  }

  it("gives it to the critical one that came later, not to the medium one that came first", async () => {
    const busy = await works(2), medium = await waits("medium"), critical = await waits("critical"), s = server(2);
    await s.ends(busy[0]!.id);
    await s.drain();
    expect(s.started).toEqual([critical.runId]);
    await s.ends(busy[1]!.id);
    await s.drain();
    expect(s.started).toEqual([critical.runId, medium.runId]);
  }, 120_000);

  it("asks who goes first before an agent goes on with its own next task", async () => {
    const [turn] = await works(1), s = server(1);
    const older = await waits("medium"), next = await waits("medium", { agentId: turn!.agentId }), critical = await waits("critical");
    await s.endsTurn(turn!);
    expect(s.started).toEqual([critical.runId]);
    await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, turn!.id));
    await s.ends(critical.runId);
    await s.endsTurn(turn!);
    expect(s.started).toEqual([critical.runId, older.runId]);
    await s.endsTurn(older);
    expect(s.started).toEqual([critical.runId, older.runId, next.runId]);
  }, 120_000);

  it("fills the place at once when the most important ones cannot start, and does not ask them every time", async () => {
    const [full, ...busy] = await works(3), s = server(3);
    await waits("critical", { agentId: full!.agentId });
    await waits("critical", { agentId: await agent({ status: "paused" }) });
    const overBudget = await waits("critical"), refused = await waits("critical");
    s.deps.budgets.getInvocationBlock.mockImplementation(async (_company, agentId) => {
      if (agentId === refused.agentId) throw new Error("claim failed");
      return agentId === overBudget.agentId ? { scopeType: "agent", scopeId: agentId, scopeName: "", reason: "settling" } as never : null;
    });
    const medium = await waits("medium"), low = await waits("low");
    const asked = () => s.deps.getAgent.mock.calls.filter(([id]) => id === overBudget.agentId || id === refused.agentId).length;
    await s.ends(busy[0]!.id);
    await s.drain();
    expect(s.started).toEqual([medium.runId]);
    const first = asked();
    expect(first).toBe(2);
    await s.ends(busy[1]!.id);
    await s.drain();
    expect(s.started).toEqual([medium.runId, low.runId]);
    expect(asked()).toBe(first);
  }, 120_000);

  it("lets a refused run back into the line as soon as the run before it on its task has settled", async () => {
    const busy = await works(2), critical = await waits("critical"), medium = await waits("medium"), s = server(2);
    s.deps.budgets.getInvocationBlock.mockResolvedValueOnce({ scopeType: "agent", scopeId: critical.agentId, scopeName: "", reason: "settling" } as never);
    await s.ends(busy[0]!.id);
    await s.drain();
    expect(s.started).toEqual([medium.runId]);
    await waits("high");
    s.queue.releaseClaimBackoffsForTask({ issueId: critical.issueId, contextSnapshot: null });
    await s.ends(busy[1]!.id);
    await s.drain();
    expect(s.started).toEqual([medium.runId, critical.runId]);
  }, 120_000);

  it("keeps an agent's second critical task first in line while the agent is busy with the first", async () => {
    const busy = await works(2), first = await waits("critical"), second = await waits("critical", { agentId: first.agentId });
    const medium = await waits("medium"), s = server(2);
    for (const run of busy) await s.ends(run.id);
    await s.drain();
    expect(s.started).toEqual([first.runId, medium.runId]);
    await waits("high");
    await s.ends(first.runId);
    await s.drain();
    expect(s.started).toEqual([first.runId, medium.runId, second.runId]);
  }, 120_000);

  it("never lets a person's own things wait behind a task", async () => {
    const busy = await works(4), s = server(4);
    for (let n = 0; n < 24; n++) await waits(n % 2 ? "critical" : "medium");
    const own = await agent(), assistant = await agent();
    await db.insert(userCompanyPreferences).values({ companyId: company, userId: user, primaryAgentId: own, primaryAgentInitialized: true });
    const reserved = [await waits("low", { agentId: own }), await waits("low", { agentId: assistant,
      issue: { conversationAgentId: assistant, conversationUserId: user, conversationState: "active" } })];
    await s.drain();
    expect([...s.started].sort()).toEqual(reserved.map(run => run.runId).sort());
    // The chat's run stands beyond the limit while it lasts.
    await s.ends(reserved[1]!.runId);
    // His message, the answer to a card on somebody else's task, his Retry: each takes the next free place.
    const asked = [await waits("low", { asked: "issue_commented" }), await waits("low", { asked: "interaction_resolved",
      issue: { createdByAgentId: own } }), await waits("low", { asked: "task_retry" })];
    for (const [n, run] of asked.entries()) {
      await s.ends(busy[n]!.id);
      await s.drain();
      expect(s.started.slice(2)).toEqual(asked.slice(0, n + 1).map(({ runId }) => runId));
      expect(run.runId).toBe(s.started.at(-1));
    }
    // At the end of its own turn an agent goes on with what a person asked of it meanwhile.
    const mine = await waits("low", { agentId: busy[3]!.agentId, asked: "issue_commented" });
    await s.endsTurn(busy[3]!);
    expect(s.started.at(-1)).toBe(mine.runId);
  }, 120_000);

  it.each(["critical ones", "what persons ask for", "an area that keeps places"])(
    "gives every tenth place to the longest wait that can start, while %s keep coming", async others => {
      const [first] = await works(1), s = server(1), keeping = await agent({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 5 } } });
      if (others.startsWith("an area")) vi.stubEnv("PAPERCLIP_RUN_SLOTS_AREAS", JSON.stringify([{ agents: [keeping], keep: 1 }]));
      await waits("low", { agentId: await agent({ status: "paused" }) });
      const low = await waits("low"), nextLow = await waits("low");
      let last = first!.id;
      for (let n = 0; n < 20; n++) {
        await waits("critical", others.startsWith("what") ? { asked: "issue_commented" } : others.startsWith("an area") ? { agentId: keeping } : {});
        await s.ends(last);
        await s.drain();
        last = s.started.at(-1)!;
        expect(s.started).toHaveLength(n + 1);
      }
      expect([s.started.indexOf(low.runId), s.started.indexOf(nextLow.runId)]).toEqual([9, 19]);
    }, 180_000);

  /** A run that ended, and the marks that the next one of the same turn carries. */
  async function ended(run: { agentId: string; issueId: string }, asked: boolean, context: object = {}) {
    const id = randomUUID(), wakeId = randomUUID();
    if (asked) await db.insert(agentWakeupRequests).values({ companyId: company, id: wakeId, agentId: run.agentId, source: "on_demand",
      status: "completed", requestedByActorType: "user", requestedByActorId: user, payload: { issueId: run.issueId } });
    await db.insert(heartbeatRuns).values({ companyId: company, agentId: run.agentId, id, issueId: run.issueId, status: "succeeded",
      invocationSource: "automation", triggerDetail: "system", wakeupRequestId: asked ? wakeId : null, startedAt: new Date(),
      finishedAt: new Date(), createdAt: new Date(Date.now() - 60_000 * 700), contextSnapshot: { issueId: run.issueId, ...context } });
    return id;
  }
  const marks: Record<string, (id: string, run: { agentId: string; issueId: string }) => Promise<object> | object> = {
    "was cut by the end of its server": id => ({ wakeReason: "issue_recovery_action_restored", previousRunId: id, retryOfRunId: id }),
    "was cut and is tried again": id => ({ wakeReason: "issue_assigned", previousRunId: id }),
    "ended without a result": id => ({ wakeReason: "run_liveness_continuation", parentRunId: id, livenessContinuationSourceRunId: id }),
    "is handed over at its end": id => ({ wakeReason: "finish_successful_run_handoff", parentRunId: id }),
    "was paused and goes on": id => ({ wakeReason: "agent_pause_resumed", interruptedRunId: id }),
    // The Runner's own "not finished yet": an ordinary status start, whose wake names the decision about the run before.
    "said it is not finished yet": async (id, run) => {
      const [wakeId, decisionId] = [randomUUID(), randomUUID()];
      await db.insert(agentWakeupRequests).values({ companyId: company, id: wakeId, agentId: run.agentId, source: "automation", status: "coalesced",
        reason: "issue_status_changed", requestedByActorType: "system", requestedByActorId: "native-status-committer",
        payload: { issueId: run.issueId, nativeDecisionId: decisionId, continuationKind: "same_agent" } });
      await db.transaction(async tx => {
        // Only whose run the decision is about is read; the assessment and the contract behind it are left out.
        await tx.execute(sql`set local session_replication_role = replica`);
        await tx.insert(statusDecisions).values({ companyId: company, id: decisionId, issueId: run.issueId, runId: id, assessmentId: randomUUID(),
          decisionVersion: 1, policyVersion: "1", fromStatus: "in_progress", toStatus: "in_progress",
          reasonCode: "live_continuation_registered", decisionJson: {}, decisionDigest: decisionId });
      });
      return { wakeReason: "issue_status_changed", nativeStatusWakeIntentId: wakeId };
    },
  };
  const goesOn = (run: { runId: string; issueId: string }, context: object) => db.update(heartbeatRuns)
    .set({ contextSnapshot: { issueId: run.issueId, ...context } }).where(eq(heartbeatRuns.id, run.runId));

  it.each(Object.keys(marks))("keeps a person's turn hers when it %s, and puts any other before the new ones of its priority", async mark => {
    const [busy] = await works(1), s = server(1), medium = await waits("medium"), critical = [await waits("critical"), await waits("critical")];
    const hers = await waits("medium"), others = await waits("medium");
    await goesOn(hers, await marks[mark]!(await ended(hers, true), hers));
    await goesOn(others, await marks[mark]!(await ended(others, false), others));
    let last = busy!.id;
    for (let n = 0; n < 5; n++) { await s.ends(last); await s.drain(); last = s.started.at(-1)!; }
    expect(s.started).toEqual([hers, ...critical, others, medium].map(run => run.runId));
  }, 120_000);

  /** A person's word that is saved behind the run that holds the task: no run of its own, no run's number on it. */
  async function saves(run: { agentId: string; issueId: string; runId: string }, o: { minutesAgo?: number; takenBack?: boolean; by?: "user" | "agent";
    context?: object; payload?: object; wake?: object } = {}) {
    await db.update(issues).set({ executionRunId: run.runId, executionLockedAt: new Date() }).where(eq(issues.id, run.issueId));
    const say = async (deletedAt: Date | null = null) => (await db.insert(issueComments).values({ companyId: company, issueId: run.issueId,
      authorType: "user", authorUserId: user, body: "Please look at this", deletedAt }).returning())[0]!.id;
    const word = await say(o.takenBack ? new Date() : null), requestedAt = new Date(Date.now() - 60_000 * (o.minutesAgo ?? 1));
    return (await db.insert(agentWakeupRequests).values({ companyId: company, agentId: run.agentId, source: "automation", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: o.by ?? "user", requestedByActorId: user, requestedAt,
      payload: { issueId: run.issueId, commentId: word, _paperclipWakeContext: { issueId: run.issueId, wakeReason: "issue_commented",
        wakeCommentIds: [word], ...o.context }, ...o.payload }, ...o.wake }).returning())[0]!;
  }

  it.each(["comment", "card"])("starts the older run first that a person's %s waits behind, before 12 others", async word => {
    const [busy] = await works(1), s = server(1), others = [];
    for (let n = 0; n < 12; n++) others.push(await waits("critical"));
    const holds = await waits("low");
    // The server's own admission saves it: the run that waits on the task takes no new input.
    await s.queue.enqueueWakeup(holds.agentId, { source: "automation", triggerDetail: "system", allowRunCoalescing: false,
      reason: word === "comment" ? "issue_commented" : "interaction_resolved", requestedByActorType: "user", requestedByActorId: user,
      payload: { issueId: holds.issueId, ...(word === "card" ? { mutation: "interaction", interactionStatus: "answered" } : {}) },
      contextSnapshot: { issueId: holds.issueId, taskId: holds.issueId, wakeReason: word === "comment" ? "issue_commented" : "interaction_resolved" } });
    await s.settle();
    const [saved] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, holds.agentId));
    expect(saved).toMatchObject({ status: "deferred_issue_execution", runId: null, requestedByActorType: "user" });
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([holds.runId]);
    await s.ends(holds.runId);
    await s.drain();
    expect(s.started).toEqual([holds.runId, others[0]!.runId]);
  }, 120_000);

  it.each(["10", ""])("starts the oldest run first that her answer waits behind, with the setting at '%s'", async value => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", value);
    const [busy] = await works(1), s = server(1), holds = await waits("low");
    for (let n = 0; n < 12; n++) await waits("medium");
    await saves(holds, { context: { wakeReason: "interaction_resolved" }, payload: { mutation: "interaction" } });
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([holds.runId]);
  }, 120_000);

  it.each(["the turn it waited behind was cut", "nothing holds the task any more", "it names another agent"])(
    "gives the waiting run her rank when %s", async why => {
      const [busy] = await works(1), s = server(1), critical = await waits("critical"), run = await waits("low"), other = await agent();
      await saves(run, why.startsWith("it names") ? { context: { wakeReason: "issue_comment_mentioned" }, wake: { agentId: other } }
        : {});
      if (why.startsWith("the turn") || why.startsWith("nothing")) await db.update(issues)
        .set({ executionRunId: why.startsWith("the turn") ? await ended(run, false) : null }).where(eq(issues.id, run.issueId));
      await s.ends(busy!.id);
      await s.drain();
      expect(s.started).toEqual([run.runId]);
      await s.ends(run.runId);
      await s.drain();
      expect(s.started).toEqual([run.runId, critical.runId]);
    }, 120_000);

  it("knows a person's request that the server stores without her name", async () => {
    const [busy] = await works(1), s = server(1), critical = await waits("critical"), joined = await waits("low"), goal = await agent();
    // Her assignment went into a request that an agent had saved, and left only the mark.
    await saves(joined, { by: "agent", payload: { commentId: undefined, personAskedAt: new Date(Date.now() - 20 * 60_000).toISOString() } });
    // A goal command: the system is its requester. An agent that writes the mark itself gets nothing by it.
    const command = async (agentId: string, personAsked: boolean) => {
      const [task] = await db.insert(issues).values({ companyId: company, title: "Goal", status: "todo", priority: "low", assigneeAgentId: agentId }).returning();
      await s.queue.enqueueWakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "goal_control", requestedByActorType: "system", personAsked,
        payload: { issueId: task!.id, intent: "goal_control", personAskedAt: "2026-01-01T00:00:00Z" }, contextSnapshot: { issueId: task!.id, skipIssueComment: true } });
      await s.settle();
      return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId)))[0]!.id;
    };
    const hers = await command(goal, true), forged = await command(await agent(), false);
    let last = busy!.id;
    for (let n = 0; n < 4; n++) { await s.ends(last); await s.drain(); last = s.started.at(-1)!; }
    expect(s.started).toEqual([joined.runId, hers, critical.runId, forged]);
  }, 120_000);

  it("gives another agent's waiting run her rank when her comment to the one who has the task waits behind it", async () => {
    const run = await waits("low"), has = await agent();
    await saves(run, { wake: { agentId: has } });
    await db.update(issues).set({ assigneeAgentId: has }).where(eq(issues.id, run.issueId));
    expect(await readRunsWaitingForSlot(db, { cutoff: null })).toMatchObject([{ id: run.runId, person: true }]);
  }, 120_000);

  it("counts a person's hour from her word, not from the older run it waits behind or joined", async () => {
    const [busy] = await works(1), s = server(1), eightHours = { createdAt: new Date(Date.now() - 480 * 60_000) };
    const behind = await waits("low", { run: eightHours }), joined = await waits("low", { run: eightHours });
    await saves(behind, { minutesAgo: 10 });
    // A message from outside, whose sender is no user here, joined this one.
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: joined.issueId, wakeReason: "External chat message received" } }).where(eq(heartbeatRuns.id, joined.runId));
    await db.insert(agentWakeupRequests).values({ companyId: company, agentId: joined.agentId, source: "automation", status: "coalesced", runId: joined.runId,
      requestedByActorType: "system", requestedByActorId: "guest", requestedAt: new Date(Date.now() - 20 * 60_000),
      payload: { issueId: joined.issueId, mutation: "chat_message_received" } });
    const first = await waits("low", { asked: "issue_commented", run: { createdAt: new Date(Date.now() - 30 * 60_000) } });
    await db.update(agentWakeupRequests).set({ requestedAt: new Date(Date.now() - 30 * 60_000) }).where(eq(agentWakeupRequests.agentId, first.agentId));
    let last = busy!.id;
    for (let n = 0; n < 3; n++) { await s.ends(last); await s.drain(); last = s.started.at(-1)!; }
    expect(s.started).toEqual([first, joined, behind].map(run => run.runId));
  }, 120_000);

  it("knows her word that was joined to an agent's saved request, before that request has its run and after", async () => {
    const [busy] = await works(1), s = server(1), critical = await waits("critical");
    const runs = [await waits("low"), await waits("low")];
    for (const [n, run] of runs.entries()) {
      const request = await saves(run, { by: "agent", minutesAgo: 50, wake: { coalescedCount: 1 } });
      await db.insert(agentWakeupRequests).values({ companyId: company, agentId: run.agentId, source: "automation", status: "coalesced",
        requestedByActorType: "user", requestedByActorId: user, requestedAt: new Date(Date.now() - 60_000 * (20 - n)),
        payload: { issueId: run.issueId, coalescedIntoWakeupRequestId: request.id } });
      if (n === 1) {
        await db.update(agentWakeupRequests).set({ status: "queued", runId: run.runId }).where(eq(agentWakeupRequests.id, request.id));
        await db.update(heartbeatRuns).set({ wakeupRequestId: request.id }).where(eq(heartbeatRuns.id, run.runId));
      }
    }
    let last = busy!.id;
    for (let n = 0; n < 3; n++) { await s.ends(last); await s.drain(); last = s.started.at(-1)!; }
    expect(s.started).toEqual([...runs, critical].map(run => run.runId));
  }, 120_000);

  it("starts the run her answer waits behind before an agent's own next task, when that agent's turn ends", async () => {
    const [turn] = await works(1), s = server(1), next = await waits("critical", { agentId: turn!.agentId }), holds = await waits("low");
    await saves(holds);
    await s.endsTurn(turn!);
    expect(s.started).toEqual([holds.runId]);
    await s.endsTurn(holds);
    expect(s.started).toEqual([holds.runId, next.runId]);
  }, 120_000);

  it("gives the place to the others at once when the run her word waits behind is refused, and asks it first again", async () => {
    const busy = await works(2), s = server(2), critical = [await waits("critical"), await waits("critical")], holds = await waits("low");
    await saves(holds);
    s.deps.budgets.getInvocationBlock.mockResolvedValueOnce({ scopeType: "agent", scopeId: holds.agentId, scopeName: "", reason: "settling" } as never);
    for (const run of busy) { await s.ends(run.id); await s.drain(); }
    expect(s.started).toEqual([critical[0]!.runId, holds.runId]);
  }, 120_000);

  it.each(["is paused", "is at its own limit"])("holds nobody up when the agent of that run %s, and starts it next afterwards", async why => {
    const [own, ...busy] = await works(3), s = server(3), paused = why === "is paused";
    const critical = [await waits("critical"), await waits("critical")], holds = await waits("low", { agentId: own!.agentId });
    await saves(holds);
    if (paused) { await s.ends(own!.id); await works(1); await db.update(agents).set({ status: "paused" }).where(eq(agents.id, own!.agentId)); }
    await s.ends(busy[0]!.id);
    await s.drain();
    expect(s.started).toEqual([critical[0]!.runId]);
    if (paused) await db.update(agents).set({ status: "idle" }).where(eq(agents.id, own!.agentId));
    await s.ends(paused ? busy[1]!.id : own!.id);
    await s.drain();
    expect(s.started).toEqual([critical[0]!.runId, holds.runId]);
  }, 120_000);

  it.each(["she took it back", "its task is closed", "its agent is paused", "it waits for a budget", "an agent wrote it", "another run holds the task",
    "it is for somebody who no longer has the task"])("gives no rank for a saved word when %s", async why => {
    const [busy] = await works(1), s = server(1), low = await waits("low"), critical = await waits("critical"), other = await agent();
    if (why.startsWith("she took")) await saves(low, { takenBack: true });
    if (why.startsWith("its task")) { await saves(low); await db.update(issues).set({ status: "done" }).where(eq(issues.id, low.issueId)); }
    if (why.startsWith("its agent")) await saves(low, { context: { wakeReason: "issue_comment_mentioned" }, wake: { agentId: await agent({ status: "paused" }) } });
    if (why.startsWith("it waits")) await saves(low, { payload: { executionWait: { reason: "budget.blocked" } } });
    if (why.startsWith("an agent")) await saves(low, { by: "agent" });
    if (why.startsWith("another run")) await saves({ ...low, runId: critical.runId });
    if (why.startsWith("it is for")) await saves(low, { wake: { agentId: other } });
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([critical.runId]);
  }, 120_000);

  it("asks for a person's turn again at every free place while the run before it still settles", async () => {
    const busy = await works(2), s = server(2), hers = await waits("medium"), critical = [await waits("critical"), await waits("critical")];
    await goesOn(hers, { wakeReason: "issue_recovery_action_restored", previousRunId: await ended(hers, true) });
    s.deps.budgets.getInvocationBlock.mockResolvedValueOnce({ scopeType: "agent", scopeId: hers.agentId, scopeName: "", reason: "settling" } as never);
    for (const run of busy) { await s.ends(run.id); await s.drain(); }
    expect(s.started).toEqual([critical[0]!.runId, hers.runId]);
  }, 120_000);

  it("keeps a turn hers however often it is cut, and makes no later turn on her task hers", async () => {
    const [busy] = await works(1), s = server(1), critical = await waits("critical"), hers = await waits("medium"), later = await waits("medium");
    let before = await ended(hers, true);
    for (let cut = 0; cut < 12; cut++) before = await ended(hers, false, { previousRunId: before });
    await goesOn(hers, { wakeReason: "run_liveness_continuation", parentRunId: before });
    await ended(later, true);
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([hers.runId]);
    await s.ends(hers.runId);
    await s.drain();
    expect(s.started).toEqual([hers.runId, critical.runId]);
  }, 120_000);

  it("starts her message to an agent at work when its turn ends, before what others asked of other agents", async () => {
    const [turn] = await works(1), s = server(1), older = await waits("critical", { asked: "issue_commented" });
    const hers = await waits("low", { agentId: turn!.agentId, asked: "issue_commented" });
    await s.endsTurn(turn!);
    expect(s.started).toEqual([hers.runId]);
    await s.endsTurn(hers);
    expect(s.started).toEqual([hers.runId, older.runId]);
  }, 120_000);

  it("gives the next one its place when a more important start hangs", async () => {
    const [busy] = await works(2), critical = await waits("critical"), medium = await waits("medium"), s = server(2);
    let answer!: (block: null) => void;
    const hangs = new Promise<null>(resolve => { answer = resolve; });
    s.deps.budgets.getInvocationBlock.mockImplementation((_company, agentId) => agentId === critical.agentId ? hangs : Promise.resolve(null));
    await s.ends(busy!.id);
    const drained = s.drain();
    try {
      await vi.waitFor(() => expect(s.started).toEqual([medium.runId]), { timeout: 10_000, interval: 100 });
    } finally { answer(null); await drained; }
    // It answers at last, finds no place, and is still the first in line.
    await waits("high");
    await s.ends(medium.runId);
    await s.drain();
    expect(s.started).toEqual([medium.runId, critical.runId]);
  }, 120_000);

  it("asks for the most important one again when somebody's short step is in its way at the last moment", async () => {
    const [busy] = await works(1), critical = await waits("critical", { asked: "issue_commented" }), s = server(1);
    await waits("medium");
    const other = createDb(database.connectionString, { maxConnections: 1 });
    let step: Promise<unknown> | undefined;
    s.deps.options.beforeChatControlRecoveryCheck = () => step ? Promise.resolve() : new Promise<void>(locked => {
      step = other.transaction(async tx => {
        await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, critical.agentId)).for("update");
        locked();
        await tx.execute(sql`select pg_sleep(0.4)`);
      });
    });
    try {
      await s.ends(busy!.id);
      await s.drain();
      expect(s.started).toEqual([critical.runId]);
    } finally { await step; await other.$client.end(); }
  }, 120_000);

  it("counts a start that answers late, so that the longest wait keeps its turn when every start is slow", async () => {
    const [busy] = await works(1), critical = await waits("critical"), s = server(1);
    let answer!: (block: null) => void;
    s.deps.budgets.getInvocationBlock.mockReturnValueOnce(new Promise<null>(resolve => { answer = resolve; }));
    await s.ends(busy!.id);
    const drained = s.queue.resumeQueuedRunsAfterDrain();
    try {
      await drained;
      expect(s.started).toEqual([]);
    } finally { answer(null); await s.settle(); }
    await vi.waitFor(() => expect([...runSlotMemory(db).given]).toEqual([critical.runId]), { timeout: 10_000, interval: 50 });
    expect(s.started).toEqual([critical.runId]);
  }, 120_000);

  it.each([["are held by others", 12, 10], ["hang all the same", 12, 10], ["are held by others", 45, 40], ["hang all the same", 45, 40]] as const)(
    "leaves the server its connections when starts %s, however often it looks (%i starts, %i connections)", async (why, starts, connections) => {
    const pool = createDb(database.connectionString, { maxConnections: connections }), other = createDb(database.connectionString, { maxConnections: 1 });
    const stuck: Awaited<ReturnType<typeof waits>>[] = [], s = server(60, pool);
    for (let n = 0; n < starts; n++) stuck.push(await waits("critical"));
    const medium = await waits("medium");
    let locked!: () => void, letGo!: () => void;
    const holds = new Promise<void>(resolve => { locked = resolve; }), released = new Promise<void>(resolve => { letGo = resolve; });
    const lock = other.transaction(async tx => {
      if (why.startsWith("are held")) await tx.select({ id: issues.id }).from(issues).where(inArray(issues.id, stuck.map(run => run.issueId))).for("update");
      else for (const { agentId } of stuck)
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`paperclip:external-admission:${company}:${agentId}`}, 0))`);
      locked();
      await released;
    });
    await holds;
    const later = (ms: number) => new Promise<boolean>(resolve => { setTimeout(resolve, ms, false); }), quick: boolean[] = [];
    try {
      let over = false;
      const look = () => s.queue.resumeQueuedRunsAfterDrain();
      // The count is the server's, not one look's: two at once, then one after the other.
      const drained = Promise.all([look(), look()]).then(look).then(look).then(look).finally(() => { over = true; });
      do {
        // What any page does meanwhile.
        quick.push(await Promise.race([pool.execute(sql`select 1`).then(() => true), later(1_000)]));
        await later(100);
      } while (!over);
      await drained;
      expect(quick.filter(read => !read)).toEqual([]);
      expect(s.started).toEqual(why.startsWith("are held") ? [medium.runId] : []);
    } finally { letGo(); await lock; await other.$client.end(); }
    await vi.waitFor(async () => { await s.drain(); expect([...s.started].sort()).toEqual([...stuck, medium].map(run => run.runId).sort()); }, { timeout: 60_000, interval: 500 });
    await s.settle();
    await pool.$client.end();
  }, 180_000);

  it("waits for the most important one while another server looks at its agent", async () => {
    const [busy] = await works(1), critical = await waits("critical"), s = server(1), other = createDb(database.connectionString, { maxConnections: 1 });
    await waits("low");
    registerAgentDispatchDb(db);
    try {
      let locked!: () => void;
      const holds = new Promise<void>(resolve => { locked = resolve; });
      const pass = other.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${agentDispatchLockKey(critical.agentId)}, 0))`);
        locked();
        await tx.execute(sql`select pg_sleep(0.4)`);
      });
      await holds;
      await s.ends(busy!.id);
      await s.drain();
      await pass;
      expect(s.started).toEqual([critical.runId]);
    } finally { await other.$client.end(); }
  }, 120_000);

  it("passes over many that cannot start without trying each one", async () => {
    const [busy] = await works(1), s = server(1), stopped = new Set<string>();
    for (let n = 0; n < 60; n++) stopped.add((await waits("critical")).agentId);
    const medium = await waits("medium");
    s.deps.budgets.getInvocationBlock.mockImplementation(async (_company, agentId) => stopped.has(agentId!)
      ? { scopeType: "agent", scopeId: agentId, scopeName: "", reason: "settling" } as never : null);
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([medium.runId]);
    expect(s.deps.getAgent.mock.calls.filter(([id]) => stopped.has(id)).length).toBeLessThan(5);
  }, 120_000);

  it("keeps the order when four servers look at the line at once and many places are free", async () => {
    const critical: string[] = [];
    for (let n = 0; n < 45; n++) critical.push((await waits("critical")).runId);
    for (let n = 0; n < 20; n++) await waits("medium");
    const pools = Array.from({ length: 4 }, () => createDb(database.connectionString, { maxConnections: 4 })), servers = pools.map(pool => server(40, pool));
    try {
      await Promise.all(servers.map(s => s.drain()));
      const started = servers.flatMap(s => s.started);
      expect(started).toHaveLength(40);
      expect(started.filter(id => !critical.includes(id))).toEqual([]);
    } finally { for (const pool of pools) await pool.$client.end(); }
  }, 120_000);

  it("never lets a task go before what a person asked for because many others' requests cannot start", async () => {
    const [busy] = await works(1), s = server(1), stopped = new Set<string>();
    for (let n = 0; n < 21; n++) stopped.add((await waits("low", { asked: "issue_commented" })).agentId);
    const hers = await waits("low", { asked: "issue_commented" });
    await waits("critical");
    s.deps.budgets.getInvocationBlock.mockImplementation(async (_company, agentId) => {
      if (stopped.has(agentId!)) throw new Error("claim failed");
      return null;
    });
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([hers.runId]);
  }, 120_000);

  it("gives one place to the longest wait, not two, when two looks at the line meet at its turn", async () => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", "2");
    const busy = await works(3), low = [await waits("low"), await waits("low")], s = server(3);
    for (let n = 0; n < 4; n++) await waits("critical");
    await s.ends(busy[0]!.id);
    await s.drain();
    await Promise.all([s.ends(busy[1]!.id), s.ends(busy[2]!.id)]);
    await Promise.all([s.drain(), s.drain()]);
    expect(s.started).toHaveLength(3);
    expect(s.started.filter(id => low.some(run => run.runId === id)).length).toBeLessThanOrEqual(1);
  }, 120_000);

  it("stops nobody when there are fewer places than runs at work, and gives the next place to the first in line", async () => {
    const busy = await works(7), low = await waits("low"), critical = await waits("critical"), s = server(5);
    for (const [n, run] of busy.entries()) {
      await s.endsTurn(run);
      expect(s.started).toEqual([critical.runId, low.runId].slice(0, Math.max(0, n - 1)));
    }
    expect(await db.$count(heartbeatRuns, eq(heartbeatRuns.status, "running"))).toBe(2);
  }, 120_000);

  it("gives no further place once the server shuts down", async () => {
    const busy = await works(2), critical = await waits("critical"), s = server(2);
    await waits("high");
    s.deps.executeRun.mockImplementation(async id => { s.started.push(id); s.at.closed = true; });
    for (const run of busy) await s.ends(run.id);
    await s.drain();
    expect(s.started).toEqual([critical.runId]);
  }, 120_000);

  it.each(["10", ""])("promises no place in line that another agent's task can take (setting '%s')", async value => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", value);
    const [turn] = await works(1), waiting = await waits("medium", { agentId: turn!.agentId }), critical = await waits("critical");
    await db.update(agents).set({ name: "Robin" }).where(eq(agents.id, turn!.agentId));
    const page = (await executionProjectionsForRuns(db, company, [waiting.runId])).get(waiting.runId)!;
    expect(page.label).toBe("Waiting for Robin");
    // The server with the page has the setting; the limit of places may stand on the servers that start runs alone.
    const s = server(1);
    await s.endsTurn(turn!);
    if (value) {
      expect(s.started).toEqual([critical.runId]);
      expect(page.agentQueue).toBeUndefined();
      expect(page.nextAction).toBe("Robin is running 1 of 1 tasks at once. This task is waiting for a free place; more important tasks go first.");
    } else {
      expect(s.started).toEqual([waiting.runId]);
      expect(page.agentQueue).toMatchObject({ position: 1, queuedCount: 1 });
      expect(page.nextAction).toBe("Robin is running 1 of 1 tasks at once. This task is 1 of 1 in line and starts automatically when a slot frees.");
    }
  }, 120_000);

  it("still replaces a stuck run when the setting is on and nothing limits the places", async () => {
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", undefined);
    const agentId = await agent(), low = await waits("low", { agentId });
    await db.insert(heartbeatRuns).values(Array.from({ length: 6 }, () => ({ companyId: company, agentId, status: "succeeded" as const,
      invocationSource: "automation" as const, startedAt: new Date(), finishedAt: new Date() })));
    const stalled = async () => (await db.select({ is: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, low.runId)))[0]!.is;
    expect(await stalled()).toBe(true);
    vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", "4");
    expect(await stalled()).toBe(false);
  }, 120_000);

  it("orders one priority by the areas, then by the wait, and never an area before a priority", async () => {
    const [first, second] = (await db.insert(projects).values(["First", "Second"].map(name =>
      ({ companyId: company, name }))).returning()).map(project => project.id);
    const helper = await agent(), spare = await agent(), [turn] = await works(1), s = server(1);
    const none = await waits("medium"), inSecond = await waits("medium", { agentId: helper, issue: { projectId: second } });
    const byAgent = await waits("medium", { agentId: spare }), inFirst = await waits("medium", { issue: { projectId: first } });
    const critical = await waits("critical");
    // The project counts before the agent, so the helper's task in the second project stays in the second area.
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_AREAS", JSON.stringify([{ projects: [first!.toUpperCase()], agents: [helper] },
      { projects: [second], agents: [spare] }]));
    let last = turn!.id;
    for (let n = 0; n < 5; n++) { await s.ends(last); await s.drain(); last = s.started.at(-1)!; }
    expect(s.started).toEqual([critical, inFirst, inSecond, byAgent, none].map(run => run.runId));
  }, 120_000);

  it("keeps an area its places before everything but a person's own, and goes on without a list it cannot read", async () => {
    const safety = await agent({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 5 } } }), busy = await works(4), s = server(4);
    const own = [await waits("medium", { agentId: safety }), await waits("medium", { agentId: safety }), await waits("medium", { agentId: safety })];
    const critical = [await waits("critical"), await waits("critical")], asked = await waits("low", { asked: "task_retry" });
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_AREAS", JSON.stringify([{ agents: [safety], keep: 2 }]));
    for (const run of busy) { await s.ends(run.id); await s.drain(); }
    expect(s.started).toEqual([asked, own[0]!, own[1]!, critical[0]!].map(run => run.runId));
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_AREAS", "[{");
    await s.ends(own[0]!.runId);
    await s.drain();
    expect(s.started.at(-1)).toBe(critical[1]!.runId);
  }, 120_000);

  it("counts a task's own area before its project's, for a waiting run and for one at work", async () => {
    const [project] = await db.insert(projects).values({ companyId: company, name: "Second area" }).returning(), busy = await works(2), s = server(2);
    const issue = { projectId: project!.id };
    await waits("medium", { issue });
    const named = await waits("medium", { issue }), next = await waits("medium", { issue });
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_AREAS", JSON.stringify([{ tasks: [named.issueId.toUpperCase(), next.issueId], keep: 1 }, { projects: [project!.id] }]));
    await s.ends(busy[0]!.id);
    await s.drain();
    expect(s.started).toEqual([named.runId]);
    // The named one is at work and takes the place that its area keeps.
    const critical = await waits("critical");
    await s.ends(busy[1]!.id);
    await s.drain();
    expect(s.started).toEqual([named.runId, critical.runId]);
    await s.ends(named.runId);
    await s.drain();
    expect(s.started).toEqual([named.runId, critical.runId, next.runId]);
  }, 120_000);

  it("lets a medium run of an area go ahead for the places it keeps, and never a low one", async () => {
    const inArea = [await agent(), await agent()], busy = await works(3), s = server(3);
    const low = await waits("low", { agentId: inArea[0] }), high = await waits("high"), medium = await waits("medium", { agentId: inArea[1] });
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_AREAS", JSON.stringify([{ agents: inArea, keep: 2 }]));
    for (const run of busy) { await s.ends(run.id); await s.drain(); }
    expect(s.started).toEqual([medium, high, low].map(run => run.runId));
  }, 120_000);

  it("starts by priority after a restart, and puts a turn that goes on before the new ones of its priority", async () => {
    const [busy] = await works(1), s = server(2);
    const medium = await waits("medium"), critical = await waits("critical"), cut = await waits("critical", { run: { retryOfRunId: busy!.id } });
    expect(await s.queue.resumeFreshQueuedRunsAtStartup()).toEqual({ agents: 2 });
    await s.settle();
    expect(s.started).toEqual([critical.runId]);
    await s.ends(critical.runId);
    await s.drain();
    expect(s.started).toEqual([critical.runId, cut.runId]);
    // In one priority a turn that goes on comes before a new one that has waited longer.
    const goesOn = await waits("medium", { run: { continuationAttempt: 1 } });
    await s.ends(cut.runId);
    await s.drain();
    expect(s.started.at(-1)).toBe(goesOn.runId);
    await s.ends(goesOn.runId);
    await s.drain();
    expect(s.started.at(-1)).toBe(medium.runId);
  }, 120_000);

  it.each(["", "off", "true", "0"])("goes to the longest wait and to the agent's own next task with the setting at '%s'", async value => {
    vi.stubEnv("PAPERCLIP_RUN_SLOTS_BY_PRIORITY", value);
    const warned = vi.spyOn(logger, "warn");
    const [turn, busy] = await works(2), s = server(2);
    const medium = await waits("medium"), next = await waits("medium", { agentId: turn!.agentId });
    await waits("critical");
    await s.endsTurn(turn!);
    expect(s.started).toEqual([next.runId]);
    await s.ends(busy!.id);
    await s.drain();
    expect(s.started).toEqual([next.runId, medium.runId]);
    // A wrong value says so in the log, once.
    expect(warned.mock.calls.filter(call => String(call[0]).includes("PAPERCLIP_RUN_SLOTS_BY_PRIORITY"))).toHaveLength(["", "off"].includes(value) ? 0 : 1);
    warned.mockRestore();
  }, 120_000);

  async function controller(own: string, places?: string, ramp?: string) {
    const child = fork(fileURLToPath(new URL("../../__tests__/fixtures/running-slot-controller.ts", import.meta.url)), [], {
      execArgv: ["--import", fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url))],
      env: { ...process.env, PAPERCLIP_CROSS_PROCESS_WORK: "true", PAPERCLIP_SERVER_ROLE: "controller", HEARTBEAT_SCHEDULER_ENABLED: "true",
        PAPERCLIP_SERVER_MAX_RUNNING_RUNS: places, PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS: own,
        PAPERCLIP_SERVER_START_RAMP: ramp } });
    children.push(child);
    const send = async (message: string | object) => {
      child.send(message);
      const [reply] = await once(child, "message");
      if (reply.error) throw new Error(reply.error);
      return reply;
    };
    return { boot: String((await send(database.connectionString)).bootId), send };
  }

  it("holds both limits and starts nothing twice with two servers", async () => {
    const [small, large] = await Promise.all([controller("1", "4"), controller("4", "4")]);
    const waiting: Awaited<ReturnType<typeof waits>>[] = [];
    for (const priority of ["low", "low", "medium", "medium", "high", "high", "critical", "critical"] as const) waiting.push(await waits(priority));
    const running = () => db.select({ id: heartbeatRuns.id, boot: heartbeatRuns.controllerBootId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, company), eq(heartbeatRuns.status, "running")));
    // Each server is told of the oldest one only, as by its notification; it asks who goes before it.
    const oldest = [{ companyId: company, agentId: waiting[0]!.agentId }];
    await small.send(oldest);
    expect((await running()).map(run => [run.id, run.boot])).toEqual([[waiting[6]!.runId, small.boot]]);
    await large.send(oldest);
    expect((await running()).map(run => run.id).sort()).toEqual([4, 5, 6, 7].map(n => waiting[n]!.runId).sort());
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(inArray(heartbeatRuns.status, ["running"]));
    await Promise.all([small.send(oldest), large.send(oldest)]);
    const now = await running();
    expect(now.map(run => run.id).sort()).toEqual([0, 1, 2, 3].map(n => waiting[n]!.runId).sort());
    expect(now.filter(run => run.boot === small.boot).length).toBeLessThanOrEqual(1);
  }, 180_000);

  it("holds both limits on two servers, starts nothing twice, and has the run her word waits behind among the first", async () => {
    const servers = await Promise.all([controller("1", "3"), controller("3", "3")]), critical: Awaited<ReturnType<typeof waits>>[] = [];
    for (let n = 0; n < 5; n++) critical.push(await waits("critical"));
    const holds = await waits("low");
    await saves(holds);
    await Promise.all(servers.map(one => one.send([{ companyId: company, agentId: critical[0]!.agentId }])));
    const now = await db.select({ id: heartbeatRuns.id, boot: heartbeatRuns.controllerBootId }).from(heartbeatRuns).where(eq(heartbeatRuns.status, "running"));
    expect(now).toHaveLength(3);
    expect(now.map(run => run.id)).toContain(holds.runId);
    expect(now.filter(run => run.boot === servers[0]!.boot).length).toBeLessThanOrEqual(1);
  }, 120_000);

  it.each([["its task", "2"], ["what no check sees before", "3"]])("lets one start that hangs hold up only itself, on two servers, when another transaction holds %s",
    async (held, own) => {
      const servers = await Promise.all([controller(own), controller(own)]), other = createDb(database.connectionString, { maxConnections: 1 });
      const hangs = await waits("critical"), others: Awaited<ReturnType<typeof waits>>[] = [];
      for (let n = 0; n < 4; n++) others.push(await waits("medium"));
      const running = () => db.select({ id: heartbeatRuns.id, boot: heartbeatRuns.controllerBootId }).from(heartbeatRuns).where(eq(heartbeatRuns.status, "running"));
      const all = () => Promise.all(servers.map(one => one.send([{ companyId: company, agentId: hangs.agentId }])));
      const run = async (expected: typeof others) => {
        const asked = all();
        asked.catch(() => undefined);
        await vi.waitFor(async () => expect((await running()).map(run => run.id).sort()).toEqual(expected.map(run => run.runId).sort()), { timeout: 20_000, interval: 200 });
        await asked;
      };
      let locked!: () => void, letGo!: () => void;
      const holds = new Promise<void>(resolve => { locked = resolve; }), released = new Promise<void>(resolve => { letGo = resolve; });
      const lock = other.transaction(async tx => {
        await tx.execute(held === "its task" ? sql`select 1 from issues where id = ${hangs.issueId} for update`
          : sql`select pg_advisory_xact_lock(hashtextextended(${`paperclip:external-admission:${company}:${hangs.agentId}`}, 0))`);
        locked();
        await released;
      });
      await holds;
      try {
        // A held task costs no server a place: the four others fill the two places of each. A start that hangs all the same keeps one.
        await run(others);
        // It still stands first in the line at the next pass.
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.status, "running"));
        await run([await waits("medium"), await waits("medium"), await waits("medium")]);
      } finally { letGo(); await lock; await other.$client.end(); }
      await vi.waitFor(async () => { await all(); expect((await running()).map(run => run.id)).toContain(hangs.runId); }, { timeout: 20_000, interval: 500 });
      const now = await running();
      expect(now).toHaveLength(4);
      for (const { boot } of servers) expect(now.filter(run => run.boot === boot).length).toBeLessThanOrEqual(Number(own));
    }, 120_000);

  it("counts a start that hangs among the first starts of a new server", async () => {
    const hangs = await waits("critical"), other = createDb(database.connectionString, { maxConnections: 1 });
    for (let n = 0; n < 3; n++) await waits("medium");
    const running = async () => (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.status, "running"))).map(run => run.id);
    let locked!: () => void, letGo!: () => void;
    const holds = new Promise<void>(resolve => { locked = resolve; }), released = new Promise<void>(resolve => { letGo = resolve; });
    const lock = other.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`paperclip:external-admission:${company}:${hangs.agentId}`}, 0))`);
      locked();
      await released;
    });
    await holds;
    try {
      // Two starts at first, one more after 60 seconds.
      const fresh = await controller("8", undefined, "2/1/60");
      await fresh.send([{ companyId: company, agentId: hangs.agentId }]);
      expect(await running()).toHaveLength(1);
    } finally { letGo(); await lock; await other.$client.end(); }
    await vi.waitFor(async () => expect(await running()).toContain(hangs.runId), { timeout: 20_000, interval: 200 });
    expect(await running()).toHaveLength(2);
  }, 120_000);

  it("still replaces a run that its agent's lesser ones went before, when only the server's own limit is set", async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    const medium = await waits("medium");
    for (let n = 0; n < 6; n++) await waits("low", { agentId: medium.agentId, run: { status: "succeeded", createdAt: new Date(), startedAt: new Date(), finishedAt: new Date() } });
    const [row] = await db.select({ stalled: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, medium.runId));
    expect(row!.stalled).toBe(true);
  }, 120_000);

  it("leaves a run in the line that its agent's more important ones go before, when only the server's own limit is set", async () => {
    const server = await controller("1"), agentId = await agent(), low = await waits("low", { agentId });
    for (let n = 0; n < 6; n++) {
      await waits("critical", { agentId });
      await server.send([{ companyId: company, agentId }]);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.status, "running"));
    }
    // The sweep cancels a run its agent keeps passing over and queues a new one, which would wait from the start again.
    // It runs in the server, so it is asked here under that server's own limit.
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS", "1");
    const [row] = await db.select({ stalled: queuedRunStalledSql(aliasedRun("heartbeat_runs"), new Date()) }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, low.runId));
    expect(row!.stalled).toBe(false);
  }, 120_000);
});
