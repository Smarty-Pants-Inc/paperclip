import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createHeartbeatQueue } from "../services/heartbeat/queue.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "./helpers/heartbeat-queue.js";
import { captureClientQueries, captureTransactionQueries, explainGenericPlanTree, flattenRawPlan, type CapturedQuery } from "./helpers/query-plan.js";

describe("stranded wakes without the bound issue expression index", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), peer = randomUUID(), requestId = randomUUID();
  const issueId = randomUUID(), other = randomUUID(), released = randomUUID();
  const [lower, source, higher] = [randomUUID(), randomUUID(), randomUUID()].sort() as [string, string, string];
  const at = sql`'2026-01-03 12:00:00.000456+00'::timestamptz`;
  const ended = { companyId, agentId, status: "succeeded", finishedAt: new Date("2026-01-03T13:00:00Z") };

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("stranded-wake-reads-");
    db = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    await db.execute(sql`drop index if exists heartbeat_runs_company_bound_issue_updated_idx`);
    await db.insert(companies).values({ id: companyId, name: "Queue", issuePrefix: "QUE" });
    await db.insert(agents).values([agentId, peer].map(id => ({ companyId, id, name: id })));
    // All this unrelated work is newer than the saved wake's last run, but older than the release source.
    await db.execute(sql`insert into issues (company_id, title) select ${companyId}, 'Other ' || n from generate_series(1, 4096) n`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, native_issue_id, status, created_at, finished_at, context_snapshot)
      select company_id, ${agentId}, id, 'succeeded', '2026-01-02'::timestamptz + row_number() over () * interval '1 second',
        '2026-01-02 12:00+00', jsonb_build_object('issueId', id, 'taskId', id) from issues where company_id = ${companyId}`);
    // A search for space-padded context keys must not revisit the older unbound history either.
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, created_at, finished_at, context_snapshot)
      select ${companyId}, ${agentId}, 'succeeded', '2025-12-30', '2025-12-31', jsonb_build_object('taskId', gen_random_uuid())
      from generate_series(1, 512)`);
    await db.insert(issues).values([issueId, other, released].map(id => ({ id, companyId, title: id, status: "in_progress", assigneeAgentId: agentId })));
    await db.insert(agentWakeupRequests).values({ companyId, agentId, id: requestId, source: "automation", reason: "issue_execution_deferred",
      status: "deferred_issue_execution", payload: { issueId, _paperclipWakeContext: { wakeReason: "issue_blockers_resolved" } } });
    await db.insert(heartbeatRuns).values({ ...ended, id: source, issueId: released, createdAt: at, contextSnapshot: { issueId: released } });
    await db.execute(sql`analyze heartbeat_runs`);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  // Count rejected rows too: an ordered index walk can read the whole company to return one row (or none).
  async function checkWork(reads: CapturedQuery[]) {
    expect(reads.length).toBeGreaterThan(0);
    for (const read of reads) {
      const [row] = await db.$client.unsafe(`explain (analyze, format json) ${read.query}`, read.params as never[]);
      const custom = (row!["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0]!.Plan;
      for (const [kind, plan] of [["custom", custom], ["generic", await explainGenericPlanTree(db, read)]] as const) {
        const runs = flattenRawPlan(plan).filter(node => node["Relation Name"] === "heartbeat_runs");
        expect(runs.length).toBeGreaterThan(0);
        const examined = runs.reduce((sum, node) => sum + Number(node["Actual Loops"]) *
          (Number(node["Actual Rows"]) + Number(node["Rows Removed by Filter"] ?? 0)), 0);
        expect.soft(examined, `${kind} plan: runs examined`).toBeLessThan(100);
      }
    }
  }

  it.each([true, false])("finds the last bound run without walking newer tasks (prepared: %s)", async prepared => {
    // Hide Drizzle's preparation capability, not the database, for the inline path.
    const client = prepared ? db : new Proxy(db, { has: (target, key) => key !== "_" && Reflect.has(target, key) });
    const deps = createHeartbeatQueueTestDependencies(client);
    const queue = createHeartbeatQueue(client, deps);
    const [first, winner, shadow] = [randomUUID(), randomUUID(), randomUUID()].sort() as [string, string, string];
    const tied = new Date("2026-01-01T00:00:00Z");
    await db.insert(heartbeatRuns).values([
      { ...ended, id: first, issueId, createdAt: tied },
      { ...ended, id: winner, contextSnapshot: { taskId: issueId }, createdAt: tied },
      { ...ended, id: shadow, issueId: other, contextSnapshot: { taskId: issueId }, createdAt: tied },
    ]);
    // The scope trigger fills issue_id on insert. Recreate a context-only run, behind a conflicting raw match.
    await db.update(heartbeatRuns).set({ issueId: null }).where(eq(heartbeatRuns.id, winner));
    try {
      const { queries } = await captureClientQueries(db, () => queue.resumeDeferredExecutionReceipts({ companyId, requestId }));
      expect(deps.releaseIssueExecutionAndPromote).toHaveBeenCalledExactlyOnceWith(
        expect.objectContaining({ id: winner, companyId, sourceVersion: expect.any(String), finishedAt: ended.finishedAt }),
        { suppressImmediateRecovery: true, resumeStrandedQueue: true });
      await checkWork(queries.filter(q => q.query.includes("xmin") && q.query.includes("heartbeat_runs")));
    } finally {
      for (const id of [first, winner, shadow]) await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, id));
    }
  });

  it("doesn't read the runs without a task when the task has none", async () => {
    const deps = createHeartbeatQueueTestDependencies(db);
    const { queries } = await captureClientQueries(db, () => createHeartbeatQueue(db, deps).resumeDeferredExecutionReceipts({ companyId, requestId }));
    await checkWork(queries.filter(q => q.query.includes("xmin") && q.query.includes("heartbeat_runs")));
  });

  it("reads live bindings once per list, without letting an unbound or foreign run hide a wake", async () => {
    const foreign = randomUUID(), foreignAgent = randomUUID();
    await db.insert(companies).values({ id: foreign, name: "Other", issuePrefix: "OTH" });
    await db.insert(agents).values({ id: foreignAgent, companyId: foreign, name: "Other" });
    const tasks = Array.from({ length: 36 }, () => ({ id: randomUUID(), wake: randomUUID(), hold: randomUUID() }));
    await db.insert(issues).values(tasks.map(({ id }) => ({ id, companyId, title: id, status: "in_progress", assigneeAgentId: agentId })));
    await db.insert(issueRecoveryActions).values(tasks.map(t => ({ id: t.hold, companyId, sourceIssueId: t.id,
      kind: "active_run_watchdog", status: "resolved", cause: "seed", fingerprint: t.id, nextAction: "none" })));
    await db.insert(agentWakeupRequests).values(tasks.map(t => ({ id: t.wake, companyId, agentId, source: "automation",
      status: "deferred_issue_execution", updatedAt: new Date("2026-01-01"), payload: { issueId: t.id, mutation: "interaction",
        executionWait: { reason: "execution_recovery", recoveryActionId: t.hold } } })));
    const live = { companyId, agentId: peer, status: "running" };
    const contextOnly = [randomUUID(), randomUUID(), randomUUID()];
    await db.insert(heartbeatRuns).values([
      { ...live, nativeIssueId: tasks[0]!.id, issueId: tasks[4]!.id },
      { ...live, status: "scheduled_retry", issueId: tasks[1]!.id, contextSnapshot: { issueId: tasks[5]!.id } },
      { ...live, id: contextOnly[0], status: "queued", contextSnapshot: { issueId: ` ${tasks[2]!.id} `, taskId: tasks[6]!.id } },
      { ...live, id: contextOnly[1], contextSnapshot: { issueId: " ", taskId: ` ${tasks[3]!.id} ` } },
      { ...live, id: contextOnly[2], contextSnapshot: { issueId: "malformed", taskId: tasks[7]!.id } },
      { ...live, companyId: foreign, agentId: foreignAgent, nativeIssueId: tasks[8]!.id },
      { ...ended, issueId: tasks[9]!.id },
      { ...live, contextSnapshot: { issueId: 42, taskId: null } },
      ...Array.from({ length: 48 }, () => ({ ...live, contextSnapshot: null })),
    ]);
    for (const id of contextOnly) await db.update(heartbeatRuns).set({ issueId: null }).where(eq(heartbeatRuns.id, id!));
    await db.execute(sql`analyze heartbeat_runs, agent_wakeup_requests, issue_recovery_actions, issues`);
    for (const prepared of [true, false]) {
      const client = prepared ? db : new Proxy(db, { has: (target, key) => key !== "_" && Reflect.has(target, key) });
      const queue = createHeartbeatQueue(client, createHeartbeatQueueTestDependencies(client));
      for (const scope of [{ companyId }, {}]) {
        const { queries } = await captureClientQueries(db, () => queue.resumeDeferredExecutionReceipts(scope));
        const lists = queries.filter(q => q.query.includes("btrim") && q.query.includes("scheduled_retry") &&
          (q.query.includes("wakeCommentIds") || q.query.includes("retry_decision")));
        expect(lists).toHaveLength(2);
        for (const list of lists) {
          const rows = await db.$client.unsafe(list.query, list.params as never[]).values();
          const ids = rows.map(row => row[0]).filter(id => id !== requestId);
          expect(ids.sort()).toEqual(tasks.slice(4).map(t => t.wake).sort());
        }
        await checkWork(lists);
      }
    }
  });

  async function release(resumeStrandedQueue = true) {
    return captureTransactionQueries(db, async wrapped => {
      let drained = false;
      const adapter = createPostgresWakeQueueAdapter(wrapped, {
        resolveResponsibleUserId: async () => "owner",
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      });
      await adapter.withIssueExecutionLock({ companyId, runId: source, resumeStrandedQueue, now: new Date() }, async () => {
        drained = true;
        return { outcome: { kind: "released" }, postCommitEffects: [] };
      });
      return drained;
    });
  }

  it("proves there is no successor without walking older runs under the issue lock", async () => {
    const { result, queries } = await release();
    expect(result).toBe(true);
    await checkWork(queries.filter(q => q.query.includes("heartbeat_runs") && q.query.includes("btrim") && q.params.includes(released)));
  });

  it.each([
    ["older active", higher, -1, "scheduled_retry", false],
    ["older terminal", higher, -1, "succeeded", true],
    ["smaller tied id", lower, 0, "succeeded", true],
    ["larger tied id", higher, 0, "succeeded", false],
    ["one microsecond later", lower, 1, "succeeded", false],
  ] as const)("checks other agents only on stranded release: %s", async (_, id, delta, status, drains) => {
    await db.insert(heartbeatRuns).values({ ...ended, id, agentId: peer, issueId: released, status,
      finishedAt: status === "succeeded" ? ended.finishedAt : null, createdAt: sql`${at} + ${delta}::int * interval '1 microsecond'` });
    try {
      expect((await release()).result).toBe(drains);
      expect((await release(false)).result).toBe(true);
    } finally { await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, id)); }
  });
});
