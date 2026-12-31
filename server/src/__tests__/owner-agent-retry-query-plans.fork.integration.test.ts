// test-budget:allow-standalone-db: counts the rows that a query reads, so nothing else may write to these tables.
//
// Fork suite: who pressed a Retry is read from its receipt. That is one look by the receipt's id, however many requests the
// company has, and none for a run that names no Retry. The order of an agent's waiting runs asks it for every one of them.
import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues } from "@paperclipai/db";
import { agentQueuedRunLine, listPersonOriginSourceRunIds } from "../services/heartbeat/queued-run-line.js";
import { issueService } from "../services/issues.js";
import { isPersonOwnWakeSql } from "../services/person-own-wake.js";
import { explicitRetryAt } from "../services/saved-receipt-authority.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { captureClientQueries, explainGenericPlanTree, flattenRawPlan, type CapturedQuery } from "./helpers/query-plan.js";

/** Requests of the company that have nothing to do with a Retry. A larger number shows the times on a big server. */
const REQUESTS = Number(process.env.RETRY_PLAN_REQUESTS ?? 8_000);
const WAITING = 50;

describe("who pressed a Retry is looked up by the receipt's id (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("owner-agent-retry-plans-");
    db = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  /** Rows of agent_wakeup_requests that these queries read, dropped ones included, and the time they took. */
  async function cost(queries: CapturedQuery[]) {
    let rows = 0, ms = 0;
    const plans: Record<string, unknown>[] = [];
    for (const query of queries.filter(entry => /^\s*(select|with)/i.test(entry.query))) {
      const plan = await explainGenericPlanTree(db, query);
      ms += Number(plan["Actual Total Time"] ?? 0);
      if (query.query.includes("agent_wakeup_requests")) plans.push(plan);
      for (const node of flattenRawPlan(plan)) {
        if (node["Relation Name"] !== "agent_wakeup_requests") continue;
        rows += (Number(node["Actual Rows"] ?? 0) + Number(node["Rows Removed by Filter"] ?? 0)
          + Number(node["Rows Removed by Index Recheck"] ?? 0)) * Number(node["Actual Loops"] ?? 1);
      }
    }
    return { rows, ms: Math.round(ms * 10) / 10, plans };
  }

  it("reads a few rows for each waiting run, not all of the company's requests", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), P = "person-p";
    await db.insert(companies).values({ id: companyId, name: "Retry plans", issuePrefix: `R${companyId.slice(0, 5).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Builder", adapterType: "process" });
    await db.execute(sql`insert into agent_wakeup_requests (company_id, agent_id, source, reason, status, requested_by_actor_type,
        requested_by_actor_id, idempotency_key, payload, requested_at)
      select ${companyId}::uuid, ${agentId}::uuid, 'on_demand', 'issue_commented', 'completed', 'user', ${P}, 'conversation-comment:' || gen_random_uuid(),
        jsonb_build_object('issueId', gen_random_uuid(), 'note', repeat('x', 200)), now() - (n || ' seconds')::interval
      from generate_series(1, ${REQUESTS}::int) n`);
    const at = Date.now();
    const waiting = Array.from({ length: WAITING }, (_, n) => ({ n, issueId: randomUUID(), sourceId: randomUUID(), runId: randomUUID(),
      receiptId: randomUUID(), dispatchId: randomUUID(),
      // Every second stopped run came from a Retry: pressed by the person, by an agent, or by nobody that is recorded.
      by: n % 2 ? null : (["person", "agent", "unknown"] as const)[(n / 2) % 3]! }));
    await db.insert(issues).values(waiting.map(row => ({ id: row.issueId, companyId, title: `Task ${row.n}`, status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: P })));
    const retried = waiting.filter(row => row.by);
    await db.insert(agentWakeupRequests).values(retried.flatMap(row => [
      { id: row.receiptId, companyId, agentId, source: "on_demand" as const, reason: "task_retry", status: "coalesced" as const,
        requestedByActorType: "user" as const, requestedByActorId: P, idempotencyKey: `task-retry:${row.receiptId}`,
        payload: { issueId: row.issueId, taskRetry: { schema: "paperclip.task-retry.v1", generationId: row.receiptId, sourceRunId: randomUUID(),
          actorId: P, ...(row.by === "person" ? { pressedBy: { kind: "person", forUserId: P } } : row.by === "agent"
            ? { pressedBy: { kind: "agent", agentId, runId: randomUUID(), forUserId: P, basis: "switch" } } : {}) } } },
      { id: row.dispatchId, companyId, agentId, source: "on_demand" as const, reason: "task_retry", status: "completed" as const,
        requestedByActorType: "user" as const, requestedByActorId: P, idempotencyKey: `task-retry-dispatch:${row.receiptId}`, payload: { issueId: row.issueId } },
    ]));
    await db.insert(heartbeatRuns).values(waiting.map(row => ({ id: row.sourceId, companyId, agentId, issueId: row.issueId, status: "failed" as const,
      invocationSource: "automation" as const, wakeupRequestId: row.by ? row.dispatchId : null, createdAt: new Date(at - 600_000 + row.n),
      startedAt: new Date(at - 600_000 + row.n), finishedAt: new Date(at - 300_000 + row.n),
      contextSnapshot: { issueId: row.issueId, ...(row.by ? { wakeReason: "task_retry", taskRetryRequestId: row.receiptId } : { wakeReason: "issue_monitor_due" }) } })));
    for (const row of retried) await db.update(agentWakeupRequests).set({ runId: row.sourceId })
      .where(inArray(agentWakeupRequests.id, [row.dispatchId, row.receiptId]));
    await db.insert(heartbeatRuns).values(waiting.map(row => ({ id: row.runId, companyId, agentId, issueId: row.issueId, status: "queued" as const,
      invocationSource: "automation" as const, createdAt: new Date(at - 60_000 + row.n),
      contextSnapshot: { issueId: row.issueId, wakeReason: "issue_continuation_needed", previousRunId: row.sourceId } })));
    await db.execute(sql`analyze`);

    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const sources = waiting.map(row => row.sourceId), person = waiting.find(row => row.by === "person")!;
    const readers: Record<string, () => Promise<unknown>> = {
      "the order of the waiting runs": () => agentQueuedRunLine(db, issueService(db), agent!, new Date(at)),
      "whose work a run is, with proof": () => listPersonOriginSourceRunIds(db, companyId, sources, { requirePersonProof: true }),
      "a person's own wake": () => db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), inArray(agentWakeupRequests.id, retried.map(row => row.dispatchId)),
        isPersonOwnWakeSql({ id: sql`${agentWakeupRequests.id}`, companyId: sql`${agentWakeupRequests.companyId}`,
          requestedByActorType: sql`${agentWakeupRequests.requestedByActorType}`, payload: sql`${agentWakeupRequests.payload}`,
          idempotencyKey: sql`${agentWakeupRequests.idempotencyKey}`, requestedByActorId: sql`${agentWakeupRequests.requestedByActorId}` }))),
      "when the person pressed": () => explicitRetryAt(db, { id: person.sourceId, companyId, agentId,
        contextSnapshot: { wakeReason: "task_retry", taskRetryRequestId: person.receiptId } }, person.issueId),
    };
    const answers: Record<string, unknown> = {}, costs: Record<string, { rows: number; ms: number }> = {}, plans: Record<string, unknown> = {};
    for (const [name, read] of Object.entries(readers)) {
      const { result, queries } = await captureClientQueries(db, read);
      answers[name] = result;
      const { plans: tree, ...spent } = await cost(queries);
      costs[name] = spent;
      plans[name] = tree;
    }
    if (process.env.RETRY_PLAN_FILE) await writeFile(process.env.RETRY_PLAN_FILE, JSON.stringify({ requests: REQUESTS, waiting: WAITING, costs, plans }, null, 1));
    // The answers themselves: every run has its place, and only the person's own press proves the person's work.
    expect([...(answers["the order of the waiting runs"] as string[])].sort()).toEqual(waiting.map(row => row.runId).sort());
    const own = retried.filter(row => row.by === "person");
    expect([...(answers["a person's own wake"] as Array<{ id: string }>)].map(row => row.id).sort()).toEqual(own.map(row => row.dispatchId).sort());
    expect([...(answers["whose work a run is, with proof"] as string[])].sort()).toEqual(own.map(row => row.sourceId).sort());
    // For the order alone, a Retry that nobody is recorded for keeps its place as before.
    expect((await listPersonOriginSourceRunIds(db, companyId, sources)).sort())
      .toEqual(retried.filter(row => row.by !== "agent").map(row => row.sourceId).sort());
    // A message of the person's that joined the agent's Retry makes that run the person's work again.
    const joined = retried.find(row => row.by === "agent")!;
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented", status: "coalesced",
      requestedByActorType: "user", requestedByActorId: P, runId: joined.sourceId, payload: { issueId: joined.issueId } });
    expect(await listPersonOriginSourceRunIds(db, companyId, sources, { requirePersonProof: true })).toContain(joined.sourceId);
    expect(answers["when the person pressed"]).toEqual(expect.any(String));
    // At most a handful of rows for each waiting run, whatever the company has besides.
    for (const [name, spent] of Object.entries(costs)) expect(spent.rows, `${name}: ${JSON.stringify(costs)}`).toBeLessThan(WAITING * 12);
  }, 300_000);
});
