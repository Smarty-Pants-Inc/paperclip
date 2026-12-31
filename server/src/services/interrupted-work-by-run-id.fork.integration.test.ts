import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, beforeEach, expect, it } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agents, companies, createDb, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { deliverReconciledExecutions } from "./execution-recovery-resolution.js";

type Wake = Parameters<typeof deliverReconciledExecutions>[1];
type Statement = { query: string; params: unknown[] };
type PlanNode = { "Relation Name"?: string; "Node Type": string; "Actual Rows": number; "Actual Loops": number; "Rows Removed by Filter"?: number; Plans?: PlanNode[] };

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let sent: Statement[] = [];

beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("paperclip-interrupted-work-");
  db = createDb(database.connectionString);
  (db as unknown as { session: { logger: object } }).session.logger = { logQuery: (query: string, params: unknown[]) => { sent.push({ query, params }); } };
}, 90_000);
// The search looks across all companies, so a case must not leave its waiting work to the next.
beforeEach(async () => { await db.delete(issueRecoveryActions); });
afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

/** An agent with a task whose run broke off, and the settled hold that waits to go on. `savedRunId` is what the hold names. */
async function interrupted(companyId: string, savedRunId?: string) {
  const agentId = randomUUID(), taskId = randomUUID(), runId = randomUUID();
  await db.insert(agents).values({ id: agentId, companyId, name: `Agent ${agentId.slice(0, 6)}`, adapterType: "paperclip_runner", adapterConfig: {}, status: "active" });
  await db.insert(issues).values({ id: taskId, companyId, title: "A task that broke off", status: "in_progress", workMode: "standard", assigneeAgentId: agentId });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId: taskId, status: "failed", invocationSource: "on_demand", finishedAt: new Date() });
  const named = savedRunId ?? runId;
  const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: taskId, kind: "active_run_watchdog", status: "resolved", outcome: "blocked",
    resolvedAt: new Date(), ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation", fingerprint: `test:${runId}`,
    nextAction: "Go on.", maxAttempts: 3, evidence: { runId: named, continuationDelivery: "pending", executionReconciliation: { runId: named } } }).returning();
  return { agentId, taskId, runId, holdId: hold!.id };
}

async function company() {
  const id = randomUUID();
  await db.insert(companies).values({ id, name: "Interrupted work", issuePrefix: `I${id.slice(0, 6)}` });
  return id;
}

/** Stands in for the queue: notes who is woken, and makes the run that goes on. */
function queue(companyId: string) {
  const woken: { agentId: string; previousRunId: unknown }[] = [];
  const wake = (async (agentId, options) => {
    woken.push({ agentId, previousRunId: options?.contextSnapshot?.previousRunId });
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", contextSnapshot: options?.contextSnapshot }).returning();
    return run!;
  }) as Wake;
  return { woken, wake };
}

const delivery = async (holdId: string) =>
  (await db.select({ evidence: issueRecoveryActions.evidence }).from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId)))[0]!.evidence.continuationDelivery;

it("goes on with interrupted work without reading the company's other runs", async () => {
  const companyId = await company();
  const work = await interrupted(companyId);
  await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, invocation_source, finished_at)
    select ${companyId}::uuid, ${work.agentId}::uuid, 'succeeded', 'on_demand', now() - n * interval '1 minute' from generate_series(1, 20000) n`);
  await db.execute(sql`analyze heartbeat_runs`);
  await db.execute(sql`analyze issue_recovery_actions`);

  // What the search costs while the hold waits: nobody can be woken yet.
  sent = [];
  await deliverReconciledExecutions(db, (async () => null) as Wake);
  const searches = sent.filter(({ query }) => query.includes("continuation_source_run"));
  expect(searches.length).toBeGreaterThan(0);
  for (const { query, params } of searches) {
    const [row] = await db.$client.unsafe(`explain (analyze, format json) ${query}`, params as never[]);
    const read = (node: PlanNode): number => (node["Relation Name"] === "heartbeat_runs"
      ? (node["Actual Rows"] + (node["Rows Removed by Filter"] ?? 0)) * node["Actual Loops"] : 0) + (node.Plans ?? []).reduce((sum, child) => sum + read(child), 0);
    expect(read((row!["QUERY PLAN"] as [{ Plan: PlanNode }])[0].Plan)).toBeLessThanOrEqual(1);
  }

  const { woken, wake } = queue(companyId);
  await deliverReconciledExecutions(db, wake);
  expect(woken).toEqual([{ agentId: work.agentId, previousRunId: work.runId }]);
  expect(await delivery(work.holdId)).toBe("delivered");
}, 120_000);

it.each(["not a run", "", "{}"])("goes on with the other work when a hold names %j instead of a run", async savedRunId => {
  const companyId = await company();
  const odd = await interrupted(companyId, savedRunId);
  const work = await interrupted(companyId);
  const { woken, wake } = queue(companyId);
  await deliverReconciledExecutions(db, wake);
  expect(woken).toEqual([{ agentId: work.agentId, previousRunId: work.runId }]);
  expect(await delivery(work.holdId)).toBe("delivered");
  expect(await delivery(odd.holdId)).toBe("pending");
}, 60_000);
