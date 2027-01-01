import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueRecoveryActions, issueRelations, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { deliverReconciledExecutions, markExecutionReconciliation } from "./execution-recovery-resolution.js";
import { heartbeatService } from "./heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./heartbeat/run-admission.js";

type Statement = { query: string; params: unknown[] };
type PlanNode = { "Relation Name"?: string; "Actual Rows": number; "Actual Loops": number; "Rows Removed by Filter"?: number; Plans?: PlanNode[] };

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let sent: Statement[] = [];
const companyId = randomUUID(), userId = randomUUID();

beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("paperclip-interrupted-work-");
  db = createDb(database.connectionString);
  (db as unknown as { session: { logger: object } }).session.logger = { logQuery: (query: string, params: unknown[]) => { sent.push({ query, params }); } };
  await db.insert(authUsers).values({ id: userId, name: "Author", email: "author@example.test", emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(companies).values({ id: companyId, name: "Reports", issuePrefix: "REP", defaultResponsibleUserId: userId });
  await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
  // The real queue takes each run in; none is started.
  closeProcessRunAdmission();
}, 90_000);
// The search looks at all waiting work, so a case must not leave its own to the next.
beforeEach(async () => { await db.delete(issueRecoveryActions); });
afterAll(async () => {
  resetProcessRunAdmissionForTests();
  await db?.$client.end();
  await database?.cleanup();
});

/** One pass of the server: it looks for interrupted work and hands it to the real queue. */
const pass = () => deliverReconciledExecutions(db, heartbeatService(db).wakeup);

/** A task whose run broke off, and the settled hold that waits to go on. */
async function interrupted() {
  const agentId = randomUUID(), taskId = randomUUID(), runId = randomUUID();
  await db.insert(agents).values({ id: agentId, companyId, name: "Writer", adapterType: "process", adapterConfig: { command: "/usr/bin/true" }, status: "idle" });
  await db.insert(issues).values({ id: taskId, companyId, title: "Write the report", status: "todo", assigneeAgentId: agentId });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId: taskId, runtimeMode: "legacy", status: "failed", errorCode: "process_lost",
    finishedAt: new Date(), responsibleUserId: userId, contextSnapshot: { issueId: taskId } });
  const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: taskId, kind: "active_run_watchdog", status: "resolved", outcome: "restored",
    resolvedAt: new Date(), ownerType: "board", returnOwnerAgentId: agentId, cause: "legacy_execution_requires_reconciliation", fingerprint: `legacy-execution:${runId}`,
    nextAction: "Continue", evidence: { runId } }).returning();
  await markExecutionReconciliation(db, hold!, { runId, providerStopped: true, actionOutcome: "not_performed",
    outcomeEvidence: "The process stopped before it could write the report." }, userId);
  const evidence = async () => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id)))[0]!.evidence;
  const nextRuns = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, taskId), ne(heartbeatRuns.id, runId)));
  return { agentId, taskId, runId, holdId: hold!.id, evidence, nextRuns };
}

async function wentOnOnce(work: Awaited<ReturnType<typeof interrupted>>) {
  const { continuationDelivery, continuationRunId } = await work.evidence();
  expect(continuationDelivery).toBe("delivered");
  expect(await work.nextRuns()).toMatchObject([{ id: continuationRunId, agentId: work.agentId, retryOfRunId: work.runId, contextSnapshot: { recoveryActionId: work.holdId } }]);
}

it("goes on with interrupted work once, without reading the company's other runs", async () => {
  const work = await interrupted(), blockerId = randomUUID();
  await db.insert(issues).values({ id: blockerId, companyId, title: "Collect figures", status: "in_progress" });
  await db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: work.taskId, type: "blocks" });
  await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, invocation_source, finished_at)
    select ${companyId}::uuid, ${work.agentId}::uuid, 'succeeded', 'on_demand', now() - n * interval '1 minute' from generate_series(1, 20000) n`);
  await db.execute(sql`analyze heartbeat_runs`);
  await db.execute(sql`analyze issue_recovery_actions`);

  // The task waits for another one, so the hold stays and each pass looks for it again.
  sent = [];
  await pass();
  expect((await work.evidence()).continuationDelivery).toBe("pending");
  expect(await work.nextRuns()).toHaveLength(0);
  const searches = sent.filter(({ query }) => query.includes("continuation_source_run"));
  expect(searches.length).toBeGreaterThan(0);
  const read = (node: PlanNode): number => (node["Relation Name"] === "heartbeat_runs" ? (node["Actual Rows"] + (node["Rows Removed by Filter"] ?? 0)) * node["Actual Loops"] : 0)
    + (node.Plans ?? []).reduce((sum, child) => sum + read(child), 0);
  for (const { query, params } of searches) {
    const [row] = await db.$client.unsafe(`explain (analyze, format json) ${query}`, params as never[]);
    expect(read((row!["QUERY PLAN"] as [{ Plan: PlanNode }])[0].Plan)).toBeLessThanOrEqual(1);
  }

  await db.update(issues).set({ status: "done" }).where(eq(issues.id, blockerId));
  await pass();
  await pass();
  await wentOnOnce(work);
}, 120_000);

it.each(["not a run", "", "{}"])("goes on with the other work when a hold names %j instead of a run", async savedRunId => {
  const odd = await interrupted(), work = await interrupted();
  await db.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence}, '{executionReconciliation,runId}', ${JSON.stringify(savedRunId)}::jsonb)` })
    .where(eq(issueRecoveryActions.id, odd.holdId));
  await pass();
  await pass();
  await wentOnOnce(work);
  expect((await odd.evidence()).continuationDelivery).toBe("pending");
  expect(await odd.nextRuns()).toHaveLength(0);
}, 60_000);
