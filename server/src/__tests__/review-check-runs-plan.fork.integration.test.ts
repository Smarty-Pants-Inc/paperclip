// Fork: the check of a failed review reads its task's runs since then. That read must go by the task's index, also in a table of many runs.
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { runsOfReview } from "../services/chat-channels/github/review-check-state.js";
import { changesOfEntry } from "../services/native-runtime/model-after-refusal.fork.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { captureClientQueries, explainGenericPlanTree, flattenRawPlan } from "./helpers/query-plan.js";

/** The newer indexes of heartbeat_runs that begin with the company, or hold few rows. An operator of a large table can go without
 * them, so a read that must be quick there may not lean on one: this file drops them. */
const NOT_EVERYWHERE = ["company_active_status_created", "company_agent_created_id", "company_bound_issue_updated", "company_context_issue_created", "company_cost_pending",
  "company_ctx_issue_secret_redactions", "company_late_receipt_pending", "company_legacy_issue_secret_redactions", "company_live_recovery_action", "company_retry_of_active",
  "held_interrupted_preparation", "legacy_interrupt_queue", "native_succeeded_unpresented", "secret_redaction_ctx_issue", "secret_redaction_paperclip_issue"].map(name => `heartbeat_runs_${name}_idx`);

describe("reads after a refusal, in a large company (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("review-check-plan-");
    db = createDb(temporary.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    for (const name of NOT_EVERYWHERE) await db.execute(sql.raw(`drop index if exists ${name}`));
    const left = await db.execute<{ name: string }>(sql`select indexname as name from pg_indexes where tablename = 'heartbeat_runs'`);
    expect(left.map(row => row.name).filter(name => NOT_EVERYWHERE.includes(name))).toEqual([]);
  }, 240_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  const company = async () => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Ledger", issuePrefix: `L${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reader", role: "engineer", adapterType: "paperclip_runner", adapterConfig: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Read the change", status: "in_progress", assigneeAgentId: agentId });
    return { companyId, agentId, issueId };
  };
  /** The nodes of the plan that read this table, and how many rows they read for nothing. */
  const reads = async (table: string, query: () => Promise<unknown>) => {
    const { queries } = await captureClientQueries(db, query), captured = queries.find(({ query }) => query.includes(`from "${table}"`))!;
    const nodes = flattenRawPlan(await explainGenericPlanTree(db, captured));
    return { nodes: nodes.map(node => node["Index Name"] ?? (node["Relation Name"] === table && node["Node Type"] !== "Bitmap Heap Scan" ? node["Node Type"] : null)).filter(Boolean),
      removed: nodes.reduce((sum, node) => sum + Number(node["Rows Removed by Filter"] ?? 0), 0) };
  };

  it("the runs of a review's task come from the task's index, from the review's own run on", async () => {
    const { companyId, agentId, issueId } = await company();
    const [first] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "failed", runtimeMode: "native", nativeIssueId: issueId, createdAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId } }).returning();
    const [second] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "failed", runtimeMode: "native", nativeIssueId: issueId, retryOfRunId: first!.id, contextSnapshot: { issueId } }).returning();
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, invocation_source, created_at, context_snapshot)
      select ${companyId}::uuid, ${agentId}::uuid, 'failed', 'automation', now() - make_interval(secs => n), jsonb_build_object('issueId', md5((n % 4000)::text)) from generate_series(1, 20000) n`);
    await db.execute(sql`analyze heartbeat_runs`);
    expect((await runsOfReview(db, companyId, issueId, first!.id)).map(run => run.id)).toEqual([second!.id, first!.id]);
    expect(await reads("heartbeat_runs", () => runsOfReview(db, companyId, issueId, first!.id))).toEqual({ nodes: ["heartbeat_runs_pkey", "heartbeat_runs_company_native_issue_created_idx"], removed: 0 });
  }, 120_000);

  it("the day's changes of an entry are counted over an index of the last day", async () => {
    const { companyId } = await company(), entry = { from: "route/one", to: "route/two", perDay: 3 };
    await db.execute(sql`insert into activity_log (company_id, actor_type, actor_id, entity_type, entity_id, action, created_at, details)
      select ${companyId}::uuid, 'system', case when n % 5000 = 0 then 'model-after-refusal' else 'other' end, 'issue', md5(n::text), 'issue.updated', now() - make_interval(mins => n),
        jsonb_build_object('source', 'model_after_refusal', 'entry', jsonb_build_object('from', 'route/one', 'to', 'route/two')) from generate_series(0, 40000) n`);
    await db.execute(sql`analyze activity_log`);
    expect(await changesOfEntry(db, companyId, entry)).toBe(1);
    const { nodes, removed } = await reads("activity_log", () => changesOfEntry(db, companyId, entry));
    expect(nodes).toEqual([expect.stringMatching(/^activity_log_company_(issue_)?created_idx$/)]);
    // Only the last day's rows, of 40,000.
    expect(removed).toBeLessThan(24 * 60 + 1);
  }, 120_000);
});
