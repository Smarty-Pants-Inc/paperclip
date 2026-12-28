// Fork guard: the search for a person's Retry that a shutdown stopped names the tasks' company, so the index by company
// and task serves it. Without the company, PostgreSQL 17 walks that whole index on each call.
import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { captureClientQueries, explainGenericPlanTree, flattenRawPlan } from "../../__tests__/helpers/query-plan.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "../../__tests__/helpers/route-test-harness.js";
import { recoveryService } from "./service.js";

describeEmbeddedPostgres("a person's Retry that a shutdown stopped", () => {
  const ctx = useEmbeddedPostgres("shutdown-stopped-retry-");

  async function company(name: string) {
    const companyId = randomUUID(), agentId = randomUUID();
    await ctx.db.insert(companies).values({ id: companyId, name, issuePrefix: `S${companyId.slice(0, 5)}` });
    await ctx.db.insert(agents).values({ id: agentId, companyId, name: "Agent", status: "idle", adapterType: "codex_local" });
    return { companyId, agentId };
  }
  const task = async (at: { companyId: string; agentId: string }) => {
    const [row] = await ctx.db.insert(issues).values({ companyId: at.companyId, title: "Waiting", status: "in_progress", assigneeAgentId: at.agentId }).returning();
    return row!.id;
  };
  const stopped = async (at: { companyId: string; agentId: string }, issueId: string, context: Record<string, unknown> = {}) => {
    const finishedAt = new Date(Date.now() - 60_000), runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, ...at, status: "interrupted", errorCode: "server_shutdown_interrupted", runtimeMode: "legacy",
      startedAt: finishedAt, finishedAt, resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
      contextSnapshot: { issueId, explicitUserContinuation: { previousRunId: randomUUID() }, ...context } });
    return runId;
  };

  it("looks it up by the task's company and finds the same run", async () => {
    const own = await company("Own"), other = await company("Other");
    const issueId = await task(own), otherIssueId = await task(other);
    const runId = await stopped(own, issueId);
    await stopped(own, await task(own));
    await stopped(own, issueId, { explicitUserContinuation: null });
    await stopped(other, otherIssueId);
    // Runs that name the task in no way the search reads, and another company's run, which never was this task's.
    await stopped(own, issueId, { issueId: null, taskId: issueId });
    await stopped(own, issueId, { issueId: issueId.toUpperCase() });
    await stopped(other, issueId);
    await ctx.db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, context_snapshot)
      select ${own.companyId}, ${own.agentId}, 'succeeded', jsonb_build_object('issueId', gen_random_uuid()) from generate_series(1, 2000)`);
    await ctx.db.execute(sql`analyze heartbeat_runs`);

    const service = recoveryService(ctx.db, { enqueueWakeup: vi.fn(async () => null) });
    const { queries } = await captureClientQueries(ctx.db, () => service.reconcileStrandedAssignedIssues({ issueId }));
    const search = queries.filter(q => q.query.includes("'explicitUserContinuation'") && q.query.includes("'{executionRecovery,providerWorkStarted}'"));
    expect(search).toHaveLength(1);

    // The plan helper prepares and asks in separate statements: they need the same connection.
    const planDb = createDb(ctx.connectionString, { maxConnections: 1 });
    const plan = await explainGenericPlanTree(planDb, search[0]!).finally(() => planDb.$client.end());
    const lookup = flattenRawPlan(plan).filter(node => node["Index Cond"]);
    expect(lookup.map(node => String(node["Index Cond"]))).toEqual([expect.stringContaining("company_id")]);
    const found = await ctx.db.$client.unsafe(search[0]!.query, search[0]!.params as never[]);
    expect(found.map(row => row.id)).toEqual([runId]);
  }, 120_000);
});
