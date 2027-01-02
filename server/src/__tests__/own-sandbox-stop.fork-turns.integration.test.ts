import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, environmentLeases, heartbeatRuns, issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { NATIVE_COMPLETION_CONTRACT_SCHEMA } from "../services/native-runtime/completion-contracts.js";
import { registerEmergencySandboxStops } from "../services/own-sandbox-stop.fork.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { captureClientQueries, explainGenericPlanTree, flattenRawPlan } from "./helpers/query-plan.js";

describe("cancelled turns left by a sandbox holder", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
  const other = { companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID() };
  const owner = { companyId, agentId, issueId };
  const finished = new Date(Date.now() - 60_000);

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("left-sandbox-turns-");
    db = createDb(database.connectionString, { maxConnections: 1 });
    await db.execute(sql`drop index if exists heartbeat_runs_company_bound_issue_updated_idx`);
    for (const scope of [owner, other]) {
      await db.insert(companies).values({ id: scope.companyId, name: "Sandbox", issuePrefix: scope.companyId.slice(0, 8) });
      await db.insert(agents).values({ companyId: scope.companyId, id: scope.agentId, name: "Worker" });
      await db.insert(issues).values({ companyId: scope.companyId, id: scope.issueId, title: "Work" });
    }
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => { await db.delete(environmentLeases); });
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  async function turn(scope = owner, finishedAt: Date | null = finished, phase = "observed", leaseExpiresAt: Date | null = null) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: scope.companyId, agentId: scope.agentId, nativeIssueId: scope.issueId,
      status: "cancelled", errorCode: "agent_not_invokable", finishedAt });
    await db.insert(nativeRunFinalizations).values({ companyId: scope.companyId, issueId: scope.issueId, runId, phase, leaseExpiresAt });
    return runId;
  }

  const mark = (leaseId: string, delta = 0) => ({ stoppedForHolder: { leaseId, stoppedAt: new Date(finished.getTime() + delta).toISOString() } });
  async function lease(runId: string, status = "released", delta = 0, scope = owner) {
    const id = randomUUID();
    await db.insert(environmentLeases).values({ id, companyId: scope.companyId, heartbeatRunId: runId, status, metadata: mark(id, delta) });
  }

  async function check() {
    const errors: unknown[] = [], released: string[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => errors.push(error) });
    try {
      const { queries } = await captureClientQueries(db, async () => {
        await registerEmergencySandboxStops(db, coordinator, () => true, async () => {}, async run => {
          released.push(run.runId);
        }).ready;
      });
      expect(errors).toEqual([]);
      const read = queries.find(q => q.query.includes("native_run_finalizations") && q.query.includes("stoppedForHolder,stoppedAt"))!;
      expect(read).toBeDefined();
      return { read, released };
    } finally { await coordinator.stop(); }
  }

  it("ignores stale or unfinished cancellations, missing or mismatched marks and settled finalizations", async () => {
    await lease(await turn(owner, null));
    await lease(await turn(owner, new Date(Date.now() - 86_400_000)), "released", -90_000_000);
    await lease(await turn(owner, finished, "committed"));
    const runId = await turn();
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1,
      schemaVersion: NATIVE_COMPLETION_CONTRACT_SCHEMA, policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" }).returning();
    await db.update(heartbeatRuns).set({ completionContractId: contract!.id }).where(eq(heartbeatRuns.id, runId));
    const [result] = await db.insert(nativeRunResults).values({ companyId, issueId, runId, completionContractId: contract!.id,
      serverFingerprint: "test", schemaStatus: "accepted", canonicalSha256: randomUUID(), resultJson: {} }).returning();
    await db.update(nativeRunFinalizations).set({ resultId: result!.id }).where(eq(nativeRunFinalizations.runId, runId));
    await lease(runId);
    const failed = await turn();
    await db.update(heartbeatRuns).set({ status: "failed" }).where(eq(heartbeatRuns.id, failed));
    await lease(failed);
    const unmatched = await turn();
    await lease(unmatched, "released", 1001);
    const id = randomUUID();
    await db.insert(environmentLeases).values([null, {}, mark("bad"), mark(randomUUID())]
      .map(metadata => ({ companyId, heartbeatRunId: unmatched, status: "released", metadata })));
    await db.insert(environmentLeases).values({ id, companyId, heartbeatRunId: unmatched, status: "released",
      metadata: { stoppedForHolder: { leaseId: id } } });
    const { read, released } = await check();
    expect(released).toEqual([]);
    expect(await db.$client.unsafe(read.query, read.params as never[])).toHaveLength(0);
  });

  it("keeps every qualifying lease across companies but releases only expired, down holders", async () => {
    const first = await turn(), second = await turn(other, finished, "observed", finished);
    await lease(first, "released", 1000);
    await lease(first, "pending_cleanup");
    await lease(second, "released", 0, other);
    await lease(await turn(owner, finished, "observed", new Date(Date.now() + 60_000)));
    const { read, released } = await check();
    expect(released.sort()).toEqual([first, second].sort());
    expect(await db.$client.unsafe(read.query, read.params as never[])).toHaveLength(4);
  });

  it("does not scan old finalizations with retained sandboxes waiting", async () => {
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, native_issue_id, status, finished_at)
      select ${companyId}, ${agentId}, ${issueId}, 'succeeded', now() - interval '1 hour' from generate_series(1, 2048)`);
    await db.execute(sql`insert into native_run_finalizations (company_id, issue_id, run_id, phase)
      select company_id, native_issue_id, id, 'committed' from heartbeat_runs where status='succeeded'`);
    await db.execute(sql`insert into environment_leases (company_id, heartbeat_run_id, status, updated_at)
      select company_id, id, 'released', now() - interval '2 days' from heartbeat_runs where status='succeeded'`);
    await db.execute(sql`insert into environment_leases (company_id, heartbeat_run_id, status, lease_policy, provider_lease_id, updated_at)
      select company_id, id, 'retained', 'reuse_by_environment', id::text, now() - interval '2 days'
      from heartbeat_runs where status='succeeded' limit 52`);
    const candidate = await turn();
    await lease(candidate);
    await lease(candidate, "retained");
    await db.execute(sql`analyze companies, heartbeat_runs, native_run_finalizations, environment_leases`);
    const { read, released } = await check();
    expect(released).toEqual([candidate]);
    const [row] = await db.$client.unsafe(`explain (analyze, format json) ${read.query}`, read.params as never[]);
    const custom = (row!["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0]!.Plan;
    for (const plan of [custom, await explainGenericPlanTree(db, read)]) {
      const scans = flattenRawPlan(plan).filter(n => ["heartbeat_runs", "native_run_finalizations", "environment_leases"].includes(String(n["Relation Name"])));
      const visited = scans.reduce((sum, n) => sum + Number(n["Actual Loops"]) * (Number(n["Actual Rows"]) + Number(n["Rows Removed by Filter"] ?? 0)), 0);
      expect(visited).toBeGreaterThan(0);
      expect.soft(visited).toBeLessThan(100);
    }
  });
});
