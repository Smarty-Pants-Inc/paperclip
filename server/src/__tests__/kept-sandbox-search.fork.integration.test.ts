// Real PostgreSQL. The search for kept sandboxes that may go, asked the way the server asks it, and the settlement behind it.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, expect, it } from "vitest";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues,
  startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { releasableRetainedOrphanCondition } from "../services/environment-retained-orphan-settlement.js";
import { OWNABLE_KINDS } from "../services/recovery/ownership-registry.js";

const kind = OWNABLE_KINDS.find(k => k.id === "environment_retained_orphan_sandbox")!;
const companyId = randomUUID(), agentId = randomUUID(), environmentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), workspaceId = randomUUID();
const day = 86_400_000, daysFromNow = (days: number) => new Date(Date.now() + days * day);
let tmp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;

beforeAll(async () => {
  tmp = await startEmbeddedPostgresTestDatabase("kept-sandbox-search-");
  db = createDb(tmp.connectionString);
  await db.insert(companies).values({ id: companyId, name: "Kept", issuePrefix: "KSS", requireBoardApprovalForNewAgents: false });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "codex_local",
    adapterConfig: {}, runtimeConfig: {}, permissions: {} });
  await db.insert(environments).values({ id: environmentId, name: "Fake", driver: "sandbox", status: "active", config: { provider: "fake" } });
  await db.insert(issues).values({ id: issueId, companyId, title: "Still at work in its folder" });
  await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
    strategyType: "remote_sandbox", name: "folder", status: "active", providerType: "fake" });
  await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "on_demand", status: "succeeded",
    finishedAt: daysFromNow(-40), nextEventSeq: 1 });
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => {
  await (db as unknown as { $client: { end(o: object): Promise<void> } })?.$client.end({ timeout: 5 }).catch(() => {});
  await tmp?.cleanup();
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
beforeEach(() => db.delete(environmentLeases));

/** A stopped sandbox, kept for reuse, in the folder where its task still runs. */
async function keptSandbox(more: Record<string, unknown> = {}) {
  const id = randomUUID();
  await db.insert(environmentLeases).values({ id, companyId, environmentId, issueId, executionWorkspaceId: workspaceId, heartbeatRunId: runId,
    status: "released", leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId: `box-${id}`, cleanupStatus: "success",
    releasedAt: daysFromNow(-39), expiresAt: daysFromNow(-1), metadata: { remoteExecutionTermination: { schema: "paperclip.remote-termination.v1",
      companyId, runId, leaseId: id, provider: "fake", providerLeaseId: `box-${id}`, state: "stopped", confirmedAt: daysFromNow(-39).toISOString() }, ...more } });
  return id;
}
const stoppedForItsHome = (until: Date) => ({ orphanedRunLeaseRecovery: { homeLeftOut: true, runId },
  nativeHomeLeftOut: { session: "s", paths: [{ path: "reports", again: false }], until: until.toISOString() } });
const listed = async () => (await kind.listInProgress!(db, 500, 0)).records;

it("removes a sandbox that was kept for its agent's home once its time is over, although its task still has the folder", async () => {
  const id = await keptSandbox(stoppedForItsHome(daysFromNow(-1)));
  const [record, ...others] = await listed();
  expect(others).toEqual([]);
  expect(record?.recordId).toBe(id);
  expect(await kind.settle!(db, record!, { now: new Date(), proof: { verdict: "gone", reason: "provider_stopped" } })).toMatchObject({ settled: true });
  expect((await db.select().from(environmentLeases))[0]!.status).toBe("pending_cleanup");
});

it("keeps it until then, and leaves a sandbox alone that its task goes on with", async () => {
  await keptSandbox(stoppedForItsHome(daysFromNow(1)));
  await keptSandbox();
  expect(await listed()).toEqual([]);
});

it("doesn't go through all tasks again for each sandbox when their list is larger than the working memory", async () => {
  for (let n = 0; n < 40; n++) await keptSandbox();
  await db.execute(sql`with folder as (insert into execution_workspaces (company_id, source_issue_id, mode, strategy_type, name, status, provider_type)
    select ${companyId}, ${issueId}, 'isolated_workspace', 'remote_sandbox', 'other', 'active', 'fake' from generate_series(1, 4000) returning id)
    insert into issues (company_id, title, execution_workspace_id) select ${companyId}, 'Another task', id from folder`);
  await db.update(issues).set({ title: "Still at work, and written last" }).where(eq(issues.id, issueId)); // At the end of the table.
  await db.execute(sql`analyze issues, environment_leases`);
  const plan = await db.transaction(async tx => {
    await tx.execute(sql`set local work_mem = '64kB'`);
    const search = tx.select({ id: environmentLeases.id }).from(environmentLeases).where(releasableRetainedOrphanCondition());
    const [row] = await tx.execute(sql`explain (analyze, buffers, format json) ${search}`) as unknown as Array<{ "QUERY PLAN": Array<{ Plan: Record<string, number> }> }>;
    return row!["QUERY PLAN"][0]!.Plan;
  });
  expect(plan["Actual Rows"]).toBe(0);
  expect(plan["Temp Read Blocks"]).toBe(0);
}, 60_000);
