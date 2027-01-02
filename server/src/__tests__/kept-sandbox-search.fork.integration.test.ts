// Real PostgreSQL. The search for kept sandboxes that may go, asked the way the server asks it, and the settlement behind it.
import { randomBytes, randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, expect, it } from "vitest";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues,
  startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { nextRetainedOrphanDueAt, releasableRetainedOrphanCondition } from "../services/environment-retained-orphan-settlement.js";
import { OWNABLE_KINDS } from "../services/recovery/ownership-registry.js";
import { prepareUnreadableSaveSandboxStop } from "../services/sandbox-stop-and-retain.js";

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

it("finds the sandboxes kept for a lost save without opening the metadata of all the others", async () => {
  const others = 300;
  for (let n = 0; n < others; n++) await db.insert(environmentLeases).values(await stoppedFor("reuse"));
  const [lease] = await db.insert(environmentLeases).values(await stoppedFor("its save")).returning();
  const since = new Date().toISOString(), nextCheckAt = daysFromNow(1).toISOString();
  expect(await prepareUnreadableSaveSandboxStop(db, lease!, { hold: { state: "gone", since, nextCheckAt } })).toMatchObject({ id: lease!.id });
  const held = OWNABLE_KINDS.find(k => k.id === "environment_saved_copy_hold")!;
  const opened = async () => {
    await db.execute(sql`select pg_stat_clear_snapshot()`);
    const [row] = await db.execute<{ pages: string }>(sql`select toast_blks_hit + toast_blks_read as pages from pg_statio_user_tables where relname = 'environment_leases'`);
    return Number(row!.pages);
  };
  const asked = async <T>(ask: (tx: Db) => Promise<T>) => {
    const answer = await db.transaction(async tx => { await tx.execute(sql`select pg_stat_force_next_flush()`); return ask(tx as unknown as Db); });
    return { answer, pages: await opened() };
  };
  const { pages: before } = await asked(async () => undefined);
  // When to ask the store again, and the list for the operator.
  const due = await asked(tx => nextRetainedOrphanDueAt(tx, new Date()));
  expect(due.answer?.toISOString()).toBe(nextCheckAt);
  const report = await asked(tx => held.listInProgress!(tx, 500, 0));
  expect(report.answer.records.map(record => record.recordId)).toEqual([lease!.id]);
  // Each of the others alone has more than two pages of it.
  expect(report.pages - before).toBeLessThan(others);
}, 60_000);

/** A row that a stop has settled, with metadata as large as a real one's. Random letters, so that the database can't pack them. */
async function stoppedFor(what: string): Promise<typeof environmentLeases.$inferInsert> {
  const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, await keptSandbox({ padding: randomBytes(6_000).toString("base64") })));
  await db.delete(environmentLeases).where(eq(environmentLeases.id, row!.id));
  return { ...row!, expiresAt: null, metadata: { ...row!.metadata, what } };
}
