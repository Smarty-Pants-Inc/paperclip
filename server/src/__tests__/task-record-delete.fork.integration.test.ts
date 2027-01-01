import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, assets, companies, createDb, documents, heartbeatRuns, issueAttachments, issueDocuments, issues } from "@paperclipai/db";
import { assertAgentDeletesNoTaskRecord } from "../services/task-record-delete.fork.js";
import { EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { captureClientQueries, explainGenericPlanTree, flattenRawPlan } from "./helpers/query-plan.js";

describe("the agent delete guard without the bound issue index", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), elsewhere = randomUUID(), agentId = randomUUID(), other = randomUUID();
  const task = { companyId, id: "12345678-abcd-4321-9876-123456789abc" };
  const kept = (...kinds: string[]) => ({ details: { code: "task_record_kept", kept: kinds } });
  const check = () => assertAgentDeletesNoTaskRecord(db, task);

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("agent-delete-guard-");
    db = createDb(database.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    await db.execute(sql`drop index if exists heartbeat_runs_company_bound_issue_updated_idx`);
    await db.insert(companies).values([{ id: companyId, name: "Here", issuePrefix: "HER" }, { id: elsewhere, name: "There", issuePrefix: "THR" }]);
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer" });
    await db.insert(issues).values([task.id, other].map(id => ({ companyId, id, title: id })));
    await db.execute(sql`insert into issues (company_id, title) select ${companyId}, 'Other' from generate_series(1,4096)`);
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, issue_id, context_snapshot)
      select company_id, ${agentId}, id, jsonb_build_object('taskId', id) from issues where id <> ${task.id}`);
    await db.execute(sql`analyze heartbeat_runs`);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  it.each([true, false])("a typed run blocks deletion without reading other tasks (native: %s)", async native => {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId: task.id, nativeIssueId: native ? task.id : null });
    try {
      const { queries } = await captureClientQueries(db, () => expect(check()).rejects.toMatchObject(kept("runs")));
      const read = queries.find(q => q.query.includes("heartbeat_runs"))!;
      const [row] = await db.$client.unsafe(`explain (analyze, format json) ${read.query}`, read.params as never[]);
      for (const tree of [(row!["QUERY PLAN"] as { Plan: Record<string, unknown> }[])[0]!.Plan, await explainGenericPlanTree(db, read)]) {
        const runs = flattenRawPlan(tree).filter(node => node["Relation Name"] === "heartbeat_runs");
        expect(runs.length).toBeGreaterThan(0);
        const examined = runs.reduce((sum, node) => sum + Number(node["Actual Loops"]) *
          (Number(node["Actual Rows"]) + Number(node["Rows Removed by Filter"] ?? 0)), 0);
        expect(examined).toBeLessThan(10);
      }
      // A UUID accepted by Postgres is not necessarily equal to the old text binding.
      await expect(assertAgentDeletesNoTaskRecord(db, { ...task, id: task.id.toUpperCase() })).resolves.toBeUndefined();
    } finally { await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, id)); }
  });

  it.each([
    [{ issueId: `  ${task.id}  `, taskId: other }, true], [{ taskId: ` ${task.id}` }, true],
    [{ issueId: "  ", taskId: task.id }, true], [{ issueId: null, taskId: task.id }, true],
    [{ issueId: 123, taskId: task.id }, true], [{ issueId: task.id }, true],
    [{ issueId: "bad", taskId: task.id }, false], [{ issueId: "\t", taskId: task.id }, false],
    [{ issueId: other, taskId: task.id }, false], [{ taskId: [task.id] }, false], [{}, false], [null, false],
  ] as const)("honours the legacy binding %j", async (contextSnapshot, blocked) => {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, contextSnapshot });
    await db.update(heartbeatRuns).set({ issueId: null }).where(eq(heartbeatRuns.id, id));
    try {
      if (blocked) await expect(check()).rejects.toMatchObject(kept("runs"));
      else await expect(check()).resolves.toBeUndefined();
    } finally { await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, id)); }
  });

  it("protects imported rows even if the scope trigger did not run", async () => {
    const id = randomUUID();
    await db.execute(sql`alter table heartbeat_runs disable trigger heartbeat_runs_set_scope_kind`);
    try {
      await db.insert(heartbeatRuns).values({ id, companyId, agentId, scopeKind: "company", contextSnapshot: { taskId: ` ${task.id} ` } });
    } finally { await db.execute(sql`alter table heartbeat_runs enable trigger heartbeat_runs_set_scope_kind`); }
    try { await expect(check()).rejects.toMatchObject(kept("runs")); }
    finally { await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, id)); }
  });

  it("ignores another company's runs and context shadowed by a task column", async () => {
    await db.insert(heartbeatRuns).values([
      { companyId: elsewhere, agentId, nativeIssueId: task.id },
      { companyId, agentId, issueId: other, contextSnapshot: { issueId: task.id } },
      { companyId, agentId, nativeIssueId: other, contextSnapshot: { taskId: task.id } },
    ]);
    await expect(check()).resolves.toBeUndefined();
  });

  it("still reports every cascading link even when its company disagrees with the task", async () => {
    const assetId = randomUUID(), documentId = randomUUID();
    await db.insert(assets).values({ companyId: elsewhere, id: assetId, objectKey: assetId, provider: "local", byteSize: 1, contentType: "text/plain", sha256: "a".repeat(64) });
    await db.insert(documents).values({ companyId: elsewhere, id: documentId, latestBody: "Keep" });
    await db.insert(issueAttachments).values({ companyId: elsewhere, issueId: task.id, assetId });
    await db.insert(issueDocuments).values({ companyId: elsewhere, issueId: task.id, documentId, key: "plan" });
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: task.id });
    await expect(check()).rejects.toMatchObject(kept("files", "documents", "runs"));
  });
});
