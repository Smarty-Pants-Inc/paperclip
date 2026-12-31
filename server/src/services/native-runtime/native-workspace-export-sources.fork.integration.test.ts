import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { sql } from "drizzle-orm";
import { agents, applyPendingMigrations, companies, createDb, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { nativeWorkspaceExportPendingForResource, nativeWorkspaceExportSources } from "./native-workspace-finalization-state.js";

// A conversation that keeps its sandbox gets one lease row per message, all with the sandbox's provider lease id. Each acquisition asks
// whether any of them still holds unsaved workspace files, so the read must reach only the rows that can still say yes.
describe("native workspace export sources of one sandbox", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    const external = resolveExternalTestDatabaseUrl("PAPERCLIP_WORKSPACE_RECOVERY_TEST_DATABASE_URL");
    if (external) { await applyPendingMigrations(external); temporary = { connectionString: external, cleanup: async () => {} }; }
    else temporary = await startEmbeddedPostgresTestDatabase("native-export-sources-");
    db = createDb(temporary.connectionString);
  }, 30_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  const bulky = { schema: "paperclip.native-execution-input.v6", padding: "x".repeat(300_000) };

  async function sandboxHistory(history: number) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), providerLeaseId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Export sources", issuePrefix: `S${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "One conversation", assigneeAgentId: agentId });
    const [environment] = await db.insert(environments).values({ name: providerLeaseId, driver: "sandbox", status: "active",
      config: { provider: "fake", image: "fake:test", reuseLease: true } }).returning();
    const lease = async (state: "finalized" | "prepared" | null, status: "expired" | "retained") => {
      const runId = randomUUID(), leaseId = randomUUID();
      const reference = state && { schema: "paperclip.native-workspace-sync/v3", state, leaseId, providerLeaseId, workspaceId: issueId,
        remoteCwd: "/work", resourceDisposition: "keep_running", descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64), finalHostSha256: null };
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
        status: state === "prepared" ? "failed" : "succeeded", finishedAt: new Date(),
        runnerProfileJson: { nativeExecutionInput: bulky, ...(reference ? { nativeWorkspaceSync: reference } : {}) } });
      const [row] = await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId: environment!.id, heartbeatRunId: runId, issueId,
        provider: "fake", providerLeaseId, leasePolicy: "reuse_by_environment", status, cleanupStatus: "success",
        metadata: { agentId, remoteCwd: "/work" } }).returning();
      return { row: row!, runId };
    };
    const custom = async (runStatus: string, profile: Record<string, unknown>) => {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
        status: runStatus as "succeeded", finishedAt: new Date(), runnerProfileJson: profile });
      const [row] = await db.insert(environmentLeases).values({ companyId, environmentId: environment!.id, heartbeatRunId: runId, issueId,
        provider: "fake", providerLeaseId, leasePolicy: "reuse_by_environment", status: "expired", cleanupStatus: "success",
        metadata: { agentId, remoteCwd: "/work" } }).returning();
      return { row: row!, runId };
    };
    for (let message = 0; message < history; message++) await lease(message % 2 ? "finalized" : null, "expired");
    // A failed run whose coordinator row is still `observed`, with no result: the state in which nativeWorkspaceSourcePending answers yes
    // for any remote workspace reference that is not JSON null.
    const observe = (runId: string) => db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", resultId: null });
    return { companyId, lease, custom, observe, newest: () => lease(null, "retained") };
  }

  it("reads only the rows that can still hold unsaved files, not every message the sandbox ever served", async () => {
    const f = await sandboxHistory(12);
    const prepared = await f.lease("prepared", "expired");
    const next = await f.newest();
    const sources = await nativeWorkspaceExportSources(db, next.row);
    expect(sources.map(source => source.lease.id)).toEqual([prepared.row.id]);
    expect(await nativeWorkspaceExportPendingForResource(db, next.row, next.runId)).toBe(true);
  });

  it("answers no, reading nothing heavy, once every earlier message saved its files", async () => {
    const f = await sandboxHistory(12);
    const next = await f.newest();
    expect(await nativeWorkspaceExportSources(db, next.row)).toEqual([]);
    expect(await nativeWorkspaceExportPendingForResource(db, next.row, next.runId)).toBe(false);
  });

  // The read leaves a row out only when neither matchPreparedRemoteWorkspaceSource nor nativeWorkspaceSourcePending can say yes for it:
  // a remote reference or a native descriptor still `prepared`, or a failed run that has a remote reference at all.
  it.each([
    ["succeeded", {}, false],
    ["succeeded", { remoteWorkspace: { state: "saved" } }, false],
    ["succeeded", { remoteWorkspace: { state: "prepared" } }, true],
    ["succeeded", { nativeWorkspaceSync: { state: "finalized" } }, false],
    ["succeeded", { nativeWorkspaceSync: { state: "prepared" } }, true],
    ["failed", { remoteWorkspace: { state: "saved" } }, true],
    ["failed", { remoteWorkspace: null }, false],
    ["failed", {}, false],
    ["failed", { nativeWorkspaceSync: { state: "finalized" } }, false],
    ["cancelled", { remoteWorkspace: { state: "saved" } }, false],
    ["succeeded", { remoteWorkspace: "prepared" }, false],
    ["succeeded", { nativeWorkspaceSync: ["prepared"] }, false],
    ["succeeded", { remoteWorkspace: { state: "prepared" }, nativeWorkspaceSync: { state: "finalized" } }, true],
  ] as const)("a %s run with profile %j is %s the read", async (status, profile, included) => {
    const f = await sandboxHistory(0);
    const row = await f.custom(status, profile as Record<string, unknown>);
    const next = await f.newest();
    const ids = (await nativeWorkspaceExportSources(db, next.row)).map(source => source.lease.id);
    expect(ids).toEqual(included ? [row.row.id] : []);
  });

  // The filter is a necessary condition of `observedRemoteWorkspace`: `remoteWorkspace is not null and <> 'null'::jsonb`. Any value that is
  // present and is not JSON null, including an empty array, an array holding null and an empty object, still protects a failed run's files.
  it.each([
    ["an empty array", []],
    ["an array holding null", [null]],
    ["an array holding an object", [{ state: "saved" }]],
    ["an empty object", {}],
    ["a string", "saved"],
    ["a number", 0],
    ["false", false],
  ] as const)("a failed run whose remote workspace reference is %s stays in the read and its files stay protected", async (_name, remoteWorkspace) => {
    const f = await sandboxHistory(0);
    const row = await f.custom("failed", { remoteWorkspace });
    await f.observe(row.runId);
    const next = await f.newest();
    expect((await nativeWorkspaceExportSources(db, next.row)).map(source => source.lease.id)).toEqual([row.row.id]);
    expect(await nativeWorkspaceExportPendingForResource(db, next.row, next.runId)).toBe(true);
  });

  it("asks for the files of every company in the sandbox, and only for those of one company when it is named", async () => {
    const f = await sandboxHistory(0);
    await f.lease("prepared", "expired");
    const next = await f.newest(), another = randomUUID();
    expect(await nativeWorkspaceExportPendingForResource(db, { ...next.row, companyId: another }, next.runId)).toBe(true);
    expect(await nativeWorkspaceExportPendingForResource(db, { ...next.row, companyId: another }, next.runId, another)).toBe(false);
    expect(await nativeWorkspaceExportPendingForResource(db, next.row, next.runId, f.companyId)).toBe(true);
  });

  it("does not protect a failed run whose remote workspace reference is JSON null or absent", async () => {
    const f = await sandboxHistory(0);
    for (const profile of [{ remoteWorkspace: null }, {}]) await f.observe((await f.custom("failed", profile)).runId);
    const next = await f.newest();
    expect(await nativeWorkspaceExportSources(db, next.row)).toEqual([]);
    expect(await nativeWorkspaceExportPendingForResource(db, next.row, next.runId)).toBe(false);
  });

  // The workspace of a run is named inside its profile JSON as text. Joining it by casting the table's key to text cannot use the key's index,
  // so each row scanned a company's whole set of workspaces: ~170 ms per lease row on a busy instance.
  it("joins each run to its workspace through the workspace key", async () => {
    const f = await sandboxHistory(0);
    const { companyId } = f;
    await db.execute(sql`insert into execution_workspaces (company_id, mode, strategy_type, name, status, provider_type)
      select ${companyId}::uuid, 'isolated_workspace', 'git_worktree', 'filler ' || g, 'active', 'cloud_sandbox' from generate_series(1, 4000) g`);
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId, mode: "isolated_workspace", strategyType: "git_worktree", name: "the one",
      status: "active", providerType: "cloud_sandbox", cwd: "/work", providerRef: "/work", metadata: {} }).returning();
    for (let i = 0; i < 6; i++) await f.custom("succeeded", { remoteWorkspace: { state: "prepared", workspaceId: workspace!.id } });
    const next = await f.newest();
    await db.execute(sql`analyze execution_workspaces`); await db.execute(sql`analyze heartbeat_runs`); await db.execute(sql`analyze environment_leases`);
    const query = nativeWorkspaceExportSources(db, next.row).toSQL();
    let text = query.sql;
    for (let i = query.params.length - 1; i >= 0; i--) {
      const value = query.params[i];
      text = text.replaceAll(`$${i + 1}`, typeof value === "string" ? `'${value.replace(/'/g, "''")}'` : String(value));
    }
    const plan = JSON.stringify(await db.execute(sql.raw(`explain (format json) ${text}`)));
    expect(plan).toContain("execution_workspaces_pkey");
    expect(plan).not.toContain("(id)::text");
    const sources = await nativeWorkspaceExportSources(db, next.row);
    expect(sources).toHaveLength(6);
    expect(sources.every(source => source.workspace?.id === workspace!.id)).toBe(true);
  });
});
