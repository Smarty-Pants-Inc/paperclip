import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, applyPendingMigrations, companies, createDb, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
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
    for (let message = 0; message < history; message++) await lease(message % 2 ? "finalized" : null, "expired");
    return { companyId, lease, newest: () => lease(null, "retained") };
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
});
