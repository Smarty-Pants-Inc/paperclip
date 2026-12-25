// Fork: a provider can send a date the cleanup did not write. It must not postpone any other sandbox.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, environmentLeases, executionWorkspaces, heartbeatRuns, issues } from "@paperclipai/db";
import { activityRoutes } from "../routes/activity.js";
import { expireAbandonedWorkspaceFileHolds, parkAbandonedWorkspaceFilesLease } from "../services/remote-workspace-abandoned-files-hold.js";
import { REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA } from "../services/remote-workspace-epoch-abandonment.js";
import { cleanUpReplacedSandboxes, nextReplacedSandboxCleanupAt } from "../services/replaced-sandbox-cleanup.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// test-budget:allow-standalone-db: the cleanup scheduler sees every company's leases and needs an isolated clock.
describe("the date on a sandbox that was put away", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), now = new Date("2026-12-25T12:00:00.000Z");
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("replaced-dates-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Reports", issuePrefix: "REP" });
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  it("shows removal is scheduled, not another month of storage, when nobody came back", async () => {
    const agentId = randomUUID(), issueId = randomUUID(), workspaceId = randomUUID(), runId = randomUUID();
    const leaseId = randomUUID(), providerLeaseId = randomUUID(), ended = new Date(+now - 31 * 86_400_000).toISOString();
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", status: "idle", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "done" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, scopeKind: "issue", status: "failed", runtimeMode: "native",
      nativeIssueId: issueId, finishedAt: new Date(ended), errorCode: "native_workspace_sync_out_retry_exhausted" });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      name: "March", strategyType: "project_primary", metadata: { remoteWorkspaceAbandonedEpochs: [{ schema: REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA,
        epoch: 1, runId, location: { providerLeaseId, leaseId }, abandonedAt: ended }] } });
    const [source] = await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, executionWorkspaceId: workspaceId,
      provider: "test", providerLeaseId, heartbeatRunId: runId, status: "released", leasePolicy: "reuse_by_environment",
      metadata: { replaceBeforeReuse: { schema: "paperclip.replace-before-reuse.v1", runId, predecessorRunId: runId, recordedAt: ended, refusedSave: true } } }).returning();
    expect(await parkAbandonedWorkspaceFilesLease(db, source!, ["released"])).toBe(true);
    expect(await expireAbandonedWorkspaceFileHolds(db, now)).toEqual({ expired: 1 });
    expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId)))[0]?.status).toBe("pending_cleanup");
    const app = express();
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: "board" }; next(); });
    app.use("/api", activityRoutes(db));
    const history = await request(app).get(`/api/issues/${issueId}/activity`).expect(200);
    expect(history.body).toContainEqual(expect.objectContaining({ action: "workspace.abandoned_files_released",
      details: expect.objectContaining({ leasesHandedToCleanup: 1, summary: expect.stringContaining("scheduled for removal") }) }));
  });

  async function retired(until: string | null) {
    const [row] = await db.insert(environmentLeases).values({ companyId, provider: "test", providerLeaseId: randomUUID(),
      status: "retained", leasePolicy: "reuse_by_environment", metadata: { reusableSandboxKeptAfterReplacement: { disposition: "retire" },
        ...(until ? { sandboxPutAway: { until } } : {}) } }).returning();
    return row!.id;
  }
  const status = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!.status;
  it("still finds and hands off both due leases when the provider used a different date format", async () => {
    const odd = await retired("31/12/2026"), due = await retired(null);
    try {
      await expect.soft(nextReplacedSandboxCleanupAt(db, 100, +now)).resolves.toBe(+now);
      await cleanUpReplacedSandboxes(db, now);
      expect([await status(odd), await status(due)]).toEqual(["pending_cleanup", "pending_cleanup"]);
    } finally { await db.delete(environmentLeases).where(eq(environmentLeases.id, odd)); await db.delete(environmentLeases).where(eq(environmentLeases.id, due)); }
  });
  it("does not lose the next cleanup to an impossible date", async () => {
    const odd = await retired("2026-13-45T00:00:00.000Z");
    try {
      expect(await nextReplacedSandboxCleanupAt(db, 100, +now)).toBe(+now);
      await cleanUpReplacedSandboxes(db, now);
      expect(await status(odd)).toBe("pending_cleanup");
    } finally { await db.delete(environmentLeases).where(eq(environmentLeases.id, odd)); }
  });
  it("keeps a valid future date and honors it to the millisecond", async () => {
    const past = await retired(new Date(+now - 1).toISOString()), future = await retired(new Date(+now + 1).toISOString());
    await cleanUpReplacedSandboxes(db, now);
    expect([await status(past), await status(future)]).toEqual(["pending_cleanup", "retained"]);
    expect(await nextReplacedSandboxCleanupAt(db, 100, +now)).toBe(+now + 1);
    await cleanUpReplacedSandboxes(db, new Date(+now + 1));
    expect(await status(future)).toBe("pending_cleanup");
  });
});
