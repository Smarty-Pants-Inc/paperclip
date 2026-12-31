// Fork: a person archives a finished task's workspace while the server still stops its sandbox after the turn.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agents, companies, createDb, environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots,
  heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { executionWorkspaceRoutes } from "../routes/execution-workspaces.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("archiving a workspace while its sandbox is still stopping", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("archive-during-sandbox-stop");
    db = createDb(database.connectionString);
  }, 120_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  /** A finished task with a committed save. The lease of its sandbox and the lease's run are as the case says. */
  async function finishedTask(input: { run: "succeeded" | "running"; claimEndsInMs?: number }) {
    const [company] = await db.insert(companies).values({ name: "Archive", issuePrefix: `A${randomUUID().slice(0, 5).toUpperCase()}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Worker", adapterType: "paperclip_runner" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company!.id, title: "Finished", status: "done", completedAt: new Date(),
      assigneeAgentId: agent!.id }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId: agent!.id, issueId: issue!.id, nativeIssueId: issue!.id,
      runtimeMode: "native", status: input.run, finishedAt: input.run === "succeeded" ? new Date() : null }).returning();
    const [environment] = await db.insert(environments).values({ name: `Boxes ${randomUUID()}`, driver: "sandbox", config: { provider: "boat" } }).returning();
    const workspaceId = randomUUID(), leaseId = randomUUID(), snapshotId = randomUUID(), providerLeaseId = `box-${randomUUID()}`, cwd = "/home/user/work";
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId: company!.id, sourceIssueId: issue!.id, name: "Files", cwd,
      providerRef: cwd, providerType: "cloud_sandbox", mode: "isolated_workspace", strategyType: "git_worktree", status: "active",
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 1, snapshotId, source: { kind: "empty" }, writerRunId: null,
        dirty: false, location: { environmentId: environment!.id, leaseId, providerLeaseId, remoteCwd: cwd } } } });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issue!.id));
    await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId: company!.id, executionWorkspaceId: workspaceId,
      sourceOperationId: randomUUID(), sourceRunId: run!.id, generation: 1, epoch: 1, status: "committed", objectKey: `save-${snapshotId}`,
      sha256: "a".repeat(64), byteSize: 1 });
    const stopping = input.claimEndsInMs !== undefined;
    await db.insert(environmentLeases).values({ id: leaseId, companyId: company!.id, environmentId: environment!.id, heartbeatRunId: run!.id,
      issueId: issue!.id, executionWorkspaceId: workspaceId, provider: "boat", providerLeaseId, leasePolicy: "ephemeral",
      status: stopping ? "pending_cleanup" : "active", ...(stopping ? { cleanupStatus: "failed", releasedAt: new Date(),
        failureReason: "paperclip_runner_destroy_after_turn" } : {}),
      metadata: { driver: "sandbox", remoteCwd: cwd, ...(stopping ? { pendingCleanupInFlight: true, pendingCleanupAttemptId: randomUUID(),
        pendingCleanupLeaseExpiresAtMs: Date.now() + input.claimEndsInMs! } : {}) } });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId: "local-board", companyIds: [company!.id], source: "local_implicit", isInstanceAdmin: true };
      next();
    });
    app.use("/api", executionWorkspaceRoutes(db));
    app.use(errorHandler);
    const path = `/api/execution-workspaces/${workspaceId}`;
    return { path, app, archive: () => request(app).patch(path).send({ status: "archived" }),
      stored: async () => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId)))[0]!,
      /** What the server's own cleanup writes when the provider has answered it. */
      settle: async () => {
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
        await db.update(environmentLeases).set({ status: "expired", cleanupStatus: "success", releasedAt: new Date(),
          metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ pendingCleanupInFlight: false, pendingCleanupLeaseExpiresAtMs: 0,
            remoteExecutionTermination: { schema: "paperclip.remote-termination.v1", companyId: company!.id, runId: run!.id, leaseId, provider: "boat",
              providerLeaseId, state: "destroyed", confirmedAt: new Date().toISOString() } })}::jsonb` }).where(eq(environmentLeases.id, leaseId));
      } };
  }

  it.each([
    ["the server's own stop is in flight", { run: "succeeded", claimEndsInMs: 15 * 60_000 }],
    ["the run of its lease has not ended", { run: "running" }],
  ] as const)("refuses while %s, keeps the workspace open, and closes it on the next try", async (_name, state) => {
    const task = await finishedTask(state);
    const refused = await task.archive();
    expect(refused.body.error).toBe("The sandbox is still stopping. Try again shortly.");
    expect(refused.status).toBe(409);
    expect(await task.stored()).toMatchObject({ status: "active", closedAt: null, cleanupReason: null });

    await task.settle();
    expect((await task.archive()).status).toBe(200);
    expect(await task.stored()).toMatchObject({ status: "archived", metadata: { remoteWorkspace: { location: null } } });
  }, 60_000);

  it("is not held open by the claim of a cleanup that ended without a result", async () => {
    const task = await finishedTask({ run: "succeeded", claimEndsInMs: -1 });
    const readiness = await request(task.app).get(`${task.path}/close-readiness`);
    expect(readiness.body).toMatchObject({ state: "ready", blockingReasons: [] });
  }, 60_000);
});
