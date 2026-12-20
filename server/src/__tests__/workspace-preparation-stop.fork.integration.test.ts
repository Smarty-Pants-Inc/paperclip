import { randomUUID } from "node:crypto";
import { mkdtemp } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, environmentLeases, environments, executionWorkspaces,
  heartbeatRuns, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import { prepareSandboxStopAndRetain } from "../services/sandbox-stop-and-retain.js";
import { withIndependentWorkspaceSourceLocks } from "../services/workspace-source-lock.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("workspace preparation waiting for a source", () => {
  const h = createAttentionServiceHarness();

  async function setup(native: boolean) {
    const { db } = h;
    const { companyId, workerId, reviewerId } = await h.seedCompany();
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    const local = { adapterType: "process", adapterConfig: { command: "true" } };
    await db.update(agents).set(native
      ? { adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" } }
      : local).where(eq(agents.id, workerId));
    await db.update(agents).set(local).where(eq(agents.id, reviewerId));
    const task = async (assigneeAgentId: string) => (await db.insert(issues).values({ companyId, title: "Check files",
      status: "in_progress", createdByUserId: userId, responsibleUserId: userId, assigneeAgentId }).returning())[0]!;
    const source = await task(workerId);
    const heartbeat = heartbeatService(db);
    const start = async (agentId: string, issueId: string) => {
      const run = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
      expect(run).not.toBeNull();
      return () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run!.id)).then(rows => rows[0]!);
    };
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true };
      next();
    });
    app.use("/api", agentRoutes(db, {}));
    app.use(errorHandler);
    return { app, heartbeat, start, task, source, workerId, reviewerId };
  }

  async function withHeldSource(source: { companyId: string; id: string }, check: (waiter: () => Promise<number | null>) => Promise<void>) {
    await withIndependentWorkspaceSourceLocks(h.db, { companyId: source.companyId, issueIds: [source.id] }, async tx => {
      const [holder] = await tx.execute(sql`select pg_backend_pid() as pid`);
      await check(async () => {
        const [row] = await h.db.execute(sql`select pid from pg_locks where locktype = 'advisory' and not granted
          and ${Number(holder!.pid)} = any(pg_blocking_pids(pid))`);
        return row ? Number(row.pid) : null;
      });
    });
  }

  async function pendingStop(source: { id: string; companyId: string }, agentId: string) {
    const { db } = h;
    const { companyId, id: issueId } = source;
    const [env] = await db.insert(environments).values({ name: randomUUID(), driver: "sandbox",
      config: { provider: "directory-lease", reuseLease: true } }).returning();
    await db.update(agents).set({ defaultEnvironmentId: env!.id }).where(eq(agents.id, agentId));
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId, sourceIssueId: issueId,
      name: "Source", mode: "shared_workspace", strategyType: "project_primary",
      cwd: await mkdtemp(join(process.env.PAPERCLIP_HOME!, "source-")) }).returning();
    await db.update(issues).set({ executionWorkspaceId: workspace!.id, executionWorkspacePreference: "reuse_existing",
      executionWorkspaceSettings: { mode: "shared_workspace" } }).where(eq(issues.id, issueId));
    const [prior] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue",
      status: "succeeded", finishedAt: new Date() }).returning();
    const [lease] = await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: prior!.id,
      environmentId: env!.id, executionWorkspaceId: workspace!.id, provider: "directory-lease", providerLeaseId: randomUUID(),
      leasePolicy: "reuse_by_environment", metadata: { agentId, pluginId: randomUUID(), driver: "sandbox" } }).returning();
    await prepareSandboxStopAndRetain(db, lease!);
    const runtime = environmentRuntimeService(db);
    const claim = await runtime.claimPredecessorStopOnly({ companyId, leaseId: lease!.id, heartbeatRunId: prior!.id });
    expect(claim).not.toBeNull();
    return async (phase: string) => {
      if (phase === "claim") await runtime.abandonClaimedStopOnly(claim!);
      else await db.update(environmentLeases).set({ status: "released", metadata: lease!.metadata })
        .where(eq(environmentLeases.id, lease!.id));
    };
  }

  it.each(["initial", "claim", "resume"] as const)("a board Stop during the %s wait frees the backend within 2 s", async phase => {
    const { app, heartbeat, start, source, workerId } = await setup(true);
    let read!: Awaited<ReturnType<typeof start>>;
    try {
      const endAttempt = phase === "initial" ? null : await pendingStop(source, workerId);
      if (endAttempt) {
        // Let preparation take the first lock. It releases it to observe the prior run's pending stop.
        await withHeldSource(source, async waiter => {
          read = await start(workerId, source.id);
          await expect.poll(waiter, { timeout: 10_000 }).not.toBeNull();
        });
      }
      await withHeldSource(source, async waiter => {
        // Both a missed stop and a released lease require preparation to take a fresh source lock.
        if (endAttempt) await endAttempt(phase);
        else read = await start(workerId, source.id);
        await expect.poll(waiter, { timeout: 10_000 }).not.toBeNull();
        const pid = await waiter();
        expect(pid).not.toBeNull();
        const run = await read();
        expect(run).toMatchObject({ status: "running", executionStage: "preparing", runtimeMode: "legacy" });
        const pressed = performance.now();
        await request(app).post(`/api/heartbeat-runs/${run.id}/cancel`).send({}).expect(200);
        expect(await read()).toMatchObject({ status: "cancelled", processPid: null });
        // A terminal run row alone does not prove that the preparation transaction was released.
        await expect.poll(() => h.db.execute(sql`select pid, state, wait_event from pg_stat_activity where pid = ${pid}`),
          { timeout: 2_000 }).toEqual([]);
        expect(performance.now() - pressed).toBeLessThan(2_000);
      });
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }, 30_000);

  it("without Stop only the same source waits and it runs when the holder releases", async () => {
    const { heartbeat, start, task, source, workerId, reviewerId } = await setup(false);
    let read!: Awaited<ReturnType<typeof start>>;
    try {
      await withHeldSource(source, async waiter => {
        read = await start(workerId, source.id);
        await expect.poll(waiter, { timeout: 10_000 }).not.toBeNull();
        const pid = await waiter();
        expect(pid).not.toBeNull();
        const other = await start(reviewerId, (await task(reviewerId)).id);
        await expect.poll(async () => (await other()).status, { timeout: 10_000 }).toBe("succeeded");
        expect(await waiter()).toBe(pid);
        expect(await read()).toMatchObject({ status: "running", executionStage: "preparing" });
      });
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
    expect(await read()).toMatchObject({ status: "succeeded" });
  }, 30_000);
});
