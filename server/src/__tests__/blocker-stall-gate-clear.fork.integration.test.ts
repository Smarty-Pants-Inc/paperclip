import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, environmentLeases, environments,
  executionWorkspaces, heartbeatRuns, issueRecoveryActions, issueRelations, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { runningProcesses } from "../adapters/index.js";
import { environmentService } from "../services/environments.js";
import { DELIVERY_QUEUES } from "../services/delivery-work-notifications.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { agentRoutes } from "../routes/agents.js";
import { createAgentLifecycleEffects } from "../services/agent-lifecycle.js";
import { errorHandler } from "../middleware/index.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "../services/remote-workspace-epoch-abandonment.js";
import { notifyEnvironmentCleanup } from "../services/environment-cleanup-notifications.js";
import { notifyAgentStatusDispatch } from "../services/run-dispatch-notifications.js";
import { notifyAgentRecovery, notifyCompanyRecovery } from "../services/issue-recovery-notifications.js";
import { issueBlockerStalledWakeKey, wakeWaitersOfStalledIssues, type BlockerStallWakeup } from "../services/recovery/blocker-stall-wakeups.js";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE } from "../services/remote-workspace-writer-hold.js";
import { prepareSandboxStopAndRetain, settleStopOnlyCleanup } from "../services/sandbox-stop-and-retain.js";
import { recoveryService } from "../services/recovery/service.js";

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a stalled blocker's waiter is rechecked when its agent or workspace frees up", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let coordinator: ReturnType<typeof createDeliveryWorkCoordinator> | undefined;
  let recovery: ReturnType<ReturnType<typeof heartbeatService>["registerIssueStateRecoveryWork"]> | undefined;
  let heartbeat: ReturnType<typeof heartbeatService> | undefined;
  const errors: unknown[] = [];

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("blocker-stall-gate-clear-");
    db = createDb(database.connectionString);
  }, 90_000);
  afterEach(async () => {
    await recovery?.stop(); recovery = undefined;
    await coordinator?.stop(); coordinator = undefined;
    await heartbeat?.drainActiveRunExecutions(); heartbeat = undefined;
    errors.length = 0;
    await db.transaction(async tx => {
      await tx.execute(sql`set local client_min_messages = warning`);
      await tx.execute(sql`truncate companies cascade`);
    });
  });
  afterAll(async () => { await db?.$client.end({ timeout: 5 }); await database?.cleanup(); });

  async function startWorker() {
    coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true,
      onError: error => { errors.push(error); } });
    heartbeat ??= heartbeatService(db);
    recovery = heartbeat.registerIssueStateRecoveryWork(coordinator, () => true,
      { backstopMs: 24 * 3_600_000, fullBackstopMs: 24 * 3_600_000 });
    await recovery.ready;
    return { coordinator, recovery };
  }

  async function expectDeadline(work: ReturnType<typeof createDeliveryWorkCoordinator>, minutes: number) {
    await vi.waitFor(() => {
      const next = work.nextWakeAt();
      expect(next).toBeGreaterThan(Date.now() + (minutes - 1) * 60_000);
      expect(next).toBeLessThan(Date.now() + (minutes + 1) * 60_000);
    }, { timeout: 10_000 });
  }

  async function baseFixture(status: "blocked" | "todo" = "blocked", blockerId = randomUUID()) {
    const companyId = randomUUID(), userId = randomUUID(), agentId = randomUUID(), waiterId = randomUUID(), actionId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Gate clear", issuePrefix: `G${companyId.replaceAll("-", "").slice(0, 7)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Waiter", status: "idle", role: "engineer",
      adapterType: "process", adapterConfig: { command: "true" } });
    await db.insert(issues).values({ id: waiterId, companyId, title: "Waiting task", status, assigneeAgentId: agentId, responsibleUserId: userId });
    await db.insert(issues).values({ id: blockerId, companyId, title: "Stalled blocker", status: "blocked", responsibleUserId: userId });
    await db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: waiterId, type: "blocks" });
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: blockerId, kind: "run_recovery",
      status: "resolved", outcome: "blocked", ownerType: "board", cause: "native_session_retry_exhausted",
      fingerprint: "stall", nextAction: "Retry", resolvedAt: new Date() });
    return { companyId, userId, agentId, waiterId, blockerId, actionId };
  }

  const stalledWakes = (companyId: string, waiterId: string) => db.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_blocker_stalled"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${waiterId}`));

  type BaseFixture = Awaited<ReturnType<typeof baseFixture>>;
  async function addWaiter(f: BaseFixture, label: string, agentStatus: "idle" | "paused" = "idle") {
    const agentId = randomUUID(), issueId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId: f.companyId, name: `Waiter ${label}`, status: agentStatus,
      role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
    await db.insert(issues).values({ id: issueId, companyId: f.companyId, title: `Waiting task ${label}`, status: "blocked",
      assigneeAgentId: agentId, responsibleUserId: f.userId });
    await db.insert(issueRelations).values({ companyId: f.companyId, issueId: f.blockerId, relatedIssueId: issueId, type: "blocks" });
    return { agentId, issueId };
  }

  async function holdWorkspaceForEndedWriter(f: BaseFixture, waiter: { agentId: string; issueId: string }, label: string) {
    const workspaceId = randomUUID(), writerRunId = randomUUID(), writerAgentId = randomUUID(), writerIssueId = randomUUID(),
      leaseId = randomUUID(), environmentId = randomUUID(), providerLeaseId = `sbx_${randomUUID().slice(0, 8)}`,
      snapshotId = randomUUID(), remoteCwd = `/tmp/remote-${workspaceId.slice(0, 8)}`;
    const startedAt = new Date(Date.now() - 2 * 3_600_000), finishedAt = new Date(startedAt.getTime() + 60_000);
    await db.insert(agents).values({ id: writerAgentId, companyId: f.companyId, name: `Writer ${label}`, status: "idle",
      adapterType: "process", adapterConfig: { command: "true" } });
    await db.insert(issues).values({ id: writerIssueId, companyId: f.companyId, title: `Writer task ${label}`,
      status: "in_progress", assigneeAgentId: writerAgentId });
    const location = { environmentId, leaseId, providerLeaseId, remoteCwd };
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId: f.companyId, sourceIssueId: writerIssueId,
      mode: "isolated_workspace", strategyType: "git_worktree", name: `Task workspace ${label}`,
      providerType: "cloud_sandbox", cwd: remoteCwd,
      metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 4, dirty: false,
        source: { kind: "empty" }, location, snapshotId, writerRunId } } });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, waiter.issueId));
    await db.insert(heartbeatRuns).values({ id: writerRunId, companyId: f.companyId, agentId: writerAgentId,
      issueId: writerIssueId, status: "succeeded", runtimeMode: "legacy", invocationSource: "assignment",
      contextSnapshot: { issueId: writerIssueId }, createdAt: startedAt, startedAt, finishedAt });
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${workspaceId.slice(0, 8)}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId: f.companyId, issueId: writerIssueId,
      executionWorkspaceId: workspaceId, environmentId, heartbeatRunId: writerRunId, status: "active",
      leasePolicy: "ephemeral", provider: "fake", providerLeaseId, acquiredAt: startedAt, updatedAt: startedAt,
      metadata: { remoteCwd } });
    return { workspaceId, leaseId, writerRunId, providerLeaseId };
  }

  async function markWaiterSetupRefused(f: BaseFixture, waiter: { agentId: string; issueId: string }) {
    const at = new Date(Date.now() - 30 * 60_000);
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: waiter.agentId, issueId: waiter.issueId,
      status: "failed", runtimeMode: "legacy", invocationSource: "assignment", errorCode: "setup_failed",
      error: REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE, contextSnapshot: { issueId: waiter.issueId },
      createdAt: at, startedAt: at, finishedAt: new Date(at.getTime() + 60_000) });
  }

  async function patchAgent(companyId: string, userId: string, agentId: string, body: Record<string, unknown>) {
    const app = express(); app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId, companyIds: [companyId], isInstanceAdmin: true, source: "local_implicit" };
      next();
    });
    app.use("/api", agentRoutes(db)); app.use(errorHandler);
    return request(app).patch(`/api/agents/${agentId}`).send(body);
  }

  it("wakes at once when the waiter's agent takes wakes again, instead of keeping the 10-minute refusal wait", async () => {
    const { coordinator: work } = await startWorker();
    const f = await baseFixture("todo");
    await db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: false } } })
      .where(eq(agents.id, f.agentId));
    // The recovery worker's real pass refuses the wake because the agent takes
    // no wakes and schedules its own ten-minute recheck.
    await db.transaction(tx => notifyCompanyRecovery(tx, f.companyId));
    await expectDeadline(work, 10);
    expect(await stalledWakes(f.companyId, f.waiterId)).toEqual([]);
    // The gate clears through the real agent configuration route (wakes on again).
    const response = await patchAgent(f.companyId, f.userId, f.agentId,
      { runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    await vi.waitFor(async () => expect(await stalledWakes(f.companyId, f.waiterId)).toHaveLength(1), { timeout: 5_000, interval: 100 });
    expect(await stalledWakes(f.companyId, f.waiterId)).toMatchObject([{ agentId: f.agentId }]);
    // One gate-clear wakes once, even if another clearing notification repeats it.
    await db.transaction(tx => notifyAgentStatusDispatch(tx, { companyId: f.companyId, agentId: f.agentId }));
    await heartbeat!.drainActiveRunExecutions();
    await recoveryService(db, { enqueueWakeup: heartbeat!.wakeup }).reconcileActiveRecoveryActions({ companyId: f.companyId });
    expect(await stalledWakes(f.companyId, f.waiterId)).toHaveLength(1);
    expect(errors).toEqual([]);
  }, 60_000);

  it("wakes at once when a held workspace is released, instead of keeping the 60-minute hold recheck", async () => {
    const { coordinator: work } = await startWorker();
    const f = await baseFixture("blocked");
    const workspaceId = randomUUID(), writerRunId = randomUUID(), writerAgentId = randomUUID(), writerIssueId = randomUUID(),
      waiterRunId = randomUUID(), leaseId = randomUUID(), environmentId = randomUUID(), providerLeaseId = `sbx_${workspaceId.slice(0, 8)}`,
      snapshotId = randomUUID(), remoteCwd = `/tmp/remote-${workspaceId.slice(0, 8)}`;
    const startedAt = new Date(Date.now() - 2 * 3_600_000);
    await db.insert(agents).values({ id: writerAgentId, companyId: f.companyId, name: "Writer", status: "idle", adapterType: "process", adapterConfig: { command: "true" } });
    await db.insert(issues).values({ id: writerIssueId, companyId: f.companyId, title: "Writer task", status: "in_progress", assigneeAgentId: writerAgentId });
    const location = { environmentId, leaseId, providerLeaseId, remoteCwd };
    const authority = { schema: "paperclip.remote-workspace.v1" as const, epoch: 4, dirty: true, source: { kind: "empty" as const },
      location, snapshotId, writerRunId };
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId: f.companyId, sourceIssueId: writerIssueId,
      mode: "isolated_workspace", strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox", cwd: remoteCwd,
      metadata: { remoteWorkspace: authority } });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, f.waiterId));
    await db.insert(heartbeatRuns).values({ id: writerRunId, companyId: f.companyId, agentId: writerAgentId, issueId: writerIssueId,
      status: "failed", runtimeMode: "legacy", invocationSource: "assignment", contextSnapshot: { issueId: writerIssueId },
      createdAt: startedAt, startedAt, finishedAt: new Date(startedAt.getTime() + 60_000) });
    await db.insert(heartbeatRuns).values({ id: waiterRunId, companyId: f.companyId, agentId: f.agentId, issueId: f.waiterId,
      status: "failed", runtimeMode: "legacy", invocationSource: "assignment", errorCode: "setup_failed", error: REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE,
      contextSnapshot: { issueId: f.waiterId }, createdAt: new Date(startedAt.getTime() + 120_000), startedAt: new Date(startedAt.getTime() + 120_000),
      finishedAt: new Date(startedAt.getTime() + 180_000) });
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${workspaceId.slice(0, 8)}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId: f.companyId, issueId: writerIssueId, executionWorkspaceId: workspaceId,
      environmentId, heartbeatRunId: writerRunId, status: "released", leasePolicy: "ephemeral", provider: "daytona", providerLeaseId, releasedAt: startedAt });
    // The recovery worker's real pass refuses to wake the waiter while
    // reservation would still refuse the workspace hold, and schedules its own
    // 60-minute recheck.
    await db.transaction(tx => notifyCompanyRecovery(tx, f.companyId));
    await expectDeadline(work, 60);
    expect(await stalledWakes(f.companyId, f.waiterId)).toEqual([]);
    // Release the workspace through the real epoch abandonment write and its
    // existing cleanup notification.
    await db.transaction(async tx => {
      const [workspace] = await tx.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
      const current = readRemoteWorkspaceAuthority(workspace!.metadata)!;
      await abandonUnverifiedRemoteWorkspaceEpoch(tx as never, { companyId: f.companyId, workspaceId, runId: current.writerRunId!,
        epoch: current.epoch, snapshotId: current.snapshotId, location: current.location! });
      await notifyEnvironmentCleanup(tx, { companyId: f.companyId, runId: writerRunId, issueId: writerIssueId });
    });
    await vi.waitFor(async () => expect(await stalledWakes(f.companyId, f.waiterId)).toHaveLength(1), { timeout: 5_000, interval: 100 });
    expect(await stalledWakes(f.companyId, f.waiterId)).toMatchObject([{ agentId: f.agentId }]);
    expect(errors).toEqual([]);
  }, 60_000);

  it("keeps both releases in one transaction without retrying an unrelated refusal or a paused agent", async () => {
    const { coordinator: work } = await startWorker();
    const f = await baseFixture();
    const { companyId, blockerId, actionId } = f;
    const waiters = [{ id: f.waiterId, agentId: f.agentId }];
    for (const name of ["Second", "Unrelated", "Paused"]) {
      const agentId = randomUUID(), id = randomUUID();
      await db.insert(agents).values({ id: agentId, companyId, name, status: "paused", role: "engineer",
        adapterType: "process", adapterConfig: { command: "true" } });
      await db.insert(issues).values({ id, companyId, title: name, status: "blocked", assigneeAgentId: agentId, responsibleUserId: f.userId });
      await db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: id, type: "blocks" });
      waiters.push({ id, agentId });
    }
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    await db.insert(agentWakeupRequests).values(waiters.map(({ id, agentId }) => ({
      companyId, agentId, reason: "agent.not_invokable", source: "automation", status: "skipped",
      payload: { issueId: id }, finishedAt: new Date(),
      idempotencyKey: issueBlockerStalledWakeKey({ waiterIssueId: id, stalledIssueId: blockerId, recoveryActionId: actionId }),
    })));
    await db.transaction(tx => notifyCompanyRecovery(tx, companyId));
    await expectDeadline(work, 10);
    await db.transaction(async tx => {
      for (const { agentId } of [waiters[0]!, waiters[1]!, waiters[3]!]) await notifyAgentRecovery(tx, { companyId, agentId });
      for (const { agentId } of waiters.slice(0, 3)) await tx.update(agents).set({ status: "idle" }).where(eq(agents.id, agentId));
      // Taking unrelated work isn't a gate opening. Keep this refusal's timer.
      const unrelated = waiters[2]!.agentId;
      await createAgentLifecycleEffects().beforeStatusChange(tx as unknown as typeof db, companyId, unrelated, "idle", "running");
      await tx.update(agents).set({ status: "running" }).where(eq(agents.id, unrelated));
    });
    const counts = () => Promise.all(waiters.map(async waiter => (await stalledWakes(companyId, waiter.id)).length));
    await vi.waitFor(async () => expect(await counts()).toEqual([1, 1, 0, 0]), { timeout: 5_000 });
    await heartbeat!.drainActiveRunExecutions();
    await recoveryService(db, { enqueueWakeup: heartbeat!.wakeup }).reconcileActiveRecoveryActions({ companyId });
    expect(await counts()).toEqual([1, 1, 0, 0]);
    expect(errors).toEqual([]);
  }, 60_000);

  it.each(["timed_out", "cancelled"])("keeps the delay after a %s stall turn, even on cleanup and agent recovery", async outcome => {
    const f = await baseFixture();
    const { companyId, agentId, waiterId, blockerId, actionId } = f;
    await db.update(agents).set({ adapterConfig: { command: process.execPath, args: ["-e",
      "require('node:net').createServer().listen(0,'127.0.0.1')"], timeoutSec: outcome === "timed_out" ? 1 : 20, graceSec: 1 } })
      .where(eq(agents.id, agentId));
    heartbeat = heartbeatService(db);
    const initial = await recoveryService(db, { enqueueWakeup: heartbeat.wakeup }).reconcileActiveRecoveryActions({ companyId });
    expect(initial.blockerStallWakes).toBe(1);
    const [first] = await stalledWakes(companyId, waiterId);
    const runId = first!.runId!;
    if (outcome === "cancelled") {
      await vi.waitFor(() => expect(runningProcesses.has(runId)).toBe(true), { timeout: 10_000 });
      const app = express();
      app.use(express.json());
      app.use((req, _res, next) => {
        req.actor = { type: "board", userId: f.userId, companyIds: [companyId], isInstanceAdmin: true, source: "local_implicit" };
        next();
      });
      app.use("/api", agentRoutes(db)); app.use(errorHandler);
      await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
    }
    await heartbeat.drainActiveRunExecutions();
    expect(await stalledWakes(companyId, waiterId)).toMatchObject([{ status: outcome, runId }]);
    await db.update(agents).set({ adapterConfig: { command: "true" } }).where(eq(agents.id, agentId));
    const workspaceId = randomUUID(), environmentId = randomUUID(), leaseId = randomUUID();
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: waiterId,
      mode: "isolated_workspace", strategyType: "git_worktree", name: "Waiter workspace", providerType: "cloud_sandbox" });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, waiterId));
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${leaseId}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId: waiterId, executionWorkspaceId: workspaceId,
      environmentId, heartbeatRunId: runId, status: "active", leasePolicy: "ephemeral", provider: "daytona" });
    // This second task really did miss a start. It proves that the gate was
    // handled, rather than merely checking for silence before the pass ran.
    const witness = randomUUID();
    await db.insert(issues).values({ id: witness, companyId, title: "Missed", status: "blocked", assigneeAgentId: agentId, responsibleUserId: f.userId });
    await db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: witness, type: "blocks" });
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", status: "skipped",
      reason: "agent.not_invokable", payload: { issueId: witness }, finishedAt: new Date(),
      idempotencyKey: issueBlockerStalledWakeKey({ waiterIssueId: witness, stalledIssueId: blockerId, recoveryActionId: actionId }) });
    await startWorker();
    expect(await stalledWakes(companyId, waiterId)).toHaveLength(1);
    await environmentService(db).releaseLease(leaseId);
    await db.transaction(tx => notifyAgentRecovery(tx, { companyId, agentId }));
    await vi.waitFor(async () => expect(await stalledWakes(companyId, witness)).toHaveLength(1), { timeout: 5_000 });
    await recovery!.stop(); await heartbeat.drainActiveRunExecutions();
    const attempts = await db.select({ reason: agentWakeupRequests.reason, status: agentWakeupRequests.status, runId: agentWakeupRequests.runId })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.idempotencyKey, first!.idempotencyKey!)));
    expect(attempts).toEqual([{ reason: "issue_blocker_stalled", status: outcome, runId }]);
    expect(errors).toEqual([]);
  }, 60_000);

  it("does not send lease metadata updates to recovery", async () => {
    const { companyId, waiterId, agentId } = await baseFixture();
    const environmentId = randomUUID(), leaseId = randomUUID(), runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId: waiterId, status: "running", invocationSource: "assignment" });
    await db.insert(environments).values({ id: environmentId, name: `metadata-${leaseId}`, driver: "sandbox" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId: waiterId,
      environmentId, heartbeatRunId: runId, status: "active", leasePolicy: "ephemeral", provider: "daytona" });
    const notified: string[] = [];
    const stop = [DELIVERY_QUEUES.activeRecoveryActions, DELIVERY_QUEUES.queuedRunDispatch].map(queue =>
      subscribeDatabaseWork(db, queue, event => { if (event === "settled") notified.push(queue); }));
    try {
      await environmentService(db).updateLeaseMetadata(leaseId, { remoteCwd: "/workspace" });
      expect(notified).toContain(DELIVERY_QUEUES.queuedRunDispatch);
      expect(notified).not.toContain(DELIVERY_QUEUES.activeRecoveryActions);
    } finally { for (const unsubscribe of stop) unsubscribe(); }
  });

  it("keeps the backoff after a broken manager chain skips a waiter, and wakes it once fixed", async () => {
    const f = await baseFixture("todo");
    const managerId = randomUUID();
    await db.insert(agents).values({ id: managerId, companyId: f.companyId, name: "Manager", status: "terminated", role: "manager",
      adapterType: "process", adapterConfig: { command: "true" } });
    await db.update(agents).set({ reportsTo: managerId }).where(eq(agents.id, f.agentId));
    const pausedAgentId = randomUUID(), pausedWaiterId = randomUUID();
    await db.insert(agents).values({ id: pausedAgentId, companyId: f.companyId, name: "Paused", status: "paused", role: "engineer",
      adapterType: "process", adapterConfig: { command: "true" } });
    await db.insert(issues).values({ id: pausedWaiterId, companyId: f.companyId, title: "Paused waiter", status: "blocked",
      assigneeAgentId: pausedAgentId, responsibleUserId: f.userId });
    await db.insert(issueRelations).values({ companyId: f.companyId, issueId: f.blockerId, relatedIssueId: pausedWaiterId, type: "blocks" });

    heartbeat = heartbeatService(db);
    const recoverySvc = recoveryService(db, { enqueueWakeup: heartbeat.wakeup });
    const skips = () => db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.agentId, f.agentId),
      eq(agentWakeupRequests.reason, "agent.not_invokable"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${f.waiterId}`));

    // The real company recovery sweep reaches the broken manager chain and records one refusal.
    const initial = await recoverySvc.reconcileActiveRecoveryActions({ companyId: f.companyId });
    expect(await skips()).toMatchObject([{ status: "skipped", runId: null,
      payload: { executionWait: { reason: "manager_terminated", status: "idle" } } }]);
    expect(await stalledWakes(f.companyId, f.waiterId)).toEqual([]);
    expect(await stalledWakes(f.companyId, pausedWaiterId)).toEqual([]);

    // Release the gate twice while the manager chain is still broken. Each
    // release keeps the refusal's backoff instead of skipping the waiter again.
    const target = { gate: { agentId: f.agentId }, waiterId: f.waiterId, blockerId: f.blockerId };
    for (const release of [1, 2]) {
      const result = await recoverySvc.reconcileActiveRecoveryActions({ companyId: f.companyId, stallTarget: target });
      expect(await skips(), `release ${release}`).toHaveLength(1);
      expect(result.blockerStallWakeFailures, `release ${release}`).toBe(0);
      expect(result.blockerStallWakes, `release ${release}`).toBe(0);
    }
    expect(initial.blockerStallWakeFailures).toBe(0);
    expect(initial.blockerStallRetryAt).toBeGreaterThan(Date.now() + 8 * 60_000);
    expect(await stalledWakes(f.companyId, f.waiterId)).toEqual([]);

    // Control: a paused agent is never woken, even when its own gate releases.
    const paused = await recoverySvc.reconcileActiveRecoveryActions({ companyId: f.companyId,
      stallTarget: { gate: { agentId: pausedAgentId }, waiterId: pausedWaiterId, blockerId: f.blockerId } });
    expect(paused.blockerStallWakes).toBe(0);
    expect(await stalledWakes(f.companyId, pausedWaiterId)).toEqual([]);

    // Control: fixing the manager chain lets the next release wake the waiter once.
    await db.update(agents).set({ reportsTo: null }).where(eq(agents.id, f.agentId));
    const fixed = await recoverySvc.reconcileActiveRecoveryActions({ companyId: f.companyId, stallTarget: target });
    expect(fixed.blockerStallWakes).toBe(1);
    await vi.waitFor(async () => expect(await stalledWakes(f.companyId, f.waiterId)).toHaveLength(1), { timeout: 5_000, interval: 100 });
    expect(await stalledWakes(f.companyId, f.waiterId)).toMatchObject([{ agentId: f.agentId, reason: "issue_blocker_stalled" }]);
    await recoverySvc.reconcileActiveRecoveryActions({ companyId: f.companyId, stallTarget: target });
    expect(await stalledWakes(f.companyId, f.waiterId)).toHaveLength(1);
    await heartbeat.drainActiveRunExecutions();
    expect(errors).toEqual([]);
  }, 60_000);

  it("attributes a refused stall wake's backoff to the throwing enqueue's own saved receipt", async () => {
    const f = await baseFixture("todo");
    const managerId = randomUUID();
    await db.insert(agents).values({ id: managerId, companyId: f.companyId, name: "Manager", status: "terminated", role: "manager",
      adapterType: "process", adapterConfig: { command: "true" } });
    await db.update(agents).set({ reportsTo: managerId }).where(eq(agents.id, f.agentId));
    heartbeat = heartbeatService(db);
    const key = issueBlockerStalledWakeKey({ waiterIssueId: f.waiterId, stalledIssueId: f.blockerId, recoveryActionId: f.actionId });
    const refusals = () => db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.idempotencyKey, key)))
      .orderBy(asc(agentWakeupRequests.requestedAt), asc(agentWakeupRequests.id));
    const enqueue: BlockerStallWakeup = async (id, wake) => {
      // The sweep's own enqueue is the real broken-manager-chain admission:
      // it saves a skipped refusal, then throws. A concurrent refusal for the
      // same waiter lands before the sweep reads its receipt back.
      const failure = await heartbeat!.wakeup(id, wake).then(() => null, error => error);
      if (!failure) throw new Error("expected the broken manager chain to refuse the stall wake");
      const [throwing] = await refusals();
      expect(throwing).toMatchObject({ status: "skipped", runId: null, reason: "agent.not_invokable" });
      await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId,
        source: "automation", triggerDetail: "system", reason: "agent.not_invokable",
        payload: { issueId: f.waiterId }, status: "skipped", runId: null, idempotencyKey: key,
        requestedAt: new Date(throwing!.requestedAt.getTime() + 5 * 60_000), finishedAt: new Date() });
      throw failure;
    };
    const result = await wakeWaitersOfStalledIssues(db, enqueue, { companyId: f.companyId });
    const rows = await refusals();
    expect(rows).toHaveLength(2);
    const [throwing, newer] = rows;
    expect(newer!.requestedAt.getTime()).toBe(throwing!.requestedAt.getTime() + 5 * 60_000);
    expect(result).toMatchObject({ woken: 0, failed: 0, deferred: 1, alreadyWoken: 0 });
    expect(result.retryAt).toBe(throwing!.requestedAt.getTime() + 10 * 60_000);
  }, 60_000);

  it("does not sweep unrelated waiters when one agent becomes eligible", async () => {
    const { coordinator: work } = await startWorker();
    const { companyId, agentId, waiterId, blockerId, userId } = await baseFixture();
    const other = randomUUID(), unrelated = randomUUID();
    await db.insert(agents).values({ id: other, companyId, name: "Other agent", status: "paused", role: "engineer",
      adapterType: "process", adapterConfig: { command: "true" } });
    await db.insert(issues).values({ id: unrelated, companyId, title: "Other task", status: "blocked", assigneeAgentId: other, responsibleUserId: userId });
    await db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: unrelated, type: "blocks" });
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    await db.transaction(tx => notifyCompanyRecovery(tx, companyId));
    await expectDeadline(work, 10);
    await db.transaction(async tx => {
      await notifyAgentRecovery(tx, { companyId, agentId });
      await tx.update(agents).set({ status: "idle" }).where(eq(agents.companyId, companyId));
    });
    await vi.waitFor(async () => expect(await stalledWakes(companyId, waiterId)).toHaveLength(1), { timeout: 5_000 });
    await recovery!.stop();
    expect(await stalledWakes(companyId, unrelated)).toEqual([]);
    expect(errors).toEqual([]);
  }, 60_000);

  it("reaches a waiting parent after a full page of already delivered stalls", async () => {
    const { coordinator: work } = await startWorker();
    // The existing blocker sorts just before the last child on page two.
    // Its wake can occupy the parent while the child's wake is being sent.
    const ids = Array.from({ length: 27 }, () => randomUUID()).sort();
    const [blockerId] = ids.splice(25, 1);
    const { companyId, agentId, waiterId, userId } = await baseFixture("blocked", blockerId);
    const stalled = ids.map(id => ({ id, actionId: randomUUID() }));
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    await db.insert(issues).values(stalled.map(({ id }) => ({ id, companyId, status: "blocked", parentId: waiterId,
      title: "Stalled child", responsibleUserId: userId })));
    await db.insert(issueRecoveryActions).values(stalled.map(({ id, actionId }) => ({ id: actionId, companyId,
      sourceIssueId: id, kind: "run_recovery", status: "resolved", outcome: "blocked", ownerType: "board",
      cause: "native_session_retry_exhausted", fingerprint: `stall-${id}`, nextAction: "Retry", resolvedAt: new Date() })));
    await db.insert(agentWakeupRequests).values(stalled.slice(0, -1).map(({ id, actionId }) => ({ companyId, agentId,
      reason: "issue_blocker_stalled", status: "completed", source: "automation", payload: { issueId: waiterId },
      idempotencyKey: issueBlockerStalledWakeKey({ waiterIssueId: waiterId, stalledIssueId: id, recoveryActionId: actionId }) })));
    await db.transaction(tx => notifyCompanyRecovery(tx, companyId));
    await expectDeadline(work, 10);
    await db.transaction(async tx => {
      await notifyAgentRecovery(tx, { companyId, agentId });
      await tx.update(agents).set({ status: "idle" }).where(eq(agents.id, agentId));
    });
    const last = stalled.at(-1)!;
    const key = issueBlockerStalledWakeKey({ waiterIssueId: waiterId, stalledIssueId: last.id, recoveryActionId: last.actionId });
    // Promotion changes the receipt's reason to issue_execution_promoted.
    // The key and the receiving run's stall context must survive either path.
    await vi.waitFor(async () => {
      const runs = await db.select({ context: heartbeatRuns.contextSnapshot }).from(agentWakeupRequests)
        .innerJoin(heartbeatRuns, eq(heartbeatRuns.id, agentWakeupRequests.runId))
        .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.idempotencyKey, key),
          eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId)));
      expect(runs).toMatchObject([{ context: { issueId: waiterId,
        blockerStall: { stalledIssueId: last.id, recoveryAction: { id: last.actionId } } } }]);
    }, { timeout: 10_000 });
    expect(errors).toEqual([]);
  }, 60_000);

  it("does not wake a paused waiter when a clearing notification arrives, and keeps its timer", async () => {
    const { coordinator: work } = await startWorker();
    const f = await baseFixture("todo");
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    await db.transaction(tx => notifyCompanyRecovery(tx, f.companyId));
    await expectDeadline(work, 10);
    await db.transaction(tx => notifyAgentStatusDispatch(tx, { companyId: f.companyId, agentId: f.agentId }));
    expect(await stalledWakes(f.companyId, f.waiterId)).toEqual([]);
    const stillClosed = await recoveryService(db, { enqueueWakeup: heartbeat!.wakeup })
      .reconcileActiveRecoveryActions({ companyId: f.companyId });
    expect(stillClosed.blockerStallRetryAt).toBeGreaterThan(Date.now() + 8 * 60_000);
    expect(errors).toEqual([]);
  }, 60_000);

  it("wakes a stalled waiter once when a stop-and-retain receipt frees the workspace's clean ended writer", async () => {
    const { coordinator: work } = await startWorker();
    const f = await baseFixture("blocked");
    const waiter = { agentId: f.agentId, issueId: f.waiterId };
    const held = await holdWorkspaceForEndedWriter(f, waiter, "main");
    await markWaiterSetupRefused(f, waiter);
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, held.leaseId));
    const prepared = await prepareSandboxStopAndRetain(db, lease!);
    expect(prepared).toMatchObject({ status: "pending_cleanup", failureReason: "sandbox_stop_pending" });
    // The recovery worker's real pass still sees the ended writer's hold and
    // schedules its own 60-minute recheck.
    await db.transaction(tx => notifyCompanyRecovery(tx, f.companyId));
    await expectDeadline(work, 60);
    expect(await stalledWakes(f.companyId, f.waiterId)).toEqual([]);
    const releaseHints: string[] = [];
    const stop = subscribeDatabaseWork(db, DELIVERY_QUEUES.activeRecoveryActions, (event, hints) => {
      if (event === "settled" && hints) releaseHints.push(...hints);
    });
    try {
      const settled = await settleStopOnlyCleanup(db, prepared!, {
        attemptId: String(prepared!.metadata!.pendingCleanupAttemptId),
        receipt: { providerLeaseId: held.providerLeaseId, state: "stopped" },
      });
      expect(settled).toMatchObject({ status: "released", cleanupStatus: "success" });
      await vi.waitFor(async () => expect(await stalledWakes(f.companyId, f.waiterId)).toHaveLength(1),
        { timeout: 5_000, interval: 100 });
      expect(await stalledWakes(f.companyId, f.waiterId)).toMatchObject([{ agentId: f.agentId }]);
      expect(releaseHints.map(hint => JSON.parse(hint) as { companyId?: string; stallGate?: { workspaceId?: string } }))
        .toContainEqual({ companyId: f.companyId, stallGate: { workspaceId: held.workspaceId } });
      await heartbeat!.drainActiveRunExecutions();
      await recoveryService(db, { enqueueWakeup: heartbeat!.wakeup }).reconcileActiveRecoveryActions({ companyId: f.companyId });
      expect(await stalledWakes(f.companyId, f.waiterId)).toHaveLength(1);
      expect(errors).toEqual([]);
    } finally { stop(); }
  }, 60_000);

  it("keeps a broken-manager waiter without a new refusal on the real stop release and wakes it once on the real chain repair", async () => {
    const { coordinator: work } = await startWorker();
    const f = await baseFixture("blocked");
    const waiter = { agentId: f.agentId, issueId: f.waiterId };
    const managerId = randomUUID();
    await db.insert(agents).values({ id: managerId, companyId: f.companyId, name: "Terminated manager", status: "terminated", role: "manager",
      adapterType: "process", adapterConfig: { command: "true" } });
    await db.update(agents).set({ reportsTo: managerId }).where(eq(agents.id, f.agentId));
    const held = await holdWorkspaceForEndedWriter(f, waiter, "main");
    await markWaiterSetupRefused(f, waiter);
    // A runnable waiter on the same held workspace makes the release pass's
    // completion observable before we assert the broken waiter has no refusal.
    const witness = { agentId: randomUUID(), issueId: "ffffffff-ffff-4fff-8fff-ffffffffffff" };
    await db.insert(agents).values({ id: witness.agentId, companyId: f.companyId, name: "Witness waiter", status: "idle", role: "engineer",
      adapterType: "process", adapterConfig: { command: "true" } });
    await db.insert(issues).values({ id: witness.issueId, companyId: f.companyId, title: "Waiting task witness", status: "blocked",
      assigneeAgentId: witness.agentId, responsibleUserId: f.userId });
    await db.insert(issueRelations).values({ companyId: f.companyId, issueId: f.blockerId, relatedIssueId: witness.issueId, type: "blocks" });
    await db.update(issues).set({ executionWorkspaceId: held.workspaceId }).where(eq(issues.id, witness.issueId));
    await markWaiterSetupRefused(f, witness);
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, held.leaseId));
    const prepared = await prepareSandboxStopAndRetain(db, lease!);
    expect(prepared).toMatchObject({ status: "pending_cleanup", failureReason: "sandbox_stop_pending" });
    await db.transaction(tx => notifyCompanyRecovery(tx, f.companyId));
    await expectDeadline(work, 60);
    expect(await stalledWakes(f.companyId, f.waiterId)).toEqual([]);
    const skipped = () => db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.agentId),
      eq(agentWakeupRequests.status, "skipped"), sql`${agentWakeupRequests.payload}->>'issueId' = ${f.waiterId}`));
    expect(await skipped()).toEqual([]);
    const settled = await settleStopOnlyCleanup(db, prepared!, {
      attemptId: String(prepared!.metadata!.pendingCleanupAttemptId),
      receipt: { providerLeaseId: held.providerLeaseId, state: "stopped" },
    });
    expect(settled).toMatchObject({ status: "released", cleanupStatus: "success" });
    // The release pass finishes both waiters: the witness wakes, and the broken
    // manager chain saves no refusal for the other waiter.
    await vi.waitFor(async () => expect(await stalledWakes(f.companyId, witness.issueId)).toHaveLength(1),
      { timeout: 5_000, interval: 100 });
    expect(await skipped()).toEqual([]);
    expect(await stalledWakes(f.companyId, f.waiterId)).toEqual([]);
    // The real agent configuration route repairs reportsTo within the refusal wait.
    const repaired = await patchAgent(f.companyId, f.userId, f.agentId, { reportsTo: null });
    expect(repaired.status, JSON.stringify(repaired.body)).toBe(200);
    await vi.waitFor(async () => expect(await stalledWakes(f.companyId, f.waiterId)).toHaveLength(1),
      { timeout: 5_000, interval: 100 });
    expect(await stalledWakes(f.companyId, f.waiterId)).toMatchObject([{ agentId: f.agentId, reason: "issue_blocker_stalled" }]);
    expect(await skipped()).toEqual([]);
    await heartbeat!.drainActiveRunExecutions();
    await recoveryService(db, { enqueueWakeup: heartbeat!.wakeup }).reconcileActiveRecoveryActions({ companyId: f.companyId });
    expect(await stalledWakes(f.companyId, f.waiterId)).toHaveLength(1);
    expect(errors).toEqual([]);
  }, 60_000);

  it("does not signal on a failed or partial stop receipt, another workspace, or a paused waiter", async () => {
    const { coordinator: work } = await startWorker();
    const f = await baseFixture("blocked");
    const waiter = { agentId: f.agentId, issueId: f.waiterId };
    const held = await holdWorkspaceForEndedWriter(f, waiter, "main");
    await markWaiterSetupRefused(f, waiter);
    const paused = await addWaiter(f, "paused", "paused");
    await db.update(issues).set({ executionWorkspaceId: held.workspaceId }).where(eq(issues.id, paused.issueId));
    await markWaiterSetupRefused(f, paused);
    const other = await addWaiter(f, "other");
    const otherHeld = await holdWorkspaceForEndedWriter(f, other, "other");
    await markWaiterSetupRefused(f, other);
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, held.leaseId));
    const prepared = await prepareSandboxStopAndRetain(db, lease!);
    expect(prepared).not.toBeNull();
    const attemptId = String(prepared!.metadata!.pendingCleanupAttemptId);
    await db.transaction(tx => notifyCompanyRecovery(tx, f.companyId));
    await expectDeadline(work, 60);
    expect(await stalledWakes(f.companyId, f.waiterId)).toEqual([]);
    expect(await stalledWakes(f.companyId, paused.issueId)).toEqual([]);
    expect(await stalledWakes(f.companyId, other.issueId)).toEqual([]);
    const releaseHints: string[] = [];
    const stop = subscribeDatabaseWork(db, DELIVERY_QUEUES.activeRecoveryActions, (event, hints) => {
      if (event === "settled" && hints) releaseHints.push(...hints);
    });
    try {
      // A stale attempt cannot settle the lease or signal its workspace.
      expect(await settleStopOnlyCleanup(db, prepared!, { attemptId: randomUUID(),
        receipt: { providerLeaseId: held.providerLeaseId, state: "stopped" } })).toBeNull();
      expect(releaseHints).toEqual([]);
      // A receipt for another sandbox is partial: the stop stays pending and unsignalled.
      const wrongProvider = await settleStopOnlyCleanup(db, prepared!, { attemptId,
        receipt: { providerLeaseId: "other-provider-lease", state: "stopped" } });
      expect(wrongProvider).toMatchObject({ status: "pending_cleanup", cleanupStatus: "failed" });
      expect(wrongProvider?.metadata?.sandboxStopAndRetainReceipt).toBeUndefined();
      expect(releaseHints).toEqual([]);
      // A failed provider result also leaves the workspace held and unsignalled.
      const failed = await settleStopOnlyCleanup(db, wrongProvider!, { attemptId,
        receipt: { providerLeaseId: held.providerLeaseId, state: "failed" } });
      expect(failed).toMatchObject({ status: "pending_cleanup", cleanupStatus: "failed" });
      expect(failed?.metadata?.sandboxStopAndRetainReceipt).toBeUndefined();
      expect(releaseHints).toEqual([]);
      // Only the successful stopped receipt signals this workspace, waking its
      // active waiter and neither the paused waiter nor the waiter on another workspace.
      const settled = await settleStopOnlyCleanup(db, failed!, { attemptId,
        receipt: { providerLeaseId: held.providerLeaseId, state: "stopped" } });
      expect(settled).toMatchObject({ status: "released", cleanupStatus: "success" });
      await vi.waitFor(async () => expect(await stalledWakes(f.companyId, f.waiterId)).toHaveLength(1),
        { timeout: 5_000, interval: 100 });
      const stallGates = releaseHints.map(hint => JSON.parse(hint) as { companyId?: string; stallGate?: { workspaceId?: string } })
        .filter(hint => hint.stallGate !== undefined);
      expect(stallGates).toEqual([{ companyId: f.companyId, stallGate: { workspaceId: held.workspaceId } }]);
      expect(await stalledWakes(f.companyId, paused.issueId)).toEqual([]);
      expect(await stalledWakes(f.companyId, other.issueId)).toEqual([]);
      await heartbeat!.drainActiveRunExecutions();
      await recoveryService(db, { enqueueWakeup: heartbeat!.wakeup }).reconcileActiveRecoveryActions({ companyId: f.companyId });
      expect(await stalledWakes(f.companyId, f.waiterId)).toHaveLength(1);
      expect(await stalledWakes(f.companyId, paused.issueId)).toEqual([]);
      expect(await stalledWakes(f.companyId, other.issueId)).toEqual([]);
      expect(otherHeld.workspaceId).not.toBe(held.workspaceId);
      expect(errors).toEqual([]);
    } finally { stop(); }
  }, 60_000);
});
