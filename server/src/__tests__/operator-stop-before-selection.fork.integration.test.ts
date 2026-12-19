import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, heartbeatRuns, issueRecoveryActions, issues } from "@paperclipai/db";
import { runningProcesses } from "../adapters/index.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { heartbeatService } from "../services/heartbeat.js";
import { LEGACY_RECOVERY_CAUSE } from "../services/legacy-execution-recovery.js";
import { type BlockerStallWakeup, wakeWaitersOfStalledIssues } from "../services/recovery/blocker-stall-wakeups.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a board Stop while a parent waits for its child", () => {
  const h = createAttentionServiceHarness();

  async function child(dispatched: boolean) {
    const { db } = h;
    const { companyId, workerId, reviewerId } = await h.seedCompany();
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: "true" } }).where(eq(agents.id, reviewerId));
    await db.update(agents).set(dispatched
      ? { adapterType: "process", adapterConfig: { command: process.execPath, args: ["-e", "require('node:net').createServer().listen(0,'127.0.0.1')"], graceSec: 1 } }
      : { adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" } }
    ).where(eq(agents.id, workerId));
    const [parent] = await db.insert(issues).values({ companyId, title: "Wait for the report", status: "blocked",
      createdByUserId: userId, responsibleUserId: userId, assigneeAgentId: reviewerId }).returning();
    const [task] = await db.insert(issues).values({ companyId, title: "Write the report", status: "in_progress",
      createdByUserId: userId, responsibleUserId: userId, parentId: parent!.id, assigneeAgentId: workerId }).returning();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: true };
      next();
    });
    app.use("/api", agentRoutes(db, {}));
    app.use(errorHandler);
    const issueId = task!.id;
    const holds = () => db.select({ cause: issueRecoveryActions.cause, status: issueRecoveryActions.status, owner: issueRecoveryActions.ownerType,
      outcome: issueRecoveryActions.outcome }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    const wakes = () => db.select({ agent: agentWakeupRequests.agentId, reason: agentWakeupRequests.reason }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.reason, "issue_blocker_stalled")));
    return { companyId, workerId, reviewerId, issueId, holds, wakes, app };
  }

  it.each([false, true])("asks the parent to intervene only after dispatch (dispatched: %s)", async dispatched => {
    const { companyId, workerId, reviewerId, issueId, holds, wakes, app } = await child(dispatched);
    const ready = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const heartbeat = heartbeatService(h.db, { beforeNativeRuntimeSelection: async () => {
      ready.resolve();
      await release.promise;
    } });
    const run = await heartbeat.wakeup(workerId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
    expect(run).toBeTruthy();
    const runId = run!.id;
    const read = () => h.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0]!);
    try {
      if (dispatched) {
        await vi.waitFor(() => expect(runningProcesses.has(runId)).toBe(true), { timeout: 10_000 });
        expect((await read()).usageJson?.budgetDispatch).toMatchObject({ handedOffAt: expect.any(String) });
      } else {
        await Promise.race([ready.promise, heartbeat.drainActiveRunExecutions()]);
        expect(await read()).toMatchObject({ status: "running", executionStage: "preparing", runtimeModeResolvedAt: null });
      }
      await request(app).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).expect(200);
      const stopped = await read();
      expect(stopped).toMatchObject({ status: "cancelled", resultJson: { cancellation: { source: "operator", expected: true } } });
      if (!dispatched) {
        expect(stopped.resultJson?.startupCancellation).toMatchObject({ beforeNativeSelection: true });
        expect(stopped.resultJson?.executionRecovery).toBeUndefined();
        expect(stopped.resultJson?.executionCancellation).toMatchObject({ state: "requested" });
        expect(stopped.usageJson?.budgetDispatch ?? {}).not.toHaveProperty("handedOffAt");
      }
      // The recovery worker can see the commit before the preparer has unwound.
      const sweep = await wakeWaitersOfStalledIssues(h.db, heartbeat.wakeup as unknown as BlockerStallWakeup, { companyId });
      expect.soft(await holds()).toEqual(dispatched ? [{ cause: LEGACY_RECOVERY_CAUSE, status: "active", owner: "board", outcome: null }] : []);
      expect.soft(sweep).toMatchObject({ woken: Number(dispatched), failed: 0, deferred: 0 });
      expect.soft(await wakes()).toEqual(dispatched ? [{ agent: reviewerId, reason: "issue_blocker_stalled" }] : []);
    } finally {
      try {
        if ((await read()).status === "running") await heartbeat.cancelRun(runId);
      } finally {
        release.resolve();
        await heartbeat.drainActiveRunExecutions();
      }
    }
    if (!dispatched) {
      expect((await read()).resultJson).toMatchObject({ startupPreparationSettledAt: expect.any(String),
        executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
        executionCancellation: { state: "acknowledged", proof: "preparation_settled" } });
      expect(await holds()).toEqual([]);
    }
  }, 60_000);
});
