import { randomUUID } from "node:crypto";
import { and, eq, ne } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns,
  executionWorkspaces, issueComments, issueRecoveryActions, issueRelations, issues, workspaceOperations,
} from "@paperclipai/db";
import { deliverReconciledExecutions, markExecutionReconciliation } from "../services/execution-recovery-resolution.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

describe("delivery of a restored hold with unfinished dependencies", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), userId = randomUUID();

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("restored-hold-");
    db = createDb(database.connectionString);
    await db.insert(authUsers).values({ id: userId, name: "Author", email: "author@example.test",
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Reports", issuePrefix: "REP", defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
      status: "active", membershipRole: "member" });
    // Exercise admission up to the durable queue, not provider execution.
    closeProcessRunAdmission();
  });

  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    await db?.$client.end();
    await database?.cleanup();
  });

  async function restore(count = 1) {
    const agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", adapterType: "process",
      adapterConfig: { command: "/usr/bin/true" }, status: "idle" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the report", status: "todo", assigneeAgentId: agentId });
    const blockers = await db.insert(issues).values(Array.from({ length: count }, () => ({
      companyId, title: "Collect figures", status: "in_progress",
    }))).returning();
    await db.insert(issueRelations).values(blockers.map(b => ({ companyId, issueId: b.id, relatedIssueId: issueId, type: "blocks" as const })));
    // A saved comment must retain its own wake key, unlike a coalescible timer.
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
      authorUserId: userId, body: "Include the totals." }).returning();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, issueId, agentId, runtimeMode: "legacy",
      status: "failed", errorCode: "process_lost", finishedAt: new Date(), responsibleUserId: userId,
      contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentId: comment!.id } });
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", status: "resolved", outcome: "restored", resolvedAt: new Date(),
      ownerType: "board", returnOwnerAgentId: agentId, cause: "legacy_execution_requires_reconciliation",
      fingerprint: `legacy-execution:${runId}`, nextAction: "Continue", evidence: { runId } }).returning();
    await markExecutionReconciliation(db, hold!, { runId, providerStopped: true, actionOutcome: "not_performed",
      outcomeEvidence: "The process stopped before it could write the report." }, userId);

    const pass = () => deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    const wakes = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `execution-reconciliation:${hold!.id}`)));
    const runs = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.issueId, issueId), ne(heartbeatRuns.id, runId)));
    const evidence = async () => (await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.id, hold!.id))))[0]!.evidence;
    const finish = (index: number, status = "done") => db.update(issues).set({ status }).where(and(
      eq(issues.companyId, companyId), eq(issues.id, blockers[index]!.id)));
    async function waiting() {
      expect(await runs()).toHaveLength(0);
      expect((await evidence()).continuationDelivery).toBe("pending");
      const receipts = await wakes();
      expect(receipts).toHaveLength(1);
      expect(receipts[0]).toMatchObject({ status: "skipped", reason: "issue_dependencies_blocked", runId: null });
    }
    async function deliveredOnce() {
      await pass();
      const delivered = await evidence();
      expect(delivered.continuationDelivery).toBe("delivered");
      await pass();
      expect(await runs()).toMatchObject([{ id: delivered.continuationRunId, retryOfRunId: runId,
        contextSnapshot: { wakeCommentId: comment!.id, recoveryActionId: hold!.id } }]);
      expect((await wakes()).filter(w => w.runId)).toMatchObject([{ runId: delivered.continuationRunId }]);
    }
    return { agentId, issueId, blockerId: blockers[0]!.id, pass, finish, waiting, deliveredOnce, evidence, wakes };
  }

  it.each([2, 10])("keeps just the first refusal over %i passes and then delivers once", async passes => {
    const f = await restore();
    for (let i = 0; i < passes; i++) await f.pass();
    await f.waiting();
    await f.finish(0);
    await f.deliveredOnce();
  });

  it.each(["before", "after"])("backs off when paused %s the first refusal and records it only once", async order => {
    const f = await restore();
    const lifecycle = createAgentLifecycle(db);
    const plugins = createPluginWorkerManager();
    const worker = configureAgentLifecycle(db, createLifecycleDriver(db, plugins));
    try {
      if (order === "after") {
        await f.pass();
        await f.waiting();
      }
      await lifecycle.pauseAgent(f.agentId);
      await worker.process(f.agentId);
      await f.pass();
      const paused = await f.evidence();
      expect(paused).toMatchObject({ continuationDelivery: "pending", continuationDeliveryAgentWaits: 1,
        continuationDeliveryRetryAt: expect.any(String) });
      await f.pass();
      expect(await f.evidence()).toEqual(paused);
      expect(await f.wakes()).toHaveLength(order === "after" ? 1 : 0);
      await lifecycle.resumeAgent(f.agentId);
      await worker.process(f.agentId);
      expect((await f.evidence()).continuationDeliveryRetryAt).toBeUndefined();
      await f.pass();
      await f.waiting();
      await f.pass();
      await f.waiting();
      await f.finish(0);
      await f.deliveredOnce();
    } finally {
      await worker.stop();
      await plugins.stopAll();
    }
  });

  it("delivers on the very next pass if the blocker finishes between passes", async () => {
    const f = await restore();
    await f.pass();
    await f.waiting();
    await f.finish(0);
    await f.deliveredOnce();
  });

  it("waits for the last blocker, including across a new connection and heartbeat service", async () => {
    const f = await restore(2);
    await f.pass();
    await db.$client.end();
    db = createDb(database.connectionString);
    await f.finish(0);
    await f.pass();
    await f.waiting();
    await f.finish(1);
    await f.deliveredOnce();
  });

  it("waits for a done blocker's workspace to finish saving", async () => {
    const f = await restore();
    await f.pass();
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId, name: "Figures",
      mode: "isolated_workspace", strategyType: "git_worktree", providerType: "git_worktree" }).returning();
    const [save] = await db.insert(workspaceOperations).values({ companyId, issueId: f.blockerId,
      executionWorkspaceId: workspace!.id, phase: "workspace_finalize", status: "running" }).returning();
    await db.update(issues).set({ status: "done", executionWorkspaceId: workspace!.id }).where(and(
      eq(issues.companyId, companyId), eq(issues.id, f.blockerId)));
    await f.pass();
    await f.waiting();
    await db.update(workspaceOperations).set({ status: "succeeded", finishedAt: new Date() }).where(and(
      eq(workspaceOperations.companyId, companyId), eq(workspaceOperations.id, save!.id)));
    await f.deliveredOnce();
  });

  it("a cancelled dependency still blocks until its link is removed", async () => {
    const f = await restore();
    await f.pass();
    await f.finish(0, "cancelled");
    await f.pass();
    await f.waiting();
    await db.delete(issueRelations).where(and(eq(issueRelations.companyId, companyId), eq(issueRelations.relatedIssueId, f.issueId)));
    await f.deliveredOnce();
  });
});
