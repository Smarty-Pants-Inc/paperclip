// test-budget:allow-standalone-db: the real run queue, sweep and attention routes share one database; the attention suites are upstream files
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueRecoveryActions,
  issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { invalidateAttentionSummaryCache } from "../services/attention.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import { recoveryService } from "../services/recovery/service.js";
import { buildNoRunningExecutionNoticeSeed } from "../services/recovery/stranded-notice.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person creates a task, and its start fails. The number at that person's Inbox rises by one once nobody tries the task again.
describe("a failed start at the Inbox of the person who created the task", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const creator = "task-creator", responsible = "task-responsible", service = "service-account";
  let companyCount = 0;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("failed-start-creator-");
    db = createDb(temporary.connectionString, { maxConnections: 6 });
    await db.insert(authUsers).values([creator, responsible, service].map(id => ({ id, name: id, email: `${id}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() })));
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  async function failedStart(options: { failure: "exit" | "no_machine" | "lost_process"; createdBy?: Partial<typeof issues.$inferInsert> }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const prefix = `FS${String.fromCharCode(65 + companyCount++)}`;
    await db.insert(companies).values({ id: companyId, name: "Failed start", issuePrefix: prefix, defaultResponsibleUserId: responsible,
      defaultDecisionOwnerUserId: responsible, serviceAccountUserIds: [service] });
    await db.insert(companyMemberships).values([creator, responsible, service].map(principalId => ({ companyId, principalId,
      principalType: "user" as const, status: "active" as const, membershipRole: "owner" })));
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "process.exit(1)"], cwd: process.cwd() },
      runtimeConfig: { heartbeat: { wakeOnDemand: true, intervalSec: 0, maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, identifier: `${prefix}-1`, issueNumber: 1, title: "Check the draft",
      status: "in_progress", assigneeAgentId: agentId, responsibleUserId: responsible,
      ...(options.createdBy?.createdByAgentId === "agent" ? { createdByAgentId: agentId } : options.createdBy ?? { createdByUserId: creator }) });
    const local = environmentRuntimeService(db).getDriver("local")!;
    const heartbeat = heartbeatService(db, { environmentRuntime: environmentRuntimeService(db, { drivers: [{ ...local,
      async acquireRunLease(input) {
        if (options.failure === "no_machine") throw new Error("No machine of the requested size is available");
        return local.acquireRunLease(input);
      } }] }) });
    if (options.failure === "lost_process") {
      const [lost] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "failed", errorCode: "process_lost",
        error: "The agent's process ended", startedAt: new Date(), finishedAt: new Date(), contextSnapshot: { issueId, taskId: issueId },
        resultJson: { executionRecovery: { kind: "provider_turn", providerWorkStarted: true } } }).returning();
      const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
      await recoveryService(db, { enqueueWakeup: heartbeat.wakeup }).escalateStrandedAssignedIssue({ issue: issue!,
        previousStatus: "in_progress", latestRun: lost!, notice: buildNoRunningExecutionNoticeSeed({ status: "in_progress" }) });
    } else {
      await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
        contextSnapshot: { issueId, taskId: issueId } });
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    }
    expect(await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.status, "active")))).toMatchObject([{ kind: "stranded_assigned_issue", ownerType: "board" }]);

    const inbox = async (userId: string) => {
      const app = express();
      app.use((req, _res, next) => {
        req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
          memberships: [{ companyId, membershipRole: "owner", status: "active" }] };
        next();
      });
      app.use("/api", attentionRoutes(db));
      app.use(errorHandler);
      const { body: list } = await request(app).get(`/api/companies/${companyId}/attention?view=mine`).expect(200);
      // The number at the Inbox comes from a second, shorter read.
      invalidateAttentionSummaryCache(db, companyId);
      const { body: summary } = await request(app).get(`/api/companies/${companyId}/attention/summary`).expect(200);
      expect(summary.deskBadgeCount, "the number and the list agree").toBe(list.viewCounts.mine);
      if (summary.deskBadgeCount) {
        const { body: company } = await request(app).get(`/api/companies/${companyId}/attention?view=company`).expect(200);
        expect(company.items.some((item: { sourceKind: string }) => item.sourceKind === "recovery_action"), "the Company list has it, too").toBe(true);
      }
      return summary.deskBadgeCount as number;
    };
    const numbers = async () => ({ creator: await inbox(creator), responsible: await inbox(responsible), service: await inbox(service) });
    return { companyId, agentId, issueId, numbers };
  }

  it("counts once for the creator when nobody tries again, until work goes on", async () => {
    const f = await failedStart({ failure: "exit" });
    expect(await f.numbers()).toEqual({ creator: 1, responsible: 0, service: 0 });
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, status: "running",
      startedAt: new Date(), contextSnapshot: { issueId: f.issueId, taskId: f.issueId } });
    expect(await f.numbers()).toEqual({ creator: 0, responsible: 0, service: 0 });
  }, 120_000);

  it.each(["no_machine", "lost_process"] as const)("does not count while the task is tried again by itself, and counts once that ends (%s)", async (failure) => {
    const f = await failedStart({ failure });
    expect(await f.numbers()).toEqual({ creator: 0, responsible: 0, service: 0 });
    // The sweep leaves the task of a paused agent alone, so it is the creator's move.
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.agentId));
    expect(await f.numbers()).toEqual({ creator: 1, responsible: 0, service: 0 });
  }, 120_000);

  it.each([
    { who: "an agent", createdBy: { createdByAgentId: "agent" } },
    { who: "a service account", createdBy: { createdByUserId: service } },
  ])("counts for nobody when $who created the task", async ({ createdBy }) => {
    const f = await failedStart({ failure: "exit", createdBy });
    expect(await f.numbers()).toEqual({ creator: 0, responsible: 0, service: 0 });
  }, 120_000);
});
