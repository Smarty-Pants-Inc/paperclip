import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import express, { type Request } from "express";
import request from "supertest";
import { and, desc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  budgetIncidents,
  companies,
  companyMemberships,
  costEvents,
  createDb,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { costRoutes } from "../routes/costs.js";
import { issueRoutes } from "../routes/issues.js";
import { budgetService, flushBudgetEvaluationWork } from "../services/budgets.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "./helpers/issue-prefix.js";

const support = await getEmbeddedPostgresTestSupport();

async function waitFor(label: string, check: () => Promise<boolean>, timeoutMs = 25_000) {
  const deadline = Date.now() + timeoutMs;
  let last: unknown;
  while (Date.now() < deadline) {
    try {
      if (await check()) return;
    } catch (error) {
      last = error;
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error(`Timed out waiting for ${label}${last ? `: ${String(last)}` : ""}`);
}

describe.skipIf(!support.supported)("a review woken while the reviewer is under a limit", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let coordinator: ReturnType<typeof createDeliveryWorkCoordinator> | undefined;
  let reviewCommentServer: ReturnType<typeof createServer> | undefined;
  let reviewCommentUrl = "";
  const workerErrors: unknown[] = [];

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("review-wake-under-limits-");
    db = createDb(temporary.connectionString);
    reviewCommentServer = createServer(async (req, res) => {
      try {
        let body = "";
        for await (const chunk of req) body += chunk;
        const { runId } = JSON.parse(body) as { runId?: string };
        const [run] = runId ? await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)) : [];
        if (!run?.issueId) throw new Error("Unknown reviewer run");
        const reviewerApp = request(appFor({
          type: "agent", source: "agent_jwt", agentId: run.agentId, companyId: run.companyId, runId: run.id,
        }));
        const decided = await reviewerApp.patch(`/api/issues/${run.issueId}`).send({ status: "done", comment: "Review complete." });
        if (decided.status !== 200) throw new Error(JSON.stringify(decided.body));
        res.statusCode = 200;
        res.end("ok");
      } catch (error) {
        res.statusCode = 500;
        res.end(error instanceof Error ? error.message : String(error));
      }
    });
    await new Promise<void>((resolve) => reviewCommentServer!.listen(0, "127.0.0.1", resolve));
    const address = reviewCommentServer.address();
    if (!address || typeof address === "string") throw new Error("Review comment server has no port");
    reviewCommentUrl = `http://127.0.0.1:${address.port}/review-comment`;
  }, 90_000);

  afterEach(async () => {
    await coordinator?.stop();
    coordinator = undefined;
    await heartbeat?.drainActiveRunExecutions();
    workerErrors.length = 0;
    await db.execute(sql`TRUNCATE TABLE companies CASCADE`);
  });

  afterAll(async () => {
    if (reviewCommentServer) {
      reviewCommentServer.closeAllConnections();
      await new Promise<void>((resolve) => reviewCommentServer!.close(() => resolve()));
    }
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  function appFor(actor: Record<string, unknown>) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as Request & { actor: unknown }).actor = actor;
      next();
    });
    app.use("/api", issueRoutes(db, {} as never, {}));
    app.use("/api", costRoutes(db));
    app.use(errorHandler);
    return app;
  }

  function boardActor(companyId: string) {
    return {
      type: "board",
      userId: "local-board",
      companyIds: [companyId],
      isInstanceAdmin: false,
      source: "session",
      memberships: [{ companyId, membershipRole: "owner", status: "active" }],
    };
  }

  async function startProductWorkers() {
    coordinator = createDeliveryWorkCoordinator({
      owner: db,
      canRun: () => true,
      canReconcile: () => true,
      onError: (error) => { workerErrors.push(error); },
    });
    await Promise.all([
      heartbeat.registerDeferredReceiptWork(coordinator, () => true).ready,
      heartbeat.registerRunDispatchWork(coordinator, () => true).ready,
    ]);
  }

  async function seed() {
    const companyId = randomUUID();
    const workerId = randomUUID();
    const reviewerId = randomUUID();
    const workerRunId = randomUUID();
    const stageId = randomUUID();
    const issueId = randomUUID();
    await db.insert(authUsers).values({
      id: "local-board", name: "Board", email: "board@example.test", createdAt: new Date(), updatedAt: new Date(),
    }).onConflictDoNothing();
    await db.insert(companies).values({
      id: companyId, name: "Review wake limits", issuePrefix: uniqueIssuePrefix("R"), requireBoardApprovalForNewAgents: false,
    });
    await db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: "local-board", status: "active", membershipRole: "owner",
    });
    await db.insert(agents).values([
      {
        id: workerId, companyId, name: "Worker", role: "engineer", status: "idle", lifecycleState: "ready", adapterType: "process",
        adapterConfig: { command: process.execPath, args: ["-e", "console.log('worker-proof')"], cwd: process.cwd() },
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } },
      },
      {
        id: reviewerId, companyId, name: "Reviewer", role: "engineer", status: "idle", lifecycleState: "ready", adapterType: "process",
        adapterConfig: {
          command: process.execPath,
          args: ["-e", `fetch(${JSON.stringify(reviewCommentUrl)}, { method: "POST", body: JSON.stringify({ runId: process.env.PAPERCLIP_RUN_ID }) }).then(async (response) => { if (!response.ok) throw new Error(await response.text()); console.log("review-proof"); }).catch((error) => { console.error(error); process.exitCode = 1; })`],
          cwd: process.cwd(),
        },
        runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } },
      },
    ]);
    await db.insert(issues).values({
      id: issueId, companyId, title: "Build the site", status: "in_progress", assigneeAgentId: workerId,
      executionPolicy: {
        mode: "normal", commentRequired: true,
        stages: [{ id: stageId, type: "review", approvalsNeeded: 1, participants: [{ type: "agent", agentId: reviewerId }] }],
      },
    });
    await db.insert(heartbeatRuns).values({
      id: workerRunId, companyId, agentId: workerId, scopeKind: "issue", issueId, status: "running", runtimeMode: "legacy",
      contextSnapshot: { issueId }, startedAt: new Date(),
    });
    await db.update(issues).set({ checkoutRunId: workerRunId, executionRunId: workerRunId }).where(eq(issues.id, issueId));
    heartbeat = heartbeatService(db);
    return { companyId, workerId, reviewerId, workerRunId, stageId, issueId };
  }

  async function reviewerRunsOnIssue(reviewerId: string, issueId: string) {
    return db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.agentId, reviewerId),
      eq(heartbeatRuns.issueId, issueId),
    )).orderBy(desc(heartbeatRuns.createdAt));
  }

  function executedReviewRuns(runs: Array<typeof heartbeatRuns.$inferSelect>) {
    return runs.filter((run) =>
      run.status === "succeeded" ||
      run.status === "running" ||
      run.stdoutExcerpt?.includes("review-proof"),
    );
  }

  async function workerFinishes(ids: { companyId: string; workerId: string; workerRunId: string; issueId: string }) {
    const workerApp = request(appFor({
      type: "agent", source: "agent_jwt", agentId: ids.workerId, companyId: ids.companyId, runId: ids.workerRunId,
    }));
    const res = await workerApp.patch(`/api/issues/${ids.issueId}`).send({ status: "done" });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    expect(res.body.status).toBe("in_review");
    expect(res.body.executionState?.currentParticipant).toMatchObject({ type: "agent", agentId: expect.any(String) });
    return res;
  }

  async function reviewerWakes(reviewerId: string, issueId: string) {
    const rows = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, reviewerId))
      .orderBy(desc(agentWakeupRequests.createdAt));
    return rows.filter((row) => row.payload?.issueId === issueId);
  }

  it("control: a reviewer with no limit starts the review at once", async () => {
    const f = await seed();
    await startProductWorkers();
    await workerFinishes(f);
    await waitFor("the unrestricted reviewer to run the review", async () =>
      executedReviewRuns(await reviewerRunsOnIssue(f.reviewerId, f.issueId)).length > 0, 15_000);
    await heartbeat.drainActiveRunExecutions();
    const executed = executedReviewRuns(await reviewerRunsOnIssue(f.reviewerId, f.issueId));
    expect(executed.filter((run) => run.status === "succeeded")).toHaveLength(1);
    expect(workerErrors).toEqual([]);
  }, 60_000);

  it("control: a provider limit that never lifts keeps the review waiting, neither lost nor started", async () => {
    const f = await seed();
    const resetAt = new Date(Date.now() + 120_000);
    await db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.reviewerId, issueId: f.issueId,
      status: "failed", errorCode: "native_provider_usage_limit", finishedAt: new Date(), startedAt: new Date(),
      contextSnapshot: { issueId: f.issueId },
      resultJson: {
        providerFailure: {
          schema: "paperclip.provider-failure.v1", provider: "openai", phase: "turn",
          category: "quota_exhausted", message: "usage limit", retryAt: resetAt.toISOString(), retryability: "terminal",
        },
        retryNotBefore: resetAt.toISOString(),
      },
    });
    await startProductWorkers();
    await workerFinishes(f);
    await waitFor("the provider-limit wait to be scheduled", async () =>
      (await reviewerRunsOnIssue(f.reviewerId, f.issueId)).some((run) =>
        run.status === "scheduled_retry" && run.scheduledRetryReason === "provider_limit_wait"));
    await new Promise((resolve) => setTimeout(resolve, 1200));

    const runs = await reviewerRunsOnIssue(f.reviewerId, f.issueId);
    expect(executedReviewRuns(runs)).toHaveLength(0);
    const scheduled = runs.find((run) => run.status === "scheduled_retry");
    expect(scheduled).toMatchObject({ scheduledRetryReason: "provider_limit_wait" });
    expect(scheduled!.scheduledRetryAt!.getTime()).toBeGreaterThan(Date.now());
    const wakes = await reviewerWakes(f.reviewerId, f.issueId);
    expect(wakes.filter((wake) => wake.reason === "provider_limit_retry"))
      .toEqual([expect.objectContaining({ status: "queued", runId: scheduled!.id })]);
    const reviewWake = wakes.find((wake) => wake.reason === "execution_review_requested");
    expect(reviewWake).toMatchObject({ status: "cancelled", runId: expect.any(String) });
    expect(reviewWake?.error).toContain("provider usage limit");
    expect(workerErrors).toEqual([]);
  }, 60_000);

  it("a review woken during a provider limit wait runs exactly once after the reset", async () => {
    const f = await seed();
    const resetAt = new Date(Date.now() + 5_000);
    await db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.reviewerId, issueId: f.issueId,
      status: "failed", errorCode: "native_provider_usage_limit", finishedAt: new Date(), startedAt: new Date(),
      contextSnapshot: { issueId: f.issueId },
      resultJson: {
        providerFailure: {
          schema: "paperclip.provider-failure.v1", provider: "openai", phase: "turn",
          category: "quota_exhausted", message: "usage limit", retryAt: resetAt.toISOString(), retryability: "terminal",
        },
        retryNotBefore: resetAt.toISOString(),
      },
    });
    await startProductWorkers();
    await workerFinishes(f);
    await waitFor("the provider-limit wait to be scheduled", async () =>
      (await reviewerRunsOnIssue(f.reviewerId, f.issueId)).some((run) =>
        run.status === "scheduled_retry" && run.scheduledRetryReason === "provider_limit_wait"));
    await waitFor("the review wake to be held by the provider limit", async () =>
      (await reviewerRunsOnIssue(f.reviewerId, f.issueId)).some((run) =>
        run.status === "cancelled" && run.errorCode === "provider_limit_wait" &&
        run.contextSnapshot?.wakeReason === "execution_review_requested"));

    expect(executedReviewRuns(await reviewerRunsOnIssue(f.reviewerId, f.issueId))).toHaveLength(0);

    await waitFor("the review to run after the provider limit reset", async () =>
      executedReviewRuns(await reviewerRunsOnIssue(f.reviewerId, f.issueId)).length > 0, 20_000);
    await heartbeat.drainActiveRunExecutions();

    const runs = await reviewerRunsOnIssue(f.reviewerId, f.issueId);
    const executed = executedReviewRuns(runs);
    expect(executed).toHaveLength(1);
    expect(executed[0]).toMatchObject({
      status: "succeeded",
      scheduledRetryReason: "provider_limit_wait",
      contextSnapshot: expect.objectContaining({ issueId: f.issueId, wakeReason: "provider_limit_retry" }),
    });
    expect(executed[0]!.stdoutExcerpt).toContain("review-proof");
    const scheduled = runs.find((run) => run.scheduledRetryReason === "provider_limit_wait");
    expect(executed[0]!.id).toBe(scheduled!.id);
    expect((await reviewerWakes(f.reviewerId, f.issueId)).filter((wake) => wake.reason === "provider_limit_retry"))
      .toEqual([expect.objectContaining({ status: "completed", runId: scheduled!.id })]);
    expect(workerErrors).toEqual([]);
  }, 60_000);

  it("a review woken during a budget hard stop runs exactly once after the budget is raised and resumed", async () => {
    const f = await seed();
    const boardApp = request(appFor(boardActor(f.companyId)));
    const policyRes = await boardApp.post(`/api/companies/${f.companyId}/budgets/policies`).send({
      scopeType: "agent", scopeId: f.reviewerId, metric: "billed_cents", windowKind: "lifetime",
      amount: 100, hardStopEnabled: true, notifyEnabled: false,
    });
    expect(policyRes.status, JSON.stringify(policyRes.body)).toBe(200);
    const [cost] = await db.insert(costEvents).values({
      companyId: f.companyId, agentId: f.reviewerId, provider: "openai", biller: "openai",
      billingType: "metered_api", model: "gpt", costCents: 125, occurredAt: new Date(),
    }).returning();
    await budgetService(db).evaluateCostEvent(cost!);
    await flushBudgetEvaluationWork(db, { companyId: f.companyId });
    expect(await budgetService(db).getInvocationBlock(f.companyId, f.reviewerId)).toMatchObject({
      cause: "budget_exhausted", scopeType: "agent", scopeId: f.reviewerId,
    });
    const [incident] = await db.select().from(budgetIncidents).where(and(
      eq(budgetIncidents.companyId, f.companyId), eq(budgetIncidents.thresholdType, "hard"), eq(budgetIncidents.status, "open"),
    ));
    expect(incident).toBeTruthy();

    await startProductWorkers();
    await workerFinishes(f);
    await waitFor("the review wake to meet the budget hard stop", async () =>
      (await reviewerWakes(f.reviewerId, f.issueId)).some((wake) => wake.payload?.executionWait));
    await new Promise((resolve) => setTimeout(resolve, 1000));

    expect(executedReviewRuns(await reviewerRunsOnIssue(f.reviewerId, f.issueId))).toHaveLength(0);
    const beforeLift = await reviewerWakes(f.reviewerId, f.issueId);
    expect(beforeLift.filter((wake) => wake.payload?.executionWait)).toHaveLength(1);
    expect(beforeLift[0]).toMatchObject({ status: "skipped", reason: "budget.blocked" });

    const resolve = await boardApp.post(`/api/companies/${f.companyId}/budget-incidents/${incident!.id}/resolve`).send({
      action: "raise_budget_and_resume", amount: 200, decisionNote: "Raised so the waiting review can start.",
    });
    expect(resolve.status, JSON.stringify(resolve.body)).toBe(200);
    expect(await budgetService(db).getInvocationBlock(f.companyId, f.reviewerId)).toBeNull();

    await new Promise((resolve) => setTimeout(resolve, 2500));
    await heartbeat.drainActiveRunExecutions();
    const executedAfterLift = executedReviewRuns(await reviewerRunsOnIssue(f.reviewerId, f.issueId));
    expect(executedAfterLift, JSON.stringify((await reviewerWakes(f.reviewerId, f.issueId)).map((wake) => ({
      status: wake.status, reason: wake.reason, error: wake.error, runId: wake.runId,
    })))).toHaveLength(1);
    expect(executedAfterLift[0]!.status).toBe("succeeded");
    expect(executedAfterLift[0]!.stdoutExcerpt).toContain("review-proof");
    expect(workerErrors).toEqual([]);
  }, 60_000);
});
