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
  environmentLeases,
  heartbeatRuns,
  issueRelations,
  issues,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { costRoutes } from "../routes/costs.js";
import { issueRoutes } from "../routes/issues.js";
import { configureAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { budgetService, deliverBudgetEnforcement, flushBudgetEvaluationWork } from "../services/budgets.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { heartbeatService } from "../services/heartbeat.js";
import { PersistedExecutionWaitRefusal } from "../services/deferred-execution-wait.js";
import { parseIssueExecutionState } from "../services/issue-execution-policy.js";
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

  function appFor(actor: Request["actor"]) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = actor;
      next();
    });
    app.use("/api", issueRoutes(db, {} as never, {}));
    app.use("/api", costRoutes(db));
    app.use(errorHandler);
    return app;
  }

  function boardActor(companyId: string): Request["actor"] {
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
    await waitFor("the original review wake to settle", async () =>
      (await reviewerWakes(f.reviewerId, f.issueId)).some(wake =>
        wake.reason === "execution_review_requested" && wake.status === "cancelled"));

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

  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function exhaustBudget(f: Fixture, amount = 100) {
    const boardApp = request(appFor(boardActor(f.companyId)));
    const policyRes = await boardApp.post(`/api/companies/${f.companyId}/budgets/policies`).send({
      scopeType: "agent", scopeId: f.reviewerId, metric: "billed_cents", windowKind: "lifetime",
      amount, hardStopEnabled: true, notifyEnabled: false,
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
    return incident!.id;
  }

  async function liftBudget(f: Fixture, incidentId: string, amount = 200) {
    const resolve = await request(appFor(boardActor(f.companyId)))
      .post(`/api/companies/${f.companyId}/budget-incidents/${incidentId}/resolve`).send({
        action: "raise_budget_and_resume", amount, decisionNote: "Raised so the waiting review can start.",
      });
    expect(resolve.status, JSON.stringify(resolve.body)).toBe(200);
    expect(await budgetService(db).getInvocationBlock(f.companyId, f.reviewerId)).toBeNull();
  }

  async function finishLifecycle(f: Fixture) {
    const lifecycle = configureAgentLifecycle(db, createLifecycleDriver(db, {} as never));
    try {
      await lifecycle.process(f.reviewerId);
      const [agent] = await db.select().from(agents).where(eq(agents.id, f.reviewerId));
      expect(agent?.lifecycleState).toBe("ready");
    } finally {
      await lifecycle.stop();
    }
  }

  async function expectOneReview(f: Fixture) {
    await waitFor("the reviewer to finish", async () =>
      (await reviewerRunsOnIssue(f.reviewerId, f.issueId)).some(run => run.status === "succeeded"));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await heartbeat.drainActiveRunExecutions();
    const runs = await reviewerRunsOnIssue(f.reviewerId, f.issueId);
    expect(runs).toHaveLength(1);
    expect(runs.filter((run) => run.startedAt !== null)).toHaveLength(1);
    expect(runs[0]!.status).toBe("succeeded");
    expect(runs[0]!.stdoutExcerpt).toContain("review-proof");
    expect(workerErrors).toEqual([]);
  }

  it("a review woken during a budget hard stop runs exactly once after the budget is raised and resumed", async () => {
    const f = await seed();
    const incident = await exhaustBudget(f);
    await startProductWorkers();
    await workerFinishes(f);
    await waitFor("the review wake to meet the budget hard stop", async () =>
      (await reviewerWakes(f.reviewerId, f.issueId)).some((wake) => wake.payload?.executionWait));
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });

    const beforeLiftRuns = await reviewerRunsOnIssue(f.reviewerId, f.issueId);
    expect(executedReviewRuns(beforeLiftRuns)).toHaveLength(0);
    expect(beforeLiftRuns.filter((run) => run.startedAt !== null)).toHaveLength(0);
    const beforeLift = await reviewerWakes(f.reviewerId, f.issueId);
    expect(beforeLift.filter((wake) => wake.payload?.executionWait)).toHaveLength(1);
    expect(beforeLift[0]).toMatchObject({ status: "deferred_issue_execution", reason: "budget.blocked", runId: null,
      payload: { executionWait: { deferredWake: "budget_hard_stop_review", trigger: "pause_lifted" } } });

    await liftBudget(f, incident);
    await finishLifecycle(f);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await expectOneReview(f);
  }, 60_000);

  it("a second budget Stop enforces the new cap without cancelling the unadopted review", async () => {
    const f = await seed();
    const incident = await exhaustBudget(f);
    await workerFinishes(f);
    await waitFor("the review refusal", async () => (await reviewerWakes(f.reviewerId, f.issueId)).length === 1);
    await liftBudget(f, incident);
    await finishLifecycle(f);
    const [saved] = await reviewerWakes(f.reviewerId, f.issueId);
    expect(saved).toMatchObject({ status: "deferred_issue_execution", runId: null });
    const second = await exhaustBudget(f, 200);
    const [ordinary] = await db.insert(agentWakeupRequests).values({
      companyId: f.companyId, agentId: f.reviewerId, source: "assignment", status: "queued",
    }).returning();
    await deliverBudgetEnforcement(db, { cancelWorkForScope: heartbeat.cancelBudgetScopeWork }, f.companyId);
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, ordinary!.id)))
      .toMatchObject([{ status: "cancelled" }]);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(await reviewerRunsOnIssue(f.reviewerId, f.issueId)).toHaveLength(0);
    expect(await reviewerWakes(f.reviewerId, f.issueId)).toMatchObject([
      { id: saved!.id, status: "deferred_issue_execution", runId: null },
    ]);
    await liftBudget(f, second, 300);
    await finishLifecycle(f);
    await startProductWorkers();
    await expectOneReview(f);
  }, 60_000);

  it("a budget-held review survives a pending-cleanup refusal, a second budget enforcement and a worker restart", async () => {
    const f = await seed();
    const first = await exhaustBudget(f);
    await workerFinishes(f);
    await waitFor("the budget-held review receipt", async () => {
      const wakes = await reviewerWakes(f.reviewerId, f.issueId);
      const wait = wakes[0]?.payload?.executionWait as { deferredWake?: string } | undefined;
      return wakes.length === 1 && wait?.deferredWake === "budget_hard_stop_review";
    });
    const [saved] = await reviewerWakes(f.reviewerId, f.issueId);
    expect(saved).toMatchObject({
      status: "deferred_issue_execution", reason: "budget.blocked", runId: null,
      payload: { _paperclipWakeContext: { wakeReason: "execution_review_requested" },
        executionWait: { deferredWake: "budget_hard_stop_review", trigger: "pause_lifted" } },
    });

    // The departing worker's run is over while its environment cleanup is still pending.
    await db.update(heartbeatRuns).set({
      status: "failed", finishedAt: new Date(), runtimeMode: "legacy",
      runnerProfileJson: { adapterDispatch: { adapterType: "codex_local" } },
    }).where(eq(heartbeatRuns.id, f.workerRunId));
    const [lease] = await db.insert(environmentLeases).values({
      companyId: f.companyId, heartbeatRunId: f.workerRunId, issueId: f.issueId,
      status: "pending_cleanup", leasePolicy: "ephemeral", provider: "local", cleanupStatus: "failed",
    }).returning();

    await liftBudget(f, first);
    await finishLifecycle(f);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await waitFor("the recovery refusal to keep the review waiting", async () => {
      const [row] = await reviewerWakes(f.reviewerId, f.issueId);
      const wait = row?.payload?.executionWait as { reason?: string } | undefined;
      return wait?.reason === "execution_recovery";
    });
    expect(await reviewerRunsOnIssue(f.reviewerId, f.issueId)).toHaveLength(0);

    const second = await exhaustBudget(f, 200);
    const [ordinary] = await db.insert(agentWakeupRequests).values({
      companyId: f.companyId, agentId: f.reviewerId, source: "assignment", status: "queued",
    }).returning();
    await deliverBudgetEnforcement(db, { cancelWorkForScope: heartbeat.cancelBudgetScopeWork }, f.companyId);
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, ordinary!.id)))
      .toMatchObject([{ status: "cancelled" }]);
    expect(await reviewerWakes(f.reviewerId, f.issueId)).toMatchObject([
      { id: saved!.id, status: "deferred_issue_execution", runId: null },
    ]);

    // Worker restart while the second cap and the pending cleanup still hold.
    await coordinator?.stop();
    coordinator = undefined;
    heartbeat = heartbeatService(db);
    await startProductWorkers();
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(await reviewerRunsOnIssue(f.reviewerId, f.issueId)).toHaveLength(0);

    await db.update(environmentLeases).set({
      status: "released", cleanupStatus: "success", releasedAt: new Date(),
    }).where(eq(environmentLeases.id, lease!.id));
    await liftBudget(f, second, 300);
    await finishLifecycle(f);
    await expectOneReview(f);
  }, 60_000);


  it("retires a budget-held review wake when a board override clears the review", async () => {
    const f = await seed();
    const incident = await exhaustBudget(f);
    await startProductWorkers();
    await workerFinishes(f);
    await waitFor("the budget-held review receipt", async () => {
      const wakes = await reviewerWakes(f.reviewerId, f.issueId);
      const wait = wakes[0]?.payload?.executionWait as { deferredWake?: string } | undefined;
      return wakes.length === 1 && wait?.deferredWake === "budget_hard_stop_review";
    });
    const [saved] = await reviewerWakes(f.reviewerId, f.issueId);
    const [reviewing] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const attemptId = parseIssueExecutionState(reviewing?.executionState)?.currentStageAttemptId;
    expect(attemptId).toBeTruthy();
    expect(saved!.payload).toMatchObject({
      _paperclipWakeContext: { executionStage: { currentStageAttemptId: attemptId } },
    });

    const override = await request(appFor(boardActor(f.companyId)))
      .patch(`/api/issues/${f.issueId}`).send({ status: "in_progress" });
    expect(override.status, JSON.stringify(override.body)).toBe(200);
    const [afterOverride] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(afterOverride).toMatchObject({
      status: "in_progress", assigneeAgentId: f.reviewerId, executionState: null,
    });

    await liftBudget(f, incident);
    await finishLifecycle(f);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await waitFor("the obsolete review receipt to retire", async () =>
      (await reviewerWakes(f.reviewerId, f.issueId)).some((wake) => wake.id === saved!.id && wake.status === "cancelled"));
    await heartbeat.drainActiveRunExecutions();
    expect(await reviewerRunsOnIssue(f.reviewerId, f.issueId)).toHaveLength(0);
    expect(workerErrors).toEqual([]);
  }, 60_000);

  it("dependency rechecks write one skipped row per blocker state and agent-requested reviews coalesce", async () => {
    const f = await seed();
    const incident = await exhaustBudget(f);
    await startProductWorkers();
    await workerFinishes(f);
    await waitFor("the budget-held review receipt", async () => {
      const wakes = await reviewerWakes(f.reviewerId, f.issueId);
      const wait = wakes[0]?.payload?.executionWait as { deferredWake?: string } | undefined;
      return wakes.length === 1 && wait?.deferredWake === "budget_hard_stop_review";
    });
    const [reviewing] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const state = parseIssueExecutionState(reviewing?.executionState);
    const executionStage = {
      wakeRole: "reviewer", stageId: state?.currentStageId ?? null,
      currentStageAttemptId: state?.currentStageAttemptId ?? null,
      stageType: state?.currentStageType ?? null, currentParticipant: state?.currentParticipant ?? null,
      returnAssignee: state?.returnAssignee ?? null, reviewRequest: state?.reviewRequest ?? null,
      lastDecisionOutcome: state?.lastDecisionOutcome ?? null, allowedActions: ["approve", "request_changes"],
    };
    const duplicateReview = heartbeat.wakeup(f.reviewerId, {
      source: "assignment", triggerDetail: "system", reason: "execution_review_requested",
      payload: { issueId: f.issueId, mutation: "update", executionStage },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId,
        wakeReason: "execution_review_requested", source: "issue.execution_stage", executionStage },
      requestedByActorType: "agent", requestedByActorId: f.workerId,
    }).catch((error: unknown) => {
      if (!(error instanceof PersistedExecutionWaitRefusal) && (error as { status?: number }).status !== 409) throw error;
    });
    await duplicateReview;
    expect(await reviewerWakes(f.reviewerId, f.issueId)).toMatchObject([
      { status: "deferred_issue_execution", coalescedCount: 1, runId: null },
    ]);

    const [blocker] = await db.insert(issues).values({
      companyId: f.companyId, title: "Open blocker", status: "in_progress", assigneeAgentId: f.workerId,
    }).returning();
    await db.insert(issueRelations).values({
      companyId: f.companyId, issueId: blocker!.id, relatedIssueId: f.issueId, type: "blocks",
    });
    await liftBudget(f, incident);
    await finishLifecycle(f);
    const pass = () => heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await pass();
    await pass();
    await pass();
    const dependencyRows = () => db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.reason, "issue_dependencies_blocked"),
    ));
    expect(await dependencyRows()).toMatchObject([{
      status: "skipped", payload: { issueId: f.issueId, unresolvedBlockerIssueIds: [blocker!.id] },
    }]);
    expect((await dependencyRows())[0]!.coalescedCount).toBeGreaterThanOrEqual(1);
    expect(executedReviewRuns(await reviewerRunsOnIssue(f.reviewerId, f.issueId))).toHaveLength(0);

    const [secondBlocker] = await db.insert(issues).values({
      companyId: f.companyId, title: "Second blocker", status: "in_progress", assigneeAgentId: f.workerId,
    }).returning();
    await db.insert(issueRelations).values({
      companyId: f.companyId, issueId: secondBlocker!.id, relatedIssueId: f.issueId, type: "blocks",
    });
    await pass();
    await pass();
    const changedRows = await dependencyRows();
    expect(changedRows).toHaveLength(2);
    expect(changedRows.map((row) => row.payload?.unresolvedBlockerIssueIds)).toEqual(expect.arrayContaining([
      expect.arrayContaining([blocker!.id]),
      expect.arrayContaining([blocker!.id, secondBlocker!.id]),
    ]));
    expect((await reviewerWakes(f.reviewerId, f.issueId))
      .filter((wake) => wake.status === "deferred_issue_execution")).toMatchObject([
      { status: "deferred_issue_execution", runId: null, reason: "budget.blocked" },
    ]);
    expect(workerErrors).toEqual([]);
  }, 60_000);

  it("rechecking a busy task keeps the same review receipt until the holder leaves", async () => {
    const f = await seed();
    const incident = await exhaustBudget(f);
    await workerFinishes(f);
    await waitFor("the saved review", async () => (await reviewerWakes(f.reviewerId, f.issueId)).length === 1);
    await liftBudget(f, incident);
    await finishLifecycle(f);
    const [receipt] = await reviewerWakes(f.reviewerId, f.issueId);
    const [holder] = await db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.reviewerId, scopeKind: "issue", issueId: f.issueId,
      status: "queued", runtimeMode: "legacy", contextSnapshot: { issueId: f.issueId },
    }).returning();
    await db.update(issues).set({ executionRunId: holder!.id }).where(eq(issues.id, f.issueId));
    const pass = () => heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: receipt!.id });
    await pass();
    await pass();
    expect(await reviewerWakes(f.reviewerId, f.issueId)).toMatchObject([
      { id: receipt!.id, status: "deferred_issue_execution", runId: null },
    ]);
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date() }).where(eq(heartbeatRuns.id, holder!.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    await Promise.all([pass(), pass()]);
    await startProductWorkers();
    await waitFor("the one review after release", async () =>
      (await reviewerRunsOnIssue(f.reviewerId, f.issueId)).some(run => run.status === "succeeded"));
    await heartbeat.drainActiveRunExecutions();
    const runs = (await reviewerRunsOnIssue(f.reviewerId, f.issueId)).filter(run => run.id !== holder!.id);
    expect(runs).toHaveLength(1);
    expect(await reviewerWakes(f.reviewerId, f.issueId)).toContainEqual(expect.objectContaining({
      id: receipt!.id, status: "coalesced", runId: runs[0]!.id,
    }));
  }, 60_000);

  it("recovers a refusal committed after the budget lift's snapshot", async () => {
    const f = await seed();
    const incident = await exhaustBudget(f);
    // Suspend the real insert after the admission read. The lift must finish
    // before the receipt can commit, so its scan cannot see that receipt.
    await db.execute(sql`create function hold_refusal() returns trigger language plpgsql as $$
      begin perform pg_advisory_xact_lock(329803); return new; end $$`);
    await db.execute(sql`create trigger hold_refusal before insert on agent_wakeup_requests
      for each row when (new.payload #>> '{executionWait,deferredWake}' = 'budget_hard_stop_review')
      execute function hold_refusal()`);
    let finishing: ReturnType<typeof workerFinishes> | undefined;
    try {
      await db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(329803)`);
        finishing = workerFinishes(f);
        await waitFor("the blocked receipt insert", async () => (await tx.execute(sql`
          select pid from pg_locks where locktype = 'advisory' and objid = 329803 and not granted
          and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length > 0);
        await liftBudget(f, incident);
      });
    } finally {
      await finishing;
      await db.execute(sql`drop trigger hold_refusal on agent_wakeup_requests`);
      await db.execute(sql`drop function hold_refusal()`);
    }
    await waitFor("the late receipt to commit", async () => (await reviewerWakes(f.reviewerId, f.issueId)).length === 1);
    await finishLifecycle(f);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    expect(await reviewerWakes(f.reviewerId, f.issueId)).not.toContainEqual(expect.objectContaining({ status: "skipped" }));
    await startProductWorkers();
    await expectOneReview(f);
  }, 60_000);
});
