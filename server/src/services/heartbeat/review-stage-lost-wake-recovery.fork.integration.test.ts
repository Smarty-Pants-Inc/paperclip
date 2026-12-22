import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companyMemberships,
  completionContracts,
  heartbeatRuns,
  issueExecutionDecisions,
  issueWorkProducts,
  issues,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import {
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "../../__tests__/helpers/route-test-harness.js";
import { issueRoutes } from "../../routes/issues.js";
import { errorHandler } from "../../middleware/index.js";
import { heartbeatService } from "../heartbeat.js";
import { recoveryService } from "../recovery/service.js";
import { finalizeNativeRun } from "../native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../native-runtime/paperclip-control-plane-port.js";
import {
  CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL,
} from "../../vendor/paperclip-runner/testing.js";
import type { PrpStructuredRunResult } from "../../vendor/paperclip-runner/index.js";

// A configured review stage whose participant is an invokable agent can lose
// its review wake before any reviewer run exists (skipped/cancelled wake).
// Recovery must repair that missing start once for the current stage attempt.
// Real embedded PostgreSQL, the real native status committer and finalizer,
// the real heartbeat queue, and the real stranded-work recovery pass.
describe("lost review-stage wake recovery (fork)", () => {
  const ctx = useEmbeddedPostgres("paperclip-review-stage-lost-wake");

  async function seedReviewTask(options: { reviewerStatus?: "active" | "paused" | "terminated" } = {}) {
    const db = ctx.db;
    const seeded = await seedCompanyWithBoardAccess(db, "Lost review wake");
    const { companyId, userId, actor } = seeded;
    await db.insert(authUsers).values({
      id: userId,
      name: "Owner",
      email: `${userId}@example.test`,
      createdAt: new Date(),
      updatedAt: new Date(),
    }).onConflictDoNothing();
    const workerId = randomUUID();
    const reviewerId = randomUUID();
    const issueId = randomUUID();
    const stageId = randomUUID();
    const trustBoundary = { mode: LOW_TRUST_REVIEW_PRESET, companyId, rootIssueId: issueId, issueIds: [issueId] };
    await db.insert(agents).values([
      {
        id: workerId,
        companyId,
        name: "Worker",
        status: "active",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", model: "test-model" },
        permissions: {
          trustPreset: LOW_TRUST_REVIEW_PRESET,
          authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary },
        },
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      },
      {
        id: reviewerId,
        companyId,
        name: "Reviewer",
        status: options.reviewerStatus ?? "active",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", model: "test-model" },
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      },
    ]);
    const executionPolicy = {
      mode: "normal",
      commentRequired: true,
      stages: [{
        id: stageId,
        type: "review",
        approvalsNeeded: 1,
        participants: [{ id: randomUUID(), type: "agent", agentId: reviewerId }],
      }],
    };
    const [task] = await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Ship the change behind review",
      status: "in_progress",
      assigneeAgentId: workerId,
      responsibleUserId: userId,
      executionPolicy,
    }).returning();
    return { companyId, userId, actor, workerId, reviewerId, issueId, stageId, task: task! };
  }

  async function finishNativeDone(f: Awaited<ReturnType<typeof seedReviewTask>>) {
    const db = ctx.db;
    const runId = randomUUID();
    const contractId = randomUUID();
    const sessionId = randomUUID();
    const runnerId = randomUUID();
    const contractSha256 = `contract-${runId}`;
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId: f.companyId,
      agentId: f.workerId,
      nativeIssueId: f.issueId,
      issueId: f.issueId,
      status: "running",
      runtimeMode: "native",
      invocationSource: "assignment",
      responsibleUserId: f.userId,
      contextSnapshot: { issueId: f.issueId },
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, f.issueId));
    await db.insert(completionContracts).values({
      id: contractId,
      companyId: f.companyId,
      issueId: f.issueId,
      revision: 1,
      schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "test",
      risk: "standard",
      completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {
        revision: "standalone-v1",
        objective: "Ship the change behind review",
        criteria: [{ id: "objective", requirement: "Ship the change behind review" }],
      },
      canonicalSha256: contractSha256,
      createdByActorType: "system",
      createdByActorId: "test",
    });
    await db.update(heartbeatRuns).set({
      completionContractId: contractId,
      completionContractSha256: contractSha256,
      nativeSessionId: sessionId,
      runnerInstanceId: runnerId,
    }).where(eq(heartbeatRuns.id, runId));
    const [verified] = await db.insert(issueWorkProducts).values({
      companyId: f.companyId,
      issueId: f.issueId,
      type: "artifact",
      provider: "test",
      title: "Site check",
      status: "completed",
      reviewState: "approved",
    }).returning();
    const evidenceRef = `work_product:${verified!.id}`;
    const result: PrpStructuredRunResult = {
      ...CONTROL_PLANE_CONFORMANCE_RESULT,
      completionClaim: {
        ...CONTROL_PLANE_CONFORMANCE_RESULT.completionClaim,
        criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [evidenceRef] }],
      },
      evidence: [{ kind: "work_product", ref: evidenceRef }],
      verification: [{ commandOrCheck: "Site check", status: "passed", artifactRef: evidenceRef }],
    } as PrpStructuredRunResult;
    const identity = { companyId: f.companyId, agentId: f.workerId, issueId: f.issueId, runId };
    const port = new PaperclipControlPlanePort(db, {
      ...identity,
      sessionId,
      completionContractId: contractId,
      completionContractSha256: contractSha256,
      sourceInstanceId: runnerId,
      controlPlaneSourceInstanceId: randomUUID(),
    });
    await port.openRun({ identity: { ...identity, sessionId }, backendKind: "runner", sourceInstanceId: runnerId });
    await port.completeRun({
      result,
      terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
      callerResultId: randomUUID(),
    });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
  }

  function makeHeartbeatProbe() {
    const db = ctx.db;
    const startedRunIds: string[] = [];
    const heartbeat = heartbeatService(db, {
      beforeRunAttempt: async (runId) => {
        startedRunIds.push(runId);
        const now = new Date();
        await db.transaction(async (tx) => {
          await tx.update(heartbeatRuns).set({
            status: "cancelled",
            finishedAt: now,
            error: "fork test probe stopped the provider attempt",
          }).where(and(
            eq(heartbeatRuns.id, runId),
            inArray(heartbeatRuns.status, ["queued", "running"]),
          ));
          await tx.update(issues).set({
            executionRunId: null,
            checkoutRunId: null,
            executionLockedAt: null,
          }).where(eq(issues.executionRunId, runId));
        });
      },
    });
    return { heartbeat, startedRunIds };
  }

  async function reviewerRuns(companyId: string, reviewerId: string) {
    return ctx.db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, reviewerId),
    ));
  }

  async function reviewerWakes(companyId: string, reviewerId: string) {
    return ctx.db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, reviewerId),
    ));
  }

  it("restores one reviewer start after the review wake is skipped before any run exists", async () => {
    const f = await seedReviewTask();
    await finishNativeDone(f);
    const [afterFinish] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(afterFinish).toMatchObject({ status: "in_review", assigneeAgentId: f.reviewerId });
    expect(afterFinish?.executionState).toMatchObject({
      status: "pending",
      currentStageId: f.stageId,
      currentStageType: "review",
      currentParticipant: { type: "agent", agentId: f.reviewerId },
    });

    const woke = await reviewerWakes(f.companyId, f.reviewerId);
    expect(woke.filter((wake) => wake.reason === "execution_review_requested")).toHaveLength(1);
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toEqual([]);

    await loseReviewWake(f);

    const probe = makeHeartbeatProbe();
    const result = await probe.heartbeat.reconcileStrandedAssignedIssues({
      companyId: f.companyId,
      issueId: f.issueId,
    });
    await probe.heartbeat.drainActiveRunExecutions();

    const runs = await reviewerRuns(f.companyId, f.reviewerId);
    const wakes = await reviewerWakes(f.companyId, f.reviewerId);
    expect(runs).toHaveLength(1);
    expect(runs[0]).toMatchObject({ agentId: f.reviewerId, status: "cancelled" });
    expect(probe.startedRunIds).toEqual([runs[0]!.id]);
    expect(runs[0]!.contextSnapshot?.executionStage).toMatchObject({
      stageId: f.stageId, stageAttemptId: afterFinish!.executionState!.currentStageAttemptId,
    });
    expect(wakes.filter((wake) => wake.reason === "execution_review_requested" && wake.status !== "skipped"))
      .toHaveLength(1);
    expect(result.issueIds).toContain(f.issueId);

    // A second recovery pass must not enqueue a second review wake.
    await probe.heartbeat.reconcileStrandedAssignedIssues({
      companyId: f.companyId,
      issueId: f.issueId,
    });
    await probe.heartbeat.drainActiveRunExecutions();
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toHaveLength(1);
    expect((await reviewerWakes(f.companyId, f.reviewerId))
      .filter((wake) => wake.reason === "execution_review_requested" && wake.status !== "skipped"))
      .toHaveLength(1);
  });

  async function loseReviewWake(f: Awaited<ReturnType<typeof seedReviewTask>>, status: "skipped" | "deferred_issue_execution" = "skipped") {
    const now = new Date();
    await ctx.db.update(agentWakeupRequests).set({
      status,
      ...(status === "skipped" ? { finishedAt: now, error: "heartbeat.wakeOnDemand.disabled" } : {}),
      updatedAt: now,
    }).where(and(
      eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.agentId, f.reviewerId),
      eq(agentWakeupRequests.reason, "execution_review_requested"),
    ));
  }

  it("leaves a queued or deferred reviewer wake alone", async () => {
    for (const status of ["queued", "deferred_issue_execution"] as const) {
      const f = await seedReviewTask();
      await finishNativeDone(f);
      if (status === "deferred_issue_execution") await loseReviewWake(f, status);
      const probe = makeHeartbeatProbe();
      await probe.heartbeat.reconcileStrandedAssignedIssues({
        companyId: f.companyId,
        issueId: f.issueId,
      });
      await probe.heartbeat.drainActiveRunExecutions();
      expect(await reviewerRuns(f.companyId, f.reviewerId)).toEqual([]);
      const wakes = await reviewerWakes(f.companyId, f.reviewerId);
      expect(wakes).toHaveLength(1);
      expect(wakes[0]).toMatchObject({ status, reason: "execution_review_requested" });
      expect(probe.startedRunIds).toEqual([]);
    }
  });

  it("leaves a live reviewer run alone", async () => {
    const f = await seedReviewTask();
    await finishNativeDone(f);
    await loseReviewWake(f);
    const [live] = await ctx.db.insert(heartbeatRuns).values({
      companyId: f.companyId,
      agentId: f.reviewerId,
      issueId: f.issueId,
      status: "running",
      invocationSource: "assignment",
      triggerDetail: "system",
      startedAt: new Date(),
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "execution_review_requested" },
    }).returning();
    const probe = makeHeartbeatProbe();
    await probe.heartbeat.reconcileStrandedAssignedIssues({
      companyId: f.companyId,
      issueId: f.issueId,
    });
    await probe.heartbeat.drainActiveRunExecutions();
    const runs = await reviewerRuns(f.companyId, f.reviewerId);
    expect(runs.map((run) => run.id)).toEqual([live!.id]);
    expect((await reviewerWakes(f.companyId, f.reviewerId))
      .filter((wake) => wake.status !== "skipped")).toEqual([]);
    expect(probe.startedRunIds).toEqual([]);
  });

  it.each(["different attempt", "older snapshot"])('does not retry a prior round (%s)', async (kind) => {
    const f = await seedReviewTask();
    await finishNativeDone(f);
    const [wake] = await reviewerWakes(f.companyId, f.reviewerId);
    const stage = (wake!.payload as Record<string, unknown>).executionStage as Record<string, unknown>;
    if (kind === "older snapshot") {
      const [decision] = await ctx.db.insert(issueExecutionDecisions).values({
        companyId: f.companyId, issueId: f.issueId, stageId: f.stageId, stageType: "review",
        actorAgentId: f.reviewerId, outcome: "changes_requested", body: "Revise.",
      }).returning();
      await ctx.db.update(issues).set({ executionState: sql`${issues.executionState} ||
        jsonb_build_object('lastDecisionId', ${decision!.id}::text, 'lastDecisionOutcome', 'changes_requested')` })
        .where(eq(issues.id, f.issueId));
    }
    const priorRunId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: priorRunId,
      createdAt: new Date(Date.now() - 10_000),
      companyId: f.companyId,
      agentId: f.reviewerId,
      issueId: f.issueId,
      status: "succeeded",
      invocationSource: "assignment",
      triggerDetail: "system",
      startedAt: new Date(Date.now() - 10_000),
      finishedAt: new Date(Date.now() - 5_000),
      contextSnapshot: {
        issueId: f.issueId,
        taskId: f.issueId,
        wakeReason: "execution_review_requested",
        executionStage: { ...stage, stageAttemptId: kind === "older snapshot" ? undefined : randomUUID() },
      },
    });
    await ctx.db.update(agentWakeupRequests).set({
      status: "completed",
      runId: priorRunId,
      finishedAt: new Date(),
      updatedAt: new Date(),
    }).where(eq(agentWakeupRequests.id, wake!.id));
    const probe = makeHeartbeatProbe();
    await probe.heartbeat.reconcileStrandedAssignedIssues({
      companyId: f.companyId,
      issueId: f.issueId,
    });
    await probe.heartbeat.drainActiveRunExecutions();
    const runs = (await reviewerRuns(f.companyId, f.reviewerId)).filter((run) => run.id !== priorRunId);
    expect(runs).toHaveLength(1);
    expect(runs[0]!.retryOfRunId).toBeNull();
    const wakes = await reviewerWakes(f.companyId, f.reviewerId);
    expect(wakes.filter((row) => row.reason === "execution_review_requested" && row.id !== wake!.id))
      .toHaveLength(1);
    expect(wakes.filter((row) => row.reason === "execution_review_participant_recovery")).toEqual([]);
  });

  it.each(["present", "absent"])("keeps the existing retry for a current reviewer (attempt id %s)", async (kind) => {
    const f = await seedReviewTask();
    await finishNativeDone(f);
    const [wake] = await reviewerWakes(f.companyId, f.reviewerId);
    const stage = (wake!.payload as Record<string, unknown>).executionStage as Record<string, unknown>;
    const terminalRunId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({
      id: terminalRunId,
      companyId: f.companyId,
      agentId: f.reviewerId,
      issueId: f.issueId,
      status: "succeeded",
      invocationSource: "assignment",
      triggerDetail: "system",
      wakeupRequestId: wake!.id,
      startedAt: new Date(Date.now() - 10_000),
      finishedAt: new Date(Date.now() - 5_000),
      contextSnapshot: {
        issueId: f.issueId,
        taskId: f.issueId,
        wakeReason: "execution_review_requested",
        executionStage: kind === "present" ? stage : { ...stage, stageAttemptId: undefined },
      },
    });
    await ctx.db.update(agentWakeupRequests).set({
      status: "completed",
      runId: terminalRunId,
      finishedAt: new Date(),
      updatedAt: new Date(),
    }).where(eq(agentWakeupRequests.id, wake!.id));
    const probe = makeHeartbeatProbe();
    await probe.heartbeat.reconcileStrandedAssignedIssues({
      companyId: f.companyId,
      issueId: f.issueId,
    });
    await probe.heartbeat.drainActiveRunExecutions();
    const runs = (await reviewerRuns(f.companyId, f.reviewerId)).filter((run) => run.id !== terminalRunId);
    expect(runs).toHaveLength(1);
    expect(runs[0]!.retryOfRunId).toBe(terminalRunId);
    const wakes = await reviewerWakes(f.companyId, f.reviewerId);
    expect(wakes.filter((row) => row.reason === "execution_review_participant_recovery")).toHaveLength(1);
    expect(wakes.filter((row) => row.reason === "execution_review_requested" && row.id !== wake!.id)).toEqual([]);
  });

  it("repairs a skipped board handoff once across overlapping passes after wakes are enabled", async () => {
    const f = await seedReviewTask();
    const setWakes = (wakeOnDemand: boolean) => ctx.db.update(agents).set({ runtimeConfig: {
      heartbeat: { wakeOnDemand, maxConcurrentRuns: 1 },
    } }).where(eq(agents.id, f.reviewerId));
    await setWakes(false);
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    await request(app).patch(`/api/issues/${f.issueId}`).send({ status: "done" }).expect(200);
    const original = await vi.waitFor(async () => {
      const wakes = await reviewerWakes(f.companyId, f.reviewerId);
      expect(wakes).toMatchObject([{ status: "skipped", runId: null }]);
      return wakes[0]!;
    }, { timeout: 5_000 });
    const { heartbeat, startedRunIds } = makeHeartbeatProbe();
    const pass = () => heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    await pass();
    expect(await reviewerWakes(f.companyId, f.reviewerId)).toHaveLength(1);
    await setWakes(true);
    await Promise.all([pass(), pass()]);
    await heartbeat.drainActiveRunExecutions();
    const runs = await reviewerRuns(f.companyId, f.reviewerId);
    expect(runs).toHaveLength(1);
    expect(startedRunIds).toHaveLength(1);
    const [run] = runs;
    expect(run!.contextSnapshot?.executionStage).toEqual(original.payload!.executionStage);
    expect((await reviewerWakes(f.companyId, f.reviewerId)).filter(w => w.status !== "skipped")).toHaveLength(1);
  });

  it("does not start the original board request again when it arrives after repair", async () => {
    const f = await seedReviewTask();
    await finishNativeDone(f);
    await loseReviewWake(f);
    const { heartbeat, startedRunIds } = makeHeartbeatProbe();
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    await heartbeat.drainActiveRunExecutions();
    const [issue] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const [original] = await reviewerWakes(f.companyId, f.reviewerId);
    const executionStage = { ...original!.payload!.executionStage as object,
      stageAttemptId: issue!.executionState!.currentStageAttemptId };
    await heartbeat.wakeup(f.reviewerId, {
      source: "assignment", triggerDetail: "system", reason: "execution_review_requested",
      payload: { issueId: f.issueId, mutation: "update", executionStage },
      requestedByActorType: "user", requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.execution_stage", executionStage },
    });
    await heartbeat.drainActiveRunExecutions();
    expect(startedRunIds).toHaveLength(1);
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toHaveLength(1);
  });

  it("does not admit a stale recovery if the same reviewer enters another attempt", async () => {
    const f = await seedReviewTask();
    await finishNativeDone(f);
    await loseReviewWake(f);
    const { heartbeat } = makeHeartbeatProbe();
    const newAttempt = randomUUID();
    const recovery = recoveryService(ctx.db, {
      enqueueWakeup: heartbeat.wakeup,
      afterStrandedLatestRunRead: async () => {
        await ctx.db.update(issues).set({ executionState: sql`${issues.executionState} ||
          jsonb_build_object('currentStageAttemptId', ${newAttempt}::text)` }).where(eq(issues.id, f.issueId));
      },
    });
    const scope = { companyId: f.companyId, issueId: f.issueId };
    await recovery.reconcileStrandedAssignedIssues(scope);
    await heartbeat.drainActiveRunExecutions();
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toEqual([]);
    await heartbeat.reconcileStrandedAssignedIssues(scope);
    await heartbeat.drainActiveRunExecutions();
    const runs = await reviewerRuns(f.companyId, f.reviewerId);
    expect(runs).toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.executionStage).toMatchObject({ stageAttemptId: newAttempt });
  });

  it.each(["lost", "undecided", "decided"])("checks a %s review after approval and reopen of the same stage", async kind => {
    const f = await seedReviewTask();
    const { companyId, reviewerId, workerId, issueId, stageId } = f;
    const path = `/api/issues/${issueId}`;
    const board = routeApp(ctx.db, f.actor, issueRoutes);
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: reviewerId,
      membershipRole: "member", status: "active" });
    await ctx.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: false } } })
      .where(inArray(agents.id, [workerId, reviewerId]));
    const first = await request(board).patch(path).send({ status: "done" }).expect(200);
    const original = first.body.executionState.currentStageAttemptId;
    await vi.waitFor(async () => expect(await reviewerWakes(companyId, reviewerId)).toHaveLength(1));
    const [prior] = await ctx.db.insert(heartbeatRuns).values({ companyId, agentId: reviewerId, issueId,
      status: "running", startedAt: new Date(), invocationSource: "assignment", contextSnapshot: { issueId,
        executionStage: { stageId, stageAttemptId: original }, wakeReason: "execution_review_requested" } }).returning();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", companyId, agentId: reviewerId, runId: prior!.id };
      next();
    });
    app.use("/api", issueRoutes(ctx.db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const approved = await request(app).patch(path).send({ status: "done", comment: "Approved the first version.",
      expectedExecutionStageId: stageId, expectedExecutionStageAttemptId: original });
    expect(approved.status, JSON.stringify(approved.body)).toBe(200);
    expect(approved.body.status).toBe("done");
    await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, prior!.id));
    const reopened = await request(board).patch(path).send({ status: "todo", assigneeAgentId: workerId }).expect(200);
    expect(reopened.body.executionState).toBeNull();
    const again = await request(board).patch(path).send({ status: "done" }).expect(200);
    const attempt = again.body.executionState.currentStageAttemptId;
    expect(again.body.executionState).toMatchObject({ status: "pending", currentStageId: stageId, lastDecisionOutcome: null });
    expect(attempt).not.toBe(original);
    await vi.waitFor(async () => expect((await reviewerWakes(companyId, reviewerId)).some(w =>
      w.status === "skipped" && (w.payload?.executionStage as { stageAttemptId?: string })?.stageAttemptId === attempt)).toBe(true));
    await ctx.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, reviewerId));
    if (kind === "decided") await ctx.db.insert(issueExecutionDecisions).values({
      companyId, issueId, stageId, stageType: "review", actorAgentId: reviewerId, outcome: "changes_requested", body: "Revise again.",
    });
    const undecidedId = kind === "undecided" ? randomUUID() : null;
    if (undecidedId) await ctx.db.insert(heartbeatRuns).values({ id: undecidedId, companyId, agentId: reviewerId, issueId,
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), invocationSource: "assignment",
      contextSnapshot: { issueId, executionStage: { stageId, stageAttemptId: attempt }, wakeReason: "execution_review_requested" } });
    const { heartbeat, startedRunIds } = makeHeartbeatProbe();
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await heartbeat.drainActiveRunExecutions();
    const starts = (await reviewerRuns(companyId, reviewerId)).filter(r => r.id !== prior!.id && r.id !== undecidedId);
    if (kind === "decided") {
      expect(starts).toEqual([]);
      expect(startedRunIds).toEqual([]);
      return;
    }
    expect(starts).toHaveLength(1);
    expect(startedRunIds).toEqual([starts[0]!.id]);
    expect(starts[0]!.retryOfRunId).toBe(undecidedId);
    expect(starts[0]!.contextSnapshot?.wakeReason).toBe(undecidedId ? "execution_review_participant_recovery" : "execution_review_requested");
  });

  it.each(["undecided", "lost", "newer-decision"] as const)("recovers an already-pending reopened review written by the old build (%s)", async kind => {
    const f = await seedReviewTask();
    const { companyId, reviewerId, workerId, issueId, stageId } = f;
    const path = `/api/issues/${issueId}`;
    const board = routeApp(ctx.db, f.actor, issueRoutes);
    await ctx.db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: reviewerId,
      membershipRole: "member", status: "active" });
    await ctx.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: false } } })
      .where(inArray(agents.id, [workerId, reviewerId]));
    const first = await request(board).patch(path).send({ status: "done" }).expect(200);
    const original = first.body.executionState.currentStageAttemptId;
    await vi.waitFor(async () => expect(await reviewerWakes(companyId, reviewerId)).toHaveLength(1));
    const [prior] = await ctx.db.insert(heartbeatRuns).values({ companyId, agentId: reviewerId, issueId,
      status: "running", startedAt: new Date(), invocationSource: "assignment", contextSnapshot: { issueId,
        executionStage: { stageId, stageAttemptId: original }, wakeReason: "execution_review_requested" } }).returning();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "agent", companyId, agentId: reviewerId, runId: prior!.id };
      next();
    });
    app.use("/api", issueRoutes(ctx.db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    const approved = await request(app).patch(path).send({ status: "done", comment: "Approved the first version.",
      expectedExecutionStageId: stageId, expectedExecutionStageAttemptId: original });
    expect(approved.status, JSON.stringify(approved.body)).toBe(200);
    await ctx.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, prior!.id));
    const reopened = await request(board).patch(path).send({ status: "todo", assigneeAgentId: workerId }).expect(200);
    expect(reopened.body.executionState).toBeNull();
    const again = await request(board).patch(path).send({ status: "done" }).expect(200);
    const attempt = again.body.executionState.currentStageAttemptId;
    await vi.waitFor(async () => expect((await reviewerWakes(companyId, reviewerId)).some(w =>
      w.status === "skipped" && (w.payload?.executionStage as { stageAttemptId?: string })?.stageAttemptId === attempt)).toBe(true));
    // Recreate the persisted state an old writer leaves: the reopened attempt
    // has lastDecisionId null and old wakes carry no stageAttemptId.
    const [oldState] = await ctx.db.select().from(issues).where(eq(issues.id, issueId));
    await ctx.db.update(issues).set({ executionState: { ...oldState!.executionState!, lastDecisionId: null, lastDecisionOutcome: null } })
      .where(eq(issues.id, issueId));
    await ctx.db.update(agentWakeupRequests).set({
      payload: sql`(${agentWakeupRequests.payload} #- '{executionStage,stageAttemptId}') #- '{_paperclipWakeContext,executionStage,stageAttemptId}'`,
    }).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, reviewerId),
      sql`${agentWakeupRequests.payload}#>>'{executionStage,stageId}' = ${stageId}`));
    await ctx.db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, reviewerId));
    const undecidedId = kind === "undecided" ? randomUUID() : null;
    if (undecidedId) await ctx.db.insert(heartbeatRuns).values({ id: undecidedId, companyId, agentId: reviewerId, issueId,
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), invocationSource: "assignment",
      contextSnapshot: { issueId, executionStage: { stageId }, wakeReason: "execution_review_requested" } });
    if (kind === "newer-decision") await ctx.db.insert(issueExecutionDecisions).values({
      companyId, issueId, stageId, stageType: "review", actorAgentId: reviewerId, outcome: "changes_requested", body: "Revise the new round.",
    });
    const { heartbeat, startedRunIds } = makeHeartbeatProbe();
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await heartbeat.drainActiveRunExecutions();
    const starts = (await reviewerRuns(companyId, reviewerId)).filter(r => r.id !== prior!.id && r.id !== undecidedId);
    if (kind === "newer-decision") {
      expect(starts).toEqual([]);
      expect(startedRunIds).toEqual([]);
      return;
    }
    expect(starts).toHaveLength(1);
    expect(startedRunIds).toEqual([starts[0]!.id]);
    expect(starts[0]!.retryOfRunId).toBe(undecidedId);
    expect(starts[0]!.contextSnapshot?.wakeReason).toBe(undecidedId ? "execution_review_participant_recovery" : "execution_review_requested");
    // A second sweep must not retry the same review again.
    await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId });
    await heartbeat.drainActiveRunExecutions();
    expect((await reviewerRuns(companyId, reviewerId)).filter(r => r.id !== prior!.id && r.id !== undecidedId)).toHaveLength(1);
  });

  it("never wakes a reviewer that already decided for the current stage", async () => {
    const f = await seedReviewTask();
    await finishNativeDone(f);
    await loseReviewWake(f);
    await ctx.db.insert(issueExecutionDecisions).values({
      companyId: f.companyId,
      issueId: f.issueId,
      stageId: f.stageId,
      stageType: "review",
      actorAgentId: f.reviewerId,
      outcome: "changes_requested",
      body: "Please revise.",
    });
    const probe = makeHeartbeatProbe();
    await probe.heartbeat.reconcileStrandedAssignedIssues({
      companyId: f.companyId,
      issueId: f.issueId,
    });
    await probe.heartbeat.drainActiveRunExecutions();
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toEqual([]);
    const wakes = await reviewerWakes(f.companyId, f.reviewerId);
    expect(wakes).toHaveLength(1);
    expect(wakes[0]).toMatchObject({ status: "skipped", reason: "execution_review_requested" });
    expect(probe.startedRunIds).toEqual([]);
  });
});
