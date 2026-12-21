import { randomUUID } from "node:crypto";
import { and, eq, inArray } from "drizzle-orm";
import request from "supertest";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  completionContracts,
  heartbeatRuns,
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
import { createAgentLifecycle } from "../agent-lifecycle.js";
import { heartbeatService } from "../heartbeat.js";
import { finalizeNativeRun } from "../native-runtime/native-run-finalizer.js";
import { PaperclipControlPlanePort } from "../native-runtime/paperclip-control-plane-port.js";
import {
  CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL,
} from "../../vendor/paperclip-runner/testing.js";
import type { PrpStructuredRunResult } from "../../vendor/paperclip-runner/index.js";

// Fork guard: a configured review stage whose agent reviewer is paused when
// the wake is queued must keep its durable review intent and deliver it once
// when the reviewer is invokable again -- before or after the 30 s requeue
// deadline. A board status change that starts the same stage must also leave
// a durable pending wake. Real PostgreSQL, the real native status committer,
// the real heartbeat queue and the real board issue route; only provider
// execution is stopped at the attempt seam.
describe("paused review-stage reviewer wake retry (fork)", () => {
  const ctx = useEmbeddedPostgres("paperclip-review-stage-paused-reviewer");

  afterEach(() => {
    vi.useRealTimers();
  });

  type SeedOptions = {
    reviewer?: "active" | "paused" | "terminated";
    reviewStage?: boolean;
    maxConcurrentRuns?: number;
  };

  async function seedReviewTask(options: SeedOptions = {}) {
    const db = ctx.db;
    const seeded = await seedCompanyWithBoardAccess(db, "Review retry");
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
    const reviewerStatus = options.reviewer ?? "paused";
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
        status: reviewerStatus,
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", model: "test-model" },
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: options.maxConcurrentRuns ?? 1 } },
      },
    ]);
    const executionPolicy = options.reviewStage === false
      ? null
      : {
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
    const passNative = async (companyId: string) => {
      const result = await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
      await heartbeat.drainActiveRunExecutions();
      return result;
    };
    return { heartbeat, startedRunIds, passNative };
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

  function startedReviewRunIds(
    wakes: Awaited<ReturnType<typeof reviewerWakes>>,
  ) {
    return new Set(
      wakes
        .filter((wake) => wake.reason === "execution_review_requested")
        .map((wake) => wake.runId)
        .filter((runId): runId is string => Boolean(runId)),
    );
  }

  it("retries once when the reviewer resumes before the requeue deadline", async () => {
    const start = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const f = await seedReviewTask({ reviewer: "paused" });
    await finishNativeDone(f);
    const [afterFinish] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(afterFinish).toMatchObject({ status: "in_review", assigneeAgentId: f.reviewerId });

    const probe = makeHeartbeatProbe();
    await probe.passNative(f.companyId);
    expect(probe.startedRunIds).toEqual([]);

    vi.setSystemTime(start + 10_000);
    await ctx.db.update(agents).set({ status: "active" }).where(eq(agents.id, f.reviewerId));
    vi.setSystemTime(start + 45_000);
    await probe.passNative(f.companyId);
    await probe.passNative(f.companyId); // a second pass must not start a second run
    await probe.heartbeat.drainActiveRunExecutions();

    const runs = await reviewerRuns(f.companyId, f.reviewerId);
    const wakes = await reviewerWakes(f.companyId, f.reviewerId);
    expect(runs).toHaveLength(1);
    expect(probe.startedRunIds).toEqual([runs[0]!.id]);
    expect(startedReviewRunIds(wakes)).toEqual(new Set([runs[0]!.id]));
    const [task] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task).toMatchObject({ status: "in_review", assigneeAgentId: f.reviewerId });
  });

  it("retries once when the reviewer resumes minutes after the requeue deadline", async () => {
    const start = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const f = await seedReviewTask({ reviewer: "paused" });
    await finishNativeDone(f);

    const probe = makeHeartbeatProbe();
    await probe.passNative(f.companyId);
    // Past the first 30 s deadline the reviewer is still paused. The skip is
    // still only because it is not invokable, so the review stays owed.
    vi.setSystemTime(start + 45_000);
    await probe.passNative(f.companyId);
    vi.setSystemTime(start + 90_000);
    await probe.passNative(f.companyId);
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toHaveLength(0);
    expect(probe.startedRunIds).toEqual([]);

    await ctx.db.update(agents).set({ status: "active" }).where(eq(agents.id, f.reviewerId));
    vi.setSystemTime(start + 5 * 60_000);
    // Stranded-work recovery must not start a competing reviewer.
    await probe.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toHaveLength(0);
    await probe.passNative(f.companyId);
    await probe.passNative(f.companyId);
    await probe.heartbeat.drainActiveRunExecutions();

    const runs = await reviewerRuns(f.companyId, f.reviewerId);
    const wakes = await reviewerWakes(f.companyId, f.reviewerId);
    expect(runs).toHaveLength(1);
    expect(probe.startedRunIds).toEqual([runs[0]!.id]);
    expect(startedReviewRunIds(wakes)).toEqual(new Set([runs[0]!.id]));
    const [task] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task).toMatchObject({ status: "in_review", assigneeAgentId: f.reviewerId });
  });

  it("leaves a durable pending review wake after a board PATCH to done starts a paused reviewer stage", async () => {
    const start = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const f = await seedReviewTask({ reviewer: "paused" });
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    const response = await request(app)
      .patch(`/api/issues/${f.issueId}`)
      .send({ status: "done" })
      .expect(200);
    expect(response.body.status).toBe("in_review");
    const [afterPatch] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(afterPatch).toMatchObject({ status: "in_review", assigneeAgentId: f.reviewerId });

    // The route queues its stage wake off the response path.
    const receipt = await vi.waitFor(async () => {
      const wakes = await reviewerWakes(f.companyId, f.reviewerId);
      const pending = wakes.filter(wake => wake.reason === "execution_review_requested" && wake.runId === null
        && wake.status === "deferred_issue_execution");
      expect(pending).toHaveLength(1);
      return pending[0]!;
    }, { timeout: 5_000 });
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toHaveLength(0);

    await ctx.db.update(agents).set({ status: "active" }).where(eq(agents.id, f.reviewerId));
    vi.setSystemTime(start + 45_000);
    const probe = makeHeartbeatProbe();
    await probe.heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId: f.issueId });
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toHaveLength(0);
    await probe.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await probe.heartbeat.drainActiveRunExecutions();
    await probe.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await probe.heartbeat.drainActiveRunExecutions();

    const runs = await reviewerRuns(f.companyId, f.reviewerId);
    const afterWakes = await reviewerWakes(f.companyId, f.reviewerId);
    expect(runs).toHaveLength(1);
    expect(probe.startedRunIds).toEqual([runs[0]!.id]);
    expect(startedReviewRunIds(afterWakes)).toEqual(new Set([runs[0]!.id]));
    expect(afterWakes.filter(wake => wake.reason === "execution_review_requested")).toMatchObject([
      { id: receipt.id, runId: runs[0]!.id },
    ]);
    expect(runs[0]!.wakeupRequestId).toBe(receipt.id);
    const [task] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task).toMatchObject({ status: "in_review", assigneeAgentId: f.reviewerId });
  });

  it.each(["native", "board"])("does not revive a %s review the board put back in backlog during the pause", async via => {
    const start = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const f = await seedReviewTask();
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    const probe = makeHeartbeatProbe();
    if (via === "native") {
      await finishNativeDone(f);
      await probe.passNative(f.companyId);
    } else {
      await request(app).patch(`/api/issues/${f.issueId}`).send({ status: "done" }).expect(200);
      await vi.waitFor(async () => expect(await reviewerWakes(f.companyId, f.reviewerId)).toHaveLength(1), { timeout: 5_000 });
    }
    const parked = await request(app).patch(`/api/issues/${f.issueId}`).send({ status: "backlog" }).expect(200);
    expect(parked.body).toMatchObject({ status: "backlog", assigneeAgentId: f.reviewerId });
    await ctx.db.update(agents).set({ status: "active" }).where(eq(agents.id, f.reviewerId));
    vi.setSystemTime(start + 45_000);
    await probe.passNative(f.companyId);
    await probe.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await probe.heartbeat.drainActiveRunExecutions();
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toHaveLength(0);
    const pending = (await reviewerWakes(f.companyId, f.reviewerId)).filter(wake =>
      wake.reason === "execution_review_requested" && ["queued", "claimed", "deferred_issue_execution"].includes(wake.status));
    expect(pending).toEqual([]);
  });

  it("retires a paused native review of a withdrawn attempt and starts only its replacement after Resume", async () => {
    const start = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const f = await seedReviewTask({ reviewer: "paused" });
    const app = routeApp(ctx.db, f.actor, issueRoutes);
    const probe = makeHeartbeatProbe();
    await finishNativeDone(f);
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toHaveLength(0);
    const [beforeWithdraw] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    const attemptA = beforeWithdraw!.executionState!.currentStageAttemptId!;
    expect(attemptA).toBeTruthy();

    // Withdraw to the worker, then resubmit into the same stage and reviewer.
    const withdrawn = await request(app).patch(`/api/issues/${f.issueId}`)
      .send({ status: "todo", assigneeAgentId: f.workerId }).expect(200);
    expect(withdrawn.body.executionState).toBeNull();
    const resubmitted = await request(app).patch(`/api/issues/${f.issueId}`).send({ status: "done" }).expect(200);
    expect(resubmitted.body.status).toBe("in_review");
    expect(resubmitted.body.executionState).toMatchObject({
      status: "pending", currentStageId: f.stageId, currentParticipant: { type: "agent", agentId: f.reviewerId },
    });
    const attemptB = resubmitted.body.executionState.currentStageAttemptId;
    expect(attemptB).toBeTruthy();
    expect(attemptB).not.toBe(attemptA);
    await vi.waitFor(async () => expect((await reviewerWakes(f.companyId, f.reviewerId)).some(wake =>
      wake.reason === "execution_review_requested" && wake.requestedByActorType === "user"
      && wake.status === "deferred_issue_execution"
      && (wake.payload?.executionStage as { stageAttemptId?: string })?.stageAttemptId === attemptB)).toBe(true), { timeout: 5_000 });

    await ctx.db.update(agents).set({ status: "active" }).where(eq(agents.id, f.reviewerId));
    vi.setSystemTime(start + 45_000);
    await probe.passNative(f.companyId);
    await probe.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await probe.heartbeat.drainActiveRunExecutions();
    await probe.passNative(f.companyId);
    await probe.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await probe.heartbeat.drainActiveRunExecutions();

    const runs = await reviewerRuns(f.companyId, f.reviewerId);
    expect(runs).toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.executionStage).toMatchObject({ stageId: f.stageId, stageAttemptId: attemptB });
    expect(runs.some(run => (run.contextSnapshot?.executionStage as { stageAttemptId?: string } | undefined)?.stageAttemptId === attemptA)).toBe(false);
    const wakes = await reviewerWakes(f.companyId, f.reviewerId);
    const oldIntent = wakes.find(wake => wake.reason === "execution_review_requested"
      && wake.requestedByActorId === "native-status-committer");
    expect(oldIntent).toBeTruthy();
    expect(oldIntent!.runId).toBeNull();
    expect(["queued", "claimed", "deferred_issue_execution"]).not.toContain(oldIntent!.status);
    // A later pass must not start the replacement again.
    await probe.passNative(f.companyId);
    await probe.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await probe.heartbeat.drainActiveRunExecutions();
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toHaveLength(1);
  });

  it("retires a paused native review even when the withdrawal wake run is claimed during resubmit", async () => {
    // The withdrawal PATCH queues a wake run for the outgoing worker. If that
    // run is still queued when the next PATCH asks to reassign the task to the
    // reviewer, the reassignment must wait for the stop rather than fail on the
    // worker's concurrent claim from queued to running.
    for (const delay of [4, 8, 12, 16, 20, 24, 28, 32, 36, 40, 44, 48]) {
      const start = Date.now();
      vi.useFakeTimers({ toFake: ["Date"], now: start });
      const f = await seedReviewTask({ reviewer: "paused" });
      const app = routeApp(ctx.db, f.actor, issueRoutes);
      await finishNativeDone(f);
      const withdrawn = await request(app).patch(`/api/issues/${f.issueId}`)
        .send({ status: "todo", assigneeAgentId: f.workerId });
      expect({ delay, status: withdrawn.status }).toMatchObject({ status: 200 });
      await new Promise(resolve => setTimeout(resolve, delay));
      const resubmitted = await request(app).patch(`/api/issues/${f.issueId}`).send({ status: "done" });
      expect({
        delay,
        status: resubmitted.status,
        error: resubmitted.body?.error,
        code: resubmitted.body?.code,
      }).toMatchObject({ status: 200 });
      expect(resubmitted.body).toMatchObject({ status: "in_review", assigneeAgentId: f.reviewerId });
      vi.useRealTimers();
    }
  });

  it("still gives no run to a terminated or deleted reviewer participant", async () => {
    const start = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const f = await seedReviewTask({ reviewer: "terminated" });
    await finishNativeDone(f);
    const probe = makeHeartbeatProbe();
    await probe.passNative(f.companyId);
    vi.setSystemTime(start + 45_000);
    await probe.passNative(f.companyId);
    await probe.passNative(f.companyId);
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toHaveLength(0);
    expect(probe.startedRunIds).toEqual([]);

    vi.setSystemTime(start + 120_000);
    const g = await seedReviewTask({ reviewer: "paused" });
    await finishNativeDone(g);
    await probe.passNative(g.companyId);
    await probe.passNative(g.companyId);
    await ctx.db.update(agents).set({
      status: "terminated",
      lifecycleState: "terminated",
    }).where(eq(agents.id, g.reviewerId));
    await createAgentLifecycle(ctx.db).purgeAgent(g.reviewerId);
    await probe.passNative(g.companyId);
    vi.setSystemTime(start + 180_000);
    await probe.passNative(g.companyId);
    expect(await reviewerRuns(g.companyId, g.reviewerId)).toHaveLength(0);
    expect(probe.startedRunIds).toEqual([]);
  });

  it("queues one review run for a reviewer at its slot cap and starts it once when a slot frees", async () => {
    const start = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const f = await seedReviewTask({ reviewer: "active", maxConcurrentRuns: 1 });
    const [occupied] = await ctx.db.insert(heartbeatRuns).values({
      companyId: f.companyId,
      agentId: f.reviewerId,
      status: "running",
      startedAt: new Date(),
      contextSnapshot: {},
    }).returning();
    await finishNativeDone(f);
    const probe = makeHeartbeatProbe();
    await probe.passNative(f.companyId);
    await probe.heartbeat.drainActiveRunExecutions();

    const runsWhileCapped = await reviewerRuns(f.companyId, f.reviewerId);
    const queued = runsWhileCapped.filter((run) => run.id !== occupied!.id);
    expect(queued).toHaveLength(1);
    expect(queued[0]!.status).toBe("queued");
    expect(probe.startedRunIds).toEqual([]);

    await ctx.db.update(heartbeatRuns).set({
      status: "succeeded",
      finishedAt: new Date(),
    }).where(eq(heartbeatRuns.id, occupied!.id));
    await probe.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.reviewerId);
    await probe.heartbeat.drainActiveRunExecutions();

    expect(probe.startedRunIds).toEqual([queued[0]!.id]);
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toHaveLength(2);
  });

  it("wakes no one when the task has no configured review stage", async () => {
    const start = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const f = await seedReviewTask({ reviewer: "paused", reviewStage: false });
    await finishNativeDone(f);
    const [task] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task?.status).toBe("done");
    const probe = makeHeartbeatProbe();
    await probe.passNative(f.companyId);
    vi.setSystemTime(start + 45_000);
    await probe.passNative(f.companyId);
    expect(await reviewerWakes(f.companyId, f.reviewerId)).toEqual([]);
    expect(await reviewerRuns(f.companyId, f.reviewerId)).toEqual([]);
    expect(probe.startedRunIds).toEqual([]);
  });

  it("keeps a worker from closing its own task while the configured review stage is open", async () => {
    const start = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now: start });
    const f = await seedReviewTask({ reviewer: "paused" });
    await finishNativeDone(f);
    const [task] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task).toMatchObject({ status: "in_review", assigneeAgentId: f.reviewerId });
    expect(task?.status).not.toBe("done");
  });
});
