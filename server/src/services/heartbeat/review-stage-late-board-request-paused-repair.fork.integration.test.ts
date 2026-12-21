import { randomUUID } from "node:crypto";
import { and, eq, inArray } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import {
  routeApp,
  seedCompanyWithBoardAccess,
  useEmbeddedPostgres,
} from "../../__tests__/helpers/route-test-harness.js";
import { issueRoutes } from "../../routes/issues.js";
import { heartbeatService } from "../heartbeat.js";

// A board PATCH starts a review stage whose wake is skipped before delivery.
// Recovery repairs the missing start once while the reviewer is invokable and
// records its one-time key for that stage attempt. The reviewer is then paused,
// and a late original board review request is saved for later. Resume must
// start the pending review once, not twice.
describe("late board review request saved during a pause after missed-review repair (fork)", () => {
  const ctx = useEmbeddedPostgres("paperclip-review-late-board-paused");

  async function seedReviewTask() {
    const db = ctx.db;
    const seeded = await seedCompanyWithBoardAccess(db, "Late board review");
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
        status: "active",
        adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex", model: "test-model" },
        runtimeConfig: { heartbeat: { wakeOnDemand: false, maxConcurrentRuns: 1 } },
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

  it("starts the pending review once on Resume when the late board request was saved during the pause", async () => {
    const f = await seedReviewTask();
    const app = routeApp(ctx.db, f.actor, issueRoutes);

    // The board starts the review while its wake cannot be delivered yet.
    await request(app).patch(`/api/issues/${f.issueId}`).send({ status: "done" }).expect(200);
    const skipped = await vi.waitFor(async () => {
      const wakes = await reviewerWakes(f.companyId, f.reviewerId);
      expect(wakes).toHaveLength(1);
      expect(wakes[0]!.status).toBe("skipped");
      return wakes[0]!;
    }, { timeout: 5_000 });
    const [pending] = await ctx.db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(pending?.status).toBe("in_review");
    expect(pending?.executionState).toMatchObject({
      status: "pending",
      currentStageId: f.stageId,
      currentParticipant: { type: "agent", agentId: f.reviewerId },
    });

    // The missed-review repair runs while the reviewer is invokable and
    // records its one-time key for this attempt.
    await ctx.db.update(agents).set({
      runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
    }).where(eq(agents.id, f.reviewerId));
    const probe = makeHeartbeatProbe();
    await probe.heartbeat.reconcileStrandedAssignedIssues({
      companyId: f.companyId,
      issueId: f.issueId,
    });
    const repairWake = (await reviewerWakes(f.companyId, f.reviewerId)).find(wake =>
      wake.reason === "execution_review_requested" && wake.source === "automation");
    expect(repairWake).toBeTruthy();

    // Pause the reviewer, then the late original board request arrives and is
    // saved as a deferred receipt for the same pending attempt.
    await ctx.db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.reviewerId));
    const executionStage = (skipped.payload as Record<string, unknown>).executionStage;
    await probe.heartbeat.wakeup(f.reviewerId, {
      source: "assignment",
      triggerDetail: "system",
      reason: "execution_review_requested",
      payload: { issueId: f.issueId, mutation: "update", executionStage },
      requestedByActorType: "user",
      requestedByActorId: f.userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.execution_stage", executionStage },
    }).catch(() => {
      // A saved refusal is the durable deferred receipt verified below.
    });
    const savedBoardWake = await vi.waitFor(async () => {
      const wakes = await reviewerWakes(f.companyId, f.reviewerId);
      const found = wakes.find(wake => wake.source === "assignment"
        && wake.requestedByActorType === "user"
        && wake.reason === "execution_review_requested");
      if (!found) throw new Error("waiting for saved board review request");
      expect(found.id).not.toBe(repairWake!.id);
      expect(found.status).toBe("deferred_issue_execution");
      expect(found.runId).toBeNull();
      return found;
    }, { timeout: 5_000 });

    // Resume the reviewer and let both the repair wake and the saved board
    // request through normal admission.
    await ctx.db.update(agents).set({ status: "active" }).where(eq(agents.id, f.reviewerId));
    await probe.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await probe.heartbeat.resumeQueuedRunsForAgent(f.companyId, f.reviewerId);
    await probe.heartbeat.drainActiveRunExecutions();
    await probe.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await probe.heartbeat.drainActiveRunExecutions();

    const runs = await reviewerRuns(f.companyId, f.reviewerId);
    expect(probe.startedRunIds).toHaveLength(1);
    expect(runs).toHaveLength(1);
    // savedBoardWake is the row read before Resume; read it again to see its state now.
    const savedAfter = (await reviewerWakes(f.companyId, f.reviewerId)).find(wake => wake.id === savedBoardWake.id);
    expect(savedAfter).toBeDefined();
    expect(savedAfter!.status).not.toBe("deferred_issue_execution");
  });
});
