import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { agentWakeupRequests, agents, companies, companyMemberships, issueRelations, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("a task summary after its dependency is cancelled", () => {
  const h = createAttentionServiceHarness();

  async function seedBoardCompany() {
    const company = await h.seedCompany("SAC");
    await h.db.update(agents).set({ status: "idle", errorReason: null }).where(eq(agents.id, company.errorAgentId));
    // The waiting task's agent is paused. An agent at work would be told of the cancellation first, and a person only after it.
    await h.db.update(agents).set({ status: "paused", pauseReason: "manual" }).where(eq(agents.id, company.workerId));
    await h.db.insert(companyMemberships).values({
      companyId: company.companyId,
      principalType: "user",
      principalId: "board-user",
      status: "active",
      membershipRole: "admin",
    });
    await h.db.update(companies).set({ defaultDecisionOwnerUserId: "board-user" }).where(eq(companies.id, company.companyId));
    return company;
  }

  function blockerState(attention: Record<string, unknown> | null | undefined) {
    expect(attention).toBeTruthy();
    return {
      state: attention!.state,
      reason: attention!.reason ?? null,
      unresolvedBlockerCount: attention!.unresolvedBlockerCount,
      coveredBlockerCount: attention!.coveredBlockerCount,
      stalledBlockerCount: attention!.stalledBlockerCount,
      attentionBlockerCount: attention!.attentionBlockerCount,
      sampleBlockerIdentifier: attention!.sampleBlockerIdentifier ?? null,
      sampleStalledBlockerIdentifier: attention!.sampleStalledBlockerIdentifier ?? null,
    };
  }

  it("the first task summary after a dependency is cancelled matches the task detail", async () => {
    const { companyId, workerId, reviewerId } = await seedBoardCompany();
    const issueId = await h.insertIssue({
      companyId,
      identifier: "SAC-1",
      title: "Waiting on the dependency",
      status: "blocked",
      assigneeAgentId: workerId,
    });
    const dependencyId = await h.insertIssue({
      companyId,
      identifier: "SAC-2",
      title: "Cancelled dependency",
      status: "backlog",
      assigneeAgentId: reviewerId,
    });
    await h.db.insert(issueRelations).values({
      companyId,
      issueId: dependencyId,
      relatedIssueId: issueId,
      type: "blocks",
    });
    await h.db.update(issues).set({
      status: "blocked",
      blockedTransitionAt: new Date(),
      unblockDescriptor: { owner: { agentId: reviewerId }, action: "Finish the dependency" },
    }).where(eq(issues.id, issueId));

    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = {
        type: "board",
        source: "session",
        userId: "board-user",
        companyIds: [companyId],
        isInstanceAdmin: false,
        memberships: [{ companyId, membershipRole: "admin", status: "active" }],
      };
      next();
    });
    const storage = createStorageService(createLocalDiskStorageProvider(join(tmpdir(), `summary-after-cancel-${companyId}`)));
    app.use("/api", issueRoutes(h.db, storage), attentionRoutes(h.db));
    app.use(errorHandler);
    const http = request(app);

    const cancelled = await http.patch(`/api/issues/${dependencyId}`).send({ status: "cancelled" });
    expect(cancelled.status).toBe(200);
    expect(cancelled.body).toMatchObject({ id: dependencyId, status: "cancelled" });

    // Cancelling a task from backlog queues an issue_status_changed wake for its
    // assignee after the route responds. Hold that real queued wake at a row
    // lock so the first summary reads the same transient state a person sees
    // right after the cancellation.
    const acquireDeadline = Date.now() + 5_000;
    let releaseWake!: () => void;
    const releaseWakeGate = new Promise<void>((resolve) => {
      releaseWake = resolve;
    });
    let resolveWakeId!: (id: string) => void;
    let rejectWakeId!: (error: unknown) => void;
    const wakeLocked = new Promise<string>((resolve, reject) => {
      resolveWakeId = resolve;
      rejectWakeId = reject;
    });
    const lockTx = h.db.transaction(async (tx) => {
      let wakeId: string | null = null;
      while (Date.now() < acquireDeadline) {
        const [row] = await tx
          .select({ id: agentWakeupRequests.id })
          .from(agentWakeupRequests)
          .where(and(
            eq(agentWakeupRequests.companyId, companyId),
            sql`${agentWakeupRequests.payload} ->> 'issueId' = ${dependencyId}`,
            eq(agentWakeupRequests.status, "queued"),
          ))
          .limit(1)
          .for("update", { skipLocked: true });
        if (row) {
          wakeId = row.id;
          break;
        }
        await new Promise((resolve) => setTimeout(resolve, 5));
      }
      if (!wakeId) throw new Error("Timed out waiting for the cancellation wake to queue");
      resolveWakeId(wakeId);
      await releaseWakeGate;
      return wakeId;
    });
    lockTx.catch((error) => rejectWakeId(error));

    let summaryAttention: Record<string, unknown> | null | undefined;
    let wakeId: string;
    try {
      wakeId = await wakeLocked;
      const summary = await http.get(`/api/companies/${companyId}/issues/summaries`).query({ ids: issueId });
      expect(summary.status).toBe(200);
      summaryAttention = summary.body[0]?.blockerAttention;
    } finally {
      releaseWake();
      await lockTx.catch(() => {});
    }

    const settleDeadline = Date.now() + 5_000;
    let settledWakeStatus: string | null = null;
    while (Date.now() < settleDeadline) {
      const [row] = await h.db
        .select({ status: agentWakeupRequests.status })
        .from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.id, wakeId!));
      settledWakeStatus = row?.status ?? null;
      if (settledWakeStatus && settledWakeStatus !== "queued") break;
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    expect(settledWakeStatus).toBe("skipped");

    const detail = await http.get(`/api/issues/${issueId}`);
    expect(detail.status).toBe(200);
    const detailState = blockerState(detail.body.blockerAttention);
    expect(detailState).toMatchObject({
      state: "needs_attention",
      reason: "attention_required",
      unresolvedBlockerCount: 1,
      coveredBlockerCount: 0,
      attentionBlockerCount: 1,
      sampleBlockerIdentifier: "SAC-2",
    });
    expect.soft(blockerState(summaryAttention)).toEqual(detailState);

    // CONTROL: after a later write on the dependent task, both reads agree.
    const write = await http.patch(`/api/issues/${issueId}`).send({ priority: "high" });
    expect(write.status).toBe(200);
    const [controlSummary, controlDetail] = await Promise.all([
      http.get(`/api/companies/${companyId}/issues/summaries`).query({ ids: issueId }),
      http.get(`/api/issues/${issueId}`),
    ]);
    expect(controlSummary.status).toBe(200);
    expect(controlDetail.status).toBe(200);
    expect(blockerState(controlSummary.body[0]?.blockerAttention)).toEqual(
      blockerState(controlDetail.body.blockerAttention),
    );

    await heartbeatService(h.db).drainActiveRunExecutions();
  });
});
