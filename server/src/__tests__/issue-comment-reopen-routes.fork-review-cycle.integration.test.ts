// test-budget:allow-standalone-db: the regression crosses the comment route, the locked write and a fresh read by completion.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { expect, it } from "vitest";
import { agents, authUsers, companyMemberships, heartbeatRuns, issueExecutionDecisions, issues } from "@paperclipai/db";
import { errorHandler } from "../middleware/error-handler.js";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { issueRoutes } from "../routes/issues.js";
import { applyIssueExecutionPolicyTransition, completionReviewStageEntry, normalizeIssueExecutionPolicy } from "../services/issue-execution-policy.js";
import { issueService } from "../services/issues.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";

describeAttentionEmbeddedPostgres("review after reopening finished work", () => {
  const h = createAttentionServiceHarness();

  async function fixture({ status = "done", asAgent = false, reviewed = true } = {}) {
    const { companyId, workerId } = await h.seedCompany();
    const userId = randomUUID(), reviewerId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await h.db.insert(authUsers).values([userId, reviewerId].map(id => ({ id, name: id, email: `${id}@example.invalid`,
      createdAt: new Date(), updatedAt: new Date() })));
    const owner = { companyId, status: "active", membershipRole: "owner" };
    await h.db.insert(companyMemberships).values([
      { ...owner, principalType: "user", principalId: userId },
      { companyId, principalType: "user", principalId: reviewerId, status: "active", membershipRole: "member" },
      { companyId, principalType: "agent", principalId: workerId, status: "active", membershipRole: "member" },
    ]);
    await h.db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } })
      .where(eq(agents.id, workerId));
    const policy = normalizeIssueExecutionPolicy({ stages: [
      { type: "review", participants: [{ type: "user", userId: reviewerId }] },
      { type: "approval", participants: [{ type: "user", userId }] },
    ] })!;
    const decisions = policy.stages.map(stage => ({ id: randomUUID(), companyId, issueId, stageId: stage.id,
      stageType: stage.type, actorUserId: stage.participants[0]!.userId, outcome: "approved", body: "First version looks good." }));
    const approved = {
      status: "completed", currentStageId: null, currentStageIndex: null, currentStageType: null, currentParticipant: null,
      returnAssignee: { type: "agent", agentId: workerId }, completedStageIds: decisions.map(d => d.stageId),
      lastDecisionId: decisions[1]!.id, lastDecisionOutcome: "approved",
    };
    await h.db.insert(issues).values({ id: issueId, companyId, identifier: "ATN-1", title: "Revise report", status,
      assigneeAgentId: workerId, responsibleUserId: userId, completedAt: status === "done" ? new Date() : null,
      ...(reviewed && { executionPolicy: { ...policy }, executionState: approved }) });
    if (reviewed) await h.db.insert(issueExecutionDecisions).values(decisions);
    if (asAgent) await h.db.insert(heartbeatRuns).values({ id: runId, companyId, issueId, agentId: workerId,
      invocationSource: "assignment", status: "running", startedAt: new Date(), responsibleUserId: userId, contextSnapshot: { issueId } });
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = asAgent
        ? { type: "agent", source: "agent_jwt", companyId, agentId: workerId, runId,
            onBehalfOfUserId: userId, onBehalfOfMemberships: [owner] }
        : { type: "board", source: "session", userId, companyIds: [companyId], memberships: [owner] };
      next();
    });
    app.use("/api", issueRoutes(h.db, {} as Parameters<typeof issueRoutes>[1]), headlessQueuesEventsRoutes(h.db));
    app.use(errorHandler);
    const read = async () => (await h.db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    const url = `/api/issues/${issueId}`;
    const comment = (resume = false) => request(app).post(`${url}/comments`)
      .send({ body: "Please revise the totals.", ...(resume && { resume }) }).expect(201);
    return { app, url, comment, read, issueId, workerId, reviewerId, policy, approved };
  }

  it.each(["person", "agent", "implicit", "PATCH", "checkout", "headless"])("starts again at the first reviewer: %s", async way => {
    const { app, url, comment, read, issueId, workerId, reviewerId, policy, approved } = await fixture({ asAgent: way === "agent" });
    // A malformed fixture would already demand review and give a false green.
    expect(completionReviewStageEntry(await read(), workerId)).toEqual({ kind: "none" });
    if (way === "agent") {
      await request(app).post(`${url}/comments`).send({ body: "Filed the report." }).expect(201);
      expect(await read()).toMatchObject({ status: "done", executionState: approved });
    }
    if (way === "PATCH") await request(app).patch(url).send({ comment: "Revise the totals.", resume: true }).expect(200);
    else if (way === "checkout") await issueService(h.db).checkout(issueId, workerId, ["done"], null);
    else if (way === "headless") await request(app).post(`${url}/reopen`).send({}).expect(200);
    else await comment(way !== "implicit");

    const saved = await read();
    expect(saved).toMatchObject({ status: way === "checkout" ? "in_progress" : "todo", executionPolicy: policy, assigneeAgentId: workerId });
    const entry = completionReviewStageEntry(saved, workerId);
    expect(entry).toMatchObject({ kind: "starts", patch: { status: "in_review", assigneeUserId: reviewerId },
      state: { currentStageId: policy.stages[0]!.id, completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null } });
    expect(saved.executionState).toBeNull();
    if (entry.kind !== "starts") throw new Error("Missing review handoff");
    const next = applyIssueExecutionPolicyTransition({
      issue: { status: "in_review", assigneeUserId: reviewerId, executionState: entry.state }, policy,
      requestedStatus: "done", requestedAssigneePatch: {}, actor: { userId: reviewerId }, commentBody: "Checked the new totals.",
    });
    expect(next.patch).toMatchObject({ status: "in_review", executionState: { currentStageId: policy.stages[1]!.id } });
    const history = await h.db.select().from(issueExecutionDecisions).where(eq(issueExecutionDecisions.issueId, issueId));
    expect(history.map(d => d.stageId).sort()).toEqual([...approved.completedStageIds].sort());
    expect(history).toContainEqual(expect.objectContaining({ id: approved.lastDecisionId, outcome: "approved" }));
  });

  it("keeps an approval before the task is finished", async () => {
    const { comment, read, approved, workerId } = await fixture({ status: "in_progress" });
    await comment();
    const saved = await read();
    expect(saved).toMatchObject({ status: "in_progress", executionState: approved });
    expect(completionReviewStageEntry(saved, workerId)).toEqual({ kind: "none" });
  });

  it("keeps monitor history when reopening cancelled work", async () => {
    const { read, issueId, approved, workerId } = await fixture();
    const monitor = { status: "cleared", clearReason: "done", clearedAt: new Date().toISOString(),
      nextCheckAt: null, lastTriggeredAt: null, attemptCount: 1, notes: "Check totals", scheduledBy: "board" };
    const service = issueService(h.db);
    await service.update(issueId, { status: "cancelled", executionState: { ...approved, monitor } });
    await service.update(issueId, { status: "todo" });
    const saved = await read();
    expect(saved.executionState).toMatchObject({ status: "idle", completedStageIds: [], lastDecisionId: null, monitor });
    expect(completionReviewStageEntry(saved, workerId).kind).toBe("starts");
  });

  it("leaves a task without review free to finish", async () => {
    const { comment, read, workerId } = await fixture({ reviewed: false });
    await comment(true);
    const saved = await read();
    expect(saved).toMatchObject({ status: "todo", executionPolicy: null, executionState: null });
    expect(completionReviewStageEntry(saved, workerId)).toEqual({ kind: "none" });
  });
});
