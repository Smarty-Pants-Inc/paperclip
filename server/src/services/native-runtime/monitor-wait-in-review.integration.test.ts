import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  approvals,
  authUsers,
  issueApprovals,
  completionContracts,
  createDb,
  heartbeatRuns,
  issueThreadInteractions,
  issues,
  nativeRunFinalizations,
  statusDecisions,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { routeApp, seedCompanyWithBoardAccess } from "../../__tests__/helpers/route-test-harness.js";
import { attentionRoutes } from "../../routes/attention.js";
import { issueRoutes } from "../../routes/issues.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { resolveIssueReviewRequester } from "../issue-review-policy.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { nativeCompletionFeedback } from "./native-completion-feedback.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import type { PrpStructuredRunResult, PrpTerminalState } from "../../vendor/paperclip-runner/index.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;
if (!embeddedPostgresSupport.supported) {
  console.warn(`Skipping embedded Postgres native monitor-review tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`);
}

describeEmbeddedPostgres("native monitor wait on an in_review task without pending governance", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-monitor-review-");
    db = createDb(temporary.connectionString);
  });
  afterAll(async () => { await temporary?.cleanup(); });

  async function fixture(origin: "worker" | "board" | "reentered" | "reassigned" | "unknown" = "worker") {
    const { companyId, userId, actor } = await seedCompanyWithBoardAccess(db, "Monitor review");
    const board = request(routeApp(db, actor, issueRoutes, attentionRoutes));
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    const contractId = randomUUID();
    const sourceInstanceId = randomUUID();
    const contractSha = randomUUID();
    const originalAgentId = origin === "reassigned" ? randomUUID() : agentId;
    for (const id of new Set([agentId, originalAgentId])) {
      await db.insert(agents).values({ id, companyId, name: id === agentId ? "Worker" : "Previous worker",
        adapterType: "paperclip_runner", status: "active", runtimeConfig: { heartbeat: { wakeOnDemand: false } } });
    }
    await db.insert(issues).values({
      id: issueId, companyId, title: "Wait on a monitor while in review", status: origin === "unknown" ? "in_review" : "in_progress",
      assigneeAgentId: originalAgentId, responsibleUserId: userId, workMode: "standard",
    });
    await db.insert(completionContracts).values({
      id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "result-worker-v1",
      risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "test", objective: "Wait for checks", criteria: [] },
      canonicalSha256: contractSha, createdByActorType: "system", createdByActorId: "test",
    });
    if (origin === "worker" || origin === "reentered" || origin === "reassigned") {
      const prior = randomUUID();
      await db.insert(heartbeatRuns).values({ id: prior, companyId, agentId: originalAgentId, runtimeMode: "native", status: "running",
        nativeIssueId: issueId, nativeSessionId: prior, runnerInstanceId: sourceInstanceId,
        completionContractId: contractId, completionContractSha256: contractSha, contextSnapshot: { issueId } });
      await db.update(issues).set({ executionRunId: prior }).where(eq(issues.id, issueId));
      const port = new PaperclipControlPlanePort(db, {
        companyId, issueId, runId: prior, agentId: originalAgentId, sessionId: prior, completionContractId: contractId,
        completionContractSha256: contractSha, sourceInstanceId, controlPlaneSourceInstanceId: "monitor-review-test",
      });
      await port.completeRun({ result: {
        schema: "paperclip.run_result.v1", reportedWorkDisposition: "needs_review", summary: "Review the first draft.",
        completionClaim: { contractRevision: "test", objectiveSatisfied: false, criteria: [], remainingWork: [] },
        attentionRequests: [{ kind: "review", ownerClass: "human", summary: "Check the draft." }],
        evidence: [], verification: [], artifacts: [],
      }, terminal: { schema: "paperclip.prp.terminal.v1", turnTerminalState: "completed", runTerminalState: "succeeded",
        reportedWorkDisposition: "needs_review" }, callerResultId: `${prior}:result` });
      expect((await finalizeNativeRun({ db, runId: prior, workspaceFinalizeStatus: "succeeded", projectRunStatus: true })).phase).toBe("committed");
      const [card] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.sourceRunId, prior));
      expect(card).toMatchObject({ status: "pending", kind: "request_confirmation" });
      await board.post(`/api/companies/${companyId}/attention/issue_thread_interaction/${card!.id}/close`)
        .send({ mode: "withdraw", reason: "No more review needed" }).expect(200);
      const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, prior));
      expect(decision).toMatchObject({ applicationState: "applied", fromStatus: "in_progress", toStatus: "in_review" });
      if (origin === "reentered") await board.patch(`/api/issues/${issueId}`).send({ status: "in_progress" }).expect(200);
      if (origin === "reassigned") await board.patch(`/api/issues/${issueId}`).send({ assigneeAgentId: agentId }).expect(200);
    }
    if (origin === "board" || origin === "reentered") {
      await board.patch(`/api/issues/${issueId}`).send({ status: "in_review" }).expect(200);
    }
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, runtimeMode: "native", status: "running",
      nativeIssueId: issueId, nativeSessionId: runId, runnerInstanceId: sourceInstanceId,
      completionContractId: contractId, completionContractSha256: contractSha,
      contextSnapshot: { issueId },
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));

    const binding = { companyId, agentId, issueId, runId };
    const authority = new PaperclipRunnerToolAuthority(db, binding);
    const nextCheckAt = new Date(Date.now() + 60_000).toISOString();
    await authority.execute({
      tool: "set_task_monitor", callId: randomUUID(),
      arguments: { idempotencyKey: randomUUID(), monitor: { nextCheckAt, notes: "Wait for the next check" } },
    });
    const read = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    expect(await read()).toMatchObject({ status: "in_review", monitorNextCheckAt: new Date(nextCheckAt) });

    const result: PrpStructuredRunResult = {
      schema: "paperclip.run_result.v1",
      reportedWorkDisposition: "yielded",
      summary: "Waiting for the scheduled check.",
      completionClaim: {
        contractRevision: "test",
        objectiveSatisfied: false,
        criteria: [],
        remainingWork: [{ description: "Wait for the scheduled check", blocksCompletion: true }],
      },
      continuation: { kind: "monitor", summary: "Wait for the scheduled check", idempotencyKey: `wait:${issueId}` },
      evidence: [], verification: [], attentionRequests: [], artifacts: [],
    };
    const terminal: PrpTerminalState = {
      schema: "paperclip.prp.terminal.v1",
      turnTerminalState: "completed",
      runTerminalState: "succeeded",
      reportedWorkDisposition: "yielded",
    };
    const finish = async (id: string = runId) => {
      await nativeCompletionFeedback(db, id, result);
      const port = new PaperclipControlPlanePort(db, {
        companyId, issueId, runId: id, agentId, sessionId: id,
        completionContractId: contractId, completionContractSha256: contractSha,
        sourceInstanceId, controlPlaneSourceInstanceId: "monitor-review-test",
      });
      await port.completeRun({ result, terminal, callerResultId: `${id}:result` });
      const finalized = await finalizeNativeRun({ db, runId: id, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, id));
      const decisions = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, id));
      return { finalized, coordinator, decisions };
    };
    return { companyId, agentId, issueId, runId, read, finish, board, userId, contractId, contractSha, sourceInstanceId };
  }

  it("ends in_progress when the run's own finish reports yielded with a monitor and nothing is pending", async () => {
    const value = await fixture();
    const { finalized, coordinator, decisions } = await value.finish();
    expect(finalized.phase, JSON.stringify(coordinator)).toBe("committed");
    expect(decisions).toEqual([expect.objectContaining({ reasonCode: "scheduled_monitor_waiting" })]);
    expect(await value.read()).toMatchObject({ status: "in_progress" });
  });

  it.each(["board", "reentered", "reassigned", "unknown"] as const)("keeps review without a current worker transition: %s", async origin => {
    const value = await fixture(origin);
    const before = await value.read();
    const { finalized, coordinator, decisions } = await value.finish();
    expect(finalized.phase, JSON.stringify(coordinator)).toBe("committed");
    expect(decisions).toMatchObject([{ reasonCode: "scheduled_monitor_waiting" }]);
    expect(await value.read()).toMatchObject({ status: "in_review", statusVersion: before.statusVersion,
      lastStatusDecisionId: before.lastStatusDecisionId, monitorNextCheckAt: before.monitorNextCheckAt, executionRunId: null });
  });

  it("keeps the board's review when the already scheduled monitor fires and the due run re-arms it", async () => {
    const f = await fixture();
    expect((await f.finish()).finalized.phase).toBe("committed");
    const waiting = await f.read();
    expect(waiting.status).toBe("in_progress");
    await f.board.patch(`/api/issues/${f.issueId}`).send({ status: "in_review" }).expect(200);
    const review = await f.read();
    expect(review.monitorNextCheckAt).toEqual(waiting.monitorNextCheckAt);
    expect(await resolveIssueReviewRequester(db, review)).toMatchObject({ type: "user", id: f.userId });
    const dueAt = review.monitorNextCheckAt!.getTime();
    // The scheduler and queue own the due run and its execution lock. Supply
    // only the native runtime binding at the executor boundary.
    let release!: () => void;
    const barrier = new Promise<void>(resolve => { release = resolve; });
    const hb = heartbeatService(db, { beforeRunAttempt: () => barrier });
    closeProcessRunAdmission();
    try {
      await db.update(agents).set({ runtimeConfig: { heartbeat: { wakeOnDemand: true } } }).where(eq(agents.id, f.agentId));
      await hb.tickIssueMonitors(new Date(dueAt + 1));
      const [due] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "queued")));
      expect(due).toMatchObject({ contextSnapshot: { wakeReason: "issue_monitor_due", issueId: f.issueId } });
      resetProcessRunAdmissionForTests();
      await hb.resumeQueuedRunsForAgent(f.companyId, f.agentId);
      await expect.poll(f.read).toMatchObject({ status: "in_review", executionRunId: due!.id });
      await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: f.issueId,
        nativeSessionId: due!.id, runnerInstanceId: f.sourceInstanceId, completionContractId: f.contractId,
        completionContractSha256: f.contractSha }).where(eq(heartbeatRuns.id, due!.id));
      const nextCheckAt = new Date(dueAt + 60_000);
      await new PaperclipRunnerToolAuthority(db, { companyId: f.companyId, issueId: f.issueId, agentId: f.agentId, runId: due!.id })
        .execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: { idempotencyKey: randomUUID(),
          monitor: { nextCheckAt: nextCheckAt.toISOString(), notes: "Check the result again" } } });
      const { finalized, decisions } = await f.finish(due!.id);
      expect(finalized.phase).toBe("committed");
      expect(decisions).toMatchObject([{ reasonCode: "scheduled_monitor_waiting", toStatus: "in_review" }]);
      expect(await f.read()).toMatchObject({ status: "in_review", statusVersion: review.statusVersion,
        lastStatusDecisionId: review.lastStatusDecisionId, monitorNextCheckAt: nextCheckAt, executionRunId: null });
    } finally {
      resetProcessRunAdmissionForTests();
      release();
      await hb.drainActiveRunExecutions();
    }
  }, 30_000);

  it("keeps in_review while a linked approval is pending", async () => {
    const value = await fixture();
    const [approval] = await db.insert(approvals).values({ companyId: value.companyId, type: "approve_ceo_strategy", status: "pending", payload: {} }).returning();
    await db.insert(issueApprovals).values({ companyId: value.companyId, issueId: value.issueId, approvalId: approval!.id });
    const { finalized, coordinator, decisions } = await value.finish();
    expect(finalized.phase, JSON.stringify(coordinator)).toBe("committed");
    expect(decisions).toMatchObject([{ reasonCode: "governed_gate_pending" }]);
    expect(await value.read()).toMatchObject({ status: "in_review" });
  });

  it("keeps in_review while a review stage is pending", async () => {
    const value = await fixture();
    await db.update(issues).set({
      executionState: {
        status: "pending", currentStageId: randomUUID(), currentStageIndex: 0, currentStageType: "review",
        currentParticipant: { type: "user", userId: randomUUID(), agentId: null },
        returnAssignee: { type: "agent", agentId: value.agentId, userId: null },
        reviewRequest: null, completedStageIds: [], lastDecisionId: null, lastDecisionOutcome: null,
        monitor: null, changesRequestedCount: 0,
      },
    }).where(eq(issues.id, value.issueId));
    const { finalized, coordinator, decisions } = await value.finish();
    expect(finalized.phase, JSON.stringify(coordinator)).toBe("committed");
    expect(decisions).toEqual([expect.objectContaining({ reasonCode: "governed_gate_pending" })]);
    expect(await value.read()).toMatchObject({ status: "in_review" });
  });

  it("keeps in_review while an interaction card is open", async () => {
    const value = await fixture();
    await db.insert(issueThreadInteractions).values({
      companyId: value.companyId, issueId: value.issueId, kind: "request_confirmation",
      status: "pending", title: "Review the waiting work", summary: "Approve or continue work",
      payload: { version: 1, prompt: "Approve or continue work" },
    });
    const { finalized, coordinator, decisions } = await value.finish();
    expect(finalized.phase, JSON.stringify(coordinator)).toBe("committed");
    expect(decisions).toEqual([expect.objectContaining({ reasonCode: "governed_gate_pending" })]);
    expect(await value.read()).toMatchObject({ status: "in_review" });
  });
});
