// test-budget:allow-standalone-db: fork-only real-Postgres finalization case kept out of the upstream recovery suites so upstream syncs merge cleanly
import { randomUUID as id } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq } from "drizzle-orm";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRuns as runs,
  issueComments, issueRelations, issues, statusDecisions, type Db,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";

let database: EmbeddedPostgresTestDatabase;
let db: Db;
beforeAll(async () => {
  database = await startEmbeddedPostgresTestDatabase("stale-dependency-blocker-");
  db = createDb(database.connectionString);
  await db.insert(authUsers).values({ id: "responsible-user", name: "Owner", email: "owner@example.test", createdAt: new Date(), updatedAt: new Date() });
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
afterAll(async () => {
  await db?.$client.end({ timeout: 5 });
  await database?.cleanup();
});

// A worker hands a review to a child task that blocks its task, reports that it waits for the review, and then, in the
// same turn, reads the finished review and gives the person the finished answer. The turn's first report (the wait) is
// the one Paperclip keeps. The review was done before the turn ended, so the task must not be marked blocked on it.
describe("a wait reported while the task's dependency was open, after that dependency finished in the same turn", () => {
  async function finishTurn(input: { blockerOwner: "agent" | "user"; dependencyDone: boolean }) {
    const companyId = id(), workerId = id(), reviewerId = id(), parentId = id(), childId = id(), runId = id();
    const contractId = id(), runnerInstanceId = id(), assignmentWakeId = id();
    const startedAt = new Date(Date.now() - 60_000);
    const sha = `stale-blocker-contract-${runId}`;
    await db.insert(companies).values({ id: companyId, name: "Review", issuePrefix: `R${companyId.slice(0, 5).toUpperCase()}`,
      defaultResponsibleUserId: "responsible-user", requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "responsible-user",
      status: "active", membershipRole: "member" });
    const agent = (agentId: string, name: string) => ({ id: agentId, companyId, name, role: "engineer", status: "idle",
      adapterType: "codex_local", adapterConfig: {}, permissions: {}, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(agents).values([agent(workerId, "Worker"), agent(reviewerId, "Reviewer")]);
    await db.insert(issues).values([
      { id: parentId, companyId, title: "Write notes.md and have it reviewed", status: "in_progress", priority: "medium",
        assigneeAgentId: workerId, responsibleUserId: "responsible-user", startedAt },
      { id: childId, companyId, parentId, title: "Review notes.md", status: input.dependencyDone ? "done" : "in_progress",
        priority: "medium", assigneeAgentId: reviewerId, responsibleUserId: "responsible-user" },
    ]);
    await db.insert(agentWakeupRequests).values({ id: assignmentWakeId, companyId, agentId: workerId, source: "assignment",
      triggerDetail: "system", reason: "issue_assigned", payload: { issueId: parentId }, status: "completed",
      claimedAt: startedAt, finishedAt: new Date() });
    await db.insert(completionContracts).values({
      id: contractId, companyId, issueId: parentId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "phase6-v4", risk: "low", completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "1", objective: "Write notes.md and have it reviewed.", criteria: [{ id: "objective", requirement: "Reviewed notes.md." }] },
      canonicalSha256: sha, createdByActorType: "system", createdByActorId: "test",
    });
    await db.insert(runs).values({ id: runId, companyId, agentId: workerId, invocationSource: "assignment", triggerDetail: "system",
      status: "succeeded", wakeupRequestId: assignmentWakeId, livenessState: "advanced",
      contextSnapshot: { issueId: parentId, taskId: parentId, wakeReason: "issue_assigned" },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
      runtimeMode: "native", nativeIssueId: parentId, nativeSessionId: runId, completionContractId: contractId,
      completionContractSha256: sha, runnerInstanceId, startedAt, finishedAt: new Date() });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, assignmentWakeId));
    await db.update(issues).set({ checkoutRunId: runId, executionRunId: runId, executionLockedAt: startedAt }).where(eq(issues.id, parentId));
    await db.insert(issueRelations).values({ companyId, issueId: childId, relatedIssueId: parentId, type: "blocks" });
    // The finished review saved the worker's wake while its turn still held the task.
    const childDoneAt = new Date(startedAt.getTime() + 30_000);
    const [childWake] = await db.insert(agentWakeupRequests).values({
      companyId, agentId: workerId, source: "automation", triggerDetail: "system", reason: "issue_execution_deferred",
      requestedByActorType: "system", requestedByActorId: `native-status-wake-dispatch:${id()}`,
      status: "deferred_issue_execution", createdAt: childDoneAt, updatedAt: childDoneAt,
      payload: { issueId: parentId, _paperclipWakeContext: {
        issueId: parentId, wakeReason: "issue_children_completed", source: "native_status_decision",
        nativeChildCompletionDecisionId: id(), completedChildIssueId: childId, childIssueIds: [childId],
        childIssueSummaries: [{ id: childId, status: "done", summary: "Add reviewed-ok." }],
      } },
    }).returning();
    await db.insert(issueComments).values({ companyId, issueId: parentId, authorType: "agent", authorAgentId: workerId,
      createdByRunId: runId, body: "notes.md:\n\ndraft v1\nreviewed-ok\n\nR25-DONE" });
    await new PaperclipControlPlanePort(db, {
      companyId, issueId: parentId, runId, agentId: workerId, sessionId: runId, completionContractId: contractId,
      completionContractSha256: sha, sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: `stale-blocker-control-${runId}`,
    }).completeRun({
      result: {
        schema: "paperclip.run_result.v1", reportedWorkDisposition: "blocked",
        summary: "Created notes.md and handed it to the reviewer; waiting for the review.",
        blocker: { owner: { kind: input.blockerOwner, name: input.blockerOwner === "agent" ? "Reviewer" : "Owner" },
          scope: "current_track", reasonCode: "awaiting_child_review", unblockAction: "Complete the review child task." },
        completionClaim: { contractRevision: "1", objectiveSatisfied: false,
          criteria: [{ criterionId: "objective", status: "not_satisfied", evidenceRefs: [] }], remainingWork: [{ description: "Apply the review.", blocksCompletion: true }] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [],
      },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded",
        turnTerminalState: "completed", reportedWorkDisposition: "blocked" },
    });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    await createWakeQueue(db, {
      resolveResponsibleUserId: async () => "responsible-user",
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup: async () => null,
      wakeAdmissionHelpers: {} as Parameters<typeof createWakeQueue>[1]["wakeAdmissionHelpers"],
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} },
    }).releaseIssueExecution({ companyId, runId, now: new Date() });
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    const [parent] = await db.select().from(issues).where(eq(issues.id, parentId));
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, childWake!.id));
    const companyRuns = await db.select().from(runs).where(eq(runs.companyId, companyId));
    const successor = companyRuns.find((run) => run.id !== runId) ?? null;
    return { decision: decision!, parent: parent!, wake: wake!, runCount: companyRuns.length, successor };
  }

  it("is not marked blocked when every dependency it waited on is done; the saved review wake continues it", async () => {
    const { decision, parent, wake, runCount, successor } = await finishTurn({ blockerOwner: "agent", dependencyDone: true });
    expect(decision).toMatchObject({ toStatus: "in_progress", reasonCode: "current_track_dependency_resolved", applicationState: "applied" });
    expect(parent.status).toBe("in_progress");
    // Known residual (needs the turn's later finish to count): the saved review wake still starts one more turn.
    expect(runCount).toBe(2);
    expect(wake.runId).toBe(successor!.id);
    expect(successor!.contextSnapshot).toMatchObject({ wakeReason: "issue_children_completed" });
  });

  it("still waits on a dependency that is not done", async () => {
    const { decision, parent } = await finishTurn({ blockerOwner: "agent", dependencyDone: false });
    expect(decision).toMatchObject({ toStatus: "blocked", reasonCode: "durable_dependency_blocker_bound" });
    expect(parent.status).toBe("blocked");
  });

  it("still waits on a person the worker named, even when the dependency is done", async () => {
    const { decision, parent } = await finishTurn({ blockerOwner: "user", dependencyDone: true });
    expect(decision).toMatchObject({ toStatus: "blocked", reasonCode: "current_track_blocker_waiting" });
    expect(parent.status).toBe("blocked");
  });
});
