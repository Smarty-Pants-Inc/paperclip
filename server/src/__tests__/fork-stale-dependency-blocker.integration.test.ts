// test-budget:allow-standalone-db: fork-only real-Postgres finalization case kept out of the upstream recovery suites so upstream syncs merge cleanly
import { randomUUID as id } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq, like, ne } from "drizzle-orm";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRuns as runs,
  issueComments, issueRelations, issues, statusDecisions, type Db,
} from "@paperclipai/db";
import type { PrpStructuredRunResult } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, type EmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { nativeCompletionFeedback } from "../services/native-runtime/native-completion-feedback.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { heartbeatService } from "../services/heartbeat.ts";
import { issueService } from "../services/issues.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";

// A successor turn is the agent process; everything before it (admission, edges, finalization, wake queue) is real.
const mockAdapterExecute = vi.hoisted(() => vi.fn(async () => ({
  exitCode: 0, signal: null, timedOut: false, errorMessage: null, summary: "Continued.", provider: "test", model: "test-model",
})));
vi.mock("../adapters/index.ts", async () => {
  const actual = await vi.importActual<typeof import("../adapters/index.ts")>("../adapters/index.ts");
  return { ...actual, getServerAdapter: vi.fn(() => ({ supportsLocalAgentJwt: false, execute: mockAdapterExecute })) };
});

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

const tick = () => new Promise(resolve => setTimeout(resolve, 25));

// A worker hands a review to another agent's task that blocks its own task, and reports that it waits for that
// review. Later in the same turn the dependency changes. The turn's first report stays its result.
describe("a wait on another agent's task, after that task changes during the same turn", () => {
  async function seedCompany() {
    const companyId = id(), workerId = id(), reviewerId = id(), parentId = id();
    await db.insert(companies).values({ id: companyId, name: "Review", issuePrefix: `R${companyId.slice(0, 5).toUpperCase()}`,
      defaultResponsibleUserId: "responsible-user", requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "responsible-user",
      status: "active", membershipRole: "member" });
    const agent = (agentId: string, name: string) => ({ id: agentId, companyId, name, role: "engineer", status: "idle",
      adapterType: "codex_local", adapterConfig: {}, permissions: {}, runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } } });
    await db.insert(agents).values([agent(workerId, "Worker"), agent(reviewerId, "Reviewer")]);
    await db.insert(issues).values({ id: parentId, companyId, title: "Write notes.md and have it reviewed", status: "in_progress",
      priority: "medium", assigneeAgentId: workerId, responsibleUserId: "responsible-user", startedAt: new Date() });
    return { companyId, workerId, reviewerId, parentId };
  }

  // A running native turn of `agentId` on `issueId`, bound to a low-risk agent-claim contract.
  async function startNativeTurn(companyId: string, agentId: string, issueId: string) {
    const runId = id(), contractId = id(), runnerInstanceId = id(), sha = `contract-${runId}`;
    await db.insert(completionContracts).values({
      id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "phase6-v4", risk: "low", completionAuthority: "agent_claim_policy", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "1", objective: "Do the work.", criteria: [{ id: "objective", requirement: "Do the work." }] },
      canonicalSha256: sha, createdByActorType: "system", createdByActorId: "test",
    });
    await db.insert(runs).values({ id: runId, companyId, agentId, invocationSource: "assignment", triggerDetail: "system",
      status: "running", contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" },
      runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: runId, completionContractId: contractId,
      completionContractSha256: sha, runnerInstanceId, startedAt: new Date(Date.now() - 60_000) });
    await db.update(issues).set({ status: "in_progress", checkoutRunId: runId, executionRunId: runId, executionLockedAt: new Date() })
      .where(eq(issues.id, issueId));
    const port = new PaperclipControlPlanePort(db, {
      companyId, issueId, runId, agentId, sessionId: runId, completionContractId: contractId, completionContractSha256: sha,
      sourceInstanceId: runnerInstanceId, controlPlaneSourceInstanceId: `control-${runId}`,
    });
    let seq = 0;
    const report = async (result: PrpStructuredRunResult) => {
      await nativeCompletionFeedback(db, runId, result); // the server's admission of the report, as the runner asks it
      await port.appendEvent({ schema: "paperclip.prp.event.v1", sourceEventId: `${runnerInstanceId}:${++seq}`,
        sourceInstanceId: runnerInstanceId, sourceSeq: seq, sourceKind: "runner", runId, normalizedSessionId: runId,
        turnId: "turn-1", eventType: "run.result.proposed", schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(),
        payload: result as unknown as Record<string, unknown> });
    };
    const finish = async (result: PrpStructuredRunResult, answer: string) => {
      await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: runId, body: answer });
      await db.update(runs).set({ status: "succeeded", livenessState: "advanced", finishedAt: new Date() }).where(eq(runs.id, runId));
      await port.completeRun({ result, terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded",
        turnTerminalState: "completed", reportedWorkDisposition: result.reportedWorkDisposition } });
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    };
    return { runId, report, finish };
  }

  const waitOnReview: PrpStructuredRunResult = {
    schema: "paperclip.run_result.v1", reportedWorkDisposition: "blocked",
    summary: "Created notes.md and handed it to the reviewer; waiting for the review.",
    blocker: { owner: { kind: "agent", name: "Reviewer" }, scope: "current_track", reasonCode: "awaiting_child_review",
      unblockAction: "Complete the review task." },
    completionClaim: { contractRevision: "1", objectiveSatisfied: false,
      criteria: [{ criterionId: "objective", status: "not_satisfied", evidenceRefs: [] }],
      remainingWork: [{ description: "Apply the review.", blocksCompletion: true }] },
    evidence: [], verification: [], attentionRequests: [], artifacts: [],
  } as PrpStructuredRunResult;
  const done: PrpStructuredRunResult = {
    schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Reviewed: add reviewed-ok.",
    completionClaim: { contractRevision: "1", objectiveSatisfied: true,
      criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [] }], remainingWork: [] },
    evidence: [], verification: [], attentionRequests: [], artifacts: [],
  } as PrpStructuredRunResult;

  async function blockingTask(companyId: string, parentId: string, assigneeAgentId: string, status: string, child = true) {
    const taskId = id();
    await db.insert(issues).values({ id: taskId, companyId, parentId: child ? parentId : null, title: "Review notes.md", status,
      priority: "medium", assigneeAgentId, responsibleUserId: "responsible-user", ...(status === "done" ? { completedAt: new Date(Date.now() - 120_000) } : {}) });
    await db.insert(issueRelations).values({ companyId, issueId: taskId, relatedIssueId: parentId, type: "blocks" });
    return taskId;
  }

  async function settle(companyId: string, workerId: string, runId: string) {
    const heartbeat = heartbeatService(db);
    await createWakeQueue(db, {
      resolveResponsibleUserId: async () => "responsible-user",
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      resolveSessionBeforeForWakeup: async () => null,
      wakeAdmissionHelpers: {} as Parameters<typeof createWakeQueue>[1]["wakeAdmissionHelpers"],
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} },
    }).releaseIssueExecution({ companyId, runId, now: new Date() });
    await heartbeat.dispatchPendingNativeStatusWakeups({ companyId });
    await heartbeat.drainActiveRunExecutions();
    const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
    // A successor turn here is the mocked agent process, which reports no native result; the follow-up repair runs it
    // causes are not continuations of this turn and are left out.
    const successors = (await db.select().from(runs).where(and(eq(runs.companyId, companyId), eq(runs.agentId, workerId), ne(runs.id, runId))))
      .filter(run => (run.contextSnapshot as Record<string, unknown> | null)?.wakeReason !== "issue_disposition_repair");
    const continuations = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      like(agentWakeupRequests.idempotencyKey, `native-status:${decision?.id}:continuation%`), ne(agentWakeupRequests.status, "coalesced")));
    return { decision: decision!, successors, continuations };
  }

  it("is not marked blocked when the awaited review finishes in the turn; the review's own wake continues it once", async () => {
    const { companyId, workerId, reviewerId, parentId } = await seedCompany();
    const reviewId = await blockingTask(companyId, parentId, reviewerId, "in_progress");
    const worker = await startNativeTurn(companyId, workerId, parentId);
    await worker.report(waitOnReview);
    await tick();
    // The reviewer's own native turn finishes the review while the worker's turn still holds the task.
    const reviewer = await startNativeTurn(companyId, reviewerId, reviewId);
    await reviewer.finish(done, "Reviewed: add reviewed-ok.");
    await heartbeatService(db).dispatchPendingNativeStatusWakeups({ companyId });
    // The review's completion wake for the worker is saved while the worker's turn still runs.
    expect(await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.agentId, workerId), eq(agentWakeupRequests.reason, "issue_children_completed"),
      eq(agentWakeupRequests.status, "queued")))).toHaveLength(1);
    await worker.finish(waitOnReview, "notes.md:\n\ndraft v1\nreviewed-ok");
    const { decision, successors, continuations } = await settle(companyId, workerId, worker.runId);
    expect(decision).toMatchObject({ toStatus: "in_progress", reasonCode: "current_track_dependency_resolved", applicationState: "applied" });
    expect(continuations).toHaveLength(0);
    expect(successors).toHaveLength(1);
    expect(successors[0]!.contextSnapshot).toMatchObject({ wakeReason: "issue_children_completed" });
  });

  it("still waits when a board user removes the awaited edge during the turn and only an older finished one is left", async () => {
    const { companyId, workerId, reviewerId, parentId } = await seedCompany();
    const olderId = await blockingTask(companyId, parentId, reviewerId, "done", false);
    const awaitedId = await blockingTask(companyId, parentId, reviewerId, "in_progress");
    const worker = await startNativeTurn(companyId, workerId, parentId);
    await worker.report(waitOnReview);
    await tick();
    await issueService(db).update(parentId, { blockedByIssueIds: [olderId] }); // the board's edge edit
    expect((await issueService(db).getDependencyReadiness(parentId)).blockerIssueIds).toEqual([olderId]);
    expect(awaitedId).not.toBe(olderId);
    await worker.finish(waitOnReview, "Waiting for the review.");
    const { decision, successors } = await settle(companyId, workerId, worker.runId);
    expect(decision).toMatchObject({ toStatus: "blocked", reasonCode: "current_track_blocker_waiting" });
    expect(successors).toHaveLength(0);
  });

  it("continues once when a board user marks the awaited task done and no wake for the worker is pending", async () => {
    const { companyId, workerId, reviewerId, parentId } = await seedCompany();
    const reviewId = await blockingTask(companyId, parentId, reviewerId, "in_progress");
    const worker = await startNativeTurn(companyId, workerId, parentId);
    await worker.report(waitOnReview);
    await tick();
    await issueService(db).update(reviewId, { status: "done" }); // the board's edit; its route wake is absorbed by the live turn
    await worker.finish(waitOnReview, "notes.md:\n\ndraft v1\nreviewed-ok");
    const { decision, successors, continuations } = await settle(companyId, workerId, worker.runId);
    expect(decision).toMatchObject({ toStatus: "in_progress", reasonCode: "current_track_dependency_resolved", applicationState: "applied" });
    expect(continuations).toHaveLength(1);
    expect(successors).toHaveLength(1);
    expect(successors[0]!.contextSnapshot).toMatchObject({ wakeReason: "issue_status_changed" });
  });
});
