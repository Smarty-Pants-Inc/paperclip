// test-budget:allow-standalone-db: needs a seeded native finalization chain (contract, result, assessment, applied decision, workspace finalize); the claim suite seeds leases only.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, companies, completionContracts, createDb, heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults,
  statusDecisions, workAssessments, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { pendingRunCleanupRunIds } from "../services/execution-blocker.js";
import { buildIssueMonitorClearedPatch, normalizeIssueExecutionPolicy } from "../services/issue-execution-policy.js";
import { prepareIssueMonitorUpdate, setTaskMonitorSchema } from "../services/issue-monitors.js";
import { readNativeSupersededMonitorWait } from "../services/native-runtime/native-monitor-delivery.js";
import { nativeCompletionFeedback } from "../services/native-runtime/native-completion-feedback.js";
import { nativeResultCommitWork } from "../services/native-runtime/native-result-commit-work.js";
import { NativeRunCoordinatorStore, type CompleteNativeRunInput } from "../services/native-runtime/native-run-coordinator-store.js";
import { finalizeNativeRun } from "../services/native-runtime/native-run-finalizer.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// A succeeded native run whose finalization only records an error waits for a
// new action path. For most errors its continuation is that path, so the
// continuation may start. A lost monitor wait is different: its finalization
// retry settles only while recovery's continuation is still queued and never
// started (the superseded decision), and a continuation that starts first
// restores the run's sandbox before its phase is committed and fails.
suite("a continuation of a run whose finalization records an error", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const companyId = randomUUID(), agentId = randomUUID();

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-monitor-wait-continuation-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Monitor", issuePrefix: "MWC" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Runner", adapterType: "paperclip_runner" });
  }, 60_000);

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A run that succeeded, finalized its workspace, and whose applied decision records `cause` as a finalization error. */
  async function recordedError(cause: string, monitor: { ownReceipt?: boolean; scheduledBy?: "board" | "assignee" } = {}) {
    const issueId = randomUUID(), runId = randomUUID(), contractId = randomUUID(), resultId = randomUUID();
    const assessmentId = randomUUID(), decisionId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Check back later", status: "in_progress", assigneeAgentId: agentId,
      ...(monitor.scheduledBy ? { executionState: { monitor: { status: "cleared", clearReason: "manual", scheduledBy: monitor.scheduledBy,
        clearedAt: new Date().toISOString(), nextCheckAt: null } } } : {}) } as typeof issues.$inferInsert);
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "fixture", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {},
      canonicalSha256: "a".repeat(64), createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "succeeded",
      runtimeMode: "native", nativePhase: "retryable_failure", completionContractId: contractId,
      startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(), contextSnapshot: { issueId },
      ...(monitor.ownReceipt ? { resultJson: { semanticToolReceipts: { schedule: { operationId: "set_task_monitor",
        result: { taskId: issueId, monitor: { status: "scheduled", nextCheckAt: new Date(Date.now() + 600_000).toISOString() } } } } } } : {}) });
    await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
      serverFingerprint: resultId, schemaStatus: "accepted", resultJson: { terminal: { runTerminalState: "succeeded" } },
      canonicalSha256: "b".repeat(64) });
    await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId, contractId, resultId,
      triggerKind: "native_result", triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: 0,
      policyVersion: "fixture", assessmentJson: {}, inputDigest: assessmentId });
    await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId, assessmentId, decisionVersion: 1,
      policyVersion: "fixture", fromStatus: "in_progress", toStatus: "in_progress", reasonCode: cause,
      decisionJson: { effects: [{ kind: "record_finalization_error", cause, nextAction: "Re-establish a valid task action path." }] },
      decisionDigest: decisionId, applicationState: "applied", appliedAt: new Date() });
    await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId, phase: "workspace_finalize",
      status: "succeeded", finishedAt: new Date() });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "retryable_failure", resultId,
      assessmentId, decisionId, failureCode: cause, leaseOwner: null });
    return runId;
  }

  // What the claim of a continuation of this succeeded run reads (heartbeat/queue.ts).
  const holdsContinuation = async (runId: string) =>
    (await pendingRunCleanupRunIds(db, companyId, [runId], { ignoreHeldReusableLease: true })).has(runId);

  it("holds a continuation while the run's lost monitor wait is still settling", async () => {
    // The run scheduled the check itself, or the board did: its finalization retry can settle it.
    expect(await holdsContinuation(await recordedError("monitor_wait_authority_lost", { ownReceipt: true }))).toBe(true);
    expect(await holdsContinuation(await recordedError("monitor_wait_authority_lost", { scheduledBy: "board" }))).toBe(true);
  }, 60_000);

  it("lets the continuation start when the cleared check was scheduled by an earlier run", async () => {
    // This run only yielded to a check an earlier run saved: its finalization retry can't prove
    // the wait, so holding the continuation would strand the task and every later message.
    expect(await holdsContinuation(await recordedError("monitor_wait_authority_lost", { scheduledBy: "assignee" }))).toBe(false);
  }, 60_000);

  async function lostWait(scheduler: "board" | "agent") {
    const issueId = randomUUID(), runId = randomUUID(), completionContractId = randomUUID();
    const binding = { companyId, agentId, issueId, runId };
    const board = { type: "board" as const, userId: randomUUID() };
    const schedule = setTaskMonitorSchema.parse({ idempotencyKey: "schedule", monitor: {
      nextCheckAt: new Date(Date.now() + 600_000).toISOString(), notes: "Check the results.",
    } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Timed check", status: "in_progress", assigneeAgentId: agentId });
    const completionContractSha256 = "a".repeat(64);
    await db.insert(completionContracts).values({ id: completionContractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] },
      canonicalSha256: completionContractSha256, createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native", completionContractId, completionContractSha256,
      startedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId } });
    const [issue] = await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId)).returning();
    if (scheduler === "board") {
      await db.update(issues).set(prepareIssueMonitorUpdate(issue!, schedule.monitor, board)).where(eq(issues.id, issueId));
    } else {
      await new PaperclipRunnerToolAuthority(db, binding).execute({ tool: "set_task_monitor", callId: randomUUID(), arguments: schedule });
    }
    const report: CompleteNativeRunInput = {
      result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: "Waiting for the check.",
        completionClaim: { contractRevision: "test", objectiveSatisfied: false, criteria: [],
          remainingWork: [{ description: "Check results", blocksCompletion: true }] },
        continuation: { kind: "monitor", summary: "Wait for the saved check", idempotencyKey: `task-monitor:${issueId}:${schedule.monitor!.nextCheckAt}` },
        evidence: [], verification: [], attentionRequests: [], artifacts: [] },
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "yielded" },
    };
    await expect(nativeCompletionFeedback(db, runId, report.result)).resolves.toContain("issue_monitor_due");
    // The person's clear wins the race between accepted feedback and durable result storage.
    const [scheduled] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(scheduled!.monitorScheduledBy).toBe(scheduler === "board" ? "board" : "assignee");
    await db.update(issues).set(buildIssueMonitorClearedPatch({ issue: scheduled!,
      policy: normalizeIssueExecutionPolicy(scheduled!.executionPolicy), clearReason: "manual",
      clearedAt: new Date(Date.now() - 1_000) })).where(eq(issues.id, issueId));
    const store = new NativeRunCoordinatorStore(db, { ...binding, completionContractId, completionContractSha256,
      completionContractRevision: "test", completionContractCriterionIds: [], normalizedSessionId: randomUUID(), runnerSourceInstanceId: randomUUID() });
    const { resultId } = await store.completeRun(report);
    await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId, phase: "workspace_finalize",
      status: "succeeded", finishedAt: new Date() });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const read = async () => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
    expect(await read()).toMatchObject({ resultId, phase: "retryable_failure", failureCode: "monitor_wait_authority_lost" });

    return { binding, resultId, board, read };
  }

  it.each(["board", "agent"] as const)("settles the cleared %s check before releasing the queued continuation", async scheduler => {
    const { binding, resultId, read } = await lostWait(scheduler);
    const { issueId, runId } = binding;
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", reason: "issue_continuation_needed",
      status: "queued", requestedByActorType: "system", payload: { issueId } }).returning();
    const [next] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "queued", retryOfRunId: runId,
      wakeupRequestId: wake!.id, contextSnapshot: { issueId, wakeReason: "issue_continuation_needed" } }).returning();
    await db.update(agentWakeupRequests).set({ runId: next!.id }).where(eq(agentWakeupRequests.id, wake!.id));
    await db.update(issues).set({ executionRunId: next!.id, checkoutRunId: null }).where(eq(issues.id, issueId));
    await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0), updatedAt: new Date() }).where(eq(nativeRunFinalizations.runId, runId));
    expect(await holdsContinuation(runId)).toBe(true);
    const worker = nativeResultCommitWork(db);
    const [entry] = await worker.load(binding);
    expect(entry).toBeDefined();
    await worker.check(entry!);
    expect(await read()).toMatchObject({ phase: "committed", failureCode: null, resultId });
    expect(await holdsContinuation(runId)).toBe(false);
    const decisions = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId)).orderBy(statusDecisions.decisionVersion);
    expect(decisions.map(d => d.reasonCode)).toEqual(["monitor_wait_authority_lost", "scheduled_monitor_superseded"]);
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(task).toMatchObject({ executionRunId: next!.id, status: "in_progress", monitorNextCheckAt: null });
    expect(await worker.load(binding)).toEqual([]);
  }, 60_000);

  it("needs a new action path after a board clear, and accepts a later person's message without consuming it", async () => {
    const { binding, board, read } = await lostWait("board");
    const { issueId, runId } = binding;
    const [released] = await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId)).returning();
    expect(await readNativeSupersededMonitorWait(db, binding, released!)).toBeNull();
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: board.userId,
      body: "Please continue the check." }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: board.userId,
      payload: { issueId, commentId: message!.id } }).returning();
    // A board clear does not prove an earlier run's wait, and a missing agent receipt is still missing.
    const monitor = released!.executionState!.monitor as Record<string, unknown>;
    for (const change of [{ clearedAt: new Date(0).toISOString() }, { scheduledBy: "assignee" }]) {
      const other = { ...released!, executionState: { ...released!.executionState, monitor: { ...monitor, ...change } } };
      expect(await readNativeSupersededMonitorWait(db, binding, other)).toBeNull();
    }
    expect(await readNativeSupersededMonitorWait(db, binding, released!)).toMatchObject({ commentId: message!.id, wakeId: wake!.id });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect(await read()).toMatchObject({ phase: "committed", failureCode: null });
    expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id))).toEqual([wake]);
  }, 60_000);

  it("still lets a continuation start for any other recorded finalization error", async () => {
    expect(await holdsContinuation(await recordedError("completion_deliverable_missing"))).toBe(false);
  }, 60_000);
});
