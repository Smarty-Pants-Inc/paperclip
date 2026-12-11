// A company pause before a deploy cancelled five
// running native turns. After the company was set back to active, none of the
// five tasks continued: each read "Saved work recovered. Send a message to
// continue." and the assigned-work sweep's continuation was refused
// (no_pending_path) until the work was asked again by hand.
//
// This reproduces that chain on real Postgres with the product's own services,
// from the stop as the server recorded it (the run's resultJson shape).
import { randomUUID } from "node:crypto";
import { and, eq, like, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests, budgetIncidents, budgetPolicies, budgetResumeClaims, environmentLeases, heartbeatRuns,
  issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { recordRequiredWorkspaceRestoreFailure } from "./legacy-execution-recovery.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { isGovernancePauseStop } from "./governance-pause-stop.js";
import { isPersonOwnedFailureCode, canContinueRecoveryRunAutomatically } from "./continuation-cause.js";
import { continueSweepTaskFromSavedWork } from "./recovery/sweep-saved-work-continuation.js";
import { admitExplicitNativeContinuation } from "./explicit-native-continuation.js";
import { heartbeatService } from "./heartbeat.js";
import { requestTaskRetry } from "./task-retry.js";
import { deliverBudgetResumeContinuations, markBudgetCancelledWorkForResume } from "./budget-resume-continuation.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { useWorkspaceRecoveryFixture, action, db, run, seed } from "./__tests__/workspace-recovery-fixture.js";

const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

/** The stop as the server recorded it for a company pause. */
function companyPauseStop(runId: string, companyId: string, issueId: string, companyPauseReason: string | null) {
  const at = new Date(Date.now() - 30_000).toISOString();
  return {
    pauseStop: { holds: ["company_paused"], companyPauseReason },
    stopReason: "cancelled",
    cancellation: { reason: "Agent lifecycle stop requested", source: "control_plane", expected: true,
      initiator: { type: "system" }, recordedAt: at },
    nativeCancellation: { runId, scope: "run", schema: "paperclip.native-cancellation.v1", effects: ["release_run_resources"],
      issueId, intentId: `native-cancellation:${randomUUID()}`, companyId, decisionId: null, dispatched: true,
      reasonCode: "cancellation_run_only", recordedAt: at, dispatchState: "acknowledged", intentAuditId: randomUUID(),
      acknowledgedAt: at, acknowledgementAuditId: randomUUID(), priorCoordinatorDecisionId: null },
    startupCancellation: { errorCode: "cancelled", requestedAt: at, beforeNativeSelection: false },
    firstTurnDispatchCommitted: true,
  };
}

describe("a company pause's Stop of a running native turn", () => {
  useWorkspaceRecoveryFixture(targets);

  /** A running native task turn with prepared remote files, stopped by the company pause, its files saved. */
  async function pausedTurn(companyPauseReason: string | null) {
    const f = await seed("native");
    // Drop the fixture's generic hold: the stop writes its own below.
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", error: "Agent lifecycle stop requested",
      startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(Date.now() - 20_000),
      // Keep the fixture's retained-source record (workspaceRestoreRecovery for its lease); add the stop.
      resultJson: { ...(await run(f.runId)).resultJson, conversationContinuation: undefined,
        ...companyPauseStop(f.runId, f.companyId, f.issueId, companyPauseReason) } }).where(eq(heartbeatRuns.id, f.runId));
    // The product's file-retention step for a stopped native run (native-failed-workspace-recovery.ts).
    await recordRequiredWorkspaceRestoreFailure(db, await run(f.runId), { workspaceRestoreFailure: "restore_failed" }, f.lease);
    const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, f.companyId),
      eq(issueRecoveryActions.sourceIssueId, f.issueId), eq(issueRecoveryActions.fingerprint, `native-workspace:${f.runId}`)));
    f.actionId = hold.id; f.input.actionId = hold.id;
    await recoverRetainedWorkspace(f.input);
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success", metadata: { ...f.lease.metadata,
      remoteExecutionTermination: remoteTerminationReceipt(f.lease, { providerLeaseId: f.providerLeaseId, state: "stopped" }) } })
      .where(eq(environmentLeases.id, f.lease.id));
    return { f, hold };
  }

  it("leaves the task waiting for a person after the resume; only a person's message or a board Retry continues it", async () => {
    const { f, hold } = await pausedTurn(null);
    const stopped = await run(f.runId);

    // The same hold the server recorded on all five interrupted tasks.
    expect(await action(hold.id)).toMatchObject({ cause: "native_continuation_requires_reconciliation", status: "resolved",
      outcome: "blocked", evidence: expect.objectContaining({ continuationDelivery: "invalidated",
        automaticRecovery: expect.objectContaining({ policy: "preserve_without_replay_v1", replay: "blocked" }) }) });
    expect(readSystemRecovery((await action(hold.id)).evidence)?.state).toBe("complete");

    // What the task shows: the same text the server showed, with neither continue nor Retry.
    const blocker = await getExecutionBlocker(db, f.companyId, f.issueId);
    expect(blocker).toMatchObject({ nextAction: "Saved work recovered. Send a message to continue.", canContinue: false, canRetry: false });

    // The product knows this was a pause, not a person's Stop...
    expect(isGovernancePauseStop(stopped)).toBe(true);
    // ...but its continuation rules read the run's error code, which a pause shares with a person's Stop.
    expect(isPersonOwnedFailureCode(stopped.errorCode)).toBe(true);
    expect(canContinueRecoveryRunAutomatically(stopped)).toBe(false);

    // The resume (company back to active) has nothing that continues a manual pause's Stop:
    // the budget resume claims only stops whose pause reason is 'budget'.
    const [policy] = await db.insert(budgetPolicies).values({ companyId: f.companyId, scopeType: "company", scopeId: f.companyId,
      windowKind: "calendar_month_utc", amount: 1, hardStopEnabled: true, isActive: true }).returning();
    const [incident] = await db.insert(budgetIncidents).values({ companyId: f.companyId, policyId: policy.id, scopeType: "company",
      scopeId: f.companyId, metric: "billed_cents", windowKind: "calendar_month_utc", windowStart: new Date(Date.now() - 86_400_000),
      windowEnd: new Date(Date.now() + 86_400_000), thresholdType: "hard", amountLimit: 1, amountObserved: 0,
      createdAt: new Date(Date.now() - 120_000) }).returning();
    expect(await markBudgetCancelledWorkForResume(db, { companyId: f.companyId, scopeType: "company", scopeId: f.companyId,
      incidentId: incident.id, incidentOpenedAt: incident.createdAt, actorUserId: "board" })).toEqual([]);

    // The assigned-work sweep: its continuation from saved work declines a person-owned code...
    const latestRun = { id: stopped.id, status: stopped.status, runtimeMode: "native", errorCode: stopped.errorCode,
      finishedAt: stopped.finishedAt, settlingUntil: null, operatorStopped: false };
    expect(await continueSweepTaskFromSavedWork(db, { companyId: f.companyId, issueId: f.issueId, latestRun }, new Date())).toBeNull();
    // ...and its ordinary continuation wake (assigned-work-sweep.ts) starts no run behind the hold.
    const heartbeat = heartbeatService(db);
    const systemWake = await heartbeat.wakeup(stopped.agentId, {
      source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
      payload: { issueId: f.issueId, mutation: "assigned_work_invariant" }, requestedByActorType: "system", requestedByActorId: null,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: "issue_continuation_needed",
        source: "assigned_work_invariant", assignedWorkViolation: "no_pending_path", previousRunId: stopped.id },
    }).catch(error => ({ refused: String(error) }));
    const startedAfterResume = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${stopped.id}`,
      sql`${heartbeatRuns.status} in ('queued', 'running')`));
    console.log("system continuation wake:", JSON.stringify(systemWake && "id" in (systemWake as object)
      ? { id: (systemWake as { id: string }).id, status: (systemWake as { status: string }).status } : systemWake));
    expect(startedAfterResume).toEqual([]);

    // An agent's message is never an explicit continuation.
    const [agentComment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorType: "agent", authorAgentId: stopped.agentId, body: "Carry on with this task." }).returning();
    expect(await admitExplicitNativeContinuation({ db, companyId: f.companyId, issueId: f.issueId, agentId: stopped.agentId,
      actorType: "agent", actorId: stopped.agentId, reason: "issue_commented", commentId: agentComment.id,
      successorRunId: randomUUID(), dryRun: true })).toBeNull();

    // A person's message is.
    const [personComment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorType: "user", authorUserId: "board", body: "Carry on with this task." }).returning();
    const reasons: string[] = [];
    expect(await admitExplicitNativeContinuation({ db, companyId: f.companyId, issueId: f.issueId, agentId: stopped.agentId,
      actorType: "user", actorId: "board", reason: "issue_commented", commentId: personComment.id,
      successorRunId: randomUUID(), dryRun: true, onBlocked: reason => reasons.push(reason) }), JSON.stringify(reasons))
      .toMatchObject({ previousRunId: stopped.id, commentId: personComment.id });

    // So is a board member's Retry: the path the budget resume files on the resumer's behalf.
    const retry = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: "board",
      idempotencyKey: `company-resume:${stopped.id}`, observedRunId: stopped.id });
    expect(retry).toMatchObject({ accepted: true, requestId: expect.any(String) });
  }, 60_000);

  it("control: the same Stop from a budget pause is continued by the resume, once", async () => {
    const { f } = await pausedTurn("budget");
    const [policy] = await db.insert(budgetPolicies).values({ companyId: f.companyId, scopeType: "company", scopeId: f.companyId,
      windowKind: "calendar_month_utc", amount: 1, hardStopEnabled: true, isActive: true }).returning();
    const [incident] = await db.insert(budgetIncidents).values({ companyId: f.companyId, policyId: policy.id, scopeType: "company",
      scopeId: f.companyId, metric: "billed_cents", windowKind: "calendar_month_utc", windowStart: new Date(Date.now() - 86_400_000),
      windowEnd: new Date(Date.now() + 86_400_000), thresholdType: "hard", amountLimit: 1, amountObserved: 0,
      createdAt: new Date(Date.now() - 120_000) }).returning();
    expect(await markBudgetCancelledWorkForResume(db, { companyId: f.companyId, scopeType: "company", scopeId: f.companyId,
      incidentId: incident.id, incidentOpenedAt: incident.createdAt, actorUserId: "board" })).toEqual([f.runId]);
    await deliverBudgetResumeContinuations(db);
    expect((await db.select().from(budgetResumeClaims).where(eq(budgetResumeClaims.runId, f.runId)))[0])
      .toMatchObject({ state: "delivered", requestId: expect.any(String) });
    const filed = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      like(agentWakeupRequests.idempotencyKey, "task-retry:budget-resume:%")));
    expect(filed).toEqual([expect.objectContaining({ reason: "task_retry", requestedByActorId: "board",
      payload: expect.objectContaining({ issueId: f.issueId }) })]);
  }, 60_000);
});
