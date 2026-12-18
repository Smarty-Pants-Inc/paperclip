// test-budget:allow-standalone-db: fork-only caught RED for the stale-run gate's silent cancel of a task's last queued retry; the owning run-dispatch suites are upstream files that fork cases may not extend
// Fork: the run-dispatch stale-run gate cancels a queued run with execution_reconciliation_required while the task holds
// an execution recovery that still blocks it (adapters/postgres.ts decideCurrentRunStaleness). On Dec 17 two Fork
// Reviewer tasks lost their review to this: the system stopped the review as superseded (github_review_superseded),
// recovery settled that run's hold under the no-replay policy (replay "blocked", board-owned) and left the task todo,
// and every following run was queued by the recovery sweep and cancelled by the gate, about every ten minutes, until
// a person continued the task. Nothing showed the wait. A gate cancel must leave a driver, or the recovery's own wait,
// named and visible. Real Postgres, the real recovery settlement and the real run-dispatch adapter; nothing is mocked.
import { randomUUID } from "node:crypto";
import { and, eq, inArray, or, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agentWakeupRequests, agents, approvals, companies, createDb, heartbeatRuns, issueApprovals, issueRecoveryActions,
  issueThreadInteractions, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { executionRecoverySettlementNote, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "../services/workspace-restore-recovery-state.js";

describe("the stale-run gate's cancel of a task's last queued retry (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), previousAgentId = randomUUID();
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("stale-run-gate-last-retry-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Gate cancels", issuePrefix: "GTC" });
    await db.insert(agents).values([{ id: agentId, companyId, name: "Fork Reviewer", status: "idle", adapterType: "paperclip_runner" },
      { id: previousAgentId, companyId, name: "Previous Reviewer", status: "idle", adapterType: "paperclip_runner" }]);
  }, 180_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  // The note the settlement pass leaves on a hold whose task moved on: it describes a closure, not a next action.
  const WAIT = executionRecoverySettlementNote({ current: false, cause: "native_continuation_requires_reconciliation", workspaceRestoreFailed: false });

  /**
   * A task whose review run the system stopped, and the hold recovery left on that run. `superseded` is the Dec 17
   * shape, made by the real settlement pass: an active board-owned watchdog hold on a review stopped as superseded,
   * which the pass settles with replay blocked, leaving the task todo. Otherwise the stopped run was the previous
   * assignee's, the task has moved on to this agent, and the hold is the one the pass leaves then (resolved, replay
   * blocked, not continued: the task changed), owned as given.
   * Then the run that follows: a queued continuation, or a retry of the stopped run itself.
   */
  async function heldTask(options: { superseded?: boolean; ownerType?: "board" | "user" | "system"; retryOfSource?: boolean;
    continuationOfSource?: boolean; personTookHold?: boolean; workspaceSave?: "scheduled" | "exhausted" | "exhausted-refused"; otherQueuedRun?: boolean; queuedWake?: boolean; contextWake?: boolean;
    monitor?: boolean } = {}) {
    const issueId = randomUUID(), sourceRunId = randomUUID(), followingId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Review pull request", status: "todo", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: sourceRunId, companyId, agentId: options.superseded ? agentId : previousAgentId,
      status: options.superseded ? "cancelled" : "failed",
      runtimeMode: "native", nativeIssueId: issueId, errorCode: options.superseded ? "github_review_superseded" : "process_lost",
      finishedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
    const ownerType = options.ownerType ?? "board";
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: options.superseded ? "active" : "resolved", outcome: options.superseded ? null : "cancelled", ownerType,
      ownerUserId: ownerType === "user" ? "user-reviewer" : null,
      returnOwnerAgentId: options.superseded ? agentId : previousAgentId,
      cause: "native_continuation_requires_reconciliation", fingerprint: sourceRunId, nextAction: options.superseded ? "Inspect the stopped review run before continuing." : WAIT,
      evidence: { runId: sourceRunId, ...(options.superseded ? {} : { automaticRecovery: {
        runId: sourceRunId, replay: "blocked", actionOutcome: "unknown", recordedAt: new Date().toISOString() } }) },
    }).returning();
    if (options.superseded) {
      await settleUnrecoverableExecutions(db, new Date());
      const [settled] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id));
      expect(settled).toMatchObject({ status: "resolved", outcome: "cancelled",
        evidence: { automaticRecovery: { replay: "blocked", runId: sourceRunId } } });
      expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]!.status).toBe("todo");
      // The same run's native-workspace hold, as legacy-execution-recovery.ts writes it for a stopped native run with
      // retained files: resolved as blocked, replay blocked, a restore obligation, and its saved-work recovery.
      if (options.workspaceSave) await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
        kind: "active_run_watchdog", status: "resolved", outcome: "blocked", ownerType: "board", attemptCount: 1,
        cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${sourceRunId}`, resolvedAt: new Date(),
        nextAction: "Paperclip is saving the files from the stopped run.",
        evidence: { runId: sourceRunId, originalFailureCode: "github_review_superseded", workspaceRestoreFailure: "restore_failed",
          workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA }, continuationDelivery: "invalidated",
          workspaceRecovery: { runId: sourceRunId, requestIds: [] },
          systemRecovery: options.workspaceSave === "scheduled" ? createSystemRecovery(sourceRunId)
            : { ...createSystemRecovery(sourceRunId), state: "exhausted", attempts: 1, revision: 2,
              failure: { code: "source_unavailable", retryClass: "use_alternative_strategy", evidenceFingerprint: "source" } },
          // The retained-hold fallback refused for good: a newer writer owns the workspace, and it is never touched.
          ...(options.workspaceSave === "exhausted-refused" ? { retainedSourceFallbackCheck: { reason: "workspace_authority_changed",
            checks: 3, nextCheckAt: null } } : {}),
          automaticRecovery: { policy: settled!.evidence.automaticRecovery && (settled!.evidence.automaticRecovery as { policy: string }).policy,
            runId: sourceRunId, replay: "blocked", actionOutcome: "unknown", recordedAt: new Date().toISOString() } } });
      if (options.personTookHold) await db.update(issueRecoveryActions).set({ ownerType: "user", ownerUserId: "user-reviewer" })
        .where(eq(issueRecoveryActions.id, hold!.id));
    }
    await db.insert(heartbeatRuns).values({ id: followingId, companyId, agentId, status: "queued",
      ...(options.retryOfSource ? { retryOfRunId: sourceRunId, scheduledRetryReason: "transient_failure_retry", scheduledRetryAttempt: 1 } : {}),
      contextSnapshot: { issueId, wakeReason: options.retryOfSource ? "transient_failure_retry" : "issue_continuation_needed",
        ...(options.continuationOfSource ? { previousRunId: sourceRunId } : {}) } });
    await db.update(issues).set({ executionRunId: followingId }).where(eq(issues.id, issueId));
    if (options.otherQueuedRun) await db.insert(heartbeatRuns).values({ id: randomUUID(), companyId, agentId, status: "queued",
      contextSnapshot: { issueId, wakeReason: "issue_commented" } });
    if (options.queuedWake) await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "queued", payload: { issueId } });
    if (options.contextWake) await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", payload: { _paperclipWakeContext: { issueId } } });
    if (options.monitor) await db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 600_000) }).where(eq(issues.id, issueId));
    if (!options.workspaceSave) expect(await getExecutionBlocker(db, companyId, issueId)).toMatchObject({ recoveryActionId: hold!.id });
    return { issueId, sourceRunId, followingId, holdId: hold!.id };
  }

  const gate = (runId: string) => createRunDispatch(db).cancelStaleQueuedRun({ companyId, runId, expectedStatus: "queued", now: new Date() });
  const cardsFor = async (issueId: string) => ({
    interactions: await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId)),
    approvals: await db.select({ id: approvals.id }).from(issueApprovals).innerJoin(approvals, eq(approvals.id, issueApprovals.approvalId))
      .where(eq(issueApprovals.issueId, issueId)),
  });

  /** What is left to act on the task: its live runs and unfinished wakes, and its status and unblock owner. */
  async function leftFor(issueId: string) {
    const runs = await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.status, ["queued", "running", "scheduled_retry"]),
      or(eq(heartbeatRuns.nativeIssueId, issueId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)));
    const wakes = await db.select({ id: agentWakeupRequests.id, status: agentWakeupRequests.status }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), inArray(agentWakeupRequests.status, ["queued", "claimed", "deferred_issue_execution"]),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    return { runs, wakes, issue: issue! };
  }

  it("lets the work that follows a superseded review run, settling its hold with a receipt and no card", async () => {
    const { issueId, sourceRunId, followingId, holdId } = await heldTask({ superseded: true });
    expect(await gate(followingId)).toMatchObject({ outcome: "not_stale" });
    const left = await leftFor(issueId);
    expect(left.runs).toEqual([{ id: followingId, status: "queued" }]);
    expect(left.issue).toMatchObject({ status: "todo", executionRunId: followingId });
    expect(left.issue.unblockDescriptor ?? null).toBeNull();
    expect(await getExecutionBlocker(db, companyId, issueId)).toBeNull();
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId));
    expect(hold!.evidence).toMatchObject({ automaticRecovery: { replay: "superseded", runId: sourceRunId },
      supersededReview: { sourceRunId, followingRunId: followingId } });
    const settled = await db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "issue.execution_recovery_settled")));
    expect(settled.map(row => row.details)).toContainEqual(expect.objectContaining({ recoveryActionId: holdId, outcome: "superseded",
      followingRunId: followingId }));
    expect(await cardsFor(issueId)).toEqual({ interactions: [], approvals: [] });
    // The settled hold still refuses a retry of the superseded review itself.
    const retryId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: retryId, companyId, agentId, status: "queued", retryOfRunId: sourceRunId,
      scheduledRetryReason: "transient_failure_retry", scheduledRetryAttempt: 1,
      contextSnapshot: { issueId, wakeReason: "transient_failure_retry" } });
    expect(await gate(retryId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    expect((await leftFor(issueId)).issue.status).toBe("todo");
  }, 120_000);

  it.each([{ retryOfSource: true }, { continuationOfSource: true }])(
    "still refuses a run that carries on from the superseded review, after following work settled its hold (%o)", async options => {
      const first = await heldTask({ superseded: true });
      expect(await gate(first.followingId)).toMatchObject({ outcome: "not_stale" });
      const carryOn = randomUUID();
      await db.insert(heartbeatRuns).values({ id: carryOn, companyId, agentId, status: "queued",
        ...(options.retryOfSource ? { retryOfRunId: first.sourceRunId, scheduledRetryReason: "transient_failure_retry", scheduledRetryAttempt: 1 } : {}),
        contextSnapshot: { issueId: first.issueId, wakeReason: "issue_continuation_needed",
          ...(options.continuationOfSource ? { previousRunId: first.sourceRunId } : {}) } });
      expect(await gate(carryOn)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    }, 120_000);

  it("lets the follower run when the superseded run's native-workspace save is exhausted and the fallback refused for good (the record)",
    async () => {
      const { issueId, sourceRunId, followingId } = await heldTask({ superseded: true, workspaceSave: "exhausted-refused" });
      expect(await gate(followingId)).toMatchObject({ outcome: "not_stale" });
      const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      expect(holds.map(hold => (hold.evidence.automaticRecovery as { replay?: string }).replay)).toEqual(["superseded", "superseded"]);
      const [workspace] = holds.filter(hold => hold.fingerprint === `native-workspace:${sourceRunId}`);
      expect(workspace).toMatchObject({ status: "resolved", outcome: "blocked",
        evidence: { systemRecovery: { state: "exhausted" }, supersededReview: { sourceRunId, followingRunId: followingId } } });
      expect(await getExecutionBlocker(db, companyId, issueId)).toBeNull();
      expect((await leftFor(issueId)).issue).toMatchObject({ status: "todo", executionRunId: followingId });
      expect(await cardsFor(issueId)).toEqual({ interactions: [], approvals: [] });
    }, 120_000);

  it.each(["scheduled", "exhausted"] as const)(
    "never releases the superseded run's native-workspace hold while its save is %s (pending, or exhausted with the fallback still to check), and leaves the task to that recovery",
    async workspaceSave => {
      const { issueId, sourceRunId, followingId } = await heldTask({ superseded: true, workspaceSave });
      const [before] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
        eq(issueRecoveryActions.fingerprint, `native-workspace:${sourceRunId}`)));
      expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
      const [after] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, before!.id));
      // Not released: still the dispatch fence, still owed to saved-work recovery. (The gate's existing older-run check
      // may add its recheck marker, freshContinuationCheck; nothing else changes.)
      const { freshContinuationCheck: _check, ...afterEvidence } = after!.evidence;
      expect({ ...after, evidence: afterEvidence, updatedAt: null }).toEqual({ ...before, updatedAt: null });
      expect(await getExecutionBlocker(db, companyId, issueId)).toMatchObject({ recoveryActionId: before!.id });
      // That recovery still drives the task: no blocked projection, no card.
      expect((await leftFor(issueId)).issue).toMatchObject({ status: "todo", unblockDescriptor: null });
      expect(await cardsFor(issueId)).toEqual({ interactions: [], approvals: [] });
    }, 120_000);

  it("never settles a superseded review's hold that a person took, and shows that person's wait", async () => {
    const { issueId, followingId, holdId } = await heldTask({ superseded: true, personTookHold: true });
    expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId));
    expect(hold!.evidence).toMatchObject({ automaticRecovery: { replay: "blocked" } });
    expect((await leftFor(issueId)).issue).toMatchObject({ status: "blocked", unblockDescriptor: { owner: { userId: "user-reviewer" } } });
  }, 120_000);

  it("still refuses a continuation of the superseded review run before its hold is settled", async () => {
    const { issueId, followingId, holdId } = await heldTask({ superseded: true, continuationOfSource: true, otherQueuedRun: true });
    expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId));
    expect(hold!.evidence).toMatchObject({ automaticRecovery: { replay: "blocked" } });
    expect((await leftFor(issueId)).issue.status).toBe("todo");
  }, 120_000);

  it("still refuses a retry of the superseded review run itself", async () => {
    const { issueId, followingId, holdId } = await heldTask({ superseded: true, retryOfSource: true, otherQueuedRun: true });
    expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId));
    expect(hold!.evidence).toMatchObject({ automaticRecovery: { replay: "blocked" } });
    expect((await leftFor(issueId)).issue.status).toBe("todo");
  }, 120_000);

  it.each([["board", "board"], ["user", { userId: "user-reviewer" }]] as const)(
    "shows a %s-owned recovery's wait as itself when the gate cancels the task's last run", async (ownerType, owner) => {
      const { issueId, followingId, holdId } = await heldTask({ ownerType });
      expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
      const left = await leftFor(issueId);
      expect(left.runs).toEqual([]);
      expect(left.wakes).toEqual([]);
      // Never a silent todo: the task waits for the recovery's owner, named, with its next action. Blocked also takes it out
      // of the recovery sweep that queued a new run for the gate to cancel.
      // The descriptor names the route a person uses, not only the closure note.
      expect(left.issue).toMatchObject({ status: "blocked", unblockDescriptor: { owner } });
      const action = String((left.issue.unblockDescriptor as { action?: unknown }).action);
      expect(action).toContain(WAIT);
      expect(action).toMatch(/Retry|Send a message to continue this task/);
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId));
      expect(hold!.evidence).toMatchObject({ gateCancelBlock: { runId: followingId, previousStatus: "todo",
        statusVersion: left.issue.statusVersion } });
      const activity = await db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId), eq(activityLog.action, "issue.updated")));
      expect(activity.map(row => row.details)).toContainEqual(expect.objectContaining({ status: "blocked", previousStatus: "todo",
        reason: "execution_reconciliation_required", recoveryActionId: holdId, unblockOwner: owner }));
    }, 120_000);

  it.each([{ otherQueuedRun: true }, { queuedWake: true }, { contextWake: true }, { monitor: true }, { ownerType: "system" as const }])(
    "leaves the task as it was while another run, a wake, a monitor or the system's own recovery drives it (%o)", async options => {
      const { issueId, followingId } = await heldTask(options);
      expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
      const left = await leftFor(issueId);
      if (options.otherQueuedRun || options.queuedWake) expect(left.runs.length + left.wakes.length).toBeGreaterThan(0);
      expect(left.issue.status).toBe("todo");
      expect(left.issue.unblockDescriptor ?? null).toBeNull();
      expect(await cardsFor(issueId)).toEqual({ interactions: [], approvals: [] });
    }, 120_000);
});
