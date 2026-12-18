// test-budget:allow-standalone-db: fork-only caught RED for the stale-run gate's silent cancel of a task's last queued retry; the owning run-dispatch suites are upstream files that fork cases may not extend
// Fork: the run-dispatch stale-run gate cancels a queued run with execution_reconciliation_required while the task holds
// an execution recovery that still blocks it (adapters/postgres.ts decideCurrentRunStaleness). On Dec 17 two Fork
// Reviewer tasks lost their review to this: the system stopped the review as superseded (github_review_superseded),
// recovery settled that run's hold under the no-replay policy (replay "blocked", board-owned) and left the task todo,
// and every following run was queued by the recovery sweep and cancelled by the gate, about every ten minutes, until
// a person continued the task. The work that follows a superseded review must run; the superseded review itself must
// never run again. Real Postgres, the real recovery settlement and the real run-dispatch adapter; nothing is mocked.
import { randomUUID } from "node:crypto";
import { and, eq, inArray, or, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agentWakeupRequests, agents, approvals, companies, createDb, environmentLeases, heartbeatRuns, issueApprovals, issueRecoveryActions,
  issueThreadInteractions, issues } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { executionRecoverySettlementNote, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "../services/workspace-restore-recovery-state.js";
import { retainedWorkspaceCandidates } from "../services/workspace-recovery.js";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";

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
  type WorkspaceSave = "scheduled" | "exhausted" | "exhausted-refused" | "exhausted-other-refusal" | "exhausted-overdue"
    | "exhausted-new-generation" | "exhausted-late-receipt";
  async function heldTask(options: { superseded?: boolean; ownerType?: "board" | "user"; retryOfSource?: boolean;
    continuationOfSource?: boolean; personTookHold?: boolean; waitingInput?: boolean; uncertainWrite?: boolean;
    newerReview?: "user" | "system";
    orphanCheck?: boolean; workspaceSave?: WorkspaceSave; otherQueuedRun?: boolean } = {}) {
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
      if (options.workspaceSave) {
        const save = options.workspaceSave;
        const systemRecovery = save === "scheduled" ? createSystemRecovery(sourceRunId)
          : { ...createSystemRecovery(sourceRunId), state: "exhausted" as const, attempts: 1, revision: 2,
            failure: { code: "source_unavailable", retryClass: "use_alternative_strategy", evidenceFingerprint: "source" } };
        const checkedAt = Date.now() - 60_000;
        // The retained-hold fallback's check marker (workspace-recovery-fallback.ts): refused for good as
        // workspace_authority_changed (a newer writer owns the workspace, never touched), for this save's generation.
        // The variants: another refusal, a check still due, a check of an older generation, and lease evidence after it.
        const check = save === "scheduled" || save === "exhausted" ? undefined : {
          generationId: save === "exhausted-new-generation" ? randomUUID() : systemRecovery.generationId,
          reason: save === "exhausted-other-refusal" ? "last_save_missing" : "workspace_authority_changed",
          checks: 3, checkedAt, nextCheckAt: save === "exhausted-overdue" ? Date.now() - 1_000 : null };
        // The stopped run's remote workspace reference and its lease, as the native runtime records them.
        const leaseId = randomUUID();
        await db.update(heartbeatRuns).set({ runnerProfileJson: { remoteWorkspace: { schema: remoteWorkspaceRunReferenceSchema.shape.schema.value,
          workspaceId: randomUUID(), leaseId, providerLeaseId: "sandbox-1", remoteCwd: "/workspace", epoch: 1, state: "prepared",
          snapshotId: null } } }).where(eq(heartbeatRuns.id, sourceRunId));
        await db.insert(environmentLeases).values({ id: leaseId, companyId, heartbeatRunId: sourceRunId, status: "released",
          updatedAt: save === "exhausted-late-receipt" ? new Date() : new Date(checkedAt - 60_000) });
        await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId,
          kind: "active_run_watchdog", status: "resolved", outcome: "blocked", ownerType: "board", attemptCount: 1,
          cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${sourceRunId}`, resolvedAt: new Date(),
          nextAction: "Paperclip is saving the files from the stopped run.",
          evidence: { runId: sourceRunId, originalFailureCode: "github_review_superseded", workspaceRestoreFailure: "restore_failed",
            workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA }, continuationDelivery: "invalidated",
            workspaceRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA.replace("workspace-restore-recovery", "workspace-recovery"),
              runId: sourceRunId, status: "blocked", stage: "verifying_stop", attempt: 1, requestIds: [] }, systemRecovery,
            ...(check ? { retainedSourceFallbackCheck: check } : {}),
            // An exact-recovery recheck left by an earlier gate cancel; nothing can act on it for a superseded review.
            ...(options.orphanCheck ? { freshContinuationCheck: { kind: "exact_recovery_pending", reason: "saved_work_recovery_running",
              checks: 2, firstPendingAt: checkedAt, nextCheckAt: checkedAt + 60_000 } } : {}),
            automaticRecovery: { policy: (settled!.evidence.automaticRecovery as { policy: string }).policy,
              runId: sourceRunId, replay: "blocked", actionOutcome: "unknown", recordedAt: new Date().toISOString() } } });
      }
      // The newer push's review request, saved behind the task by its inbound owner (chat-channels/inbound/wakeups.ts):
      // keyed chat-inbound, with the new delivery's comment; 'user' when the GitHub actor maps to a linked person.
      if (options.newerReview) {
        const commentId = randomUUID();
        await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
          reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: options.newerReview,
          requestedByActorId: options.newerReview === "user" ? "user-pusher" : "github", idempotencyKey: `chat-inbound:${randomUUID()}`,
          payload: { issueId, wakeCommentId: commentId, _paperclipWakeContext: { issueId, wakeReason: "issue_commented",
            wakeCommentId: commentId, wakeCommentIds: [commentId] } } });
      }
      // A GitHub write of the stopped review whose outcome is unknown (dispatched, never completed).
      if (options.uncertainWrite) await db.update(heartbeatRuns).set({ resultJson: { apiToolReceipts: {
        "github.submit_review": { state: "dispatched" } } } }).where(eq(heartbeatRuns.id, sourceRunId));
      // A person's comment saved behind the task while it was held.
      if (options.waitingInput) await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand",
        triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
        requestedByActorId: "user-reviewer", payload: { issueId, commentId: randomUUID() } });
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

  it.each(["scheduled", "exhausted", "exhausted-other-refusal", "exhausted-overdue", "exhausted-new-generation", "exhausted-late-receipt"] as const)(
    "never releases the superseded run's native-workspace hold while it still owes work (%s), and leaves the task to that recovery",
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

  it("leaves the superseded run's native-workspace hold to the recovery worker while a person's comment waits behind it",
    async () => {
      const { issueId, sourceRunId, followingId } = await heldTask({ superseded: true, workspaceSave: "exhausted-refused", waitingInput: true });
      const [workspace] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
        eq(issueRecoveryActions.fingerprint, `native-workspace:${sourceRunId}`)));
      // The worker's own obligation selection, paged as the worker pages it (five rows per page, by action id).
      const workerHas = async () => {
        for (let cursor: string | undefined, page = 0; page < 100; page += 1) {
          const rows = await retainedWorkspaceCandidates(db, cursor, false, true);
          if (rows.some(row => row.action.id === workspace!.id)) return true;
          if (rows.length === 0) return false;
          cursor = rows.at(-1)!.action.id;
        }
        return false;
      };
      // The recovery worker selects the hold for the waiting input (its obligation), before and after the gate.
      expect(await workerHas()).toBe(true);
      expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
      expect(await workerHas()).toBe(true);
      const [after] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, workspace!.id));
      expect(after!.evidence).toMatchObject({ automaticRecovery: { replay: "blocked" } });
      expect(after!.evidence.supersededReview).toBeUndefined();
      // One answer waits for the person (their saved comment), and no run of the old review exists or was queued.
      const waiting = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
      expect(waiting).toHaveLength(1);
      expect((await leftFor(issueId)).runs).toEqual([]);
      const carryOn = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        or(eq(heartbeatRuns.retryOfRunId, sourceRunId), sql`${heartbeatRuns.contextSnapshot}::text like ${`%${sourceRunId}%`}`)));
      expect(carryOn).toEqual([]);
    }, 120_000);

  it.each(["system", "user"] as const)(
    "yields a run without its own message to the newer review's saved request (%s actor), which then runs with its own delivery",
    async actor => {
      const { issueId, sourceRunId, followingId } = await heldTask({ superseded: true, workspaceSave: "exhausted-refused", newerReview: actor });
      const [request] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
      // The commentless follower would inherit the superseded run's delivery: it yields.
      expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
      const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      expect(holds.map(hold => (hold.evidence.automaticRecovery as { replay?: string }).replay)).toEqual(["superseded", "superseded"]);
      expect(await getExecutionBlocker(db, companyId, issueId)).toBeNull();
      // The task is free for the request's inbound owner (the receipt pass's release conditions): no execution run, no
      // live run, the latest run terminal, and the request still saved with its comment.
      const left = await leftFor(issueId);
      expect(left.issue.executionRunId).toBeNull();
      expect(left.runs).toEqual([]);
      expect(left.wakes.map(wake => wake.id)).toEqual([request!.id]);
      // Another run without a message (the assigned-work sweep) also yields while the request waits.
      const sweepRunId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: sweepRunId, companyId, agentId, status: "queued",
        contextSnapshot: { issueId, wakeReason: "issue_continuation_needed" } });
      await db.update(issues).set({ executionRunId: sweepRunId }).where(eq(issues.id, issueId));
      expect(await gate(sweepRunId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
      expect((await leftFor(issueId)).issue.executionRunId).toBeNull();
      // The owner queues the newer review with the NEW comment; it passes the gate.
      const comment = (request!.payload as { wakeCommentId: string }).wakeCommentId;
      const newerRunId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: newerRunId, companyId, agentId, status: "queued", wakeupRequestId: request!.id,
        contextSnapshot: { issueId, wakeReason: "issue_commented", wakeCommentId: comment, wakeCommentIds: [comment] } });
      await db.update(issues).set({ executionRunId: newerRunId }).where(eq(issues.id, issueId));
      expect(await gate(newerRunId)).toMatchObject({ outcome: "not_stale" });
      const carryOn = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        or(eq(heartbeatRuns.retryOfRunId, sourceRunId), sql`${heartbeatRuns.contextSnapshot}::text like ${`%${sourceRunId}%`}`)));
      expect(carryOn).toEqual([]);
      expect(await cardsFor(issueId)).toEqual({ interactions: [], approvals: [] });
    }, 120_000);

  it("keeps the fence of a superseded review's write whose outcome is unknown", async () => {
    const { issueId, sourceRunId, followingId } = await heldTask({ superseded: true, workspaceSave: "exhausted-refused", uncertainWrite: true });
    expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const workspace = holds.find(hold => hold.fingerprint === `native-workspace:${sourceRunId}`);
    expect(workspace!.evidence).toMatchObject({ automaticRecovery: { replay: "blocked" } });
    expect(await getExecutionBlocker(db, companyId, issueId)).not.toBeNull();
  }, 120_000);

  it("retires an orphaned exact-recovery recheck with the superseded review's hold, without replay", async () => {
    const { issueId, sourceRunId, followingId } = await heldTask({ superseded: true, workspaceSave: "exhausted-refused", orphanCheck: true });
    expect(await gate(followingId)).toMatchObject({ outcome: "not_stale" });
    const [workspace] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.fingerprint, `native-workspace:${sourceRunId}`)));
    expect(workspace!.evidence.freshContinuationCheck).toBeUndefined();
    expect(workspace!.evidence).toMatchObject({ automaticRecovery: { replay: "superseded" },
      supersededReview: { followingRunId: followingId, retiredCheck: { kind: "exact_recovery_pending" } } });
    expect(workspace!.evidence.freshContinuation).toBeUndefined();
  }, 120_000);

  it("never settles a superseded review's hold that a person took", async () => {
    const { followingId, holdId } = await heldTask({ superseded: true, personTookHold: true });
    expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId));
    expect(hold!.evidence).toMatchObject({ automaticRecovery: { replay: "blocked" } });
    expect(hold).toMatchObject({ ownerUserId: "user-reviewer" });
  }, 120_000);

  it.each([{ otherQueuedRun: true }, { otherQueuedRun: false }])(
    "still refuses a continuation of the superseded review run before its hold is settled, never continues the old review, and shows no card (%o)",
    async ({ otherQueuedRun }) => {
      const { issueId, followingId, holdId } = await heldTask({ superseded: true, continuationOfSource: true, otherQueuedRun });
      const runsBefore = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
      expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId));
      expect(hold!.evidence).toMatchObject({ automaticRecovery: { replay: "blocked" } });
      // No fresh continuation of the old review: no new run, no continuation recorded on its hold.
      expect(hold!.evidence.freshContinuation).toBeUndefined();
      expect(hold!.evidence.freshContinuationCheck).toBeUndefined();
      const runsAfter = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
      expect(runsAfter.length).toBe(runsBefore.length);
      expect((await leftFor(issueId)).issue).toMatchObject({ status: "todo", unblockDescriptor: null });
      expect(await cardsFor(issueId)).toEqual({ interactions: [], approvals: [] });
    }, 120_000);

  it("still refuses a retry of the superseded review run itself", async () => {
    const { issueId, followingId, holdId } = await heldTask({ superseded: true, retryOfSource: true, otherQueuedRun: true });
    expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId));
    expect(hold!.evidence).toMatchObject({ automaticRecovery: { replay: "blocked" } });
    expect((await leftFor(issueId)).issue.status).toBe("todo");
  }, 120_000);

  it("still holds the run that follows an ordinary stopped run: only a superseded review's hold is settled", async () => {
    const { issueId, followingId, holdId } = await heldTask({ ownerType: "board" });
    const [before] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId));
    expect(await gate(followingId)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    const [after] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId));
    expect(after!.evidence).toMatchObject({ automaticRecovery: { replay: "blocked" } });
    expect(after!.evidence.supersededReview).toBeUndefined();
    expect(after!.status).toBe(before!.status);
    expect((await leftFor(issueId)).issue).toMatchObject({ status: "todo", unblockDescriptor: null });
  }, 120_000);
});
