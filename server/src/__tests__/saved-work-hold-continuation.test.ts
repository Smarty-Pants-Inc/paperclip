import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, createDb, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
  workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";

// A native run stops (fails, or is cancelled because its work was superseded) while its files are being kept by a
// system-owned hold. System recovery then saves the files: its state is `complete`. Nothing but the disposition and
// backlog passes can decide the hold after that. Real PostgreSQL and the production passes.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a hold whose saved-work recovery is complete", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let companyId = "", agentId = "", userId = "";
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("saved-work-hold-continuation-");
    db = createDb(database.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "SWH",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  type Save = "complete" | "running" | "none";
  /** One system-owned hold for the run's files, in the shape the run's stop recorded it. */
  async function hold(f: { issueId: string; runId: string; errorCode: string }, input: { fingerprint: string;
    returnOwner: boolean; save: Save; staleCheck?: boolean; settledBlocked?: boolean }) {
    const finishedAt = new Date(Date.now() - 20 * 60_000);
    const [row] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      status: input.settledBlocked ? "resolved" : "active", outcome: input.settledBlocked ? "blocked" : null,
      resolvedAt: input.settledBlocked ? finishedAt : null, ownerType: "system", returnOwnerAgentId: input.returnOwner ? agentId : null,
      cause: "native_continuation_requires_reconciliation", fingerprint: input.fingerprint, nextAction: "Recovering saved work…",
      maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId: f.runId, originalFailureCode: f.errorCode, nativeFailureBlock: { runId: f.runId, statusVersion: 4 },
        ...(input.settledBlocked ? { automaticRecovery: { policy: "preserve_without_replay_v1", runId: f.runId, replay: "blocked",
          actionOutcome: "unknown", recordedAt: finishedAt.toISOString() } } : {}),
        workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [] },
        ...(input.save === "none" ? {} : { systemRecovery: { ...createSystemRecovery(f.runId), state: input.save, phase: "reconcile_effects" } }),
        ...(input.save === "complete" ? { workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: f.runId,
          status: "recovered", stage: "saving_receipts", attempt: 1, attemptLimit: 6, retryable: true, requestIds: [] } } : {}),
        ...(input.staleCheck ? { freshContinuationCheck: { kind: "exact_recovery_pending", reason: "workspace_recovery_owns_restore",
          checks: 3, checkedAt: Date.now() - 120_000, nextCheckAt: Date.now() - 1_000, firstPendingAt: Date.now() - 300_000 } } : {}) } })
      .returning();
    return row!;
  }

  async function stoppedRun(input: { status: "failed" | "cancelled"; errorCode: string; wakeReason: string }) {
    const issueId = randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 20 * 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the pull request", status: "blocked",
      assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: input.status, errorCode: input.errorCode, error: input.errorCode,
      startedAt: new Date(finishedAt.getTime() - 5 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 6 * 60_000),
      responsibleUserId: userId, nativePhase: "terminal_failure", contextSnapshot: { issueId, wakeReason: input.wakeReason } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    return { issueId, runId, errorCode: input.errorCode };
  }

  /** System recovery copied the run's saved files back into the task workspace (its recorded end state). */
  async function copiedBack(f: { issueId: string; runId: string }, holdId: string) {
    const now = new Date();
    const [copy] = await db.insert(workspaceOperations).values({ companyId, issueId: f.issueId, heartbeatRunId: f.runId,
      phase: "workspace_recovery", status: "succeeded", finishedAt: now,
      metadata: { recoveryActionId: holdId, storage: "remote_workspace", generation: 1 } }).returning();
    await db.insert(workspaceOperations).values({ companyId, issueId: f.issueId, heartbeatRunId: f.runId,
      phase: "workspace_finalize", status: "succeeded", finishedAt: now,
      metadata: { owningService: "workspace_recovery", preservationOperationIds: [copy!.id] } });
    const current = await read(holdId);
    await db.update(issueRecoveryActions).set({ evidence: { ...current.evidence,
      systemRecovery: { ...(current.evidence.systemRecovery as object), preservationOperationIds: [copy!.id] } } })
      .where(eq(issueRecoveryActions.id, holdId));
  }

  async function passes() {
    resetBacklogContinuationPacingForTests(db);
    await settleUnrecoverableExecutions(db);
    await continueHeldExecutions(db);
  }
  const read = async (id: string) => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, id)))[0]!;
  /** The hold was decided after its save: settled, continued, or checked again (not left exactly as the save left it). */
  const decided = (before: typeof issueRecoveryActions.$inferSelect, after: typeof issueRecoveryActions.$inferSelect) =>
    after.status !== "active" || Boolean(after.evidence.freshContinuation)
    || JSON.stringify(after.evidence.freshContinuationCheck ?? null) !== JSON.stringify(before.evidence.freshContinuationCheck ?? null);

  it("a failed run's hold with a completed save and a stale wait-for-recovery check is decided again", async () => {
    const f = await stoppedRun({ status: "failed", errorCode: "adapter_failed", wakeReason: "issue_assigned" });
    const before = await hold(f, { fingerprint: `native-continuation:${f.runId}`, returnOwner: true, save: "complete", staleCheck: true });
    await passes();
    const after = await read(before.id);
    expect((after.evidence.freshContinuationCheck as { reason?: string } | undefined)?.reason,
      "no longer waiting for a recovery that has completed").not.toBe("workspace_recovery_owns_restore");
    expect(decided(before, after)).toBe(true);
  }, 60_000);

  it("a superseded run's two holds with completed saves are settled without continuing it, and its own block is lifted", async () => {
    const f = await stoppedRun({ status: "cancelled", errorCode: "github_review_superseded", wakeReason: "External chat message received" });
    const continuation = await hold(f, { fingerprint: `native-continuation:${f.runId}`, returnOwner: true, save: "complete" });
    // Only one hold of a task is active at a time: the files' no-replay hold was settled as blocked beside it.
    const workspace = await hold(f, { fingerprint: `native-workspace:${f.runId}`, returnOwner: false, save: "complete", settledBlocked: true });
    await copiedBack(f, workspace.id);
    // The replacement review's assignment, saved behind the holds.
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId: f.issueId, replacesSupersededReviewRunId: f.runId, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_assigned" } } });
    await passes();
    expect(decided(continuation, await read(continuation.id)), "the active hold is decided after its save").toBe(true);
    void workspace;
    const still = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      eq(issueRecoveryActions.status, "active")));
    expect(still.map(row => row.fingerprint), "no hold stays active with nothing left to decide it").toEqual([]);
    // The person sees a route, or nothing blocks the replacement any more.
    const blocker = await getExecutionBlocker(db, companyId, f.issueId);
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    // The run's own failure block is lifted, and its settled no-replay files hold (files copied back) no longer holds
    // the same agent's replacement review.
    expect({ blocker: blocker && { nextAction: blocker.nextAction, canRetry: blocker.canRetry, canContinue: blocker.canContinue },
      status: task!.status }, "nothing holds the replacement review").toEqual({ status: "todo", blocker: null });
    // The replacement review's saved assignment starts (run admission is closed, so its run stays queued).
    closeProcessRunAdmission();
    try {
      const heartbeat = heartbeatService(db);
      for (let i = 0; i < 2; i++) {
        await heartbeat.resumeDeferredExecutionReceipts({});
        await heartbeat.reconcileStrandedAssignedIssues({ companyId });
      }
    } finally { resetProcessRunAdmissionForTests(); }
    const replacements = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`,
      sql`${heartbeatRuns.id} <> ${f.runId}`));
    expect(replacements.map(run => run.status), "the replacement review runs once").toEqual(["queued"]);
    // The superseded review is settled, not continued: its replacement is already queued (a continuation would review
    // the old head again).
    expect(holds.filter(h => h.outcome === "restored" || h.evidence.freshContinuation).map(h => h.fingerprint.split(":")[0]),
      "the superseded review is not continued").toEqual([]);
  }, 60_000);

  it.each([
    ["a stop that was not a superseded review", { errorCode: "user_cancelled", ownerType: "system", replacement: true }],
    ["a files hold a person settled", { errorCode: "github_review_superseded", ownerType: "user", replacement: true }],
    ["a superseded review whose replacement is gone", { errorCode: "github_review_superseded", ownerType: "system", replacement: false }],
  ])("control: %s keeps holding the same agent's next run", async (_name, input) => {
    const f = await stoppedRun({ status: "cancelled", errorCode: input.errorCode, wakeReason: "External chat message received" });
    const workspace = await hold(f, { fingerprint: `native-workspace:${f.runId}`, returnOwner: false, save: "complete", settledBlocked: true });
    await copiedBack(f, workspace.id);
    if (input.replacement) await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment",
      triggerDetail: "system", reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId: f.issueId, replacesSupersededReviewRunId: f.runId, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_assigned" } } });
    await db.update(issueRecoveryActions).set({ ownerType: input.ownerType }).where(eq(issueRecoveryActions.id, workspace.id));
    await db.update(issues).set({ status: "todo" }).where(eq(issues.id, f.issueId));
    expect(await getExecutionBlocker(db, companyId, f.issueId), "the files hold still holds the agent's next run")
      .toMatchObject({ recoveryActionId: workspace.id });
  }, 60_000);

  it("a superseded run's completed-save hold leaves a block somebody chose in place", async () => {
    const f = await stoppedRun({ status: "cancelled", errorCode: "github_review_superseded", wakeReason: "External chat message received" });
    // A newer status decision owns the block: the hold's receipt names an older status version.
    await db.update(issues).set({ statusVersion: 5 }).where(eq(issues.id, f.issueId));
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId: f.issueId, replacesSupersededReviewRunId: f.runId, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_assigned" } } });
    const continuation = await hold(f, { fingerprint: `native-continuation:${f.runId}`, returnOwner: true, save: "complete" });
    await passes();
    expect(await read(continuation.id)).toMatchObject({ status: "resolved", outcome: "cancelled" });
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task!.status, "the newer block stays").toBe("blocked");
  }, 60_000);

  /** The task's hourly cap: six automatic continuations in the last hour. */
  async function capped(issueId: string) {
    for (let i = 0; i < 6; i += 1) await db.insert(activityLog).values({ companyId, actorType: "system", actorId: "x",
      action: "issue.continued_automatically", entityType: "issue", entityId: issueId, details: { outcome: "queued" },
      createdAt: new Date(Date.now() - (5 + i) * 60_000) });
  }
  async function snapshot(issueId: string) {
    const blocker = await getExecutionBlocker(db, companyId, issueId);
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    return { status: task!.status, holds,
      blocker: blocker && { nextAction: blocker.nextAction, canRetry: blocker.canRetry, canContinue: blocker.canContinue } };
  }

  it("control: the incident shape below the cap is continued from its saved work", async () => {
    const f = await stoppedRun({ status: "failed", errorCode: "native_continuation_requires_reconciliation", wakeReason: "issue_assigned" });
    const h = await hold(f, { fingerprint: `native-workspace:${f.runId}`, returnOwner: false, save: "complete" });
    await passes();
    const s = await snapshot(f.issueId);
    expect({ status: s.status, blocker: s.blocker }).toEqual({ status: "todo", blocker: null });
    expect((await read(h.id)).outcome).toBe("restored");
  }, 60_000);

  it("at the cap, a hold with a return owner keeps its hold (the person's route at the cap is a separate change)", async () => {
    const f = await stoppedRun({ status: "failed", errorCode: "adapter_failed", wakeReason: "issue_assigned" });
    await capped(f.issueId);
    const h = await hold(f, { fingerprint: `native-continuation:${f.runId}`, returnOwner: true, save: "complete" });
    await passes();
    const after = await read(h.id);
    expect(after.status, "not settled away").toBe("active");
    expect(after.evidence.freshContinuation).toBeUndefined();
  }, 60_000);

  it("at the cap, the incident shape is never left Blocked with no open hold and no route", async () => {
    const f = await stoppedRun({ status: "failed", errorCode: "native_continuation_requires_reconciliation", wakeReason: "issue_assigned" });
    await capped(f.issueId);
    await hold(f, { fingerprint: `native-workspace:${f.runId}`, returnOwner: false, save: "complete" });
    await passes();
    const s = await snapshot(f.issueId);
    const openHold = s.holds.some(h => ["active", "escalated"].includes(h.status));
    expect(s.status !== "blocked" || openHold || Boolean(s.blocker?.canRetry || s.blocker?.canContinue)).toBe(true);
  }, 60_000);

  it("an unrelated later wake does not stand in for a superseded review's replacement", async () => {
    const f = await stoppedRun({ status: "cancelled", errorCode: "github_review_superseded", wakeReason: "issue_assigned" });
    const continuation = await hold(f, { fingerprint: `native-continuation:${f.runId}`, returnOwner: true, save: "complete" });
    const workspace = await hold(f, { fingerprint: `native-workspace:${f.runId}`, returnOwner: false, save: "complete", settledBlocked: true });
    await copiedBack(f, workspace.id);
    // A later saved wake of the same agent for the task that the Stop did not bind as the replacement.
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId: f.issueId, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_commented" } } });
    await passes();
    expect((await read(continuation.id)).status, "the hold keeps holding").toBe("active");
    expect(await getExecutionBlocker(db, companyId, f.issueId), "the stopped review's holds still hold the task").not.toBeNull();
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task!.status).toBe("blocked");
  }, 60_000);

  it("a superseded review whose replacement is gone is never continued: its saved holds keep holding, and nothing runs", async () => {
    const f = await stoppedRun({ status: "cancelled", errorCode: "github_review_superseded", wakeReason: "issue_assigned" });
    const continuation = await hold(f, { fingerprint: `native-continuation:${f.runId}`, returnOwner: true, save: "complete" });
    const workspace = await hold(f, { fingerprint: `native-workspace:${f.runId}`, returnOwner: false, save: "complete", settledBlocked: true });
    await copiedBack(f, workspace.id);
    await passes();
    closeProcessRunAdmission();
    try {
      const heartbeat = heartbeatService(db);
      await heartbeat.resumeDeferredExecutionReceipts({});
      await heartbeat.reconcileStrandedAssignedIssues({ companyId });
    } finally { resetProcessRunAdmissionForTests(); }
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    expect(holds.filter(h => h.evidence.freshContinuation || h.outcome === "restored"), "no continuation").toEqual([]);
    expect((await read(continuation.id)).status, "the hold keeps holding").toBe("active");
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`)), "no run").toEqual([]);
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(task!.status, "the task stays blocked for a person").toBe("blocked");
  }, 60_000);

  it("releasing a superseded review the system stopped, with no replacement left, keeps its work held", async () => {
    const issueId = randomUUID(), runId = randomUUID();
    const startedAt = new Date(Date.now() - 5 * 60_000), finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the pull request", status: "in_progress",
      assigneeAgentId: agentId, statusVersion: 4 });
    // The system stopped the review as superseded, but its replacement is gone (consumed or cancelled since).
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "cancelled", errorCode: "github_review_superseded",
      error: "A replacement GitHub review is queued for the current head", startedAt, finishedAt, createdAt: startedAt,
      responsibleUserId: userId, nativePhase: "terminal_failure", contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    // The production release of the run's issue execution (its lock and incident decision); the drain after it is not
    // reached when the release records the incident.
    let drained = false;
    await createPostgresWakeQueueAdapter(db, { resolveResponsibleUserId: async () => userId, getRoutineEnv: async () => ({}),
      resolveSessionBeforeForWakeup: async () => null } as never)
      .withIssueExecutionLock({ companyId, runId, now: new Date() }, async () => { drained = true; return { outcome: { kind: "released" }, postCommitEffects: [] }; });
    const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
    const holds = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.status, "active")));
    expect({ status: task!.status, held: holds.length > 0, drained },
      "the stopped review's work is held for recovery, never silently dropped").toEqual({ status: "blocked", held: true, drained: false });
  }, 60_000);

  it.each(([["at the Stop's release", false], ["on a later pass over the saved queue", true]] as const)
    .flatMap(([when, stranded]) => (["unchanged", "a decided hold"] as const).map(settledBy => [when, stranded, settledBy] as const)))(
    "a superseded review's replacement does not start before the stopped review's files are kept (%s, saved-queue pass %s; then %s)",
    async (_when, stranded, settledBy) => {
    const issueId = randomUUID(), runId = randomUUID();
    const startedAt = new Date(Date.now() - 5 * 60_000), finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the pull request", status: "in_progress",
      assigneeAgentId: agentId, statusVersion: 4 });
    // The system stopped the review as superseded. Its workspace is still the one the run prepared: the files it changed
    // are not kept yet (no files hold is recorded on the run).
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "cancelled", errorCode: "github_review_superseded",
      error: "A replacement GitHub review is queued for the current head", startedAt, finishedAt, createdAt: startedAt,
      responsibleUserId: userId, nativePhase: "terminal_failure", contextSnapshot: { issueId, wakeReason: "issue_assigned" },
      runnerProfileJson: { remoteWorkspace: { state: "prepared" } } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: "native_continuation_requires_reconciliation", leaseOwner: null });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    // The replacement review the Stop bound to it, saved behind the stopped run.
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId, replacesSupersededReviewRunId: runId, _paperclipWakeContext: { issueId, wakeReason: "issue_assigned" } } });
    const release = async () => {
      let drained = false;
      await createPostgresWakeQueueAdapter(db, { resolveResponsibleUserId: async () => userId, getRoutineEnv: async () => ({}),
        resolveSessionBeforeForWakeup: async () => null } as never)
        .withIssueExecutionLock({ companyId, runId, now: new Date(), ...(stranded ? { resumeStrandedQueue: true } : {}) },
          async () => { drained = true; return { outcome: { kind: "released" }, postCommitEffects: [] }; });
      return drained;
    };
    expect(await release(), "the replacement waits while the stopped review's files are not kept").toBe(false);
    if (settledBy === "unchanged") {
      // The stopped review's workspace is settled: it ended without changing its files, so it was handed on at its saved
      // version. Nothing is left to keep, and the replacement goes on.
      await db.update(heartbeatRuns).set({ runnerProfileJson: { remoteWorkspace: { state: "saved" } } }).where(eq(heartbeatRuns.id, runId));
    } else {
      // A hold for the stopped review's files was recorded and decided (here the fallback continued from the last save,
      // the files attached). The workspace stays as the run prepared it, with no restore record on the run: that hold,
      // not the release, decided the files.
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
        status: "resolved", outcome: "restored", resolvedAt: new Date(), ownerType: "system", returnOwnerAgentId: null,
        cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${runId}`, nextAction: "Settled",
        maxAttempts: 3, evidence: { runId } });
    }
    expect(await release(), "with nothing left to keep, the replacement goes on").toBe(true);
  }, 60_000);

  it("completed saves the pass leaves with their owner do not starve another task's hold", async () => {
    for (let i = 0; i < 40; i += 1) {
      const g = await stoppedRun({ status: "failed", errorCode: "adapter_failed", wakeReason: "issue_assigned" });
      await hold(g, { fingerprint: `native-workspace:${g.runId}`, returnOwner: false, save: "complete" });
    }
    const f = await stoppedRun({ status: "failed", errorCode: "adapter_failed", wakeReason: "issue_assigned" });
    const before = await hold(f, { fingerprint: `native-continuation:${f.runId}`, returnOwner: true, save: "none", staleCheck: true });
    for (let pass = 0; pass < 3; pass += 1) await settleUnrecoverableExecutions(db);
    expect(decided(before, await read(before.id))).toBe(true);
  }, 120_000);

  it("a completed save the pass leaves with its owner schedules no further disposition passes", async () => {
    await db.update(issueRecoveryActions).set({ status: "resolved", resolvedAt: new Date() })
      .where(eq(issueRecoveryActions.companyId, companyId));
    const g = await stoppedRun({ status: "failed", errorCode: "adapter_failed", wakeReason: "issue_assigned" });
    await hold(g, { fingerprint: `native-workspace:${g.runId}`, returnOwner: false, save: "complete" });
    const { executionControlSchedule } = await import("../services/execution-control-work.js");
    for (let pass = 0; pass < 2; pass += 1) { await settleUnrecoverableExecutions(db); await continueHeldExecutions(db); }
    expect(await executionControlSchedule(db).disposition()).toBeNull();
  }, 60_000);

  it("a completed save whose task already has a later run, one cancelled before it started, is not selected again on every pass", async () => {
    await db.update(issueRecoveryActions).set({ status: "resolved", resolvedAt: new Date() })
      .where(eq(issueRecoveryActions.companyId, companyId));
    const f = await stoppedRun({ status: "failed", errorCode: "adapter_failed", wakeReason: "issue_assigned" });
    const before = await hold(f, { fingerprint: `native-continuation:${f.runId}`, returnOwner: true, save: "complete" });
    // A later run of the task was cancelled before it started: its blocking task was not done yet.
    const laterAt = new Date(Date.now() - 10 * 60_000);
    await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "assignment", issueId: f.issueId,
      nativeIssueId: f.issueId, runtimeMode: "native", status: "cancelled", errorCode: "issue_dependencies_blocked",
      error: "issue_dependencies_blocked", createdAt: laterAt, finishedAt: laterAt, responsibleUserId: userId,
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_assigned" } });
    const { executionControlSchedule } = await import("../services/execution-control-work.js");
    for (let pass = 0; pass < 2; pass += 1) { await settleUnrecoverableExecutions(db); await continueHeldExecutions(db); }
    // The later run follows this one (the fallback's own rule), so the pass leaves the hold; it must not keep taking it.
    expect((await read(before.id)).status, "the hold is left as it was").toBe("active");
    expect(await executionControlSchedule(db).disposition(), "no further disposition pass is scheduled for it").toBeNull();
  }, 60_000);

  it("control: a hold without a save record is checked again (today's path)", async () => {
    const f = await stoppedRun({ status: "failed", errorCode: "adapter_failed", wakeReason: "issue_assigned" });
    const before = await hold(f, { fingerprint: `native-continuation:${f.runId}`, returnOwner: true, save: "none", staleCheck: true });
    await passes();
    expect(decided(before, await read(before.id))).toBe(true);
  }, 60_000);

  it("control: a save still running keeps its owner; the hold is left to it", async () => {
    const f = await stoppedRun({ status: "cancelled", errorCode: "github_review_superseded", wakeReason: "External chat message received" });
    const before = await hold(f, { fingerprint: `native-workspace:${f.runId}`, returnOwner: false, save: "running" });
    await passes();
    const after = await read(before.id);
    expect(after.status).toBe("active");
    expect(after.evidence.freshContinuation).toBeUndefined();
  }, 60_000);
});
