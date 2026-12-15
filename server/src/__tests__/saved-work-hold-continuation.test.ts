import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, createDb, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { continueHeldExecutions, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";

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
    // The replacement review's assignment, saved behind the holds.
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "assignment", triggerDetail: "system",
      reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId: f.issueId, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_assigned" } } });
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
    // The run's own failure block is lifted. Its settled no-replay files hold still holds the same agent's next run
    // (the blocker read releases such a hold for a different owner only), and says so with the person's route.
    expect({ blocker: blocker && { nextAction: blocker.nextAction, canRetry: blocker.canRetry, canContinue: blocker.canContinue },
      status: task!.status }, "the task is open again and the person is told how to continue").toEqual({ status: "todo",
      blocker: { nextAction: "Saved work recovered. Send a message to continue.", canRetry: false, canContinue: false } });
    // The superseded review is settled, not continued: its replacement is already queued (a continuation would review
    // the old head again).
    expect(holds.filter(h => h.outcome === "restored" || h.evidence.freshContinuation).map(h => h.fingerprint.split(":")[0]),
      "the superseded review is not continued").toEqual([]);
  }, 60_000);

  it("a superseded run's completed-save hold leaves a block somebody chose in place", async () => {
    const f = await stoppedRun({ status: "cancelled", errorCode: "github_review_superseded", wakeReason: "External chat message received" });
    // A newer status decision owns the block: the hold's receipt names an older status version.
    await db.update(issues).set({ statusVersion: 5 }).where(eq(issues.id, f.issueId));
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
