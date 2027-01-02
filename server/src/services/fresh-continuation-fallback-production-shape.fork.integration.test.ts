// Fork-only cases for the fresh-continuation fallback, in the production shape of
// a pre-dispatch workspace wait (started_at set, executionRecovery workspace_wait,
// providerWorkStarted false). They sit beside the upstream suite, which stays as
// upstream ships it. The fixtures below are copied from that suite unchanged.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, approvals, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueApprovals,
  issueComments, issueRecoveryActions, issueThreadInteractions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions } from "./execution-recovery-resolution.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { continueHeldExecutions, ensureFreshContinuation, recordFreshContinuationCheck, resetBacklogContinuationPacingForTests } from "./fresh-continuation-fallback.js";
import { approvalService } from "./approvals.js";
import { issueThreadInteractionService } from "./issue-thread-interactions.js";
import { heartbeatService } from "./heartbeat.js";
import { errorHandler } from "../middleware/error-handler.js";
import { approvalRoutes } from "../routes/approvals.js";
import { issueRoutes } from "../routes/issues.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

type Seed = {
  runtime: "native" | "legacy"; status?: "failed" | "interrupted" | "timed_out" | "cancelled";
  errorCode: string; error?: string;
  /** How today's code leaves the run: an active hold (before disposition) or a settled-but-blocked hold (older releases). */
  hold?: "active" | "settled_blocked" | "none";
  coordinatorState?: string;
  /** The hold's cause, when the run's own failure code blocked the task directly. */
  holdCause?: string;
};

suite("fresh-continuation fallback in the production shape", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-fresh-continuation-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "FCF",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.delete(companyMemberships).where(and(eq(companyMemberships.companyId, companyId),
      eq(companyMemberships.principalId, userId), eq(companyMemberships.principalType, "user")));
    // The drain covers every background run, wake and resume dispatch, so
    // nothing still holds these tables. A deadlock here is a leak to fix.
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, tool_invocations,
      issue_approvals, approvals, issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases, execution_workspaces, heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A run that ended without finishing, in the shape today's release leaves it. */
  async function unfinishedRun(seed: Seed) {
    const issueId = randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the release notes", status: "blocked",
      assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      nativeIssueId: seed.runtime === "native" ? issueId : null, runtimeMode: seed.runtime,
      status: seed.status ?? "failed", errorCode: seed.errorCode, error: seed.error ?? seed.errorCode,
      startedAt: new Date(finishedAt.getTime() - 10 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 11 * 60_000),
      responsibleUserId: userId, contextSnapshot: { issueId, wakeReason: "issue_assigned" },
      ...(seed.runtime === "native" ? { nativePhase: "terminal_failure" }
        : { runnerProfileJson: { adapterDispatch: { adapterType: "paperclip_runner" } } }) });
    if (seed.runtime === "native") {
      // The row is written when the run is claimed, not when it fails.
      await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
        createdAt: new Date(finishedAt.getTime() - 10 * 60_000),
        recoveryState: seed.coordinatorState ?? "blocked", failureCode: seed.holdCause ?? "native_continuation_requires_reconciliation", leaseOwner: null });
    }
    let actionId: string | null = null;
    if ((seed.hold ?? "active") !== "none") {
      const native = seed.runtime === "native";
      const settled = seed.hold === "settled_blocked";
      const [action] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
        status: settled ? "resolved" : "active", outcome: settled ? "blocked" : null, resolvedAt: settled ? finishedAt : null,
        ownerType: "board", returnOwnerAgentId: agentId,
        cause: seed.holdCause ?? (native ? "native_continuation_requires_reconciliation" : "legacy_execution_requires_reconciliation"),
        fingerprint: native ? `native-continuation:${runId}` : `legacy-execution:${runId}`,
        nextAction: "Inspect the original failure and reconcile the previous execution before continuing. Automatic recovery cannot start another incident.",
        maxAttempts: 3, createdAt: finishedAt,
        evidence: { runId, originalFailureCode: seed.errorCode, nativeFailureBlock: { runId, statusVersion: 4 },
          ...(settled ? { automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked",
            actionOutcome: "unknown", recordedAt: finishedAt.toISOString() } } : {}) } }).returning();
      actionId = action!.id;
    }
    return { issueId, runId, actionId };
  }

  async function occupySlot() {
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
  }
  async function deliver() {
    const heartbeat = heartbeatService(db);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
    await deliverReconciledExecutions(db, heartbeat.wakeup);
  }
  const pendingRecord = async (issueId: string) => (await db.select().from(issueRecoveryActions).where(and(
    eq(issueRecoveryActions.sourceIssueId, issueId), sql`${issueRecoveryActions.evidence}->'freshContinuation' is not null`)))[0];


  // An ordinary task's comment wake arrived while its native run still ran.
  // The workspace-busy gate claimed it and stood it down before any provider
  // work, as production records it (started, providerWorkStarted false), and
  // the native run's hold then cancelled its retries at dispatch. That run never
  // continued the task, so the fallback continues it instead of naming that run
  // a successor (live: a task left in progress, comments parked, and no run).
  async function strandedBehindWorkspaceWait(seed: { hold: "active" | "settled_blocked"; busy: "none" | "workspace_wait" | "provider_work" }) {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_restart_recovery_blocked", hold: seed.hold });
    const source = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    const busyAt = new Date(source.finishedAt!.getTime() - 5 * 60_000);
    const [busy] = seed.busy === "none" ? [] : await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation",
      issueId: f.issueId, runtimeMode: "legacy", status: "cancelled", errorCode: "workspace_busy", error: "Waiting for the shared workspace",
      createdAt: busyAt, startedAt: new Date(busyAt.getTime() + 500), finishedAt: new Date(busyAt.getTime() + 3_000), responsibleUserId: userId,
      resultJson: seed.busy === "workspace_wait"
        ? { executionRecovery: { kind: "workspace_wait", providerWorkStarted: false },
          cancellation: { source: "control_plane", expected: true, initiator: { type: "system" } } }
        : { stopReason: "workspace_busy" },
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_commented" } }).returning();
    let previous = busy;
    for (const [index, reason] of ["workspace_busy_retry", "transient_failure_retry", "transient_failure_retry"].entries()) {
      const at = new Date(source.finishedAt!.getTime() + (index + 1) * 10_000);
      [previous] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", issueId: f.issueId,
        runtimeMode: "legacy", status: "cancelled", errorCode: "execution_reconciliation_required", error: "The run stopped before it finished.",
        retryOfRunId: previous?.id ?? null, scheduledRetryReason: reason, scheduledRetryAttempt: index + 1,
        createdAt: at, finishedAt: at, responsibleUserId: userId,
        resultJson: { stopReason: "execution_reconciliation_required", timeoutSource: "stale_queued_run_gate" },
        contextSnapshot: { issueId: f.issueId, wakeReason: "issue_commented" } }).returning();
    }
    return f;
  }

  it.each([
    { busy: "workspace_wait", hold: "active" }, { busy: "none", hold: "active" },
    { busy: "workspace_wait", hold: "settled_blocked" }, { busy: "none", hold: "settled_blocked" },
  ] as const)("continues an ordinary task behind a workspace wait and refused retries (busy run: $busy, hold $hold)", async seed => {
    const f = await strandedBehindWorkspaceWait(seed);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
    expect(await getExecutionBlocker(db, companyId, f.issueId)).toBeNull();
  }, 60_000);

  it("expedites a held task's question_pending check when its question is answered", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    const [question] = await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: f.runId, payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } } as unknown as typeof issueThreadInteractions.$inferInsert).returning();
    const held = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    expect(held).toMatchObject({ kind: "person_owned", reason: "question_pending" });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, held);
    const [check] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    const before = (check!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt;
    expect(before).toBeGreaterThan(Date.now() + 55 * 60_000);
    // While the question is pending, the check stays an hour out and the task stays held.
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 0 });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "person_owned", reason: "question_pending" });
    await issueThreadInteractionService(db).answerQuestions({ id: f.issueId, companyId, status: "blocked" }, question!.id,
      { answers: [{ questionId: "q", optionIds: ["yes"] }] }, { userId });
    const [after] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect((after!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt).toBeLessThanOrEqual(Date.now());
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 1 });
  }, 60_000);

  it("expedites a held task's approval_pending check when its approval is granted", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    const [approval] = await db.insert(approvals).values({ companyId, type: "approve_ceo_strategy", status: "pending",
      payload: {} } as typeof approvals.$inferInsert).returning();
    await db.insert(issueApprovals).values({ companyId, issueId: f.issueId, approvalId: approval!.id } as typeof issueApprovals.$inferInsert);
    const held = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    expect(held).toMatchObject({ kind: "person_owned", reason: "approval_pending" });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, held);
    const [check] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect((check!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt).toBeGreaterThan(Date.now() + 55 * 60_000);
    await approvalService(db).approve(approval!.id, userId);
    const [after] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect((after!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt).toBeLessThanOrEqual(Date.now());
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 1 });
  }, 60_000);

  it("does not expedite an approval_pending check while a question is still pending", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: f.runId, payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } } as unknown as typeof issueThreadInteractions.$inferInsert);
    const [approval] = await db.insert(approvals).values({ companyId, type: "approve_ceo_strategy", status: "pending",
      payload: {} } as typeof approvals.$inferInsert).returning();
    await db.insert(issueApprovals).values({ companyId, issueId: f.issueId, approvalId: approval!.id } as typeof issueApprovals.$inferInsert);
    const held = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    expect(held).toMatchObject({ kind: "person_owned", reason: "approval_pending" });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, held);
    await approvalService(db).approve(approval!.id, userId);
    const [check] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect((check!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt).toBeGreaterThan(Date.now() + 55 * 60_000);
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 0 });
  }, 60_000);

  it("does not expedite a question_pending check while an approval is still pending", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    const [question] = await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: f.runId, payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } } as unknown as typeof issueThreadInteractions.$inferInsert).returning();
    const held = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    expect(held).toMatchObject({ kind: "person_owned", reason: "question_pending" });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, held);
    const [approval] = await db.insert(approvals).values({ companyId, type: "approve_ceo_strategy", status: "pending",
      payload: {} } as typeof approvals.$inferInsert).returning();
    await db.insert(issueApprovals).values({ companyId, issueId: f.issueId, approvalId: approval!.id } as typeof issueApprovals.$inferInsert);
    await issueThreadInteractionService(db).answerQuestions({ id: f.issueId, companyId, status: "blocked" }, question!.id,
      { answers: [{ questionId: "q", optionIds: ["yes"] }] }, { userId });
    const [check] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect((check!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt).toBeGreaterThan(Date.now() + 55 * 60_000);
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 0 });
  }, 60_000);

  // The check names the wait it read first. What counts is that no decision is open any more, whichever closed last.
  it.each([
    { held: "approval_pending", closes: "the approval, then the question" }, { held: "approval_pending", closes: "the question, then the approval" },
    { held: "question_pending", closes: "the approval, then the question" }, { held: "question_pending", closes: "the question, then the approval" },
  ] as const)("brings a $held check forward when $closes closes", async ({ held: reason, closes }) => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    const ask = async () => (await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: f.runId, payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } } as unknown as typeof issueThreadInteractions.$inferInsert).returning())[0]!.id;
    const request = async () => {
      const [approval] = await db.insert(approvals).values({ companyId, type: "approve_ceo_strategy", status: "pending", payload: {} } as typeof approvals.$inferInsert).returning();
      await db.insert(issueApprovals).values({ companyId, issueId: f.issueId, approvalId: approval!.id } as typeof issueApprovals.$inferInsert);
      return approval!.id;
    };
    const question = await ask();
    let approval = reason === "approval_pending" ? await request() : null;
    const held = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    expect(held).toMatchObject({ kind: "person_owned", reason });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, held);
    approval ??= await request();
    const answer = () => issueThreadInteractionService(db).answerQuestions({ id: f.issueId, companyId, status: "blocked" }, question,
      { answers: [{ questionId: "q", optionIds: ["yes"] }] }, { userId });
    const approve = () => approvalService(db).approve(approval!, userId);
    const [first, last] = closes.startsWith("the approval") ? [approve, answer] : [answer, approve];
    await first();
    expect(await nextCheckAt(f.actionId!)).toBeGreaterThan(Date.now() + 55 * 60_000);
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 0 });
    await last();
    expect(await nextCheckAt(f.actionId!)).toBeLessThanOrEqual(Date.now());
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 1 });
  }, 60_000);

  it("does not expedite a held task's question_pending check when a board question with no source run is answered", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    const [question] = await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: null, payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } } as unknown as typeof issueThreadInteractions.$inferInsert).returning();
    const held = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    expect(held).toMatchObject({ kind: "person_owned", reason: "question_pending" });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, held);
    await issueThreadInteractionService(db).answerQuestions({ id: f.issueId, companyId, status: "blocked" }, question!.id,
      { answers: [{ questionId: "q", optionIds: ["yes"] }] }, { userId });
    const [check] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect((check!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt).toBeGreaterThan(Date.now() + 55 * 60_000);
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 0 });
  }, 60_000);

  it("does not expedite a question_pending check for an answer to a different question", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: f.runId, payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } } as unknown as typeof issueThreadInteractions.$inferInsert);
    const [second] = await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: f.runId, payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } } as unknown as typeof issueThreadInteractions.$inferInsert).returning();
    const held = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    expect(held).toMatchObject({ kind: "person_owned", reason: "question_pending" });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, held);
    await issueThreadInteractionService(db).answerQuestions({ id: f.issueId, companyId, status: "blocked" }, second!.id,
      { answers: [{ questionId: "q", optionIds: ["yes"] }] }, { userId });
    const [check] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect((check!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt).toBeGreaterThan(Date.now() + 55 * 60_000);
    expect(await continueHeldExecutions(db)).toMatchObject({ continued: 0 });
  }, 60_000);

  it("does not expedite a question_pending check for a question from a different source run", async () => {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    const other = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    const [question] = await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: other.runId, payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } } as unknown as typeof issueThreadInteractions.$inferInsert).returning();
    const held = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    expect(held).toMatchObject({ kind: "person_owned", reason: "question_pending" });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, held);
    await issueThreadInteractionService(db).answerQuestions({ id: f.issueId, companyId, status: "blocked" }, question!.id,
      { answers: [{ questionId: "q", optionIds: ["yes"] }] }, { userId });
    const [check] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId!));
    expect((check!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt).toBeGreaterThan(Date.now() + 55 * 60_000);
  }, 60_000);

  it("does not expedite a different task's question_pending check", async () => {
    const held = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    await db.insert(issueThreadInteractions).values({ companyId, issueId: held.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: held.runId, payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } } as unknown as typeof issueThreadInteractions.$inferInsert);
    const other = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    const [otherQuestion] = await db.insert(issueThreadInteractions).values({ companyId, issueId: other.issueId, kind: "ask_user_questions",
      status: "pending", sourceRunId: other.runId, payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } } as unknown as typeof issueThreadInteractions.$inferInsert).returning();
    const decision = await ensureFreshContinuation(db, { companyId, runId: held.runId, trigger: "recovery_refused" });
    expect(decision).toMatchObject({ kind: "person_owned", reason: "question_pending" });
    await recordFreshContinuationCheck(db, { companyId, actionId: held.actionId! }, decision);
    await issueThreadInteractionService(db).answerQuestions({ id: other.issueId, companyId, status: "blocked" }, otherQuestion!.id,
      { answers: [{ questionId: "q", optionIds: ["yes"] }] }, { userId });
    const [check] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, held.actionId!));
    expect((check!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt).toBeGreaterThan(Date.now() + 55 * 60_000);
  }, 60_000);

  it("still counts a later run that did provider work as the task's successor", async () => {
    const f = await strandedBehindWorkspaceWait({ hold: "active", busy: "provider_work" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toEqual({ kind: "successor_exists" });
  }, 60_000);

  it("still waits on a later run that can still run behind a workspace wait, and starts no second one", async () => {
    const f = await strandedBehindWorkspaceWait({ hold: "active", busy: "workspace_wait" });
    const [queued] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", issueId: f.issueId,
      runtimeMode: "legacy", status: "queued", responsibleUserId: userId,
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_commented" } }).returning();
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toEqual({ kind: "successor_exists" });
    await occupySlot();
    await deliver();
    const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, f.issueId),
      inArray(heartbeatRuns.status, ["queued", "running"])));
    expect(runs.map(run => run.id)).toEqual([queued!.id]);
  }, 60_000);

  it("settles the hold behind a workspace wait and delivers the parked message once", async () => {
    const f = await strandedBehindWorkspaceWait({ hold: "active", busy: "workspace_wait" });
    const [comment] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: userId, body: "Any news?" } as typeof issueComments.$inferInsert).returning();
    const heartbeat = heartbeatService(db);
    await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: comment!.id, mutation: "comment" },
      requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: comment!.id, wakeCommentId: comment!.id,
        source: "issue.comment", wakeReason: "issue_commented" } });
    const wakes = () => db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`);
    expect((await wakes()).map(w => w.status)).toEqual(["deferred_issue_execution"]);
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
    expect(await getExecutionBlocker(db, companyId, f.issueId)).toBeNull();
    await occupySlot();
    await deliver();
    await heartbeat.resumeQueuedRuns();
    await deliver();
    const runs = await db.select().from(heartbeatRuns).where(and(
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`, sql`${heartbeatRuns.id} <> ${f.runId}`,
      sql`${heartbeatRuns.status} <> 'cancelled'`));
    const saved = await wakes();
    expect(runs, JSON.stringify({ wakes: saved.map(w => ({ status: w.status, error: w.error, runId: w.runId })) })).toHaveLength(1);
    expect(runs[0]!.contextSnapshot?.wakeCommentIds).toContain(comment!.id);
    // The person's parked wake is folded into the one continuation run; nothing stays parked.
    expect(saved.map(w => [w.requestedByActorType, w.status, w.runId === runs[0]!.id]).sort())
      .toEqual([["system", "queued", true], ["user", "coalesced", true]]);
  }, 60_000);

  // The continuation is recorded, and before it is delivered another run of
  // the task is created and stood down before any work: a workspace wait, or
  // the execution gate. That run never continued the task, so delivery must
  // still start the recorded continuation, not mark it delivered by that run.
  it.each(["workspace_wait", "execution_gate"] as const)("delivers a recorded continuation past a later run cancelled before it started (%s)", async shape => {
    const f = await strandedBehindWorkspaceWait({ hold: "active", busy: "none" });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", delivery: "recorded" });
    const stoodDownAt = new Date();
    const [stoodDown] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "automation", issueId: f.issueId,
      runtimeMode: "legacy", status: "cancelled", responsibleUserId: userId, finishedAt: stoodDownAt,
      ...(shape === "workspace_wait"
        ? { errorCode: "workspace_busy", error: "Waiting for the shared workspace", startedAt: stoodDownAt,
          resultJson: { executionRecovery: { kind: "workspace_wait", providerWorkStarted: false },
            cancellation: { source: "control_plane", expected: true, initiator: { type: "system" } } } }
        : { errorCode: "execution_reconciliation_required", error: "The run stopped before it finished.",
          resultJson: { stopReason: "execution_reconciliation_required", timeoutSource: "stale_queued_run_gate" } }),
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_commented" } }).returning();
    await occupySlot();
    await deliver();
    const record = await pendingRecord(f.issueId);
    expect(record!.evidence.continuationRunId).not.toBe(stoodDown!.id);
    const delivered = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, f.issueId),
      inArray(heartbeatRuns.status, ["queued", "running"])));
    expect(delivered).toHaveLength(1);
    expect(record!.evidence).toMatchObject({ continuationDelivery: "delivered", continuationRunId: delivered[0]!.id });
  }, 60_000);

  /** The database itself refuses to move a check's next time: the 'check sooner' write fails, nothing else does. */
  async function withFailingExpedite(work: () => Promise<void>) {
    await db.execute(sql.raw(`create function refuse_check_move() returns trigger language plpgsql as
      $$ begin raise exception 'check move refused'; end $$`));
    await db.execute(sql.raw(`create trigger refuse_check_move before update on issue_recovery_actions for each row
      when (old.evidence#>>'{freshContinuationCheck,nextCheckAt}' is distinct from new.evidence#>>'{freshContinuationCheck,nextCheckAt}')
      execute function refuse_check_move()`));
    try { await work(); } finally {
      await db.execute(sql.raw("drop trigger refuse_check_move on issue_recovery_actions"));
      await db.execute(sql.raw("drop function refuse_check_move()"));
    }
  }
  function boardApp() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId, companyIds: [companyId], source: "local_implicit", isInstanceAdmin: true };
      next();
    });
    app.use("/api", approvalRoutes(db));
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    return app;
  }
  async function heldOn(reason: "approval_pending" | "question_pending", raise: (f: { issueId: string; runId: string }) => Promise<string>) {
    const f = await unfinishedRun({ runtime: "native", errorCode: "native_continuation_requires_reconciliation", hold: "settled_blocked" });
    const decisionId = await raise(f);
    const held = await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" });
    expect(held).toMatchObject({ kind: "person_owned", reason });
    await recordFreshContinuationCheck(db, { companyId, actionId: f.actionId! }, held);
    return { ...f, decisionId };
  }
  const nextCheckAt = async (actionId: string) => ((await db.select().from(issueRecoveryActions)
    .where(eq(issueRecoveryActions.id, actionId)))[0]!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt;
  const actions = async (entityId: string) => (await db.select().from(activityLog).where(eq(activityLog.entityId, entityId)))
    .map(row => row.action);

  it("answers an approval and runs its follow-up when the check-sooner write fails", async () => {
    await occupySlot();
    const f = await heldOn("approval_pending", async ({ issueId }) => {
      const [approval] = await db.insert(approvals).values({ companyId, type: "approve_ceo_strategy", status: "pending",
        requestedByAgentId: agentId, payload: {} } as typeof approvals.$inferInsert).returning();
      await db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval!.id } as typeof issueApprovals.$inferInsert);
      return approval!.id;
    });
    const hourly = await nextCheckAt(f.actionId!);
    await withFailingExpedite(async () => {
      const response = await request(boardApp()).post(`/api/approvals/${f.decisionId}/approve`).send({});
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      expect(response.body).toMatchObject({ status: "approved" });
    });
    // The route runs this follow-up only for a decision that answered 'applied'.
    expect(await actions(f.decisionId)).toEqual(expect.arrayContaining(["approval.approved", "approval.requester_wakeup_queued"]));
    expect(await nextCheckAt(f.actionId!)).toBe(hourly);
  }, 60_000);

  // A hire is decided inside an outer transaction, so the failed step must not spoil it.
  it("answers a hire approval 'applied' and activates the agent when the check-sooner write fails", async () => {
    const hireId = randomUUID();
    await db.insert(agents).values({ id: hireId, companyId, name: `Hire ${hireId}`, role: "engineer", status: "pending_approval",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    const f = await heldOn("approval_pending", async ({ issueId }) => {
      const [approval] = await db.insert(approvals).values({ companyId, type: "hire_agent", status: "pending",
        payload: { agentId: hireId, adapterType: "process" } } as typeof approvals.$inferInsert).returning();
      await db.insert(issueApprovals).values({ companyId, issueId, approvalId: approval!.id } as typeof issueApprovals.$inferInsert);
      return approval!.id;
    });
    await withFailingExpedite(async () => {
      await expect(approvalService(db).approve(f.decisionId, userId)).resolves.toMatchObject({ applied: true });
    });
    // Activation is the follow-up: the agent leaves pending_approval and its setup starts.
    expect((await db.select().from(agents).where(eq(agents.id, hireId)))[0]!).toMatchObject({ status: "paused", lifecycleState: "preparing" });
    expect((await db.select().from(approvals).where(eq(approvals.id, f.decisionId)))[0]!.status).toBe("approved");
  }, 60_000);

  it("answers a question and runs its follow-up when the check-sooner write fails", async () => {
    await occupySlot();
    const f = await heldOn("question_pending", async ({ issueId, runId }) => {
      const [question] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions",
        status: "pending", sourceRunId: runId, payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } } as unknown as typeof issueThreadInteractions.$inferInsert).returning();
      return question!.id;
    });
    const hourly = await nextCheckAt(f.actionId!);
    await withFailingExpedite(async () => {
      const response = await request(boardApp()).post(`/api/issues/${f.issueId}/interactions/${f.decisionId}/respond`)
        .send({ answers: [{ questionId: "q", optionIds: ["yes"] }] });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      expect(response.body).toMatchObject({ status: "answered" });
    });
    expect(await actions(f.issueId)).toContain("issue.thread_interaction_answered");
    expect(await nextCheckAt(f.actionId!)).toBe(hourly);
  }, 60_000);

});
