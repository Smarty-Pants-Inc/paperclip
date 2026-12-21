// Fork-only. A native run raises a card on its own task, and the server restarts before the run's ending is saved.
// Restart recovery cannot prove how the session ended, so it fails the run and leaves a board-owned hold. The question
// the run saved shows that its turn had already reached its wait. The person must see the question, not a problem with
// a Retry, and their answer must wake the agent.
// Real database, the fallback decision the server's recovery passes take for the hold, and the real routes a person's
// Inbox and task page read (GET /api/companies/:id/attention, GET /api/issues/:id) and answer through
// (POST .../interactions/:id/respond). Each case has its own company; nothing is deleted between cases.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns,
  issueRecoveryActions, issueThreadInteractions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { ensureFreshContinuation, resetBacklogContinuationPacingForTests } from "../services/fresh-continuation-fallback.js";
import { heartbeatService } from "../services/heartbeat.js";

type Card = "own_question" | "own_confirmation" | "own_question_on_accept" | "earlier_question" | "none";

/** A company prefix of letters that no other case in this file uses. */
let prefixCounter = 0;
function uniquePrefix() {
  let n = prefixCounter++, letters = "";
  do { letters = String.fromCharCode(65 + (n % 26)) + letters; n = Math.floor(n / 26); } while (n > 0);
  return `RCC${letters}`;
}

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a run cut off by a restart after it raised its own card", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("restart-cut-own-card-");
    db = createDb(temporary.connectionString);
  }, 90_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
  });

  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  function app(companyId: string, userId: string) {
    const server = express();
    server.use(express.json());
    server.use((req, _res, next) => {
      req.actor = { type: "board", userId, companyIds: [companyId],
        memberships: [{ companyId, membershipRole: "owner", status: "active" }], isInstanceAdmin: false, source: "session" };
      next();
    });
    server.use("/api", issueRoutes(db, {} as any));
    server.use("/api", attentionRoutes(db));
    server.use(errorHandler);
    return server;
  }

  /**
   * What restart recovery leaves when it cannot prove how a native session ended (as a real server leaves it after a
   * hard restart): the run failed native_session_interrupted with its coordinator terminal, the task blocked, and a
   * board-owned ambiguous-state hold. `card` says which pending card the task has. `state` is where the task stands:
   * - `failure_blocked` (the executor's ambiguous-state branch): the failure blocked the task and recorded the status
   *   before it, `blockedFrom` (null: no such record);
   * - `in_progress` and `blocked_by_other` (restart recovery's own blocked branch, `native_restart_recovery_blocked`,
   *   which writes no task status): the task stays as the agent left it, In progress, or Blocked by the agent during
   *   its run.
   */
  async function cutRun(card: Card, options: { state?: "failure_blocked" | "in_progress" | "blocked_by_other";
    blockedFrom?: "in_progress" | "in_review" | "todo" | null } = {}) {
    const state = options.state ?? "failure_blocked";
    const restartBranch = state !== "failure_blocked";
    const companyId = randomUUID(), agentId = randomUUID(), userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Principal", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Restart card", issuePrefix: uniquePrefix(),
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Chief of staff", role: "general", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
    const issueId = randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Finish-line card for the principal",
      status: state === "in_progress" ? "in_progress" : "blocked", assigneeAgentId: agentId, responsibleUserId: userId, statusVersion: 4,
      blockedTransitionAt: state === "in_progress" ? null : state === "blocked_by_other" ? new Date(finishedAt.getTime() - 2 * 60_000) : finishedAt });
    const [earlier] = card === "earlier_question" ? await db.insert(heartbeatRuns).values({ companyId, agentId, issueId,
      invocationSource: "assignment", runtimeMode: "native", nativeIssueId: issueId, status: "succeeded",
      startedAt: new Date(finishedAt.getTime() - 30 * 60_000), finishedAt: new Date(finishedAt.getTime() - 20 * 60_000),
      createdAt: new Date(finishedAt.getTime() - 31 * 60_000), responsibleUserId: userId,
      contextSnapshot: { issueId, wakeReason: "issue_assigned" } }).returning() : [];
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "failed", errorCode: restartBranch ? "native_restart_recovery_blocked" : "native_session_interrupted",
      error: restartBranch ? "restart_evidence_timeout:restart_recovery_failed" : "The server restarted and the native session could not be recovered.",
      nativePhase: "terminal_failure",
      startedAt: new Date(finishedAt.getTime() - 5 * 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 6 * 60_000),
      responsibleUserId: userId, nextEventSeq: 3, contextSnapshot: { issueId, wakeReason: "issue_assigned" } });
    await db.insert(heartbeatRunEvents).values([
      { companyId, runId, agentId, seq: 1, eventType: "adapter.invoke", stream: "system", level: "info", message: "adapter invoked", payload: {} },
      { companyId, runId, agentId, seq: 2, eventType: "native.recovery.transition", stream: "system", level: "warn",
        message: "Native restart recovery blocked ambiguous or conflicting ownership", payload: { restartKind: "hard" } },
    ]);
    // The failure's own record of the block, as the native executor writes it: the status the task had before it.
    if (state === "failure_blocked" && options.blockedFrom !== null)
      await db.insert(activityLog).values({ companyId, actorType: "system", actorId: "execution-recovery", action: "issue.updated",
        entityType: "issue", entityId: issueId, runId, createdAt: finishedAt,
        details: { status: "blocked", previousStatus: options.blockedFrom ?? "in_progress",
          reason: "native_session_interrupted", unblockOwner: "board" } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure", recoveryState: "blocked",
      failureCode: restartBranch ? "native_restart_recovery_blocked" : "native_session_interrupted", leaseOwner: null });
    const [hold] = await db.insert(issueRecoveryActions).values(restartBranch
      // Restart recovery's own blocked branch (native-restart-recovery.ts): a board hold with no block receipt.
      ? { companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: agentId,
        cause: "native_restart_recovery_blocked", fingerprint: `native-restart:${runId}`, maxAttempts: 3, createdAt: finishedAt,
        nextAction: "This run stopped before it finished. Your saved work is kept.",
        evidence: { runId, reason: "restart_evidence_timeout:restart_recovery_failed", providerAttempt: 1 } }
      : { companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active", ownerType: "board", returnOwnerAgentId: agentId,
        cause: "native_session_interrupted", fingerprint: `native-session:${runId}`, maxAttempts: 3, createdAt: finishedAt,
        nextAction: "Inspect the original provider failure and explicitly resolve the ambiguous session state; do not open a replacement provider session.",
        evidence: { runId, recoveryMode: "ambiguous_state", recoveryDisposition: "native_session_interrupted",
          sourceFailureCode: "native_session_interrupted", nativeFailureBlock: { runId, statusVersion: 4 } } }).returning();
    const common = { companyId, issueId, status: "pending", createdByAgentId: agentId, addresseeUserId: userId,
      createdAt: new Date(finishedAt.getTime() - 3 * 60_000) } as const;
    const [interaction] = card === "none" ? []
      : card === "own_confirmation" ? await db.insert(issueThreadInteractions).values({ ...common, kind: "request_confirmation",
        continuationPolicy: "none", sourceRunId: runId, title: "Confirm the finish line",
        payload: { version: 1, prompt: "Is the finish line a second song?" } as any }).returning()
      : await db.insert(issueThreadInteractions).values({ ...common, kind: "ask_user_questions",
        continuationPolicy: card === "own_question_on_accept" ? "wake_assignee_on_accept" : "wake_assignee",
        sourceRunId: card === "earlier_question" ? earlier!.id : runId, title: "The finish line", summary: "Which finish line?",
        payload: { version: 1, title: "The finish line", questions: [{ id: "finish", prompt: "Which finish line?", selectionMode: "single",
          required: true, options: [{ id: "a", label: "A second song" }, { id: "b", label: "The lesson layout" }] }] } as any }).returning();
    return { companyId, userId, issueId, runId, holdId: hold!.id, cardId: interaction?.id ?? null };
  }

  type Cut = Awaited<ReturnType<typeof cutRun>>;

  async function personView(cut: Cut) {
    const server = app(cut.companyId, cut.userId);
    const feed = await request(server).get(`/api/companies/${cut.companyId}/attention`).expect(200);
    const items = (feed.body.items ?? []) as Array<{ sourceKind: string; relatedIssue?: { id: string } | null;
      subject: { metadata?: Record<string, unknown> } }>;
    const forTask = items.filter(item => (item.relatedIssue?.id ?? item.subject.metadata?.sourceIssueId ?? item.subject.metadata?.issueId) === cut.issueId);
    const task = await request(server).get(`/api/issues/${cut.issueId}`).expect(200);
    return { kinds: forTask.map(item => item.sourceKind).sort(), interruption: task.body.interruption as { state: string; canRetry: boolean } | null };
  }

  /** The person answers, as from the Inbox; the answer must reach the agent as a wake admitted with a run for this task. */
  async function expectAnswerStartsRun(cut: Cut) {
    await request(app(cut.companyId, cut.userId)).post(`/api/issues/${cut.issueId}/interactions/${cut.cardId}/respond`)
      .send({ answers: [{ questionId: "finish", optionIds: ["a"] }] }).expect(200);
    const wakes = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, cut.companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${cut.issueId}`));
    expect(wakes.map(wake => wake.status)).not.toContain("deferred_issue_execution");
    const admitted = wakes.filter(wake => wake.runId !== null);
    expect(admitted.length).toBeGreaterThan(0);
    const [answerRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, admitted[0]!.runId!));
    expect(answerRun?.contextSnapshot?.issueId).toBe(cut.issueId);
  }

  async function expectSettled(cut: Cut, decided: unknown) {
    expect(decided).toEqual({ kind: "settled_into_own_card", interactionId: cut.cardId });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, cut.holdId));
    expect(hold).toMatchObject({ status: "resolved", ownerType: "system", outcome: "owner_completed", resolutionNote: "settled_into_own_card" });
    expect(hold!.evidence.settledIntoOwnCard).toMatchObject({ sourceRunId: cut.runId, interactionId: cut.cardId });
  }

  async function expectTodaysHold(cut: Cut, decided: unknown, status: string) {
    expect(decided).toEqual({ kind: "person_owned", reason: "question_pending" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, cut.holdId));
    expect(hold).toMatchObject({ status: "active", ownerType: "board" });
    expect(hold!.evidence.settledIntoOwnCard).toBeUndefined();
    const [task] = await db.select().from(issues).where(eq(issues.id, cut.issueId));
    expect(task!.status).toBe(status);
    const view = await personView(cut);
    expect(view.kinds).toContain("recovery_action");
    expect(view.interruption?.canRetry).toBe(true);
  }

  /** The cut run's own record and events: the trace that a settle must leave as it is. */
  async function runTrace(runId: string) {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)).orderBy(asc(heartbeatRunEvents.seq));
    return JSON.stringify({ run, events });
  }

  it("shows the person the run's own question, not a recovery problem with a Retry, and the answer wakes the agent", async () => {
    const cut = await cutRun("own_question");
    const traceBefore = await runTrace(cut.runId);
    const decided = await ensureFreshContinuation(db, { companyId: cut.companyId, runId: cut.runId, trigger: "held_recovery" });

    // What the person sees: only the question in the Inbox, and no Retry on the task.
    const view = await personView(cut);
    expect(view.kinds).toEqual(["issue_thread_interaction"]);
    expect(view.interruption?.canRetry ?? false).toBe(false);
    // The Blocked status this failure set is released: the task waits on its question, as one whose run ended does.
    const [task] = await db.select().from(issues).where(eq(issues.id, cut.issueId));
    expect(task!.status).toBe("in_progress");
    expect(decided).toEqual({ kind: "settled_into_own_card", interactionId: cut.cardId });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, cut.holdId));
    expect(hold).toMatchObject({ status: "resolved", ownerType: "system", outcome: "owner_completed", resolutionNote: "settled_into_own_card" });
    expect(hold!.evidence.settledIntoOwnCard).toMatchObject({ sourceRunId: cut.runId, interactionId: cut.cardId });
    // The cut run's record and its events are read back unchanged.
    expect(await runTrace(cut.runId)).toBe(traceBefore);

    await expectAnswerStartsRun(cut);
  }, 90_000);

  it("settles the restart's own blocked hold on a task left In progress, and the answer wakes the agent", async () => {
    const cut = await cutRun("own_question", { state: "in_progress" });
    const traceBefore = await runTrace(cut.runId);
    await expectSettled(cut, await ensureFreshContinuation(db, { companyId: cut.companyId, runId: cut.runId, trigger: "held_recovery" }));
    const view = await personView(cut);
    expect(view.kinds).toEqual(["issue_thread_interaction"]);
    expect(view.interruption?.canRetry ?? false).toBe(false);
    const [task] = await db.select().from(issues).where(eq(issues.id, cut.issueId));
    expect(task!.status).toBe("in_progress");
    expect(await runTrace(cut.runId)).toBe(traceBefore);
    await expectAnswerStartsRun(cut);
  }, 90_000);

  it("settles the restart's own blocked hold on a task the agent had Blocked, keeps that block, and the answer wakes the agent", async () => {
    const cut = await cutRun("own_question", { state: "blocked_by_other" });
    await expectSettled(cut, await ensureFreshContinuation(db, { companyId: cut.companyId, runId: cut.runId, trigger: "held_recovery" }));
    const [task] = await db.select().from(issues).where(eq(issues.id, cut.issueId));
    expect(task!.status).toBe("blocked");
    const view = await personView(cut);
    expect(view.kinds).not.toContain("recovery_action");
    expect(view.interruption?.canRetry ?? false).toBe(false);
    await expectAnswerStartsRun(cut);
  }, 90_000);

  it("keeps today's hold, and its Retry, when the failure blocked the task from todo", async () => {
    const cut = await cutRun("own_question", { blockedFrom: "todo" });
    await expectTodaysHold(cut, await ensureFreshContinuation(db, { companyId: cut.companyId, runId: cut.runId, trigger: "held_recovery" }), "blocked");
  }, 90_000);

  it("keeps today's hold, and its Retry, when the failure's block has no record of the prior status", async () => {
    const cut = await cutRun("own_question", { blockedFrom: null });
    await expectTodaysHold(cut, await ensureFreshContinuation(db, { companyId: cut.companyId, runId: cut.runId, trigger: "held_recovery" }), "blocked");
  }, 90_000);

  it("keeps today's hold, and its Retry, when the failure blocked the task from In review", async () => {
    const cut = await cutRun("own_question", { blockedFrom: "in_review" });
    expect(await ensureFreshContinuation(db, { companyId: cut.companyId, runId: cut.runId, trigger: "held_recovery" }))
      .toEqual({ kind: "person_owned", reason: "question_pending" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, cut.holdId));
    expect(hold).toMatchObject({ status: "active", ownerType: "board" });
    const [task] = await db.select().from(issues).where(eq(issues.id, cut.issueId));
    expect(task!.status).toBe("blocked");
    expect((await personView(cut)).interruption?.canRetry).toBe(true);
  }, 90_000);

  it("keeps today's hold when the run's own card is a confirmation whose answer wakes nobody", async () => {
    const cut = await cutRun("own_confirmation");
    expect(await ensureFreshContinuation(db, { companyId: cut.companyId, runId: cut.runId, trigger: "held_recovery" }))
      .toEqual({ kind: "person_owned", reason: "question_pending" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, cut.holdId));
    expect(hold).toMatchObject({ status: "active", ownerType: "board" });
    expect(hold!.evidence.settledIntoOwnCard).toBeUndefined();
  }, 90_000);

  it("keeps today's hold, and its Retry, when the run's own question wakes the agent only on acceptance", async () => {
    const cut = await cutRun("own_question_on_accept");
    expect(await ensureFreshContinuation(db, { companyId: cut.companyId, runId: cut.runId, trigger: "held_recovery" }))
      .toEqual({ kind: "person_owned", reason: "question_pending" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, cut.holdId));
    expect(hold).toMatchObject({ status: "active", ownerType: "board" });
    // While the hold stands, the task keeps offering its Retry: no Retry is hidden behind a question that wakes nobody now.
    expect((await personView(cut)).interruption?.canRetry).toBe(true);
  }, 90_000);

  it("keeps today's hold when the pending question came from an earlier run", async () => {
    const cut = await cutRun("earlier_question");
    expect(await ensureFreshContinuation(db, { companyId: cut.companyId, runId: cut.runId, trigger: "held_recovery" }))
      .toEqual({ kind: "person_owned", reason: "question_pending" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, cut.holdId));
    expect(hold).toMatchObject({ status: "active", ownerType: "board" });
    expect(hold!.evidence.settledIntoOwnCard).toBeUndefined();
  }, 90_000);

  it("still continues a cut run with no card in a fresh run", async () => {
    const cut = await cutRun("none");
    expect(await ensureFreshContinuation(db, { companyId: cut.companyId, runId: cut.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, cut.holdId));
    expect(hold).toMatchObject({ status: "resolved", resolutionNote: "continued_fresh_from_last_saved" });
  }, 90_000);
});
