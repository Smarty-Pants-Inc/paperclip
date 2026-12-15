import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, createDb, heartbeatRuns, issueComments, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { FRESH_CONTINUATIONS_PER_HOUR, FRESH_CONTINUATION_SCHEMA, ensureFreshContinuation } from "../services/fresh-continuation-fallback.js";
import { sharedContinuationAttempts } from "../services/recovery/continuation-ledger.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { subscribeDeliveryWork, type DeliveryQueue } from "../services/delivery-work-notifications.js";
import { heartbeatService } from "../services/heartbeat.js";
import { queuedCommentIdsFromRunContext, withQueuedCommentIdsInWakePayload } from "../lib/queued-comment-context.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

// The hourly recovery cap paces Paperclip's own attempts. A person's own
// message or Retry is not paced by it and does not use it up; a receipt the
// system saved for a person (a restart's automatic Retry) is still paced.
suite("hourly back-off and a person's own input", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-hourly-backoff-person-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "HBP",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    await heartbeatService(db).drainActiveRunExecutions();
    await db.execute(sql`truncate table issue_recovery_actions, activity_log, agent_wakeup_requests, heartbeat_runs, issue_comments, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  /** A failed legacy run held for recovery, on a task that may already have one. */
  async function failedRun(existingIssueId?: string, chat = false) {
    const issueId = existingIssueId ?? randomUUID(), runId = randomUUID();
    const finishedAt = new Date(Date.now() - 30_000);
    if (!existingIssueId) {
      await db.insert(issues).values({ id: issueId, companyId, title: "Keep going", status: "blocked",
        assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt,
        ...(chat ? { scope: "chat", conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" as const } : {}) });
    }
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment", issueId,
      runtimeMode: "legacy", status: "failed", errorCode: "process_lost", error: "process_lost",
      startedAt: new Date(finishedAt.getTime() - 60_000), finishedAt, createdAt: new Date(finishedAt.getTime() - 61_000),
      responsibleUserId: userId, contextSnapshot: { issueId, wakeReason: "issue_assigned" },
      runnerProfileJson: { adapterDispatch: { adapterType: "process" } } });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active",
      ownerType: "board", returnOwnerAgentId: agentId, cause: "legacy_execution_requires_reconciliation",
      fingerprint: `legacy-execution:${runId}`, nextAction: "Waiting for execution recovery.", maxAttempts: 3, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: "process_lost" } });
    return { issueId, runId };
  }

  /** Paperclip's own continuations of this task in the last hour. */
  async function automaticContinuations(issueId: string, count: number) {
    for (let index = 0; index < count; index++) {
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "resolved",
        outcome: "restored", ownerType: "system", cause: "fresh_continuation", fingerprint: `fresh-continuation:${randomUUID()}`,
        nextAction: "continued", evidence: { runId: randomUUID(), continuationDelivery: "delivered",
          freshContinuation: { schema: FRESH_CONTINUATION_SCHEMA, sourceRunId: randomUUID(), trigger: "held_recovery",
            recordedAt: new Date(Date.now() - (index + 2) * 60_000).toISOString() } } });
    }
  }

  const retryWake = (issueId: string, taskRetry: Record<string, unknown>, extra: Partial<typeof agentWakeupRequests.$inferInsert> = {}) =>
    db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "task_retry",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      payload: { issueId, taskRetry }, ...extra }).returning();

  it("continues a person's own Retry at the cap, but paces a restart's automatic Retry", async () => {
    const automatic = await failedRun();
    await automaticContinuations(automatic.issueId, FRESH_CONTINUATIONS_PER_HOUR);
    await retryWake(automatic.issueId, { observedRunId: automatic.runId, initiatedBy: "restart_recovery" },
      { idempotencyKey: `restart-retry:${automatic.runId}` });
    expect(await ensureFreshContinuation(db, { companyId, runId: automatic.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "backoff" });

    const person = await failedRun();
    await automaticContinuations(person.issueId, FRESH_CONTINUATIONS_PER_HOUR);
    await retryWake(person.issueId, { observedRunId: person.runId });
    expect(await ensureFreshContinuation(db, { companyId, runId: person.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
  }, 60_000);

  it("does not count a person's continuation against Paperclip's own attempts", async () => {
    const first = await failedRun();
    await automaticContinuations(first.issueId, FRESH_CONTINUATIONS_PER_HOUR - 1);
    await retryWake(first.issueId, { observedRunId: first.runId });
    expect(await ensureFreshContinuation(db, { companyId, runId: first.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
    // Five automatic attempts and one the person asked for: the system still has its sixth.
    expect(await sharedContinuationAttempts(db, companyId, first.issueId, new Date())).toHaveLength(FRESH_CONTINUATIONS_PER_HOUR - 1);
    await db.update(agentWakeupRequests).set({ status: "completed" }).where(eq(agentWakeupRequests.companyId, companyId));
    const second = await failedRun(first.issueId);
    expect(await ensureFreshContinuation(db, { companyId, runId: second.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
  }, 60_000);

  it("continues a person's own Retry that was refused at dispatch, at the cap", async () => {
    const f = await failedRun();
    await automaticContinuations(f.issueId, FRESH_CONTINUATIONS_PER_HOUR);
    const [wake] = await retryWake(f.issueId, { observedRunId: f.runId }, { status: "completed" });
    const refusedAt = new Date(Date.now() - 10_000);
    await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", issueId: f.issueId,
      runtimeMode: "legacy", status: "cancelled", errorCode: "execution_reconciliation_required", finishedAt: refusedAt,
      createdAt: refusedAt, contextSnapshot: { issueId: f.issueId, wakeReason: "task_retry", taskRetryRequestId: wake!.id } });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "continued" });
    const [record] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${f.runId}`));
    expect(record!.evidence).toMatchObject({ freshContinuation: { personInput: true } });
  }, 60_000);

  it("paces a restart's automatic Retry that was refused at dispatch, though its dispatch is user-attributed", async () => {
    const f = await failedRun();
    await automaticContinuations(f.issueId, FRESH_CONTINUATIONS_PER_HOUR);
    const [intent] = await retryWake(f.issueId, { observedRunId: f.runId, initiatedBy: "restart_recovery" },
      { status: "completed", idempotencyKey: `restart-retry:${f.runId}` });
    // The dispatch of any Retry is user-attributed and names no initiator.
    const [dispatch] = await retryWake(f.issueId, {}, { status: "completed", idempotencyKey: `task-retry-dispatch:${intent!.id}` });
    const refusedAt = new Date(Date.now() - 10_000);
    await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", issueId: f.issueId,
      runtimeMode: "legacy", status: "cancelled", errorCode: "execution_reconciliation_required", finishedAt: refusedAt,
      createdAt: refusedAt, wakeupRequestId: dispatch!.id,
      contextSnapshot: { issueId: f.issueId, wakeReason: "task_retry", taskRetryRequestId: intent!.id } });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "backoff" });
  }, 60_000);

  it("leaves the person's chat message to run as itself after the isolated continuation that skipped the cap for it", async () => {
    // A chat's run does not adopt its other saved messages by itself.
    const f = await failedRun(undefined, true);
    await automaticContinuations(f.issueId, FRESH_CONTINUATIONS_PER_HOUR);
    // Another process space ran the failed turn: its end cannot be proven from here (split API/controller).
    await db.update(heartbeatRuns).set({ processPid: 4242, processHostHash: "replaced-server",
      processStartedAt: new Date(Date.now() - 120_000) }).where(eq(heartbeatRuns.id, f.runId));
    const [message] = await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: userId, body: "Please try again now." }).returning();
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      payload: withQueuedCommentIdsInWakePayload({ issueId: f.issueId, commentId: message!.id }, [message!.id]) });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued", isolation: "fresh_isolated_workspace", delivery: "recorded" });
    // The person's saved wake keeps waiting, whatever starts the task first.
    expect(await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`)))
      .toHaveLength(1);
    // Keep the agent's one slot busy so the delivered continuation stays queued and readable.
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    expect(next).toBeDefined();
    // The system continuation is not the person's turn: it carries none of their
    // messages, which run afterwards as the person's own wake, with its own author
    // and its own reset boundary.
    expect(queuedCommentIdsFromRunContext(next!.contextSnapshot)).not.toContain(message!.id);
    expect(await db.select({ actor: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`)))
      .toEqual([{ actor: userId }]);
  }, 60_000);


  // The queue the owning controller drains for a person's input (index.ts runs disposition, then delivery).
  const PERSON_INPUT_QUEUE = "execution-person-input" as DeliveryQueue;
  async function personInputPass() {
    await settleUnrecoverableExecutions(db);
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
  }
  async function personMessage(issueId: string) {
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
      authorUserId: userId, body: "Please try again now." }).returning();
    await heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId, commentId: message!.id, mutation: "comment" }, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId, taskId: issueId, commentId: message!.id, wakeCommentId: message!.id,
        source: "issue.comment", wakeReason: "issue_commented" } });
    return message!;
  }
  async function backedOff(f: { issueId: string; runId: string }, split: boolean) {
    await automaticContinuations(f.issueId, FRESH_CONTINUATIONS_PER_HOUR);
    if (split) await db.update(heartbeatRuns).set({ processPid: 4242, processHostHash: "replaced-server",
      processStartedAt: new Date(Date.now() - 120_000) }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(issueRecoveryActions).set({ evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
      freshContinuationCheck: { kind: "backoff", checks: 1, checkedAt: Date.now(), nextCheckAt: Date.now() + 3_000_000 } })}::jsonb` })
      .where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId), eq(issueRecoveryActions.status, "active")));
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
  }

  it("hands a person's isolated continuation to the owning controller's person-input pass, and keeps the message as the person's", async () => {
    const f = await failedRun(undefined, true);
    await backedOff(f, true);
    const signals: number[] = [];
    const unsubscribe = subscribeDeliveryWork(db, PERSON_INPUT_QUEUE, () => signals.push(Date.now()));
    let message;
    try {
      message = await personMessage(f.issueId);
      // Saving the message runs no delivery pass of its own (it may hold a chat's send lock).
      expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId))).toHaveLength(0);
      await expect.poll(() => signals.length, { timeout: 5_000 }).toBeGreaterThan(0);
    } finally { unsubscribe(); }
    await personInputPass();
    const [next] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, f.runId));
    expect(next).toBeDefined();
    expect(queuedCommentIdsFromRunContext(next!.contextSnapshot)).not.toContain(message.id);
    expect(await db.select({ actor: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`)))
      .toEqual([{ actor: userId }]);
  }, 60_000);

  it("continues a settled, replay-blocked back-off at once for a person's message, on the person-input pass", async () => {
    const f = await failedRun(undefined, true);
    await backedOff(f, false);
    // Disposition already settled the hold; only its backed-off check waits.
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "blocked", resolvedAt: new Date(),
      evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({ automaticRecovery: { policy: "preserve_without_replay_v1",
        runId: f.runId, replay: "blocked", actionOutcome: "unknown", recordedAt: new Date().toISOString() },
        freshContinuationCheck: { kind: "backoff", checks: 1, checkedAt: Date.now(), nextCheckAt: Date.now() + 3_000_000 } })}::jsonb` })
      .where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId), eq(issueRecoveryActions.status, "active")));
    const signals: number[] = [];
    const unsubscribe = subscribeDeliveryWork(db, PERSON_INPUT_QUEUE, () => signals.push(Date.now()));
    try {
      await personMessage(f.issueId);
      await expect.poll(() => signals.length, { timeout: 5_000 }).toBeGreaterThan(0);
    } finally { unsubscribe(); }
    await personInputPass();
    await heartbeatService(db).resumeQueuedRuns();
    const runs = await db.select().from(heartbeatRuns).where(and(sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`,
      sql`${heartbeatRuns.id} <> ${f.runId}`));
    expect(runs.length).toBeGreaterThan(0);
  }, 60_000);

  it("does not let a person's wake with no message or Retry skip the cap", async () => {
    const f = await failedRun();
    await automaticContinuations(f.issueId, FRESH_CONTINUATIONS_PER_HOUR);
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_annotation_reaction",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      payload: { issueId: f.issueId, mutation: "annotation_reaction" } });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "backoff" });
  }, 60_000);

  it("finds a person's new message behind five saved wakes whose messages were already delivered", async () => {
    const f = await failedRun();
    await automaticContinuations(f.issueId, FRESH_CONTINUATIONS_PER_HOUR);
    const say = async () => (await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "user",
      authorUserId: userId, body: "An earlier message" }).returning())[0]!;
    const earlier = [];
    for (let index = 0; index < 5; index++) earlier.push(await say());
    // The failed run already took the earlier messages into its turn.
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: f.issueId, wakeReason: "issue_commented",
      wakeCommentIds: earlier.map(comment => comment.id) } }).where(eq(heartbeatRuns.id, f.runId));
    for (const [index, comment] of earlier.entries()) {
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
        requestedAt: new Date(Date.now() - (10 - index) * 60_000),
        payload: withQueuedCommentIdsInWakePayload({ issueId: f.issueId, commentId: comment.id }, [comment.id]) });
    }
    const fresh = await say();
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      payload: withQueuedCommentIdsInWakePayload({ issueId: f.issueId, commentId: fresh.id }, [fresh.id]) });
    expect(await ensureFreshContinuation(db, { companyId, runId: f.runId, trigger: "held_recovery" }))
      .toMatchObject({ kind: "continued" });
  }, 60_000);

  it("leaves a continuation it can't prove safe to the owning controller, keeping each saved message as its author's", async () => {
    // A shared task (not a chat) whose failed turn ran in another process space:
    // from here its end can't be proven, so continuing now would need isolation.
    const f = await failedRun();
    await backedOff(f, true);
    const signals: number[] = [];
    const unsubscribe = subscribeDeliveryWork(db, PERSON_INPUT_QUEUE, () => signals.push(Date.now()));
    try {
      await personMessage(f.issueId);
      await expect.poll(() => signals.length, { timeout: 5_000 }).toBeGreaterThan(0);
    } finally { unsubscribe(); }
    // Nothing is continued from the person's request: no isolated run is recorded here.
    expect(await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.sourceIssueId, f.issueId),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${f.runId}`))).toHaveLength(0);
    // The backed-off check is due now, for the controller's person-input pass.
    const [hold] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.sourceIssueId, f.issueId),
      eq(issueRecoveryActions.status, "active")));
    expect(Number((hold!.evidence.freshContinuationCheck as { nextCheckAt: number }).nextCheckAt)).toBeLessThanOrEqual(Date.now());
    // The person's message stays their own saved wake.
    expect(await db.select({ actor: agentWakeupRequests.requestedByActorId }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`)))
      .toEqual([{ actor: userId }]);
  }, 60_000);
});
