// Fork (ours): a failed run holds a task blocked while the agent's question is open. The person's answer must
// continue the task: through the real answer route, the real wake queue and the real recovery passes on PostgreSQL.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments,
  issueRecoveryActions, issueThreadInteractions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "./execution-recovery-resolution.js";
import { buildExecutionContinuation } from "./execution-continuation.js";
import { resetBacklogContinuationPacingForTests } from "./fresh-continuation-fallback.js";
import { filterZombieCoalesceTarget, heartbeatService } from "./heartbeat.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "./heartbeat/queue.js";
import { createHeartbeatRunPreparation, mergeCoalescedContextSnapshot, type WakeupOptions } from "./heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "./heartbeat/run-state.js";
import { issueThreadInteractionService } from "./issue-thread-interactions.js";
import { issueService } from "./issues.js";
import { questionResponseDeliveryService } from "./question-response-delivery.js";
import { errorHandler } from "../middleware/error-handler.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { issueRoutes } from "../routes/issues.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;
const ANSWER = { answers: [{ questionId: "q", optionIds: ["yes"] }] };

suite("an answered question continues the task a failed run holds", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "", userId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-answered-question-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "AQC",
      requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  }, 60_000);

  afterEach(async () => {
    resetBacklogContinuationPacingForTests(db);
    await heartbeatService(db).drainActiveRunExecutions();
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: {}, status: "idle" }).where(eq(agents.id, agentId));
    await db.execute(sql`truncate table issue_recovery_actions, native_run_finalizations, tool_invocations, issue_question_response_deliveries,
      issue_thread_interactions, activity_log, agent_wakeup_requests, environment_leases, execution_workspaces, heartbeat_runs, issues cascade`);
  });

  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  const run = (values: Partial<typeof heartbeatRuns.$inferInsert> & { issueId: string }) => ({ companyId, agentId,
    invocationSource: "automation" as const, responsibleUserId: userId, ...values,
    contextSnapshot: { issueId: values.issueId, ...values.contextSnapshot } });
  const ask = async (issueId: string, sourceRunId: string) => (await db.insert(issueThreadInteractions).values({ companyId, issueId,
    kind: "ask_user_questions", continuationPolicy: "wake_assignee", status: "pending", sourceRunId, createdByAgentId: agentId,
    payload: { version: 1, questions: [{ id: "q", prompt: "Continue?", required: true, selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] },
  }).returning())[0]!.id;

  const message = async (issueId: string, at = new Date()) => (await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
    authorUserId: userId, body: "Please go on.", createdAt: at, updatedAt: at }).returning())[0]!.id;

  /** An upload failed before the runner started. The question was open, so the hold went to the board and is checked hourly. */
  async function heldWithOpenQuestion(askedBy: "held_run" | "earlier_run", askedOnMessage = false) {
    const issueId = randomUUID(), runId = randomUUID(), finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Choose the release name", status: "blocked",
      assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    const askedAt = new Date(finishedAt.getTime() - 3_600_000);
    const messageId = askedOnMessage ? await message(issueId, new Date(askedAt.getTime() - 1_000)) : null;
    const [earlier] = await db.insert(heartbeatRuns).values(run({ issueId, nativeIssueId: issueId, runtimeMode: "native", status: "succeeded",
      createdAt: askedAt, startedAt: askedAt, finishedAt: new Date(askedAt.getTime() + 60_000),
      ...(messageId ? { contextSnapshot: { wakeCommentId: messageId, wakeCommentIds: [messageId] } } : {}) })).returning();
    await db.insert(heartbeatRuns).values(run({ id: runId, issueId, nativeIssueId: issueId, runtimeMode: "native", nativePhase: "terminal_failure",
      status: "failed", errorCode: "native_session_interrupted", error: "Signed upload failed", finishedAt,
      createdAt: new Date(finishedAt.getTime() - 11_000), startedAt: new Date(finishedAt.getTime() - 10_000) }));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "terminal_failure",
      recoveryState: "blocked", failureCode: "native_session_interrupted", leaseOwner: null });
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", status: "active",
      ownerType: "board", returnOwnerAgentId: agentId, cause: "native_session_interrupted", fingerprint: runId, maxAttempts: 3, createdAt: finishedAt,
      nextAction: "Inspect the original provider failure.", evidence: { runId, recoveryMode: "ambiguous_state",
        sourceFailureCode: "native_session_interrupted", nativeFailureBlock: { runId, statusVersion: 4 } } }).returning();
    const questionId = await ask(issueId, askedBy === "held_run" ? runId : earlier!.id);
    await settleUnrecoverableExecutions(db);
    const held = { issueId, runId, holdId: hold!.id, questionId };
    expect(await check(held.holdId)).toMatchObject({ kind: "person_owned", reason: "question_pending" });
    expect((await check(held.holdId)).nextCheckAt).toBeGreaterThan(Date.now() + 55 * 60_000);
    return held;
  }
  type Check = { kind: string; reason: string | null; nextCheckAt: number | null };
  const holdOf = async (id: string) => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, id)))[0]!;
  const check = async (id: string) => (await holdOf(id)).evidence.freshContinuationCheck as Check;
  const later = async (issueId: string, runId: string) => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, issueId),
    sql`${heartbeatRuns.createdAt} > (select created_at from heartbeat_runs where id = ${runId})`)).orderBy(heartbeatRuns.createdAt);

  /** The real routes, as the signed-in person. */
  function asPerson() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", userId, companyIds: [companyId], source: "local_implicit", isInstanceAdmin: true };
      next();
    });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    return request(app);
  }
  async function answerOnRoute(issueId: string, questionId: string) {
    const response = await asPerson().post(`/api/issues/${issueId}/interactions/${questionId}/respond`).send(ANSWER);
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    await heartbeatService(db).drainActiveRunExecutions();
  }
  /** Fills the agent's one place, so its later runs wait in the queue. */
  const occupyAgent = async () => {
    const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
    return (await db.insert(heartbeatRuns).values(run({ issueId: other!.id, status: "running", startedAt: new Date() })).returning())[0]!.id;
  };
  async function deliver() {
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
  }
  /** The agent's place is free again: the gate judges its queued runs. */
  const freeAgent = async (busyRunId: string) => {
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, busyRunId));
    await heartbeatService(db).resumeQueuedRuns();
    await heartbeatService(db).drainActiveRunExecutions();
  };
  /** Exactly one run follows the held run, and the answer stands in what it is given, once. */
  async function expectContinuedOnce(f: { issueId: string; runId: string; holdId: string; questionId: string }) {
    expect(await holdOf(f.holdId)).toMatchObject({ status: "resolved", resolutionNote: "continued_fresh_from_last_saved" });
    const following = (await later(f.issueId, f.runId)).filter(row => row.status !== "cancelled");
    expect(following.map(row => row.status)).toEqual(["queued"]);
    const given = await buildExecutionContinuation({ db, companyId, issueId: f.issueId, agentId, runId: following[0]!.id,
      context: following[0]!.contextSnapshot as Record<string, unknown>, summary: null, exposeLowTrustRaw: false });
    expect(given.humanResponses?.filter(row => row.id === f.questionId)).toMatchObject([{ status: "answered",
      result: { answers: [{ questionId: "q", optionIds: ["yes"] }] } }]);
  }

  it.each(["held_run", "earlier_run"] as const)("continues once when the %s asked and the gate cancelled the answer's own run", async askedBy => {
    const f = await heldWithOpenQuestion(askedBy);
    await answerOnRoute(f.issueId, f.questionId);
    // The answer's wake made a run, and the gate cancelled it because the task was blocked.
    expect(await later(f.issueId, f.runId)).toMatchObject([{ status: "cancelled", errorCode: "issue_not_in_progress", startedAt: null }]);
    expect((await check(f.holdId)).nextCheckAt).toBeLessThanOrEqual(Date.now());
    await occupyAgent();
    await settleUnrecoverableExecutions(db);
    await deliver();
    await expectContinuedOnce(f);
  }, 60_000);

  it("looks again while the answer's run waits in the queue, and continues once the gate cancelled it", async () => {
    const f = await heldWithOpenQuestion("earlier_run");
    const other = await occupyAgent();
    await answerOnRoute(f.issueId, f.questionId);
    expect(await later(f.issueId, f.runId)).toMatchObject([{ status: "queued" }]);
    await settleUnrecoverableExecutions(db);
    const waiting = await check(f.holdId);
    expect(waiting.kind).toBe("successor_exists");
    expect(waiting.nextCheckAt).toBeGreaterThan(Date.now());
    expect(waiting.nextCheckAt).toBeLessThanOrEqual(Date.now() + 15_000);
    await freeAgent(other);
    expect(await later(f.issueId, f.runId)).toMatchObject([{ status: "cancelled", errorCode: "issue_not_in_progress", startedAt: null }]);
    await occupyAgent();
    await db.execute(sql`update issue_recovery_actions set evidence = jsonb_set(evidence, '{freshContinuationCheck,nextCheckAt}', '0') where id = ${f.holdId}`);
    await settleUnrecoverableExecutions(db);
    await deliver();
    await expectContinuedOnce(f);
  }, 60_000);

  it("continues once when the check comes before the answer's wake", async () => {
    const f = await heldWithOpenQuestion("earlier_run");
    const other = await occupyAgent();
    await issueThreadInteractionService(db).answerQuestions({ id: f.issueId, companyId, status: "blocked" }, f.questionId, ANSWER, { userId });
    await settleUnrecoverableExecutions(db);
    await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(f.questionId);
    await deliver();
    // The answer's own run was admitted as the continuation, so the gate must let it start on the `todo` task.
    await expectContinuedOnce(f);
    await freeAgent(other);
    const [follower, ...more] = await later(f.issueId, f.runId);
    expect(more).toEqual([]);
    expect(follower!.startedAt).not.toBeNull();
    expect(follower!.errorCode).not.toBe("issue_not_in_progress");
  }, 60_000);

  /** The answer's run is the task's recorded continuation and waits for the agent's one place. */
  async function continuationWaitsInQueue() {
    const f = await heldWithOpenQuestion("earlier_run");
    const other = await occupyAgent();
    await issueThreadInteractionService(db).answerQuestions({ id: f.issueId, companyId, status: "blocked" }, f.questionId, ANSWER, { userId });
    await settleUnrecoverableExecutions(db);
    await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(f.questionId);
    await deliver();
    await expectContinuedOnce(f);
    return { ...f, other };
  }
  const task = async (id: string) => (await db.select({ status: issues.status, statusVersion: issues.statusVersion,
    startedAt: issues.startedAt }).from(issues).where(eq(issues.id, id)))[0]!;

  it("leaves a task that a person parked while its continuation waited in the queue", async () => {
    const f = await continuationWaitsInQueue();
    for (const status of ["in_progress", "todo"]) {
      const response = await asPerson().patch(`/api/issues/${f.issueId}`).send({ status });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    }
    const parked = await task(f.issueId);
    await freeAgent(f.other);
    expect(await later(f.issueId, f.runId)).toMatchObject([{ status: "cancelled", errorCode: "issue_not_in_progress", startedAt: null }]);
    expect(await task(f.issueId)).toEqual(parked);
  }, 60_000);

  it("leaves a task that a person parked after the gate admitted its continuation and before the checkout", async () => {
    const f = await continuationWaitsInQueue();
    // The same two decisions, made by the database at the moment the run is claimed.
    await db.execute(sql.raw(`create function park_task() returns trigger language plpgsql as $$ begin
      update issues set status = 'in_progress' where id = '${f.issueId}'; update issues set status = 'todo' where id = '${f.issueId}'; return null; end $$`));
    await db.execute(sql.raw(`create trigger park_task after update of status on heartbeat_runs for each row
      when (old.status = 'queued' and new.status = 'running') execute function park_task()`));
    try { await freeAgent(f.other); } finally {
      await db.execute(sql.raw("drop trigger park_task on heartbeat_runs"));
      await db.execute(sql.raw("drop function park_task()"));
    }
    expect(await later(f.issueId, f.runId)).toMatchObject([{ status: "cancelled", errorCode: "issue_not_in_progress" }]);
    expect(await task(f.issueId)).toMatchObject({ status: "todo" });
  }, 60_000);

  /** The release that follows a run's end: it starts the next saved wake of the task, or settles it. */
  function releaseAfter(runId: string) {
    const prep = createHeartbeatRunPreparation(db), state = createHeartbeatRunState(db);
    const unexpected = async (): Promise<never> => { throw new Error("Unexpected stranded task during release"); };
    return createWakeQueue(db, {
      resolveResponsibleUserId: input => prep.resolveResponsibleUserIdForRunSeed({ ...input, issueContext: input.issue,
        routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof prep.getRoutineEnvForExecutionIssue>>,
        source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"] }),
      getRoutineEnv: input => prep.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
      resolveSessionBeforeForWakeup: async input => state.resolveSessionBeforeForWakeup(
        (await db.select().from(agents).where(eq(agents.id, input.agentId)))[0]!, input.taskKey),
      wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot,
        shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: unexpected, escalateStrandedRecoveryIssueInPlace: unexpected },
    }).releaseIssueExecution({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
  }
  /** The agent's runs really run and end: a process agent, whose work here is nothing. */
  const agentRuns = (command: string, args: string[] = []) => db.update(agents)
    .set({ adapterType: "process", adapterConfig: { command, args } }).where(eq(agents.id, agentId));
  const answerAll = async (issueId: string, ids: string[]) => {
    for (const id of ids) await issueThreadInteractionService(db).answerQuestions({ id: issueId, companyId, status: "blocked" }, id, ANSWER, { userId });
  };
  const deliverAnswers = async (ids: string[]) => {
    for (const id of ids) await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(id);
  };
  /** The turns that continue the task. The product's repair of a process run that reports no outcome is not one. */
  const turns = async (f: { issueId: string; runId: string }) => (await later(f.issueId, f.runId)).filter(row => row.startedAt !== null
    && (row.contextSnapshot as { wakeReason?: string }).wakeReason !== "issue_disposition_repair");
  const carriedBy = (row: typeof heartbeatRuns.$inferSelect) => ((row.contextSnapshot as { executionContinuation?: {
    humanResponses?: Array<{ id: string }> } }).executionContinuation?.humanResponses ?? []).map(answer => answer.id).sort();
  /** Recovery's run is running, and the answer stands in its input. */
  const recoveryRunHas = (f: { issueId: string; runId: string }, questionId: string) => vi.waitFor(async () => {
    const rows = await turns(f);
    expect(rows).toMatchObject([{ status: "running" }]);
    expect(carriedBy(rows[0]!)).toEqual([questionId]);
  }, { timeout: 10_000 });
  const answerWakes = async (ids: string[]) => (await db.select().from(agentWakeupRequests).where(inArray(agentWakeupRequests.idempotencyKey,
    ids.map(id => `question-response:${id}`)))).map(wake => [wake.status, wake.error]);

  it.each([
    ["recovery's run is queued first", 1], ["recovery's run is queued first", 2],
    ["the answer's wake takes the continuation", 1], ["the answer's wake takes the continuation", 2],
    ["the answer's wake comes before recovery", 1], ["the answer's wake comes before recovery", 2],
  ] as const)("starts one turn with every answer in it when %s (%i answered)", async (order, count) => {
    await agentRuns("/bin/true");
    const f = await heldWithOpenQuestion("earlier_run");
    const questions = [f.questionId, ...(count === 2 ? [await ask(f.issueId, f.runId)] : [])];
    const other = await occupyAgent();
    await answerAll(f.issueId, questions);
    if (order === "the answer's wake comes before recovery") {
      await deliverAnswers(questions);
      await freeAgent(other);
      await db.execute(sql`update issue_recovery_actions set evidence = jsonb_set(evidence, '{freshContinuationCheck,nextCheckAt}', '0') where id = ${f.holdId}`);
      await settleUnrecoverableExecutions(db);
      await deliver();
    } else {
      await settleUnrecoverableExecutions(db);
      if (order === "recovery's run is queued first") await deliver();
      await deliverAnswers(questions);
      await deliver();
      await freeAgent(other);
    }
    await heartbeatService(db).drainActiveRunExecutions();
    const [turn, ...more] = await turns(f);
    expect(more).toEqual([]);
    expect(turn).toMatchObject({ status: "succeeded" });
    expect(carriedBy(turn!)).toEqual([...questions].sort());
    expect((await answerWakes(questions)).filter(([status]) => status === "deferred_issue_execution")).toEqual([]);
  }, 60_000);

  it("starts no second turn when a person's message ran between recovery's run and the answer's wake", async () => {
    await agentRuns("/bin/sleep", ["2"]);
    const f = await heldWithOpenQuestion("earlier_run", true);
    await answerAll(f.issueId, [f.questionId]);
    await settleUnrecoverableExecutions(db);
    await deliver();
    await recoveryRunHas(f, f.questionId);
    const later = await message(f.issueId);
    await heartbeatService(db).wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      payload: { issueId: f.issueId, commentId: later }, requestedByActorType: "user", requestedByActorId: userId,
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, commentId: later, wakeCommentId: later, wakeReason: "issue_commented", source: "issue.comment" } });
    await deliverAnswers([f.questionId]);
    expect(await answerWakes([f.questionId])).toEqual([["deferred_issue_execution", null]]);
    await heartbeatService(db).drainActiveRunExecutions();
    expect((await turns(f)).map(row => (row.contextSnapshot as { wakeReason?: string; interactionId?: string }))
      .map(context => [context.wakeReason, context.interactionId ?? null])).toEqual([["issue_recovery_action_restored", null], ["issue_commented", null]]);
    expect(await answerWakes([f.questionId])).toEqual([["cancelled", "Recovery's run already took this answer"]]);
  }, 60_000);

  it("makes no wake for an answer that recovery's run took and ended before the answer was sent", async () => {
    await agentRuns("/bin/true");
    const f = await heldWithOpenQuestion("earlier_run");
    await answerAll(f.issueId, [f.questionId]);
    await settleUnrecoverableExecutions(db);
    await deliver();
    await heartbeatService(db).drainActiveRunExecutions();
    const [turn] = await turns(f);
    expect(turn).toMatchObject({ status: "succeeded" });
    expect(await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db) }).deliver(f.questionId))
      .toMatchObject({ status: "delivered", mode: "coalesced", targetRunId: turn!.id });
    await heartbeatService(db).drainActiveRunExecutions();
    expect(await answerWakes([f.questionId])).toEqual([]);
    expect(await turns(f)).toHaveLength(1);
  }, 60_000);

  it("gives an answer its own turn when recovery's run failed", async () => {
    await agentRuns("/bin/false");
    const f = await heldWithOpenQuestion("earlier_run");
    const other = await occupyAgent();
    await answerAll(f.issueId, [f.questionId]);
    await settleUnrecoverableExecutions(db);
    await deliver();
    await deliverAnswers([f.questionId]);
    await freeAgent(other);
    const own = (await turns(f)).filter(row => (row.contextSnapshot as { interactionId?: string }).interactionId === f.questionId);
    expect((await turns(f))[0]).toMatchObject({ status: "failed" });
    expect(own).toHaveLength(1);
  }, 60_000);

  it("gives an answer its own turn when it was saved after recovery's run started", async () => {
    await agentRuns("/bin/sleep", ["2"]);
    const f = await heldWithOpenQuestion("earlier_run");
    await answerAll(f.issueId, [f.questionId]);
    await settleUnrecoverableExecutions(db);
    await deliver();
    await recoveryRunHas(f, f.questionId);
    const late = await ask(f.issueId, (await turns(f))[0]!.id);
    await answerAll(f.issueId, [late]);
    await deliverAnswers([f.questionId, late]);
    await heartbeatService(db).drainActiveRunExecutions();
    expect((await turns(f)).map(row => (row.contextSnapshot as { interactionId?: string }).interactionId ?? null)).toEqual([null, late]);
  }, 60_000);

  // A native run keeps the whole history on its row. What it sent is the opening, so only that counts.
  it.each([
    ["the full history", "succeeded", ["bootstrap"], "bootstrap", "cancelled"],
    ["a compact opening with the answer", "succeeded", ["bootstrap", "resume"], "compact", "cancelled"],
    ["a compact opening without the answer", "succeeded", ["bootstrap"], "compact", "queued"],
    // The task waits for the recovery of the failed run, and the answer's wake waits with it.
    ["the full history and failed", "failed", ["bootstrap"], "bootstrap", "deferred_issue_execution"],
  ] as const)("settles the answer's wake after a native recovery run that sent %s", async (_name, status, rendered, sent, wake) => {
    const f = await heldWithOpenQuestion("earlier_run");
    await occupyAgent();
    await answerAll(f.issueId, [f.questionId]);
    await settleUnrecoverableExecutions(db);
    await deliver();
    await deliverAnswers([f.questionId]);
    expect(await answerWakes([f.questionId])).toEqual([["deferred_issue_execution", null]]);
    const [recovery] = await later(f.issueId, f.runId);
    const context = recovery!.contextSnapshot as Record<string, unknown>;
    const executionContinuation = await buildExecutionContinuation({ db, companyId, issueId: f.issueId, agentId, runId: recovery!.id,
      context, summary: null, exposeLowTrustRaw: false });
    await db.update(heartbeatRuns).set({ status, startedAt: new Date(), finishedAt: new Date(), runtimeMode: "native", nativeIssueId: f.issueId,
      ...(status === "failed" ? { errorCode: "adapter_failed", error: "The provider failed" } : {}),
      contextSnapshot: { ...context, executionContinuation },
      runnerProfileJson: { nativeOpeningHumanResponses: { bootstrap: {}, resume: {}, ...Object.fromEntries(rendered.map(branch => [branch, { [f.questionId]: "sha256" }])) } },
    }).where(eq(heartbeatRuns.id, recovery!.id));
    await db.insert(heartbeatRunEvents).values({ companyId, runId: recovery!.id, agentId, seq: 1, eventType: "turn.submitted",
      payload: { prpEvent: { payload: { text: sent === "compact" ? '{"schema":"paperclip.native-continuation.v1"}'
        : '{"schema":"paperclip.native-model-envelope.v3"} ## Current request and continuation context' } } } });
    await releaseAfter(recovery!.id);
    expect((await answerWakes([f.questionId]))[0]![0]).toBe(wake);
    expect((await later(f.issueId, f.runId)).filter(row => (row.contextSnapshot as { interactionId?: string }).interactionId === f.questionId))
      .toHaveLength(wake === "queued" ? 1 : 0);
  }, 60_000);

  // The run that held the task's execution lock ends between the checkout's clean-up and its write. The checkout then
  // takes that lock over in a second write, which has to compare recovery's release too.
  it.each([["takes a task that still stands as recovery released it", false], ["leaves a task that a person parked since", true]] as const)(
    "a checkout that takes over an ended run's lock %s", async (_name, parked) => {
      const f = await continuationWaitsInQueue();
      const [waiting] = await later(f.issueId, f.runId);
      const released = (await db.select({ statusVersion: issues.statusVersion, lastStatusDecisionId: issues.lastStatusDecisionId })
        .from(issues).where(eq(issues.id, f.issueId)))[0]!;
      if (parked) for (const status of ["in_progress", "todo"] as const) await db.update(issues).set({ status }).where(eq(issues.id, f.issueId));
      await db.update(issues).set({ executionRunId: f.other }).where(eq(issues.id, f.issueId));
      const before = await task(f.issueId);
      await db.execute(sql.raw(`create function end_owner() returns trigger language plpgsql as $$ begin
        update heartbeat_runs set status = 'succeeded', finished_at = now() where id = '${f.other}' and status = 'running'; return null; end $$`));
      await db.execute(sql.raw("create trigger end_owner after update on issues for each statement execute function end_owner()"));
      try {
        const checkout = issueService(db).checkout(f.issueId, agentId, ["todo"], waiting!.id, { companyId, releasedTask: released });
        if (parked) await expect(checkout).rejects.toMatchObject({ status: 409 });
        else await expect(checkout).resolves.toMatchObject({ status: "in_progress", checkoutRunId: waiting!.id, executionRunId: waiting!.id });
      } finally {
        await db.execute(sql.raw("drop trigger end_owner on issues"));
        await db.execute(sql.raw("drop function end_owner()"));
      }
      // The lock really was taken over, or could have been: its owner had ended.
      expect((await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.other)))[0]!.status).toBe("succeeded");
      if (parked) expect(await task(f.issueId)).toEqual(before);
    }, 60_000);

  it("keeps the task held while another question is open", async () => {
    const f = await heldWithOpenQuestion("earlier_run");
    await ask(f.issueId, f.runId);
    await answerOnRoute(f.issueId, f.questionId);
    expect((await check(f.holdId)).nextCheckAt).toBeGreaterThan(Date.now() + 55 * 60_000);
    expect(await holdOf(f.holdId)).toMatchObject({ status: "active" });
  }, 60_000);

  it("leaves the hourly check when an agent answers an earlier run's question", async () => {
    const f = await heldWithOpenQuestion("earlier_run");
    const [reviewer] = await db.insert(agents).values({ companyId, name: `Reviewer ${randomUUID()}`, role: "engineer", status: "idle",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
    const [work] = await db.insert(issues).values({ companyId, title: "Review", status: "in_progress", assigneeAgentId: reviewer!.id }).returning();
    const [answering] = await db.insert(heartbeatRuns).values({ ...run({ issueId: work!.id, status: "running", startedAt: new Date() }),
      agentId: reviewer!.id }).returning();
    await issueThreadInteractionService(db).answerQuestions({ id: f.issueId, companyId, status: "blocked" }, f.questionId, ANSWER,
      { agentId: reviewer!.id, runId: answering!.id });
    expect(await db.select({ status: issueThreadInteractions.status }).from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.id, f.questionId))).toEqual([{ status: "answered" }]);
    expect((await check(f.holdId)).nextCheckAt).toBeGreaterThan(Date.now() + 55 * 60_000);
  }, 60_000);

  it.each([
    ["had started", { startedAt: new Date() }, {}],
    ["carried no answer", {}, { interactionId: undefined, mutation: undefined }],
    ["carried an answer that another run already opened with", {}, { opened: true }],
    ["carried an answer that a running run already read", {}, { read: true }],
  ] as const)("still counts a later cancelled run that %s as the successor", async (_name, columns, context) => {
    const f = await heldWithOpenQuestion("held_run");
    const answered = { interactionId: f.questionId, interactionStatus: "answered", mutation: "interaction", wakeReason: "issue_commented" };
    await issueThreadInteractionService(db).answerQuestions({ id: f.issueId, companyId, status: "blocked" }, f.questionId, ANSWER, { userId });
    if ("opened" in context) await db.insert(heartbeatRuns).values(run({ issueId: f.issueId, status: "succeeded", createdAt: new Date(Date.now() - 7_200_000),
      startedAt: new Date(), finishedAt: new Date(), contextSnapshot: answered }));
    if ("read" in context) {
      const [reader] = await db.insert(heartbeatRuns).values(run({ issueId: f.issueId, status: "succeeded", createdAt: new Date(Date.now() - 7_200_000),
        startedAt: new Date(Date.now() - 7_200_000), finishedAt: new Date() })).returning();
      await db.insert(heartbeatRunEvents).values({ companyId, runId: reader!.id, agentId, seq: 1, eventType: "interaction.response_read",
        payload: { issueId: f.issueId, interactionId: f.questionId, status: "answered" } });
    }
    await db.insert(heartbeatRuns).values(run({ issueId: f.issueId, status: "cancelled", errorCode: "issue_not_in_progress", finishedAt: new Date(),
      ...columns, contextSnapshot: "opened" in context || "read" in context ? answered : { ...answered, ...context } }));
    await settleUnrecoverableExecutions(db);
    expect(await holdOf(f.holdId)).toMatchObject({ status: "active" });
    expect(await check(f.holdId)).toMatchObject({ kind: "successor_exists", nextCheckAt: null });
  }, 60_000);
});
