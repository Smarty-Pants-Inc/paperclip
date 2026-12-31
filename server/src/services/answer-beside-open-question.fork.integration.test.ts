// test-budget:allow-standalone-db: fork-only cases for what still holds a person's answer back on a task that a failed run blocks; every case empties the tables.
// Fork: a failed run holds a task blocked while the agent's questions are open. The person answers one. The other question no longer holds that answer
// back, neither at its own start nor when recovery takes it up later, and everything else that a person has to decide does. The real routes, wake
// queue, delivery worker and recovery passes on PostgreSQL. The agent is one on the Runner; this server has none, so a run that may start fails at
// once. The time that a pass waits for is moved in the database.
import { randomUUID } from "node:crypto";
import { and, eq, isNotNull, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, approvals, authUsers, companies, companyMemberships, createDb, environmentLeases, heartbeatRuns, issueApprovals,
  issueQuestionResponseDeliveries, issueRecoveryActions, issues, issueThreadInteractions, nativeRunFinalizations } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/error-handler.js";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { issueRoutes } from "../routes/issues.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "./execution-recovery-resolution.js";
import { resetBacklogContinuationPacingForTests } from "./fresh-continuation-fallback.js";
import { filterZombieCoalesceTarget, heartbeatService } from "./heartbeat.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "./heartbeat/queue.js";
import { createHeartbeatRunPreparation, mergeCoalescedContextSnapshot, type WakeupOptions } from "./heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "./heartbeat/run-state.js";
import { issueThreadInteractionService } from "./issue-thread-interactions.js";
import { deliverNativeQuestionResponse } from "./native-runtime/native-question-bridge.js";
import { answerCustody, questionResponseDeliveryService, questionResponseDeliveryValues } from "./question-response-delivery.js";

const support = await getEmbeddedPostgresTestSupport();
type Card = Partial<typeof issueThreadInteractions.$inferInsert>;
type Payload = NonNullable<Card["payload"]>;
const QUESTIONS = { version: 1, questions: [{ id: "q", prompt: "Which bed?", required: true, selectionMode: "single", options: [{ id: "north", label: "North" }, { id: "south", label: "South" }] }] };
const ANSWER = { answers: [{ questionId: "q", optionIds: ["north"] }] };
const PLAN = { type: "issue_document", key: "plan", revisionId: randomUUID() };

describe.skipIf(!support.supported)("a person's answer beside an open question, on a task that a failed run holds", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let companyId = "", agentId = "", userId = "";
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("answer-beside-question-");
    db = createDb(temporary.connectionString);
  }, 60_000);
  beforeEach(async () => {
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: `G${companyId.slice(0, 5)}`, requireBoardApprovalForNewAgents: false, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Gardener", role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: {},
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } }, permissions: {} });
  });
  afterEach(async () => {
    await heartbeatService(db).drainActiveRunExecutions();
    resetBacklogContinuationPacingForTests(db);
    await db.execute(sql`truncate companies cascade`);
  });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  type Task = { issueId: string; runId: string };
  const ask = async (f: Task, values: Card = {}) => (await db.insert(issueThreadInteractions).values({ companyId, issueId: f.issueId, kind: "ask_user_questions",
    continuationPolicy: "wake_assignee", status: "pending", sourceRunId: f.runId, createdByAgentId: agentId, payload: QUESTIONS as Payload, ...values }).returning())[0]!.id;
  const statusOf = async (f: Task) => (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status;

  /** What follows a run's end in the product: it blocks the task and writes the hold. */
  function releaseAfter(runId: string) {
    const preparation = createHeartbeatRunPreparation(db), state = createHeartbeatRunState(db);
    const unexpected = async (): Promise<never> => { throw new Error("Unexpected stranded task during release"); };
    return createWakeQueue(db, {
      resolveResponsibleUserId: input => preparation.resolveResponsibleUserIdForRunSeed({ ...input, issueContext: input.issue,
        routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof preparation.getRoutineEnvForExecutionIssue>>,
        source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"] }),
      getRoutineEnv: input => preparation.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
      resolveSessionBeforeForWakeup: async input => state.resolveSessionBeforeForWakeup((await db.select().from(agents).where(eq(agents.id, input.agentId)))[0]!, input.taskKey),
      wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot, shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: unexpected, escalateStrandedRecoveryIssueInPlace: unexpected },
    }).releaseIssueExecution({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
  }
  /** The Runner's connection was lost, its box is proven gone or not, and the run had asked `cards`. Recovery has looked `passes` times. */
  async function heldTask(cards: Card[], { passes = 1, gone = true, code = "native_runner_connection_lost" } = {}) {
    const [task] = await db.insert(issues).values({ companyId, title: "Choose the bed", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: userId, createdByUserId: userId }).returning();
    const f = { issueId: task!.id, runId: randomUUID() }, at = new Date(Date.now() - 60_000), leaseId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: f.runId, companyId, agentId, issueId: f.issueId, nativeIssueId: f.issueId, invocationSource: "automation", responsibleUserId: userId,
      contextSnapshot: { issueId: f.issueId }, runtimeMode: "native", nativePhase: "terminal_failure", status: "failed", errorCode: code, error: "The connection was lost.",
      createdAt: at, startedAt: at, finishedAt: new Date() });
    await db.insert(nativeRunFinalizations).values({ runId: f.runId, companyId, issueId: f.issueId, phase: "terminal_failure", recoveryState: "blocked", failureCode: code, leaseOwner: null });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId: f.issueId, heartbeatRunId: f.runId, status: "active", provider: "boat", providerLeaseId: "box-1",
      ...(gone ? { status: "released", releasedAt: new Date(), cleanupStatus: "success", metadata: { remoteExecutionTermination: { schema: "paperclip.remote-termination.v1",
        companyId, runId: f.runId, leaseId, provider: "boat", providerLeaseId: "box-1", state: "destroyed", confirmedAt: new Date().toISOString() } } } : {}) });
    const ids: string[] = [];
    for (const card of cards) ids.push(await ask(f, card));
    await releaseAfter(f.runId);
    for (let i = 0; i < passes; i++) await settleUnrecoverableExecutions(db);
    expect(await statusOf(f), "the failed run blocks the task").toBe("blocked");
    return { ...f, ids };
  }

  const settle = async () => { for (let i = 0; i < 3; i++) { await heartbeatService(db).resumeQueuedRuns(); await heartbeatService(db).drainActiveRunExecutions(); } };
  const person = () => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", userId, companyIds: [companyId], source: "local_implicit", isInstanceAdmin: true }; next(); });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
    return request(app);
  };
  const answers = async (f: Task, card: string) => {
    await person().post(`/api/issues/${f.issueId}/interactions/${card}/respond`).send(ANSWER).expect(200);
    await settle();
  };
  /** The server's own work: the delivery's next try, a pass of recovery and one over the saved requests. */
  const work = async () => {
    await db.update(issueQuestionResponseDeliveries).set({ lastAttemptAt: sql`${issueQuestionResponseDeliveries.lastAttemptAt} - interval '31 seconds'` });
    await questionResponseDeliveryService(db, { heartbeat: heartbeatService(db), resolveNativeQuestion: card => deliverNativeQuestionResponse(db, card) }).sweepPending();
    await settleUnrecoverableExecutions(db);
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 120_000) }).where(eq(agentWakeupRequests.status, "deferred_issue_execution"));
    await heartbeatService(db).resumeDeferredExecutionReceipts();
    await settle();
  };
  const later = async (f: Task) => (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, f.issueId), sql`${heartbeatRuns.id} <> ${f.runId}`,
    isNotNull(heartbeatRuns.startedAt)))).map(run => run.contextSnapshot);
  /** The cards whose own run began. */
  const startedFor = async (f: Task) => (await later(f)).map(context => context?.interactionId);
  const waitOf = async (card: string) => (await db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'interactionId' = ${card}`))
    .map(wake => [wake.status, (wake.payload?.executionWait as { reason?: string } | undefined)?.reason]);
  /** What recovery said of the task when it last looked. */
  const recoverySaid = async (f: Task) => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId)))
    .map(hold => (hold.evidence.freshContinuationCheck as { reason?: string } | undefined)?.reason);
  const expectWaiting = async (f: Task & { ids: string[] }, reason = "decision_pending") => {
    expect(await later(f)).toEqual([]);
    expect(await waitOf(f.ids[0]!)).toEqual([["deferred_issue_execution", reason]]);
    expect(await statusOf(f)).toBe("blocked");
  };

  it.each([0, 1])("another open question: the answer's own run begins at once (%i passes of recovery before)", async passes => {
    const f = await heldTask([{}, {}], { passes });
    await answers(f, f.ids[0]!);
    expect(await startedFor(f)).toEqual([f.ids[0]]);
  }, 60_000);

  // Nothing proves that the old box is gone, so the answer can't start by itself. Recovery takes it up, in a new workspace.
  it.each([[1, 0], [1, 1], [2, 0], [2, 1]])("the old box may still run, %i question(s) (%i passes of recovery before): recovery goes on with the answer", async (questions, passes) => {
    const f = await heldTask(Array.from({ length: questions }, () => ({})), { passes, gone: false });
    await answers(f, f.ids[0]!);
    await expectWaiting(f, "remote_cleanup");
    await work();
    expect((await later(f)).map(context => (context?.executionContinuation as { humanResponses: { id: string }[] }).humanResponses.map(response => response.id))).toEqual([[f.ids[0]]]);
  }, 60_000);

  const held: [string, Card | null][] = [
    ["an approval", null],
    ["a connection request", { kind: "connection_intent", payload: { version: 1, prompt: "Connect the weather service.", serviceName: "Weather" } as unknown as Payload }],
    ["a confirmation", { kind: "request_confirmation", payload: { version: 1, prompt: "Dig now?" } as Payload }],
    ["a confirmation of a document", { kind: "request_confirmation", payload: { version: 1, prompt: "Is the plan right?", target: PLAN } as unknown as Payload }],
    ["a question about a document", { payload: { ...QUESTIONS, target: PLAN } as unknown as Payload }],
    ["a question that carries an action", { payload: { ...QUESTIONS, toolAction: { actionRequestId: randomUUID() } } as unknown as Payload }],
    ["a question that carries a secret", { payload: { ...QUESTIONS, secretProposal: { name: "WATER_KEY" } } as unknown as Payload }],
    ["a question that carries a connection's authority", { payload: { ...QUESTIONS, connectionAuthorization: { connectionId: randomUUID() } } as unknown as Payload }],
  ];
  describe.each([["at its own start", true], ["when recovery takes it up", false]] as const)("what still holds an answer %s", (_when, gone) => {
    it.each(held)("%s is open as well", async (_what, card) => {
      const f = await heldTask([{}, {}, ...(card ? [card] : [])], { gone });
      if (!card) {
        const [approval] = await db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending", payload: {}, requestedByAgentId: agentId }).returning();
        await db.insert(issueApprovals).values({ companyId, issueId: f.issueId, approvalId: approval!.id });
      }
      await answers(f, f.ids[0]!);
      await expectWaiting(f);
      await work();
      await expectWaiting(f);
      expect(await recoverySaid(f)).toEqual([card ? "question_pending" : "approval_pending"]);
    }, 60_000);

    it("a question that was asked after the answer, as it holds a message", async () => {
      const f = await heldTask([{}], { gone });
      // The server stops between the answer and its delivery. Before the next one tries, something new is asked.
      await issueThreadInteractionService(db).answerQuestions({ id: f.issueId, companyId, status: "blocked" }, f.ids[0]!, ANSWER, { userId });
      await ask(f);
      await work();
      await expectWaiting(f);
      expect(await recoverySaid(f)).toEqual(["question_pending"]);
    }, 60_000);
  });

  it.each([["blocks the task", { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for the rain." } }], ["puts it into the backlog", { status: "backlog" }]])(
    "the person %s after the answer, while it waits for recovery: it stays there", async (_what, change) => {
      const f = await heldTask([{}, {}], { gone: false });
      await answers(f, f.ids[0]!);
      await person().patch(`/api/issues/${f.issueId}`).send(change).expect(200);
      await work();
      expect([await later(f), await statusOf(f)]).toEqual([[], change.status]);
    }, 60_000);

  // After an interruption recovery looks at the task by itself, whether something is answered or not.
  it.each(["nothing is answered", "the answer has had its run, the one that failed", "the answer waits for another agent"])(
    "%s: two open questions stop recovery, as before", async which => {
      const answered = new Date(Date.now() - 60_000), own = which.startsWith("the answer has had");
      const f = await heldTask([own ? { status: "answered", result: { version: 1, ...ANSWER }, resolvedAt: answered, resolvedByUserId: userId } : {}, { createdAt: new Date(Date.now() - 120_000) }],
        { gone: false, code: "native_session_interrupted", passes: which === "nothing is answered" ? 1 : 0 });
      if (own) await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", reason: "issue_commented", status: "completed", runId: f.runId, requestedAt: answered,
        requestedByActorType: "user", requestedByActorId: userId, idempotencyKey: `question-response:${f.ids[0]}`,
        payload: { issueId: f.issueId, mutation: "interaction", interactionId: f.ids[0], interactionKind: "ask_user_questions", interactionStatus: "answered" } });
      if (which === "the answer waits for another agent") {
        const [other] = await db.insert(agents).values({ companyId, name: "Neighbour", role: "engineer", status: "idle", adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
        await answers(f, f.ids[0]!);
        // The board's own reassignment ends such a request, so the state is made here.
        await db.update(agentWakeupRequests).set({ agentId: other!.id }).where(eq(agentWakeupRequests.status, "deferred_issue_execution"));
      }
      await work();
      expect([await later(f), await statusOf(f), await recoverySaid(f)]).toEqual([[], "blocked", ["question_pending"]]);
    }, 60_000);

  // Two saved requests name an answered card and still bring nobody that answer. Neither may lift the wait, or the agent gets a turn without it.
  const waitsAsBefore = async (f: Task) => {
    await work();
    expect([await later(f), await statusOf(f), await recoverySaid(f)]).toEqual([[], "blocked", ["question_pending"]]);
  };

  it("the answer was on its way into the turn that broke, and is kept for the person's next message: the older question stops recovery, as before", async () => {
    const f = await heldTask([{ status: "answered", result: { version: 1, ...ANSWER }, resolvedAt: new Date(Date.now() - 60_000), resolvedByUserId: userId },
      { createdAt: new Date(Date.now() - 120_000) }], { gone: false, code: "native_session_interrupted", passes: 0 });
    const [card] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, f.ids[0]!));
    await db.insert(issueQuestionResponseDeliveries).values({ ...questionResponseDeliveryValues(card as unknown as Parameters<typeof questionResponseDeliveryValues>[0]),
      status: "reserved", deliveryMode: "steered", targetRunId: f.runId });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await db.transaction(tx => answerCustody.release(tx, run!));
    expect(await waitOf(f.ids[0]!)).toEqual([["deferred_issue_execution", "person_stop_answer"]]);
    await waitsAsBefore(f);
    expect(await waitOf(f.ids[0]!)).toEqual([["deferred_issue_execution", "person_stop_answer"]]);
  }, 60_000);

  it("a card for the agent waits to be shown to it, and its answer needs no turn: the older question stops recovery, as before", async () => {
    const f = await heldTask([{}], { gone: false, code: "native_session_interrupted", passes: 0 });
    const card = (await person().post(`/api/issues/${f.issueId}/interactions`).send({ kind: "ask_user_questions", title: "Seen?", addresseeAgentId: agentId, continuationPolicy: "none",
      payload: { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions: [{ id: "q", prompt: "Seen the frost warning?", required: true, answerMode: "single_select",
        options: [{ id: "north", label: "Seen" }] }] } } }).expect(201)).body.id as string;
    await expect.poll(() => waitOf(card)).toEqual([["deferred_issue_execution", expect.any(String)]]);
    await person().post(`/api/issues/${f.issueId}/interactions/${card}/respond`).send(ANSWER).expect(200);
    expect(await db.select().from(issueQuestionResponseDeliveries)).toEqual([]);
    await waitsAsBefore(f);
  }, 60_000);
});
