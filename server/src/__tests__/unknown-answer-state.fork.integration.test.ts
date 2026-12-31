import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments,
  issueQuestionResponseDeliveries, issueRecoveryActions, issues,
} from "@paperclipai/db";
import { issueService } from "../services/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A newer server beside this one, or the one that ran before a way back, can save an answer in a state of its own.
// What such a state means only that server knows: here the answer is left as it is.
const notOurs = ["a_state_of_tomorrow"];

describe("an answer in a state that this server doesn't know", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("unknown-answer-state-");
    db = createDb(temporary.connectionString);
    // The newer server's migration allows its own states.
    await db.execute(sql`alter table issue_question_response_deliveries drop constraint issue_question_response_deliveries_status_check`);
  }, 120_000);
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function seed(status: string) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), userId = randomUUID(), sourceRunId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Tester", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Answers", issuePrefix: `Q${companyId.slice(0, 6)}`, defaultResponsibleUserId: userId });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Assistant", status: "running", role: "engineer",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Choose a tree", status: "in_progress", assigneeAgentId: agentId,
      responsibleUserId: userId });
    // Another task's run has the agent's only place: a run that this answer starts stays queued, and no adapter is called.
    await db.insert(heartbeatRuns).values([
      { companyId, agentId, status: "running", invocationSource: "on_demand", startedAt: new Date() },
      { id: sourceRunId, companyId, agentId, status: "succeeded", invocationSource: "on_demand", startedAt: new Date(), finishedAt: new Date(),
        runtimeMode: "legacy", issueId, contextSnapshot: { issueId, taskId: issueId } },
    ]);
    const cards = issueThreadInteractionService(db);
    const card = await cards.create({ id: issueId, companyId }, { kind: "ask_user_questions", continuationPolicy: "wake_assignee", sourceRunId,
      payload: { version: 1, questions: [{ id: "tree", prompt: "Which tree?", selectionMode: "single", required: true,
        options: [{ id: "cedar", label: "Cedar" }, { id: "pine", label: "Pine" }] }] } }, { agentId, runId: sourceRunId });
    await cards.answerQuestions({ id: issueId, companyId }, card.id, { answers: [{ questionId: "tree", optionIds: ["cedar"] }] }, { userId });
    const anHourAgo = new Date(Date.now() - 3_600_000);
    await db.update(issueQuestionResponseDeliveries).set({ status, updatedAt: anHourAgo })
      .where(eq(issueQuestionResponseDeliveries.interactionId, card.id));
    const heartbeat = heartbeatService(db);
    const state = async () => ({
      delivery: await db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, card.id)),
      wakes: await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)),
      runs: await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)),
    });
    /** The wake of a waiting answer, as the newer server saves it together with a held one. */
    const saveWake = (stopped = true) => db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      idempotencyKey: `question-response:${card.id}`, requestedAt: anHourAgo, updatedAt: anHourAgo,
      payload: { issueId, interactionId: card.id, mutation: "interaction", interactionKind: "ask_user_questions", interactionStatus: "answered",
        queuedSteeringReservations: {}, _paperclipWakeContext: { issueId, taskId: issueId, interactionId: card.id, mutation: "interaction",
          interactionKind: "ask_user_questions", interactionStatus: "answered", sourceRunId, wakeReason: "issue_commented", source: "issue.interaction.respond" },
        ...(stopped ? { executionWait: { reason: "person_stop_answer", trigger: null, message: "Your answer is saved." } } : {}) } });
    /** Another run of the task ends, which hands the task to whatever waits. */
    const endAnotherRun = async () => {
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, status: "queued", invocationSource: "on_demand", runtimeMode: "legacy",
        issueId, contextSnapshot: { issueId, taskId: issueId } }).returning();
      await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, issueId));
      await heartbeat.cancelRun(run!.id, "The task changed", { suppressImmediateRecovery: true });
    };
    /** A message that the same person wrote after that, saved behind a run that has ended since. */
    const saveMessage = async (executionWait?: Record<string, unknown>) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Check May too." }).returning();
      const context = { issueId, taskId: issueId, commentId: comment!.id, wakeCommentId: comment!.id, wakeCommentIds: [comment!.id],
        wakeReason: "issue_commented", source: "issue.comment" };
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
        payload: { issueId, commentId: comment!.id, mutation: "comment", ...(executionWait ? { executionWait } : {}), _paperclipWakeContext: context } });
    };
    return { companyId, issueId, card, sourceRunId, heartbeat, state, saveWake, saveMessage, endAnotherRun };
  }

  it.each(notOurs)("isn't sent, neither when it is asked for nor by the regular look: %s", async status => {
    const f = await seed(status);
    const service = questionResponseDeliveryService(db, { heartbeat: f.heartbeat });
    const before = await f.state();
    expect(await service.deliver(f.card.id)).toBeNull();
    await service.sweepPending();
    expect(await f.state()).toEqual(before);
  }, 60_000);

  it.each(notOurs)("its saved wake starts nothing, neither in the regular look nor at the end of a run: %s", async status => {
    const f = await seed(status);
    await f.saveWake();
    const before = await f.state();
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: before.wakes[0]!.id });
    expect(await f.state()).toEqual(before);
    await f.endAnotherRun();
    const { runs, ...unchanged } = await f.state();
    expect(unchanged).toEqual({ delivery: before.delivery, wakes: before.wakes });
    expect(runs.map(run => run.status).sort()).toEqual(["cancelled", "succeeded"]);
    // It holds up nobody: a later message on the task is sent, without the answer.
    await f.saveMessage();
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const after = await f.state();
    expect(after.runs).toHaveLength(runs.length + 1);
    expect(after.delivery).toEqual(before.delivery);
    expect(after.wakes.find(wake => wake.id === before.wakes[0]!.id)).toEqual(before.wakes[0]);
  }, 60_000);

  it.each(notOurs)("leaves %s untouched when the task and another waiting message move together", async status => {
    const f = await seed(status), next = randomUUID();
    await f.saveWake(false);
    const before = await f.state();
    await f.saveMessage();
    await db.insert(agents).values({ id: next, companyId: f.companyId, name: "Next", status: "idle", adapterType: "process" });
    await issueService(db).update(f.issueId, { assigneeAgentId: next });
    const after = await f.state();
    expect(after.delivery).toEqual(before.delivery);
    expect(after.wakes.find(wake => wake.id === before.wakes[0]!.id)).toEqual(before.wakes[0]);
    expect(after.wakes.filter(wake => wake.agentId === next)).toMatchObject([{ status: "deferred_issue_execution",
      requestedByActorId: before.wakes[0]!.requestedByActorId, payload: { handedOnFor: before.wakes[0]!.requestedByActorId, mutation: "comment" } }]);
  }, 60_000);

  it.each(["held", "reserved"])("an answer that a person's Stop holds back is known, and nothing but that person starts it: %s", async status => {
    const f = await seed(status);
    await db.update(issueQuestionResponseDeliveries).set({ heldAt: new Date() }).where(eq(issueQuestionResponseDeliveries.interactionId, f.card.id));
    await f.saveWake();
    const service = questionResponseDeliveryService(db, { heartbeat: f.heartbeat });
    // The regular look notes its own hour on the wake. Everything else stays.
    const now = async () => { const state = await f.state(); return { ...state, wakes: state.wakes.map(({ updatedAt: _, ...wake }) => wake) }; };
    const before = await now();
    // Known: whoever asks hears the state. An answer of a newer server gives null.
    expect(await service.deliver(f.card.id)).toMatchObject({ status, duplicate: true });
    await service.sweepPending();
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId, requestId: before.wakes[0]!.id });
    expect(await now()).toEqual(before);
    await f.endAnotherRun();
    const after = await f.state();
    expect(after.runs.map(run => run.status).sort()).toEqual(["cancelled", "succeeded"]);
    expect(after.wakes.map(wake => [wake.id, wake.status, wake.runId])).toEqual([[before.wakes[0]!.id, "deferred_issue_execution", null]]);
    expect(["held", "reserved"]).toContain(after.delivery[0]!.status);
  }, 60_000);

  it("doesn't take the turn of a message whose hold is settled", async () => {
    const f = await seed(notOurs[0]!);
    await f.saveWake();
    const [hold] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      ownerType: "board", status: "resolved", outcome: "restored", resolvedAt: new Date(), cause: "legacy_execution_requires_reconciliation",
      fingerprint: randomUUID(), nextAction: "Continue.", evidence: { runId: f.sourceRunId } }).returning();
    const before = await f.state();
    await f.saveMessage({ reason: "execution_recovery", recoveryActionId: hold!.id, trigger: "reconciler_backstop" });
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const after = await f.state();
    expect(after.wakes.filter(wake => wake.id === before.wakes[0]!.id)).toEqual(before.wakes);
    expect(after.runs).toHaveLength(before.runs.length + 1);
  }, 60_000);

  it("a state it knows goes on as before", async () => {
    const waiting = await seed("pending");
    const service = questionResponseDeliveryService(db, { heartbeat: waiting.heartbeat });
    expect(await service.deliver(waiting.card.id)).toMatchObject({ status: "fallback_queued", mode: "wake_fallback", targetRunId: expect.any(String) });
    for (const look of ["regular", "end of a run"]) {
      const saved = await seed("fallback_queued");
      await saved.saveWake(false);
      if (look === "regular") await saved.heartbeat.resumeDeferredExecutionReceipts({ companyId: saved.companyId });
      else await saved.endAnotherRun();
      expect((await saved.state()).runs.map(run => run.status), look).toContain("queued");
    }
  }, 60_000);
});
