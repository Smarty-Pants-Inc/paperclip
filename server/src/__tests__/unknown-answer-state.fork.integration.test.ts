import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRuns, issueComments,
  issueQuestionResponseDeliveries, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { appendHeartbeatRunEvent, appendHeartbeatRunEventBatch } from "../services/heartbeat-run-events.js";
import { answersOnTheWay } from "../services/answers-not-brought.fork.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { issueService } from "../services/issues.js";
import { materializeNativeInteractionResponses } from "../services/native-runtime/native-interaction-bridge.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A newer server beside this one, or the one that ran before a way back, saves an answer that a person's Stop holds
// back in a state of its own. Only the sender's next message can take a held answer.
const notOurs = ["held", "reserved", "a_state_of_tomorrow"];

describe("an answer in a state that this server doesn't know", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("unknown-answer-state-");
    db = createDb(temporary.connectionString);
    closeProcessRunAdmission();
    // The newer schema, also allowing a state neither version knows.
    await db.execute(sql`alter table issue_question_response_deliveries drop constraint issue_question_response_deliveries_status_check,
      add column answering_user_id text, add column authorizing_receipt_id uuid, add column held_at timestamptz`);
  }, 120_000);
  afterAll(async () => { resetProcessRunAdmissionForTests(); await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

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
    if (notOurs.includes(status)) {
      await db.execute(sql`update issue_question_response_deliveries set status = ${status === "reserved" ? "held" : status}, answering_user_id = ${userId},
        held_at = now(), target_run_id = null, target_turn_id = null, authorizing_receipt_id = null, acknowledged_at = null,
        attempt_count = attempt_count + 1, updated_at = now() where interaction_id = ${card.id}`);
      if (status === "reserved") {
        // The carrier fell before the newer server released its reservation. Its receipt can be gone.
        const [carrier] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "failed", finishedAt: new Date(),
          contextSnapshot: { issueId, taskId: issueId, stopHeldAnswerIds: [card.id] } }).returning();
        await db.execute(sql`update issue_question_response_deliveries set status = 'reserved', target_run_id = ${carrier!.id},
          delivery_mode = 'coalesced', authorizing_receipt_id = ${randomUUID()}, attempt_count = attempt_count + 1, updated_at = now()
          where interaction_id = ${card.id} and status = 'held'`);
      }
    } else await db.update(issueQuestionResponseDeliveries).set({ status, updatedAt: anHourAgo })
      .where(eq(issueQuestionResponseDeliveries.interactionId, card.id));
    const heartbeat = heartbeatService(db);
    const accepted = async (runId: string, batch = false) => {
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), runtimeMode: "native", nativeIssueId: issueId })
        .where(eq(heartbeatRuns.id, runId));
      const event = (seq: number, eventType: string) => {
        const prpEvent = { runId, eventType, turnId: "opening", sourceEventId: randomUUID() };
        return { companyId, agentId, runId, eventType, payload: { prpEvent }, nativeSource: { sourceInstanceId: "test-runner",
          sourceEventId: prpEvent.sourceEventId, sourceSeq: seq, protocolSchemaVersion: 1, canonicalPayload: prpEvent } };
      };
      if (batch) await appendHeartbeatRunEventBatch(db, [event(1, "turn.submitted"), event(2, "turn.started")]);
      else await appendHeartbeatRunEvent(db, event(1, "turn.accepted"));
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed" });
    };
    const state = async () => ({
      delivery: await db.select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, card.id)),
      wakes: await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)),
      runs: await db.select({ id: heartbeatRuns.id, status: heartbeatRuns.status, context: heartbeatRuns.contextSnapshot,
        agentId: heartbeatRuns.agentId, responsibleUserId: heartbeatRuns.responsibleUserId }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`)),
    });
    /** The wake of a waiting answer, as the newer server saves it together with a held one. */
    const saveWake = () => db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: userId,
      idempotencyKey: `question-response:${card.id}`,
      payload: { issueId, interactionId: card.id, mutation: "interaction", interactionKind: "ask_user_questions", interactionStatus: "answered",
        queuedSteeringReservations: {}, _paperclipWakeContext: { issueId, taskId: issueId, interactionId: card.id, mutation: "interaction",
          interactionKind: "ask_user_questions", interactionStatus: "answered", sourceRunId, wakeReason: "issue_commented", source: "issue.interaction.respond" },
        executionWait: { reason: "person_stop_answer", trigger: null, message: "Your answer is saved. The agent gets it when you send a message or continue the task." } } });
    /** Another run of the task ends, which hands the task to whatever waits. */
    const endAnotherRun = async (holder = agentId) => {
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: holder, status: "queued", invocationSource: "on_demand", runtimeMode: "legacy",
        issueId, contextSnapshot: { issueId, taskId: issueId } }).returning();
      await db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, issueId));
      await heartbeat.cancelRun(run!.id, "The task changed", { suppressImmediateRecovery: true });
    };
    /** A message saved behind a run that has ended since. */
    const saveMessage = async (executionWait?: Record<string, unknown>, sender: string = userId) => {
      const actor = sender === agentId ? { authorType: "agent" as const, authorAgentId: sender } : { authorType: "user" as const, authorUserId: sender };
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, ...actor, body: "Check May too.",
        ...(executionWait ? { createdAt: anHourAgo } : {}) }).returning();
      const context = { issueId, taskId: issueId, commentId: comment!.id, wakeCommentId: comment!.id, wakeCommentIds: [comment!.id],
        wakeReason: "issue_commented", source: "issue.comment" };
      await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation", triggerDetail: "system", reason: "issue_commented",
        status: "deferred_issue_execution", requestedByActorType: actor.authorType, requestedByActorId: sender,
        payload: { issueId, commentId: comment!.id, mutation: "comment", ...(executionWait ? { executionWait } : {}), _paperclipWakeContext: context } });
      return comment!.id;
    };
    const send = async (sender?: string) => {
      const message = await saveMessage(undefined, sender);
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
      const after = await state();
      const run = after.runs.find(row => row.context?.wakeCommentId === message);
      expect(run, "the message has a turn").toBeDefined();
      return { ...after, run: run! };
    };
    return { companyId, issueId, agentId, userId, card, sourceRunId, heartbeat, state, saveWake, saveMessage, send, endAnotherRun, accepted };
  }

  it.each<[string, string]>([
    ...["none", "pending", "delivering", "fallback_queued", "delivered", "failed", ...notOurs].map((status): [string, string] => [status, "direct"]),
    ["held", "unassigned first"], ["held", "twice"], ["held", "two senders"],
  ])("hands the waiting message to the new holder once: %s, %s", async (status, route) => {
    const f = await seed(status === "none" ? "pending" : status);
    const { companyId, issueId, userId } = f;
    if (status !== "none") await f.saveWake();
    const before = await f.state();
    const messages = [[userId, await f.saveMessage()]];
    if (route === "two senders") {
      const other = randomUUID();
      await db.insert(authUsers).values({ id: other, name: "Other", email: `${other}@example.test`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: other, principalType: "user", status: "active", membershipRole: "owner" });
      messages.push([other, await f.saveMessage(undefined, other)]);
    }
    const assign = (assigneeAgentId: string | null) => issueService(db).update(issueId, { actorUserId: userId, assigneeAgentId,
      ...(assigneeAgentId ? {} : { status: "todo" as const }) });
    const holder = randomUUID(), middle = randomUUID();
    await db.insert(agents).values([holder, middle].map(id => ({ id, companyId, name: id === holder ? "Last" : "Middle",
      status: "idle", role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } })));
    if (route === "unassigned first") await assign(null);
    if (route === "twice") await assign(middle);
    await assign(holder);

    // The new holder finishes a turn. A later sweep must not start a second copy.
    const sweep = async () => {
      await db.update(agentWakeupRequests).set({ requestedAt: sql`now() - interval '1 minute'`, updatedAt: sql`now() - interval '1 minute'` })
        .where(and(eq(agentWakeupRequests.agentId, holder), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await f.heartbeat.resumeDeferredExecutionReceipts({ companyId });
    };
    await f.endAnotherRun(holder);
    for (const [author, id] of messages) {
      await sweep();
      const turns = (await f.state()).runs.filter(run => run.status === "queued");
      expect(turns).toHaveLength(1);
      const turn = turns[0]!;
      expect(turn).toMatchObject({ agentId: holder, responsibleUserId: author, context: { wakeCommentIds: [id] } });
      if (notOurs.includes(status)) {
        expect(turn.context?.interactionId).toBeUndefined();
        expect(turn.context?.interactionIds).toBeUndefined();
      } else if (status !== "none") expect(turn.context?.interactionId).toBe(f.card.id);
      await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, turn.id));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    }
    await sweep();
    const after = await f.state();
    expect(after.runs.filter(run => run.agentId === holder && run.status !== "cancelled")).toHaveLength(messages.length);
    if (notOurs.includes(status)) {
      expect(after.delivery).toEqual(before.delivery);
      expect(after.wakes.filter(w => w.idempotencyKey === before.delivery[0]!.correlationId)).toEqual(before.wakes);
    }
  });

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
    expect(runs.map(run => run.status).sort()).toEqual(["cancelled", ...before.runs.map(run => run.status)].sort());
    const after = await f.send();
    expect(after.runs).toHaveLength(runs.length + 1);
    if (status === "held") {
      const answers = await materializeNativeInteractionResponses({ db, companyId: f.companyId, issueId: f.issueId, agentId: f.agentId,
        runId: after.run.id, interactionIds: (after.run.context?.interactionIds ?? []) as string[] });
      expect(answers.map(answer => answer.interactionId)).toEqual([f.card.id]);
      expect(JSON.stringify(answers[0]!.response)).toContain("cedar");
      return;
    }
    expect(after.run.context?.interactionIds).toBeUndefined();
    expect(after.delivery).toEqual(before.delivery);
    expect(after.wakes.find(wake => wake.id === before.wakes[0]!.id)).toEqual(before.wakes[0]);
  }, 60_000);

  it("a person's second Stop returns the unread answer from the queue, not from a turn that heard it", async () => {
    const f = await seed("held");
    await f.saveWake();
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: f.userId, companyIds: [f.companyId], isInstanceAdmin: false,
        memberships: [{ companyId: f.companyId, status: "active", membershipRole: "owner" }] } as never;
      next();
    }).use("/api", issueRoutes(db, {} as never, {}), agentRoutes(db)).use(errorHandler);
    const post = async () => {
      const message = await request(app).post(`/api/issues/${f.issueId}/comments`).send({ body: "Continue.", clientRequestId: randomUUID() }).expect(201);
      const queued = async () => (await f.state()).runs.find(r => r.context?.wakeCommentId === message.body.id);
      await expect.poll(queued).toMatchObject({ status: "queued" });
      return (await queued())!;
    };
    const first = await post();
    expect(first.context?.savedInteractionIds).toEqual([f.card.id]);
    await request(app).post(`/api/heartbeat-runs/${first.id}/cancel`).send({}).expect(200);
    expect(await f.heartbeat.getRun(first.id)).toMatchObject({ status: "cancelled", startedAt: null });
    const again = await post();
    expect(again.context?.savedInteractionIds).toEqual([f.card.id]);
    await f.accepted(again.id, true);
    expect((await f.state()).delivery[0]).toMatchObject({ status: "delivered", targetRunId: again.id });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, again.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    expect((await post()).context?.savedInteractionIds).toBeUndefined();
  });

  it("a newer server can release an unread reservation after a startup failure", async () => {
    const f = await seed("held");
    await f.saveWake();
    const { run } = await f.send();
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), runtimeMode: "native", nativeIssueId: f.issueId,
      errorCode: "startup_failed", resultJson: { nativePreDispatchFailure: { version: 1, providerWorkStarted: false } } })
      .where(eq(heartbeatRuns.id, run.id));
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId: run.id, phase: "committed" });
    await db.update(agentWakeupRequests).set({ status: "failed", finishedAt: new Date() }).where(eq(agentWakeupRequests.runId, run.id));
    // The other version's release only takes back reservations for this run, never a delivered answer.
    expect(await db.execute(sql`update issue_question_response_deliveries set status = 'held', attempt_count = attempt_count + 1,
      updated_at = now() where company_id = ${f.companyId} and target_run_id = ${run.id} and status = 'reserved'
      and answering_user_id = ${f.userId} and held_at is not null and authorizing_receipt_id is not null returning id`)).toHaveLength(1);
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    const next = await f.send();
    expect(next.run.context?.savedInteractionIds).toEqual([f.card.id]);
  });

  it("settles the delivery and its wake once, including for a newer server", async () => {
    const f = await seed("held");
    await f.saveWake();
    const { run } = await f.send();
    expect(await answersOnTheWay(db, f)).toBeNull();
    await f.accepted(run.id);
    const { delivery, wakes } = await f.state();
    expect(delivery[0]).toMatchObject({ status: "delivered", deliveryMode: "coalesced", targetRunId: run.id, acknowledgedAt: expect.any(Date) });
    expect(wakes.find(w => w.idempotencyKey === delivery[0]!.correlationId)).toMatchObject({ status: "coalesced", runId: run.id, finishedAt: expect.any(Date) });
    // The newer server reserves only a held row, even if it saw the hold before this turn.
    expect(await db.execute(sql`update issue_question_response_deliveries set status = 'reserved'
      where interaction_id = ${f.card.id} and status = 'held' and answering_user_id = ${f.userId} returning id`)).toHaveLength(0);
    await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
    const next = await f.send();
    expect(next.run.context?.interactionIds).toBeUndefined();
    expect(next.delivery).toEqual(delivery);
  });

  it("a start cancelled before dispatch leaves the answer for the sender's next message", async () => {
    const f = await seed("held");
    await f.saveWake();
    const { run } = await f.send();
    await f.heartbeat.cancelRun(run.id, "Startup failed", { suppressImmediateRecovery: true });
    await f.heartbeat.resumeDeferredExecutionReceipts({ companyId: f.companyId });
    const waiting = await f.state();
    expect(waiting.runs).toHaveLength(2);
    expect(waiting.delivery[0]).toMatchObject({ status: "held", targetRunId: null, acknowledgedAt: null });
    expect(waiting.wakes.find(w => w.idempotencyKey === waiting.delivery[0]!.correlationId))
      .toMatchObject({ status: "deferred_issue_execution", runId: null });
    const next = await f.send();
    expect(next.run.context?.savedInteractionIds).toEqual([f.card.id]);
    expect(next.delivery[0]).toMatchObject({ status: "reserved", targetRunId: next.run.id, acknowledgedAt: null });
    await f.accepted(next.run.id);
    expect((await f.state()).delivery[0]).toMatchObject({ status: "delivered", targetRunId: next.run.id });
  });

  it.each(["another person", "an agent", "after /new", "wake recreated after /new"])("leaves the answer alone: %s", async who => {
    const f = await seed("held");
    if (who !== "wake recreated after /new") await f.saveWake();
    const other = randomUUID();
    await db.insert(authUsers).values({ id: other, name: "Other", email: `${other}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalId: other, principalType: "user", status: "active", membershipRole: "owner" });
    if (who.endsWith("after /new")) await db.insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId,
      authorType: "user", authorUserId: f.userId, body: "/new" });
    if (who === "wake recreated after /new") await f.saveWake();
    const before = await f.state();
    const after = await f.send(who === "another person" ? other : who === "an agent" ? f.agentId : f.userId);
    expect(after.run.context?.interactionIds).toBeUndefined();
    expect(after.delivery).toEqual(before.delivery);
    expect(after.wakes.find(w => w.id === before.wakes[0]!.id)).toEqual(before.wakes[0]);
  });

  it("doesn't take the turn of an earlier message whose hold is settled", async () => {
    const f = await seed("held");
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
      await saved.saveWake();
      if (look === "regular") await saved.heartbeat.resumeDeferredExecutionReceipts({ companyId: saved.companyId });
      else await saved.endAnotherRun();
      // The answer has its run. Whether that one has a place already depends on how the server counts the other task's run.
      expect((await saved.state()).runs.filter(run => run.id !== saved.sourceRunId && run.status !== "cancelled"), look).toHaveLength(1);
    }
  }, 60_000);
});
