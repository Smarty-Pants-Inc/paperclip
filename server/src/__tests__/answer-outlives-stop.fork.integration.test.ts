// test-budget:allow-standalone-db: a person's answer to a card and their own Stop, through the real routes, delivery and admission.
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues,
  issueThreadInteractions, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { agentRoutes } from "../routes/agents.js";
import { issueRoutes } from "../routes/issues.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { filterZombieCoalesceTarget, heartbeatService } from "../services/heartbeat.js";
import { createWakeQueue, readBoardQueuedComments } from "../modules/wake-queue/index.js";
import { mergeCoalescedContextSnapshot } from "../services/heartbeat/run-preparation.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../services/heartbeat/queue.js";
import { stopQueuedRun } from "../services/person-stop-before-turn.js";
import { requeueNativePreDispatchInput } from "../services/native-runtime/native-predispatch-input.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { activeNativeExecutionRunIds } from "../services/native-runtime/native-active-runs.js";
import { materializeNativeInteractionResponses } from "../services/native-runtime/native-interaction-bridge.js";
import { deliverOwnedPersonStops } from "../services/native-runtime/native-person-stop-delivery.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";

// Production services, routes and PostgreSQL. No agent program runs: the turn at work, its interrupt and its end are database rows.
describe("an answer given to a card just before the person's Stop", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "controller");
    temporary = await startEmbeddedPostgresTestDatabase("answer-outlives-stop-");
    db = createDb(temporary.connectionString);
    closeProcessRunAdmission();
  }, 90_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    vi.unstubAllEnvs();
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  /** Ann's message is being worked on, and the turn has put a card before her. Bob is her colleague. */
  async function turnWithCard(kind: string) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), cardId = randomUUID(), opening = randomUUID();
    const ann = randomUUID(), bob = randomUUID(), at = new Date(Date.now() - 20_000), heartbeat = heartbeatService(db);
    for (const id of [ann, bob]) await db.insert(authUsers).values({ id, name: id === ann ? "Ann" : "Bob", email: `${id}@example.test`, createdAt: at, updatedAt: at });
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: `A${companyId.slice(0, 6)}`, defaultResponsibleUserId: ann });
    for (const principalId of [ann, bob]) await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Helper", status: "running", adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" },
      runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Work", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: ann,
      ...(kind === "chat" ? { conversationAgentId: agentId, conversationUserId: ann, conversationState: "active" } : {}) });
    await db.insert(issueComments).values({ id: opening, companyId, issueId, authorType: "user", authorUserId: ann, body: "Plant a tree", createdAt: at, updatedAt: at });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, scopeKind: "issue", status: "running", startedAt: at, createdAt: at,
      nextEventSeq: 100, runtimeMode: "native", runtimeModeResolvedAt: at, responsibleUserId: ann, runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_commented", wakeCommentId: opening, wakeCommentIds: [opening], conversationSessionGeneration: 0 } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", controllerBootId: currentControllerBootId(), controllerGeneration: 1,
      leaseOwner: "this server", leaseExpiresAt: new Date(Date.now() + 600_000) });
    const event = (seq: number, eventType: string, payload: Record<string, unknown> = { prpEvent: { turnId: "turn-1" } }) =>
      db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq, eventType, payload });
    await event(1, "turn.started");
    const ask = (id: string) => db.insert(issueThreadInteractions).values({ id, companyId, issueId, sourceRunId: runId, sourceCommentId: opening, createdByAgentId: agentId,
      kind: "ask_user_questions", status: "pending", continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "tree", prompt: "Which tree?",
        selectionMode: "single", required: true, options: [{ id: "cedar", label: "Cedar" }, { id: "pine", label: "Pine" }] }] } });
    await ask(cardId);
    const app = (userId: string) => express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "session", userId, companyIds: [companyId], isInstanceAdmin: false,
        memberships: [{ companyId, status: "active", membershipRole: "owner" }] } as never;
      next();
    }).use("/api", issueRoutes(db, {} as never, {}), agentRoutes(db)).use(errorHandler);
    const answer = async (userId = ann, id = cardId) => {
      await issueThreadInteractionService(db).answerQuestions({ id: issueId, companyId }, id, { answers: [{ questionId: "tree", optionIds: ["cedar"] }] }, { userId });
      await questionResponseDeliveryService(db, { heartbeat }).deliver(id);
    };
    const run = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    /** The person's Stop route; this server's turn is interrupted, and the run ends as a stopped Pi turn does. */
    const stop = async (userId = ann) => {
      const pressed = request(app(userId)).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(response => response);
      await expect.poll(async () => JSON.stringify((await run()).resultJson?.personStopAttempts ?? []), { timeout: 15_000, interval: 20 }).toContain("pending");
      await event(50, "turn.interrupted");
      activeNativeExecutionRunIds.add(runId);
      await deliverOwnedPersonStops(db, [runId], currentControllerBootId(), new AbortController().signal).finally(() => activeNativeExecutionRunIds.delete(runId));
      expect((await pressed).status).toBe(200);
      await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    };
    /** The worker's later passes, their waits over: nobody writes. */
    const passes = async () => { for (let pass = 0; pass < 3; pass++) {
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` }).where(eq(agentWakeupRequests.companyId, companyId));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    } };
    const say = async (body: string, userId = ann) => {
      const response = await request(app(userId)).post(`/api/issues/${issueId}/comments`).send({ body, clientRequestId: randomUUID() });
      expect(response.status, JSON.stringify(response.body)).toBe(201);
      // A task's message is admitted after the route has answered, with its run in the same transaction; a chat's before.
      await expect.poll(async () => (await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        sql`${agentWakeupRequests.payload}->>'commentId' = ${response.body.id}`))).length, { timeout: 15_000, interval: 20 }).toBeGreaterThan(0);
      return response.body.id as string;
    };
    const retry = async () => {
      const response = await request(app(ann)).post(`/api/issues/${issueId}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: runId });
      expect(response.status, JSON.stringify(response.body)).toBe(202);
    };
    const next = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId))).orderBy(heartbeatRuns.createdAt);
    /** For each later run, whose it is and the answers its executor gives the model as answers to their cards. */
    const heard = async () => Promise.all((await next()).map(async one => {
      const { interactionId, interactionIds } = one.contextSnapshot as { interactionId?: string; interactionIds?: string[] };
      const answers = await materializeNativeInteractionResponses({ db, companyId, issueId, runId: one.id, agentId,
        interactionIds: [...new Set([interactionId, ...(interactionIds ?? [])])].filter((id): id is string => !!id) });
      return { by: one.responsibleUserId, answers: answers.map(given => [given.interactionId, /cedar/.test(JSON.stringify(given.response))]) };
    }));
    /** The run that waits in line works its turn to the end. */
    const finishNext = async () => {
      for (const one of (await next()).filter(({ status }) => status === "queued")) {
        await db.insert(heartbeatRunEvents).values({ companyId, runId: one.id, agentId, seq: 1, eventType: "turn.started", payload: { prpEvent: { turnId: "turn-2" } } });
        await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, one.id));
      }
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
    };
    const waiting = () => db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `question-response:${cardId}`), eq(agentWakeupRequests.status, "deferred_issue_execution")));
    return { companyId, issueId, agentId, ann, bob, opening, runId, cardId, event, ask, answer, run, stop, passes, say, retry, next, heard, finishNext, waiting, app };
  }

  // Here the asking turn has already finished: the answer gets a start of its own, not a place behind that turn.
  async function ownStart(kind: string) {
    const f = await turnWithCard(kind);
    const { companyId, agentId, issueId } = f;
    await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, f.runId));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
    await f.answer();
    const [first] = await f.next();
    expect(first).toMatchObject({ status: "queued", contextSnapshot: { interactionId: f.cardId } });
    const queue = createWakeQueue(db, {
      resolveResponsibleUserId: async () => f.ann, resolveSessionBeforeForWakeup: async () => null,
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
      wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot,
        shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
      recovery: { escalateStrandedAssignedIssue: async () => { throw new Error("unexpected escalation"); },
        escalateStrandedRecoveryIssueInPlace: async () => { throw new Error("unexpected escalation"); } },
    });
    const release = async (runId: string) => {
      await requeueNativePreDispatchInput(db, { id: runId, companyId });
      return queue.releaseIssueExecution({ companyId, runId, now: new Date(), suppressImmediateRecovery: true });
    };
    const end = async (runId: string, cause: "refusal" | "fall" | "stop", eventType?: string) => {
      const now = new Date(), status = cause === "stop" ? "cancelled" : "failed";
      if (eventType) await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId, eventType, seq: 1 });
      await db.update(heartbeatRuns).set({ status, startedAt: now, finishedAt: now, runtimeMode: "native", runtimeModeResolvedAt: now,
        nativeIssueId: issueId, errorCode: cause === "refusal" ? "native_turn_start_refused" : cause === "stop" ? "cancelled" : "startup_failed",
        resultJson: cause === "stop" ? { cancelledByActorType: "user", cancelledByUserId: f.ann }
          : cause === "refusal" ? { firstTurnDispatchCommitted: true }
          : eventType ? {} : { nativePreDispatchFailure: { version: 1, providerWorkStarted: false } } }).where(eq(heartbeatRuns.id, runId));
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed" });
      await db.update(agentWakeupRequests).set({ status, finishedAt: now }).where(eq(agentWakeupRequests.runId, runId));
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(eq(issues.id, issueId));
    };
    const wake = async () => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `question-response:${f.cardId}`))))[0]!;
    return { ...f, first: first!, end, release, wake };
  }

  for (const kind of ["task", "chat"]) {
    it(`${kind}: refusal gets one automatic start, then waits visibly for the next message`, async () => {
      const f = await ownStart(kind);
      await f.end(f.first.id, "refusal", "turn.submitted");
      await Promise.all([f.release(f.first.id), f.release(f.first.id)]);
      await f.passes();
      expect((await f.next()).map(r => r.status)).toEqual(["failed", "queued"]);
      const again = (await f.next())[1]!;
      expect(again.wakeupRequestId).toBe(f.first.wakeupRequestId);
      expect(again.contextSnapshot?.wakeCommentIds ?? []).toEqual([]);
      expect((await f.heard())[1]!.answers).toEqual([[f.cardId, true]]);
      await f.end(again.id, "refusal");
      await f.release(again.id);
      await f.passes();
      expect(await f.next()).toHaveLength(2);
      const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      const board = await readBoardQueuedComments({ executor: db, issue: issue!, activeRun: null,
        actor: { actorType: "user", actorId: f.ann, agentId: null, agentApiKeyId: null, runId: null } });
      expect(board.executionWait?.message).toMatch(/answer.*saved/i);
      expect(board.entries.map(entry => entry.comment.id)).toEqual([f.cardId]);
      await f.say("Try now");
      expect((await f.heard())[2]!.answers).toEqual([[f.cardId, true]]);
      await f.finishNext();
      await f.say("What else?");
      expect((await f.heard())[3]!.answers).toEqual([]);
    }, 120_000);

    it(`${kind}: a fall gives the answer to an earlier waiting system wake`, async () => {
      const f = await ownStart(kind);
      await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation", triggerDetail: "system",
        reason: "issue_execution_deferred", requestedByActorType: "system", requestedByActorId: "monitor", status: "deferred_issue_execution",
        requestedAt: new Date(+f.first.createdAt - 1000), payload: { issueId: f.issueId, mutation: "monitor",
          _paperclipWakeContext: { issueId: f.issueId, source: "issue.monitor", wakeReason: "issue_monitor_due" } } });
      await f.end(f.first.id, "fall");
      await f.release(f.first.id);
      expect((await f.next())[1]?.contextSnapshot?.wakeReason).toBe("issue_monitor_due");
      expect(await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${f.first.id}`)))).toEqual([]);
      expect((await f.heard())[1]!.answers).toEqual([[f.cardId, true]]);
      await f.finishNext();
      await f.passes();
      expect(await f.next()).toHaveLength(2);
    }, 120_000);

    it(`${kind}: Stop read queued, found running and left the answer bound`, async () => {
      const f = await ownStart(kind);
      // Selection hasn't finished; the process stamp rules out a generic startup handback at the second lock.
      await db.update(heartbeatRuns).set({ status: "running", startedAt: new Date(), processStartedAt: new Date() }).where(eq(heartbeatRuns.id, f.first.id));
      await stopQueuedRun(db, f.first, { userId: f.ann, pressedAt: new Date().toISOString() });
      await f.end(f.first.id, "stop");
      expect((await f.wake()).runId).toBe(f.first.id);
      expect((await f.wake()).payload).not.toHaveProperty("heldByPersonStop");
      await f.release(f.first.id);
      await f.passes();
      expect(await f.next()).toHaveLength(1);
      const message = await f.say("And plant it tomorrow");
      const next = (await f.next())[1]!;
      expect(next.contextSnapshot).toMatchObject({ savedInteractionIds: [f.cardId], wakeCommentIds: [message], wakeCommentId: message });
      expect((await f.heard())[1]!.answers).toEqual([[f.cardId, true]]);
      expect((await f.wake()).runId).toBe(next.id);
      await f.finishNext();
      await f.say("What else?");
      expect((await f.heard())[2]!.answers).toEqual([]);
    }, 120_000);
  }

  it("Stop while still queued does not return the message the card came from", async () => {
    const f = await ownStart("chat");
    expect((await request(f.app(f.ann)).post(`/api/heartbeat-runs/${f.first.id}/cancel`).send({})).status).toBe(200);
    const stopped = (await f.next())[0]!;
    const stop = stopped.resultJson?.personStop as { returned?: string[] } | undefined;
    expect(stop?.returned ?? []).not.toContain(f.opening);
    await f.passes();
    expect(await f.next()).toHaveLength(1);
    await f.say("Tomorrow, please");
    expect((await f.heard())[1]!.answers).toEqual([[f.cardId, true]]);
  }, 120_000);

  it.each(["turn.accepted", "provider.event"])("%s keeps a failed start's answer from being repeated", async event => {
    const f = await ownStart("chat");
    await f.end(f.first.id, "fall", event);
    await f.release(f.first.id);
    await f.passes();
    expect(await f.next()).toHaveLength(1);
    await f.say("What else?");
    expect((await f.heard())[1]!.answers).toEqual([]);
  }, 120_000);

  it("two cards: the second answer wins admission before release, both travel once", async () => {
    const f = await ownStart("task"), second = randomUUID();
    await f.end(f.first.id, "fall");
    await f.ask(second);
    await f.answer(f.ann, second);
    await f.release(f.first.id);
    const next = (await f.next())[1]!;
    expect(next.contextSnapshot?.interactionIds).toEqual([f.cardId, second]);
    expect((await f.heard())[1]!.answers.sort()).toEqual([[f.cardId, true], [second, true]].sort());
    await f.finishNext();
    await f.passes();
    await f.say("What else?");
    expect((await f.heard()).slice(2).map(r => r.answers)).toEqual([[]]);
  }, 120_000);

  it.each([["chat", "message"], ["chat", "Retry"], ["task", "message"], ["task", "Retry"]])("%s, Stop, then %s: the agent gets it once, and not before", async (kind, step) => {
    const f = await turnWithCard(kind);
    await f.answer();
    expect(await f.waiting(), "saved behind the turn").toHaveLength(1);
    await f.say("A text put in before the Stop");
    await f.stop();
    const returned = ((await f.run()).resultJson?.personStop as { returned?: string[] }).returned ?? [];
    expect.soft(returned, "her waiting text goes back to her input box, the message he has read does not").toHaveLength(1);
    expect.soft(returned).not.toContain(f.opening);
    await f.passes();
    expect(await f.next(), "nothing begins by itself").toEqual([]);
    await (step === "Retry" ? f.retry() : f.say("Go on, please"));
    expect(await f.heard()).toEqual([{ by: f.ann, answers: [[f.cardId, true]] }]);
    await f.finishNext();
    await f.say("And one more thing");
    await f.passes();
    expect((await f.heard()).flatMap(run => run.answers), "once").toEqual([[f.cardId, true]]);
  }, 120_000);

  it("a run stopped while it waits in line keeps the answer for the next step", async () => {
    const f = await turnWithCard("chat");
    await f.answer();
    await f.stop();
    await f.say("Go on, please");
    const [inLine] = await f.next();
    expect((await request(f.app(f.ann)).post(`/api/heartbeat-runs/${inLine!.id}/cancel`).send({})).status).toBe(200);
    await f.say("Now go on");
    expect((await f.heard()).at(-1)).toEqual({ by: f.ann, answers: [[f.cardId, true]] });
  }, 120_000);

  // The turn that asked goes on after its question. A look at its card says nothing about whether it has taken the answer up, so that one is kept.
  it.each([["a later turn that has read it does not go again", true], ["the turn that asked goes again, though that turn has looked at its card", false]] as const)("an answer given before the Stop of %s", async (_what, later) => {
    const f = await turnWithCard("task");
    if (later) {
      const [card] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, f.cardId)), asking = randomUUID(), at = new Date(Date.now() - 40_000);
      await db.insert(heartbeatRuns).values({ id: asking, companyId: card!.companyId, agentId: card!.createdByAgentId!, issueId: card!.issueId, status: "succeeded", startedAt: at, createdAt: at, finishedAt: at,
        contextSnapshot: { issueId: card!.issueId, taskId: card!.issueId } });
      await db.update(issueThreadInteractions).set({ sourceRunId: asking }).where(eq(issueThreadInteractions.id, f.cardId));
    }
    await f.answer();
    await f.event(20, "interaction.response_read", { interactionId: f.cardId, status: "answered" });
    await f.stop();
    await f.say("Go on, please");
    // Without the earlier turn that had asked: nobody had started that one.
    expect((await f.heard()).filter(run => run.by)).toEqual([{ by: f.ann, answers: later ? [] : [[f.cardId, true]] }]);
  }, 120_000);

  it("two people: another's Stop lets the answer go on, and another's message does not take it", async () => {
    const stopped = await turnWithCard("task");
    await stopped.answer();
    await stopped.stop(stopped.bob);
    await stopped.passes();
    expect(await stopped.heard()).toEqual([{ by: stopped.ann, answers: [[stopped.cardId, true]] }]);
    const kept = await turnWithCard("task");
    await kept.answer();
    await kept.stop();
    await kept.say("What is this about?", kept.bob);
    expect((await kept.heard()).flatMap(run => run.answers)).toEqual([]);
    await kept.finishNext();
    await kept.say("Go on, please");
    expect((await kept.heard()).at(-1)).toEqual({ by: kept.ann, answers: [[kept.cardId, true]] });
  }, 120_000);

  it.each(["its start was just refused", "its start and the second try were refused"])("two people: %s, and the colleague's message doesn't take the answer along", async when => {
    const f = await ownStart("task");
    await f.end(f.first.id, "refusal", "turn.submitted");
    if (when.includes("second try")) {
      await f.release(f.first.id);
      const second = (await f.next()).at(-1)!;
      await f.end(second.id, "refusal");
      await f.release(second.id);
    }
    await f.say("Bob asks something else", f.bob);
    expect((await f.heard()).at(-1), "Bob's turn, with Bob's access").toEqual({ by: f.bob, answers: [] });
    await f.finishNext();
    await f.say("Go on, please");
    expect((await f.heard()).at(-1)).toEqual({ by: f.ann, answers: [[f.cardId, true]] });
  }, 90_000);

  it.each(["/new", "/new\n"])("a refused answer stays in the conversation that %j has ended", async reset => {
    const f = await ownStart("chat");
    await f.end(f.first.id, "refusal", "turn.submitted");
    await f.say(reset);
    await f.release(f.first.id);
    await f.finishNext();
    await f.passes();
    await f.say("Something else now");
    expect((await f.heard()).slice(1).flatMap(run => run.answers)).toEqual([]);
  }, 90_000);

  it("the answer and the Stop in the same moment: neither lost nor given twice, 20 rounds", async () => {
    for (let round = 0; round < 20; round++) {
      const f = await turnWithCard("chat");
      await Promise.all([f.stop(), new Promise(resolve => setTimeout(resolve, round * 2)).then(() => f.answer())]);
      await f.say("Go on, please");
      for (let turn = 0; turn < 3; turn++) { await f.finishNext(); await f.passes(); }
      expect((await f.heard()).flatMap(run => run.answers), `round ${round}`).toEqual([[f.cardId, true]]);
    }
  }, 600_000);
});
