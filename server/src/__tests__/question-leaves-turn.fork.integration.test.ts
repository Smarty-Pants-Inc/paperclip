// Fork: an agent that puts up a question goes on with its turn, in a chat and on a task. The card stays until the person answers, and their answer is
// brought to the agent once, in a turn of its own: also when the agent has handed its task in while the question was open.
// Real PostgreSQL, heartbeat service, executor, card and answer routes and run end; only the provider session is a stand-in (see the helper).
import { randomUUID } from "node:crypto";
import { and, eq, inArray, isNotNull, like, sql } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, chatConversations, chatEndpoints, chatExternalPrincipals, chatIdentityLinks, chatMessageLinks, chatPublications, companyMemberships, heartbeatRuns, issueComments, issueQuestionResponseDeliveries, issueRelations, issues, issueThreadInteractions, statusDecisions, toolApplications, toolConnections } from "@paperclipai/db";
import { enqueueChatRunLifecycleMilestones } from "../services/chat-run-publications.js";
import { expirePendingInteractionsOnClosedIssues } from "../services/closed-issue-interaction-sweep.js";
import { createDurableChatWakeupRequest } from "../services/durable-chat-wakeup.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { approveOnIssue } from "../services/headless-events-schedules-interactions.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { queueIssueAssignmentWakeup } from "../services/issue-assignment-wakeup.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { projectNativeRuntimeRequest } from "../services/native-runtime/native-question-bridge.js";
import { materializeRuntimeQuestionFallback } from "../services/native-runtime/native-session-executor.js";
import { EXTERNAL_CHAT_MESSAGE_WAKE_MUTATION, EXTERNAL_CHAT_MESSAGE_WAKE_REASON } from "../services/queued-comment-delivery.js";
import { issueService } from "../services/issues.js";
import { returnQueuedStopInput } from "../services/person-stop-before-turn.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { chatCardTurns, type Turn } from "./helpers/chat-card-turns.fork.js";
import { describeEmbeddedPostgres, waitForCondition } from "./helpers/native-restart.js";

vi.mock("../services/heartbeat.js", async load => (await import("./helpers/chat-stand-in.fork.js")).withStandIn(await load<typeof import("../services/heartbeat.js")>()));

const QUESTION = "Which colour?", ORDER = "Ask me for the colour, then tell the gardener.", LATER = "Is there anything else?", DONE = "The gardener knows.";
const PLACES = [["a chat", true], ["a task", false]] as const;

// Count assigned answers, never a mention in history. A compact opening carries its own events.
function brings(text: string, id: string): boolean {
  const opening = JSON.parse(text);
  if (opening.schema === "paperclip.native-continuation.v1") {
    return opening.completion.criterionIds.includes("human_response")
      && JSON.parse(opening.events).humanResponses?.some((answer: { id: string }) => answer.id === id) === true;
  }
  return opening.interactionResponses?.some((answer: { interactionId: string }) => answer.interactionId === id) === true;
}

describeEmbeddedPostgres("an agent's question leaves its turn alone", () => {
  const t = chatCardTurns();
  type Chat = Awaited<ReturnType<typeof t.chat>>;
  /** The agent's own cards. */
  const asks = (f: Chat) => t.db().select().from(issueThreadInteractions).where(and(eq(issueThreadInteractions.issueId, f.issueId), eq(issueThreadInteractions.createdByAgentId, f.agentId)));
  const card = async (f: Chat) => (await asks(f))[0]!;
  /** Whether the server's worker still has the delivery of an answer of this task before it. */
  const toBeDelivered = async (f: Chat) => (await t.db().select({ id: issueQuestionResponseDeliveries.id }).from(issueQuestionResponseDeliveries).where(and(eq(issueQuestionResponseDeliveries.issueId, f.issueId), inArray(issueQuestionResponseDeliveries.status, ["pending", "delivering"])))).length > 0;
  /** A later turn: it answers, and on a task it hands in its report. */
  const later = async (turn: Turn, conversation: boolean) => { await turn.final(`Answer ${turn.number}.`); if (!conversation) await turn.finish(`Answer ${turn.number}.`); };
  /** The turns that were given the answer as an answer. */
  const given = async (f: Chat) => { const id = (await card(f)).id; return t.turns().filter(turn => brings(turn.opening, id)); };
  const until = async (what: string, met: () => Promise<boolean>, f: Chat) => waitForCondition(what, met, 40_000).catch(async error => { throw new Error(`${(error as Error).message}: ${await f.dump()}`); });
  /** The question stands, and its turn has gone on or was ended there. */
  const asked = async (f: Chat, wentOn: () => boolean) => {
    await until("the question to stand, and the turn to go on or to have ended", async () => (await f.cards()).length === 1 && (wentOn() || t.turns()[0]?.cancelled === true), f);
    expect({ wentOn: wentOn() }, await f.dump()).toEqual({ wentOn: true });
  };
  /** The answer comes to the agent by itself. What the person writes after it is answered as well, and the answer doesn't come again. */
  const heardOnce = async (f: Chat) => {
    await until("the answer to be brought", async () => (await given(f)).length > 0, f);
    await f.ended();
    // On a task, what a person writes opens it again (the comment route does that before the wake).
    if (await f.status() === "done") await issueService(t.db()).update(f.issueId, { status: "todo", actorUserId: f.userId });
    await f.send(LATER);
    await until("the later message to be read", async () => t.turns().some(turn => turn.opening.includes(LATER)), f);
    await f.ended();
    expect({ given: (await given(f)).length, waiting: await f.waiting(), runs: await bad(f) }, await f.dump()).toEqual({ given: 1, waiting: 0, runs: [] });
  };
  /** The task's cards as the page is given them: what isn't pending there can't be answered. */
  const onThePage = async (f: Chat) => { const response = await t.person().get(`/api/issues/${f.issueId}/interactions`); expect(response.status).toBe(200); return (response.body as Array<{ status: string }>).map(one => one.status); };
  /** Runs that didn't end well. */
  const bad = async (f: Chat) => t.db().select({ status: heartbeatRuns.status, code: heartbeatRuns.errorCode }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.agentId, f.agentId), sql`${heartbeatRuns.status} <> 'succeeded'`));

  it.each(PLACES)("in %s, the step after the question is done, the card stays, and the answer starts one turn", async (_where, conversation) => {
    const f = await t.chat(conversation);
    let told: string | undefined;
    t.play(async turn => {
      if (turn.number > 1) return later(turn, conversation);
      told = (await turn.card("questions", QUESTION)).instruction;
      await turn.tool("tell-the-gardener");
      await turn.final("The gardener knows. Which colour, see the card.");
    });
    await f.send(ORDER);
    await f.ended();
    expect({ turns: t.turns().map(turn => ({ steps: turn.steps.filter(step => !step.startsWith("card")), cancelled: turn.cancelled })), cards: await f.cards(), told: told?.includes("this turn goes on") }, await f.dump())
      .toEqual({ turns: [{ steps: ["tell-the-gardener"], cancelled: false }], cards: [{ kind: "ask_user_questions", status: "pending" }], told: true });
    await f.answer((await card(f)).id);
    await heardOnce(f);
    // Nothing of this answer was there while the first turn worked, so nobody is told that it may be used.
    expect((await given(f))[0]!.opening).not.toContain("may have used the answer already");
  }, 180_000);

  it("the agent asks on a task and hands it in as done: the task waits, the card stays, and the answer starts one turn", async () => {
    const f = await t.chat(false);
    t.play(async turn => {
      if (turn.number > 1) return later(turn, false);
      await turn.card("questions", QUESTION);
      await turn.finish(DONE);
    });
    await f.send(ORDER);
    await f.ended();
    expect({ turns: t.turns().length, status: await f.status(), cards: await f.cards() }, await f.dump()).toEqual({ turns: 1, status: "in_review", cards: [{ kind: "ask_user_questions", status: "pending" }] });
    await f.answer((await card(f)).id);
    await heardOnce(f);
  }, 180_000);

  /** The person writes after the question. Then it holds nothing any more, so the agent's report finishes the task while the question is open. */
  const finishedWithOpenQuestion = async () => {
    const f = await t.chat(false), written = Promise.withResolvers<void>();
    let wentOn = false, begun = false;
    t.play(async turn => {
      if (begun) return later(turn, false);
      begun = true;
      await turn.card("questions", QUESTION);
      wentOn = true; await written.promise;
      await turn.read();
      await turn.finish("The gardener knows, and the gate is shut.");
    });
    await f.send(ORDER);
    await asked(f, () => wentOn);
    try { await f.sendInto("Please shut the gate as well."); } finally { written.resolve(); }
    await f.ended();
    expect({ status: await f.status(), cards: await f.cards() }, await f.dump()).toEqual({ status: "done", cards: [{ kind: "ask_user_questions", status: "pending" }] });
    return f;
  };

  it("a task is finished while the agent's question is open: the card stays, also over a server's start, and the answer opens the task again and starts one turn", async () => {
    const f = await finishedWithOpenQuestion();
    await expirePendingInteractionsOnClosedIssues(t.db());
    expect(await onThePage(f)).toEqual(["pending"]);
    await f.answer((await card(f)).id);
    expect(await f.status(), await f.dump()).toBe("in_progress");
    await heardOnce(f);
  }, 180_000);

  it.each(["current", "superseded", "one-line"])("the task is finished between answer and wake: only the owner can open it (%s)", async claim => {
    const f = await t.chat(false), closing = Promise.withResolvers<void>();
    let wentOn = false;
    t.play(async turn => {
      if (turn.number > 1) return later(turn, false);
      await turn.card("questions", QUESTION);
      wentOn = true; await closing.promise;
      await turn.finish(DONE);
    });
    await f.send(ORDER);
    try {
      await asked(f, () => wentOn);
      const [task] = await t.db().select().from(issues).where(eq(issues.id, f.issueId)), { id } = await card(f);
      // The delivery has read the task as open; its wake comes only once the turn has ended and the task is done.
      const wakeup: ReturnType<typeof t.heartbeat>["wakeup"] = async (...args) => {
        closing.resolve();
        await f.ended();
        expect(await f.status(), await f.dump()).toBe("done");
        return t.heartbeat().wakeup(...args);
      };
      if (claim === "one-line") {
        await approveOnIssue(t.db(), f.issueId, {
          companyId: f.companyId, companyName: "Garden", companyPrefix: "GRD", agentIdentityPolicy: "open_local_profiles",
          principalType: "user", userId: f.userId, agentId: null, agentName: null, agentRole: null, actorProfile: null,
          scopes: null, isInstanceAdmin: false, responsibleUserId: f.userId,
        }, { interactionId: id, answer: "Blue" }, {
          onWakeAssignee: async ({ assigneeAgentId, issueId, interactionId, interactionKind, interactionStatus, sourceCommentId }) => {
            const input = { issueId, interactionId, interactionKind, interactionStatus };
            await wakeup(assigneeAgentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
              payload: { ...input, sourceCommentId, mutation: "interaction" }, idempotencyKey: `interaction:${interactionId}:${interactionStatus}`,
              requestedByActorType: "user", requestedByActorId: f.userId, contextSnapshot: { ...input, taskId: issueId, wakeReason: "issue_commented" } });
          },
        });
        expect(await t.db().select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, id))).toHaveLength(0);
      } else {
        await issueThreadInteractionService(t.db()).answerQuestions(task!, id, { answers: [{ questionId: "q1", optionIds: ["blue"] }] }, { userId: f.userId });
        const deliver = (admit: typeof wakeup, now?: () => Date) =>
          questionResponseDeliveryService(t.db(), { heartbeat: { ...t.heartbeat(), wakeup: admit }, now }).deliver(id);
        if (claim === "superseded") {
          // Both workers see the task open. Close it after takeover and let the stale worker try first.
          let afterStale;
          await deliver(async (...stale) => {
            await deliver(async (...owner) => {
              await wakeup(...stale);
              const wakes = await t.db().select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
                eq(agentWakeupRequests.idempotencyKey, `question-response:${id}`)));
              afterStale = { status: await f.status(), wakes: wakes.length };
              return t.heartbeat().wakeup(...owner);
            }, () => new Date(Date.now() + 60_000));
            return null;
          });
          expect(afterStale, await f.dump()).toEqual({ status: "done", wakes: 0 });
        } else await deliver(wakeup);
      }
    } finally { closing.resolve(); }
    await until("the answer to be brought", async () => (await given(f)).length > 0, f);
    await f.ended();
    expect({ given: (await given(f)).length, waiting: await f.waiting(), runs: await bad(f) }, await f.dump()).toEqual({ given: 1, waiting: 0, runs: [] });
  }, 180_000);

  it("the person answers by the one-line route on a finished task: the answer starts one turn", async () => {
    const f = await finishedWithOpenQuestion();
    const response = await t.person().post(`/api/issues/${f.issueId}/approve`).send({ interactionId: (await card(f)).id, answer: "Blue" });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    // As the server's own worker takes saved answers up.
    await questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).sweepPending();
    await heardOnce(f);
  }, 180_000);

  it("a question that was asked before this rule, on a finished task: the answer is kept in the task and starts nothing", async () => {
    const f = await finishedWithOpenQuestion();
    // As the servers before this rule stored it.
    await t.db().update(issueThreadInteractions).set({ payload: sql`${issueThreadInteractions.payload} - 'answerStartsTurn'` }).where(eq(issueThreadInteractions.issueId, f.issueId));
    expect(await onThePage(f)).toEqual(["expired"]);
    await f.answer((await card(f)).id);
    await new Promise(resolve => setTimeout(resolve, 3_000));
    await f.ended();
    expect({ card: (await card(f)).status, status: await f.status(), turns: t.turns().length, waiting: await f.waiting() }, await f.dump()).toEqual({ card: "answered", status: "done", turns: 1, waiting: 0 });
  }, 180_000);

  /** Another agent of the company. */
  const colleague = async (f: Chat) => {
    const [first] = await t.db().select().from(agents).where(eq(agents.id, f.agentId)), id = randomUUID();
    await t.db().insert(agents).values({ id, companyId: f.companyId, name: `Colleague ${id.slice(0, 6)}`, role: "engineer", status: "idle", adapterType: first!.adapterType, adapterConfig: first!.adapterConfig, runtimeConfig: {}, permissions: {} });
    return id;
  };
  /** The card is no longer open to the person, and an answer that comes all the same starts nothing. */
  const settledWithTheTask = async (f: Chat) => {
    const { id } = await card(f), before = t.turns().length;
    expect(await onThePage(f), await f.dump()).toEqual(["expired"]);
    await t.person().post(`/api/issues/${f.issueId}/interactions/${id}/respond`).send({ answers: [{ questionId: "q1", optionIds: ["blue"] }] });
    await questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).sweepPending();
    await new Promise(resolve => setTimeout(resolve, 3_000));
    await f.ended();
    expect({ status: await f.status(), turns: t.turns().length, waiting: await f.waiting() }, await f.dump()).toEqual({ status: "done", turns: before, waiting: 0 });
  };

  it.each((["the agent itself, from another run", "the person", "another agent"] as const).flatMap(who => [[who, "", false], [who, ", after the person has written a remark", true]] as const))(
    "a waiting task with an open question is closed by %s%s: the question stays open only if its own agent closed the task", async (who, _when, remark) => {
    const f = await t.chat(false);
    t.play(async turn => { if (turn.number > 1) return later(turn, false); await turn.card("questions", QUESTION); });
    await f.send(ORDER);
    await f.ended();
    if (remark) await t.db().insert(issueComments).values({ companyId: f.companyId, issueId: f.issueId, authorType: "user", authorUserId: f.userId, body: "Leave it, I'll paint the gate myself." });
    if (who === "the person") {
      const response = await t.person().patch(`/api/issues/${f.issueId}`).send({ status: "done" });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    } else await issueService(t.db()).update(f.issueId, { status: "done", actorAgentId: who === "another agent" ? await colleague(f) : f.agentId });
    await expirePendingInteractionsOnClosedIssues(t.db());
    expect(await f.status(), await f.dump()).toBe("done");
    if (who !== "the agent itself, from another run") return settledWithTheTask(f);
    expect(await onThePage(f), await f.dump()).toEqual(["pending"]);
    await f.answer((await card(f)).id);
    await heardOnce(f);
  }, 180_000);

  it("a finished task with an open question is given to another agent: the question is no longer open, for its answer would start nothing", async () => {
    const f = await finishedWithOpenQuestion();
    expect(await onThePage(f)).toEqual(["pending"]);
    await issueService(t.db()).update(f.issueId, { assigneeAgentId: await colleague(f), actorUserId: f.userId });
    await settledWithTheTask(f);
  }, 180_000);

  /** The person's answer on the page, or by the one-line route. */
  const sendAnswer = (f: Chat, id: string, how: "on a page that was still open" | "by the one-line route") => how === "by the one-line route" ? t.person("session").post(`/api/issues/${f.issueId}/approve`).send({ interactionId: id, answer: "Blue" })
    : t.person("session").post(`/api/issues/${f.issueId}/interactions/${id}/respond`).send({ answers: [{ questionId: "q1", optionIds: ["blue"] }] });

  it.each(["on a page that was still open", "by the one-line route"] as const)("a finished task with an open question is given to another agent, and the person answers %s: the answer is refused, so that they see it, and the card doesn't read as answered", async how => {
    const f = await finishedWithOpenQuestion(), { id } = await card(f), before = t.turns().length;
    await issueService(t.db()).update(f.issueId, { assigneeAgentId: await colleague(f), actorUserId: f.userId });
    const response = await sendAnswer(f, id, how);
    await questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).sweepPending();
    await f.ended();
    expect({ refused: response.status, answered: (await card(f)).resolvedAt, page: await onThePage(f), turns: t.turns().length }, `${JSON.stringify(response.body)} ${await f.dump()}`)
      .toEqual({ refused: 409, answered: null, page: ["expired"], turns: before });
  }, 180_000);

  it.each([["by its assignment", "before the answer", "while the turn still works"], ["by its assignment", "after the answer", "while the turn still works"], ["by a message", "after the answer", "while the turn still works"], ["by a message", "before the answer", "after the turn"]] as const)(
    "a turn that was started %s asks, %s the task has to wait for another one, and it's closed %s: the answer is brought once, and the task waits on", async (started, waits, when) => {
    const f = await t.chat(false), closed = Promise.withResolvers<void>();
    let wentOn = false, during = "";
    t.play(async turn => {
      if (turn.number > 1) { during = await f.status(); return later(turn, false); }
      await turn.card("questions", QUESTION);
      wentOn = true;
      if (when === "while the turn still works") await closed.promise;
      await turn.final(DONE);
    });
    if (started === "by a message") await f.send(ORDER);
    else await t.heartbeat().wakeup(f.agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned", requestedByActorType: "user", requestedByActorId: f.userId, payload: { issueId: f.issueId, mutation: "update" },
      contextSnapshot: { issueId: f.issueId, taskId: f.issueId, taskKey: f.issueId, source: "issue.update" } });
    // Another run of the agent closes it, as it can through the API.
    const close = async () => { await issueService(t.db()).update(f.issueId, { status: "done", actorAgentId: f.agentId }); expect(await f.status(), await f.dump()).toBe("done"); };
    try {
      await asked(f, () => wentOn);
      const [other] = await t.db().insert(issues).values({ companyId: f.companyId, title: "Buy the paint", status: "todo" }).returning();
      const wait = async () => { await t.db().insert(issueRelations).values({ companyId: f.companyId, issueId: other!.id, relatedIssueId: f.issueId, type: "blocks" }); };
      if (waits === "before the answer") await wait();
      if (when === "after the turn") { await f.ended(); await close(); }
      await answerHere(f);
      if (waits === "after the answer") await wait();
      if (when === "while the turn still works") await close();
    } finally { closed.resolve(); }
    await until("the answer to be brought", async () => (await given(f)).length > 0, f);
    await f.ended();
    expect({ given: (await given(f)).length, during, waiting: await f.waiting() }, await f.dump()).toEqual({ given: 1, during: "blocked", waiting: 0 });
  }, 180_000);

  it.each(["the agent", "the agent's manager"] as const)("%s is retired between the person's answer and its delivery, so the task can't be opened again: the delivery ends as failed, and an answer behind it is heard", async who => {
    const f = await finishedWithOpenQuestion(), next = await finishedWithOpenQuestion(), manager = who === "the agent" ? null : await colleague(f);
    if (manager) await t.db().update(agents).set({ reportsTo: manager }).where(eq(agents.id, f.agentId));
    for (const one of [f, next]) {
      const [task] = await t.db().select().from(issues).where(eq(issues.id, one.issueId));
      await issueThreadInteractionService(t.db()).answerQuestions(task!, (await card(one)).id, { answers: [{ questionId: "q1", optionIds: ["blue"] }] }, { userId: one.userId });
    }
    const retired = await t.person().post(`/api/agents/${manager ?? f.agentId}/terminate`).send({});
    expect(retired.status, JSON.stringify(retired.body)).toBe(200);
    const sweep = () => questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).sweepPending();
    await sweep();
    await until("the answer behind it to be brought", async () => (await given(next)).length > 0, next);
    // As the server's worker goes on: it tries again until the delivery is over.
    for (let tries = 1; tries < 5; tries++) await sweep();
    await next.ended();
    const [delivery] = await t.db().select({ status: issueQuestionResponseDeliveries.status, code: issueQuestionResponseDeliveries.lastErrorCode }).from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, (await card(f)).id));
    expect({ delivery, status: await f.status(), given: (await given(f)).length, next: (await given(next)).length, left: await toBeDelivered(f) }, await f.dump())
      .toEqual({ delivery: { status: "failed", code: "question_response_reopen_failed" }, status: "done", given: 0, next: 1, left: false });
  }, 180_000);

  it("the saved answer to a question of a finished task no longer fits its delivery, so nobody is given it: the task stays finished", async () => {
    const f = await finishedWithOpenQuestion(), { id } = await card(f), [task] = await t.db().select().from(issues).where(eq(issues.id, f.issueId));
    await issueThreadInteractionService(t.db()).answerQuestions(task!, id, { answers: [{ questionId: "q1", optionIds: ["blue"] }] }, { userId: f.userId });
    await t.db().update(issueQuestionResponseDeliveries).set({ payloadSha256: "0".repeat(64) }).where(eq(issueQuestionResponseDeliveries.interactionId, id));
    await questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).sweepPending();
    await f.ended();
    const [delivery] = await t.db().select({ status: issueQuestionResponseDeliveries.status, code: issueQuestionResponseDeliveries.lastErrorCode }).from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, id));
    expect({ delivery, status: await f.status(), given: (await given(f)).length }, await f.dump()).toEqual({ delivery: { status: "failed", code: "question_response_payload_digest_mismatch" }, status: "done", given: 0 });
  }, 180_000);

  it.each([["the agent", "on a page that was still open"], ["the agent's manager", "on a page that was still open"], ["the agent", "by the one-line route"]] as const)("%s is retired before the person answers a question of a finished task, %s: the answer is refused, so that they see it", async (who, how) => {
    const f = await finishedWithOpenQuestion(), manager = who === "the agent" ? null : await colleague(f), { id } = await card(f);
    if (manager) await t.db().update(agents).set({ reportsTo: manager }).where(eq(agents.id, f.agentId));
    expect((await t.person().post(`/api/agents/${manager ?? f.agentId}/terminate`).send({})).status).toBe(200);
    const response = await sendAnswer(f, id, how);
    expect({ refused: response.status, answered: (await card(f)).resolvedAt, status: await f.status(), left: await toBeDelivered(f) }, `${JSON.stringify(response.body)} ${await f.dump()}`)
      .toEqual({ refused: 409, answered: null, status: "done", left: false });
  }, 180_000);

  it.each(PLACES.flatMap(([place, chat]) => (["done", "waiting"] as const).flatMap(end =>
    (["without looking", "after looking at the cards"] as const).map(look => [place, end, look, chat] as const))))(
    "in %s a queued message ends %s %s: the answer promised its own turn gets it", async (_place, end, look, chat) => {
      const f = await t.chat(chat), answered = Promise.withResolvers<void>();
      let id = "";
      t.play(async turn => {
        if (turn.number === 1) {
          id = (await turn.card("questions", QUESTION)).id;
          await answered.promise;
          await turn.final("Asked.");
        } else if (turn.number === 2) {
          if (look === "after looking at the cards") await turn.look();
          await turn.final("Watered.");
          if (end === "waiting") await turn.waitFor(id, "Waiting for the colour.");
          else await turn.finish("Watered.");
        } else await later(turn, chat);
      });
      await f.send(ORDER);
      try {
        await asked(f, () => !!id);
        await f.send("Please water the beds.", { mode: "queue", runId: t.turns()[0]!.runId, revision: randomUUID(), state: "pending" });
        await f.answer(id);
      } finally { answered.resolve(); }
      await until("the queued message to start", async () => t.turns().length >= 2, f);
      await f.ended();
      const message = t.turns()[1]!.opening;
      expect(message).toContain("Please water the beds.");
      expect(message).toContain("leave what depends on it to that turn");
      expect(await given(f), await f.dump()).toHaveLength(1);
      expect((await given(f))[0]).toBe(t.turns()[2]);
      await heardOnce(f);
    }, 180_000);

  it("seven answers behind a queued message each get a turn even though the note names only five", async () => {
    const f = await t.chat(false), answered = Promise.withResolvers<void>();
    const titles = Array.from({ length: 7 }, (_, i) => `Colour for bed ${i + 1}?`), ids: string[] = [];
    t.play(async turn => {
      if (turn.number === 1) {
        for (const title of titles) ids.push((await turn.card("questions", title)).id);
        await answered.promise;
        await turn.final("Asked.");
      } else {
        // Let the automatic worker try the remaining answers during a compact opening, before this turn ends.
        if (turn.number === 3) await f.putIn();
        await later(turn, false);
      }
    });
    await f.send(ORDER);
    try {
      await until("all questions to stand", async () => ids.length === titles.length, f);
      await f.send("Please water the beds.", { mode: "queue", runId: t.turns()[0]!.runId, revision: randomUUID(), state: "pending" });
      for (const id of ids) await f.answer(id);
    } finally { answered.resolve(); }
    await until("the queued message to start", async () => t.turns().length >= 2, f);
    await f.ended();
    const message = t.turns()[1]!.opening;
    expect(message).toContain("Please water the beds.");
    const note = message.split("they have already answered these cards of yours:")[1]?.split("The answer comes")[0];
    expect(titles.filter(title => note?.includes(title))).toEqual(titles.slice(0, 5));
    const deliveries = t.turns().slice(2).map(turn => ids.filter(id => brings(turn.opening, id)));
    expect(deliveries, await f.dump()).toHaveLength(ids.length);
    expect(deliveries).toEqual(expect.arrayContaining(ids.map(id => [id])));
    expect(await f.waiting()).toBe(0);
  }, 180_000);

  it("the agent goes on by itself before the answer: its reply does not take the promised turn", async () => {
    const f = await t.chat(false), answered = Promise.withResolvers<void>();
    let id = "";
    t.play(async turn => {
      if (turn.number === 1) {
        id = (await turn.card("questions", QUESTION)).id;
        await answered.promise;
        await turn.final("Asked.");
        await turn.goOn("More to do.");
      } else if (turn.number === 2) {
        await turn.final("Watered.");
        await turn.finish("Watered.");
      } else await later(turn, false);
    });
    await f.send(ORDER);
    try {
      await asked(f, () => !!id);
      // Save the answer now, but let the continuation queue first. Start neither until both wakes exist.
      closeProcessRunAdmission();
      const [task] = await t.db().select().from(issues).where(eq(issues.id, f.issueId));
      await issueThreadInteractionService(t.db()).answerQuestions(task!, id, { answers: [{ questionId: "q1", optionIds: ["blue"] }] }, { userId: f.userId });
      answered.resolve();
      await t.heartbeat().drainActiveRunExecutions();
      await t.heartbeat().dispatchPendingNativeStatusWakeups();
      await until("the continuation to queue", async () => (await t.db().select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "queued"),
          sql`${heartbeatRuns.contextSnapshot}->>'statusDecisionSource' = 'native_status_decision'`))).length === 1, f);
      await questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).deliver(id);
    } finally {
      answered.resolve();
      resetProcessRunAdmissionForTests();
    }
    await t.heartbeat().resumeQueuedRuns();
    await f.ended();
    expect(t.turns()[1]?.opening, await f.dump()).toContain("leave what depends on it to that turn");
    expect(await given(f), await f.dump()).toHaveLength(1);
    expect((await given(f))[0]).toBe(t.turns()[2]);
    expect(await f.waiting()).toBe(0);
  }, 180_000);

  it.each([true, false])("two cards: the next turn is promised only the unused answer (message looks: %s)", async look => {
    const f = await t.chat(false), first = Promise.withResolvers<void>(), second = Promise.withResolvers<void>();
    const ids: string[] = [];
    let working = false;
    t.play(async turn => {
      if (turn.number === 1) {
        for (const title of [QUESTION, "Which size?"]) ids.push((await turn.card("questions", title)).id);
        await first.promise;
        await turn.final("Asked.");
      } else if (turn.number === 2) {
        working = true;
        await second.promise;
        if (look) await turn.look();
        await turn.final("Watered.");
        await turn.finish("Watered.");
      } else await later(turn, false);
    });
    await f.send(ORDER);
    try {
      await until("both questions to stand", async () => ids.length === 2, f);
      await f.send("Please water the beds.", { mode: "queue", runId: t.turns()[0]!.runId, revision: randomUUID(), state: "pending" });
      await f.answer(ids[0]!);
      first.resolve();
      await until("the message turn to start", async () => working, f);
      await f.answer(ids[1]!);
    } finally { first.resolve(); second.resolve(); }
    await f.ended();
    const turns = t.turns();
    expect(turns[1]?.opening, await f.dump()).toContain("leave what depends on it to that turn");
    expect(turns.filter(turn => brings(turn.opening, ids[0]!))).toEqual([turns[2]]);
    expect(turns[2]!.opening.includes("leave what depends on it to that turn")).toBe(!look);
    expect(turns.filter(turn => brings(turn.opening, ids[1]!)), await f.dump()).toHaveLength(look ? 0 : 1);
    expect(await f.waiting()).toBe(0);
  }, 180_000);

  it("the asking turn fails after the answer: a later comment cannot take the promised turn", async () => {
    const f = await t.chat(false), answered = Promise.withResolvers<void>();
    let id = "";
    t.play(async turn => {
      if (turn.number !== 1) return later(turn, false);
      id = (await turn.card("questions", QUESTION)).id;
      await answered.promise;
      throw new Error("The provider went away after asking.");
    });
    await f.send(ORDER);
    try {
      await asked(f, () => !!id);
      await f.answer(id);
    } finally { answered.resolve(); }
    await f.ended();
    expect((await bad(f))[0]?.status).toBe("failed");
    const response = await t.person("session").post(`/api/issues/${f.issueId}/comments`).send({ body: LATER });
    expect(response.status).toBe(201);
    await until("the comment to be read", async () => t.turns().some(turn => turn.opening.includes(LATER)), f);
    await f.ended();
    expect((await given(f)).length, await f.dump()).toBe(1);
    expect(await f.waiting()).toBe(0);
  }, 180_000);

  it.each(["with its last words only", "with a report that waits for the answer", "with a report that says done"] as const)(
    "the person answers while the turn on a task works, and the agent looks at its card and ends %s, without a word of the answer: it is brought once, and that turn is told that it may be used", async how => {
    const f = await t.chat(false), answered = Promise.withResolvers<void>();
    let wentOn = false;
    t.play(async turn => {
      if (turn.number > 1) return later(turn, false);
      const { id } = await turn.card("questions", QUESTION);
      wentOn = true; await answered.promise;
      await turn.look();
      await turn.final("The gardener knows. That is all.");
      if (how === "with a report that waits for the answer") await turn.waitFor(id, DONE);
      if (how === "with a report that says done") await turn.finish(DONE);
    });
    await f.send(ORDER);
    try {
      await asked(f, () => wentOn);
      const response = await t.person().post(`/api/issues/${f.issueId}/interactions/${(await card(f)).id}/respond`).send({ answers: [{ questionId: "q1", optionIds: ["blue"] }] });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    } finally { answered.resolve(); }
    await heardOnce(f);
    expect((await given(f))[0]!.opening).toContain("may have used the answer already");
  }, 180_000);

  it("the person answers by the one-line route while the turn on a task works, and the agent reports that it waits for the answer: the report is taken, and the answer is brought once", async () => {
    const f = await t.chat(false), answered = Promise.withResolvers<void>();
    let wentOn = false;
    t.play(async turn => {
      if (turn.number > 1) return later(turn, false);
      const { id } = await turn.card("questions", QUESTION);
      wentOn = true; await answered.promise;
      await turn.final("The gardener knows."); await turn.waitFor(id, DONE);
    });
    await f.send(ORDER);
    try {
      await asked(f, () => wentOn);
      const response = await t.person().post(`/api/issues/${f.issueId}/approve`).send({ interactionId: (await card(f)).id, answer: "Blue" });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      await until("the answer to wait behind the turn", async () => await f.waiting() > 0, f);
    } finally { answered.resolve(); }
    await until("the answer to be brought", async () => (await given(f)).length > 0, f);
    await f.ended();
    const [first] = await t.db().select({ why: statusDecisions.reasonCode }).from(statusDecisions).where(eq(statusDecisions.runId, t.turns()[0]!.runId)).orderBy(statusDecisions.createdAt).limit(1);
    expect({ why: first?.why, turns: t.turns().length, given: (await given(f)).length, waiting: await f.waiting(), runs: await bad(f) }, await f.dump()).toEqual({ why: "response_wake_waiting_for_input", turns: 2, given: 1, waiting: 0, runs: [] });
  }, 180_000);

  it.each(PLACES.flatMap(([where, conversation]) => (["a script", "the card tool"] as const).map(by => [where, by, conversation] as const)))(
    "in %s, the agent asks two questions in one turn by %s, and the person answers the first while it works and the second afterwards: both answers are brought, each once", async (_where, by, conversation) => {
    t.askBy(by);
    const f = await t.chat(conversation), answered = Promise.withResolvers<void>(), ids: string[] = [], told: Array<boolean | undefined> = [];
    let wentOn = false;
    t.play(async turn => {
      if (turn.number > 1) return later(turn, conversation);
      for (const title of [QUESTION, "Which size?"]) told.push((await turn.card("questions", title, {}, made => { ids.push(made.id); })).instruction?.includes("this turn goes on"));
      wentOn = true; await answered.promise;
      await turn.look();
      await turn.final("The gardener knows. That is all.");
    });
    await f.send(ORDER);
    try {
      await until("both questions to stand", async () => wentOn || t.turns()[0]?.cancelled === true, f);
      expect({ asked: ids.length, wentOn, told }, await f.dump()).toEqual({ asked: 2, wentOn: true, told: [true, true] });
      const response = await t.person().post(`/api/issues/${f.issueId}/interactions/${ids[0]}/respond`).send({ answers: [{ questionId: "q1", optionIds: ["blue"] }] });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    } finally { answered.resolve(); }
    await f.ended();
    expect((await f.cards()).map(one => one.status), await f.dump()).toEqual(["answered", "pending"]);
    await f.answer(ids[1]!);
    const brought = () => ids.map(id => t.turns().filter(turn => brings(turn.opening, id)).length);
    await until("both answers to be brought", async () => brought().every(times => times > 0), f);
    await f.ended();
    expect({ brought: brought(), waiting: await f.waiting(), runs: await bad(f) }, await f.dump()).toEqual({ brought: [1, 1], waiting: 0, runs: [] });
  }, 180_000);

  /** A person who is signed in here answers on the page. */
  const answerHere = async (f: Chat) => answerAs(f, (await card(f)).id, "session");
  /** An outside chat is connected with the task or chat, such as Slack, or a voice call ("speko"): the server publishes the agent's questions there. */
  const connectOutsideChat = async (f: Chat, provider: "slack" | "speko" = "slack") => {
    const { companyId } = f, endpointId = randomUUID(), connectionId = randomUUID(), applicationId = randomUUID(), conversationId = randomUUID();
    await t.db().insert(toolApplications).values({ id: applicationId, companyId, applicationKey: `chat:${provider}:${endpointId}`, name: `${provider} ${endpointId}`, type: "chat", status: "active" });
    await t.db().insert(toolConnections).values({ id: connectionId, companyId, applicationId, uid: endpointId, name: `${provider} ${endpointId}`, connectionPurpose: "channel", transport: "chat_sdk", status: "active" });
    await t.db().insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider, publicId: randomUUID(), assignedAgentId: f.agentId, status: "active" });
    await t.db().insert(chatConversations).values({ id: conversationId, companyId, endpointId, issueId: f.issueId, externalConversationId: "garden", externalThreadId: `garden:${endpointId}`, externalLabel: "Garden", state: "active" });
    return { endpointId, conversationId };
  };
  /** Another run of the agent on this task that waits for its next try. It came from an outside chat, or it brings the answer to a card that was shown in one. */
  const outsideRun = async (f: Chat, came: "from an outside chat" | "from an answer in one") => {
    const id = randomUUID(), earlier = randomUUID();
    if (came === "from an answer in one") {
      const { endpointId, conversationId } = await connectOutsideChat(f);
      await t.db().insert(chatPublications).values({ companyId: f.companyId, issueId: f.issueId, endpointId, conversationId, idempotencyKey: `interaction:${earlier}:${endpointId}`, state: "published", payload: { text: "Which size?", interactionId: earlier } });
      // The outside chat is no longer connected: this turn's own question doesn't go there.
      await t.db().update(chatConversations).set({ state: "completed" }).where(eq(chatConversations.id, conversationId));
    }
    await t.db().insert(heartbeatRuns).values({ id, companyId: f.companyId, agentId: f.agentId, invocationSource: "automation", status: "scheduled_retry", runtimeMode: "legacy",
      contextSnapshot: { issueId: f.issueId, ...(came === "from an outside chat" ? { source: "chat:slack" } : { source: "issue.interaction.respond", interactionId: earlier }) } });
    return id;
  };

  it.each([
    ["on a task, and the question is published in an outside chat", false, async (f: Chat): Promise<string | null> => { await connectOutsideChat(f); return null; }],
    ["in a chat, and a voice call is connected with it, where the question is published", true, async (f: Chat): Promise<string | null> => { await connectOutsideChat(f, "speko"); return null; }],
    ["on a task, and another live run on it came from an outside chat", false, (f: Chat) => outsideRun(f, "from an outside chat")],
    ["on a task, and another live run on it brings an answer from an outside chat", false, (f: Chat) => outsideRun(f, "from an answer in one")],
  ] as const)("a turn that was started here asks %s: the turn ends at its question, for the answer would cut it off, and the answer starts one turn", async (_why, conversation, outside) => {
    const f = await t.chat(conversation);
    let after = false, told: string | undefined, other: string | null = null;
    t.play(async turn => {
      if (turn.number > 1) return later(turn, conversation);
      other = await outside(f);
      await turn.card("questions", QUESTION, {}, made => { told = made.instruction; });
      after = true;
      await turn.tool("tell-the-gardener"); await turn.final("The gardener knows.");
    });
    await f.send(ORDER);
    await until("the turn to end at its question or to go on", async () => after || t.turns()[0]?.cancelled === true, f);
    if (other) await t.db().update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, other));
    await f.ended();
    expect({ after, told, cancelled: t.turns().map(turn => turn.cancelled), cards: await f.cards() }, await f.dump()).toEqual({ after: false, told: undefined, cancelled: [true], cards: [{ kind: "ask_user_questions", status: "pending" }] });
    await answerHere(f);
    await heardOnce(f);
  }, 180_000);

  /** The agent has asked, and its question stands in the outside chat as well: posted, as its worker marks it. The turn was started here, or by that chat. */
  const askedInBoth = async (conversation: boolean, startedBy = "issue.comment") => {
    const f = await t.chat(conversation), { endpointId, conversationId } = await connectOutsideChat(f, conversation ? "speko" : "slack");
    t.play(async turn => { if (turn.number > 1) return later(turn, conversation); await turn.card("questions", QUESTION); });
    await f.send(ORDER, null, startedBy);
    await f.ended();
    const { id } = await card(f), posted = await t.db().update(chatPublications).set({ state: "published", publishedAt: new Date(), providerMessageId: `posted-${id}` })
      .where(and(eq(chatPublications.issueId, f.issueId), eq(chatPublications.idempotencyKey, `interaction:${id}:${endpointId}`))).returning();
    expect(posted.length, await f.dump()).toBe(1);
    return { f, id, endpointId, conversationId };
  };
  const answerAs = async (f: Chat, id: string, as: Parameters<typeof t.person>[0]) => {
    const response = await t.person(as).post(`/api/issues/${f.issueId}/interactions/${id}/respond`).send({ answers: [{ questionId: "q1", optionIds: ["blue"] }] });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
  };
  /** What the server has for the outside chat beside the question itself and the notice there that it is settled, as for every card. */
  const sentOutside = async (f: Chat, id: string) => {
    // As the server's own worker publishes how the runs of a task went.
    await enqueueChatRunLifecycleMilestones(t.db(), { scope: { companyId: f.companyId, issueId: f.issueId } });
    const all = await t.db().select({ key: chatPublications.idempotencyKey, payload: chatPublications.payload }).from(chatPublications).where(eq(chatPublications.issueId, f.issueId));
    return all.filter(one => !one.key.startsWith(`interaction:${id}:`) && !one.key.startsWith(`interaction-resolution:${id}:`));
  };

  it.each([["on a task that an outside chat is connected with", false, "session"], ["in a chat that a voice call is connected with", true, "session"], ["who came through the cloud's sign-in, on a task that an outside chat is connected with", false, "cloud_tenant"]] as const)(
    "started here and answered on the page by a signed-in person, %s: the answer is heard once, and nothing that its turn says goes to the outside chat", async (_where, conversation, as) => {
    const { f, id } = await askedInBoth(conversation);
    await answerAs(f, id, as);
    await heardOnce(f);
    expect(await sentOutside(f, id), await f.dump()).toEqual([]);
  }, 180_000);

  it.each([
    ["started here, but answered in the outside chat, on a task", false, "issue.comment", null],
    ["started here, but answered in the voice call, in a chat", true, "issue.comment", null],
    ["started here, but answered with a key of the person's", false, "issue.comment", "board_key"],
    ["started by the outside chat, and answered on the page by a signed-in person", false, "chat:slack", "session"],
  ] as const)("%s: without the proof of a message there, the answer's turn is refused, as before", async (_how, conversation, startedBy, as) => {
    const { f, id } = await askedInBoth(conversation, startedBy);
    if (as) await answerAs(f, id, as); else await f.answer(id);
    await until("the answer's turn to be refused", async () => (await bad(f)).length > 0, f);
    await f.ended();
    const refused = await t.db().select({ status: heartbeatRuns.status, why: heartbeatRuns.error }).from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), sql`${heartbeatRuns.status} <> 'succeeded'`));
    expect({ given: (await given(f)).length, refused, out: (await sentOutside(f, id)).filter(one => one.key.startsWith("comment:")) }, await f.dump())
      .toEqual({ given: 0, refused: [{ status: "failed", why: "reviewed_chat_execution_binding_not_authorized" }], out: [] });
  }, 180_000);

  it("an answer that stays here waits behind a turn of the outside chat: Steer isn't offered and is refused, for that turn's reply goes there; it's heard in its own turn", async () => {
    const { f, id } = await askedInBoth(false), go = Promise.withResolvers<void>();
    let atWork = false;
    t.play(async turn => { if (turn.number !== 2) return later(turn, false); atWork = true; await go.promise; await turn.final("On it."); await turn.finish("On it."); });
    await t.db().update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    await f.send("From outside: how is it going?", null, "chat:slack");
    try {
      await until("the outside chat's turn to be at work", async () => atWork, f);
      await answerAs(f, id, "session");
      const queue = (await t.person("session").get(`/api/issues/${f.issueId}/queued-comments`)).body as { queueId: string; revision: string; steeringDisposition: string; entries: Array<{ comment: { id: string } }> };
      expect({ waits: queue.entries.map(entry => entry.comment.id), steer: queue.steeringDisposition }, await f.dump()).toEqual({ waits: [id], steer: "unsupported" });
      const steered = await t.person("session").post(`/api/issues/${f.issueId}/queued-comments/${id}/steer`).send({ queueId: queue.queueId, revision: queue.revision, targetRunId: t.turns()[1]!.runId });
      expect(steered.status, JSON.stringify(steered.body)).toBe(409);
    } finally { go.resolve(); }
    await heardOnce(f);
  }, 180_000);

  /** Somebody writes in the outside chat: the message with its receipt there, and its wake, as the server lets one in (chat-channels/inbound/wakeups.ts). */
  const writeOutside = async (f: Chat, at: { endpointId: string; conversationId: string }, userId = f.userId) => {
    const { companyId, issueId, agentId } = f, body = "From outside: how many beds are there?", { id: commentId } = (await t.db().insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body }).returning())[0]!;
    await t.db().insert(chatMessageLinks).values({ companyId, ...at, commentId, providerMessageId: `written-${commentId}`, direction: "inbound" });
    await queueIssueAssignmentWakeup({ heartbeat: t.heartbeat(), issue: { id: issueId, assigneeAgentId: agentId, status: "in_progress" }, reason: EXTERNAL_CHAT_MESSAGE_WAKE_REASON, mutation: EXTERNAL_CHAT_MESSAGE_WAKE_MUTATION,
      contextSource: "chat:slack", requestedByActorType: "user", requestedByActorId: userId, taskKey: issueId, wakeCommentId: commentId, chatConversationId: at.conversationId, rethrowOnError: true,
      durableChatRequest: createDurableChatWakeupRequest({ id: randomUUID(), companyId, agentId, issueId, commentId, requestedByActorType: "user", requestedByActorId: userId, requestedAt: new Date(), authorize: async () => {} }) });
  };

  /** The person's account in the outside chat is linked: what they write on the task's page is shown there too, and the reply to it goes there. */
  const linkPerson = async (f: Chat, at: { endpointId: string }) => {
    await instanceSettingsService(t.db()).updateExperimental({ enableChatConnectors: true });
    const account = { companyId: f.companyId, provider: "slack" as const, providerAccountId: `garden-${at.endpointId}` };
    await t.db().update(chatEndpoints).set({ providerAccountId: account.providerAccountId }).where(eq(chatEndpoints.id, at.endpointId));
    const [principal] = await t.db().insert(chatExternalPrincipals).values({ ...account, externalId: "robin" }).returning();
    await t.db().insert(chatIdentityLinks).values({ companyId: f.companyId, endpointId: at.endpointId, principalId: principal!.id, paperclipUserId: f.userId, status: "linked", confirmedAt: new Date() });
  };
  /** The person writes on the task's page: through the real route, which shows it in the outside chat as well and wakes the agent. */
  const writeHere = async (f: Chat, body: string) => {
    const response = await t.person("session").post(`/api/issues/${f.issueId}/comments`).send({ body });
    expect(response.status, JSON.stringify(response.body)).toBe(201);
    const [shown] = await t.db().select().from(chatPublications).where(and(eq(chatPublications.issueId, f.issueId), eq(chatPublications.commentId, response.body.id)));
    expect(shown?.idempotencyKey, "the comment is shown in the outside chat").toContain("board-comment:");
    return response.body.id as string;
  };
  /** The agent's words that go to the outside chat, and whatever else is saved for it there beside the person's own words. */
  const wordsOutside = async (f: Chat, id: string) => (await sentOutside(f, id)).filter(one => !one.key.startsWith("board-comment:")).map(one => (one.payload as { text: string }).text);

  /** The server's own worker takes up the answers whose delivery is still to be made. */
  const deliverSaved = () => questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).sweepPending();
  type Place = { endpointId: string; conversationId: string };
  /** Two ways in which a person's words start a turn whose reply goes to the outside chat. */
  const WRITERS = {
    "somebody writes in the outside chat": { words: "how many beds are there?", write: writeOutside },
    "the person writes on the page, which is shown there": { words: "How many beds are there?", write: async (f: Chat, _at: Place) => { await writeHere(f, "How many beds are there?"); } },
  } as const;
  type Writer = keyof typeof WRITERS;
  const writers = Object.keys(WRITERS) as Writer[];
  /** Turns whose words tell them apart: "Two beds." to the message, "Blue it is." when it's given the answer, whichever way that comes, and "Going on." otherwise. */
  const tellThemApart = (f: Chat, id: string, writer: Writer, options: { first?: (turn: Turn) => Promise<boolean>; look?: boolean } = {}) => {
    const seen: Array<{ message: boolean; answer: boolean; stays: unknown }> = [];
    t.play(async turn => {
      if (await options.first?.(turn)) return;
      const [run] = await t.db().select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, turn.runId)), context = run!.context!;
      const message = context.interactionId !== id && turn.opening.includes(WRITERS[writer].words) && !seen.some(one => one.message);
      const answer = brings(turn.opening, id) || ((context.firstTurnQueuedInput as { interactionIds?: string[] } | undefined)?.interactionIds?.includes(id) ?? false);
      seen.push({ message, answer, stays: context.answerStaysHere ?? null });
      if (message && options.look) await turn.look(); // It sees the answer there, and in the task's history.
      const words = [message ? "Two beds." : "", answer ? "Blue it is." : ""].filter(Boolean).join(" ") || "Going on.";
      await turn.final(words); await turn.finish(words);
    });
    return seen;
  };
  const open = async (f: Chat) => { await t.db().update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId)); };
  /** Each has had a turn of its own; the answer's words have stayed here, and the reply to the message has gone out. */
  const eachItsOwn = async (f: Chat, id: string, seen: ReturnType<typeof tellThemApart>) => {
    await until("both to be answered", async () => (await f.replies()).some(reply => reply.includes("Blue it is.")) && (await f.replies()).some(reply => reply.includes("Two beds.")), f);
    await f.ended();
    expect(seen.filter(one => one.message || one.answer).sort((a, b) => Number(a.answer) - Number(b.answer)), await f.dump()).toEqual([{ message: true, answer: false, stays: null }, { message: false, answer: true, stays: true }]);
    expect((await wordsOutside(f, id)).filter(words => /beds|Blue/.test(words)), await f.dump()).toEqual(["Two beds."]);
    expect({ waiting: await f.waiting(), left: await toBeDelivered(f) }, await f.dump()).toEqual({ waiting: 0, left: false });
  };

  it.each(["by a comment on the page, which is shown in the outside chat", "by a message there is no comment of"] as const)(
    "the turn that asked was started %s: the answer's turn and the one that goes on from it say nothing outside, and the reply to the comment itself goes out as before", async started => {
    const f = await t.chat(false), at = await connectOutsideChat(f);
    await linkPerson(f, at);
    t.play(async turn => {
      if (turn.opening.includes(ORDER) && !(await f.cards()).length) { await turn.card("questions", QUESTION); return; }
      const answered = (await f.cards()).some(one => one.status === "answered"), goesOn = answered && !(await f.replies()).includes("Blue it is.");
      const words = goesOn ? "Blue it is." : answered ? "The gardener paints." : "Fine.";
      await turn.final(words); if (goesOn) await turn.goOn(words); else await turn.finish(words);
    });
    await writeHere(f, "How are the beds?");
    await f.reply("Fine."); await f.ended();
    if (started.startsWith("by a comment")) await writeHere(f, ORDER); else { await open(f); await f.send(ORDER); }
    await until("the question to stand", async () => (await f.cards()).length === 1, f);
    await f.ended();
    const { id } = await card(f);
    await answerHere(f);
    await f.reply("Blue it is."); await f.ended();
    await t.heartbeat().dispatchPendingNativeStatusWakeups();
    await f.reply("The gardener paints."); await f.ended();
    expect({ given: (await given(f)).length, out: await wordsOutside(f, id), runs: await bad(f) }, await f.dump()).toEqual({ given: 1, out: ["Fine."], runs: [] });
  }, 180_000);

  // Without one: a comment on the page while a turn of the task works is put into that turn, as before.
  it.each(writers.flatMap(writer => (["the agent is busy with another task", "a turn of this task is at work"] as const).flatMap(busy => [[busy, "the answer waits first, then", writer], [busy, "the answer comes after", writer]] as const))
    .filter(([busy, order, writer]) => !(busy === "a turn of this task is at work" && order === "the answer comes after" && writer === "the person writes on the page, which is shown there")))(
    "%s, and %s %s: each has a turn of its own; the answer's words stay here, and the reply to the message goes there", async (busy, order, writer) => {
    const { f, id, ...at } = await askedInBoth(false), go = Promise.withResolvers<void>();
    await linkPerson(f, at);
    await t.db().update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, f.agentId));
    await open(f);
    let atWork = false;
    const seen = tellThemApart(f, id, writer, { look: true, first: async turn => { if (turn.number !== 2) return false; atWork = true; await go.promise; await turn.final("Watered."); await turn.finish("Watered."); return true; } });
    if (busy === "a turn of this task is at work") await f.send("Please water the beds.");
    else {
      const [other] = await t.db().insert(issues).values({ companyId: f.companyId, title: "Water the beds", status: "in_progress", assigneeAgentId: f.agentId, responsibleUserId: f.userId }).returning();
      await t.heartbeat().wakeup(f.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: f.userId, payload: { issueId: other!.id }, contextSnapshot: { issueId: other!.id, taskId: other!.id, taskKey: other!.id, source: "issue.comment" } });
    }
    try {
      await until("the agent to be at work", async () => atWork, f);
      if (order.startsWith("the answer waits")) { await answerAs(f, id, "session"); await WRITERS[writer].write(f, at); }
      else { await WRITERS[writer].write(f, at); await answerAs(f, id, "session"); }
    } finally { go.resolve(); }
    await eachItsOwn(f, id, seen);
    expect(await bad(f)).toEqual([]);
  }, 180_000);

  it.each(writers)("%s, that turn goes on in another one, and there the agent looks at its card just after the answer has come: what it says goes there, and the answer has a turn of its own, here", async writer => {
    const { f, id, ...at } = await askedInBoth(false), go = Promise.withResolvers<void>();
    await linkPerson(f, at);
    await open(f);
    let goesOn = "";
    const seen = tellThemApart(f, id, writer, { first: async turn => {
      if (turn.opening.includes(WRITERS[writer].words) && !goesOn) { goesOn = "queued"; await turn.final("Let me count."); await turn.goOn("Let me count."); return true; }
      if (goesOn !== "queued") return false;
      goesOn = "at work"; await go.promise; await turn.look();
      await turn.final("Three beds."); await turn.finish("Three beds."); return true;
    } });
    await WRITERS[writer].write(f, at);
    await f.reply("Let me count.");
    await until("the turn that goes on to be at work", async () => { await t.heartbeat().dispatchPendingNativeStatusWakeups(); return goesOn === "at work"; }, f);
    try { await answerAs(f, id, "session"); } finally { go.resolve(); }
    await f.reply("Three beds."); await f.ended();
    await deliverSaved();
    await until("the answer to be brought", async () => (await f.replies()).includes("Blue it is."), f);
    await f.ended();
    expect({ answered: seen.filter(one => one.answer), out: await wordsOutside(f, id), waiting: await f.waiting(), runs: await bad(f) }, await f.dump())
      .toEqual({ answered: [{ message: false, answer: true, stays: true }], out: ["Let me count.", "Three beds."], waiting: 0, runs: [] });
  }, 180_000);

  it("a yes to a permission card that is shown in the outside chat starts a turn, and there the agent looks at its question just after the answer has come: the answer has a turn of its own, here", async () => {
    const { f, id, ...at } = await askedInBoth(false), go = Promise.withResolvers<void>();
    await linkPerson(f, at);
    await open(f);
    let permission = "", atWork = false;
    const seen: boolean[] = [];
    t.play(async turn => {
      if (!permission) { await turn.card("confirmation", "Dig the north bed?", {}, made => { permission = made.id; }); return; }
      if (!atWork) { atWork = true; await go.promise; await turn.look(); await turn.final("I have dug."); await turn.finish("I have dug."); return; }
      const answer = brings(turn.opening, id); seen.push(answer);
      const words = answer ? "Blue it is." : "Going on.";
      await turn.final(words); await turn.finish(words);
    });
    await writeHere(f, "Dig the north bed once I say yes.");
    await until("the permission card", async () => Boolean(permission), f);
    await f.ended();
    const yes = await t.person("session").post(`/api/issues/${f.issueId}/interactions/${permission}/accept`).send({});
    expect(yes.status, JSON.stringify(yes.body)).toBe(200);
    await until("the turn of the yes to be at work", async () => atWork, f);
    try { await answerAs(f, id, "session"); } finally { go.resolve(); }
    await f.reply("I have dug."); await f.ended();
    await deliverSaved();
    await until("the answer to be brought", async () => (await f.replies()).includes("Blue it is."), f);
    await f.ended();
    // The permission card itself is shown there, as before.
    expect({ answered: seen.filter(Boolean).length, out: (await wordsOutside(f, id)).filter(words => !words.startsWith("Dig the north bed?")), waiting: await f.waiting(), runs: await bad(f) }, await f.dump()).toEqual({ answered: 1, out: ["I have dug."], waiting: 0, runs: [] });
  }, 180_000);

  it.each(writers)("a Stop holds an answer that stays here, and then %s: the reply to that goes there, and the answer has a turn of its own, here", async writer => {
    const { f, id, ...at } = await askedInBoth(false), go = Promise.withResolvers<void>();
    await linkPerson(f, at);
    await open(f);
    let atWork = false;
    const seen = tellThemApart(f, id, writer, { first: async turn => { if (turn.number !== 2) return false; atWork = true; await go.promise; await turn.final("Watered."); await turn.finish("Watered."); return true; } });
    const held = async () => (await t.db().select({ status: issueQuestionResponseDeliveries.status }).from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, id)))[0]!;
    await f.send("Please water the beds.");
    try {
      await until("the agent to be at work", async () => atWork, f);
      await answerAs(f, id, "session");
      const stopped = await t.person().post(`/api/heartbeat-runs/${t.turns()[1]!.runId}/cancel`).send({});
      expect(stopped.status, JSON.stringify(stopped.body)).toBeLessThan(300);
      // As the route goes on for a turn that the real Runner works on.
      await t.db().transaction(tx => returnQueuedStopInput(tx, { id: t.turns()[1]!.runId, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId }, { userId: f.userId, pressedAt: new Date().toISOString() }));
    } finally { go.resolve(); }
    await until("the Stop to hold the answer", async () => (await held()).status === "held", f);
    await t.db().update(issueQuestionResponseDeliveries).set({ errorCount: 4 }).where(eq(issueQuestionResponseDeliveries.interactionId, id));
    await f.ended();
    await open(f);
    await WRITERS[writer].write(f, at);
    await until("the reply to the message", async () => (await f.replies()).some(reply => reply.startsWith("Two beds.")), f);
    const [renewed] = await t.db().select().from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, id));
    expect(renewed?.errorCount).toBe(0);
    await deliverSaved();
    await eachItsOwn(f, id, seen);
  }, 180_000);

  /** The real Runner's host records that nothing of a start that fell is left; without it nothing later starts on the task. */
  const stoppedForGood = async (f: Chat) => {
    const [fell] = await t.db().select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "failed")));
    await appendHeartbeatRunEvent(t.db(), { companyId: f.companyId, agentId: f.agentId, runId: fell!.id, eventType: "native.local_process_stopped", stream: "system", level: "info", message: "Stopped.", payload: {} });
  };

  it.each(writers)("the answer's own start fails, and then %s: the reply to that goes there, and the answer has a turn of its own, here", async writer => {
    const { f, id, ...at } = await askedInBoth(false);
    await linkPerson(f, at);
    const seen = tellThemApart(f, id, writer);
    t.refuseStarts(1);
    await answerAs(f, id, "session");
    await until("the answer's start to be refused", async () => (await bad(f)).length === 1, f);
    await f.ended();
    await stoppedForGood(f);
    expect((await given(f)).length, await f.dump()).toBe(0);
    await open(f);
    await WRITERS[writer].write(f, at);
    await until("the reply to the message", async () => (await f.replies()).some(reply => reply.startsWith("Two beds.")), f);
    await deliverSaved();
    await eachItsOwn(f, id, seen);
  }, 180_000);

  /** The answer's own start has failed, and the task is open. */
  const startFell = async (seen: (f: Chat, id: string) => unknown) => {
    const { f, id, ...at } = await askedInBoth(false);
    await linkPerson(f, at);
    seen(f, id);
    t.refuseStarts(1);
    await answerAs(f, id, "session");
    await until("the answer's start to be refused", async () => (await bad(f)).length === 1, f);
    await f.ended();
    await stoppedForGood(f);
    await open(f);
    const delivery = async () => (await t.db().select({ status: issueQuestionResponseDeliveries.status, held: isNotNull(issueQuestionResponseDeliveries.heldAt), errors: issueQuestionResponseDeliveries.errorCount })
      .from(issueQuestionResponseDeliveries).where(eq(issueQuestionResponseDeliveries.interactionId, id)))[0]!;
    return { f, id, at, delivery };
  };
  const OUTSIDE = "somebody writes in the outside chat";

  it("the answer's own start fails, its person presses Stop, and then somebody else writes in the outside chat: the Stop still holds the answer, and its person's next message brings it", async () => {
    const { f, id, at, delivery } = await startFell((f, id) => tellThemApart(f, id, OUTSIDE));
    const [fell] = await t.db().select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, f.agentId), eq(heartbeatRuns.status, "failed")));
    // As the route goes on when the press comes just as the start falls.
    await t.db().transaction(tx => returnQueuedStopInput(tx, { id: fell!.id, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId }, { userId: f.userId, pressedAt: new Date().toISOString() }));
    expect(await delivery(), await f.dump()).toEqual({ status: "held", held: true, errors: 0 });
    await t.db().insert(authUsers).values({ id: "colleague", name: "Sam Example", email: "sam@example.test", createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await t.db().insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: "colleague", membershipRole: "owner", status: "active" });
    await writeOutside(f, at, "colleague");
    await until("the reply to the message", async () => (await f.replies()).some(reply => reply.startsWith("Two beds.")), f);
    await f.ended();
    await deliverSaved();
    await f.ended();
    expect({ delivery: await delivery(), given: (await given(f)).length }, await f.dump()).toEqual({ delivery: { status: "held", held: true, errors: 0 }, given: 0 });
    await open(f);
    await f.send("Please go on.");
    await until("the answer to be brought", async () => (await f.replies()).some(reply => reply.includes("Blue it is.")), f);
    await f.ended();
    expect((await wordsOutside(f, id)).filter(words => /beds|Blue/.test(words)), await f.dump()).toEqual(["Two beds."]);
  }, 180_000);

  it.each(["out of attempts", "more than a day old"])("the failed delivery is %s: the answer is saved until its person's next message", async reason => {
    const { f, id, at, delivery } = await startFell((f, id) => tellThemApart(f, id, OUTSIDE));
    const errors = reason === "out of attempts" ? 4 : 0;
    if (errors) await t.db().update(issueQuestionResponseDeliveries).set({ errorCount: errors }).where(eq(issueQuestionResponseDeliveries.interactionId, id));
    else await t.db().update(issueThreadInteractions).set({ resolvedAt: sql`now() - interval '25 hours'` }).where(eq(issueThreadInteractions.id, id));
    await writeOutside(f, at);
    await until("the reply to the message", async () => (await f.replies()).some(reply => reply.startsWith("Two beds.")), f);
    await f.ended();
    await deliverSaved();
    await f.ended();
    expect({ delivery: await delivery(), given: (await given(f)).length }, await f.dump()).toEqual({ delivery: { status: "held", held: true, errors }, given: 0 });
    expect(await f.waiting()).toBe(1);
    await open(f);
    await f.send("Please go on.");
    await until("the answer to be brought", async () => (await f.replies()).some(reply => reply.includes("Blue it is.")), f);
    await f.ended();
    expect((await wordsOutside(f, id)).filter(words => /beds|Blue/.test(words)), await f.dump()).toEqual(["Two beds."]);
  }, 180_000);

  /** Presses "answer now" on the message that waits behind the turn at work, over the route of the page. */
  const answerNow = async (f: Chat, runId: string) => {
    const queue = (await t.person("session").get(`/api/issues/${f.issueId}/queued-comments`)).body as { queueId: string; revision: string; entries: Array<{ comment: { id: string; chatDeliveryIntent?: { revision: string } | null } }> };
    const [waits] = queue.entries, revision = waits?.comment.chatDeliveryIntent?.revision;
    return t.person("session").post(`/api/issues/${f.issueId}/queued-comments/interrupt`).send({ queueId: queue.queueId, revision: queue.revision, targetRunId: runId, ...(revision ? { target: { commentId: waits!.comment.id, revision, targetRunId: runId } } : {}) });
  };
  /** The run's own words for how it began, as the server saves them: this one says no source. */
  const withoutSource = async (runId: string) => {
    const [run] = await t.db().select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(run!.context!.source ?? null, JSON.stringify(run!.context)).toBeNull();
  };
  /** A start as the server's own services make it. */
  const serverStarts = (reason: string, more: Record<string, unknown> = {}, by: "system" | "user" = "system") => async (f: Chat) => { await t.heartbeat().wakeup(f.agentId, { source: "automation", triggerDetail: "system", reason,
    requestedByActorType: by, requestedByActorId: by === "user" ? f.userId : "server", payload: { issueId: f.issueId }, contextSnapshot: { issueId: f.issueId, taskId: f.issueId, wakeReason: reason, ...more } }); };

  it.each([
    ["\"answer now\" on a message that waits, in a chat that a voice call is connected with", true, async (f: Chat) => {
      await f.send("Water the beds.");
      await until("the turn to work", async () => t.turns().length === 1, f);
      await f.send(ORDER, { mode: "queue", runId: t.turns()[0]!.runId, revision: randomUUID(), state: "pending" });
      const pressed = await answerNow(f, t.turns()[0]!.runId);
      expect(pressed.status, JSON.stringify(pressed.body)).toBe(200);
    }],
    ["\"run now\" on the agent", false, async (f: Chat) => {
      const pressed = await t.person("session").post(`/api/agents/${f.agentId}/wakeup`).send({ source: "on_demand", triggerDetail: "manual", payload: { issueId: f.issueId } });
      expect(pressed.status, JSON.stringify(pressed.body)).toBe(202);
    }],
    ["a Retry of a turn that was started here", false, async (f: Chat) => {
      t.refuseStarts(1);
      await f.send(ORDER);
      await until("the first start to be refused", async () => (await bad(f)).length === 1, f);
      await f.ended();
      await stoppedForGood(f);
      const pressed = await t.person("session").post(`/api/issues/${f.issueId}/retry`).send({ idempotencyKey: randomUUID(), observedRunId: (await t.db().select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agentId)))[0]!.id });
      expect(pressed.status, JSON.stringify(pressed.body)).toBeLessThan(300);
      await t.heartbeat().resumeDeferredExecutionReceipts({ companyId: f.companyId });
    }],
    ["their own answer by the one-line route", false, async (f: Chat) => {
      const [earlier] = await t.db().insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId, kind: "ask_user_questions", continuationPolicy: "wake_assignee", createdByUserId: f.userId, addresseeUserId: f.userId,
        payload: { version: 1, questions: [{ id: "q1", prompt: "Shall we begin?", selectionMode: "single", options: [{ id: "yes", label: "Yes" }] }] } as never }).returning();
      const response = await t.person("session").post(`/api/issues/${f.issueId}/approve`).send({ interactionId: earlier!.id, answer: "Yes" });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
    }],
    ["a post that a person had scheduled", false, serverStarts("scheduled_monitor", { scheduleId: randomUUID() }, "user")],
    ["another agent's request to unblock the task", false, serverStarts("issue_unblock_requested")],
  ] as const)("the turn that asked was started here by %s, and says no source: the answer from the page is heard once, and nothing that its turn says goes outside", async (_how, conversation, start) => {
    const f = await t.chat(conversation), at = await connectOutsideChat(f, conversation ? "speko" : "slack");
    t.play(async turn => {
      if (conversation && turn.number === 1) { await turn.read(); return; }
      if (!(await asks(f)).length) { await turn.card("questions", QUESTION); return; }
      await later(turn, conversation);
    });
    await start(f);
    await until("the question to stand", async () => (await asks(f)).length === 1, f);
    await until("the turn that asked to end", async () => (await t.db().select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, t.turns().at(-1)!.runId)))[0]!.status === "succeeded", f);
    await withoutSource(t.turns().at(-1)!.runId);
    const { id } = await card(f);
    expect((await t.db().select().from(chatPublications).where(eq(chatPublications.idempotencyKey, `interaction:${id}:${at.endpointId}`))).length, "the question is published there").toBe(1);
    await answerHere(f);
    await until("the answer to be brought", async () => (await given(f)).length > 0, f);
    await until("its turn to end", async () => (await f.waiting()) === 0 && t.heartbeat().getTaskDrainStatus().quiescent, f);
    // Its own start isn't refused. Without that, another turn that is still owed here can bring it, and hide the fault.
    const refused = (await bad(f)).filter(run => run.code === "setup_failed").length;
    expect({ given: (await given(f)).length, refused, out: (await sentOutside(f, id)).filter(one => one.key.startsWith("comment:")) }, await f.dump()).toEqual({ given: 1, refused: 0, out: [] });
  }, 180_000);

  it.each(["by an email", "by \"answer now\" on an email that waits"] as const)("the turn that asked was started %s, and says no source either: it isn't taken for one that was started here, so the answer's turn is refused, as before", async how => {
    const f = await t.chat(false), at = await connectOutsideChat(f), now = how !== "by an email";
    t.play(async turn => {
      if (now && turn.number === 1) { await turn.read(); return; }
      if (!(await f.cards()).length) { await turn.card("questions", QUESTION); return; }
      await later(turn, false);
    });
    if (now) { await f.send("Water the beds."); await until("the turn to work", async () => t.turns().length === 1, f); }
    // As the server lets an email in (email-channels.ts).
    const mail = await issueService(t.db()).addComment(f.issueId, "Which colour would you like?", {}, { authorType: "system" });
    await t.db().insert(chatMessageLinks).values({ companyId: f.companyId, ...at, commentId: mail.id, providerMessageId: `mail-${mail.id}`, direction: "inbound" });
    await t.heartbeat().wakeup(f.agentId, { source: "automation", triggerDetail: "callback", reason: "email_received", requestedByActorType: "system", requestedByActorId: "agentmail", payload: { issueId: f.issueId, commentId: mail.id },
      contextSnapshot: { issueId: f.issueId, wakeCommentId: mail.id, emailEndpointId: at.endpointId }, allowRunCoalescing: false });
    if (now) { const pressed = await answerNow(f, t.turns()[0]!.runId); expect(pressed.status, JSON.stringify(pressed.body)).toBe(200); }
    await until("the question to stand", async () => (await f.cards()).length === 1, f);
    await f.ended();
    await withoutSource(t.turns().at(-1)!.runId);
    await answerHere(f);
    await until("the answer's turn to be refused", async () => (await bad(f)).some(run => run.code === "setup_failed"), f);
    expect((await given(f)).length, await f.dump()).toBe(0);
  }, 180_000);

  it("another run comes up on the task from an outside chat only after the question: the turn has been told that it goes on and isn't ended at a later step; the answer cuts it off, as known, and the next turn hears it once and is told that steps may be missing", async () => {
    const f = await t.chat(false), cut = Promise.withResolvers<void>();
    let wentOn = false;
    let watered = false;
    const outside = { id: "" };
    t.play(async turn => {
      if (turn.number > 1) return later(turn, false);
      await turn.card("questions", QUESTION);
      outside.id = await outsideRun(f, "from an outside chat");
      await turn.tool("tell-the-gardener"); // It isn't ended at this step: it has been told that it goes on.
      wentOn = true; await cut.promise;
      await turn.tool("water-the-beds"); watered = true;
    });
    await f.send(ORDER);
    try {
      await asked(f, () => wentOn);
      await answerHere(f);
      await until("the turn to be cut off", async () => (await t.db().select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, t.turns()[0]!.runId)))[0]!.status === "cancelled", f);
    } finally { cut.resolve(); }
    await t.heartbeat().cancelRun(outside.id);
    await until("the answer to be brought", async () => (await given(f)).length > 0, f);
    await f.ended();
    expect({ given: (await given(f)).length, watered, waiting: await f.waiting() }, await f.dump()).toEqual({ given: 1, watered: false, waiting: 0 });
    expect((await given(f))[0]!.opening).toContain("Steps after the question may be missing");
  }, 180_000);

  it.each(PLACES)("in %s, a question of the model's own program that the server took over ends the turn, as before, and the answer starts one turn", async (_where, conversation) => {
    const f = await t.chat(conversation);
    let after = false;
    t.play(async turn => { if (turn.number > 1) return later(turn, conversation); await turn.liveQuestionTakenOver(QUESTION); after = true; await turn.final("I chose red."); });
    await f.send(ORDER);
    await f.ended();
    expect({ after, cancelled: t.turns().map(turn => turn.cancelled), cards: await f.cards() }, await f.dump()).toEqual({ after: false, cancelled: [true], cards: [{ kind: "ask_user_questions", status: "pending" }] });
    await f.answer((await card(f)).id);
    await heardOnce(f);
  }, 180_000);

  it.each([["in a chat, a question that ran out of its live time", true, false], ["on a task, a question that ran out of its live time", false, false], ["on a task, a live question", false, true]] as const)(
    "the server repeats %s of the model's own program, and the person has answered it meanwhile: it gets the answered card, and the answer is brought once", async (_which, conversation, live) => {
    const f = await t.chat(conversation), title = "Which bed?", requestId = "live-repeated", turnId = randomUUID(), itemId = `${turnId}:${requestId}`;
    const request = { schema: "paperclip.runtime_request.v2", requestKind: "runtime", requestId, type: "input", status: "pending", turnId, itemId,
      input: { schema: "paperclip.question_set.v1", title, questions: [{ id: "q1", prompt: title, required: true, answerMode: "single_select", options: [{ id: "red", label: "Red" }, { id: "blue", label: "Blue" }] }] } };
    t.play(turn => later(turn, conversation));
    await f.send(ORDER);
    await f.ended();
    // As the executor saves such a question, and saves it again when the same event comes once more after a server's start.
    const { runId } = t.turns()[0]!, ids = { companyId: f.companyId, issueId: f.issueId, runId, agentId: f.agentId }, sender = { normalizedSessionId: "session", sourceInstanceId: "runner" };
    const save = async () => live
      ? projectNativeRuntimeRequest({ db: t.db(), binding: { ...ids, normalizedSessionId: sender.normalizedSessionId, runnerSourceInstanceId: sender.sourceInstanceId }, event: { eventType: "runtime_request.created", runId, turnId, itemId, ...sender, payload: { request } } as never })
      : (await materializeRuntimeQuestionFallback({ db: t.db(), binding: ids, event: { eventType: "runtime_request.expired", runId, payload: { reason: "durable_handoff", replayAllowed: false, requestKind: "runtime", requestType: "input", requestId, adapter: "stand-in", request } } as never }))!.interaction;
    if (!conversation) await t.db().update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    const { id } = (await save())!;
    await answerAs(f, id, "session");
    await until("the answer to be brought", async () => (await given(f)).length > 0, f);
    await f.ended();
    expect(await save(), await f.dump()).toMatchObject({ id, status: "answered" });
    await questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).sweepPending();
    await f.ended();
    expect({ given: (await given(f)).length, cards: (await f.cards()).length }, await f.dump()).toEqual({ given: 1, cards: 1 });
  }, 180_000);

  it.each(PLACES)("in %s, the agent hands in its report as done while its question is open: no notice is saved that would wake nobody and stay in the queue", async (_where, conversation) => {
    const f = await t.chat(conversation);
    t.play(async turn => { if (turn.number > 1) return later(turn, conversation); await turn.card("questions", QUESTION); await turn.final(DONE); await turn.finish(DONE); });
    await f.send(ORDER);
    await f.ended();
    // As the server looks through what its status decisions have saved.
    await t.heartbeat().dispatchPendingNativeStatusWakeups();
    const saved = await t.db().select({ status: agentWakeupRequests.status, key: agentWakeupRequests.idempotencyKey }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, f.agentId), like(agentWakeupRequests.idempotencyKey, "native-status:%")));
    const decided = await t.db().select({ why: statusDecisions.reasonCode }).from(statusDecisions).where(eq(statusDecisions.runId, t.turns()[0]!.runId)).orderBy(statusDecisions.createdAt).limit(1);
    expect({ decided, saved, turns: t.turns().length, cards: await f.cards() }, await f.dump()).toEqual({ decided: [{ why: "governed_gate_pending" }], saved: [], turns: 1, cards: [{ kind: "ask_user_questions", status: "pending" }] });
    await f.answer((await card(f)).id);
    await heardOnce(f);
  }, 180_000);

  it.each(PLACES.flatMap(([where, conversation]) => [[where, "a second question", conversation], [where, "an approval", conversation]] as const))("in %s, %s is open beside the question, and the question is answered first: the other one stays open, and its answer starts a turn of its own", async (_where, other, conversation) => {
    const f = await t.chat(conversation);
    t.play(async turn => {
      if (turn.number > 1) return later(turn, conversation);
      await turn.card("questions", QUESTION);
      if (other === "an approval") await turn.approval("Buy the paint"); else await turn.card("questions", "Which bed?");
      await turn.final(DONE); await turn.finish(DONE);
    });
    const open = async () => ({ cards: (await f.cards()).filter(one => one.status === "pending").length,
      approvals: ((await t.person().get(`/api/issues/${f.issueId}/approvals`)).body as Array<{ id: string; status: string }>).filter(one => one.status === "pending").map(one => one.id) });
    await f.send(ORDER);
    await f.ended();
    const cards = await t.db().select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId)), colour = cards.find(one => JSON.stringify(one.payload).includes(QUESTION))!, bed = cards.find(one => one !== colour);
    await f.answer(colour.id);
    await until("the question's answer to be brought", async () => t.turns().length > 1, f);
    await f.ended();
    const left = await open();
    expect({ cards: left.cards, approvals: left.approvals.length, turns: t.turns().length, runs: await bad(f) }, await f.dump()).toEqual({ cards: bed ? 1 : 0, approvals: other === "an approval" ? 1 : 0, turns: 2, runs: [] });
    expect(left.cards + left.approvals.length).toBe(1);
    if (bed) await f.answer(bed.id); else expect((await t.person().post(`/api/approvals/${left.approvals[0]}/approve`).send({})).status).toBe(200);
    await until("the other one's turn", async () => t.turns().length > 2, f);
    await f.ended();
    expect({ open: await open(), turns: t.turns().length, runs: await bad(f) }, await f.dump()).toEqual({ open: { cards: 0, approvals: [] }, turns: 3, runs: [] });
  }, 180_000);

  it.each(PLACES)("in %s, a card that asks for permission still ends the turn at once", async (_where, conversation) => {
    const f = await t.chat(conversation);
    let after = false;
    t.play(async turn => { await turn.card("confirmation", "Dig the north bed?"); after = true; await turn.final("I have dug."); });
    await f.send("Dig the north bed once I say yes.");
    await f.ended();
    expect({ after, cancelled: t.turns().map(turn => turn.cancelled), cards: await f.cards() }, await f.dump())
      .toEqual({ after: false, cancelled: [true], cards: [{ kind: "request_confirmation", status: "pending" }] });
  }, 120_000);
});

// A person's answer can be put into a running turn on a task, as their messages are, but not into the turn that asked.
for (const [server, alone] of [["works alone", true], ["shares its work with others", false]] as const) describeEmbeddedPostgres(`an agent's question on a server that ${server}`, () => {
  const t = chatCardTurns({ alone });

  it.each([["a chat", true], ["a task", false]] as const)("in %s, the person answers while the turn works: the answer isn't put into that turn, and it's brought in one of its own", async (_where, conversation) => {
    const f = await t.chat(conversation), answered = Promise.withResolvers<void>();
    let wentOn = false;
    t.play(async turn => {
      if (turn.number > 1) { await turn.final(`Answer ${turn.number}.`); if (!conversation) await turn.finish(`Answer ${turn.number}.`); return; }
      await turn.card("questions", QUESTION);
      wentOn = true; await answered.promise;
      await turn.final("The gardener knows.");
    });
    await f.send(ORDER);
    const card = async () => (await t.db().select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId)))[0]!;
    const fail = async (error: unknown) => { throw new Error(`${(error as Error).message}: ${await f.dump()}`); };
    try {
      await waitForCondition("the question to stand, and the turn to go on or to have ended", async () => (await f.cards()).length === 1 && (wentOn || t.turns()[0]?.cancelled === true), 40_000).catch(fail);
      expect({ wentOn }, await f.dump()).toEqual({ wentOn: true });
      await f.answer((await card()).id);
      // The page doesn't offer to put it into the turn either.
      const queue = (await t.person().get(`/api/issues/${f.issueId}/queued-comments`)).body as { steeringDisposition: string; entries: Array<{ comment: { id: string } }> };
      expect({ waits: queue.entries.map(entry => entry.comment.id), steer: queue.steeringDisposition }, await f.dump()).toEqual({ waits: [(await card()).id], steer: "unsupported" });
      await f.putIn();
    } finally { answered.resolve(); }
    const { id } = await card(), opened = () => t.turns().filter(turn => brings(turn.opening, id)).length;
    await waitForCondition("the answer to be brought", async () => opened() > 0, 40_000).catch(fail);
    await f.ended();
    const [asking] = await t.db().select({ given: sql`${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements'->(${id}::text)` }).from(heartbeatRuns).where(eq(heartbeatRuns.id, t.turns()[0]!.runId));
    expect({ putIntoTheTurn: asking!.given !== null, opened: opened(), waiting: await f.waiting() }, await f.dump()).toEqual({ putIntoTheTurn: false, opened: 1, waiting: 0 });
  }, 180_000);
});
