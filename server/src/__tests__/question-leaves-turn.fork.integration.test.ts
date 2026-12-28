// Fork: an agent that puts up a question goes on with its turn, in a chat and on a task. The card stays until the person answers, and their answer is
// brought to the agent once, in a turn of its own: also when the agent has handed its task in while the question was open.
// Real PostgreSQL, heartbeat service, executor, card and answer routes and run end; only the provider session is a stand-in (see the helper).
import { randomUUID } from "node:crypto";
import { and, eq, like, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, chatConversations, chatEndpoints, chatPublications, heartbeatRuns, issueComments, issues, issueThreadInteractions, statusDecisions, toolApplications, toolConnections } from "@paperclipai/db";
import { expirePendingInteractionsOnClosedIssues } from "../services/closed-issue-interaction-sweep.js";
import { issueThreadInteractionService } from "../services/issue-thread-interactions.js";
import { issueService } from "../services/issues.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { chatCardTurns, type Turn } from "./helpers/chat-card-turns.fork.js";
import { describeEmbeddedPostgres, waitForCondition } from "./helpers/native-restart.js";

const QUESTION = "Which colour?", ORDER = "Ask me for the colour, then tell the gardener.", LATER = "Is there anything else?", DONE = "The gardener knows.";
const PLACES = [["a chat", true], ["a task", false]] as const;

describeEmbeddedPostgres("an agent's question leaves its turn alone", () => {
  const t = chatCardTurns();
  type Chat = Awaited<ReturnType<typeof t.chat>>;
  const card = async (f: Chat) => (await t.db().select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId)))[0]!;
  /** A later turn: it answers, and on a task it hands in its report. */
  const later = async (turn: Turn, conversation: boolean) => { await turn.final(`Answer ${turn.number}.`); if (!conversation) await turn.finish(`Answer ${turn.number}.`); };
  /** The turns that were given the answer as an answer. */
  const given = async (f: Chat) => { const id = (await card(f)).id; return t.turns().filter(turn => turn.opening.includes(`"interactionResponses":[{"interactionId":"${id}"`)); };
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
    let wentOn = false;
    t.play(async turn => {
      if (turn.number > 1) return later(turn, false);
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

  it("the task is finished in the moment between the person's answer and its wake: the answer starts one turn all the same", async () => {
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
      await issueThreadInteractionService(t.db()).answerQuestions(task!, id, { answers: [{ questionId: "q1", optionIds: ["blue"] }] }, { userId: f.userId });
      // The delivery has read the task as open; its wake comes only once the turn has ended and the task is done.
      const wakeup: ReturnType<typeof t.heartbeat>["wakeup"] = async (...args) => { closing.resolve(); await f.ended(); expect(await f.status(), await f.dump()).toBe("done"); return t.heartbeat().wakeup(...args); };
      await questionResponseDeliveryService(t.db(), { heartbeat: { ...t.heartbeat(), wakeup } }).deliver(id);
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
    const brought = () => ids.map(id => t.turns().filter(turn => turn.opening.includes(`{"interactionId":"${id}","kind"`)).length);
    await until("both answers to be brought", async () => brought().every(times => times > 0), f);
    await f.ended();
    expect({ brought: brought(), waiting: await f.waiting(), runs: await bad(f) }, await f.dump()).toEqual({ brought: [1, 1], waiting: 0, runs: [] });
  }, 180_000);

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
  ] as const)("a turn that was started here asks %s: the turn ends at its question, for the answer would cut it off", async (_why, conversation, outside) => {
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
    if (!other) return; // The answer to a question that was published outside is refused at its start, as before this change.
    await f.answer((await card(f)).id);
    await heardOnce(f);
  }, 180_000);

  it("another run comes up on the task from an outside chat only after the question: the turn has been told that it goes on and isn't ended at a later step; the answer cuts it off, as known", async () => {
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
      const response = await t.person().post(`/api/issues/${f.issueId}/interactions/${(await card(f)).id}/respond`).send({ answers: [{ questionId: "q1", optionIds: ["blue"] }] });
      expect(response.status, JSON.stringify(response.body)).toBe(200);
      await until("the turn to be cut off", async () => (await t.db().select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, t.turns()[0]!.runId)))[0]!.status === "cancelled", f);
    } finally { cut.resolve(); }
    await t.heartbeat().cancelRun(outside.id);
    await f.ended();
    expect({ watered }, await f.dump()).toEqual({ watered: false });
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
    const { id } = await card(), opened = () => t.turns().filter(turn => turn.opening.includes(`"interactionResponses":[{"interactionId":"${id}"`)).length;
    await waitForCondition("the answer to be brought", async () => opened() > 0, 40_000).catch(fail);
    await f.ended();
    const [asking] = await t.db().select({ given: sql`${heartbeatRuns.resultJson}->'queuedSteeringAcknowledgements'->(${id}::text)` }).from(heartbeatRuns).where(eq(heartbeatRuns.id, t.turns()[0]!.runId));
    expect({ putIntoTheTurn: asking!.given !== null, opened: opened(), waiting: await f.waiting() }, await f.dump()).toEqual({ putIntoTheTurn: false, opened: 1, waiting: 0 });
  }, 180_000);
});
