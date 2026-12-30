// Fork: an agent finishes its task while its own question is open. The answer would open the task again, so the question stays in the person's Inbox as a
// current card, for as long as that is so. Real PostgreSQL, heartbeat service, card, task, answer and Inbox routes; only the provider session is a stand-in.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import express from "express";
import { tmpdir } from "node:os";
import request from "supertest";
import { expect, it, vi } from "vitest";
import { agents, issues, issueThreadInteractions } from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRoutes } from "../routes/issues.js";
import { questionResponseDeliveryService } from "../services/question-response-delivery.js";
import { promoteDeferredWorkIntents } from "../services/work-intent-outbox.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { chatCardTurns } from "./helpers/chat-card-turns.fork.js";
import { describeEmbeddedPostgres, waitForCondition } from "./helpers/native-restart.js";

vi.mock("../services/heartbeat.js", async load => (await import("./helpers/chat-stand-in.fork.js")).withStandIn(await load<typeof import("../services/heartbeat.js")>()));

const QUESTION = "Which colour?", ORDER = "Ask me for the colour, then tell the gardener.", REMARK = "Please shut the gate as well.", DONE = "The gardener knows.", TIDY_UP = "Close what is finished";
const REMARKS = [["", false], [", after the person has written a remark", true]] as const;

describeEmbeddedPostgres("an agent's open question on a finished task, in the person's Inbox", () => {
  const t = chatCardTurns();
  /** The cases share a company: `others` is the Inbox's count before this one's question. */
  type Task = Awaited<ReturnType<typeof t.chat>> & { others: number; chatId?: string };
  const ok = <R extends { status: number; body: unknown }>(response: R) => { expect(response.status, JSON.stringify(response.body)).toBeLessThan(300); return response; };
  const until = async (what: string, met: () => Promise<boolean>, f: Task) => waitForCondition(what, met, 40_000).catch(async error => { throw new Error(`${(error as Error).message}: ${await f.dump()}`); });
  const card = async (f: Task) => (await t.db().select().from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, f.issueId)))[0]!;
  /** The API as somebody calls it: the Inbox's routes and the task's. */
  const as = (actor: object) => {
    const app = express();
    app.use(express.json(), (req, _res, next) => { (req as unknown as { actor: unknown }).actor = actor; next(); });
    app.use("/api", attentionRoutes(t.db()), issueRoutes(t.db(), createStorageService(createLocalDiskStorageProvider(tmpdir()))), errorHandler);
    return request(app);
  };
  const boardUser = (f: { userId: string; companyId: string }) => as({ type: "board", userId: f.userId, companyIds: [f.companyId], source: "local_implicit", isInstanceAdmin: true });
  const count = async (f: { userId: string; companyId: string }) => (ok(await boardUser(f).get(`/api/companies/${f.companyId}/attention/summary`)).body as { deskBadgeCount: number }).deskBadgeCount;
  /** The person's Inbox, its count, and the list of open questions beside their chat with the agent. A stale card is folded away there. */
  const inbox = async (f: Task) => {
    const person = boardUser(f);
    type Card = { subject: { id: string }; stale: { reason: string } | null };
    const { id } = await card(f), of = (items: Card[]) => items.filter(item => item.subject.id === id).map(item => item.stale?.reason ?? "current");
    const feed = ok(await person.get(`/api/companies/${f.companyId}/attention?view=mine&all=true`)).body.items as Card[];
    // Opened once: a retired agent gets no new chat.
    const chat = f.chatId ??= ok(await t.person().post(`/api/companies/${f.companyId}/chats/${f.agentId}`).send({})).body.id as string;
    return { listed: of(feed), count: await count(f) - f.others,
      besideTheChat: of(ok(await t.person().get(`/api/issues/${chat}/pending-questions`)).body as Card[]) };
  };
  const LISTED = { listed: ["current"], count: 1, besideTheChat: ["current"] }, GONE = { listed: [], count: 0, besideTheChat: [] };

  /**
   * The agent asks, and the person may write a remark in between. The agent then finishes the task itself, or leaves it waiting. With a remark, its turn's
   * report does that. Without one, that report leaves the task in review, so the agent closes it later, in a turn on another task.
   */
  const asked = async ({ remark, finishes }: { remark: boolean; finishes: boolean }) => {
    const chat = await t.chat(false), f: Task = { ...chat, others: await count(chat) }, written = Promise.withResolvers<void>();
    // The person's own task, as the list beside their chat wants it.
    await t.db().update(issues).set({ createdByUserId: f.userId }).where(eq(issues.id, f.issueId));
    let wentOn = false;
    t.play(async turn => {
      if (turn.opening.includes(TIDY_UP)) ok(await as({ type: "agent", agentId: f.agentId, companyId: f.companyId, runId: turn.runId, source: "agent_jwt" }).patch(`/api/issues/${f.issueId}`).send({ status: "done" }));
      if (turn.number > 1) { await turn.final("All right."); return turn.finish("All right."); }
      await turn.card("questions", QUESTION);
      wentOn = true;
      if (remark) { await written.promise; await turn.read(); }
      await turn.final(DONE);
      if (finishes) await turn.finish(DONE);
    });
    await f.send(ORDER);
    await until("the agent to have asked", async () => wentOn, f);
    try { if (remark) await f.sendInto(REMARK); } finally { written.resolve(); }
    await f.ended();
    if (finishes && !remark) {
      ok(await boardUser(f).post(`/api/companies/${f.companyId}/issues`).send({ title: TIDY_UP, status: "todo", assigneeAgentId: f.agentId }));
      await until("the agent to have closed its task", async () => await f.status() === "done", f);
      await f.ended();
    }
    expect({ status: await f.status() === "done", cards: await f.cards() }, await f.dump()).toEqual({ status: finishes, cards: [{ kind: "ask_user_questions", status: "pending" }] });
    return f;
  };
  const colleague = async (f: Task) => {
    const [first] = await t.db().select().from(agents).where(eq(agents.id, f.agentId)), id = randomUUID();
    await t.db().insert(agents).values({ id, companyId: f.companyId, name: `Colleague ${id.slice(0, 6)}`, role: "engineer", status: "idle", adapterType: first!.adapterType, adapterConfig: first!.adapterConfig, runtimeConfig: {}, permissions: {} });
    return id;
  };
  /** On a finished task whose question the Inbox doesn't list, the server refuses to cancel it, as before. */
  const refusesToCancel = async (f: Task) => expect((await t.person().post(`/api/issues/${f.issueId}/interactions/${(await card(f)).id}/cancel`).send({})).status).toBe(409);
  /** What the task's page is given for the question. What isn't pending there can't be answered. */
  const onThePage = async (f: Task) => (ok(await t.person().get(`/api/issues/${f.issueId}/interactions`)).body as Array<{ status: string }>).map(one => one.status);
  /** The person's answer, by the card and by the one-line route: the server refuses both, keeps nothing for later, and starts no turn. */
  const refusesTheAnswer = async (f: Task, code: string) => {
    const { id } = await card(f), before = t.turns().length;
    const byCard = await t.person().post(`/api/issues/${f.issueId}/interactions/${id}/respond`).send({ answers: [{ questionId: "q1", optionIds: ["blue"] }] });
    const byLine = await t.person().post(`/api/issues/${f.issueId}/approve`).send({ interactionId: id, answer: "Blue" });
    expect([byCard, byLine].map(one => [one.status, one.body.details?.code ?? one.body.code]), JSON.stringify([byCard.body, byLine.body])).toEqual([[409, code], [409, code]]);
    const sent = await questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).sweepPending();
    await f.ended();
    expect({ card: (await card(f)).status, sent: sent.scanned, status: await f.status(), turns: t.turns().length }, await f.dump()).toEqual({ card: "pending", sent: 0, status: "done", turns: before });
  };
  const retire = async (agentId: string) => ok(await t.person().post(`/api/agents/${agentId}/terminate`).send({}));
  const change = async (f: Task, values: object) => ok(await t.person().patch(`/api/issues/${f.issueId}`).send(values));

  it.each(REMARKS)("the agent finishes its task%s: the question is listed as a current card, and once it's answered it leaves and the task goes on", async (_when, remark) => {
    const f = await asked({ remark, finishes: true });
    expect(await inbox(f), await f.dump()).toEqual(LISTED);
    const before = t.turns().length;
    await f.answer((await card(f)).id);
    expect(await inbox(f), await f.dump()).toEqual(GONE);
    await until("the answer's turn", async () => t.turns().length > before, f);
    await f.ended();
    expect(t.turns().slice(before).map(turn => turn.opening.includes("Blue")), await f.dump()).toEqual([true]);
  }, 180_000);

  it.each(REMARKS)("the person closes the waiting task themselves%s: the question goes with it", async (_when, remark) => {
    const f = await asked({ remark, finishes: false });
    expect(await inbox(f), await f.dump()).toEqual(LISTED);
    await change(f, { status: "done" });
    expect({ status: await f.status(), ...await inbox(f) }, await f.dump()).toEqual({ status: "done", ...GONE });
  }, 180_000);

  it.each(REMARKS)("the finished task is given to another agent%s: the question isn't listed, for its answer would start nothing; given back, it's listed again", async (_when, remark) => {
    const f = await asked({ remark, finishes: true });
    await change(f, { assigneeAgentId: await colleague(f) });
    expect({ status: await f.status(), ...await inbox(f) }, await f.dump()).toEqual({ status: "done", ...GONE });
    await refusesToCancel(f);
    await refusesTheAnswer(f, "interaction_issue_closed");
    await change(f, { assigneeAgentId: f.agentId });
    expect({ status: await f.status(), ...await inbox(f) }, await f.dump()).toEqual({ status: "done", ...LISTED });
  }, 180_000);

  it.each(REMARKS)("the agent is retired after it has finished its task%s: the question isn't listed and reads as expired, and an answer is refused", async (_when, remark) => {
    const f = await asked({ remark, finishes: true });
    expect(await inbox(f), await f.dump()).toEqual(LISTED);
    await retire(f.agentId);
    expect({ status: await f.status(), page: await onThePage(f), ...await inbox(f) }, await f.dump()).toEqual({ status: "done", page: ["expired"], ...GONE });
    await refusesToCancel(f);
    await refusesTheAnswer(f, "interaction_issue_closed");
  }, 180_000);

  it("the finished task waits for another one: the question is listed all the same, and once it's answered it leaves, the answer starts its turn, and the task goes on waiting", async () => {
    const f = await asked({ remark: true, finishes: true }), other = ok(await boardUser(f).post(`/api/companies/${f.companyId}/issues`).send({ title: "Buy the paint", status: "todo" })).body.id as string;
    await change(f, { blockedByIssueIds: [other] });
    expect({ status: await f.status(), ...await inbox(f) }, await f.dump()).toEqual({ status: "done", ...LISTED });
    const before = t.turns().length;
    await f.answer((await card(f)).id);
    await until("the answer's turn", async () => t.turns().length > before, f);
    await f.ended();
    const { listed, besideTheChat } = await inbox(f);
    expect({ heard: t.turns().slice(before).map(turn => turn.opening.includes("Blue")), status: await f.status(), listed, besideTheChat }, await f.dump()).toEqual({ heard: [true], status: "blocked", listed: [], besideTheChat: [] });
  }, 180_000);

  it("the agent is paused: the question stays, and the answer is taken and waits for the agent; once it's resumed, the answer starts its turn", async () => {
    const f = await asked({ remark: true, finishes: true }), before = t.turns().length;
    ok(await t.person().post(`/api/agents/${f.agentId}/pause`).send({}));
    expect({ page: await onThePage(f), ...await inbox(f) }, await f.dump()).toEqual({ page: ["pending"], ...LISTED });
    await f.answer((await card(f)).id);
    await questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).sweepPending();
    expect({ card: (await card(f)).status, turns: t.turns().length }, await f.dump()).toEqual({ card: "answered", turns: before });
    ok(await t.person().post(`/api/agents/${f.agentId}/resume`).send({}));
    // Resume first tests the agent's program, which a stand-in can't pass. Once it has passed, the server releases what the pause held, and its regular pass starts it.
    await t.db().update(agents).set({ lifecycleState: "ready", lifecycleOperation: null, status: "idle" }).where(eq(agents.id, f.agentId));
    await t.db().transaction(tx => promoteDeferredWorkIntents(tx, { companyId: f.companyId, trigger: "pause_lifted" }));
    await t.heartbeat().resumeDeferredExecutionReceipts({ companyId: f.companyId });
    await until("the answer's turn", async () => t.turns().length > before, f);
    await f.ended();
    expect(t.turns().slice(before).map(turn => turn.opening.includes("Blue")), await f.dump()).toEqual([true]);
  }, 180_000);

  it("the agent's manager is retired, so nobody can give the agent work: an answer is refused, and the question stays; under another manager it's heard", async () => {
    const f = await asked({ remark: true, finishes: true }), manager = await colleague(f);
    expect(await inbox(f), await f.dump()).toEqual(LISTED);
    const under = (reportsTo: string | null) => t.db().update(agents).set({ reportsTo }).where(eq(agents.id, f.agentId));
    await under(manager);
    await retire(manager);
    await refusesTheAnswer(f, "agent_not_assignable");
    expect({ page: await onThePage(f), ...await inbox(f) }, await f.dump()).toEqual({ page: ["pending"], ...LISTED });
    await under(null);
    const before = t.turns().length;
    await f.answer((await card(f)).id);
    await until("the answer's turn", async () => t.turns().length > before, f);
    await f.ended();
    expect(t.turns().slice(before).map(turn => turn.opening.includes("Blue")), await f.dump()).toEqual([true]);
  }, 180_000);

  it.each(REMARKS.flatMap(([when, remark]) => (["dismisses the question", "withdraws the question", "cancels the question", "cancels the task"] as const).map(what => [what, when, remark] as const)))(
    "the agent has finished its task, and the person %s%s: it leaves, and no turn starts", async (what, _when, remark) => {
    const f = await asked({ remark, finishes: true }), { id } = await card(f);
    expect(await inbox(f), await f.dump()).toEqual(LISTED);
    const before = t.turns().length;
    if (what === "cancels the task") await change(f, { status: "cancelled" });
    else if (what === "withdraws the question") ok(await boardUser(f).post(`/api/companies/${f.companyId}/attention/issue_thread_interaction/${id}/close`).send({ mode: "withdraw" }));
    else ok(await t.person().post(`/api/issues/${f.issueId}/interactions/${id}/${what === "cancels the question" ? "cancel" : "dismiss"}`).send({}));
    expect(await inbox(f), await f.dump()).toEqual(GONE);
    await questionResponseDeliveryService(t.db(), { heartbeat: t.heartbeat() }).sweepPending();
    await f.ended();
    expect({ status: await f.status(), turns: t.turns().length, waiting: await f.waiting() }, await f.dump()).toEqual({ status: what === "cancels the task" ? "cancelled" : "done", turns: before, waiting: 0 });
  }, 180_000);

  it("a question that was asked before this rule, on a task that its agent has finished: it isn't listed, as before", async () => {
    const f = await asked({ remark: true, finishes: true });
    // As the servers before this rule stored it.
    await t.db().update(issueThreadInteractions).set({ payload: sql`${issueThreadInteractions.payload} - 'answerStartsTurn'` }).where(eq(issueThreadInteractions.issueId, f.issueId));
    expect({ card: (await card(f)).status, ...await inbox(f) }, await f.dump()).toEqual({ card: "pending", ...GONE });
    await refusesToCancel(f);
  }, 180_000);
});
