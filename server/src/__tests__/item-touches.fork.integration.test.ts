// Fork suite: what saying yes to an item touches. The agent that asks marks its card or approval (money, words that leave the
// org, access, deleting, or none of these), and a person's primary agent says the same with each answer for that person. The
// stricter of the two counts: a reserved item needs a message of the person's, written after the item came up. Black box
// through the real routes on a real database; the fixture says who is who.
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { heartbeatRuns, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { issueRoutes } from "../routes/issues.js";
import { responsibilityAreaRoutes } from "../routes/responsibility-areas.js";
import { projectNativeRuntimeRequest } from "../services/native-runtime/native-question-bridge.js";
import { recordCardOwner } from "../services/owner-answer-record.js";
import { callResponsibilityTool } from "../services/responsibility-tools.js";
import { forgetRunInteractions } from "../services/tool-access/connections/interaction-content-deletion.js";
import { describeEmbeddedPostgres, routeApp, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { isApproval, KIND_NAMES, KINDS, NONE, touchesFixture, VALUES, WHY, type Item, type Kind, type TouchesWorld } from "./helpers/item-touches.fork.js";

describeEmbeddedPostgres("what an item touches, and the person's own words for it (fork)", () => {
  const ctx = useEmbeddedPostgres("item-touches-");
  const { app, world, turnSwitch, task, atWork, asks, ask, itemOf, message, turn, answer, tried, codeOf, row, open, records, untouched } = touchesFixture(ctx);
  const ANSWERED = [200, null];
  const NEEDS_WORDS = [403, "own_words_required"];
  const plain = { touches: NONE, touchesReason: WHY };

  it("T1: each kind, marked none_of_these and answered as none_of_these with a reason, is answered, with one record", async () => {
    const w = await world();
    const items: Item[] = [];
    for (const kind of KIND_NAMES) items.push(await ask(w, kind, { touches: NONE }));
    const sp = await turn(w);
    for (const item of items) {
      expect([item.kind, await tried(sp.http, item, plain)]).toEqual([item.kind, ANSWERED]);
      expect([item.kind, await records(item)]).toEqual([item.kind, [{ agent_id: w.SP, run_id: sp.runId, for_user_id: w.P,
        asker_touches: NONE, touches: NONE, reason: WHY, cited_comment_id: null }]]);
    }
  }, 60_000);

  it.each(["the asker", "the agent that answers"])("T2, T3: each kind and each of the four values, named by %s alone: refused without the person's message, answered with it", async who => {
    const w = await world();
    const cases: Array<[Kind, string, Item]> = [];
    for (const kind of KIND_NAMES) {
      for (const value of VALUES) cases.push([kind, value, await ask(w, kind, { touches: who === "the asker" ? [value] : NONE })]);
    }
    const sp = await turn(w);
    const outcomes: unknown[] = [];
    for (const [kind, value, item] of cases) {
      const said = { touches: who === "the asker" ? NONE : [value], touchesReason: WHY };
      const without = await answer(sp.http, item, said);
      const nothing = await untouched(w, item);
      const withIt = await tried(sp.http, item, { ...said, citedMessageId: sp.said });
      const kept = await records(item);
      outcomes.push([kind, value, [without.status, codeOf(without)], nothing, withIt, Array.isArray(kept) ? kept.map(one => [one.asker_touches, one.touches, one.cited_comment_id]) : kept]);
    }
    expect(outcomes).toEqual(cases.map(([kind, value]) => [kind, value, NEEDS_WORDS, true, ANSWERED,
      [[who === "the asker" ? [value] : NONE, who === "the asker" ? NONE : [value], sp.said]]]));
  }, 180_000);

  it("T4: a message that is older than the item, somebody else's, an agent's, from another chat or company, deleted, or from a connected assistant does not count", async () => {
    const w = await world();
    const elsewhere = await world();
    const before = await message(w);
    const deleted = await message(w, { deletedAt: new Date() });
    const item = await ask(w, "request_confirmation", { touches: ["money"] });
    const byAssistant = await message(w, { senderCredential: "mcp_oauth" });
    const named: Record<string, string> = {
      "older than the item": before.id,
      "deleted": deleted.id,
      "a connected assistant's": byAssistant.id,
      "somebody else's": (await message(w, { issueId: w.kChat, authorUserId: w.K })).id,
      "an agent's": (await message(w, { authorUserId: null, authorAgentId: w.SP, authorType: "agent", senderCredential: null })).id,
      "from another chat of his": (await message(w, { issueId: w.otherChat })).id,
      "from another company": (await message(elsewhere)).id,
      "no message at all": randomUUID(),
      "the item itself": item.id,
    };
    const sp = await turn(w);
    const outcomes: Record<string, unknown> = {};
    for (const [name, citedMessageId] of Object.entries(named)) {
      const res = await answer(sp.http, item, { ...plain, citedMessageId });
      outcomes[name] = [res.status, codeOf(res), await untouched(w, item)];
    }
    expect(outcomes).toEqual(Object.fromEntries(Object.keys(named).map(name => [name, [403, "cited_message_refused", true]])));
    // Also where the item does not need his words: the record would say that they were his.
    const small = await ask(w, "request_confirmation", { touches: NONE });
    await sp.over();
    const next = await turn(w);
    expect(await tried(next.http, small, { ...plain, citedMessageId: before.id })).toEqual([403, "cited_message_refused"]);
    // The turn's own message, and an id in capitals is the same id.
    expect(await tried(next.http, item, { ...plain, citedMessageId: next.said.toUpperCase() })).toEqual(ANSWERED);
  }, 90_000);

  it("T4b: a turn that began with several of his messages may name the ones after the item, not the one from before it", async () => {
    const w = await world();
    const early = await message(w);
    const item = await ask(w, "request_board_approval", { touches: ["access"] });
    const sp = await turn(w, { joined: [early.id] });
    expect(await tried(sp.http, item, { ...plain, citedMessageId: early.id })).toEqual([403, "cited_message_refused"]);
    expect(await untouched(w, item)).toBe(true);
    expect(await tried(sp.http, item, { ...plain, citedMessageId: sp.said })).toEqual(ANSWERED);
  }, 60_000);

  it("T5: an item with no mark, with a saved value this server does not know, or from before the marks is reserved", async () => {
    const w = await world();
    const unmarked = [await ask(w, "request_confirmation"), await ask(w, "ask_user_questions"), await ask(w, "request_board_approval")];
    const unknown = [await ask(w, "request_confirmation", { touches: NONE }), await ask(w, "approve_ceo_strategy", { touches: NONE })];
    for (const [index, saved] of [["a_later_value"], "none_of_these"].entries()) {
      const item = unknown[index]!;
      await ctx.db.execute(sql`update ${sql.identifier(isApproval(item.kind) ? "approvals" : "issue_thread_interactions")}
        set touches = ${JSON.stringify(saved)}::jsonb where id = ${item.id}::uuid`).catch(() => null);
    }
    // As a server from before the marks left it: the row, with the record of whose it is.
    const [older] = await ctx.db.insert(issueThreadInteractions).values({ companyId: w.companyId, issueId: await task(w), kind: "request_confirmation",
      status: "pending", continuationPolicy: "none", createdByAgentId: w.X, addresseeUserId: w.P, title: "For Pat", payload: KINDS.request_confirmation.payload } as never).returning();
    await recordCardOwner(ctx.db, older!);
    const items = [...unmarked, ...unknown, itemOf("request_confirmation", older!.issueId, older!.id)];
    const sp = await turn(w);
    const outcomes: unknown[] = [];
    for (const item of items) {
      outcomes.push([await tried(sp.http, item, plain), await untouched(w, item), await tried(sp.http, item, { ...plain, citedMessageId: sp.said }),
        ((await records(item)) as Array<Record<string, unknown>>)[0]?.asker_touches ?? null]);
    }
    expect(outcomes).toEqual(items.map(() => [NEEDS_WORDS, true, ANSWERED, null]));
  }, 60_000);

  it("T6: over the API an unknown value, none_of_these beside another, a value twice and an empty list are refused, and nothing is made", async () => {
    const w = await world();
    const count = async () => (await ctx.db.execute(sql`select (select count(*) from issue_thread_interactions where company_id = ${w.companyId}::uuid)
      + (select count(*) from approvals where company_id = ${w.companyId}::uuid) as items`) as unknown as Array<{ items: string }>)[0]!.items;
    const before = await count();
    const wrong = [["payment"], ["none_of_these", "money"], ["money", "money"], [], "money"];
    const outcomes: unknown[] = [];
    for (const kind of KIND_NAMES) for (const touches of wrong) outcomes.push((await asks(w, kind, { touches })).res.status);
    expect(outcomes).toEqual(KIND_NAMES.flatMap(() => wrong.map(() => 400)));
    expect(await count()).toBe(before);
    // The same from the agent that answers.
    const item = await ask(w, "request_confirmation", { touches: NONE });
    const sp = await turn(w);
    for (const touches of wrong) expect((await answer(sp.http, item, { touches, touchesReason: WHY })).status).toBe(400);
    expect(await untouched(w, item)).toBe(true);
  }, 60_000);

  it("T7: an answer that does not say what it touches, or not why, is refused, a No too, and the refusal names what is missing", async () => {
    const w = await world();
    const items: Item[] = [];
    for (const kind of KIND_NAMES) items.push(await ask(w, kind, { touches: NONE }));
    const sp = await turn(w);
    const missing = async (item: Item, said: Record<string, unknown>, verb?: string) => {
      const res = await answer(sp.http, item, said, verb);
      return [res.status, codeOf(res), res.body.details?.missing, await untouched(w, item)];
    };
    const [confirmation, approval] = [items.find(item => item.kind === "request_confirmation")!, items.find(item => item.kind === "request_board_approval")!];
    for (const item of items) {
      expect([item.kind, await missing(item, {})]).toEqual([item.kind, [403, "touches_required", ["touches", "touchesReason"], true]]);
    }
    expect(await missing(confirmation, { touches: NONE })).toEqual([403, "touches_required", ["touchesReason"], true]);
    expect(await missing(confirmation, { touches: NONE, touchesReason: "   " })).toEqual([403, "touches_required", ["touchesReason"], true]);
    expect(await missing(confirmation, { touchesReason: WHY })).toEqual([403, "touches_required", ["touches"], true]);
    expect(await missing(confirmation, { reason: "Not yet." }, "reject")).toEqual([403, "touches_required", ["touches", "touchesReason"], true]);
    for (const verb of ["reject", "request-revision"]) {
      expect(await missing(approval, { decisionNote: "Not yet." }, verb)).toEqual([403, "touches_required", ["touches", "touchesReason"], true]);
    }
    // With both, a No is an answer like any other, with its record.
    expect(await tried(sp.http, confirmation, { reason: "Not yet.", ...plain }, "reject")).toEqual(ANSWERED);
    expect(await tried(sp.http, approval, { decisionNote: "Smaller, please.", ...plain }, "request-revision")).toEqual(ANSWERED);
    expect([(await row(confirmation)).status, (await row(approval)).status]).toEqual(["rejected", "revision_requested"]);
    expect([(await records(confirmation)).length, (await records(approval)).length]).toEqual([1, 1]);
  }, 60_000);

  it("T8: asked again with the same key, another mark is another request; the same mark in another order is the same one", async () => {
    const w = await world();
    const issueId = await task(w);
    const x = { task: issueId, ...await atWork(w, w.X, issueId) };
    const again = (touches?: string[]) => asks(w, "request_confirmation", { idempotencyKey: "pay", ...(touches ? { touches } : {}) }, x).then(({ res }) => res);
    const first = await again(["money", "access"]);
    expect(first.status, first.text).toBe(201);
    expect((await again(["access", "money"])).body.id).toBe(first.body.id);
    expect([(await again(NONE)).status, (await again(["money"])).status, (await again()).status]).toEqual([409, 409, 409]);
    expect((await row(itemOf("request_confirmation", issueId, first.body.id))).touches).toEqual(["money", "access"]);
  }, 60_000);

  it("T9: an approval sent in again keeps its mark only with its text; a new text without one is reserved, and another mark for the same text is refused", async () => {
    const w = await world();
    const sendBack = async (touches?: string[]) => {
      const issueId = await task(w);
      const x = { task: issueId, ...await atWork(w, w.X, issueId) };
      const { res } = await asks(w, "request_board_approval", touches ? { touches } : {}, x);
      const item = itemOf("request_board_approval", issueId, res.body.id);
      expect((await request(app(w.asP)).post(`${item.path}/request-revision`).send({ decisionNote: "Change it." })).status).toBe(200);
      return { item, again: (body: Record<string, unknown>) => request(x.http).post(`${item.path}/resubmit`).send(body) };
    };
    const [changed, marked, same, looser] = [await sendBack(NONE), await sendBack(["money"]), await sendBack(NONE), await sendBack(["money"])];
    expect((await changed.again({ payload: { title: "Order two banners" } })).status).toBe(200);
    expect((await marked.again({ payload: { title: "Only name the banner" }, touches: NONE })).status).toBe(200);
    expect((await same.again({ payload: KINDS.request_board_approval.payload })).status).toBe(200);
    const refused = await looser.again({ touches: NONE });
    expect([refused.status, codeOf(refused), (await row(looser.item)).status]).toEqual([409, "touches_unchanged_text", "revision_requested"]);
    expect((await looser.again({})).status).toBe(200);
    const items = [changed.item, marked.item, same.item, looser.item];
    expect(await Promise.all(items.map(async item => (await row(item)).touches))).toEqual([null, NONE, NONE, ["money"]]);
    const sp = await turn(w);
    const outcomes: unknown[] = [];
    for (const item of items) outcomes.push(await tried(sp.http, item, plain));
    expect(outcomes).toEqual([NEEDS_WORDS, ANSWERED, ANSWERED, NEEDS_WORDS]);
    expect(await tried(sp.http, changed.item, { ...plain, citedMessageId: sp.said })).toEqual(ANSWERED);
  }, 90_000);

  /** SP answers while the item's row is held; `change` happens before it is let go, so after the first check and before the one under the lock. */
  async function whileHeld(item: Item, act: () => Promise<unknown[]>, change: (tx: typeof ctx.db) => Promise<unknown>) {
    let done: Promise<unknown[]> = Promise.resolve([]);
    await ctx.db.transaction(async tx => {
      await tx.execute(sql`select id from ${sql.identifier(isApproval(item.kind) ? "approvals" : "issue_thread_interactions")} where id = ${item.id}::uuid for update`);
      done = act();
      await expect.poll(async () => (await ctx.db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`)).length,
        { timeout: 15_000 }).toBeGreaterThan(0);
      await change(tx as unknown as typeof ctx.db);
    });
    return done;
  }

  it("T10: the mark, the text or his newest word changes between the check and the lock: refused, nothing written", async () => {
    const w = await world();
    const table = (item: Item) => sql.identifier(isApproval(item.kind) ? "approvals" : "issue_thread_interactions");
    const changes: Record<string, [(tx: typeof ctx.db, item: Item) => Promise<unknown>, string]> = {
      "the mark": [(tx, item) => tx.execute(sql`update ${table(item)} set touches = '["money"]'::jsonb where id = ${item.id}::uuid`), "own_words_required"],
      "the text": [(tx, item) => tx.execute(sql`update ${table(item)} set payload = payload || '{"prompt":"Pay the bill?"}'::jsonb, touches = null,
        updated_at = clock_timestamp() where id = ${item.id}::uuid`), "newer_than_their_message"],
      "his newest word": [tx => tx.insert(issueComments).values({ companyId: w.companyId, issueId: w.chat, authorUserId: w.P, authorType: "user",
        senderCredential: "session", body: "Wait, not yet." }), "person_wrote_again"],
    };
    const outcomes: unknown[] = [], expected: unknown[] = [];
    for (const kind of ["request_confirmation", "ask_user_questions", "request_board_approval"] as const) {
      for (const [name, [change, code]] of Object.entries(changes)) {
        const item = await ask(w, kind, { touches: NONE });
        const sp = await turn(w);
        const res = await whileHeld(item, () => tried(sp.http, item, plain), tx => change(tx, item));
        outcomes.push([kind, name, res, await untouched(w, item)]);
        expected.push([kind, name, [403, code], true]);
        await sp.over();
      }
    }
    expect(outcomes).toEqual(expected);
  }, 120_000);

  it("T11: with the switch off everything is as before: SP is refused with the same answer, whatever it says", async () => {
    const w = await world({ switchOn: false });
    const items: Item[] = [];
    for (const kind of KIND_NAMES) items.push(await ask(w, kind));
    const sp = await turn(w);
    for (const item of items) {
      const bare = await answer(sp.http, item);
      expect([bare.status, codeOf(bare), await untouched(w, item)]).toEqual([403, "delegation_not_enabled", true]);
      const said = await answer(sp.http, item, { ...plain, citedMessageId: sp.said });
      expect([said.status, said.text]).toEqual([403, bare.text]);
    }
    // P himself answers with no mark, and turning the switch on brings the question back to SP.
    expect((await answer(app(w.asP), items[0]!)).status).toBe(200);
    await turnSwitch(w, true);
    expect(await tried(sp.http, items[1]!, { ...plain, citedMessageId: sp.said })).toEqual(ANSWERED);
  }, 60_000);

  it("T12: his words of 9:00 do not cover the turn of his words of 10:00", async () => {
    const w = await world();
    const item = await ask(w, "request_confirmation", { touches: ["money"] });
    const at = (hour: number) => new Date(Date.now() + 60_000 * hour);
    await ctx.db.update(issueThreadInteractions).set({ createdAt: at(-120), updatedAt: at(-120) }).where(eq(issueThreadInteractions.id, item.id));
    const nine = await turn(w, { sentAt: at(-60) });
    await nine.over();
    const ten = await turn(w, { sentAt: at(-1) });
    expect(await tried(ten.http, item, { ...plain, citedMessageId: nine.said })).toEqual([403, "cited_message_refused"]);
    expect(await untouched(w, item)).toBe(true);
    expect(await tried(ten.http, item, { ...plain, citedMessageId: ten.said })).toEqual(ANSWERED);
  }, 60_000);

  it("T13: he answers a marked and an unmarked item himself as before, and leaves no statement of an agent", async () => {
    const w = await world();
    const outcomes: unknown[] = [];
    for (const kind of KIND_NAMES) {
      for (const mark of [{}, { touches: ["money"] }]) {
        const item = await ask(w, kind, mark);
        const res = await answer(app(w.asP), item);
        const kept = await records(item);
        outcomes.push([kind, res.status, Array.isArray(kept) ? kept.length : 0]);
      }
    }
    expect(outcomes).toEqual(KIND_NAMES.flatMap(kind => [[kind, 200, 0], [kind, 200, 0]]));
  }, 60_000);

  it("T14: a card about a sign-in or a connection waits for him, with his words too", async () => {
    const w = await world();
    const { payload } = KINDS.request_confirmation;
    const about: Record<string, Record<string, unknown>> = {
      "connect your account": { payload: { ...payload, connectionAuthorization: { connectionId: randomUUID() } } },
      "the same, by its key": { payload, idempotencyKey: `connection-authorization:${randomUUID()}` },
      "which provider": { kind: "ask_user_questions", payload: { version: 1, questions: [{ id: `connection-provider:${randomUUID()}`, prompt: "Which provider?",
        selectionMode: "single", required: true, options: [{ id: "one", label: "One" }] }] } },
    };
    const items: Array<[string, Item]> = [];
    for (const [name, values] of Object.entries(about)) {
      const [made] = await ctx.db.insert(issueThreadInteractions).values({ companyId: w.companyId, issueId: await task(w), kind: "request_confirmation", status: "pending",
        continuationPolicy: "none", createdByAgentId: w.X, addresseeUserId: w.P, title: "For Pat", ...values } as never).returning();
      await recordCardOwner(ctx.db, made!);
      items.push([name, itemOf(made!.kind as Kind, made!.issueId, made!.id)]);
    }
    const sp = await turn(w);
    for (const [name, item] of items) {
      const said = { touches: ["access"], touchesReason: "It connects an account.", citedMessageId: sp.said };
      const res = item.kind === "ask_user_questions"
        ? await request(sp.http).post(`${item.path}/respond`).send({ answers: [{ questionId: (about[name]!.payload as { questions: Array<{ id: string }> }).questions[0]!.id, optionIds: ["one"] }], ...said })
        : await answer(sp.http, item, said);
      expect([name, res.status, codeOf(res), await untouched(w, item)]).toEqual([name, 403, "connection_his_own", true]);
    }
  }, 60_000);

  it("T15: verdicts that are given in two steps leave a statement for each", async () => {
    const w = await world();
    const item = await ask(w, "request_item_verdicts", { touches: ["deleting"] });
    const sp = await turn(w);
    const step = (id: string, said: Record<string, unknown>) => request(sp.http).post(`${item.path}/verdicts`).send({ verdicts: [{ id, verdict: "approve" }], ...said });
    expect((await step("intro", plain)).status).toBe(403);
    expect((await step("intro", { ...plain, touchesReason: "The intro stays.", citedMessageId: sp.said })).status).toBe(200);
    expect((await step("pricing", { ...plain, touchesReason: "The prices stay.", citedMessageId: sp.said })).status).toBe(200);
    expect((await records(item) as Array<Record<string, unknown>>).map(one => [one.reason, one.cited_comment_id])).toEqual([["The intro stays.", sp.said], ["The prices stay.", sp.said]]);
    expect(await open(item)).toBe(false);
  }, 60_000);

  it("T16: whoever reads the answered item without the right to his chat sees the reason and that there were words of his, never which", async () => {
    const w: TouchesWorld = await world();
    const items = [await ask(w, "request_confirmation", { touches: ["money"] }), await ask(w, "request_board_approval", { touches: ["money"] }),
      await ask(w, "ask_user_questions", { touches: NONE })];
    const sp = await turn(w);
    const answers = [];
    for (const item of items) answers.push(await answer(sp.http, item, { ...plain, ...(item === items[2] ? {} : { citedMessageId: sp.said }) }));
    // The answers to the agent itself hold no id either.
    expect(answers.map(res => [res.status, res.text.includes(sp.said)])).toEqual(items.map(() => [200, false]));
    const pages = (item: Item) => [`${item.path}/answers-for-person`, isApproval(item.kind) ? item.path : `/api/issues/${item.task}/interactions`];
    const read = async (actor: unknown, item: Item) => {
      const [statements, ...others] = await Promise.all(pages(item).map(path => request(app(actor)).get(path)));
      return { status: statements!.status, body: statements!.body, leaks: [statements!, ...others].some(res => res.text.includes(sp.said)) };
    };
    const said = (words: unknown) => ({ answers: [expect.objectContaining({ agentId: w.SP, agentName: "Pat's agent", forUserId: w.P, reason: WHY, touches: NONE, words })] });
    for (const item of items.slice(0, 2)) {
      expect(await read(w.asK, item)).toEqual({ status: 200, body: said({ message: null }), leaks: false });
      expect(await read(w.asP, item)).toMatchObject({ status: 200, body: said({ message: { issueId: w.chat, commentId: sp.said } }) });
    }
    expect(await read(w.asK, items[2]!)).toEqual({ status: 200, body: said(null), leaks: false });
    // K cannot open the chat; once it is open to the company, K reads the words there anyway, and gets the link.
    const chat = () => request(app(w.asK)).get(`/api/issues/${w.chat}`).then(res => res.status);
    expect(await chat()).toBe(404);
    await ctx.db.update(issues).set({ visibility: "open" }).where(eq(issues.id, w.chat));
    expect(await chat()).toBe(200);
    expect(await read(w.asK, items[0]!)).toMatchObject({ body: said({ message: { issueId: w.chat, commentId: sp.said } }) });
    // Nobody reads it who may not read the item, and an item of another company is not there.
    const elsewhere = await world();
    expect((await request(app(elsewhere.asP)).get(`${items[0]!.path}/answers-for-person`)).status).toBeGreaterThanOrEqual(403);
    expect((await request(app(elsewhere.asP)).get(`${items[1]!.path}/answers-for-person`)).status).toBeGreaterThanOrEqual(403);
  }, 60_000);

  it("T17: a question of the agent program's own tool cannot carry a mark: refused without his words, answered with them", async () => {
    const w = await world();
    const issueId = await task(w);
    const x = await atWork(w, w.X, issueId);
    const ids = { normalizedSessionId: randomUUID(), sourceInstanceId: randomUUID() };
    const asked = await projectNativeRuntimeRequest({ db: ctx.db,
      binding: { companyId: w.companyId, issueId, agentId: w.X, runId: x.runId, normalizedSessionId: ids.normalizedSessionId, runnerSourceInstanceId: ids.sourceInstanceId },
      event: { eventType: "runtime_request.created", runId: x.runId, ...ids, payload: { request: { schema: "paperclip.runtime_request.v2", status: "pending", requestId: "request-1",
        requestKind: "runtime", type: "input", prompt: "Pick a color", input: { schema: "paperclip.question_set.v1", questions: [{ id: "color", prompt: "Which color?", required: true,
          answerMode: "single_select", options: [{ id: "green", label: "Green" }, { id: "blue", label: "Blue" }] }] } } } } as never });
    const item = itemOf("ask_user_questions", issueId, asked!.id);
    const sp = await turn(w);
    expect([await tried(sp.http, item, plain), await untouched(w, item)]).toEqual([NEEDS_WORDS, true]);
    expect(await tried(sp.http, item, { ...plain, citedMessageId: sp.said })).toEqual(ANSWERED);
    expect(await records(item)).toMatchObject([{ asker_touches: null, cited_comment_id: sp.said }]);
  }, 60_000);

  it("T18: the server's own question before a permanent delete says that it is about deleting", async () => {
    const w = await world();
    const actor = { type: "agent", source: "agent_jwt", companyId: w.companyId, agentId: w.X, onBehalfOfUserId: w.P,
      onBehalfOfMemberships: [{ companyId: w.companyId, membershipRole: "owner", status: "active" }] };
    const issueId = await task(w);
    const { runId } = await atWork(w, w.X, issueId);
    const routes = (who: unknown) => routeApp(ctx.db, who as never, responsibilityAreaRoutes as never, issueRoutes as never);
    expect((await request(app({ ...w.asP, isInstanceAdmin: true })).patch("/api/instance/settings/experimental").send({ enableResponsibilities: true })).status).toBe(200);
    const area = await request(routes(w.asP)).post(`/api/companies/${w.companyId}/responsibility-areas`).send({ title: "Old projects" });
    expect(area.status, area.text).toBeLessThan(300);
    const listening = createServer(routes({ ...actor, runId })).listen(0, "127.0.0.1");
    await new Promise(resolve => listening.once("listening", resolve));
    try {
      const asked = await callResponsibilityTool({ name: "delete_area", arguments: { areaId: area.body.id ?? area.body.area.id }, companyId: w.companyId, issueId, agentId: w.X,
        apiUrl: `http://127.0.0.1:${(listening.address() as AddressInfo).port}`, token: "made-up" }) as { status: string; confirmationId: string };
      expect(asked.status).toBe("awaiting_confirmation");
      expect((await row(itemOf("request_confirmation", issueId, asked.confirmationId))).touches).toEqual(["deleting"]);
    } finally { await new Promise(resolve => listening.close(resolve)); }
  }, 60_000);

  it("T19: when a run's content is taken out, its open card loses its mark, and the sentences it wrote with its answers go too", async () => {
    const w = await world();
    const issueId = await task(w);
    const x = { task: issueId, ...await atWork(w, w.X, issueId) };
    const { res } = await asks(w, "request_confirmation", { touches: NONE }, x);
    const item = itemOf("request_confirmation", issueId, res.body.id);
    const answered = await ask(w, "request_confirmation", { touches: ["money"] });
    const first = await turn(w);
    expect(await tried(first.http, answered, { ...plain, citedMessageId: first.said })).toEqual(ANSWERED);
    await first.over();
    for (const runId of [x.runId, first.runId]) {
      const [run] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      await forgetRunInteractions(ctx.db, { companyId: w.companyId, connectionId: null, issueId: null }, { id: runId, changed: false }, run!, new Date().toISOString());
    }
    expect((await row(item)).touches).toBeNull();
    const sp = await turn(w);
    expect(await tried(sp.http, item, plain)).toEqual(NEEDS_WORDS);
    expect(await records(answered)).toMatchObject([{ asker_touches: ["money"], touches: NONE, reason: "", cited_comment_id: first.said }]);
  }, 60_000);
});
