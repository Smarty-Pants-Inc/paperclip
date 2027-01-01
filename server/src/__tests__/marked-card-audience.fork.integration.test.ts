// Fork suite: a card that is marked as being about money, words that leave the org, access or deleting, and that names nobody,
// is for people. And what a person types counts on such a card only when the agent that asked records it, from that person's own
// sign-in in their chat, after the card as it is now; otherwise the person is told that the card is still open. Black box
// through the real routes on a real database; the fixture says who is who.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import request from "supertest";
import { expect, it } from "vitest";
import { companies, issueComments, issues, issueThreadInteractions } from "@paperclipai/db";
import { beforeTurnStops } from "../services/message-credential.js";
import { recordCardOwner } from "../services/owner-answer-record.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { KINDS, NONE, OPEN, touchesFixture, VALUES, WHY, type Item, type Kind, type TouchesWorld } from "./helpers/item-touches.fork.js";

describeEmbeddedPostgres("a marked card that names nobody is for people (fork)", () => {
  const ctx = useEmbeddedPostgres("marked-card-");
  const { app, world, task, atWork, asks, itemOf, message, turn, answer, tried, codeOf, row, open } = touchesFixture(ctx);
  const ANSWERED = [200, null];
  const PEOPLE_ONLY = [403, "interaction_human_only"];
  const plain = { touches: NONE, touchesReason: WHY };
  const CARDS = ["request_confirmation", "request_checkbox_confirmation", "ask_user_questions", "request_item_verdicts", "request_decision_view"] as const;

  /** X's card that names nobody, unless `extra` does. */
  async function unaddressed(w: TouchesWorld, kind: Kind, extra: Record<string, unknown> = {}) {
    const { res, x, issueId } = await asks(w, kind, { addresseeUserId: undefined, ...extra });
    expect(res.status, res.text).toBe(201);
    return { item: itemOf(kind, issueId, res.body.id), x, policy: res.body.effectiveResolverPolicy as string };
  }
  /** Another agent at work on a task of its own. */
  const other = async (w: TouchesWorld) => (await atWork(w, w.Y, await task(w, { assigneeAgentId: w.Y }))).http;

  it("AU1: marked with one of the four, each kind of card closes to every agent, also when the asker wrote `anyone`; his agent needs his words, and he answers as before", async () => {
    const w = await world();
    const cases: Array<[Kind, string, string, Record<string, unknown>]> = [
      ...CARDS.map((kind, index) => [kind, VALUES[index % 4]!, "no policy", {}] as [Kind, string, string, Record<string, unknown>]),
      ["request_confirmation", "money", "anyone", { resolverPolicy: "anyone" }], ["request_confirmation", "deleting", "anyone", { resolverPolicy: "anyone" }]];
    const items: Array<[string, Awaited<ReturnType<typeof unaddressed>>, Awaited<ReturnType<typeof unaddressed>>]> = [];
    for (const [kind, value, policy, extra] of cases) {
      items.push([`${kind} ${value} ${policy}`, await unaddressed(w, kind, { ...extra, touches: [value] }), await unaddressed(w, kind, { ...extra, touches: [value] })]);
    }
    const sp = await turn(w);
    const y = await other(w);
    const outcomes: unknown[] = [];
    for (const [name, card, his] of items) {
      outcomes.push([name, card.policy, await tried(y, card.item), await tried(card.x.http, card.item), await tried(sp.http, card.item, plain), await open(card.item),
        await tried(sp.http, card.item, { ...plain, citedMessageId: sp.said }), await tried(app(w.asP), his.item)]);
    }
    expect(outcomes).toEqual(items.map(([name]) => [name, "human_only", PEOPLE_ONLY, PEOPLE_ONLY, [403, "own_words_required"], true, ANSWERED, ANSWERED]));
  }, 120_000);

  it("AU2: with no mark or none_of_these, addressed to an agent, or for a plan review, a card stays as it was; so does one from before", async () => {
    const w = await world();
    const y = await other(w);
    const outcomes: Record<string, unknown> = {};
    for (const [name, extra] of [["no mark", {}], ["none_of_these", { touches: NONE }]] as const) {
      const card = await unaddressed(w, "request_confirmation", extra);
      outcomes[name] = [card.policy, await tried(y, card.item)];
    }
    const named = await unaddressed(w, "request_confirmation", { touches: ["money"], addresseeAgentId: w.Y });
    const nobodyElse = (await atWork(w, w.SK, await task(w, { assigneeAgentId: w.SK }))).http;
    outcomes["addressed to an agent"] = [named.policy, await tried(nobodyElse, named.item), await tried(y, named.item)];
    // A plan review: the confirmation of the task's plan, in its latest revision.
    const issueId = await task(w);
    const x = { task: issueId, ...await atWork(w, w.X, issueId) };
    const plan = await request(x.http).put(`/api/issues/${issueId}/documents/plan`).send({ title: "Plan", format: "markdown", body: "Buy the banner." });
    expect(plan.status, plan.text).toBeLessThan(300);
    const target = { type: "issue_document", issueId, key: "plan", revisionId: plan.body.latestRevisionId };
    const review = await asks(w, "request_confirmation", { addresseeUserId: undefined, touches: ["money"], payload: { ...KINDS.request_confirmation.payload, target } }, x);
    outcomes["a plan review"] = [review.res.body.effectiveResolverPolicy, await tried(y, itemOf("request_confirmation", issueId, review.res.body.id))];
    const [older] = await ctx.db.insert(issueThreadInteractions).values({ companyId: w.companyId, issueId: await task(w), kind: "request_confirmation", status: "pending",
      continuationPolicy: "none", createdByAgentId: w.X, title: "For Pat", payload: KINDS.request_confirmation.payload } as never).returning();
    await recordCardOwner(ctx.db, older!);
    outcomes["from before"] = [older!.effectiveResolverPolicy, await tried(y, itemOf("request_confirmation", older!.issueId, older!.id))];
    expect(outcomes).toEqual({ "no mark": ["anyone", ANSWERED], none_of_these: ["anyone", ANSWERED],
      "addressed to an agent": ["anyone", [403, "interaction_addressee_mismatch"], ANSWERED], "a plan review": ["anyone", ANSWERED], "from before": ["anyone", ANSWERED] });
  }, 60_000);

  it("AU3: it holds with the switch off too, and a card for somebody other than its maker keeps that: the member who asked cannot decide it", async () => {
    const w = await world({ switchOn: false });
    const card = await unaddressed(w, "request_confirmation", { touches: ["money"] });
    const sp = await turn(w);
    expect([await tried(await other(w), card.item), await tried(sp.http, card.item, { ...plain, citedMessageId: sp.said }), await tried(app(w.asP), card.item)])
      .toEqual([PEOPLE_ONLY, [403, "delegation_not_enabled"], ANSWERED]);
    const issueId = await task(w, { createdByUserId: w.K });
    const asked = await request(app(w.asK)).post(`/api/issues/${issueId}/interactions`).send({ kind: "request_confirmation", resolverPolicy: "not_creator", touches: ["money"],
      title: "For somebody else", payload: KINDS.request_confirmation.payload });
    expect(asked.status, asked.text).toBe(201);
    const item = itemOf("request_confirmation", issueId, asked.body.id);
    expect([await tried(await other(w), item), await tried(app(w.asK), item), await tried(app(w.asP), item)])
      .toEqual([PEOPLE_ONLY, [403, "interaction_creator_excluded"], ANSWERED]);
  }, 60_000);

  // --- the one-line routes, which the command line uses ---

  it("AU4: the one-line answer keeps to it too: a marked card for somebody other than its maker is closed to every agent there, yes and no, and a person answers it", async () => {
    const w = await world();
    const y = await other(w);
    const oneLine = async (http: ReturnType<typeof app>, item: Item, verb: "approve" | "reject") => {
      const res = await request(http).post(`/api/issues/${item.task}/${verb}`).send({ interactionId: item.id });
      return [res.status, res.status < 300 ? null : codeOf(res), (await row(item)).status];
    };
    const outcomes: Record<string, unknown> = {};
    for (const [name, touches] of [["marked", ["money"]], ["none_of_these", NONE], ["no mark", undefined]] as const) {
      const card = await unaddressed(w, "request_confirmation", { resolverPolicy: "not_creator", ...(touches ? { touches } : {}) });
      const second = await unaddressed(w, "request_confirmation", { resolverPolicy: "not_creator", ...(touches ? { touches } : {}) });
      outcomes[name] = [await oneLine(card.x.http, card.item, "approve"), await oneLine(y, card.item, "approve"), await oneLine(y, second.item, "reject")];
      if (name === "marked") outcomes["a person"] = [await oneLine(app(w.asP), card.item, "approve"), await oneLine(app(w.asP), second.item, "reject")];
    }
    const [CLOSED, ITS_OWN] = [[403, "human_resolver_required", "pending"], [403, "creator_cannot_resolve", "pending"]];
    const byAny = [ITS_OWN, [200, null, "accepted"], [200, null, "rejected"]];
    expect(outcomes).toEqual({ marked: [CLOSED, CLOSED, CLOSED], "a person": [[200, null, "accepted"], [200, null, "rejected"]], none_of_these: byAny, "no mark": byAny });
  }, 90_000);

  it("AU5: asked again in one line with the same key, another mark is another request, and the first card keeps its mark", async () => {
    const w = await world();
    const outcomes: Record<string, unknown> = {};
    for (const [verb, text] of [["ask", { question: "Which offer?" }], ["confirm", { prompt: "Pay the invoice?" }]] as const) {
      const issueId = await task(w);
      const x = await atWork(w, w.X, issueId);
      const again = (touches?: readonly string[]) => request(x.http).post(`/api/issues/${issueId}/${verb}`).send({ ...text, idempotencyKey: "pay", ...(touches ? { touches } : {}) });
      const first = await again(["money", "access"]);
      expect(first.status, first.text).toBe(200);
      const same = await again(["access", "money"]);
      const saved = await ctx.db.select({ touches: issueThreadInteractions.touches }).from(issueThreadInteractions).where(eq(issueThreadInteractions.issueId, issueId));
      outcomes[verb] = [same.status, same.body.id === first.body.id, (await again(NONE)).status, (await again(["money"])).status, (await again()).status, saved];
    }
    const expected = [200, true, 409, 409, 409, [{ touches: ["money", "access"] }]];
    expect(outcomes).toEqual({ ask: expected, confirm: expected });
  }, 60_000);

  // --- his typed reply ---

  /** SP asks P on a card in their chat, in a turn that ends. */
  async function asksInChat(w: TouchesWorld, extra: Record<string, unknown> = {}, kind: "request_confirmation" | "request_checkbox_confirmation" = "request_confirmation", chat = w.chat) {
    const asking = await turn(w);
    const res = await request(asking.http).post(`/api/issues/${chat}/interactions`).send({ kind, payload: { ...KINDS[kind].payload, supersedeOnUserComment: false }, title: "Shall I pay this?",
      touches: ["money"], ...extra });
    expect(res.status, res.text).toBe(201);
    await asking.over();
    return itemOf(kind, chat, res.body.id);
  }
  const record = (http: ReturnType<typeof app>, item: Item, commentId: string) => request(http).post(`${item.path}/resolve-from-comment`)
    .send({ commentId, decision: "accept", ...(item.kind === "request_checkbox_confirmation" ? { selectedOptionIds: ["one"] } : {}) });
  /** The outcome of recording a reply: the status, whether the refusal has the agent tell him, whether it names anybody, and the card. */
  async function recorded(w: TouchesWorld, http: ReturnType<typeof app>, item: Item, commentId: string) {
    const res = await record(http, item, commentId);
    const said = String(res.body.error ?? "");
    return { status: res.status, told: said.includes(OPEN), names: /Pat|Kim|assistant|support|key/i.test(said), card: (await row(item)).status };
  }
  const SERVED = { status: 200, told: false, names: false, card: "accepted" };
  const TOLD = { told: true, names: false, card: "pending" };

  it("RE1: his reply in the chat, from his own session, counts on a marked card asked without a policy, with anyone, with human_only or addressed to him, for both kinds", async () => {
    const outcomes: Record<string, unknown> = {};
    for (const kind of ["request_confirmation", "request_checkbox_confirmation"] as const) {
      for (const [name, extra] of [["no policy", {}], ["anyone", { resolverPolicy: "anyone" }], ["human_only", { resolverPolicy: "human_only" }]] as const) {
        const w = await world();
        const item = await asksInChat(w, extra, kind);
        const sp = await turn(w);
        outcomes[`${kind}, ${name}`] = await recorded(w, sp.http, item, sp.said);
        // Without a reply the asker may not accept it.
        const own = await asksInChat(w, extra, kind);
        expect((await answer((await turn(w)).http, own)).status).toBe(403);
      }
    }
    const w = await world();
    const addressed = await asksInChat(w, { addresseeUserId: w.P });
    const sp = await turn(w);
    outcomes["addressed to him"] = await recorded(w, sp.http, addressed, sp.said);
    expect(outcomes).toEqual(Object.fromEntries(Object.keys(outcomes).map(name => [name, SERVED])));
    const saved = await row(addressed);
    expect(saved).toMatchObject({ resolved_by_agent_id: w.SP, resolution_source: "relayed_human_decision", result: { commentId: sp.said } });
  }, 180_000);

  it("RE2: a reply from another sign-in, by Slack, e-mail or a call, from before the card's last change or before the card does not count; he is told, without a word on who sent it", async () => {
    /** Changes the message that started SP's turn, or the card, into the case. */
    const cases: Record<string, (said: string, item: Item, w: TouchesWorld) => Promise<unknown>> = {
      "a connected assistant": said => ctx.db.update(issueComments).set({ senderCredential: "mcp_oauth" }).where(eq(issueComments.id, said)),
      "a limited key": said => ctx.db.update(issueComments).set({ senderCredential: "board_key_limited" }).where(eq(issueComments.id, said)),
      "a support login": said => ctx.db.update(issueComments).set({ senderCredential: "cloud_support" }).where(eq(issueComments.id, said)),
      "no record of the sign-in": said => ctx.db.update(issueComments).set({ senderCredential: null }).where(eq(issueComments.id, said)),
      ...Object.fromEntries(["slack", "email", "voice"].map(channel => [`by ${channel}`, (said: string) => ctx.db.update(issueComments)
        .set({ senderCredential: null, metadata: { version: 1, sections: [], sourceChannel: channel } as never }).where(eq(issueComments.id, said))])),
      "older than the card's last change": (_said, item) => ctx.db.update(issueThreadInteractions).set({ summary: "Pay twice as much.", updatedAt: sql`clock_timestamp()` }).where(eq(issueThreadInteractions.id, item.id)),
      "older than the card": (said, item) => ctx.db.update(issueComments).set({ createdAt: sql`(select created_at - interval '1 minute' from issue_thread_interactions where id = ${item.id}::uuid)` }).where(eq(issueComments.id, said)),
    };
    const outcomes: Record<string, unknown> = {};
    for (const [name, change] of Object.entries(cases)) {
      const w = await world();
      const item = await asksInChat(w);
      const sp = await turn(w);
      await change(sp.said, item, w);
      const { status, ...rest } = await recorded(w, sp.http, item, sp.said);
      outcomes[name] = [status >= 400 && status < 500, rest];
    }
    expect(outcomes).toEqual(Object.fromEntries(Object.keys(cases).map(name => [name, [true, TOLD]])));
  }, 180_000);

  it("RE3: on an ordinary task he decides on the card, and is told so", async () => {
    const w = await world();
    const issueId = await task(w);
    const x = { task: issueId, ...await atWork(w, w.X, issueId) };
    await ctx.db.update(issues).set({ executionRunId: x.runId }).where(eq(issues.id, issueId));
    const { res } = await asks(w, "request_confirmation", { touches: ["money"], resolverPolicy: "human_only", payload: { ...KINDS.request_confirmation.payload, supersedeOnUserComment: false } }, x);
    const item = itemOf("request_confirmation", issueId, res.body.id);
    const reply = await request(app(w.asP)).post(`/api/issues/${issueId}/comments`).send({ body: "Yes, pay it." });
    expect(reply.status, reply.text).toBe(201);
    expect(await recorded(w, x.http, item, reply.body.id)).toEqual({ status: 403, ...TOLD });
    // The same card without the mark takes his reply, as before.
    const unmarked = await asks(w, "request_confirmation", { resolverPolicy: "human_only", payload: { ...KINDS.request_confirmation.payload, supersedeOnUserComment: false } }, x);
    const second = await request(app(w.asP)).post(`/api/issues/${issueId}/comments`).send({ body: "Yes, this one too." });
    expect((await record(x.http, itemOf("request_confirmation", issueId, unmarked.res.body.id), second.body.id)).status).toBe(200);
  }, 60_000);

  it("RE4: only the agent that asked records it; own_click_required, not_creator and an org whose rule is people only keep it on the card", async () => {
    const outcomes: Record<string, unknown> = {};
    const governed = async (rule: Record<string, unknown>) => {
      const w = await world();
      await ctx.db.update(companies).set({ interactionResolverGovernance: { request_confirmation: rule } as never }).where(eq(companies.id, w.companyId));
      return w;
    };
    const tries: Record<string, [() => Promise<TouchesWorld>, Record<string, unknown>]> = {
      "own_click_required": [() => world(), { ownClickRequired: true }],
      "not_creator": [() => world(), { resolverPolicy: "not_creator" }],
      "the org's cap": [() => governed({ cap: "human_only" }), {}],
      "the org's default": [() => governed({ defaultPolicy: "human_only" }), {}],
    };
    for (const [name, [make, extra]] of Object.entries(tries)) {
      const w = await make();
      const item = await asksInChat(w, extra);
      const sp = await turn(w);
      outcomes[name] = await recorded(w, sp.http, item, sp.said);
    }
    // X's card in the chat, recorded by SP.
    const w = await world();
    const x = await atWork(w, w.X, w.chat);
    const [foreign] = await ctx.db.insert(issueThreadInteractions).values({ companyId: w.companyId, issueId: w.chat, kind: "request_confirmation", status: "pending", continuationPolicy: "none",
      createdByAgentId: w.X, sourceRunId: x.runId, requestedResolverPolicy: "anyone", effectiveResolverPolicy: "human_only", title: "Pay?", payload: KINDS.request_confirmation.payload, touches: ["money"] } as never).returning();
    const sp = await turn(w);
    outcomes["another agent"] = await recorded(w, sp.http, itemOf("request_confirmation", w.chat, foreign!.id), sp.said);
    expect(outcomes).toEqual(Object.fromEntries(Object.keys(outcomes).map(name => [name, { status: 403, ...TOLD }])));
  }, 120_000);

  it("RE5: he writes yes and then thanks: the yes is refused, the agent reads the newer message, and tells him if that decides nothing either", async () => {
    const w = await world();
    const item = await asksInChat(w);
    const sp = await turn(w);
    await message(w, { body: "Thanks!" });
    const res = await record(sp.http, item, sp.said);
    expect([res.status, await open(item)]).toEqual([409, true]);
    expect(res.body.error).toMatch(/newer/i);
    expect(res.body.error).toContain(OPEN);
    expect(res.body.error).toMatch(/if .*does not decide/i);
    // On a card without a mark the refusal stays as it was.
    const plainCard = await asksInChat(w, { touches: undefined, resolverPolicy: "human_only" });
    const next = await turn(w);
    await message(w, { body: "Thanks!" });
    expect((await record(next.http, plainCard, next.said)).body.error).toBe("A newer user message must be considered before resolving this confirmation");
  }, 60_000);

  it("RE6: the same record sent twice gives its first result again, also when he pressed Stop in between", async () => {
    const w = await world();
    const item = await asksInChat(w);
    const sp = await turn(w);
    const first = await record(sp.http, item, sp.said);
    expect([first.status, first.body.deduplicated]).toEqual([200, false]);
    // What a Stop does first: it ends the marks of the turn's messages.
    await beforeTurnStops(ctx.db, w.companyId, [sp.runId]);
    const again = await record(sp.http, item, sp.said);
    expect([again.status, again.body.deduplicated, again.body.interaction.status]).toEqual([200, true, "accepted"]);
    // On a card that is still open, a stopped turn's message decides nothing.
    const other = await asksInChat(w);
    const next = await turn(w);
    await beforeTurnStops(ctx.db, w.companyId, [next.runId]);
    expect(await recorded(w, next.http, other, next.said)).toEqual({ status: 403, ...TOLD });
  }, 60_000);

  it("RE7: what the tool tells an agent: name another agent if one may decide, and tell the person when a typed yes did not count", async () => {
    const { PaperclipRunnerToolAuthority } = await import("../services/native-runtime/paperclip-runner-tool-authority.js");
    const ids = { companyId: randomUUID(), agentId: randomUUID(), issueId: randomUUID(), runId: randomUUID() };
    for (const runProvider of ["pi_rpc", "codex"]) {
      const tool = new PaperclipRunnerToolAuthority(ctx.db, { ...ids, runProvider }).definitions().find(({ name }) => name === "request_human_input") as { description: string };
      expect(tool.description).toContain(OPEN);
      expect(tool.description).toContain("If another agent may decide this, name that agent");
      expect(tool.description).toContain("addresseeAgentId");
      expect(codeOf({ body: {} })).toBeNull();
    }
  }, 30_000);

  it("RE8: on a marked card addressed to him the refusal names nobody, in its text or beside it, whatever keeps the decision on the card", async () => {
    const governed = async (rule: Record<string, unknown>) => {
      const w = await world();
      await ctx.db.update(companies).set({ interactionResolverGovernance: { request_confirmation: rule } as never }).where(eq(companies.id, w.companyId));
      return w;
    };
    const tries: Record<string, [() => Promise<TouchesWorld>, Record<string, unknown>]> = {
      "not_creator": [() => world(), { resolverPolicy: "not_creator" }],
      "own_click_required": [() => world(), { ownClickRequired: true }],
      "the org's cap": [() => governed({ cap: "human_only" }), {}],
      "the org's default": [() => governed({ defaultPolicy: "human_only" }), {}],
      "the org's cap, without a mark": [() => governed({ cap: "human_only" }), { touches: undefined }],
    };
    const outcomes: Record<string, unknown> = {};
    for (const [name, [make, extra]] of Object.entries(tries)) {
      const w = await make();
      const item = await asksInChat(w, { addresseeUserId: w.P, ...extra });
      const sp = await turn(w);
      const res = await record(sp.http, item, sp.said);
      outcomes[name] = { status: res.status, told: String(res.body.error ?? "").includes(OPEN), names: /Pat|Kim/.test(res.text), card: (await row(item)).status };
    }
    // Without the mark the refusal says whom the card waits for, as before.
    const AS_BEFORE = { status: 403, told: false, names: true, card: "pending" };
    expect(outcomes).toEqual(Object.fromEntries(Object.keys(tries).map(name => [name, name.endsWith("without a mark") ? AS_BEFORE : { status: 403, ...TOLD }])));
  }, 120_000);
});
