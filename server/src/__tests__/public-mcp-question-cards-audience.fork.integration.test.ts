// test-budget:allow-standalone-db: exercise the real server over HTTP with a real assistant connection, session and agent run.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { authUsers, companies, companyMemberships, instanceUserRoles, issueAccessGrants, issues, issueThreadInteractions, mcpOauthClients, mcpOauthGrants, mcpOauthTokens } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

const ORIGIN = "https://questions.example.test", TOOL = "paperclip_list_task_questions", SWITCH = "enableAssistantQuestionCards";
type Card = { id: string; status: string; answer?: any };
/** An assistant must not take an empty list for "nothing waits". The call says so in its description, whatever the task. */
const SAYS = /card that names nobody is neither listed nor counted, so an empty list doesn't mean that nothing waits for this person/;

describe.skipIf(!recoveryPostgresSupport.supported)("whose question cards an assistant connection reads", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let f: Awaited<ReturnType<typeof server.fixture>>;
  let ada: Record<string, string>, ben: Record<string, string>, ivy: Record<string, string>, agent: Record<string, string>, token: string;
  const adaId = randomUUID(), benId = randomUUID(), ivyId = randomUUID(), oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  let number = 200;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true, authPublicBaseUrl: ORIGIN });
    f = await server.fixture({ disableWakeOnDemand: true });
    for (const [id, name] of [[adaId, "Ada"], [benId, "Ben"], [ivyId, "Ivy"]] as const) {
      await server.db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await server.db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: id, membershipRole: "operator", status: "active" });
    }
    await server.db.insert(instanceUserRoles).values({ userId: ivyId, role: "instance_admin" });
    ada = { cookie: await server.humanSession(adaId), origin: server.apiUrl };
    ben = { cookie: await server.humanSession(benId), origin: server.apiUrl };
    ivy = { cookie: await server.humanSession(ivyId), origin: server.apiUrl };
    agent = { authorization: `Bearer ${createLocalAgentJwt(f.agentId, f.companyId, "paperclip_runner", f.runId)!}`, "x-paperclip-run-id": f.runId };
    const clientId = `client-${randomUUID()}`; token = `pcmcp_at_${randomBytes(32).toString("base64url")}`;
    await server.db.insert(mcpOauthClients).values({ id: clientId, name: "Assistant", redirectUris: ["https://assistant.example.test/callback"] });
    const [grant] = await server.db.insert(mcpOauthGrants).values({ companyId: f.companyId, userId: adaId, clientId, resource: `${ORIGIN}/mcp/paperclip`, purpose: "personal", scopes: ["paperclip:read"] }).returning();
    await server.db.insert(mcpOauthTokens).values({ grantId: grant!.id, tokenHash: createHash("sha256").update(token).digest("hex"), kind: "access", expiresAt: new Date(Date.now() + 3_600_000) });
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET; else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret;
  });

  /** One setting for the whole server, off by default, turned on by an administrator of the server. */
  const turn = (who: Record<string, string>, on: boolean) => call(who, "/api/instance/settings/experimental", { [SWITCH]: on }, "PATCH");
  const turnOn = () => turn(ivy, true);
  async function call(who: Record<string, string>, path: string, body?: unknown, method = body === undefined ? "GET" : "POST") {
    const response = await fetch(`${server.apiUrl}${path}`, { method,
      headers: { ...who, ...(body === undefined ? {} : { "content-type": "application/json" }) }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const text = await response.text();
    return { status: response.status, text, json: text ? JSON.parse(text) : null };
  }
  const rpc = async (method: string, params: Record<string, unknown>) =>
    (await call({ authorization: `Bearer ${token}`, accept: "application/json, text/event-stream" }, "/mcp/paperclip", { jsonrpc: "2.0", id: 1, method, params })).json.result;
  const read = (taskId: string, args: Record<string, unknown> = {}) => rpc("tools/call", { name: TOOL, arguments: { companyId: f.companyId, taskId, ...args } });
  const cards = async (taskId: string, args: Record<string, unknown> = {}) => ((await read(taskId, args)).structuredContent?.questions ?? []) as Card[];
  /** An open task that everybody in the organization can read. */
  async function task(values: Partial<typeof issues.$inferInsert> = {}) {
    const id = values.id ?? randomUUID(); number += 1;
    await server.db.insert(issues).values({ id, companyId: f.companyId, issueNumber: number, identifier: `T-${randomUUID().slice(0, 8)}`, title: "Open task", status: "in_progress", ...values });
    return id;
  }
  const chats = new Map<string, Promise<string>>();
  /** This person's chat with the agent. The server keeps one for each pair. */
  const chatOf = (userId: string) => {
    const chat = chats.get(userId) ?? task({ title: "Chat", assigneeAgentId: f.agentId, conversationAgentId: f.agentId, conversationUserId: userId, conversationState: "active", originKind: "agent_conversation" });
    chats.set(userId, chat);
    return chat;
  };
  async function card(issueId: string, title: string, addresseeUserId: string | null) {
    const id = randomUUID();
    await server.db.insert(issueThreadInteractions).values({ id, companyId: f.companyId, issueId, kind: "ask_user_questions", status: "pending", continuationPolicy: "none", title, addresseeUserId, createdByAgentId: f.agentId,
      payload: { version: 1, questions: [{ id: "q", prompt: title, selectionMode: "single", required: true, options: [{ id: "a", label: "A" }] }] } });
    return id;
  }
  async function ask(body: Record<string, unknown>) {
    const made = await call(agent, `/api/issues/${f.issueId}/interactions`, body);
    expect(made.status, made.text).toBe(201);
    return made.json.id as string;
  }

  const nothing = async (taskId: string, words: string) => {
    const got = await read(taskId);
    expect.soft(got.structuredContent?.total).toBe(0);
    expect.soft(JSON.stringify(got)).not.toContain(words);
  };

  // This case comes first: nothing has turned the call on yet.
  it("1. a server where no administrator has turned it on neither offers nor runs the call", async () => {
    const mine = await card(await task(), "For Ada", adaId);
    const offered = (await rpc("tools/list", {})).tools.map((tool: { name: string }) => tool.name);
    expect.soft(offered).not.toContain(TOOL);
    expect.soft(JSON.stringify(await rpc("tools/call", { name: "paperclip_search_api", arguments: { companyId: f.companyId, query: "questions" } }))).not.toContain(TOOL);
    const [row] = await server.db.select().from(issueThreadInteractions);
    expect.soft(JSON.stringify(await read(row!.issueId))).not.toContain(mine);
    // An ordinary member can't turn it on. The server's administrator can, and can turn it off again.
    expect.soft((await turn(ada, true)).status).toBe(403);
    expect.soft((await turnOn()).json?.[SWITCH]).toBe(true);
    const listed = (await rpc("tools/list", {})).tools.find((tool: { name: string }) => tool.name === TOOL);
    expect.soft(listed?.annotations).toMatchObject({ readOnlyHint: true });
    expect.soft(listed?.description).toMatch(SAYS);
    expect.soft((await turn(ivy, false)).json?.[SWITCH]).toBe(false);
    expect.soft(JSON.stringify(await read(row!.issueId))).not.toContain(mine);
  }, 60_000);

  it("2. on a task that both can read, Ada's assistant gets the card for Ada and nothing of the card for Ben", async () => {
    await turnOn();
    const shared = await task();
    const mine = await card(shared, "For Ada", adaId), words = `For Ben ${randomUUID()}`;
    await card(shared, words, benId);
    const answer = await read(shared);
    expect.soft(((answer.structuredContent?.questions ?? []) as Card[]).map((c) => c.id)).toEqual([mine]);
    expect.soft(answer.structuredContent?.total).toBe(1);
    expect.soft(JSON.stringify(answer)).not.toContain(words);
  }, 60_000);

  it("3. a question that Ada set aside no longer counts as waiting", async () => {
    await turnOn();
    const id = await ask({ kind: "ask_user_questions", title: "Set aside", continuationPolicy: "none", addresseeUserId: adaId,
      payload: { version: 1, questions: [{ id: "q", prompt: "Which one?", selectionMode: "single", required: true, options: [{ id: "a", label: "A" }] }] } });
    expect((await cards(f.issueId, { status: "pending" })).map((c) => c.id)).toContain(id);
    const done = await call(ada, `/api/issues/${f.issueId}/interactions/${id}/dismiss`, {});
    expect(done.status, done.text).toBe(200);
    expect.soft((await cards(f.issueId, { status: "pending" })).map((c) => c.id)).not.toContain(id);
    expect.soft((await cards(f.issueId)).map((c) => c.id)).toContain(id);
  }, 60_000);

  it("4. a decision on one of two items shows before the second is made", async () => {
    await turnOn();
    const id = await ask({ kind: "request_item_verdicts", title: "Two items", continuationPolicy: "none", addresseeUserId: adaId,
      payload: { version: 1, prompt: "Approve each?", items: [{ id: "one", label: "One" }, { id: "two", label: "Two" }] } });
    const sent = await call(ada, `/api/issues/${f.issueId}/interactions/${id}/verdicts`, { verdicts: [{ id: "one", verdict: "approve" }] });
    expect(sent.status, sent.text).toBe(200);
    const shown = (await cards(f.issueId)).find((c) => c.id === id);
    expect.soft(shown).toMatchObject({ status: "pending" });
    expect.soft(shown?.answer?.items).toMatchObject([{ id: "one", verdict: "approve" }]);
  }, 60_000);

  const inbox = async (who: Record<string, string>) => {
    const feed = await call(who, `/api/companies/${f.companyId}/attention?view=mine`);
    expect(feed.status, feed.text.slice(0, 300)).toBe(200);
    return feed.text;
  };

  // What somebody else answered isn't Ada's answer.
  it("5. when Ben answers a card that names Ada, her assistant doesn't get Ben's answer", async () => {
    await turnOn();
    const hers = await task({ createdByUserId: adaId }), named = await card(hers, "For Ada", adaId);
    const reply = await call(ben, `/api/issues/${hers}/interactions/${named}/respond`, { answers: [{ questionId: "q", optionIds: ["a"], otherText: null }] });
    const [shown] = await cards(hers);
    // The server may refuse Ben. If it takes his answer, that answer stays out, and so does how it ended.
    expect.soft({ reply: reply.status, id: shown?.id, answer: shown?.answer ?? null }).toEqual({ reply: reply.status, id: named, answer: null });
    expect.soft(["pending", "resolved"]).toContain(shown?.status);
  }, 60_000);

  // Ada decides for the whole organization here, so the server's own rule puts every one of these cards in her Inbox or lets her open it.
  it("6. an open card that names nobody never shows and is never counted, whoever's Inbox it is in", async () => {
    await turnOn();
    await server.db.update(companies).set({ defaultDecisionOwnerUserId: adaId }).where(eq(companies.id, f.companyId));
    try {
      const shared = randomUUID();
      const places = {
        "Ada's own task": await task({ createdByUserId: adaId }),
        "Ben's task": await task({ createdByUserId: benId }),
        "nobody's task": await task(),
        "Ada's own chat": await chatOf(adaId),
        "a task from an outside chat": await task({ originKind: "chat_channel", createdByUserId: adaId, responsibleUserId: adaId }),
        "Ben's private task, shared with Ada": await task({ id: shared, visibility: "private", privacyRootIssueId: shared, responsibleUserId: benId, createdByAgentId: f.agentId }),
      };
      await server.db.insert(issueAccessGrants).values({ issueId: shared, subjectType: "user", subjectId: adaId, source: "explicit", grantedByUserId: benId });
      for (const [place, taskId] of Object.entries(places)) { const words = `${place} ${randomUUID()}`; await card(taskId, words, null); await nothing(taskId, words); }
      const feed = await inbox(ada);
      expect(feed).toContain("Ada's own task"); expect(feed).toContain("nobody's task"); // The server's rule alone would show them.
      // Beside a card that names her, it leaves no trace either.
      const named = await card(places["Ada's own task"], "For Ada", adaId), got = await read(places["Ada's own task"]);
      expect.soft(got.structuredContent?.total).toBe(1);
      expect.soft(got.structuredContent?.questions.map((c: Card) => c.id)).toEqual([named]);
    } finally { await server.db.update(companies).set({ defaultDecisionOwnerUserId: null }).where(eq(companies.id, f.companyId)); }
  }, 60_000);
});
