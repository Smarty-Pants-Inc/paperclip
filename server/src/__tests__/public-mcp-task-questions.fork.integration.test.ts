// test-budget:allow-standalone-db: exercise the real server over HTTP with a real assistant connection, session and agent run.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { authUsers, companyMemberships, instanceUserRoles, issues, issueThreadInteractions, mcpOauthClients, mcpOauthGrants, mcpOauthTokens } from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

// Fork: a person's assistant on another server sees the question cards that wait for that person, and their answers, and can't answer them.
const ORIGIN = "https://questions.example.test";
type Card = { id: string; kind: string; status: string; title?: string | null; resolvedByUserId?: string | null; asked?: any; answer?: any };

describe.skipIf(!recoveryPostgresSupport.supported)("question cards over an assistant connection", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let f: Awaited<ReturnType<typeof server.fixture>>;
  let ada: Record<string, string>, agent: Record<string, string>, token: string;
  const adaId = randomUUID(), benId = randomUUID(), ivyId = randomUUID();
  const oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true, authPublicBaseUrl: ORIGIN });
    f = await server.fixture({ disableWakeOnDemand: true });
    for (const [id, name] of [[adaId, "Ada"], [benId, "Ben"], [ivyId, "Ivy"]] as const) {
      await server.db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await server.db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: id, membershipRole: "operator", status: "active" });
    }
    ada = { cookie: await server.humanSession(adaId), origin: server.apiUrl };
    agent = { authorization: `Bearer ${createLocalAgentJwt(f.agentId, f.companyId, "paperclip_runner", f.runId)!}`, "x-paperclip-run-id": f.runId };
    // The call is off until an administrator of the server turns it on.
    await server.db.insert(instanceUserRoles).values({ userId: ivyId, role: "instance_admin" });
    const turnedOn = await fetch(`${server.apiUrl}/api/instance/settings/experimental`, { method: "PATCH", body: JSON.stringify({ enableAssistantQuestionCards: true }),
      headers: { cookie: await server.humanSession(ivyId), origin: server.apiUrl, "content-type": "application/json" } });
    expect(turnedOn.status, await turnedOn.text()).toBe(200);
    // Ada's assistant connection with reading alone, as its consent page leaves it.
    token = await connect(["paperclip:read"]);
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET; else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret;
  });

  async function connect(scopes: string[]) {
    const clientId = `client-${randomUUID()}`, value = `pcmcp_at_${randomBytes(32).toString("base64url")}`;
    await server.db.insert(mcpOauthClients).values({ id: clientId, name: "Assistant", redirectUris: ["https://assistant.example.test/callback"] });
    const [grant] = await server.db.insert(mcpOauthGrants).values({ companyId: f.companyId, userId: adaId, clientId, resource: `${ORIGIN}/mcp/paperclip`, purpose: "personal", scopes }).returning();
    await server.db.insert(mcpOauthTokens).values({ grantId: grant!.id, tokenHash: createHash("sha256").update(value).digest("hex"), kind: "access", expiresAt: new Date(Date.now() + 3_600_000) });
    return value;
  }
  async function call(who: Record<string, string>, path: string, body?: unknown) {
    const response = await fetch(`${server.apiUrl}${path}`, { method: body === undefined ? "GET" : "POST",
      headers: { ...who, ...(body === undefined ? {} : { "content-type": "application/json" }) }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const text = await response.text();
    return { status: response.status, text, json: text ? JSON.parse(text) : null };
  }
  async function rpc(method: string, params: Record<string, unknown>, bearer = token) {
    return (await call({ authorization: `Bearer ${bearer}`, accept: "application/json, text/event-stream" }, "/mcp/paperclip", { jsonrpc: "2.0", id: 1, method, params })).json.result;
  }
  const read = (args: Record<string, unknown> = {}, bearer = token) =>
    rpc("tools/call", { name: "paperclip_list_task_questions", arguments: { companyId: f.companyId, taskId: f.issueId, ...args } }, bearer);
  const cards = async (args: Record<string, unknown> = {}) => (await read(args)).structuredContent.questions as Card[];
  async function ask(body: Record<string, unknown>) {
    const made = await call(agent, `/api/issues/${f.issueId}/interactions`, body);
    expect(made.status, made.text).toBe(201);
    return made.json.id as string;
  }
  const question = (title: string, prompt: string) => ask({ kind: "ask_user_questions", title, continuationPolicy: "none", addresseeUserId: adaId, payload: { version: 1, questions: [
    { id: "post", prompt, selectionMode: "single", required: true, options: [{ id: "yes", label: "Post it" }, { id: "no", label: "Don't post it", description: "Nothing goes out." }] }] } });

  it("shows an open card as waiting and an answered card with the person's answer, and answers nothing itself", async () => {
    const answered = await question("The post", "May this post go out?");
    expect(await cards()).toMatchObject([{ id: answered, status: "pending", answer: null }]);
    const reply = await call(ada, `/api/issues/${f.issueId}/interactions/${answered}/respond`, { answers: [{ questionId: "post", optionIds: ["yes"], otherText: null }] });
    expect(reply.status, reply.text).toBe(200);
    const open = await question("The page", "May this page go live?");

    const listed = (await rpc("tools/list", {})).tools.find((tool: { name: string }) => tool.name === "paperclip_list_task_questions");
    expect(listed?.annotations).toMatchObject({ readOnlyHint: true, destructiveHint: false });

    const all = await cards();
    expect(all.map((card) => card.id)).toEqual([open, answered]);
    expect(all[0]).toMatchObject({ kind: "ask_user_questions", status: "pending", title: "The page", answer: null,
      asked: { questions: [{ id: "post", prompt: "May this page go live?", options: [{ id: "yes", label: "Post it" }, { id: "no", label: "Don't post it", description: "Nothing goes out." }] }] } });
    expect(all[1]).toMatchObject({ status: "answered", title: "The post", resolvedByUserId: adaId, answer: { answers: [{ questionId: "post", optionIds: ["yes"] }] } });
    expect((await cards({ status: "pending" })).map((card) => card.id)).toEqual([open]);
    expect((await cards({ status: "resolved" })).map((card) => card.id)).toEqual([answered]);
    expect((await read({ limit: 1 })).structuredContent).toMatchObject({ total: 2, questions: [{ id: open }] });
    // The general call reaches the same card list, and reading it changed nothing: the open card still waits for Ada.
    const general = await rpc("tools/call", { name: "paperclip_call_api", arguments: { companyId: f.companyId, operationId: "paperclip_list_task_questions", arguments: { companyId: f.companyId, taskId: f.issueId, limit: 30 } } });
    expect(general.structuredContent.questions).toEqual(all);
    const stored = await call(ada, `/api/issues/${f.issueId}/interactions`);
    expect(stored.json.find((card: Card) => card.id === open)).toMatchObject({ status: "pending" });
  }, 60_000);

  it("shows a declined confirmation with its reason, and never the details of a card that holds a tool call", async () => {
    const plain = await ask({ kind: "request_confirmation", title: "Publish", continuationPolicy: "none", addresseeUserId: adaId,
      payload: { version: 1, prompt: "Publish the notes?", detailsMarkdown: "Version 3 of the notes.", acceptLabel: "Publish", rejectLabel: "Not yet", allowDeclineReason: true } });
    const declined = await call(ada, `/api/issues/${f.issueId}/interactions/${plain}/reject`, { reason: "Fix the second table first." });
    expect(declined.status, declined.text).toBe(200);
    const hidden = `argument ${randomUUID()}`, held = randomUUID();
    await server.db.insert(issueThreadInteractions).values({ id: held, companyId: f.companyId, issueId: f.issueId, kind: "request_confirmation", status: "pending", continuationPolicy: "none",
      title: "Approve a tool call", addresseeUserId: adaId, createdByAgentId: f.agentId, payload: { version: 1, prompt: "Let the agent send this?", detailsMarkdown: hidden,
        toolAction: { version: 1, actionRequestId: randomUUID(), invocationId: randomUUID(), toolName: "send", toolDisplayName: "Send", connectionId: null, applicationId: null, appDisplayName: null,
          risk: "write", previewMarkdown: hidden, argumentsSummaryJson: JSON.stringify({ hidden }), argumentsHash: "0", expiresAt: null } } });
    const response = await read();
    const all = response.structuredContent.questions as Card[];
    expect(all.find((card) => card.id === plain)).toMatchObject({ status: "rejected", resolvedByUserId: adaId,
      asked: { prompt: "Publish the notes?", detailsMarkdown: "Version 3 of the notes." }, answer: { outcome: "rejected", reason: "Fix the second table first." } });
    expect(all.find((card) => card.id === held)).toMatchObject({ status: "pending", asked: { prompt: "Let the agent send this?" }, answer: null });
    expect(JSON.stringify(response)).not.toContain(hidden);
  }, 60_000);

  it("keeps another person's private task and another company out of reach", async () => {
    const words = `Only for Ben ${randomUUID()}`, privateTask = randomUUID();
    await server.db.insert(issues).values({ id: privateTask, companyId: f.companyId, issueNumber: 90, identifier: `Q-${randomUUID().slice(0, 8)}`, title: "Ben's private task", status: "in_progress",
      visibility: "private", privacyRootIssueId: privateTask, responsibleUserId: benId, createdByUserId: benId });
    await server.db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: privateTask, kind: "ask_user_questions", status: "pending", continuationPolicy: "none", title: words, createdByUserId: benId,
      payload: { version: 1, questions: [{ id: "q", prompt: words, selectionMode: "single", required: true, options: [{ id: "a", label: "A" }] }] } });
    expect((await read()).isError ?? false).toBe(false);
    for (const args of [{ taskId: privateTask }, { companyId: f.foreignCompanyId }]) {
      const refused = await read(args);
      expect(refused.isError).toBe(true);
      expect(JSON.stringify(refused)).not.toContain(words);
    }
  }, 60_000);
});
