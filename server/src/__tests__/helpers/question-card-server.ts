import { createHash, randomBytes, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect } from "vitest";
import { authUsers, companies, companyMemberships, heartbeatRuns, instanceUserRoles, issues, mcpOauthClients, mcpOauthGrants, mcpOauthTokens } from "@paperclipai/db";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { startRunnerApiTestServer } from "./runner-api-server.js";

const ORIGIN = "https://questions.example.test", TOOL = "paperclip_list_task_questions";
type Headers = Record<string, string>;
type Shown = { id: string; title: string; status: string; waiting: boolean; answer?: any };

/**
 * Ada, Ben and Ivy on a real server. Ada decides for the organization, and Ivy administers the server. Everything goes over HTTP:
 * each person signs in, an agent acts with the token of a run, and Ada's assistant reads through her connection.
 */
export async function questionCardServer() {
  const oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
  const server = await startRunnerApiTestServer({ humanSessions: true, authPublicBaseUrl: ORIGIN }), { db } = server;
  const { companyId, agentId } = await server.fixture({ disableWakeOnDemand: true });
  const adaId = randomUUID(), benId = randomUUID(), ivyId = randomUUID();
  for (const [id, name] of [[adaId, "Ada"], [benId, "Ben"], [ivyId, "Ivy"]] as const) {
    await db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, membershipRole: id === ivyId ? "owner" : "operator", status: "active" });
  }
  await db.insert(instanceUserRoles).values({ userId: ivyId, role: "instance_admin" });
  await db.update(companies).set({ defaultDecisionOwnerUserId: adaId }).where(eq(companies.id, companyId));
  const signedIn = async (id: string) => ({ cookie: await server.humanSession(id), origin: server.apiUrl });
  const ada = await signedIn(adaId), ben = await signedIn(benId), ivy = await signedIn(ivyId);

  /** Ada's assistant connection, which may only read. */
  const clientId = `client-${randomUUID()}`, token = `pcmcp_at_${randomBytes(32).toString("base64url")}`;
  await db.insert(mcpOauthClients).values({ id: clientId, name: "Assistant", redirectUris: ["https://assistant.example.test/callback"] });
  const [grant] = await db.insert(mcpOauthGrants).values({ companyId, userId: adaId, clientId, resource: `${ORIGIN}/mcp/paperclip`, purpose: "personal", scopes: ["paperclip:read"] }).returning();
  await db.insert(mcpOauthTokens).values({ grantId: grant!.id, tokenHash: createHash("sha256").update(token).digest("hex"), kind: "access", expiresAt: new Date(Date.now() + 3_600_000) });

  /** One step over HTTP. It has to work. */
  async function done(who: Headers, path: string, body?: unknown, method = body === undefined ? "GET" : "POST") {
    const response = await fetch(`${server.apiUrl}${path}`, { method,
      headers: { ...who, ...(body === undefined ? {} : { "content-type": "application/json" }) }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    const text = await response.text();
    expect(response.status, `${path} ${text.slice(0, 500)}`).toBeLessThan(300);
    return text ? JSON.parse(text) : null;
  }
  /** Runs a call of Ada's connection. */
  const runCall = async (name: string, args: Record<string, unknown>) => (await done({ authorization: `Bearer ${token}`, accept: "application/json, text/event-stream" }, "/mcp/paperclip",
    { jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: { companyId, ...args } } })).result;
  const turn = (on: boolean) => done(ivy, "/api/instance/settings/experimental", { enableAssistantQuestionCards: on }, "PATCH");
  await turn(true);

  return {
    db, companyId, agentId, adaId, benId, ada, ben, ivy, done, runCall, turn, TOOL,
    /** An agent at work on this task: a run is under way, and the agent acts with the run's own token. */
    async agentOn(taskId: string, who = agentId): Promise<Headers> {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: who, status: "running", invocationSource: "assignment", contextSnapshot: { issueId: taskId } });
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, taskId));
      return { authorization: `Bearer ${createLocalAgentJwt(who, companyId, "paperclip_runner", runId)!}`, "x-paperclip-run-id": runId };
    },
    task: async (who: Headers, body: Record<string, unknown>) => (await done(who, `/api/companies/${companyId}/issues`, { status: "todo", assigneeAgentId: agentId, ...body })).id as string,
    /** A card that an agent puts up. It names nobody unless `more` does. */
    question: async (agent: Headers, taskId: string, title: string, more: Record<string, unknown> = {}) => (await done(agent, `/api/issues/${taskId}/interactions`, {
      kind: "ask_user_questions", title, continuationPolicy: "none", ...more,
      payload: { version: 1, questions: [{ id: "q", prompt: title, selectionMode: "single", required: true, options: [{ id: "a", label: "A" }] }] } })).id as string,
    confirmation: async (agent: Headers, taskId: string, title: string, more: Record<string, unknown> = {}) => (await done(agent, `/api/issues/${taskId}/interactions`, {
      kind: "request_confirmation", title, continuationPolicy: "none", ...more, payload: { version: 1, prompt: title, detailsMarkdown: title } })).id as string,
    /** What Ada's assistant gets for one task: the count, the cards, and the whole answer as text. */
    async read(taskId: string, args: Record<string, unknown> = {}) {
      const result = await runCall(TOOL, { taskId, ...args });
      expect(result.isError ?? false, JSON.stringify(result)).toBe(false);
      return { total: result.structuredContent.total as number, cards: result.structuredContent.questions as Shown[], text: JSON.stringify(result) };
    },
    async close() { await server.close(); if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET; else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret; },
  };
}
