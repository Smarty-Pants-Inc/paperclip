// Everyone who may act for a person, or as one, without that person's own sign-in on this server. All of them are real here:
// made by the product or with its own functions, and accepted by the running server for what they are meant for.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { agentApiKeys, boardApiKeys, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";

type Site = { origin: string; db: Db };
type Person = { site: Site; user: { id: string; email: string; name: string }; jar: Map<string, string> };
export type Answer = { status: number; body: { code?: string; error?: string } & Record<string, unknown> };
export type Caller = {
  /** Asks for something this caller may have, so a refusal elsewhere isn't a dead credential. */
  works: () => Promise<number>;
  /** The same request as the page's, with the person's own cookies, but from this caller. */
  act: (path: string, body?: object) => Promise<Answer>;
};

const sha256 = (text: string) => createHash("sha256").update(text).digest("hex");

/** An assistant that the person connected: registration, consent and code over HTTP, as a connected app does it. */
async function assistant({ site, jar }: Person, companyId: string) {
  const json = { "content-type": "application/json" }, redirect = "http://127.0.0.1:9/callback", resource = site.origin + "/mcp/paperclip";
  const registered = await fetch(site.origin + "/mcp/oauth/register", { method: "POST", headers: json,
    body: JSON.stringify({ client_name: "Test assistant", redirect_uris: [redirect] }) }).then(r => r.json());
  const verifier = randomBytes(32).toString("base64url");
  const asked = await fetch(site.origin + "/mcp/oauth/authorize?" + new URLSearchParams({ client_id: registered.client_id, redirect_uri: redirect, response_type: "code",
    resource, scope: "paperclip:read paperclip:write paperclip:configure", code_challenge: createHash("sha256").update(verifier).digest("base64url"), code_challenge_method: "S256" }), { redirect: "manual" });
  const consent = await fetch(site.origin + "/api/mcp/requests/" + asked.headers.get("location")!.split("/").at(-1) + "/consent", { method: "POST",
    headers: { ...json, origin: site.origin, cookie: [...jar].map(pair => pair.join("=")).join("; ") },
    body: JSON.stringify({ decision: "approve", companyId, allowWrites: true, allowConfiguration: true }) }).then(r => r.json());
  const { access_token: token } = await fetch(site.origin + "/mcp/oauth/token", { method: "POST", body: new URLSearchParams({ grant_type: "authorization_code",
    client_id: registered.client_id, redirect_uri: redirect, resource, code: new URL(consent.redirectUrl).searchParams.get("code")!, code_verifier: verifier }) }).then(r => r.json());
  const tool = async (name: string, args: object) => (await fetch(resource, { method: "POST",
    headers: { ...json, accept: "application/json, text/event-stream", authorization: "Bearer " + token },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } }) }).then(r => r.json())).result as { isError?: boolean; content: { text: string }[] };
  return { token: token as string, tool };
}

export async function callersFor(person: Person, { companyId, agentId }: { companyId: string; agentId: string }): Promise<Record<string, Caller>> {
  const { site, user } = person, { db } = site;
  const key = "key-" + randomUUID(), board = "board-" + randomUUID(), runId = randomUUID(), issueId = randomUUID();
  await db.insert(agentApiKeys).values({ agentId, companyId, name: "Test", keyHash: sha256(key), responsibleUserId: user.id });
  await db.insert(boardApiKeys).values({ userId: user.id, name: "Test", keyHash: sha256(board) });
  await db.insert(issues).values({ id: issueId, companyId, issueNumber: 2000, identifier: "ASK-" + issueId.slice(0, 8), title: "Ask", status: "in_progress",
    workMode: "standard", visibility: "open", assigneeAgentId: agentId, responsibleUserId: user.id });
  await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", responsibleUserId: user.id, invocationSource: "assignment",
    triggerDetail: "system", issueId, contextSnapshot: { issueId } });
  const run = createLocalAgentJwt(agentId, companyId, "process", runId, user.id);
  if (!run) throw Error("No run token");
  const connected = await assistant(person, companyId);

  async function send(headers: Record<string, string>, path: string, body?: object): Promise<Answer> {
    const answer = await fetch(site.origin + "/api/" + path, { method: body ? "POST" : "GET", body: body && JSON.stringify(body),
      headers: { origin: site.origin, "content-type": "application/json", cookie: [...person.jar].map(pair => pair.join("=")).join("; "), ...headers } });
    return { status: answer.status, body: await answer.json() };
  }
  const bearer = (token: string, own: string): Caller => ({
    works: async () => (await send({ authorization: "Bearer " + token }, own)).status,
    act: (path, body) => send({ authorization: "Bearer " + token }, path, body),
  });
  // A person who comes in through Cloud, and its staff. The server trusts these headers only with its own token.
  function cloud(more: Record<string, string>): Caller {
    const token = randomUUID(), names = ["PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN", "PAPERCLIP_CLOUD_STACK_ID"] as const, stack = "stack-" + randomUUID();
    const headers = { "x-paperclip-cloud-tenant-token": token, "x-paperclip-cloud-user-id": user.id, "x-paperclip-cloud-user-email": user.email,
      "x-paperclip-cloud-user-name": user.name, "x-paperclip-cloud-stack-id": stack, "x-paperclip-cloud-stack-role": "owner", ...more };
    const within = async <T>(work: () => Promise<T>) => {
      process.env[names[0]] = token;
      process.env[names[1]] = stack;
      try { return await work(); } finally { for (const name of names) delete process.env[name]; }
    };
    return { works: () => within(async () => (await send(headers, "companies")).status), act: (path, body) => within(() => send(headers, path, body)) };
  }
  return {
    "an agent's key": bearer(key, "agents/me"),
    "an agent's run": bearer(run, "agents/me"),
    "a board key": bearer(board, "companies"),
    "an assistant": {
      works: async () => (await connected.tool("paperclip_connection", {})).isError ? 403 : 200,
      // Its own way in has a fixed list of actions. Its token opens nothing else.
      async act(path, body) {
        const operationId = (body ? "POST" : "GET") + " /api/" + path;
        const said = await connected.tool("paperclip_call_api", { operationId, companyId, arguments: body ?? {} });
        if (!said.isError || said.content[0]!.text !== "Unknown Paperclip operation.") throw Error("The assistant got through: " + said.content[0]!.text);
        return send({ authorization: "Bearer " + connected.token }, path, body);
      },
    },
    "a Cloud sign-in": cloud({}),
    "a support login": cloud({ "x-paperclip-cloud-support-session": "1" }),
    "nobody": { works: async () => 200, act: (path, body) => send({ cookie: "" }, path, body) },
  };
}
