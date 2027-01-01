import { createHash, randomBytes, randomUUID } from "node:crypto";
import { expect } from "@playwright/test";
import { readAnswer } from "./external-agent-http";
import { BASE } from "./external-agent-server";

type Json = Record<string, any>;

/** A local Dot protocol client. All requests go to the authenticated test
 * server, including the grant, pairing, inbox and durable result reads. */
export async function pairDot(
  send: (method: string, path: string, body?: unknown) => Promise<Json>,
  companyId: string, origin: string, proxy: Record<string, string>,
) {
  const agentId = (await send("POST", `/companies/${companyId}/dot-invitations`, {})).agent.id;
  const path = `/companies/${companyId}/agents/${agentId}/dot-binding`;
  await expect.poll(async () => (await send("GET", path)).canConfigureConnection, { timeout: 90_000 }).toBe(true);
  const pairing = await send("POST", path, {});
  const request = async (path: string, body: Json, headers: Record<string, string> = {}) => {
    const response = await fetch(BASE + path, {
      method: "POST", redirect: "manual", headers: { ...proxy, "content-type": "application/json", ...headers },
      body: body instanceof URLSearchParams ? body : JSON.stringify(body),
    });
    return readAnswer("POST", path, response);
  };
  const redirect = "https://chatgpt.com/connector_platform/oauth/callback";
  const resource = `${origin}/mcp/runner`;
  const client = await request("/mcp/runner/oauth/register", {
    client_name: "Dot", redirect_uris: [redirect], grant_types: ["authorization_code", "refresh_token"],
    response_types: ["code"], token_endpoint_auth_method: "none",
  });
  const verifier = randomBytes(48).toString("base64url");
  const common = { client_id: client.client_id, redirect_uri: redirect, resource };
  const params = new URLSearchParams({
    ...common, response_type: "code", scope: "paperclip:agent offline_access",
    code_challenge: createHash("sha256").update(verifier).digest("base64url"), code_challenge_method: "S256",
  });
  const auth = await fetch(`${BASE}/mcp/runner/oauth/authorize?${params}`, { redirect: "manual", headers: proxy });
  const id = new URL(auth.headers.get("location")!, origin).pathname.split("/").at(-1)!;
  const consent = await send("POST", `/mcp/requests/${id}/dot-pairing`, { pairingCode: pairing.pairingCode });
  const tokens = await request("/mcp/runner/oauth/token", new URLSearchParams({
    ...common, grant_type: "authorization_code", code: new URL(consent.redirectUrl).searchParams.get("code")!, code_verifier: verifier,
  }), { "content-type": "application/x-www-form-urlencoded" });
  const protocol = "2026-07-28";
  const mcp = async (name: string, args: Json) => {
    const body = await request("/mcp/runner", {
      jsonrpc: "2.0", id: randomUUID(), method: "tools/call",
      params: { name, arguments: args, _meta: { "io.modelcontextprotocol/protocolVersion": protocol, "io.modelcontextprotocol/clientCapabilities": {} } },
    }, {
      authorization: `Bearer ${tokens.access_token}`, accept: "application/json, text/event-stream",
      "mcp-protocol-version": protocol, "mcp-method": "tools/call", "mcp-name": name,
    });
    if (!body.result?.structuredContent) throw new Error(`Dot failed to call ${name}`);
    return body.result.structuredContent.result as Json;
  };
  async function assignment() {
    let assignmentId = "";
    await expect.poll(async () => {
      const { items } = await mcp("paperclip_dot_inbox", { after: 0 });
      assignmentId = items.find((item: Json) => item.kind === "assignment")?.references.assignmentId;
      return Boolean(assignmentId);
    }, { timeout: 90_000 }).toBe(true);
    const offer = await mcp("paperclip_dot_read", { assignmentId });
    async function settle(name: string, args: Json) {
      const requestId = randomUUID();
      let result = await mcp(name, { ...args, assignmentId, requestId });
      const pending = () => ["pending", "reserved", "dispatched", "admitted"].includes(result.status);
      if (pending()) await expect.poll(async () => {
        result = await mcp("paperclip_dot_operation_status", { assignmentId, requestId });
        return pending();
      }, { timeout: 60_000, message: `waiting for ${args.name ?? name}` }).toBe(false);
      return result;
    }
    expect((await settle("paperclip_dot_accept", {})).status).toBe("accepted");
    const tool = (name: string, args: Json) => settle("paperclip_dot_tool", { name, arguments: args });
    const finish = async () => {
      const contract = offer.completionContract;
      const result = await tool("paperclip_finish", {
        reportedWorkDisposition: "completed", summary: "Done.",
        completionClaim: { contractRevision: String(contract.revision), objectiveSatisfied: true, remainingWork: [],
          criteria: contract.criterionIds.map((criterionId: string) => ({ criterionId, status: "passed", evidenceRefs: [] })) },
        evidence: [], verification: [{ commandOrCheck: "worker", status: "pass" }],
      });
      expect((await settle("paperclip_dot_finish", { result: result.result.completionReport })).status).toBe("completed");
    };
    const submit = async (name: string, args: Json) => {
      const requestId = randomUUID();
      await mcp("paperclip_dot_tool", { assignmentId, requestId, name, arguments: args });
      return requestId;
    };
    const receipt = (requestId: string) => mcp("paperclip_dot_operation_status", { assignmentId, requestId });
    const tools = (offer.tools as Json[]).map(entry => String(entry.operationId ?? entry.name));
    return { tool, finish, submit, receipt, tools };
  }
  return { agentId, pairing, mcp, assignment };
}
