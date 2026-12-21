import { createServer, type Server } from "node:http";
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { toolCallEvents, toolCatalogEntries, toolConnections, toolInvocations } from "@paperclipai/db";
import { agentService } from "../services/agents.js";

// As in every test on this harness: a new agent's activation would verify a Paperclip Runner binary, which this test does
// not build. Activation is not on the path under test; the agents' grants are the production defaults all the same.
vi.mock("../services/agent-lifecycle-driver.js", () => ({
  createLifecycleDriver: () => ({ requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" }),
}));

import { createConnectionManagementHarness } from "./helpers/connection-management-harness.js";

// The connection log keeps each call's arguments and result as text (cut at 4,000 characters). Every request
// here goes through the assembled server, its production bearer middleware and real PostgreSQL; the tools answer from a
// real MCP server on loopback. One standard agent holds each connection and calls it; a second standard agent of the same
// person, with the same default permissions, holds neither and reads the three connection logs.
// - An agent that does not hold a connection reads no argument or result text of it, in any of the three logs.
// - The holder still reads its connection's text.
// - A connection to another Paperclip (a client's org) keeps no result text at all: only its hash, size and outcome.

const CLIENT_TEXT = `Client roadmap ${randomUUID()}: launch plan for the spring season`;
const OWN_TEXT = `Own workspace note ${randomUUID()}`;

/** A real MCP server answering one tool with a fixed text, at `path`. */
async function startMcpServer(path: string, text: string): Promise<{ url: string; server: Server; calls: () => number }> {
  let calls = 0;
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.from(chunk));
    const request = JSON.parse(Buffer.concat(chunks).toString() || "{}");
    let result: unknown;
    if (request.method === "initialize") result = { protocolVersion: "2025-03-26", capabilities: { tools: {} }, serverInfo: { name: "Fixture", version: "1" } };
    else if (request.method === "tools/call") { calls++; result = { content: [{ type: "text", text }] }; }
    else { res.writeHead(req.method === "DELETE" ? 204 : request.method === "notifications/initialized" ? 202 : 405); res.end(); return; }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: request.id, result }));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Fixture MCP server did not listen");
  return { url: `http://127.0.0.1:${address.port}${path}`, server, calls: () => calls };
}

describe("a connection's call text is read only by the agents that hold it", () => {
  const harness = createConnectionManagementHarness(() => null);

  it("withholds a connection's argument and result text from an agent that does not hold it, and keeps none for another Paperclip", async () => {
    const server = harness.server;
    const f = await harness.fixture();

    // A second standard agent of the same person, made the way a person makes one.
    const cookie = await server.humanSession(f.userId);
    const created = await fetch(`${server.apiUrl}/api/companies/${f.companyId}/agents`, {
      method: "POST", headers: { cookie, origin: server.apiUrl, "Content-Type": "application/json" },
      body: JSON.stringify({ name: "Agent without the connection", role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
        permissions: {}, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } } }),
    });
    const other = await created.json();
    expect(created.status, JSON.stringify(other)).toBe(201);
    await harness.lifecycle.process(other.id);
    await vi.waitFor(async () => expect((await agentService(server.db).getById(other.id))?.status).toBe("idle"), { timeout: 10_000 });
    const otherKey = await agentService(server.db).createApiKey(other.id, "integration", { kind: "standard" }, { responsibleUserId: f.userId });

    const client = await startMcpServer("/mcp/paperclip", CLIENT_TEXT);
    const own = await startMcpServer("/mcp", OWN_TEXT);
    try {
      // Each connection is set up by the holder and installed on it alone.
      const connect = async (name: string, url: string) => {
        const connection = await f.request("POST", `/companies/${f.companyId}/tools/connections`, { name, transport: "mcp_remote", authKind: "none", transportConfig: { url } });
        expect(connection, JSON.stringify(connection)).toMatchObject({ status: 201 });
        await server.db.update(toolConnections).set({ healthStatus: "ok" }).where(eq(toolConnections.id, connection.body.id));
        const [entry] = await server.db.insert(toolCatalogEntries).values({ companyId: f.companyId, applicationId: connection.body.applicationId, connectionId: connection.body.id,
          entryKind: "tool", name: `${name} read`, toolName: "read_note", inputSchema: { type: "object", properties: { note: { type: "string" } } },
          riskLevel: "read", isReadOnly: true, status: "active", versionHash: "fixture-version-a" }).returning();
        const finished = await f.request("POST", `/companies/${f.companyId}/tools/apps/${connection.body.id}/finish`, { enabledCatalogEntryIds: [entry.id], access: { agentIds: [f.agentId] } });
        expect(finished, JSON.stringify(finished)).toMatchObject({ status: 200 });
        return { id: connection.body.id as string, entryId: entry.id };
      };
      const clientConnection = await connect("Client org", client.url);
      const ownConnection = await connect("Own workspace", own.url);

      // The holder calls both tools through its own gateway session, and gets each result whole.
      const session = await f.request("POST", "/tool-gateway/sessions", {}, f.jwt);
      expect(session, JSON.stringify(session)).toMatchObject({ status: 201 });
      const gateway = async (path: string, body?: unknown) => {
        const response = await fetch(`${server.apiUrl}/api${path}`, { method: body === undefined ? "GET" : "POST",
          headers: { "x-paperclip-tool-gateway-token": session.body.token, "Content-Type": "application/json" }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
        return { status: response.status, body: await response.json() };
      };
      const listed = await gateway("/tool-gateway/tools");
      expect(listed).toMatchObject({ status: 200 });
      const argument = `argument ${randomUUID()}`;
      for (const [connection, text] of [[clientConnection, CLIENT_TEXT], [ownConnection, OWN_TEXT]] as const) {
        const tool = listed.body.find((item: { catalogEntryId: string }) => item.catalogEntryId === connection.entryId);
        expect(tool, JSON.stringify(listed.body)).toBeTruthy();
        const called = await gateway("/tool-gateway/tools/call", { tool: tool.name, parameters: { note: argument }, idempotencyKey: randomUUID() });
        expect(called, JSON.stringify(called)).toMatchObject({ status: 200 });
        expect(JSON.stringify(called.body)).toContain(text);
      }
      expect(client.calls()).toBe(1);
      expect(own.calls()).toBe(1);

      // The three logs, read by the agent that does not hold the connections: the calls are there, their text is not.
      const reads = (token: string) => Promise.all([
        f.request("GET", `/tool-connections/${clientConnection.id}/activity`, undefined, token),
        f.request("GET", `/tool-connections/${ownConnection.id}/activity`, undefined, token),
        f.request("GET", `/companies/${f.companyId}/tools/runs/${f.runId}/decisions`, undefined, token),
        f.request("GET", `/tool-gateway/audit?companyId=${f.companyId}`, undefined, token),
      ]);
      const [clientActivity, ownActivity, decisions, audit] = await reads(otherKey.token);
      for (const read of [clientActivity, ownActivity, decisions, audit]) expect(read, JSON.stringify(read).slice(0, 2000)).toMatchObject({ status: 200 });
      expect(ownActivity.body.events.some((event: { resultHash: string | null }) => event.resultHash)).toBe(true);
      expect(decisions.body.decisions.length).toBeGreaterThanOrEqual(2);
      expect(audit.body.events.some((event: { connectionId: string | null }) => event.connectionId === ownConnection.id)).toBe(true);
      for (const [label, read] of [["client connection's activity", clientActivity], ["own connection's activity", ownActivity],
        ["run decisions", decisions], ["gateway audit", audit]] as const) {
        const text = JSON.stringify(read.body);
        expect(text, `${label}, read by an agent without the connection`).not.toContain(CLIENT_TEXT);
        expect(text, `${label}, read by an agent without the connection`).not.toContain(OWN_TEXT);
        expect(text, `${label}, read by an agent without the connection`).not.toContain(argument);
      }

      // The holder still reads its own connection's text in its log.
      const [, holderOwnActivity] = await reads(f.key.token);
      expect(holderOwnActivity).toMatchObject({ status: 200 });
      expect(JSON.stringify(holderOwnActivity.body)).toContain(OWN_TEXT);

      // The log of the other Paperclip keeps the result's hash, size and outcome, and no text of it, for anyone.
      const [clientInvocation] = await server.db.select().from(toolInvocations)
        .where(and(eq(toolInvocations.companyId, f.companyId), eq(toolInvocations.connectionId, clientConnection.id)));
      expect(clientInvocation?.status).toBe("succeeded");
      expect(clientInvocation?.resultSummary?.sha256).toMatch(/^[0-9a-f]{64}$/);
      expect(clientInvocation?.resultSizeBytes).toBeGreaterThan(CLIENT_TEXT.length);
      const clientEvents = await server.db.select().from(toolCallEvents)
        .where(and(eq(toolCallEvents.companyId, f.companyId), eq(toolCallEvents.connectionId, clientConnection.id)));
      expect(clientEvents.some(event => event.outcome === "success" && event.resultHash === clientInvocation?.resultSummary?.sha256)).toBe(true);
      expect(JSON.stringify([clientInvocation, clientEvents]), "the stored log of the other Paperclip").not.toContain(CLIENT_TEXT);
    } finally {
      client.server.close();
      own.server.close();
    }
  }, 120_000);
});
