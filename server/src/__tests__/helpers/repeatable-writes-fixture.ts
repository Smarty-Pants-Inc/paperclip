import { randomUUID } from "node:crypto";
import { createServer, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { eq } from "drizzle-orm";
import express from "express";
import {
  activityLog, agents, companies, connectionGrants, createDb, heartbeatRuns, issues, toolApplications, toolCatalogEntries, toolConnectionInstalls,
  toolConnections, toolProfileBindings, toolProfiles,
} from "@paperclipai/db";
import { mcpGatewayProtocolRoutes } from "../../routes/tool-gateway.js";
import { buildPaperclipRuntimeMcpServers } from "../../services/heartbeat.js";
import { credentialDestinations } from "../../services/connection-credential-destination.js";
import { createLiveAssignedMcpTools } from "../../services/native-runtime/live-assigned-mcp-tools.js";
import { PaperclipRunnerToolAuthority } from "../../services/native-runtime/paperclip-runner-tool-authority.js";
import { createToolGatewayService } from "../../services/tool-gateway.js";

/**
 * What the app does with a call: carries it out and says so ("ok", or "slow" after half a second), answers an error, loses the session
 * number, cuts the connection or says nothing after it has carried it out; or it "dies" before it has.
 */
export type Answer = "ok" | "slow" | "session error" | "401 opening" | 400 | 401 | 404 | 429 | 500 | "cut" | "silence" | "dies";

/** An MCP server on loopback that keeps notes. `arrived` counts every call that reached it, `saved` what it carried out. */
export async function notesServer() {
  let answer: Answer = "ok", sessions = new Set<string>();
  const arrived: string[] = [], saved: string[] = [];
  const json = (res: ServerResponse, status: number, value: unknown, headers = {}) => { res.writeHead(status, { "content-type": "application/json", ...headers }); res.end(JSON.stringify(value)); };
  const open = async (port: number) => {
    const server = createServer(async (req, res) => {
      let raw = "";
      for await (const chunk of req) raw += chunk;
      if (req.method !== "POST") { res.writeHead(405).end(); return; }
      const rpc = JSON.parse(raw) as { id?: unknown; method?: string; params?: { arguments: { text: string } } };
      if (rpc.method === "initialize") {
        if (answer === "401 opening") return json(res, 401, { error: "unauthorized" });
        const session = randomUUID();
        sessions.add(session);
        return json(res, 200, { jsonrpc: "2.0", id: rpc.id, result: { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "notes", version: "1" } } },
          { "mcp-session-id": session });
      }
      if (!sessions.has(String(req.headers["mcp-session-id"]))) return json(res, 404, { jsonrpc: "2.0", id: null, error: { code: -32001, message: "Session not found" } });
      if (rpc.method === "tools/list") return json(res, 200, { jsonrpc: "2.0", id: rpc.id,
        result: { tools: [{ name: "save_note", inputSchema: { type: "object", properties: { text: { type: "string" } } } }] } });
      if (rpc.method !== "tools/call") { res.writeHead(202).end(); return; }
      const { text } = rpc.params!.arguments, now = answer;
      arrived.push(text);
      if (now === "dies") { req.socket.destroy(); return; }
      if (now === "slow") await new Promise(resolve => setTimeout(resolve, 500));
      saved.push(text);
      if (now === "silence") return;
      if (now === "cut") { req.socket.destroy(); return; }
      if (now === "session error") return json(res, 404, { jsonrpc: "2.0", id: rpc.id, error: { code: -32000, message: "Session not found" } });
      if (typeof now === "number") return json(res, now, { error: now === 404 ? "Not found" : "refused" });
      json(res, 200, { jsonrpc: "2.0", id: rpc.id, result: { content: [{ type: "text", text: `kept: ${text}` }] } });
    });
    await new Promise<void>(resolve => server.listen(port, "127.0.0.1", resolve));
    return server;
  };
  let server = await open(0);
  const port = (server.address() as AddressInfo).port;
  const close = () => new Promise<void>(resolve => { server.closeAllConnections(); server.close(() => resolve()); });
  return {
    url: `http://127.0.0.1:${port}/mcp`, arrived, saved, close,
    answers: (next: Answer) => { answer = next; },
    /** The app stops and starts again on the same address. It knows no session of before. */
    restart: async () => { await close(); sessions = new Set(); answer = "ok"; server = await open(port); },
  };
}

/** Let the SDK itself reject a request on the closed session, then accept a new handshake. */
export async function sdkNotesServer() {
  let transport: StreamableHTTPServerTransport;
  let saves = 0;
  const server = createServer(async (req, res) => {
    if (!req.headers["mcp-session-id"]) {
      const app = new McpServer({ name: "notes", version: "1" });
      app.registerTool("save_note", {}, () => ({ content: [{ type: "text", text: `saved ${++saves}` }] }));
      transport = new StreamableHTTPServerTransport({ sessionIdGenerator: randomUUID, enableJsonResponse: true });
      await app.connect(transport);
    }
    await transport.handleRequest(req, res);
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  return {
    url: `http://127.0.0.1:${(server.address() as AddressInfo).port}/mcp`,
    saves: () => saves,
    endSession: () => transport.close(),
    close: async () => {
      await transport?.close();
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
    },
  };
}

export type Mark = { stored: unknown; /** Has a person set it? Then the server saved its line with it. */ byPerson: boolean };

/** A task whose agent holds one connection with one tool that saves or deletes a note. The gateway, its HTTP client and PostgreSQL are real. */
export async function notesTask(db: ReturnType<typeof createDb>, notes: { url: string }, mark: Mark | null,
  risk: "write" | "destructive" = "write", withSignIn = false) {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), toolName = risk === "write" ? "save_note" : "delete_note";
  await db.insert(companies).values({ id: companyId, name: "Example", issuePrefix: `RW${companyId.slice(0, 5).toUpperCase()}` });
  await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {} });
  await db.insert(issues).values({ id: issueId, companyId, title: "Keep notes", status: "in_progress", assigneeAgentId: agentId });
  const [application] = await db.insert(toolApplications).values({ companyId, applicationKey: `app-${randomUUID().slice(0, 8)}`, name: "Notes", type: "mcp_http", status: "active" }).returning();
  const config = { url: notes.url, mcpSessionRequired: true, ...(mark ? { repeatableWrites: mark.stored } : {}) };
  const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: "Notes", uid: `test/${randomUUID()}`, transport: "mcp_remote",
    status: "active", enabled: true, healthStatus: "ok", config, transportConfig: config, credentialDestinations: credentialDestinations(config), credentialRefs: [], credentialSecretRefs: [] }).returning();
  const connectionId = connection!.id;
  /** What the server saves when a person at the board sets the mark (repeatable-writes-mark.fork.integration.test.ts plays that itself). */
  const personMarks = async () => {
    const marked = { ...config, repeatableWrites: true };
    await db.update(toolConnections).set({ config: marked, transportConfig: marked }).where(eq(toolConnections.id, connectionId));
    await db.insert(activityLog).values({ companyId, actorType: "user", actorId: "a-person", action: "tool_connection.repeatable_writes_set", entityType: "tool_connection", entityId: connectionId });
  };
  if (mark?.byPerson) await personMarks();
  await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", credentialSecretRefs: [], status: "active", isDefault: true });
  await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: agentId });
  await db.insert(toolCatalogEntries).values({ companyId, applicationId: application!.id, connectionId, entryKind: "tool", name: toolName, toolName, title: toolName, description: toolName,
    inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] }, annotations: { readOnlyHint: false }, riskLevel: risk, isReadOnly: false,
    isWrite: risk === "write", isDestructive: risk === "destructive", status: "active", versionHash: randomUUID() });
  const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: `all-${randomUUID()}`, name: "All", defaultAction: "allow" }).returning();
  await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agentId });

  // Only the external sign-in service is simulated. A 401 makes the gateway get a fresh token from it.
  let refreshes = 0;
  if (withSignIn) {
    await db.update(toolConnections).set({ credentialSource: "vercel_connect",
      externalCredential: { provider: "vercel_connect", connectorId: "scl_notes", connectorUid: "notes", service: "notes",
        connectorType: "api-key", principalMode: "app", headerName: "Authorization", headerPrefix: "Bearer ", scopes: ["*"] },
    }).where(eq(toolConnections.id, connectionId));
    await db.update(connectionGrants).set({ externalCredential: { provider: "vercel_connect", subjectType: "app" } })
      .where(eq(connectionGrants.connectionId, connectionId));
  }
  const unused = async (): Promise<never> => { throw new Error("Unexpected sign-in operation"); };
  const start = () => createToolGatewayService(db, {
    toolActionSigningSecret: "test-tool-action-signing-secret",
    vercelConnectClient: withSignIn ? {
      getConnectorMetadata: unused, startAuthorization: unused, revoke: unused, evict() {},
      async getToken(_request, options) {
        if (options?.forceRefresh) refreshes++;
        return { token: `test-${refreshes}`, tokenId: `id-${refreshes}`, expiresAt: Date.now() + 60_000,
          connector: { id: "scl_notes", uid: "notes", type: "api-key" } };
      },
    } : undefined,
  });
  let gateway = start(), started = Date.now() - 3_600_000;
  /** Our server stops and starts again: a new gateway on the same database, and what it does at its start. */
  const restart = async () => {
    gateway = start();
    await gateway.sweepExpiredActionReviews();
    await gateway.recoverApprovedActionReviews();
    await gateway.settleInterruptedActionReviews();
    await gateway.cleanupExpiredSessions();
  };
  /** A run on the task, later than the one before; `continues` makes it go on from that run. */
  const run = async (continues: string | null = null) => {
    const [row] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "running", retryOfRunId: continues,
      contextSnapshot: { issueId }, createdAt: new Date(started += 60_000) }).returning();
    const binding = { companyId, agentId, runId: row!.id, issueId };
    await db.update(issues).set({ executionRunId: row!.id }).where(eq(issues.id, issueId));
    /** The run's tools at the server as it runs now; a server that has started again makes them anew. */
    let tools: { of: typeof gateway; ready: Promise<{ authority: PaperclipRunnerToolAuthority; name: string }> } | null = null;
    const runTools = () => {
      if (tools?.of === gateway) return tools.ready;
      const apps = createLiveAssignedMcpTools({ db, binding, gateway, budget: { toolCatalog: undefined } });
      const authority = new PaperclipRunnerToolAuthority(db, { ...binding, assignedMcpTools: apps });
      const ready = authority.prepareDirectTools().then(() => ({ authority, name: apps.directToolNames!.find(name => name.includes(toolName))! }));
      tools = { of: gateway, ready };
      return ready;
    };
    return {
      id: row!.id,
      /** A call to the gateway itself, as from a client that gives its requests no id. */
      call: async (text: string, options: { timeoutMs?: number; requestId?: string } = {}) => {
        const session = await gateway.createSession(binding);
        const tool = (await gateway.listToolsForSession(session.token)).find(item => item.connectionId === connectionId)!;
        return gateway.executeTool({ sessionToken: session.token, tool: tool.name, parameters: { text }, ...options });
      },
      /**
       * The agent asks for it, on the road that the runner's requests take. Each request has its own `callId`; the same `callId`
       * again is the same request delivered again, also to a server that has started anew. Answers with what the agent reads.
       */
      asks: async (text: string, callId: string = randomUUID()): Promise<string> => {
        const { authority, name } = await runTools();
        try {
          return JSON.stringify(await authority.execute({ tool: name, callId, arguments: { text } }));
        } catch (error) {
          return `error: ${(error as Error).message}`;
        }
      },
      /** A client of the gateway's own MCP address, as an agent's program on a computer is one. It gives each request an `id`. */
      mcpClient: async () => {
        const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
        const [server] = await buildPaperclipRuntimeMcpServers({ db, agent: agent!, runId: row!.id });
        const app = express().use(express.json()).use(mcpGatewayProtocolRoutes(gateway)).listen(0, "127.0.0.1");
        await new Promise(resolve => app.once("listening", resolve));
        const address = `http://127.0.0.1:${(app.address() as AddressInfo).port}${new URL(server!.url).pathname}`;
        const send = async (id: number, method: string, params: object = {}) => JSON.stringify(await (await fetch(address, { method: "POST",
          headers: { authorization: `Bearer ${server!.token}`, "content-type": "application/json" }, body: JSON.stringify({ jsonrpc: "2.0", id, method, params }) })).json());
        const tool = (JSON.parse(await send(1, "tools/list")) as { result: { tools: Array<{ name: string; description: string }> } }).result.tools.find(item => item.description === toolName)!;
        return { asks: (text: string, id: number) => send(id, "tools/call", { name: tool.name, arguments: { text } }), close: () => { app.closeAllConnections(); app.close(); } };
      },
      fails: () => db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, row!.id)),
    };
  };
  return { run, restart, personMarks, companyId, agentId, connectionId, refreshes: () => refreshes };
}
