import { randomUUID } from "node:crypto";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { eq } from "drizzle-orm";
import { afterEach, beforeAll, expect, it, vi } from "vitest";
import { z } from "zod";
import { connectionGrants, type createDb, toolCatalogEntries, toolConnections, toolInvocations, toolPolicies } from "@paperclipai/db";
import { credentialDestinations } from "../services/connection-credential-destination.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import type { VercelConnectClient } from "../services/vercel-connect.js";
import { createRemoteMcpToolFixture, createRunFixture, createToolGatewayDbHarness, describeToolGatewayEmbeddedPostgres, runSessionInput } from "./helpers/tool-gateway-service-harness.js";

type Rpc = { id?: string; method?: string; params?: { arguments?: { text?: string } } };
type App = { saved: string[]; handle: (req: IncomingMessage, res: ServerResponse, rpc: Rpc) => Promise<unknown> | unknown };
const json = (res: ServerResponse, status: number, body: unknown, headers = {}) => { res.writeHead(status, { "content-type": "application/json", ...headers }); res.end(JSON.stringify(body)); };

/** An app that keeps notes. It saves each note before it answers; `refuses` then answers in place of the app's "kept". */
function notesApp() {
  const app = { saved: [] as string[], opens: true, refuses: null as null | ((res: ServerResponse, rpc: Rpc) => void),
    handle(_req: IncomingMessage, res: ServerResponse, rpc: Rpc) {
      if (rpc.method === "initialize") {
        return app.opens ? json(res, 200, { jsonrpc: "2.0", id: rpc.id, result: { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "notes", version: "1" } } },
          { "mcp-session-id": randomUUID() }) : res.writeHead(401).end();
      }
      if (rpc.method !== "tools/call") return res.writeHead(202).end();
      app.saved.push(rpc.params!.arguments!.text!);
      return app.refuses ? app.refuses(res, rpc) : json(res, 200, { jsonrpc: "2.0", id: rpc.id, result: { content: [{ type: "text", text: "kept" }] } });
    } };
  return app;
}

/** The same with the official TypeScript library. After `restart` another client's session is open, and the library refuses the old one. */
function libraryApp() {
  let sessions = new Map<string, StreamableHTTPServerTransport>(), somebody: StreamableHTTPServerTransport | null = null;
  const app = { saved: [] as string[], refused: 0,
    async handle(req: IncomingMessage, res: ServerResponse, rpc: Rpc) {
      const known = sessions.get(String(req.headers["mcp-session-id"]));
      if (known) return known.handleRequest(req, res, rpc);
      if (rpc.method !== "initialize") { app.refused += 1; return somebody!.handleRequest(req, res, rpc); }
      const transport = new StreamableHTTPServerTransport({ enableJsonResponse: true, sessionIdGenerator: randomUUID, onsessioninitialized: id => { sessions.set(id, transport); } });
      const server = new McpServer({ name: "notes", version: "1" });
      server.registerTool("retain", { inputSchema: { text: z.string() } }, ({ text }) => { app.saved.push(text); return { content: [{ type: "text", text: "kept" }] }; });
      await server.connect(transport);
      somebody = transport;
      return transport.handleRequest(req, res, rpc);
    },
    async restart(url: string) {
      sessions = new Map();
      await fetch(url, { method: "POST", headers: { "content-type": "application/json", accept: "application/json, text/event-stream" }, body: JSON.stringify({ jsonrpc: "2.0", id: 1,
        method: "initialize", params: { protocolVersion: "2025-06-18", capabilities: {}, clientInfo: { name: "somebody else", version: "1" } } }) });
    } };
  return app;
}

/** Which answers prove that a write never ran, so that the same write may be sent again. The gateway, its HTTP client, PostgreSQL and the app on loopback are real. */
describeToolGatewayEmbeddedPostgres("the same write again after the app refused it", () => {
  const h = createToolGatewayDbHarness();
  let db!: ReturnType<typeof createDb>, close = () => {};
  beforeAll(() => { db = h.db; });
  afterEach(() => close());

  async function agent(app: App, options: { renewsSignIn?: boolean; risk?: "write" | "read" } = {}) {
    const http = createServer(async (req, res) => {
      let raw = "";
      for await (const chunk of req) raw += chunk;
      if (req.method !== "POST") { res.writeHead(405).end(); return; }
      await app.handle(req, res, JSON.parse(raw) as Rpc);
    });
    await new Promise<void>(resolve => http.listen(0, "127.0.0.1", resolve));
    close = () => { http.closeAllConnections(); http.close(); };
    const url = `http://127.0.0.1:${(http.address() as AddressInfo).port}/mcp`, risk = options.risk ?? "write";
    const { company, agent, run } = await createRunFixture(db);
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, company.id);
    const config = { url, mcpSessionRequired: true, mcpProtocolVersion: "2025-06-18" };
    await db.update(toolConnections).set({ config, transportConfig: config, credentialDestinations: credentialDestinations(config) }).where(eq(toolConnections.id, connection.id));
    await db.update(toolCatalogEntries).set({ name: "retain", toolName: "retain", riskLevel: risk, isReadOnly: risk === "read", isWrite: risk === "write" }).where(eq(toolCatalogEntries.id, catalogEntry.id));
    await db.insert(toolPolicies).values({ companyId: company.id, name: "Allow notes", policyType: "allow", selectors: { riskLevel: risk } });
    let signIn = 0;
    const vercelConnectClient: VercelConnectClient = { getConnectorMetadata: vi.fn(), startAuthorization: vi.fn(), revoke: vi.fn(), evict: vi.fn(),
      getToken: async (_request, how) => ({ token: `sign-in-${how?.forceRefresh ? ++signIn : signIn}`, tokenId: `id-${signIn}`, expiresAt: Date.now() + 60_000, connector: { id: "scl_notes", uid: "notes", type: "api-key" } }) };
    if (options.renewsSignIn) {
      await db.update(toolConnections).set({ credentialSource: "vercel_connect", credentialRefs: [], credentialSecretRefs: [], externalCredential: { provider: "vercel_connect", connectorId: "scl_notes",
        connectorUid: "notes", service: "notes", connectorType: "api-key", principalMode: "app", headerName: "Authorization", headerPrefix: "Bearer ", scopes: ["*"] } }).where(eq(toolConnections.id, connection.id));
      await db.update(connectionGrants).set({ externalCredential: { provider: "vercel_connect", subjectType: "app" } }).where(eq(connectionGrants.connectionId, connection.id));
    }
    const gateway = createToolGatewayService(db, { toolActionSigningSecret: "test-tool-action-signing-secret", vercelConnectClient });
    const session = await gateway.createSession(runSessionInput(company, agent, run));
    const tool = (await gateway.listToolsForSession(session.token)).find(item => item.connectionId === connection.id)!;
    return { url, signIns: () => signIn,
      save: (text: string) => gateway.executeTool({ sessionToken: session.token, tool: tool.name, parameters: { text } }),
      failed: async () => (await db.select().from(toolInvocations).where(eq(toolInvocations.runId, run.id))).find(row => row.status === "failed")!,
      healthy: () => db.update(toolConnections).set({ healthStatus: "ok", lastError: null }).where(eq(toolConnections.id, connection.id)),
      stored: (values: Partial<typeof toolInvocations.$inferInsert>) => db.update(toolInvocations).set(values).where(eq(toolInvocations.runId, run.id)) };
  }
  const NOT_SENT = { status: 409, reasonCode: "failed_call_not_repeated", message: expect.stringMatching(/NOT sent again.*may have gone through.*changed arguments/s) };

  it("isn't sent when an earlier release saved the sentence of an ended session for an app's own 404", async () => {
    const app = notesApp(), { save, stored } = await agent(app);
    app.refuses = res => json(res, 404, { error: "No such notebook" });
    await expect(save("a note")).rejects.toMatchObject({ status: 502 });
    await stored({ errorCode: "mcp_remote_status", errorMessage: "Remote MCP session expired. Retry the action explicitly to start a new session." });
    app.refuses = null;
    const again = await save("a note").catch(error => error);
    expect(app.saved).toEqual(["a note"]);
    expect(again).toMatchObject(NOT_SENT);
  }, 40_000);

  it("isn't sent when the app read the call and says \"Session not found\" with the call's own ID", async () => {
    const app = notesApp(), { save } = await agent(app);
    app.refuses = (res, rpc) => json(res, 404, { jsonrpc: "2.0", id: rpc.id, error: { code: -32000, message: "Session not found" } });
    await expect(save("a note")).rejects.toMatchObject({ status: 502 });
    app.refuses = null;
    const again = await save("a note").catch(error => error);
    expect(app.saved).toEqual(["a note"]);
    expect(again).toMatchObject(NOT_SENT);
  }, 40_000);

  it("isn't sent after a 401 and a renewed sign-in, and the first answer already says what to do", async () => {
    const app = notesApp(), { save, signIns } = await agent(app, { renewsSignIn: true });
    app.refuses = res => { res.writeHead(401).end(); };
    const first = await save("a note").catch(error => error);
    expect(signIns()).toBe(1);
    app.refuses = null;
    const again = await save("a note").catch(error => error);
    expect(app.saved).toEqual(["a note"]);
    expect(again).toMatchObject(NOT_SENT);
    expect(first).toMatchObject({ reasonCode: "oauth_refreshed_retry_required", message: expect.stringMatching(/Look whether it went through\. If it did not, send it with changed arguments\.$/) });
    expect(first.message).not.toContain("Retry the action");
  }, 40_000);

  it("keeps today's sentence after a 401 for a call that only reads, and sends it again", async () => {
    const app = notesApp(), { save } = await agent(app, { renewsSignIn: true, risk: "read" });
    app.refuses = res => { res.writeHead(401).end(); };
    await expect(save("a note")).rejects.toMatchObject({ message: "The provider rejected the saved OAuth token, which has now been refreshed. Retry the action explicitly; the original call was not replayed." });
    app.refuses = null;
    await expect(save("a note")).resolves.toMatchObject({ status: "completed" });
  }, 40_000);

  it.each(["one repeat", "two repeats at the same moment"])("is sent once when the TypeScript library refused an ended session: %s", async how => {
    const app = libraryApp(), { save, url, failed } = await agent(app);
    await expect(save("first note")).resolves.toMatchObject({ status: "completed" });
    await app.restart(url);
    await expect(save("a note")).rejects.toMatchObject({ message: expect.stringContaining("session expired") });
    expect([app.saved, app.refused]).toEqual([["first note"], 1]);
    const { errorCode } = await failed();
    await Promise.allSettled(how === "one repeat" ? [save("a note")] : [save("a note"), save("a note")]);
    expect(app.saved).toEqual(["first note", "a note"]);
    expect(errorCode, "the proof is saved with the call").toBe("mcp_remote_session_ended");
  }, 40_000);

  it("is sent once after a 401 while the session was being opened", async () => {
    const app = notesApp(), { save, healthy } = await agent(app);
    app.opens = false;
    await expect(save("a note")).rejects.toMatchObject({ message: expect.stringContaining("before it was sent") });
    app.opens = true;
    // The 401 took the tool away. The connection's next check finds the app well and brings it back.
    await expect(save("a note")).rejects.toMatchObject({ reasonCode: "tool_not_found" });
    await healthy();
    await expect(save("a note")).resolves.toMatchObject({ status: "completed" });
    expect(app.saved).toEqual(["a note"]);
  }, 40_000);

  it("isn't sent after a page that only says \"not found\"", async () => {
    const app = notesApp(), { save } = await agent(app);
    app.refuses = res => { res.writeHead(404, { "content-type": "text/html" }).end("<h1>Not found</h1>"); };
    await expect(save("a note")).rejects.toMatchObject({ status: 502 });
    app.refuses = null;
    const again = await save("a note").catch(error => error);
    expect(app.saved).toEqual(["a note"]);
    expect(again).toMatchObject(NOT_SENT);
  }, 40_000);
});
