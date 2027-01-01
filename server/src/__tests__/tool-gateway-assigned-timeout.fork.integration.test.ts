import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { setTimeout as schedule } from "node:timers";
import { setTimeout as delay } from "node:timers/promises";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, onTestFinished, vi } from "vitest";
import { connectionGrants, createDb, toolCallEvents, toolCatalogEntries, toolConnectionInstalls, toolConnections, toolInvocations, toolPolicies } from "@paperclipai/db";
import { assignedToolName, createAssignedMcpTools } from "../services/native-runtime/assigned-mcp-tools.js";
import { createLiveAssignedMcpTools } from "../services/native-runtime/live-assigned-mcp-tools.js";
import { deriveHindsightPagesSource } from "../services/native-runtime/hindsight-pages-controller.js";
import { RAILWAY_MCP_URL, RAILWAY_TOOLS } from "../services/railway.js";
import { secretService } from "../services/secrets.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { target } from "./fixtures/railway/provider.js";
import { createListingFixture } from "./helpers/tool-gateway-listing-fixture.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

describe("assigned MCP deadlines", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("assigned-deadlines-");
    db = createDb(temp.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temp?.cleanup(); });
  let server: ReturnType<typeof createServer>;
  afterEach(() => {
    vi.unstubAllGlobals();
    server?.closeAllConnections();
    server?.close();
  });

  async function fixture(kind: "read" | "write" | "railway" = "write") {
    const state = { stall: "none" as "none" | "initialize" | "tools/call", wait: 0, calls: [] as string[] };
    server = createServer(async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(Buffer.from(chunk));
      const { method, id, params } = JSON.parse(Buffer.concat(chunks).toString() || "{}");
      if (method === "tools/call") state.calls.push(params.arguments.query);
      // Railway validates the target over GraphQL before it starts a command.
      if (kind === "railway" || method === state.stall) return;
      if (method === "notifications/initialized") return res.writeHead(202).end();
      if (method === "tools/call") await delay(state.wait);
      const result = method === "initialize"
        ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "Notes", version: "1" } }
        : { content: [{ type: "text", text: "done" }] };
      res.writeHead(200, { "content-type": "application/json", "mcp-session-id": "notes" })
        .end(JSON.stringify({ jsonrpc: "2.0", id, result }));
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("Expected a TCP listener");
    const url = `http://127.0.0.1:${address.port}/mcp`;

    const f = await createListingFixture(db, 3, { broadBindings: false });
    const companyId = f.company.id, connectionId = f.connection.id, agentId = f.agent.id;
    const credential = kind === "railway" ? await secretService(db).create(companyId, {
      name: "Railway fixture", key: "railway_fixture", provider: "local_encrypted", value: randomUUID(),
    }) : null;
    await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", isDefault: true,
      credentialSecretRefs: credential ? [{ secretId: credential.id, configPath: "credentials.authorization", versionSelector: "latest" }] : [],
    });
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: agentId });
    await db.update(toolPolicies).set({ policyType: "allow" }).where(eq(toolPolicies.companyId, companyId));
    const command = RAILWAY_TOOLS.find(tool => tool.name.endsWith("run-command"))!;
    const name = kind === "railway" ? command.name : "notes";
    await db.update(toolCatalogEntries).set({ name, toolName: name, riskLevel: kind === "read" ? "read" : "write",
      isWrite: kind !== "read", isReadOnly: kind === "read", ...(kind === "railway" ? { inputSchema: command.inputSchema } : {}) })
      .where(eq(toolCatalogEntries.id, f.entries[0]!.id));
    await db.update(toolConnections).set(credential ? {
      credentialRefs: [{ name: "authorization", secretId: credential.id, placement: "header", key: "Authorization", prefix: "Bearer " }],
      authKind: "oauth", credentialSource: "paperclip_vault", config: { url: RAILWAY_MCP_URL,
        sourceTemplateKey: "railway", connectionMethodKey: "mcp-oauth", railwayApiStatus: "available" },
    } : { config: { url, mcpSessionRequired: true, mcpProtocolVersion: "2025-06-18" } }).where(eq(toolConnections.id, connectionId));
    const gateway = createToolGatewayService(db, { toolActionSigningSecret: randomUUID(),
      ...(kind === "railway" ? { remoteHttpRequest: (_url: string, init: RequestInit) => fetch(url, init) } : {}) });
    const auth = { gatewayPublicId: f.namedGateway.gatewayPublicId, bearerToken: f.token.token };
    const tool = (await gateway.listToolsForNamedGateway(auth)).find(t => t.upstreamToolName === name)!.name;
    const assigned = await createAssignedMcpTools({ gateway, ...auth });
    onTestFinished(() => assigned.close());
    const call = (args: unknown = { query: "a note" }) => assigned.execute({ tool: assignedToolName(tool), arguments: args });
    const binding = { companyId, agentId, issueId: f.issue.id, runId: f.run.id };
    const live = createLiveAssignedMcpTools({ db, binding, gateway, budget: { toolCatalog: undefined } });

    // Compress just the long timers, not the budgets in the messages and audit records.
    vi.stubGlobal("setTimeout", (fn: (...args: unknown[]) => void, ms?: number, ...args: unknown[]) =>
      schedule(fn, ms === 17_000 || ms === 30_000 || ms === 120_000 ? ms / 100 : ms, ...args));
    return { state, gateway, auth, tool, call, live, companyId };
  }

  it("returns a live tool's answer between the old and new deadlines", async () => {
    const { state, live } = await fixture();
    await live.prepareDirectTools!([]);
    const tool = live.directToolNames!.find(name => name.includes("notes"))!;
    state.wait = 600;
    await expect(live.execute({ tool, arguments: { query: "a note" } })).resolves.toMatchObject({ content: "done" });
    expect(state.calls).toEqual(["a note"]);
  });

  it("warns about a sent write and does not send it again or repeat the warning", async () => {
    const { state, call, companyId } = await fixture();
    state.stall = "tools/call";
    await expect(call()).rejects.toMatchObject({ status: 504, reasonCode: "tool_timeout",
      message: expect.stringMatching(/120 seconds.*was sent.*still be running.*[Cc]heck/) });
    expect(await db.select().from(toolInvocations).where(eq(toolInvocations.companyId, companyId))).toMatchObject([{ status: "timed_out", errorCode: "tool_timeout" }]);
    expect(await db.select().from(toolCallEvents).where(and(eq(toolCallEvents.companyId, companyId), eq(toolCallEvents.outcome, "timeout")))).toMatchObject([
      { metadata: { execution: { deadline: { timeoutMs: 120_000, aborted: true } } } },
    ]);
    state.stall = "none";
    await expect(call()).rejects.toMatchObject({ status: 409, reasonCode: "failed_call_not_repeated",
      message: expect.stringMatching(/^(?!.*check.*check).*NOT sent again.*120 seconds.*check.*changed arguments/is) });
    expect(state.calls).toEqual(["a note"]);
  });

  it("lets the same write through once when the session never opened", async () => {
    const { state, call } = await fixture();
    state.stall = "initialize";
    await expect(call()).rejects.toMatchObject({ status: 504, reasonCode: "tool_timeout",
      message: expect.stringMatching(/120 seconds.*NOT sent.*session.*Send it again/) });
    expect(state.calls).toEqual([]);
    state.stall = "none";
    await expect(call()).resolves.toMatchObject({ content: "done" });
    // A further repeat gets the stored summary, not a third dispatch.
    await expect(call()).resolves.toMatchObject({ summary: expect.anything() });
    expect(state.calls).toEqual(["a note"]);
  });

  it("tells the agent it can repeat a read", async () => {
    const { state, call } = await fixture("read");
    state.stall = "tools/call";
    await expect(call()).rejects.toMatchObject({ message: expect.stringMatching(/120 seconds.*only reads.*send it again/) });
    state.stall = "none";
    await expect(call()).resolves.toMatchObject({ content: "done" });
    expect(state.calls).toHaveLength(2);
  });

  it("keeps the knowledge pages' 30 seconds on the same gateway", async () => {
    const { state, gateway, auth, tool } = await fixture("read");
    state.stall = "tools/call";
    await expect(deriveHindsightPagesSource(gateway, auth, [{ tree: tool, page: tool }])).rejects.toMatchObject({
      message: expect.stringContaining("30 seconds"), details: { execution: { deadline: { timeoutMs: 30_000 } } },
    });
  });

  it("reports an explicit limit instead of either default", async () => {
    const { state, gateway, auth, tool } = await fixture("read");
    state.stall = "tools/call";
    await expect(gateway.executeTool({ sessionToken: auth.bearerToken, gatewayPublicId: auth.gatewayPublicId,
      tool, assignedAgentCall: true, timeoutMs: 500, parameters: {} })).rejects.toMatchObject({
      status: 504, reasonCode: "tool_timeout", message: expect.stringContaining("0.5 seconds"),
      details: { execution: { deadline: { timeoutMs: 500, aborted: true } } },
    });
  });

  it("keeps Railway's command budget including its 10 seconds of overhead", async () => {
    const { call } = await fixture("railway");
    await expect(call({ ...target, deploymentInstanceId: randomUUID(), command: "true", timeoutSeconds: 7 }))
      .rejects.toMatchObject({ status: 504, reasonCode: "tool_timeout", message: expect.stringContaining("17 seconds"),
        details: { execution: { deadline: { timeoutMs: 17_000, aborted: true } } } });
  });
});
