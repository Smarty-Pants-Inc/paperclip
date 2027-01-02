import { createServer, type Server } from "node:http";
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, connectionGrants, heartbeatRuns, issueThreadInteractions, toolActionRequests, toolCallEvents, toolCatalogEntries, toolConnections,
  toolInvocations, toolPolicies,
} from "@paperclipai/db";
import { agentService } from "../services/agents.js";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { toolActionDeliveryService } from "../services/tool-action-delivery.js";
import { heartbeatService } from "../services/heartbeat.js";
import { CALL_TOOL, SEARCH_TOOL, getAssignedMcpGateway } from "../services/native-runtime/assigned-mcp-tools.js";
import { createLiveAssignedMcpTools } from "../services/native-runtime/live-assigned-mcp-tools.js";
import { MCP_MODERN_PROTOCOL_VERSION, MCP_TASKS_EXTENSION_ID } from "../services/mcp-http.js";
import { instanceSettingsService } from "../services/instance-settings.js";

import { writeProbeCommand, createConnectionManagementHarness } from "./helpers/connection-management-harness.js";
import { fakeCodexAppServer } from "./helpers/native-restart-fixture.js";

let providerCommand: string;
vi.mock("../../../packages/paperclip-runner/src/drivers/codex/codex-command.js", async (importOriginal) => {
  const original = await importOriginal<typeof import("../../../packages/paperclip-runner/src/drivers/codex/codex-command.js")>();
  return { ...original, resolveCodexCommand: () => providerCommand };
});

// The connection log keeps each call's arguments and result as text (cut at 4,000 characters). Every request
// here goes through the assembled server, its production bearer middleware and real PostgreSQL; the tools answer from a
// real MCP server on loopback. One standard agent holds each connection and calls it; a second standard agent of the same
// person, with the same default permissions, holds neither and reads the three connection logs.
// - An agent that does not hold a connection reads no argument, result or error text of it, in any of the three logs.
// - The holder still reads its connection's text.
// - A connection that holds another party's data (another Paperclip, a client's org; or one each person signs in to)
//   keeps no result text in the connection log: only its hash, size and outcome. An approved call of it hands its result
//   once to the agent that made it, when that agent makes the same call again, without running it again.

const CLIENT_TEXT = `Client roadmap ${randomUUID()}: launch plan for the spring season`;
const OWN_TEXT = `Own workspace note ${randomUUID()}`;

/** A real MCP server answering one tool with a fixed text, at `path`; as a tool error when `failing`. */
async function startMcpServer(path: string, text: string, failing = false): Promise<{ url: string; server: Server; calls: () => number }> {
  let calls = 0;
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.from(chunk));
    const request = JSON.parse(Buffer.concat(chunks).toString() || "{}");
    let result: unknown;
    if (request.method === "initialize") result = { protocolVersion: "2025-03-26", capabilities: { tools: {} }, serverInfo: { name: "Fixture", version: "1" } };
    else if (request.method === "tools/call") { calls++; result = { content: [{ type: "text", text }], ...(failing ? { isError: true } : {}) }; }
    else { res.writeHead(req.method === "DELETE" ? 204 : request.method === "notifications/initialized" ? 202 : 405); res.end(); return; }
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: request.id, result }));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Fixture MCP server did not listen");
  return { url: `http://127.0.0.1:${address.port}${path}`, server, calls: () => calls };
}

/**
 * A real stateless MCP server on loopback whose one tool answers with a task (the MCP Tasks extension), when the client
 * declared it. Its task polls can fail for a while, as if the app were briefly unreachable, and its tasks finish on demand.
 */
async function startTaskMcpServer(path: string, text: string) {
  let toolCalls = 0;
  let failingGets = 0;
  const tasks = new Map<string, { status: "working" | "completed"; createdAt: string }>();
  const view = (taskId: string) => {
    const task = tasks.get(taskId)!;
    return { taskId, status: task.status, createdAt: task.createdAt, lastUpdatedAt: new Date().toISOString(), ttlMs: 3_600_000, pollIntervalMs: 20,
      ...(task.status === "completed" ? { result: { content: [{ type: "text", text }], isError: false } } : {}) };
  };
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.from(chunk));
    const request = JSON.parse(Buffer.concat(chunks).toString() || "{}");
    const reply = (result: Record<string, unknown>, status = 200) => {
      res.writeHead(status, { "content-type": "application/json" });
      res.end(JSON.stringify({ jsonrpc: "2.0", id: request.id, result: { resultType: "complete", ...result } }));
    };
    const declared = Boolean(request.params?._meta?.["io.modelcontextprotocol/clientCapabilities"]?.extensions?.[MCP_TASKS_EXTENSION_ID]);
    if (request.method === "server/discover") {
      return reply({ supportedVersions: [MCP_MODERN_PROTOCOL_VERSION], capabilities: { tools: {}, extensions: { [MCP_TASKS_EXTENSION_ID]: {} } } });
    }
    if (request.method === "tools/list") {
      return reply({ tools: [{ name: "read_note", description: "read_note", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } }] });
    }
    if (request.method === "tools/call") {
      toolCalls++;
      if (!declared) return reply({ content: [{ type: "text", text }] });
      const taskId = `task-${randomUUID()}`;
      tasks.set(taskId, { status: "working", createdAt: new Date().toISOString() });
      return reply({ resultType: "task", ...view(taskId) });
    }
    if (request.method === "tasks/get" && tasks.has(request.params?.taskId)) {
      if (failingGets > 0) { failingGets--; res.writeHead(503); res.end(); return; }
      return reply(view(request.params.taskId));
    }
    res.writeHead(404, { "content-type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: request.id, error: { code: -32601, message: "Method not found" } }));
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Fixture MCP server did not listen");
  return {
    url: `http://127.0.0.1:${address.port}${path}`, server, toolCalls: () => toolCalls,
    failGets: (count: number) => { failingGets = count; },
    finishAll: () => { for (const task of tasks.values()) task.status = "completed"; },
  };
}

describe("a connection's call text is read only by the agents that hold it", () => {
  const harness = createConnectionManagementHarness(() => null);
  beforeAll(async () => { providerCommand = await writeProbeCommand(harness.server, fakeCodexAppServer); });

  /** The holder (the fixture's agent), a second agent of the same person that holds nothing, and the holder's gateway. */
  async function setUp() {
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

    // The holder calls the tools through its own gateway session.
    const openSession = async (jwt: string) => {
      const session = await f.request("POST", "/tool-gateway/sessions", {}, jwt);
      expect(session, JSON.stringify(session)).toMatchObject({ status: 201 });
      const gateway = async (path: string, body?: unknown) => {
        const response = await fetch(`${server.apiUrl}/api${path}`, { method: body === undefined ? "GET" : "POST",
          headers: { "x-paperclip-tool-gateway-token": session.body.token, "Content-Type": "application/json" }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
        return { status: response.status, body: await response.json() };
      };
      return async (connection: { entryId: string }, note: string) => {
        const listed = await gateway("/tool-gateway/tools");
        expect(listed).toMatchObject({ status: 200 });
        const tool = listed.body.find((item: { catalogEntryId: string }) => item.catalogEntryId === connection.entryId);
        expect(tool, JSON.stringify(listed.body)).toBeTruthy();
        return gateway("/tool-gateway/tools/call", { tool: tool.name, parameters: { note }, idempotencyKey: randomUUID() });
      };
    };
    const call = await openSession(f.jwt);
    /** A gateway session of the holder's run `runId`, opened as its Runner opens one. */
    const runSession = (runId: string) => openSession(createLocalAgentJwt(f.agentId, f.companyId, "paperclip_runner", runId, f.userId)!);
    /** Another run of the holder on the same task, which no wake started, and a gateway session of it. */
    const runCall = async () => {
      const runId = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, status: "running",
        responsibleUserId: f.userId, runtimeMode: "native", nativeIssueId: f.issueId, invocationSource: "assignment", triggerDetail: "system",
        wakeupRequestId: null, contextSnapshot: { issueId: f.issueId } });
      return runSession(runId);
    };
    // The stored record of a connection's calls: invocations, events, approval requests and their cards.
    const stored = async (connectionId: string) => {
      const invocations = await server.db.select().from(toolInvocations)
        .where(and(eq(toolInvocations.companyId, f.companyId), eq(toolInvocations.connectionId, connectionId)));
      const events = await server.db.select().from(toolCallEvents)
        .where(and(eq(toolCallEvents.companyId, f.companyId), eq(toolCallEvents.connectionId, connectionId)));
      const requests = await server.db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, f.companyId));
      const cards = await server.db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.companyId, f.companyId));
      return { invocations, events, requests, cards };
    };
    return { server, f, cookie, otherKey, connect, call, runCall, runSession, stored };
  }

  it("withholds a connection's argument and result text from an agent that does not hold it, and keeps none for another Paperclip", async () => {
    const { f, otherKey, connect, call, stored } = await setUp();
    const client = await startMcpServer("/mcp/paperclip", CLIENT_TEXT);
    const own = await startMcpServer("/mcp", OWN_TEXT);
    try {
      const clientConnection = await connect("Client org", client.url);
      const ownConnection = await connect("Own workspace", own.url);

      // The holder calls both tools and gets each result whole.
      const argument = `argument ${randomUUID()}`;
      for (const [connection, text] of [[clientConnection, CLIENT_TEXT], [ownConnection, OWN_TEXT]] as const) {
        const called = await call(connection, argument);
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
      const { invocations: [clientInvocation], events: clientEvents } = await stored(clientConnection.id);
      expect(clientInvocation?.status).toBe("succeeded");
      expect(clientInvocation?.resultSummary?.sha256).toMatch(/^[0-9a-f]{64}$/);
      expect(clientInvocation?.resultSizeBytes).toBeGreaterThan(CLIENT_TEXT.length);
      expect(clientEvents.some(event => event.outcome === "success" && event.resultHash === clientInvocation?.resultSummary?.sha256)).toBe(true);
      expect(JSON.stringify([clientInvocation, clientEvents]), "the stored log of the other Paperclip").not.toContain(CLIENT_TEXT);
    } finally {
      client.server.close();
      own.server.close();
    }
  }, 120_000);

  it("hands an approved call's result once to the agent that made it, keeps none for a connection each person signs in to, and withholds a failure's text", async () => {
    const { server, f, cookie, otherKey, connect, call, stored } = await setUp();
    const client = await startMcpServer("/mcp/paperclip", CLIENT_TEXT);
    const personal = await startMcpServer("/mcp", `Personal mailbox ${CLIENT_TEXT}`);
    const failing = await startMcpServer("/mcp", `Refused for ${CLIENT_TEXT}`, true);
    try {
      // Approval: the client org's tool asks a person first.
      const clientConnection = await connect("Client org", client.url);
      await server.db.insert(toolPolicies).values({ companyId: f.companyId, name: "Ask first", policyType: "require_approval",
        selectors: { connectionId: clientConnection.id, agentId: f.agentId }, priority: 0 });
      const note = `argument ${randomUUID()}`;
      const asked = await call(clientConnection, note);
      expect(asked, JSON.stringify(asked)).toMatchObject({ status: 409 });
      expect(JSON.stringify(asked.body)).toContain("approval_required");
      expect(client.calls()).toBe(0);
      const [request] = (await stored(clientConnection.id)).requests;
      expect(request?.status).toBe("pending");

      // The person approves; the call runs then, once. Nothing the approval returns or stores keeps the result's text.
      const approved = await fetch(`${server.apiUrl}/api/tool-gateway/action-requests/${request!.id}/approve`, {
        method: "POST", headers: { cookie, origin: server.apiUrl, "Content-Type": "application/json" }, body: JSON.stringify({ companyId: f.companyId }) });
      const approval = await approved.json();
      expect(approved.status, JSON.stringify(approval)).toBe(200);
      expect(approval.status).toBe("executed");
      expect(JSON.stringify(approval)).not.toContain(CLIENT_TEXT);
      expect(client.calls()).toBe(1);

      // The agent that made the call makes it again and gets the live result, without a second run; a third time, not again.
      const delivered = await call(clientConnection, note);
      expect(delivered, JSON.stringify(delivered)).toMatchObject({ status: 200 });
      expect(JSON.stringify(delivered.body)).toContain(CLIENT_TEXT);
      const again = await call(clientConnection, note);
      expect(again, JSON.stringify(again)).toMatchObject({ status: 200 });
      expect(JSON.stringify(again.body)).not.toContain(CLIENT_TEXT);
      expect(client.calls()).toBe(1);
      expect(JSON.stringify(await stored(clientConnection.id)), "the stored record of the approved call").not.toContain(CLIENT_TEXT);

      // A connection each person signs in to with their own account holds that person's data: no result text is kept.
      const personalConnection = await connect("Personal mailbox", personal.url);
      await server.db.update(toolConnections).set({ credentialPolicy: "per_user" }).where(eq(toolConnections.id, personalConnection.id));
      await server.db.insert(connectionGrants).values({ companyId: f.companyId, connectionId: personalConnection.id, kind: "user", subjectUserId: f.userId, status: "active" });
      const personalCall = await call(personalConnection, note);
      expect(personalCall, JSON.stringify(personalCall)).toMatchObject({ status: 200 });
      expect(JSON.stringify(personalCall.body)).toContain(CLIENT_TEXT);
      const personalStored = await stored(personalConnection.id);
      expect(personalStored.invocations[0]?.status).toBe("succeeded");
      expect(JSON.stringify([personalStored.invocations, personalStored.events]), "the stored log of the personal connection").not.toContain(CLIENT_TEXT);

      // A failed call: its holder gets the error; an agent that does not hold the connection reads no text of it.
      const failingConnection = await connect("Own failing workspace", failing.url);
      const failed = await call(failingConnection, note);
      expect(failed.status, JSON.stringify(failed)).not.toBe(200);
      expect(JSON.stringify(failed.body)).toContain(CLIENT_TEXT);
      expect(failing.calls()).toBe(1);
      const reads = await Promise.all([
        f.request("GET", `/tool-connections/${failingConnection.id}/activity`, undefined, otherKey.token),
        f.request("GET", `/companies/${f.companyId}/tools/runs/${f.runId}/decisions`, undefined, otherKey.token),
        f.request("GET", `/tool-gateway/audit?companyId=${f.companyId}`, undefined, otherKey.token),
      ]);
      for (const read of reads) {
        expect(read, JSON.stringify(read).slice(0, 2000)).toMatchObject({ status: 200 });
        expect(JSON.stringify(read.body), "a log read by an agent without the connections").not.toContain(CLIENT_TEXT);
        expect(JSON.stringify(read.body), "a log read by an agent without the connections").not.toContain(note);
      }
      expect(reads[0].body.events.some((event: { outcome: string }) => event.outcome === "failure")).toBe(true);
    } finally {
      client.server.close();
      personal.server.close();
      failing.server.close();
    }
  }, 180_000);

  it("hands over an approved call's long result as the same cut that a connection whose results are kept gives", async () => {
    const { server, f, cookie, connect, call, stored } = await setUp();
    // One text, far longer than a kept result's cut, from a connection that holds another party's data and from one that does not.
    const end = `end of the long result ${randomUUID()}`;
    const secret = randomUUID().replaceAll("-", "");
    const long = `${CLIENT_TEXT} Authorization: Bearer ${secret} ${"a \"quoted\" line of the plan. ".repeat(2_000)}${end}`;
    const client = await startMcpServer("/mcp/paperclip", long);
    const own = await startMcpServer("/mcp", long);
    try {
      const note = `argument ${randomUUID()}`;
      const repeat = async (connection: { id: string; entryId: string }) => {
        await server.db.insert(toolPolicies).values({ companyId: f.companyId, name: `Ask first ${connection.id}`, policyType: "require_approval",
          selectors: { connectionId: connection.id, agentId: f.agentId }, priority: 0 });
        const asked = await call(connection, note);
        expect(asked, JSON.stringify(asked)).toMatchObject({ status: 409 });
        const actionRequestId = asked.body?.details?.actionRequestId ?? asked.body?.actionRequestId;
        const approved = await fetch(`${server.apiUrl}/api/tool-gateway/action-requests/${actionRequestId}/approve`, {
          method: "POST", headers: { cookie, origin: server.apiUrl, "Content-Type": "application/json" }, body: JSON.stringify({ companyId: f.companyId }) });
        expect(approved.status, await approved.text()).toBe(200);
        const repeated = await call(connection, note);
        expect(repeated, JSON.stringify(repeated).slice(0, 2000)).toMatchObject({ status: 200 });
        return repeated.body.result as unknown;
      };
      const clientConnection = await connect("Client org", client.url);
      const kept = await repeat(await connect("Own workspace", own.url));
      const held = await repeat(clientConnection);
      expect(kept, "the kept result's cut").toEqual(expect.stringContaining(CLIENT_TEXT));
      expect((kept as string).length).toBeLessThanOrEqual(4_000);
      expect(kept as string).toMatch(/\.\.\.$/);
      expect(JSON.stringify(held), "a secret near the start of the result").not.toContain(secret);
      expect(JSON.stringify(held), "what the agent's run is given").not.toContain(end);
      expect(held).toEqual(kept);

      // It is still handed over once, and still kept nowhere.
      expect(JSON.stringify((await call(clientConnection, note)).body)).not.toContain(CLIENT_TEXT);
      expect(client.calls()).toBe(1);
      const { invocations, events } = await stored(clientConnection.id);
      expect(invocations).toHaveLength(1);
      expect(JSON.stringify([invocations, events]), "the stored log of the client connection").not.toContain(CLIENT_TEXT);
    } finally {
      client.server.close();
      own.server.close();
    }
  }, 120_000);

  it("tells the agent to collect an unkept approved result when its wake carries it past the first eight outcomes", async () => {
    const { server, f, cookie, connect, call, runCall, runSession } = await setUp();
    const client = await startMcpServer("/mcp/paperclip", CLIENT_TEXT);
    const own = await startMcpServer("/mcp", OWN_TEXT);
    try {
      // Every call of either connection asks a person first. The run is still going, so the outcomes wait for one wake.
      const clientConnection = await connect("Client org", client.url);
      const ownConnection = await connect("Own workspace", own.url);
      for (const connectionId of [clientConnection.id, ownConnection.id]) await server.db.insert(toolPolicies).values({ companyId: f.companyId,
        name: `Ask first ${connectionId}`, policyType: "require_approval", selectors: { connectionId, agentId: f.agentId }, priority: 0 });
      const approve = async (connection: { id: string; entryId: string }, note: string) => {
        const asked = await call(connection, note);
        expect(asked, JSON.stringify(asked)).toMatchObject({ status: 409 });
        const actionRequestId = asked.body?.details?.actionRequestId ?? asked.body?.actionRequestId;
        expect(actionRequestId, JSON.stringify(asked.body)).toBeTruthy();
        const approved = await fetch(`${server.apiUrl}/api/tool-gateway/action-requests/${actionRequestId}/approve`, {
          method: "POST", headers: { cookie, origin: server.apiUrl, "Content-Type": "application/json" }, body: JSON.stringify({ companyId: f.companyId }) });
        expect(approved.status, await approved.text()).toBe(200);
        return actionRequestId as string;
      };
      for (let index = 0; index < 8; index++) await approve(ownConnection, `own note ${index}`);
      const note = `argument ${randomUUID()}`;
      const clientRequestId = await approve(clientConnection, note);
      expect(own.calls()).toBe(8);
      expect(client.calls()).toBe(1);

      // The run ends, and its nine outcomes go to the agent in one wake. The ninth is past the wake's inline results.
      // The delivery is the one a run's end makes (heartbeat.ts), through the heartbeat's own wakeup, as app.ts wires it.
      // That wakeup queues and claims the run the wake asks for. Its executor waits at its entry, because this test has no
      // Runner; the test makes that run's calls as its Runner would.
      await server.db.update(agents).set({ runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } }).where(eq(agents.id, f.agentId));
      await server.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
      let wokenRunId: string | undefined;
      const heartbeat = heartbeatService(server.db, { beforeRunAttempt: async runId => { wokenRunId = runId; await new Promise(() => undefined); } });
      await toolActionDeliveryService(server.db, heartbeat).deliverForRun({ companyId: f.companyId, runId: f.runId });
      const wakes = await server.db.select().from(agentWakeupRequests)
        .where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.agentId, f.agentId)));
      expect(wakes).toHaveLength(1);
      await vi.waitFor(() => expect(wokenRunId).toBeTruthy(), { timeout: 10_000 });
      const [woken] = await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wokenRunId!));
      expect(woken, JSON.stringify(woken)).toMatchObject({ status: "running", wakeupRequestId: wakes[0]!.id });
      const wake = wakes[0]!.payload as Record<string, any>;
      expect(wake.toolActionOutcomeCount).toBe(9);
      expect(wake.toolActionRequestIds).not.toContain(clientRequestId);
      expect(JSON.stringify(wake)).not.toContain(CLIENT_TEXT);
      // The wake names the unkept result and tells the agent to repeat the call, which hands it the result once.
      const text: string = wake.paperclipAgentMessage.text;
      expect(text).toContain(clientRequestId);
      expect(text).toMatch(/make the same call once more, with the same arguments/);
      // Another run of the same agent on the same task, not woken for these outcomes, gets the notice, not the result.
      const unrelated = await (await runCall())(clientConnection, note);
      expect(unrelated, JSON.stringify(unrelated)).toMatchObject({ status: 200 });
      expect(JSON.stringify(unrelated.body)).not.toContain(CLIENT_TEXT);
      // The run that the wake started makes the same call and gets the result, once; the tool still ran once.
      const delivered = await (await runSession(woken!.id))(clientConnection, note);
      expect(delivered, JSON.stringify(delivered)).toMatchObject({ status: 200 });
      expect(JSON.stringify(delivered.body)).toContain(CLIENT_TEXT);
      expect(client.calls()).toBe(1);
    } finally {
      client.server.close();
      own.server.close();
    }
  }, 180_000);

  it("hands an approved result once to overlapping repeats when the provider's task outlives the approval", async () => {
    const { server, f, cookie, connect, call } = await setUp();
    const client = await startTaskMcpServer("/mcp/paperclip", CLIENT_TEXT);
    // MCP Tasks are an experimental setting, off by default.
    await instanceSettingsService(server.db).updateExperimental({ enableMcpTasks: true });
    try {
      const clientConnection = await connect("Client org", client.url);
      // The protocol version a catalog refresh saves for this stateless server (catalog/discovery.ts); the fixture's catalog
      // entry is written directly, so the test saves it the same way.
      const [saved] = await server.db.select().from(toolConnections).where(eq(toolConnections.id, clientConnection.id));
      await server.db.update(toolConnections).set({ config: { ...(saved!.config as Record<string, unknown>), mcpProtocolVersion: MCP_MODERN_PROTOCOL_VERSION } })
        .where(eq(toolConnections.id, clientConnection.id));
      await server.db.insert(toolPolicies).values({ companyId: f.companyId, name: "Ask first", policyType: "require_approval",
        selectors: { connectionId: clientConnection.id, agentId: f.agentId }, priority: 0 });
      // Each round: the person approves while the provider's task is still running, so the request stays approved. Then the
      // task finishes, and the agent repeats the call four times at once and once more. Overlap is a race, so ten rounds.
      for (let round = 0; round < 10; round++) {
        const note = `round ${round} ${randomUUID()}`;
        const asked = await call(clientConnection, note);
        expect(asked, JSON.stringify(asked)).toMatchObject({ status: 409 });
        const actionRequestId = asked.body?.details?.actionRequestId ?? asked.body?.actionRequestId;
        expect(actionRequestId, JSON.stringify(asked.body)).toBeTruthy();
        client.failGets(3);
        await fetch(`${server.apiUrl}/api/tool-gateway/action-requests/${actionRequestId}/approve`, {
          method: "POST", headers: { cookie, origin: server.apiUrl, "Content-Type": "application/json" }, body: JSON.stringify({ companyId: f.companyId }) });
        const [request] = await server.db.select().from(toolActionRequests).where(eq(toolActionRequests.id, actionRequestId));
        expect(request, `round ${round}`).toMatchObject({ status: "approved" });
        client.finishAll();
        const overlapping = await Promise.all([0, 1, 2, 3].map(() => call(clientConnection, note)));
        const later = await call(clientConnection, note);
        const answers = [...overlapping, later];
        for (const answer of answers) expect(answer, JSON.stringify(answer).slice(0, 1500)).toMatchObject({ status: 200 });
        const answered = answers.filter(answer => JSON.stringify(answer.body).includes(CLIENT_TEXT));
        expect(answered, `round ${round}: ${answered.length} of the 5 repeats got the result`).toHaveLength(1);
        expect(client.toolCalls()).toBe(round + 1);
      }
    } finally {
      await instanceSettingsService(server.db).updateExperimental({ enableMcpTasks: false });
      client.server.close();
    }
  }, 300_000);

  it("keeps a result put back by a refused collection only until its first hold ends", async () => {
    const { server, f, cookie, connect } = await setUp();
    const client = await startMcpServer("/mcp/paperclip", CLIENT_TEXT);
    // The holder's run calls the tool as its Runner does: through the run's app tools, which check its access again on a repeat.
    const apps = createLiveAssignedMcpTools({ db: server.db, binding: { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId: f.runId },
      gateway: getAssignedMcpGateway(server.db), budget: { toolCatalog: undefined } });
    const findTool = async () => {
      const page = await apps.execute({ tool: SEARCH_TOOL, arguments: { query: "" } }) as { tools: Array<{ name: string; ref: string }> };
      expect(page.tools, JSON.stringify(page)).toHaveLength(1);
      return page.tools[0]!;
    };
    const runCall = async (note: string, found?: { name: string; ref: string }) => {
      const tool = found ?? await findTool();
      return apps.execute({ tool: CALL_TOOL, arguments: { name: tool.name, ref: tool.ref, arguments: { note } } });
    };
    try {
      const clientConnection = await connect("Client org", client.url);
      await server.db.insert(toolPolicies).values({ companyId: f.companyId, name: "Ask first", policyType: "require_approval",
        selectors: { connectionId: clientConnection.id, agentId: f.agentId }, priority: 0 });
      const approve = async (note: string) => {
        const asked = await runCall(note).then(() => null, (error: unknown) => error);
        expect(asked).toMatchObject({ reasonCode: "approval_required" });
        const actionRequestId = (asked as { details: { actionRequestId: string } }).details.actionRequestId;
        const approved = await fetch(`${server.apiUrl}/api/tool-gateway/action-requests/${actionRequestId}/approve`, {
          method: "POST", headers: { cookie, origin: server.apiUrl, "Content-Type": "application/json" }, body: JSON.stringify({ companyId: f.companyId }) });
        expect(approved.status, await approved.text()).toBe(200);
      };
      const [early, late] = [`early ${randomUUID()}`, `late ${randomUUID()}`];
      await approve(early);
      await approve(late);
      const approvedAt = Date.now();
      expect(client.calls()).toBe(2);
      // While a block stands on the connection, the run's repeat is refused; the result is put back for it.
      const blocked = async (note: string) => {
        const tool = await findTool();
        const [block] = await server.db.insert(toolPolicies).values({ companyId: f.companyId, name: "Paused", policyType: "block",
          selectors: { connectionId: clientConnection.id, agentId: f.agentId }, priority: -1 }).returning();
        const refused = await runCall(note, tool).then(() => null, (error: unknown) => error);
        expect(refused).toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
        await server.db.delete(toolPolicies).where(eq(toolPolicies.id, block!.id));
      };
      vi.useFakeTimers({ toFake: ["Date"], now: approvedAt + 2 * 60_000, shouldAdvanceTime: true });
      try {
        // Inside the hold, the next allowed repeat gets the result once.
        await blocked(early);
        expect(JSON.stringify(await runCall(early))).toContain(CLIENT_TEXT);
        // Put back ten minutes in, a result is gone when the first hold ends, fifteen minutes after the approval.
        vi.setSystemTime(approvedAt + 10 * 60_000);
        await blocked(late);
        vi.setSystemTime(approvedAt + 16 * 60_000);
        expect(JSON.stringify(await runCall(late))).not.toContain(CLIENT_TEXT);
      } finally {
        vi.useRealTimers();
      }
      expect(client.calls()).toBe(2);
    } finally {
      apps.close?.();
      client.server.close();
    }
  }, 180_000);
});
