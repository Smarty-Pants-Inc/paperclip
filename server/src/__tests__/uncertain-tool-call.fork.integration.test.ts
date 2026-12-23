import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, companies, connectionGrants, createDb, heartbeatRuns, issues, toolApplications, toolCallEvents,
  toolCatalogEntries, toolConnections, toolInvocations, toolActionRequests, toolPolicies, toolProfileBindings, toolProfiles,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { credentialDestinations } from "../services/connection-credential-destination.js";
import { unresolvedRecoveryToolInvocation } from "../services/recovery-effect-receipts.js";
import { createToolGatewayService, ToolGatewayHttpError } from "../services/tool-gateway.js";
import { recordingDb } from "./helpers/tool-gateway-listing-fixture.js";

const support = await getEmbeddedPostgresTestSupport();
const FENCED = "recovery_effect_outcome_unresolved";

/** What the MCP server does with one `tools/call`, which it has carried out by then: an HTTP status, an answer, or nothing at all. */
type Answer = number | "ok" | "silence" | "rpc_error" | "scope";

/** A real MCP server on loopback that keeps its sessions in memory, as a restarted one loses them. `sessions: false` gives none out. */
async function mcpServer(keepsSessions = true) {
  let sessions = new Set<string>();
  let answer: Answer = "ok", handshake = true, ping: number | null = null;
  const calls: Array<{ name: string; arguments: unknown }> = [];
  const server = createServer(async (req, res) => {
    let raw = "";
    for await (const chunk of req) raw += chunk;
    const json = (status: number, value: unknown, headers: Record<string, string> = {}) => {
      res.writeHead(status, { "content-type": "application/json", ...headers });
      res.end(JSON.stringify(value));
    };
    if (req.method !== "POST") { res.writeHead(405).end(); return; }
    const rpc = JSON.parse(raw) as { id?: unknown; method?: string; params?: { name: string; arguments: unknown } };
    if (rpc.method === "initialize") {
      if (!handshake) return json(503, { error: "starting" });
      const id = randomUUID();
      sessions.add(id);
      return json(200, { jsonrpc: "2.0", id: rpc.id, result: { protocolVersion: "2025-06-18", capabilities: { tools: {} },
        serverInfo: { name: "fixture", version: "1" } } }, keepsSessions ? { "mcp-session-id": id } : {});
    }
    if (rpc.method !== "tools/call" && rpc.method !== "ping") { res.writeHead(202).end(); return; }
    if (keepsSessions && !sessions.has(String(req.headers["mcp-session-id"]))) return json(404, { error: "Session not found" });
    if (rpc.method === "ping") return ping ? json(ping, { error: "refused" }) : json(200, { jsonrpc: "2.0", id: rpc.id, result: {} });
    calls.push(rpc.params!);
    if (typeof answer === "number") return json(answer, { error: "refused" });
    if (answer === "scope") return json(403, { error: "refused" }, { "www-authenticate": 'Bearer error="insufficient_scope"' });
    if (answer === "silence") return;
    if (answer === "rpc_error") return json(200, { jsonrpc: "2.0", id: rpc.id, error: { code: -32603, message: "internal error" } });
    json(200, { jsonrpc: "2.0", id: rpc.id, result: { content: [{ type: "text", text: "done" }] } });
  });
  await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
  const port = (server.address() as AddressInfo).port;
  return {
    url: `http://127.0.0.1:${port}/mcp`, calls,
    answers: (next: Answer) => { answer = next; },
    handshakes: (next: boolean) => { handshake = next; },
    /** What it answers to a ping in a session that it knows. */
    pings: (next: number) => { ping = next; },
    restart: () => { sessions = new Set(); },
    /** Nothing listens any more: a connection is refused. */
    down: () => new Promise<void>(resolve => { server.closeAllConnections(); server.close(() => resolve()); }),
    up: () => new Promise<void>(resolve => server.listen(port, "127.0.0.1", resolve)),
    close: () => new Promise<void>(resolve => { server.closeAllConnections(); server.close(() => resolve()); }),
  };
}

/**
 * A run that continues an earlier one may not repeat a change outside whose outcome nobody knows. A call that was
 * certainly not carried out is no such change, and a call that is held back says what may be done instead.
 * The gateway, its HTTP client, its log and PostgreSQL are real; the MCP server is a fixture on loopback.
 */
describe.skipIf(!support.supported)("a call of a continued run after an earlier call that failed", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let remote!: Awaited<ReturnType<typeof mcpServer>>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-uncertain-tool-call-");
    db = createDb(temporary.connectionString);
  }, 90_000);
  afterEach(async () => { await remote?.close(); });
  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  /** A task whose agent holds one connection with one tool. */
  async function task(input: {
    toolName?: string; risk?: "write" | "destructive"; annotations?: Record<string, unknown>; config?: Record<string, unknown>; host?: string; sessions?: boolean;
  } = {}) {
    remote = await mcpServer(input.sessions);
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const risk = input.risk ?? "write", toolName = input.toolName ?? "save_note";
    await db.insert(companies).values({ id: companyId, name: "Uncertain", issuePrefix: `UN${companyId.slice(0, 5).toUpperCase()}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", role: "engineer", adapterType: "process",
      adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep notes", status: "in_progress", assigneeAgentId: agentId });
    const [application] = await db.insert(toolApplications).values({ companyId, applicationKey: `app-${randomUUID().slice(0, 8)}`,
      name: "Notes", type: "mcp_http", status: "active" }).returning();
    const config = { url: remote.url.replace("127.0.0.1", input.host ?? "127.0.0.1"), mcpSessionRequired: true, ...input.config };
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: "Notes",
      uid: `test/${randomUUID()}`, transport: "mcp_remote", status: "active", enabled: true, healthStatus: "ok",
      config, transportConfig: config, credentialDestinations: credentialDestinations(config), credentialRefs: [], credentialSecretRefs: [] }).returning();
    await db.insert(connectionGrants).values({ companyId, connectionId: connection!.id, kind: "organization",
      credentialSecretRefs: [], status: "active", isDefault: true });
    await db.insert(toolCatalogEntries).values({ companyId, applicationId: application!.id, connectionId: connection!.id,
      entryKind: "tool", name: toolName, toolName, title: toolName, description: toolName,
      inputSchema: { type: "object", properties: { text: { type: "string" } }, required: ["text"] },
      annotations: { readOnlyHint: false, ...input.annotations }, riskLevel: risk, isReadOnly: false,
      isWrite: risk === "write", isDestructive: risk === "destructive", status: "active", versionHash: randomUUID() });
    const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: `all-${randomUUID()}`, name: "All", defaultAction: "allow" }).returning();
    await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agentId });

    const gateway = createToolGatewayService(db, { toolActionSigningSecret: "test-tool-action-signing-secret" });
    let started = Date.now() - 3_600_000;
    /** A run on the task, later than the one before; `continues` makes it go on from that run. */
    const run = async (continues: string | null = null) => {
      const [row] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, status: "running",
        retryOfRunId: continues, contextSnapshot: { issueId }, createdAt: new Date(started += 60_000) }).returning();
      const session = await gateway.createSession({ companyId, agentId, runId: row!.id });
      const tool = (await gateway.listToolsForSession(session.token)).find(item => item.connectionId === connection!.id)!;
      return {
        id: row!.id, toolName: tool.name,
        call: (text: string, timeoutMs?: number) => gateway.executeTool({ sessionToken: session.token, tool: tool.name,
          parameters: { text }, ...(timeoutMs ? { timeoutMs } : {}) }),
        fail: async (finishedAt = new Date()) => {
          await db.update(heartbeatRuns).set({ status: "failed", finishedAt }).where(eq(heartbeatRuns.id, row!.id));
          return finishedAt;
        },
      };
    };
    /** A refused sign-in marks the connection unhealthy, which hides its tools until somebody has seen to it. */
    const healthy = () => db.update(toolConnections).set({ healthStatus: "ok" }).where(eq(toolConnections.id, connection!.id));
    /** An earlier run makes the call `earlier`, which ends as `answer` says; a later run continues it. */
    const continued = async (answer: Answer, timeoutMs?: number) => {
      const first = await run();
      remote.answers(answer);
      await expect(first.call("earlier", timeoutMs)).rejects.toBeInstanceOf(ToolGatewayHttpError);
      const finishedAt = await first.fail();
      remote.answers("ok");
      await healthy();
      return { first, finishedAt, next: await run(first.id) };
    };
    const change = (actorType: "user" | "agent", createdAt: Date) => db.insert(activityLog).values({ companyId, actorType,
      actorId: actorType === "agent" ? agentId : "board", action: "issue.comment_added", entityType: "issue", entityId: issueId, createdAt });
    return { companyId, agentId, issueId, connection: connection!, run, continued, change, healthy, gateway };
  }

  const fenced = { status: 409, reasonCode: FENCED };
  const notes = () => remote.calls.map(call => (call.arguments as { text: string }).text);

  it("saves another note, and the same one, after the server had lost its session (404)", async () => {
    const { run } = await task();
    const first = await run();
    await first.call("before the restart");
    remote.restart();
    await expect(first.call("lost")).rejects.toMatchObject({ reasonCode: "mcp_remote_status", details: { status: 404, sessionExpired: true } });
    await first.fail();
    const next = await run(first.id);
    await expect(next.call("another")).resolves.toMatchObject({ status: "completed" });
    await expect(next.call("lost")).resolves.toMatchObject({ status: "completed" });
    expect(notes()).toEqual(["before the restart", "another", "lost"]);
  });

  it("judges a save of a run from before this rule by its log line: no handshake, no connection, or nothing that proves it", async () => {
    const { companyId, agentId, issueId, connection, run } = await task({ toolName: "retain" });
    /** The row and the log line as the server before this change wrote them. */
    const earlierSave = async (...attempts: Array<{ response?: Record<string, unknown>; error: Record<string, unknown> }>) => {
      const earlier = await run();
      const executions = attempts.map(({ response, error }) => ({ transport: "mcp_remote", request: { protocol: "MCP JSON-RPC 2.0", httpMethod: "POST", endpoint: remote.url, mcpMethod: "tools/call",
        requestId: `paperclip-tool-${randomUUID()}`, upstreamToolName: "retain", dispatched: true }, ...(response ? { response } : {}),
        error: { code: null, stack: null, cause: null, name: "Error", ...error }, deadline: { timeoutMs: 30_000, aborted: false } }));
      const errorMessage = String(attempts[0]!.error.message);
      const [row] = await db.insert(toolInvocations).values({ companyId, agentId, issueId, runId: earlier.id, connectionId: connection.id,
        toolName: earlier.toolName, upstreamToolName: "retain", providerType: "mcp_remote_http", riskLevel: "write", argumentsHash: "a".repeat(64),
        policyDecision: "allow", status: "failed", errorCode: "mcp_remote_status", errorMessage,
        startedAt: new Date(), completedAt: new Date() }).returning();
      for (const execution of executions) await db.insert(toolCallEvents).values({ companyId, agentId, issueId, runId: earlier.id, connectionId: connection.id, invocationId: row!.id,
        eventType: "call_failed", outcome: "failure", toolName: earlier.toolName, decision: "allow", reasonCode: "mcp_remote_status",
        errorCode: "mcp_remote_status", errorMessage,
        metadata: { gatewayId: null, projectId: null, gatewayName: null, identityContextId: null, execution } });
      await earlier.fail();
      return earlier;
    };
    const answered = (httpStatus: number, message = "Remote MCP server returned an HTTP error", more = {}) =>
      ({ response: { httpStatus, contentType: "application/json", bodySizeBytes: 31, upstreamRequestId: null, ...more }, error: { message } });
    const noHandshake = { error: { name: "McpHttpInitializationError", message: "Remote MCP server rejected initialization with HTTP 503" } };
    const noConnection = { error: { name: "TypeError", message: "fetch failed", cause: { name: "Error", message: "connect ECONNREFUSED", code: "ECONNREFUSED", stack: null, cause: null } } };
    for (const attempt of [noHandshake, noConnection]) {
      const earlier = await earlierSave(attempt), next = await run(earlier.id);
      await expect(next.call("a note")).resolves.toMatchObject({ status: "completed" });
      await next.fail();
    }
    // Tried twice under one row: only the second try is proven. And an answer alone proves nothing, a lost session included: nobody asked twice.
    const cut = { error: { message: "read ECONNRESET", code: "ECONNRESET" } };
    const expired = "Remote MCP session expired. Retry the action explicitly to start a new session.";
    for (const attempts of [[cut, answered(404, expired, { sessionGone: true })], [answered(404, expired)], [answered(404)], [answered(400)]]) {
      const earlier = await earlierSave(...attempts), next = await run(earlier.id);
      await expect(next.call("another note")).rejects.toMatchObject(fenced);
      await db.delete(toolInvocations).where(eq(toolInvocations.runId, earlier.id));
      await next.fail();
    }
    expect(notes()).toEqual(["a note", "a note"]);
  });

  it.each([400, 401, 403, "scope", 404, 408, 409, 410, 413, 422, 429, 500, 502, 503, "rpc_error"] as const)(
    "holds back a call after a server that had saved the note and then answered %s: the note is there once", async answer => {
      const { continued } = await task();
      const { next } = await continued(answer);
      await expect(next.call("earlier")).rejects.toMatchObject(fenced);
      await expect(next.call("other words")).rejects.toMatchObject(fenced);
      expect(notes()).toEqual(["earlier"]);
    });

  it("holds back a call after a 404 when the question about the session gets another error", async () => {
    const { continued } = await task();
    remote.pings(503);
    const { next } = await continued(404);
    await expect(next.call("earlier")).rejects.toMatchObject(fenced);
    expect(notes()).toEqual(["earlier"]);
  });

  it("holds back a call after a 404 of a server that keeps no sessions: it names no lost session", async () => {
    const { continued } = await task({ sessions: false });
    const { next } = await continued(404);
    await expect(next.call("earlier")).rejects.toMatchObject(fenced);
    expect(notes()).toEqual(["earlier"]);
  });

  it.each(["127.0.0.1", "localhost"])("does not hold back a call after a connection that was never opened (%s)", async host => {
    const { run } = await task({ host });
    const first = await run();
    await first.call("before");
    await remote.down();
    await expect(first.call("lost")).rejects.toMatchObject({ reasonCode: "mcp_remote_fetch_failed" });
    await first.fail();
    await remote.up();
    const next = await run(first.id);
    await expect(next.call("lost")).resolves.toMatchObject({ status: "completed" });
  });

  it("does not hold back a call after a handshake that failed: the call never left", async () => {
    const { continued } = await task();
    remote.handshakes(false);
    const { next } = await continued("ok");
    remote.handshakes(true);
    await expect(next.call("earlier")).resolves.toMatchObject({ status: "completed" });
    expect(notes()).toEqual(["earlier"]);
  });

  it("does not hold back a call that the gateway itself refused before anything was sent", async () => {
    const { run, connection, healthy } = await task();
    const first = await run();
    // The credential is gone: the gateway refuses the admitted call before it opens a connection.
    const [grant] = await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, connection.id));
    await db.update(connectionGrants).set({ credentialSecretRefs: [{ secretId: randomUUID(), configPath: "oauth.access_token",
      versionSelector: "latest", required: true }] }).where(eq(connectionGrants.id, grant!.id));
    await expect(first.call("lost")).rejects.toBeInstanceOf(ToolGatewayHttpError);
    const [row] = await db.select().from(toolInvocations).where(eq(toolInvocations.runId, first.id));
    expect(row).toMatchObject({ status: "failed", startedAt: expect.any(Date) });
    await first.fail();
    await db.update(connectionGrants).set({ credentialSecretRefs: [] }).where(eq(connectionGrants.id, grant!.id));
    await healthy();
    const next = await run(first.id);
    await expect(next.call("lost")).resolves.toMatchObject({ status: "completed" });
    expect(notes()).toEqual(["lost"]);
  });

  it.each([["a lost session", false], [400, true], [503, true]] as const)("judges a call that a person had approved by the server's answer too (%s, held: %s)", async (answer, held) => {
    const { companyId, connection, run, gateway } = await task();
    const [policy] = await db.insert(toolPolicies).values({ companyId, name: "Ask first", policyType: "require_approval",
      selectors: { connectionId: connection.id }, priority: 10 }).returning();
    const first = await run();
    await expect(first.call("earlier")).rejects.toMatchObject({ reasonCode: "approval_required" });
    const [request] = await db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, companyId));
    if (typeof answer === "number") remote.answers(answer);
    else {
      // The session was opened by a call of another tool of this agent, and the server has restarted since.
      await db.update(toolPolicies).set({ enabled: false }).where(eq(toolPolicies.id, policy!.id));
      await first.call("before the restart");
      await db.update(toolPolicies).set({ enabled: true }).where(eq(toolPolicies.id, policy!.id));
      remote.restart();
    }
    await expect(gateway.approveActionRequest({ companyId, actionRequestId: request!.id, actor: { userId: "reviewer" } }))
      .resolves.toMatchObject({ status: "failed" });
    await first.fail();
    remote.answers("ok");
    await db.delete(toolPolicies).where(eq(toolPolicies.id, policy!.id));
    const next = await run(first.id);
    if (held) await expect(next.call("another")).rejects.toMatchObject(fenced);
    else await expect(next.call("another")).resolves.toMatchObject({ status: "completed" });
  });

  it("holds back a call after a time-out, with the same words and with others, although the tool calls itself harmless", async () => {
    // The word comes from the other server; a mail server can say it too.
    const { continued } = await task({ toolName: "send_mail",
      annotations: { idempotentHint: true, destructiveHint: false, openWorldHint: false } });
    const { next } = await continued("silence", 300);
    await expect(next.call("earlier")).rejects.toMatchObject(fenced);
    await expect(next.call("earlier, once more")).rejects.toMatchObject(fenced);
    expect(notes()).toEqual(["earlier"]);
  });

  it("tells the agent what it may do, and leaves a row for the call it held back", async () => {
    const { continued, companyId, change } = await task();
    const { first, finishedAt, next } = await continued("silence", 300);
    const refusal = await next.call("earlier").then(() => { throw new Error("the call went through"); }, error => error as ToolGatewayHttpError);
    expect(refusal).toMatchObject(fenced);
    expect(refusal.message).toMatch(/not sent/);
    expect(refusal.message).toMatch(/comment/);
    const [earlier] = await db.select().from(toolInvocations).where(eq(toolInvocations.runId, first.id));
    const rows = await db.select().from(toolInvocations).where(eq(toolInvocations.runId, next.id));
    expect(rows).toEqual([expect.objectContaining({ status: "denied", errorCode: FENCED, policyDecision: "deny", startedAt: null,
      idempotencyKey: null, argumentsHash: earlier!.argumentsHash, toolName: earlier!.toolName, connectionId: earlier!.connectionId })]);
    expect(refusal.details).toMatchObject({ invocationId: rows[0]!.id, unresolvedInvocationId: earlier!.id });
    const events = await db.select().from(toolCallEvents).where(eq(toolCallEvents.invocationId, rows[0]!.id));
    expect(events.filter(event => event.eventType === "call_denied")).toEqual([
      expect.objectContaining({ outcome: "denied", reasonCode: FENCED, metadata: expect.objectContaining({ unresolvedInvocationId: earlier!.id }) })]);
    expect(await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
      eq(activityLog.action, "tool_gateway.call_denied")))).toHaveLength(1);
    // The row claims nothing: the very same call goes through once a person has spoken.
    await change("user", new Date(finishedAt.getTime() + 1_000));
    await expect(next.call("earlier")).resolves.toMatchObject({ status: "completed" });
    expect(notes()).toEqual(["earlier", "earlier"]);
  });

  it("lets the call through only when a person has commented on the task after that run's end", async () => {
    const { continued, change } = await task();
    const { finishedAt, next } = await continued("silence", 300);
    await change("user", new Date(finishedAt.getTime() - 1_000));
    await change("agent", new Date(finishedAt.getTime() + 1_000));
    await expect(next.call("earlier")).rejects.toMatchObject(fenced);
    await change("user", new Date(finishedAt.getTime() + 2_000));
    await expect(next.call("earlier")).resolves.toMatchObject({ status: "completed" });
  });

  it("asks once when a person last acted, however many earlier calls are open", async () => {
    const { companyId, agentId, issueId, connection, run, change } = await task();
    let previous: string | null = null, toolName = "";
    const ids: string[] = [];
    for (let index = 0; index < 20; index += 1) {
      const earlier = await run(previous);
      ({ id: previous, toolName } = earlier);
      const [row] = await db.insert(toolInvocations).values({ companyId, agentId, issueId, runId: earlier.id, connectionId: connection.id, toolName,
        riskLevel: "write", status: "timed_out", startedAt: new Date(Date.now() - 60_000 + index) }).returning();
      ids.push(row!.id);
      await earlier.fail(new Date(Date.now() - 30_000 + index * 1_000));
    }
    const next = await run(previous), recorder = recordingDb(db);
    const ask = async () => {
      recorder.statements.length = 0;
      const id = await unresolvedRecoveryToolInvocation(recorder.db, { companyId, issueId, runId: next.id, connectionId: connection.id, toolName, risk: "write" });
      return { id, acts: recorder.statements.filter(statement => /from "activity_log"/.test(statement)).length, statements: recorder.statements.length };
    };
    const [end] = await db.select({ at: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, previous!));
    expect(await ask()).toEqual({ id: ids.at(-1), acts: 1, statements: 5 });
    // After all of them but the last one.
    await change("user", new Date(end!.at!.getTime() - 500));
    expect(await ask()).toEqual({ id: ids.at(-1), acts: 1, statements: 5 });
    await change("user", new Date(end!.at!.getTime() + 500));
    expect(await ask()).toEqual({ id: null, acts: 1, statements: 5 });
  });

  it("never holds back a save into a connection we marked as repeatable, the same words included", async () => {
    const { continued } = await task({ config: { repeatableWrites: true } });
    const { next } = await continued("silence", 300);
    await expect(next.call("earlier")).resolves.toMatchObject({ status: "completed" });
    await expect(next.call("another")).resolves.toMatchObject({ status: "completed" });
    expect(notes()).toEqual(["earlier", "earlier", "another"]);
  });

  it("holds back only the same deletion on a connection we marked as repeatable", async () => {
    const { continued } = await task({ toolName: "delete_note", risk: "destructive", config: { repeatableWrites: true } });
    const { next } = await continued("silence", 300);
    await expect(next.call("earlier")).rejects.toMatchObject(fenced);
    await expect(next.call("another")).resolves.toMatchObject({ status: "completed" });
  });
});
