// Fork-only suite: which activity rows may name the connecting MCP client.
// Everything runs through a real server: OAuth registration, consent by a
// signed-in person, the public MCP endpoint, the REST routes, an agent reached
// over HTTP and PostgreSQL. A row is judged by what the activity page shows for
// it, so the suite does not depend on how the server stores the name.
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, authUsers, companies, companyMemberships } from "@paperclipai/db";
import { activityClientName } from "../../../ui/src/lib/activity-client-name.ts";
import { ensureHumanRoleDefaultGrants } from "../services/principal-access-compatibility.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

type ActivityRow = {
  id: string; action: string; actorType: string; actorId: string; entityId: string;
  details: Record<string, unknown> | null;
};
type ToolResult = { isError?: boolean; structuredContent: Record<string, unknown> & { task?: { id: string } } };

const ORIGIN = "https://paperclip.fixture.invalid";
const REDIRECT = "https://client.example/callback";

if (!support.supported) console.warn(`Skipping MCP activity attribution tests: ${support.reason}`);
describe.skipIf(!support.supported)("activity rows name the MCP client only for its own request (fork)", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let companyId: string;
  let userId: string;
  let cookie: string;
  const environment = { PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_PUBLIC_URL: ORIGIN, PAPERCLIP_HTTP_ADAPTER_PRIVATE_ENDPOINT_ALLOWLIST: "" };
  const originalEnvironment = Object.keys(environment).map((name) => [name, process.env[name]] as const);

  beforeAll(async () => {
    Object.assign(process.env, environment);
    server = await startRunnerApiTestServer({ authPublicBaseUrl: ORIGIN, humanSessions: true });
    companyId = randomUUID();
    userId = `user-${randomUUID()}`;
    await server.db.insert(authUsers).values({
      id: userId, name: "Paul", email: `${userId}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
    });
    await server.db.insert(companies).values({
      id: companyId, name: "MCP attribution", issuePrefix: `A${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
    });
    await server.db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner",
    });
    await ensureHumanRoleDefaultGrants(server.db, { companyId, principalId: userId, membershipRole: "owner", grantedByUserId: null });
    cookie = await server.humanSession(userId);
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    for (const [name, value] of originalEnvironment) {
      if (value === undefined) delete process.env[name];
      else process.env[name] = value;
    }
  });

  /** The signed-in person's own browser: no MCP connection. */
  async function board<T>(method: string, path: string, body?: unknown): Promise<T> {
    const response = await fetch(`${server.apiUrl}/api${path}`, {
      method, headers: { "Content-Type": "application/json", Cookie: cookie, Origin: ORIGIN },
      ...(body === undefined ? {} : { body: JSON.stringify(body) }),
    });
    const text = await response.text();
    expect(response.ok, `${method} ${path} -> ${response.status} ${text.slice(0, 300)}`).toBe(true);
    return JSON.parse(text) as T;
  }

  /** Register a client, let the person approve it, and return its tool caller. */
  async function connect(clientName: string) {
    const post = async <T>(path: string, body: unknown) => {
      const response = await fetch(`${server.apiUrl}${path}`, {
        method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body),
      });
      const text = await response.text();
      expect(response.ok, `${path} -> ${response.status} ${text.slice(0, 300)}`).toBe(true);
      return JSON.parse(text) as T;
    };
    const { client_id } = await post<{ client_id: string }>("/mcp/oauth/register", { client_name: clientName, redirect_uris: [REDIRECT] });
    const verifier = randomBytes(32).toString("base64url");
    const resource = `${ORIGIN}/mcp/paperclip`;
    const authorize = await fetch(`${server.apiUrl}/mcp/oauth/authorize?${new URLSearchParams({
      client_id, redirect_uri: REDIRECT, resource, response_type: "code", state: "state",
      scope: "paperclip:read paperclip:write offline_access",
      code_challenge: createHash("sha256").update(verifier).digest("base64url"), code_challenge_method: "S256",
    })}`, { redirect: "manual" });
    expect(authorize.status).toBe(303);
    const requestId = new URL(authorize.headers.get("location")!, ORIGIN).pathname.split("/").at(-1)!;
    const { redirectUrl } = await board<{ redirectUrl: string }>("POST", `/mcp/requests/${requestId}/consent`, {
      decision: "approve", companyId, allowWrites: true,
    });
    const { access_token } = await post<{ access_token: string }>("/mcp/oauth/token", {
      grant_type: "authorization_code", client_id, redirect_uri: REDIRECT, resource,
      code: new URL(redirectUrl).searchParams.get("code"), code_verifier: verifier,
    });
    return async (name: string, args: Record<string, unknown>) => {
      const response = await fetch(`${server.apiUrl}/mcp/paperclip`, {
        method: "POST",
        headers: { "Content-Type": "application/json", Accept: "application/json, text/event-stream", Authorization: `Bearer ${access_token}` },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: { companyId, requestId: randomUUID(), ...args } } }),
      });
      const body = await response.json() as { result?: ToolResult; error?: unknown };
      expect(body.result, JSON.stringify(body)).toBeTruthy();
      return body.result!;
    };
  }

  const taskActivity = (taskId: string) => board<ActivityRow[]>("GET", `/issues/${taskId}/activity`);
  const companyActivity = () => board<ActivityRow[]>("GET", `/companies/${companyId}/activity?limit=200`);
  /** What the activity page shows as "via ..." for a row the server returned. */
  const shownClient = (row: ActivityRow) => activityClientName(row.details);

  it("keeps the client's name off the work it starts in the background and off a later queued task's reply", async () => {
    // The agent answers over HTTP. Its first run holds the only slot until the
    // test releases it, so the second task is still queued by then.
    let release!: () => void;
    const released = new Promise<void>((resolve) => { release = resolve; });
    const agentServer = createServer((_req, res) => { agentServer.emit("run"); void released.then(() => res.end()); });
    const firstRun = once(agentServer, "run");
    agentServer.listen(0, "127.0.0.1");
    await once(agentServer, "listening");
    const agentOrigin = `http://127.0.0.1:${(agentServer.address() as AddressInfo).port}`;
    process.env.PAPERCLIP_HTTP_ADAPTER_PRIVATE_ENDPOINT_ALLOWLIST = agentOrigin;
    const agentId = randomUUID();
    await server.db.insert(agents).values({
      id: agentId, companyId, name: "Worker", role: "engineer", status: "idle",
      adapterType: "http", adapterConfig: { url: `${agentOrigin}/run` },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 1 } },
    });
    const replies = new Map<string, () => void>();
    const replyTo = (taskId: string) => new Promise<void>((resolve) => { replies.set(taskId, resolve); });
    const unsubscribe = subscribeCompanyLiveEvents(companyId, (event) => {
      const payload = event.payload as { action?: string; actorType?: string; entityId?: string };
      if (event.type === "activity.logged" && payload.action === "issue.comment_added" && payload.actorType === "agent") {
        replies.get(payload.entityId!)?.();
      }
    });
    try {
      const callTool = await connect("Background Client");
      const created = await callTool("paperclip_create_task", {
        title: "Started by the MCP client", description: "Its run is background work.", assigneeAgentId: agentId,
      });
      const mcpTask = created.structuredContent.task!.id;
      await firstRun;
      const later = await board<{ id: string }>("POST", `/companies/${companyId}/issues`, {
        title: "Created in the browser", description: "Queued behind the first task.", status: "todo", assigneeAgentId: agentId,
      });
      // The first run's completion dispatches the queued task.
      const bothReplied = Promise.all([replyTo(mcpTask), replyTo(later.id)]);
      release();
      await bothReplied;

      const rows = { "first task": await taskActivity(mcpTask), "queued task": await taskActivity(later.id) };
      const isReply = (row: ActivityRow) => row.action === "issue.comment_added" && row.actorType === "agent";
      expect(rows["first task"].some(isReply)).toBe(true);
      expect(rows["queued task"].some(isReply)).toBe(true);
      // The request's own row names its client, and nothing its background work wrote does.
      const named = Object.entries(rows).flatMap(([task, taskRows]) => taskRows.filter(shownClient)
        .map((row) => `${task}: ${row.actorType} ${row.action} via ${shownClient(row)}`));
      expect(named).toEqual(["first task: user issue.created via Background Client"]);
    } finally {
      unsubscribe();
      // Stops the agent's runs, follow-ups included, before the next case.
      await board("POST", `/agents/${agentId}/pause`, {});
      agentServer.closeAllConnections();
      agentServer.close();
    }
  }, 120_000);

  it("shows no MCP client for a name posted as board activity metadata", async () => {
    const task = await board<{ id: string }>("POST", `/companies/${companyId}/issues`, { title: "Board metadata", description: "No MCP connection." });
    const posted = await board<ActivityRow>("POST", `/companies/${companyId}/activity`, {
      actorType: "user", actorId: userId, action: "issue.updated", entityType: "issue", entityId: task.id,
      // Every spelling a caller could try, the server's own marker included.
      details: { clientName: "Self-declared client", mcpClientName: "Self-declared client", note: "kept" },
    });
    const boardRow = (await taskActivity(task.id)).find((row) => row.id === posted.id)!;
    expect(boardRow.details).toMatchObject({ clientName: "Self-declared client", note: "kept" });
    expect(shownClient(boardRow)).toBeNull();
  }, 60_000);

  it("shows no MCP client for a name taken from a gateway request header", async () => {
    const task = await board<{ id: string }>("POST", `/companies/${companyId}/issues`, { title: "Gateway header", description: "No MCP connection." });
    const profile = await board<{ id: string }>("POST", `/companies/${companyId}/tools/profiles`, { profileKey: "header-gateway", name: "Header gateway" });
    const gateway = await board<{ gatewayPublicId: string }>("POST", `/companies/${companyId}/tools/gateways`, {
      name: "Header gateway", profileId: profile.id, issueId: task.id,
    });
    // The gateway records its caller's header when it throttles bad tokens.
    let status = 0;
    for (let attempt = 0; attempt < 200 && status !== 429; attempt += 1) {
      const response = await fetch(`${server.apiUrl}/mcp/gateways/${gateway.gatewayPublicId}`, {
        method: "POST",
        headers: { "Content-Type": "application/json", Authorization: "Bearer pcgw_not-a-token", "x-paperclip-client-name": "Header client" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
      });
      status = response.status;
      await response.arrayBuffer();
    }
    expect(status).toBe(429);
    const gatewayRow = (await taskActivity(task.id)).find((row) => row.action === "tool_gateway.session_rejected")!;
    expect(gatewayRow.details).toMatchObject({ clientName: "Header client" });
    expect(shownClient(gatewayRow)).toBeNull();
  }, 60_000);

  it("cuts a long client name between code points, so the tool call still runs and its rows are written", async () => {
    const kept = `${"n".repeat(79)}\u{1F98A}`;
    const callTool = await connect(`${kept} and a tail`);
    const created = await callTool("paperclip_create_task", { title: "Emoji client", description: "The name is cut after the emoji." });
    expect(created.isError, JSON.stringify(created.structuredContent)).toBe(false);
    const routeRow = (await taskActivity(created.structuredContent.task!.id)).find((row) => row.action === "issue.created")!;
    expect(shownClient(routeRow)).toBe(kept);
    const toolRows = (await companyActivity()).filter((row) => row.action === "mcp.tool_called" && shownClient(row) === kept);
    expect(toolRows).toHaveLength(1);
  }, 60_000);
});
