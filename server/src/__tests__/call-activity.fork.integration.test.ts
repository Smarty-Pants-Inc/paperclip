import { spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import { mkdtemp, rm, readFile, readdir } from "node:fs/promises";
import { createServer, request } from "node:http";
import { createConnection, createServer as createTcpServer, type Socket } from "node:net";
import { tmpdir, userInfo } from "node:os";
import { join } from "node:path";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  approvals, chatEndpoints, chatExternalPrincipals, chatIdentityLinks, companies, companyMemberships, createDb,
  heartbeatRuns, instanceUserRoles, mcpEventSubscriptions, startEmbeddedPostgresTestDatabase, toolApplications, toolConnections,
} from "@paperclipai/db";
import { localEncryptedProvider } from "../secrets/local-encrypted-provider.js";
import { createApp } from "../app.js";
import { createBetterAuthHandler, createBetterAuthInstance, resolveBetterAuthSession } from "../auth/better-auth.js";
import { loadConfig } from "../config.js";
import { createDecisionWakeOriginAgent } from "../services/decision-wakeup.js";
import { subscribeCompanyLiveEvents } from "../services/live-events.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
import { idleWorkSnapshot, subscribeIdleWorkSettled } from "../services/task-admission.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";

const keyAction = "board_api_key.called";
const toolAction = "mcp.tool_called";
// Match the writer's limits, not its INSERT: pg_stat_activity can truncate a batch before that.
const savingCall = `select set_config('lock_timeout'%`;
type Key = { id: string; name: string; token: string };
type Row = { actorId: string; action: string; entityId: string; details: Record<string, unknown> | null };
const server = createServer();
let app: Awaited<ReturnType<typeof createApp>>;
let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let directory: string, origin: string, cookie: string, otherCookie: string;
let owner: string, reader: string, companyId: string, company: string;
let first: Key, second: Key, unlimited: Key;
const env = ["PAPERCLIP_SECRETS_MASTER_KEY", "BETTER_AUTH_SECRET", "PAPERCLIP_PUBLIC_URL", "PAPERCLIP_AUTH_RATE_LIMIT_ENABLED",
  "PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK"] as const;
const original = env.map(name => process.env[name]);

// No response body in failure messages: several endpoints mint credentials.
async function send(method: string, path: string, data?: unknown, token?: string, session = cookie) {
  const headers: Record<string, string> = { origin, "content-type": "application/json", accept: "application/json, text/event-stream" };
  if (token) headers.authorization = "Bearer " + token;
  else if (session) headers.cookie = session;
  return fetch(origin + path, { method, headers, body: JSON.stringify(data) });
}
async function api(method: string, path: string, data?: unknown, token?: string, status = 200) {
  const res = await send(method, "/api/" + path, data, token);
  expect(res.status, method + " " + path).toBe(status);
  return res.json();
}
async function person(name: string, email: string, admin = false) {
  const credentials = { email, password: randomUUID() };
  const signup = await send("POST", "/api/auth/sign-up/email", { ...credentials, name }, undefined, "");
  expect(signup.status).toBe(200);
  const { user } = await signup.json();
  if (admin) await db.insert(instanceUserRoles).values({ userId: user.id, role: "instance_admin" }).onConflictDoNothing();
  const login = await send("POST", "/api/auth/sign-in/email", credentials, undefined, "");
  expect(login.status).toBe(200);
  expect((await login.json()).user.id).toBe(user.id);
  return { id: user.id, session: login.headers.getSetCookie().map(s => s.split(";")[0]).join("; ") };
}
function makeKey(name: string, scope: string | null = companyId): Promise<Key> {
  return api("POST", "board-api-keys", { name, companyId: scope }, undefined, 201);
}
function task() { return api("POST", company + "/issues", { title: "Private " + randomUUID(), status: "todo" }, undefined, 201); }
const agent = { name: "Build bot", role: "general", adapterType: "process", adapterConfig: { command: "true" } };

beforeAll(async () => {
  directory = await mkdtemp(join(tmpdir(), "call-activity-"));
  process.env.PAPERCLIP_SECRETS_MASTER_KEY = randomBytes(32).toString("hex");
  // All of the independent sign-ups come from this one loopback address.
  process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false";
  process.env.PAPERCLIP_PRIMARY_AGENT_LINKS_ALLOW_INSECURE_LOOPBACK = "true";
  process.env.BETTER_AUTH_SECRET = randomBytes(32).toString("hex");
  database = await startEmbeddedPostgresTestDatabase("call-activity-", { localOnly: true });
  db = createDb(database.connectionString);
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a TCP listener");
  const { port } = address;
  origin = process.env.PAPERCLIP_PUBLIC_URL = "http://127.0.0.1:" + port;
  const config = { ...loadConfig(), deploymentMode: "authenticated", deploymentExposure: "private",
    authPublicBaseUrl: origin, allowedHostnames: ["127.0.0.1"], authDisableSignUp: false, authBaseUrlMode: "explicit", port } as const;
  const auth = createBetterAuthInstance(db, { ...config, allowedHostnames: [...config.allowedHostnames] }, [origin]);
  app = await createApp(db, { ...config, allowedHostnames: [...config.allowedHostnames], uiMode: "none",
    serverPort: port, bindHost: "127.0.0.1", authReady: true, companyDeletionEnabled: false,
    storageService: createStorageService(createLocalDiskStorageProvider(directory)), serverMetricsEnabled: false,
    decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(null) }, localPluginDir: join(directory, "plugins"), bundledPluginCatalogRoot: join(directory, "catalog"),
    betterAuthHandler: createBetterAuthHandler(auth), resolveSession: req => resolveBetterAuthSession(auth, req) });
  await app.locals.bundledPluginsStartup;
  server.on("request", app);
  ({ id: owner, session: cookie } = await person("Ada Example", "ada@example.test", true));
  companyId = (await api("POST", "companies", { name: "Acorn Example" }, undefined, 201)).id;
  company = "companies/" + companyId;
  ({ id: reader, session: otherCookie } = await person("Bea Example", "bea@example.test"));
  await db.insert(companyMemberships).values({ companyId, principalId: reader, principalType: "user", status: "active", membershipRole: "viewer" });
  first = await makeKey("Build key");
  second = await makeKey("Second key");
  unlimited = await makeKey("Admin key", null);
}, 120_000);

afterAll(async () => {
  server.closeAllConnections();
  if (server.listening) await new Promise<void>(resolve => server.close(() => resolve()));
  await app?.locals.paperclipShutdown?.();
  await db?.$client.end({ timeout: 5 });
  await database?.cleanup();
  if (directory) await rm(directory, { recursive: true, force: true });
  env.forEach((name, i) => { if (original[i] === undefined) delete process.env[name]; else process.env[name] = original[i]; });
}, 60_000);

// Not on the holder's own connection: a transaction sees the first answer of pg_stat_activity again and again.
async function blockedBy(holder: Pick<typeof db.$client, "unsafe">, query: string, deadline: AbortSignal): Promise<number> {
  const [{ pid }] = await holder.unsafe("select pg_backend_pid() as pid") as unknown as [{ pid: number }];
  for (;;) {
    deadline.throwIfAborted();
    const [row] = await db.$client`select pid from pg_stat_activity where ${pid}::int = any(pg_blocking_pids(pid)) and query like ${query}`;
    if (row) return row.pid;
    await new Promise(resolve => setTimeout(resolve, 50));
  }
}
async function calls() {
  // Wait for the server's shutdown barrier, not a guessed insert duration.
  if (idleWorkSnapshot().active) await new Promise<void>(resolve => {
    const stop = subscribeIdleWorkSettled(() => { stop(); resolve(); });
  });
  return Array.from(await db.$client`select actor_id, actor_type, company_id, entity_id, entity_type, action, details
    from activity_log where action in (${keyAction}, ${toolAction}) order by created_at, id`);
}
function keyRow(key: Key, method: string, route: string, answer: number | string) {
  return { actor_id: owner, actor_type: "user", company_id: companyId, entity_id: key.id,
    entity_type: "board_api_key", action: keyAction, details: { keyName: key.name, method, route, answer } };
}

describe("personal API calls", () => {
  it("separates a key call from its act; browser writes and key reads don't add calls", async () => {
    const issue = await task();
    const path = "issues/" + issue.id;
    const before = (await calls()).length;
    const live: unknown[] = [];
    const stop = subscribeCompanyLiveEvents(companyId, event => {
      if (event.type === "activity.logged") live.push(event.payload.action);
    });
    try {
      await api("PATCH", path, { title: "Browser title" });
      await api("GET", path, undefined, first.token);
      for (const key of [first, second]) await api("PATCH", path + "?private=hidden", { title: "New title" }, key.token);
      expect((await calls()).slice(before)).toEqual([first, second].map(key => keyRow(key, "PATCH", "/api/issues/:id", 200)));
      const rows: Row[] = await api("GET", path + "/activity");
      expect(rows.some(r => r.action === "issue.updated")).toBe(true);
      expect(JSON.stringify(rows)).not.toContain(first.name);
      expect(live).toContain("issue.updated");
      expect(live).not.toContain(keyAction);
    } finally { stop(); }
  });

  it("covers the separately mounted profile route and excludes calls from all three profile views", async () => {
    const path = company + "/users/" + owner + "/profile";
    const profile = await api("GET", path);
    const n = (await calls()).length;
    // The response must complete even while the call insert cannot.
    await db.$client.begin(async tx => {
      await tx`lock table activity_log in share mode`;
      await api("PATCH", "auth/profile", { name: "Ada Example" }, unlimited.token);
    });
    expect.soft((await calls()).slice(n)).toEqual([keyRow(unlimited, "PATCH", "/api/auth/profile", 200)]);
    const after = await api("GET", path);
    expect(after.stats).toEqual(profile.stats);
    expect(after.daily).toEqual(profile.daily);
    expect(after.recentActivity).toEqual(profile.recentActivity);
  });

  it("records a stored comment even if activity fails, and names each retry separately", async () => {
    const issue = await task();
    const path = "issues/" + issue.id + "/comments";
    const body = { body: "Original words", clientRequestId: randomUUID() };
    const n = (await calls()).length;
    // Fail only the act insert, without imposing a short lock timeout on unrelated tests.
    await db.$client`alter table activity_log add constraint refuse_comment check (action <> 'issue.comment_added') not valid`;
    try {
      await api("POST", path, body, first.token, 500);
    } finally {
      await db.$client`alter table activity_log drop constraint refuse_comment`;
    }
    const [saved] = await db.$client`select id from issue_comments where issue_id = ${issue.id}`;
    const retry = await send("POST", "/api/" + path, body, second.token);
    expect((await retry.json()).id).toBe(saved!.id);
    const route = "/api/issues/:id/comments";
    expect((await calls()).slice(n)).toEqual([keyRow(first, "POST", route, 500), keyRow(second, "POST", route, retry.status)]);
    const rows: Row[] = await api("GET", "issues/" + issue.id + "/activity");
    expect(JSON.stringify(rows.filter(r => r.action === "issue.comment_added"))).not.toContain(second.name);
  }, 30_000);

  it("records both concurrent submissions even if the comment is deduplicated", async () => {
    const issue = await task();
    const n = (await calls()).length;
    const body = { body: "Same comment", clientRequestId: randomUUID() };
    const responses = await Promise.all([first, second].map(key => send("POST", "/api/issues/" + issue.id + "/comments", body, key.token)));
    const ids = await Promise.all(responses.map(async r => (await r.json()).id));
    expect(ids[0]).toBeTruthy();
    expect(ids[1]).toBe(ids[0]);
    const rows = (await calls()).slice(n);
    expect(rows).toHaveLength(2);
    [first, second].forEach((key, i) => expect(rows).toContainEqual(keyRow(key, "POST", "/api/issues/:id/comments", responses[i]!.status)));
  });

  it("records the committed pause when stopping a busy run answers 409", async () => {
    const bot = await api("POST", company + "/agents", agent, undefined, 201);
    const issue = await task();
    await db.insert(heartbeatRuns).values({ companyId, agentId: bot.id, issueId: issue.id, contextSnapshot: { issueId: issue.id }, status: "running",
      invocationSource: "on_demand", startedAt: new Date() }).returning();
    const n = (await calls()).length;
    await db.$client.begin(async tx => {
      await tx`select id from issues where id = ${issue.id} for update`;
      const reply = await send("POST", "/api/agents/" + bot.id + "/pause", {}, first.token);
      expect(reply.status).toBe(409);
    });
    expect((await api("GET", "agents/" + bot.id)).status).toBe("paused");
    expect((await calls()).slice(n)).toEqual([keyRow(first, "POST", "/api/agents/:id/pause", 409)]);
  }, 60_000);

  it.each(["authentication", "mutation"])("records a client leaving during %s", async phase => {
    const n = (await calls()).length;
    const name = "Ada " + phase;
    const { promise, resolve } = Promise.withResolvers<void>();
    const listener = await db.$client.listen("profile_changed", () => resolve());
    try {
      await db.$client`create or replace function announce_profile() returns trigger language plpgsql as $$
        begin perform pg_notify('profile_changed', ''); return new; end $$`;
      await db.$client`create or replace trigger profile_changed after update on "user" for each row execute function announce_profile()`;
      await db.$client.begin(async tx => {
        if (phase === "authentication") await tx`lock table board_api_keys in access exclusive mode`;
        else await tx`select id from "user" where id = ${owner} for update`;
        const incoming = once(server, "request");
        const client = request(origin + "/api/auth/profile", { method: "PATCH", headers: {
          authorization: "Bearer " + first.token, "content-type": "application/json" } });
        client.on("error", () => {}); // expected ECONNRESET
        client.end(JSON.stringify({ name }));
        const [, response] = await incoming;
        const closed = once(response, "close");
        // The database lock is the barrier: don't disconnect before the server reaches it.
        const relation = phase === "authentication" ? "board_api_keys" : "user";
        const deadline = AbortSignal.timeout(10_000);
        while (true) {
          deadline.throwIfAborted();
          const [blocked] = await tx`select 1 from pg_stat_activity where pg_backend_pid() = any(pg_blocking_pids(pid))
            and query like ${"%" + relation + "%"}`;
          if (blocked) break;
          await tx`select pg_stat_clear_snapshot()`;
        }
        client.destroy();
        await closed;
      });
      await promise;
      expect((await calls()).slice(n)).toEqual([keyRow(first, "PATCH", "/api/auth/profile", "client_left")]);
    } finally { await listener.unlisten(); }
  }, 30_000);

  it("reserves both call actions and records refusals", async () => {
    const before = (await calls()).length;
    for (const action of [keyAction, toolAction]) {
      const r = await send("POST", "/api/" + company + "/activity", { action, actorId: owner, entityType: "company", entityId: companyId }, first.token);
      expect.soft(r.status).toBe(403);
    }
    expect((await calls()).slice(before)).toEqual(Array(2).fill(keyRow(first, "POST", "/api/companies/:companyId/activity", 403)));
  });
});

async function connect(clientName: string, runner = false) {
  const resource = origin + (runner ? "/mcp/runner" : "/mcp/paperclip");
  const grant = "urn:ietf:params:oauth:grant-type:device_code";
  const post = async (path: string, data: unknown, status = 200) => {
    const r = await send("POST", (runner ? "/mcp/runner/oauth/" : "/mcp/oauth/") + path, data);
    expect(r.status, path).toBe(status);
    return r.json();
  };
  const { client_id } = await post("register", { client_name: clientName, redirect_uris: [], grant_types: [grant, "refresh_token"], response_types: [] }, 201);
  const device = await post("device_authorization", { client_id, resource, scope: runner ? "paperclip:agent offline_access" : "paperclip:read paperclip:write offline_access", company_id: companyId });
  await api("POST", "mcp/device/consent", { userCode: device.user_code, decision: "approve", companyId, allowWrites: true });
  const { access_token } = await post("token", { client_id, resource, grant_type: grant, device_code: device.device_code });
  const list = await api("GET", "mcp/connections");
  const id = runner ? null : list.find((c: { clientName: string }) => c.clientName === clientName).id;
  async function call(name: string, args: object, error = false) {
    const response = await send("POST", "/mcp/paperclip", { jsonrpc: "2.0", id: randomUUID(), method: "tools/call",
      params: { name, arguments: { companyId, ...args } } }, access_token);
    expect(response.status).toBe(200);
    const { result } = await response.json();
    expect(result?.isError, name).toBe(error);
    return result.structuredContent;
  }
  return { id, call, clientId: client_id, token: access_token, path: "/api/mcp/connections/" + id };
}

describe("assistant connections", () => {
  it("allows only the owner in a session or with an unrestricted key to list and name the connection", async () => {
    const link = await connect("Example desktop");
    const bot = await api("POST", company + "/agents", agent, undefined, 201);
    const agentKey = await api("POST", "agents/" + bot.id + "/keys", { name: "Agent" }, undefined, 201);
    const locked = await api("POST", "board-api-keys", { name: "Locked", lockedProfile: "example" }, undefined, 201);
    const scoped = await api("POST", "board-api-keys", { name: "Scoped", scopes: { actions: ["*"] } }, undefined, 201);
    for (const token of [first.token, locked.token, scoped.token, agentKey.token, link.token]) {
      for (const response of [await send("GET", "/api/mcp/connections", undefined, token),
        await send("PATCH", link.path, { name: "Denied" }, token)]) {
        expect([401,403]).toContain(response.status);
      }
    }
    expect([403,404]).toContain((await send("PATCH", link.path, { name: "Denied" }, undefined, otherCookie)).status);
    const foreign = await fetch(origin + link.path, { method: "PATCH", headers: {
      "content-type": "application/json", cookie, origin: "https://other.example.test" }, body: JSON.stringify({ name: "Denied" }) });
    expect(foreign.status).toBe(403);
    expect((await send("PATCH", link.path, { name: "A".repeat(81) })).status).toBe(400);
    expect((await send("PATCH", link.path, { name: "First name" })).status).toBe(200);
    const list = await api("GET", "mcp/connections", undefined, unlimited.token);
    expect(list).toContainEqual(expect.objectContaining({ id: link.id, name: "First name" }));
    const rename = await fetch(origin + link.path, { method: "PATCH", headers: {
      "content-type": "application/json", authorization: "Bearer " + unlimited.token }, body: JSON.stringify({ name: null }) });
    expect(rename.status).toBe(200);
    expect(await api("GET", "mcp/connections")).toContainEqual(expect.objectContaining({ id: link.id, name: null }));
    const rows: Row[] = await api("GET", company + "/activity");
    expect(rows.filter(r => r.action === "mcp.connection_renamed" && r.entityId === link.id)).toHaveLength(2);
  });

  it("uses one call per request ID, including a refused act and an upload retried after success", async () => {
    const link = await connect("Example CLI");
    const issue = await task();
    const name = "Desktop";
    const rename = await send("PATCH", link.path, { name });
    expect.soft(rename.status).toBe(200);
    const n = (await calls()).length;
    const args = { taskId: issue.id, body: "For review", requestId: randomUUID() };
    const operation = "paperclip_add_comment";
    await link.call(operation, args);
    await link.call(operation, args);
    await link.call(operation, { ...args, taskId: randomUUID(), requestId: randomUUID() }, true);
    const bytes = "hello";
    const upload = { taskId: issue.id, requestId: randomUUID(), filename: "file.txt", contentType: "text/plain",
      byteSize: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex") };
    const ticket = await link.call("paperclip_get_upload_url", upload);
    for (let i = 0; i < 2; i++) {
      const res = await fetch(ticket.url, { method: "PUT", headers: { "content-type": upload.contentType }, body: bytes });
      expect(res.status).toBe(200);
    }
    await send("PATCH", link.path, { name: "Renamed" });
    const rows = (await calls()).slice(n);
    expect(rows.map(r => r.details.operation)).toEqual([operation, operation, "paperclip_get_upload_url"]);
    expect(rows.map(r => r.details.requestId)).toMatchObject([args.requestId, expect.any(String), upload.requestId]);
    for (const row of rows) expect(row).toMatchObject({ actor_id: owner, actor_type: "user", entity_id: link.id, action: toolAction,
      details: { clientName: "Example CLI", connectionName: name } });
    const history: Row[] = await api("GET", "issues/" + issue.id + "/activity");
    expect(history.filter(r => r.action === "issue.attachment_added")).toHaveLength(1);
    expect(history.filter(r => r.action === "issue.comment_added")).toHaveLength(1);
  });

  it("records saved personal event subscriptions and removals only, without delivery or task data", async () => {
    const clientName = "Events desktop", connectionName = "Notifications";
    const link = await connect(clientName);
    expect((await send("PATCH", link.path, { name: connectionName })).status).toBe(200);
    const issue = await task();
    const args = { companyId, taskId: issue.id };
    const name = "paperclip.task.comment_created";
    const url = "https://events.example.test/incoming";
    const secret = "whsec_" + randomBytes(32).toString("base64");
    // Refresh an already verified destination so the test never contacts an external webhook.
    const id = "sub_" + createHash("sha256").update(JSON.stringify([link.id, url, name, args])).digest("hex");
    const deliveryMaterial = (await localEncryptedProvider.createSecret({ value: JSON.stringify({ url, secret }) })).material;
    await db.insert(mcpEventSubscriptions).values({ id, companyId, grantId: link.id, name, taskId: issue.id,
      arguments: args, deliveryMaterial, verifiedAt: new Date(), expiresAt: new Date(Date.now() + 60_000) });
    const version = "2026-07-28";
    const event = async (method: string, params: object, token = link.token, endpoint = "/mcp/paperclip") => {
      const response = await fetch(origin + endpoint, { method: "POST", headers: {
        "content-type": "application/json", authorization: "Bearer " + token,
        "mcp-protocol-version": version, "mcp-method": method,
      }, body: JSON.stringify({ jsonrpc: "2.0", id: randomUUID(), method, params: { name, arguments: args,
        _meta: { "io.modelcontextprotocol/protocolVersion": version, "io.modelcontextprotocol/clientCapabilities": {} }, ...params } }) });
      return response.status;
    };
    const subscribe = "events/subscribe", unsubscribe = "events/unsubscribe";
    const params = { delivery: { mode: "webhook", url } };
    const n = (await calls()).length;
    const live: unknown[] = [];
    const stop = subscribeCompanyLiveEvents(companyId, e => {
      if (e.type === "activity.logged") live.push(e.payload.action);
    });
    expect(await event(subscribe, params)).toBe(400);
    expect((await calls()).slice(n)).toEqual([]);
    expect(await event(subscribe, { delivery: { ...params.delivery, secret } })).toBe(200);
    // A failed call insert must roll back both the unsubscribe and its act.
    await db.$client`alter table activity_log add constraint refuse_call check (action <> 'mcp.tool_called') not valid`;
    try {
      expect.soft(await event(unsubscribe, params)).toBe(500);
      expect.soft(await db.$client`select id from mcp_event_subscriptions where id = ${id}`).toHaveLength(1);
      // Nobody hears of a removal that was rolled back.
      expect.soft(live).toEqual(["mcp.event_subscribed", toolAction]);
    } finally {
      await db.$client`alter table activity_log drop constraint refuse_call`;
    }
    expect(await event(unsubscribe, params)).toBe(200);
    stop();
    expect.soft(live).toEqual(["mcp.event_subscribed", toolAction, "mcp.event_unsubscribed", toolAction]);
    expect(await db.$client`select id from mcp_event_subscriptions where id = ${id}`).toHaveLength(0);
    const acts = await db.$client`select action from activity_log where entity_id = ${id} order by created_at`;
    expect.soft(acts.map(row => row.action)).toEqual(["mcp.event_subscribed", "mcp.event_unsubscribed"]);
    const rows = (await calls()).slice(n);
    expect.soft(rows.map(r => r.details.operation)).toEqual([subscribe, unsubscribe]);
    for (const row of rows) {
      expect(row).toMatchObject({ actor_id: owner, actor_type: "user", company_id: companyId, entity_id: link.id, action: toolAction });
      expect(Object.keys(row.details).sort()).toEqual(["clientId", "clientName", "connectionName", "operation"]);
      expect(row.details).toMatchObject({ clientId: link.clientId, clientName, connectionName });
    }
    await api("PATCH", "instance/settings/experimental", { enableOpenAiDot: true });
    const runner = await connect("Agent events", true);
    expect(await event(unsubscribe, params, runner.token, "/mcp/runner")).toBe(200);
    expect((await calls()).slice(n)).toEqual(rows);
  }, 60_000);

  it("masks the machine account in all three labels, without hiding the tool or key", async () => {
    const account = userInfo().username;
    const link = await connect("Client " + account);
    const key = await makeKey("Key " + account);
    const issue = await task();
    await send("PATCH", link.path, { name: "Link " + account });
    const n = (await calls()).length;
    await api("PATCH", "issues/" + issue.id, { title: "Private" }, key.token);
    await link.call("paperclip_add_comment", { taskId: issue.id, body: "Hi", requestId: randomUUID() });
    const [board, assistant] = (await calls()).slice(n);
    for (const [label, value] of [["Key", board?.details.keyName], ["Client", assistant?.details.clientName], ["Link", assistant?.details.connectionName]]) {
      expect(value).toMatch(new RegExp("^" + label + " "));
      expect(value).not.toContain(" " + account);
    }
  });

  it("shows calls in activity and full audit but not to plugin search or in basic audit details", async () => {
    const issue = await task();
    const link = await connect("Example tools");
    await api("PATCH", "issues/" + issue.id, { title: "Example" }, first.token);
    await link.call("paperclip_add_comment", { taskId: issue.id, body: "Hello", requestId: randomUUID() });
    await calls();
    const plugin = buildHostServices(db, randomUUID(), "activity-reader", createPluginEventBus());
    try {
      const feed: Row[] = await api("GET", company + "/activity");
      const path = "/api/" + company + "/audit/agent-actions?actorScope=all";
      const full = await (await send("GET", path)).json();
      const basic = await (await send("GET", path, undefined, undefined, otherCookie)).json();
      expect(basic.accessTier).toBe("basic");
      expect((await plugin.authorization.searchAudit({ companyId, action: "issue.updated" })).length).toBeGreaterThan(0);
      for (const action of [toolAction, keyAction]) {
        expect.soft(await plugin.authorization.searchAudit({ companyId, action })).toEqual([]);
        for (const rows of [feed, full.items]) expect.soft(rows.find((r: Row) => r.action === action)?.details).toBeTruthy();
        expect.soft(basic.items.find((r: Row) => r.action === action)?.details).toBeNull();
      }
    } finally { plugin.dispose(); }
  });
});

it("upgrades existing grants without inventing a name or replacing the grant", async () => {
  const { id } = await connect("Old client");
  const dir = new URL("../../../packages/db/src/migrations/", import.meta.url);
  const files = (await readdir(dir)).filter(f => f.endsWith(".sql"));
  const migrations = await Promise.all(files.filter(f => f >= "0601").map(f => readFile(new URL(f, dir), "utf8")));
  const add = migrations.find(m => /alter table "mcp_oauth_grants" add column "name"/i.test(m));
  expect(add).toBeDefined();
  await db.$client.begin(async tx => {
    // A transaction-local copy of the preceding table, populated before applying the migration.
    await tx`create temporary table mcp_oauth_grants on commit drop as select * from public.mcp_oauth_grants`;
    await tx`alter table pg_temp.mcp_oauth_grants drop column name`;
    await tx.unsafe(add!);
    const [grant] = await tx`select name from pg_temp.mcp_oauth_grants where id = ${id}`;
    expect(grant?.name).toBeNull();
  });
});

// Later rows can act on resources returned by earlier rows. Submit each row twice,
// including no-ops, conflicts, and retries with the original idempotency key.
it("audits each request independently across change routes", async () => {
  const issue = await task();
  const path = "issues/" + issue.id;
  const bot = await api("POST", company + "/agents", agent, undefined, 201);
  const botPath = "agents/" + bot.id;
  const [member] = await db.insert(companyMemberships).values({
    companyId, principalType: "user", principalId: (await person("Cal Example", "cal@example.test")).id,
    status: "active", membershipRole: "viewer",
  }).returning();
  const [approve, reject] = await db.insert(approvals).values(["A", "B"].map(title => ({
    companyId, type: "request_board_approval", status: "pending", payload: { title }, requestedByUserId: owner,
  }))).returning();
  const blocker = await task();
  const comment = await api("POST", path + "/comments", { body: "Remove me" }, undefined, 201);
  const wide = [unlimited, await makeKey("Other admin", null)];
  const file = { path: "AGENTS.md", content: "Hello", baseHash: null };
  const doc = { format: "markdown", title: "Plan", body: "One", baseRevisionId: null };
  const out: Record<string, any> = {};
  type Step = [string, string, () => string, () => object, number?, number?, Key[]?];
  const steps: Step[] = [
    ["title", "PATCH", () => path, () => ({ title: "Changed" })],
    ["blockers", "PATCH", () => path, () => ({ blockedByIssueIds: [blocker.id] })],
    ["checkout", "POST", () => path + "/checkout", () => ({}), 400],
    ["status", "PATCH", () => path, () => ({ status: "in_review" })],
    ["cancel", "PATCH", () => path, () => ({ status: "cancelled" })],
    ["doc", "PUT", () => path + "/documents/plan", () => doc, 201, 409],
    ["editDoc", "PUT", () => path + "/documents/plan", () => ({ ...doc, body: "Two", baseRevisionId: out.doc.latestRevisionId }), 200, 409],
    ["product", "POST", () => path + "/work-products", () => ({ type: "document", provider: "custom", title: "W", url: "https://example.test/w" }), 201],
    ["editProduct", "PATCH", () => "work-products/" + out.product.id, () => ({ title: "W2" })],
    ["project", "POST", () => company + "/projects", () => ({ name: "Project", idempotencyKey: randomUUID() }), 201, 200],
    ["editProject", "PATCH", () => "projects/" + out.project.id, () => ({ description: "D" })],
    ["repositories", "PUT", () => "projects/" + out.project.id + "/repositories", () => ({ repositoryIds: [] })],
    ["skill", "POST", () => company + "/skills", () => ({ name: "Skill Example", markdown: "# S", idempotencyKey: randomUUID() }), 201, 200],
    ["editSkill", "PATCH", () => company + "/skills/" + out.skill.id, () => ({ description: "D" })],
    ["skillFile", "PATCH", () => company + "/skills/" + out.skill.id + "/files", () => ({
      path: "SKILL.md", content: "# S2", expectedVersionId: out.skill.currentVersionId ?? out.skill.versionId ?? null, idempotencyKey: randomUUID(),
    })],
    ["agent", "POST", () => company + "/agents", () => ({ ...agent, name: "Other bot" }), 201],
    ["agentTitle", "PATCH", () => botPath, () => ({ title: "T" })],
    ["pause", "POST", () => botPath + "/pause", () => ({})],
    ["resume", "POST", () => botPath + "/resume", () => ({})],
    ["instructions", "PUT", () => botPath + "/instructions-bundle/file", () => file],
    ["editFile", "PUT", () => botPath + "/instructions-bundle/file", () => ({ ...file, content: "Changed", baseHash: out.instructions.contentHash ?? null })],
    ["key", "POST", () => botPath + "/keys", () => ({ name: "New" }), 201],
    ["revoke", "DELETE", () => botPath + "/keys/" + out.key.id, () => ({})],
    ["permissions", "PATCH", () => botPath + "/permissions", () => ({ canCreateAgents: true, canAssignTasks: true })],
    ["secret", "POST", () => company + "/secrets", () => ({ name: "Example", value: randomUUID() }), 201, 409],
    ["editSecret", "PATCH", () => "secrets/" + out.secret.id, () => ({ description: "D" })],
    ["rotate", "POST", () => "secrets/" + out.secret.id + "/rotate", () => ({ value: randomUUID() })],
    ["deleteSecret", "DELETE", () => "secrets/" + out.secret.id, () => ({}), 200, 404],
    ["grants", "PATCH", () => company + "/members/" + member!.id + "/role-and-grants", () => ({ membershipRole: "operator", grants: [] })],
    ["member", "PATCH", () => company + "/members/" + member!.id, () => ({ membershipRole: "operator" })],
    ["archive", "POST", () => company + "/members/" + member!.id + "/archive", () => ({})],
    ["settings", "PATCH", () => "instance/settings/general", () => ({ feedbackDataSharingPreference: "not_allowed" }), 200, 200, wide],
    ["experimental", "PATCH", () => "instance/settings/experimental", () => ({ enableIsolatedWorkspaces: true }), 200, 200, wide],
    ["company", "PATCH", () => company, () => ({ description: "D" })],
    ["branding", "PATCH", () => company + "/branding", () => ({ brandColor: "#112233" }), 400],
    ["name", "PATCH", () => company, () => ({ name: "Acorn Example 2" })],
    ["goal", "POST", () => company + "/goals", () => ({ title: "G", level: "company" }), 201],
    ["editGoal", "PATCH", () => "goals/" + out.goal.id, () => ({ description: "D" })],
    ["invite", "POST", () => company + "/invites", () => ({ allowedJoinTypes: "human" }), 201],
    ["revokeInvite", "POST", () => "invites/" + out.invite.id + "/revoke", () => ({})],
    ["approve", "POST", () => "approvals/" + approve!.id + "/approve", () => ({})],
    ["reject", "POST", () => "approvals/" + reject!.id + "/reject", () => ({})],
    ["routine", "POST", () => company + "/routines", () => ({ title: "R", assigneeAgentId: bot.id, status: "paused" }), 201],
    ["editRoutine", "PATCH", () => "routines/" + out.routine.id, () => ({ description: "D" })],
    ["trigger", "POST", () => "routines/" + out.routine.id + "/triggers", () => ({ kind: "schedule", cronExpression: "0 9 * * *", timezone: "UTC" }), 201],
    ["editTrigger", "PATCH", () => "routine-triggers/" + (out.trigger.trigger ?? out.trigger).id, () => ({ enabled: false })],
    ["label", "POST", () => company + "/labels", () => ({ name: "L", color: "#112233" }), 201],
    ["editLabel", "PATCH", () => "labels/" + out.label.id, () => ({ color: "#445566" })],
    ["card", "POST", () => "issues/" + blocker.id + "/interactions", () => ({ kind: "request_confirmation", idempotencyKey: randomUUID(),
      payload: { version: 1, prompt: "Go?", acceptLabel: "Yes", rejectLabel: "No" } }), 201],
    ["accept", "POST", () => "issues/" + blocker.id + "/interactions/" + out.card.id + "/accept", () => ({}), 200, 409],
    ["deleteComment", "DELETE", () => path + "/comments/" + comment.id, () => ({})],
    ["hold", "POST", () => path + "/tree-holds", () => ({ mode: "pause" }), 201],
    ["delete", "DELETE", () => path, () => ({}), 200, 404],
    ["terminate", "POST", () => botPath + "/terminate", () => ({})],
  ];
  const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: bot.id, status: "running",
    invocationSource: "on_demand", startedAt: new Date() }).returning();
  steps.unshift(["stop", "POST", () => "heartbeat-runs/" + run!.id + "/cancel", () => ({})]);
  let cursor = (await calls()).length;
  const wrong: string[] = [];
  for (const [label, method, getPath, body, status = 200, repeat = status, keys = [first, second]] of steps) {
    const target = getPath(), data = body();
    for (const [i, key] of keys.entries()) {
      const response = await send(method, "/api/" + target, data, key.token);
      expect.soft(response.status, label).toBe(i === 0 ? status : repeat);
      const result = await response.json();
      if (!i) out[label] = result;
      const rows = await calls();
      const added = rows.slice(cursor);
      const route = added[0]?.details.route;
      const segments = ("/api/" + target).split("/");
      const pattern = route?.split("/") ?? [];
      const matches = pattern.length === segments.length && segments.every((part, i) =>
        part === pattern[i] || pattern[i]?.startsWith(":"));
      if (added.length !== 1 || !matches || /[a-f0-9]{8}-/i.test(route)) wrong.push(label);
      else expect.soft(added, label).toEqual([keyRow(key, method, route, response.status)]);
      cursor = rows.length;
    }
  }
  expect(wrong).toEqual([]);
}, 240_000);

it("never discloses refused calls to a foreign company or a former membership", async () => {
  // This person is a viewer here, an operator in a second company and
  // has never been a member of the third. Sign in before minting both keys.
  const [secondCompany, third] = await db.insert(companies).values([
    { name: "Cedar Example", issuePrefix: "CED" }, { name: "Elm Example", issuePrefix: "ELM" },
  ]).returning();
  const [membership] = await db.insert(companyMemberships).values({
    companyId: secondCompany!.id, principalType: "user", principalId: reader, membershipRole: "operator",
  }).returning();
  async function mint(name: string, scope: string | null) {
    const r = await send("POST", "/api/board-api-keys", { name, companyId: scope }, undefined, otherCookie);
    expect(r.status).toBe(201);
    return r.json();
  }
  const wide = await mint("Personal", null);
  const limited = await mint("Limited", secondCompany!.id);
  async function refused(company: string, key: Key) {
    const start = (await calls()).length;
    await api("PATCH", "companies/" + company, { description: "Not allowed" }, key.token, 403);
    return (await calls()).slice(start);
  }
  // Read across all companies so a misplaced row can't pass as a missing one.
  expect.soft(await refused(third!.id, wide)).toEqual([]);
  expect.soft(await refused(companyId, wide)).toEqual([]); // viewer: membership alone is not a passed write check
  expect(await refused(third!.id, limited)).toMatchObject([
    { actor_id: reader, entity_id: limited.id, company_id: secondCompany!.id, details: { answer: 403 } },
  ]);
  await db.$client`update company_memberships set status = 'inactive' where id = ${membership!.id}`;
  expect(await refused(secondCompany!.id, limited)).toEqual([]);
});

it("selects the checked company for a multi-company key, never guessing on instance calls", async () => {
  const other = (await api("POST", "companies", { name: "Birch Example" }, undefined, 201)).id;
  const issue = await task();
  const n = (await calls()).length;
  await api("PATCH", "issues/" + issue.id, { title: "Another title" }, unlimited.token);
  await api("PATCH", "auth/profile", { name: "Ada Example" }, unlimited.token);
  expect((await calls()).slice(n)).toEqual([keyRow(unlimited, "PATCH", "/api/issues/:id", 200)]);
  const feed: Row[] = await api("GET", "companies/" + other + "/activity");
  expect(feed.filter(r => [toolAction, keyAction].includes(r.action))).toEqual([]);
});

// Each assertion considers every company, including any sole membership that
// might wrongly have received a row intended for a new company.
async function newCaller(label: string, admin = true) {
  const user = await person(label + " Example", label + "@example.test", admin);
  const response = await send("POST", "/api/board-api-keys", { name: label }, undefined, user.session);
  expect(response.status).toBe(201);
  const key: Key = await response.json();
  return { ...user, key };
}
type Caller = Pick<Awaited<ReturnType<typeof newCaller>>, "id" | "key">;
async function checkDestination(before: number, caller: Caller, destination: string, answer: number, label: string) {
  const rows = (await calls()).slice(before);
  expect.soft(rows, label).toMatchObject([{ actor_id: caller.id, entity_id: caller.key.id,
    action: keyAction, company_id: destination, details: { keyName: caller.key.name, answer } }]);
}

describe("call destinations", () => {
  it("uses the company created or joined, starting with zero, one and two memberships", async () => {
    const creator = await newCaller("Creator");
    const member = await newCaller("Member", false);
    for (const name of ["Oak", "Maple", "Hazel"]) {
      const before = (await calls()).length;
      const created = await api("POST", "companies", { name }, creator.key.token, 201);
      await checkDestination(before, creator, created.id, 201, "create " + name);
      const invite = await send("POST", "/api/companies/" + created.id + "/invites",
        { allowedJoinTypes: "human", humanRole: "operator" }, undefined, creator.session);
      expect(invite.status).toBe(201);
      const { token } = await invite.json();
      const cursor = (await calls()).length;
      const accepted = await send("POST", "/api/invites/" + token + "/accept", { requestType: "human" }, member.key.token);
      expect(accepted.status).toBe(202);
      expect((await accepted.json()).status).toBe("approved");
      await checkDestination(cursor, member, created.id, 202, "join " + name);
    }
  }, 240_000);

  it("keeps an accepted invite's row in the joined company, even if the membership ends before the row is saved", async () => {
    const [joined, another] = await Promise.all(["Juniper", "Laurel"].map(async name =>
      (await api("POST", "companies", { name }, undefined, 201)).id as string));
    const member = await newCaller("Returning", false);
    // Suspended there and active in two others, so that no other company can stand in for it.
    await db.insert(companyMemberships).values([companyId, another!, joined!].map(id => ({ companyId: id, principalId: member.id,
      principalType: "user", membershipRole: "operator", status: id === joined ? "suspended" : "active" })));
    const invite = async () => (await api("POST", "companies/" + joined + "/invites", { allowedJoinTypes: "human", humanRole: "operator" }, undefined, 201)).token as string;
    const refused = (await calls()).length;
    await db.$client.unsafe(`alter table company_memberships add constraint refuse_join check (principal_id <> '${member.id}' or company_id <> '${joined}' or status <> 'active') not valid`);
    try {
      expect((await send("POST", "/api/invites/" + await invite() + "/accept", { requestType: "human" }, member.key.token)).status).toBe(500);
      // Still suspended there, so that company must not get the row.
      expect((await calls()).slice(refused)).toEqual([]);
    } finally {
      await db.$client`alter table company_memberships drop constraint refuse_join`;
    }
    const token = await invite();
    const before = (await calls()).length;
    // Once the join is saved, but before the answer: so in any case before the row.
    await db.$client.unsafe(`
      create function end_membership() returns trigger language plpgsql as 'begin
        update company_memberships set status = ''suspended'' where company_id = new.company_id and principal_id = new.requesting_user_id and status = ''active'';
        return new; end';
      create trigger end_membership before update on join_requests for each row when (new.status = 'approved') execute function end_membership();
    `);
    try {
      expect((await send("POST", "/api/invites/" + token + "/accept", { requestType: "human" }, member.key.token)).status).toBe(202);
    } finally {
      await db.$client.unsafe("drop trigger end_membership on join_requests; drop function end_membership");
    }
    expect(await db.$client`select status from company_memberships where company_id = ${joined!} and principal_id = ${member.id}`).toEqual([{ status: "suspended" }]);
    await checkDestination(before, member, joined!, 202, "joined, and suspended again");
  }, 120_000);

  it("uses the joined company for both of two accepts sent at once", async () => {
    const joined = (await api("POST", "companies", { name: "Hornbeam" }, undefined, 201)).id as string;
    const member = await newCaller("Impatient", false);
    await db.insert(companyMemberships).values({ companyId, principalId: member.id, principalType: "user", membershipRole: "operator", status: "active" });
    const { token } = await api("POST", "companies/" + joined + "/invites", { allowedJoinTypes: "human", humanRole: "operator" }, undefined, 201);
    const before = (await calls()).length;
    let replies: Promise<Response[]>;
    await db.$client.begin(async tx => {
      // Both have signed in and read the invite before either can accept it.
      await tx`select 1 from invites where company_id = ${joined} for update`;
      replies = Promise.all([1, 2].map(() => send("POST", "/api/invites/" + token + "/accept", { requestType: "human" }, member.key.token)));
      const deadline = AbortSignal.timeout(30_000);
      while ((await db.$client`select 1 from pg_stat_activity where cardinality(pg_blocking_pids(pid)) > 0 and query like 'update "invites"%'`).length < 2) deadline.throwIfAborted();
    });
    expect((await replies!).map(({ status }) => status)).toEqual([202, 202]);
    expect((await calls()).slice(before)).toEqual(Array(2).fill({ ...keyRow(member.key, "POST", "/api/invites/:token/accept", 202), actor_id: member.id, company_id: joined }));
  }, 120_000);

  it("uses the company of an invite that a second accept finishes, and of links between primary agents", async () => {
    const joined = (await api("POST", "companies", { name: "Hawthorn" }, undefined, 201)).id as string;
    // The first agent becomes the owner's own.
    const [, bot] = [await api("POST", "companies/" + joined + "/agents", agent, undefined, 201),
      await api("POST", "companies/" + joined + "/agents", { ...agent, name: "Second bot" }, undefined, 201)];
    const member = await newCaller("Finisher", false);
    // With two more companies, so that no single one can stand in for it.
    const another = (await api("POST", "companies", { name: "Rosemary" }, undefined, 201)).id as string;
    await db.insert(companyMemberships).values([companyId, another].map(id => ({ companyId: id, principalId: member.id,
      principalType: "user", membershipRole: "operator", status: "active" })));
    const { token } = await api("POST", "companies/" + joined + "/invites", { allowedJoinTypes: "human", humanRole: "operator", primaryAgentId: bot.id }, undefined, 201);
    const accept = async (answer: number, label: string) => {
      const before = (await calls()).length;
      expect((await send("POST", "/api/invites/" + token + "/accept", { requestType: "human", confirmPrimaryAgentId: bot.id }, member.key.token)).status, label).toBe(answer);
      await checkDestination(before, member, joined, answer, label);
    };
    await db.$client.unsafe(`alter table user_company_preferences add constraint refuse_binding check (user_id <> '${member.id}' or primary_agent_id is null) not valid`);
    try {
      await accept(500, "joined, but the agent isn't set");
    } finally {
      await db.$client`alter table user_company_preferences drop constraint refuse_binding`;
    }
    await accept(202, "the agent is set");
    const link = async (path: string, data: object, answer: number) => {
      const before = (await calls()).length;
      const reply = await send("POST", "/api/companies/" + joined + "/primary-agent-links" + path, data, unlimited.token);
      expect(reply.status, "link " + path).toBe(answer);
      await checkDestination(before, { id: owner, key: unlimited }, joined, answer, "link " + path);
      return reply.json();
    };
    await api("PATCH", "instance/settings/experimental", { enablePrimaryAgentLinks: true });
    await link("", { userId: member.id, checkedAt: new Date().toISOString(), peer: { server: origin, companyId: another, userId: member.id } }, 201);
    const [made] = (await api("GET", "companies/" + joined + "/primary-agent-links?userId=" + member.id)).links;
    for (const path of ["admin-stop", "admin-restart", "reissue"]) await link("/" + made.id + "/" + path, {}, 200);
  }, 240_000);

  it("uses the checked company for channels, ordinary comments, claims, stars, preferences, chat accounts and agent invites", async () => {
    const target = (await api("POST", "companies", { name: "Clover" }, undefined, 201)).id;
    const prefix = "companies/" + target;
    const project = await api("POST", prefix + "/projects", { name: "Notes" }, undefined, 201);
    const issue = await api("POST", prefix + "/issues", { title: "Review", status: "todo" }, undefined, 201);
    const bot = await api("POST", prefix + "/agents", agent, undefined, 201);
    const change = async (method: string, path: string, data: object, label = path) => {
      const before = (await calls()).length;
      const reply = await send(method, "/api/" + path, data, unlimited.token);
      expect(reply.ok, label + " " + reply.status).toBe(true);
      await checkDestination(before, { id: owner, key: unlimited }, target, reply.status, label);
      return reply.json();
    };
    await change("POST", prefix + "/channels", { path: "reviews" });
    const post = await change("POST", prefix + "/channels/posts", { channel: "reviews", title: "Draft", text: "Ready" });
    await change("POST", "issues/" + post.id + "/comments", { body: "Looks good" });
    await change("POST", prefix + "/tasks/claim", { issueId: issue.id, lease: "10m" });
    await change("PUT", prefix + "/resource-memberships/me/projects/" + project.id, { starred: true });
    await change("PUT", prefix + "/resource-memberships/me/agents/" + bot.id, { starred: true });
    await change("PUT", prefix + "/workspace-preferences/me", { timeZone: "UTC" });
    // Linking a chat account names no company: the invitation's token leads to it.
    const [application] = await db.insert(toolApplications).values({ companyId: target, name: "Chat", applicationKey: randomUUID(), type: "chat" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId: target, applicationId: application!.id, name: "Chat",
      uid: randomUUID(), transport: "chat_sdk", connectionPurpose: "channel", status: "active", enabled: true }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId: target, connectionId: connection!.id, assignedAgentId: bot.id,
      provider: "github", publicId: randomUUID(), status: "active" }).returning();
    const [account] = await db.insert(chatExternalPrincipals).values({ companyId: target, provider: "github",
      providerAccountId: "example", externalId: "ada-example" }).returning();
    const token = randomBytes(32).toString("hex");
    await db.insert(chatIdentityLinks).values({ companyId: target, endpointId: endpoint!.id, principalId: account!.id,
      confirmationTokenHash: createHash("sha256").update(token).digest("hex"), expiresAt: new Date(Date.now() + 60_000) });
    await change("POST", "chat-identity-links/confirm", { token });
    expect(await db.$client`select paperclip_user_id, status from chat_identity_links where endpoint_id = ${endpoint!.id}`)
      .toEqual([{ paperclip_user_id: owner, status: "linked" }]);
    const invite = await api("POST", prefix + "/invites", { allowedJoinTypes: "agent" }, undefined, 201);
    const joining = await change("POST", "invites/" + invite.token + "/accept",
      { requestType: "agent", agentName: "Visiting bot" }, "accept an agent invite");
    expect(joining.status).toBe("pending_approval");
    // Company access passes first; a missing template needs no live environment provider.
    const before = (await calls()).length;
    await api("POST", "environments/" + randomUUID() + "/custom-image-template/rollback?companyId=" + target, {}, unlimited.token, 404);
    await checkDestination(before, { id: owner, key: unlimited }, target, 404, "custom image");
  }, 60_000);

  it.each(["inline", "background"])("waits for the %s import destination with zero, one and two memberships", async mode => {
    const caller = await newCaller(mode);
    const include = { company: true, agents: false, projects: false, skills: false, issues: false };
    const exported = await api("POST", company + "/export", { include });
    const source = { type: "inline", rootPath: exported.rootPath, files: exported.files };
    const run = async (target: object, safeSource?: string) => {
      const background = mode === "background" && !safeSource;
      const path = safeSource ? "companies/" + safeSource + "/imports/apply" : "companies/import" + (background ? "?async=1" : "");
      const before = (await calls()).length;
      const response = await api("POST", path, { source, include, target, collisionStrategy: "rename" },
        caller.key.token, background ? 202 : 200);
      let saved = response.company;
      if (background) {
        const deadline = AbortSignal.timeout(60_000);
        for (;;) {
          deadline.throwIfAborted();
          const status = await send("GET", response.statusUrl, undefined, caller.key.token);
          expect(status.status).toBe(200);
          const { job } = await status.json();
          if (job.status === "running") continue;
          expect(job.status).toBe("succeeded");
          saved = job.importResult.company;
          break;
        }
      }
      expect(saved.id).toBeTruthy();
      await checkDestination(before, caller, saved.id, background ? 202 : 200, path);
      return saved.id;
    };
    const initial = await run({ mode: "new_company", newCompanyName: mode + " Pine" });
    await run({ mode: "new_company", newCompanyName: mode + " Ash" });
    await run({ mode: "new_company", newCompanyName: mode + " Fir" });
    expect(await run({ mode: "existing_company", companyId: initial })).toBe(initial);
    if (mode === "background") {
      // The import makes the caller a member, and somebody ends that before it is done.
      const before = (await calls()).length;
      const left = await db.$client.begin(async tx => {
        await tx`lock table principal_permission_grants in share mode`;
        await api("POST", "companies/import?async=1", { source, include, target: { mode: "new_company", newCompanyName: "Short stay" }, collisionStrategy: "rename" },
          caller.key.token, 202);
        await blockedBy(tx, "%principal_permission_grants%", AbortSignal.timeout(30_000));
        const [row] = await db.$client`update company_memberships set status = 'suspended' from companies
          where companies.id = company_id and name = 'Short stay' and principal_id = ${caller.id} returning company_id`;
        return row!.company_id;
      });
      const deadline = AbortSignal.timeout(30_000);
      while ((await calls()).length === before) deadline.throwIfAborted();
      await checkDestination(before, caller, left, 202, "ended during the import");
    }
    if (mode === "inline") {
      await run({ mode: "new_company", newCompanyName: "Safe copy" }, initial);
      await db.insert(companyMemberships).values({
        companyId: initial, principalId: owner, principalType: "user", membershipRole: "owner",
      });
      // Members are copied one by one, oldest first, and each is saved on its own. If the
      // copy stops at the other member, the caller has joined only when it came first.
      for (const joined of [true, false]) {
        if (!joined) await db.$client`update company_memberships set created_at = now() - interval '1 day'
          where company_id = ${initial} and principal_id = ${owner}`;
        const name = joined ? "Stopped after the caller" : "Stopped before the caller";
        const before = (await calls()).length;
        await db.$client.unsafe(`alter table company_memberships add constraint refuse_member check (principal_id <> '${owner}') not valid`);
        try {
          await api("POST", "companies/" + initial + "/imports/apply", {
            source, include, target: { mode: "new_company", newCompanyName: name }, collisionStrategy: "rename",
          }, caller.key.token, 500);
        } finally {
          await db.$client`alter table company_memberships drop constraint refuse_member`;
        }
        const [left] = await db.$client`select id from companies where name = ${name}`;
        const members = await db.$client`select principal_type, principal_id, status from company_memberships where company_id = ${left!.id}`;
        expect([...members], name).toEqual(joined ? [{ principal_type: "user", principal_id: caller.id, status: "active" }] : []);
        await checkDestination(before, caller, joined ? left!.id : initial, 500, name);
      }
      // This time the caller leaves the source after the access check but
      // before the active users are copied. Only the other member moves over.
      const before = (await calls()).length;
      let copy: Promise<Response>;
      await db.$client.begin(async tx => {
        await tx`lock table companies in share mode`;
        copy = send("POST", "/api/companies/" + initial + "/imports/apply", {
          source, include, target: { mode: "new_company", newCompanyName: "Other members" }, collisionStrategy: "rename",
        }, caller.key.token);
        const deadline = AbortSignal.timeout(30_000);
        for (;;) {
          deadline.throwIfAborted();
          const [waiting] = await tx`select 1 from pg_locks where relation = 'companies'::regclass
            and mode = 'RowExclusiveLock' and not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`;
          if (waiting) break;
        }
        await tx`update company_memberships set status = 'inactive' where company_id = ${initial} and principal_id = ${caller.id}`;
      });
      const response = await copy!;
      expect(response.status).toBe(200);
      const destination = (await response.json()).company.id;
      const members = await db.$client`select principal_id from company_memberships
        where company_id = ${destination} and principal_type = 'user' and status = 'active'`;
      expect(members.map(member => member.principal_id)).toEqual([owner]);
      await checkDestination(before, caller, initial, 200, "not copied");
    }
  }, 180_000);
});

it("answers 60 refused requests and a browser read while only one key insert waits", async () => {
  const issue = await task();
  const other = (await api("POST", "companies", { name: "Willow" }, undefined, 201)).id;
  const n = (await calls()).length;
  let waiters = 0;
  let responses: Promise<number[]>;
  await db.$client.begin(async tx => {
    await tx`lock table activity_log in share mode`;
    let answered = false;
    responses = Promise.all(Array.from({ length: 60 }, async () => {
      const reply = await send("POST", "/api/companies/" + other + "/issues", { title: "Denied" }, first.token);
      return reply.status;
    })).then(async statuses => {
      const read = await send("GET", "/api/issues/" + issue.id);
      answered = true;
      return [...statuses, read.status];
    });
    // Release on a second waiter even if the ordinary pool has filled up.
    // The lock holder needs no free connection to observe that regression.
    const deadline = AbortSignal.timeout(30_000);
    do {
      deadline.throwIfAborted();
      const [row] = await tx`select count(*)::int as n from pg_locks
        where relation = 'activity_log'::regclass and mode = 'RowExclusiveLock' and not granted`;
      waiters = row!.n;
    } while (waiters < 2 && (!answered || !waiters));
  });
  expect(await responses!).toEqual([...Array(60).fill(403), 200]);
  expect((await calls()).slice(n)).toEqual(Array(60).fill(keyRow(first, "POST", "/api/companies/:companyId/issues", 403)));
  expect(waiters).toBe(1);
}, 60_000);

it("saves the other rows past a stuck write, a refused row and a retry that is stuck too", async () => {
  const other = (await api("POST", "companies", { name: "Alder" }, undefined, 201)).id;
  const stuck = await makeKey("Stuck key", other);
  const held = await makeKey("Held key");
  const n = (await calls()).length;
  const refused = async (key: Key) =>
    expect((await send("POST", "/api/companies/" + randomUUID() + "/issues", { title: "Denied" }, key.token)).status).toBe(403);
  const saved = () => db.$client`select details->>'keyName' as name from activity_log
    where action in (${keyAction}, ${toolAction}) order by created_at, id offset ${n}`;
  await db.$client.unsafe(`
    alter table activity_log add constraint refuse_call check (details->>'keyName' is distinct from 'Second key') not valid;
    create function hold_call() returns trigger language plpgsql as 'begin perform pg_advisory_xact_lock(4242); return new; end';
    create trigger hold_call before insert on activity_log for each row when (new.details->>'keyName' = 'Held key') execute function hold_call();
  `);
  try {
    await db.$client.begin(async tx => {
      await tx`select 1 from companies where id = ${other} for update`;
      await tx`select pg_advisory_xact_lock(4242)`;
      await refused(stuck);
      const deadline = AbortSignal.timeout(60_000);
      await blockedBy(tx, savingCall, deadline);
      // These wait together. The second key's row makes the database refuse all three,
      // and on its own the next one doesn't come back either.
      for (const key of [second, held, first]) await refused(key);
      while (!(await saved()).length) {
        deadline.throwIfAborted();
        await new Promise(resolve => setTimeout(resolve, 100));
      }
      expect(Array.from(await saved())).toEqual([{ name: first.name }]);
      // An attempt that is given up also ends in the database, so none pile up there: a later one waits alone.
      const attempts = async () => (await db.$client<{ start: string }[]>`select query_start::text as start from pg_stat_activity
        where cardinality(pg_blocking_pids(pid)) > 0 and query like ${savingCall}`).map(({ start }) => start);
      let [given] = await attempts();
      for (;;) {
        const waiting = await attempts();
        expect(waiting.length).toBeLessThan(2);
        given ??= waiting[0];
        if (waiting.length === 1 && waiting[0] !== given) break;
        deadline.throwIfAborted();
        await new Promise(resolve => setTimeout(resolve, 50));
      }
      await tx`select pg_terminate_backend(${await blockedBy(tx, savingCall, deadline)})`;
    });
    expect((await calls()).slice(n).map(row => row.details.keyName).sort()).toEqual([first.name, held.name, stuck.name].sort());
  } finally {
    await db.$client.unsafe("drop trigger hold_call on activity_log; drop function hold_call; alter table activity_log drop constraint refuse_call");
  }
}, 90_000);

it("saves rows that take the database too long together", async () => {
  const change = async () =>
    expect((await send("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, first.token)).status).toBe(200);
  const n = (await calls()).length;
  // Longer for all of them than any limit for one write.
  await db.$client.unsafe(`
    create function slow_call() returns trigger language plpgsql as 'begin perform pg_sleep(0.3); return new; end';
    create trigger slow_call before insert on activity_log for each row when (new.action = '${keyAction}') execute function slow_call();
  `);
  try {
    await Promise.all(Array.from({ length: 40 }, change));
    expect((await calls()).slice(n)).toEqual(Array(40).fill(keyRow(first, "PUT", "/api/sidebar-preferences/me", 200)));
  } finally {
    await db.$client.unsafe("drop trigger slow_call on activity_log; drop function slow_call");
  }
}, 90_000);

it("saves a slow company's rows although a quick one has its turns in between", async () => {
  const quick = await makeKey("Quick key", (await api("POST", "companies", { name: "Thyme" }, undefined, 201)).id);
  const n = (await calls()).length;
  await db.$client.unsafe(`
    create function slow_call() returns trigger language plpgsql as 'begin perform pg_sleep(0.1); return new; end';
    create trigger slow_call before insert on activity_log for each row when (new.details->>'keyName' = '${first.name}') execute function slow_call();
  `);
  const saved = async () => (await db.$client`select 1 from activity_log where action = ${keyAction} and entity_id = ${first.id}`).length;
  try {
    const before = await saved();
    const change = async (key: Key) =>
      expect((await send("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, key.token)).status).toBe(200);
    await Promise.all(Array.from({ length: 80 }, () => change(first)));
    const deadline = AbortSignal.timeout(60_000);
    while (await saved() < before + 80) {
      deadline.throwIfAborted();
      await change(quick);
      await new Promise(resolve => setTimeout(resolve, 100));
    }
  } finally {
    await db.$client.unsafe("drop trigger slow_call on activity_log; drop function slow_call");
  }
  expect((await calls()).slice(n).filter(row => row.entity_id === first.id)).toEqual(Array(80).fill(keyRow(first, "PUT", "/api/sidebar-preferences/me", 200)));
}, 120_000);

it("saves the good rows past ones that a trigger can't handle, and those too once it can", async () => {
  const waiting = await makeKey("Waiting key");
  const n = (await calls()).length;
  // Neither error says that the row itself is bad.
  await db.$client.unsafe(`
    create function look_up() returns trigger language plpgsql as 'declare label text; begin
      if new.details->>''keyName'' = ''Second key'' then select 1 into strict label where false; else perform 1 from call_labels; end if;
      return new; end';
    create trigger look_up before insert on activity_log for each row when (new.details->>'keyName' in ('Second key', 'Waiting key')) execute function look_up();
  `);
  const names = async () => (await db.$client`select details->>'keyName' as name from activity_log
    where action in (${keyAction}, ${toolAction}) order by created_at, id offset ${n}`).map(row => row.name as string);
  try {
    for (const key of [waiting, second, first, waiting, second, first])
      expect((await send("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, key.token)).status).toBe(200);
    const deadline = AbortSignal.timeout(30_000);
    while ((await names()).length < 2) {
      deadline.throwIfAborted();
      await new Promise(resolve => setTimeout(resolve, 100));
    }
    expect(await names()).toEqual([first.name, first.name]);
  } finally {
    await db.$client.unsafe("drop trigger look_up on activity_log; drop function look_up");
  }
  expect((await calls()).slice(n).map(row => row.details.keyName).sort()).toEqual([first, second, waiting].flatMap(key => [key.name, key.name]).sort());
}, 90_000);

it("saves the row of a change once the database takes writes again", async () => {
  const change = async () =>
    expect((await send("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, first.token)).status).toBe(200);
  await change();
  const n = (await calls()).length;
  const name = new URL(database.connectionString).pathname.slice(1);
  const writers = async () => (await db.$client<{ pid: number }[]>`select pid from pg_stat_activity where application_name = 'paperclip-call-activity'`).map(({ pid }) => pid);
  const [{ now: since }] = await db.$client<{ now: Date }[]>`select now()`;
  try {
    // New sessions can't write, as after a failover. The sessions that requests use are open already.
    await db.$client.unsafe(`alter database "${name}" set default_transaction_read_only = on`);
    await db.$client`select pg_terminate_backend(pid) from pg_stat_activity where application_name = 'paperclip-call-activity'`;
    await change();
    const deadline = AbortSignal.timeout(30_000);
    // It opens a new session after each refusal. Each lasts only a few milliseconds, so look all the time.
    for (const seen = new Set<number>(); seen.size < 2;) {
      deadline.throwIfAborted();
      for (const pid of await writers()) seen.add(pid);
    }
  } finally {
    await db.$client.unsafe(`alter database "${name}" reset default_transaction_read_only`);
    // Any other session from that time would still refuse to write.
    await db.$client`select pg_terminate_backend(pid) from pg_stat_activity where backend_start >= ${since}
      and datname = ${name} and pid <> pg_backend_pid() and application_name <> 'paperclip-call-activity'`;
  }
  expect((await calls()).slice(n)).toEqual([keyRow(first, "PUT", "/api/sidebar-preferences/me", 200)]);
}, 90_000);

/** A way to the database where a test decides on each answer. It knows how the connection began and what was asked last. */
async function databasePath(answer: (asked: string, reply: (change?: (data: string) => string) => void, cut: () => void) => void) {
  const url = new URL(database.connectionString);
  const { hostname, port } = url;
  const clients = new Map<Socket, () => string>();
  const path = createTcpServer(client => {
    clients.set(client, () => latest);
    client.once("close", () => clients.delete(client));
    const upstream = createConnection(Number(port), hostname);
    let began = "";
    let latest = "";
    client.on("data", data => {
      began ||= data.toString("latin1");
      latest = (latest + data.toString("latin1")).slice(-10_000);
      upstream.write(data);
    });
    upstream.on("data", data => answer(began + latest, (change = same => same) => {
      if (!client.destroyed) client.write(Buffer.from(change(data.toString("latin1")), "latin1"));
    }, () => client.destroy()));
    for (const [end, other] of [[client, upstream], [upstream, client]] as const) end.on("error", () => {}).on("close", () => other.destroy());
  }).listen(0, "127.0.0.1");
  await once(path, "listening");
  url.hostname = "127.0.0.1";
  url.port = String((path.address() as { port: number }).port);
  return { url: url.href, close: () => path.close(), cut: (asked: string) => { for (const [client, latest] of clients) if (latest().includes(asked)) client.destroy(); } };
}

// Only a process of its own really stops. It shares this file's database, people and keys.
async function startServer({ exits = true, databaseUrl = database.connectionString } = {}) {
  const probe = createServer().listen(0, "127.0.0.1");
  await once(probe, "listening");
  const { port } = probe.address() as { port: number };
  await new Promise(resolve => probe.close(resolve));
  const base = "http://127.0.0.1:" + port;
  const home = join(directory, "server-" + port);
  // Without process.exit, the way a program stops a server that it started itself.
  const launch = exits ? ["--import", "tsx", "src/index.ts"] : ["--import", "tsx", "--input-type=module", "-e",
    "const { startServer } = await import('./src/index.ts'); const server = await startServer(); process.once('SIGUSR2', () => void server.shutdown());"];
  const child = spawn(process.execPath, launch, {
    cwd: join(import.meta.dirname, "../.."), stdio: ["ignore", "pipe", "ignore"],
    env: { PATH: process.env.PATH, HOME: home, PAPERCLIP_HOME: home, NODE_ENV: "production", DATABASE_URL: databaseUrl,
      HOST: "127.0.0.1", PORT: String(port), SERVE_UI: "false", PAPERCLIP_PUBLIC_URL: base, PAPERCLIP_AUTH_PUBLIC_BASE_URL: base,
      PAPERCLIP_AUTH_BASE_URL_MODE: "explicit", PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private",
      BETTER_AUTH_SECRET: process.env.BETTER_AUTH_SECRET, PAPERCLIP_SECRETS_MASTER_KEY: process.env.PAPERCLIP_SECRETS_MASTER_KEY,
      HEARTBEAT_SCHEDULER_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_TELEMETRY_DISABLED: "1",
      // Imports in these tests hold up to two of the three. A stuck row must take neither the one
      // left for requests nor the only connection for locks.
      PAPERCLIP_PROCESS_DB_POOL_MAX: "3", DATABASE_DEDICATED_CONNECTION_MAX: "1", DATABASE_DEDICATED_CONNECTION_WAIT_MS: "300000" },
  });
  let log = "";
  child.stdout!.on("data", chunk => { log += chunk; });
  const stopped = once(child, "exit");
  const until = async <T>(ready: () => Promise<T> | T, mayStop = false): Promise<NonNullable<T>> => {
    const deadline = AbortSignal.timeout(90_000);
    for (;;) {
      const value = await ready();
      if (value) return value;
      deadline.throwIfAborted();
      if (!mayStop && child.exitCode !== null) throw new Error("The server stopped early");
      await new Promise(resolve => setTimeout(resolve, 100));
    }
  };
  await until(() => fetch(base + "/api/health").then(reply => reply.ok, () => false)).catch(error => { child.kill("SIGKILL"); throw error; });
  await api("POST", company + "/projects", { name: "Moving" }, undefined, 201);
  const include = { company: true, projects: true, agents: false, skills: false, issues: false };
  const exported = await api("POST", company + "/export", { include });
  const change = (method: string, path: string, data: unknown, key: Key) => fetch(base + path, { method, signal: AbortSignal.timeout(60_000),
    headers: { "content-type": "application/json", authorization: "Bearer " + key.token }, body: JSON.stringify(data) });
  return {
    until, change,
    move: (path: string, newCompanyName: string, projects: boolean, key: Key) =>
      change("POST", path, { include: { ...include, projects }, collisionStrategy: "rename",
        source: { type: "inline", rootPath: exported.rootPath, files: exported.files }, target: { mode: "new_company", newCompanyName } }, key),
    member: (name: string, person: string) => until(async () => {
      const [row] = await db.$client<{ id: string }[]>`select companies.id from companies join company_memberships on company_id = companies.id
        where name = ${name} and principal_id = ${person}`;
      return row?.id;
    }),
    stop: () => child.kill(exits ? "SIGTERM" : "SIGUSR2"),
    // The rows are saved right after this step.
    services: () => until(() => log.includes('"app_services_shutdown"'), true),
    async stopped(within = 90_000) {
      const late = AbortSignal.timeout(within);
      expect(await Promise.race([stopped, once(late, "abort").then(() => "still running")])).toEqual([0, null]);
    },
    kill: () => { if (child.exitCode === null) child.kill("SIGKILL"); },
  };
}

it("saves every row it can before the server stops, past a dead connection, a stuck company, a refused row and unfinished imports", async () => {
  const other = (await api("POST", "companies", { name: "Rowan" }, undefined, 201)).id;
  const stuck = await makeKey("Stuck at the stop", other);
  // Has one company already, where a row lands if the import's own company is missed.
  const late = await newCaller("Late");
  await api("POST", "companies", { name: "Old place" }, late.key.token, 201);
  const server = await startServer();
  const importing = await db.$client.reserve();
  const joining = await db.$client.reserve();
  const holding = await db.$client.reserve();
  const saving = await db.$client.reserve();
  let silent: number | undefined;
  // Holds up one key's rows only. A lock on its whole company would also catch the server's own
  // background work, and with it the last connection for requests.
  await db.$client.unsafe(`
    alter table activity_log add constraint refuse_call check (details->>'keyName' is distinct from 'Second key') not valid;
    create function hold_call() returns trigger language plpgsql as 'begin perform pg_advisory_xact_lock(4244); return new; end';
    create trigger hold_call before insert on activity_log for each row when (new.details->>'keyName' = 'Stuck at the stop') execute function hold_call();
  `);
  try {
    const n = (await calls()).length;
    const refused = async (key: Key) =>
      expect((await server.change("POST", "/api/companies/" + randomUUID() + "/issues", { title: "Denied" }, key)).status).toBe(403);
    await holding`begin`;
    await holding`select pg_advisory_xact_lock(4244)`;
    await refused(stuck);
    await blockedBy(holding, savingCall, AbortSignal.timeout(30_000));
    // Needs the only connection for locks. The stuck row must not have it.
    expect((await server.change("POST", "/api/" + company + "/onboarding-seed", { revision: "first" }, first)).status).toBe(200);
    await importing`begin`;
    await importing`lock table projects in exclusive mode`;
    expect((await server.move("/api/companies/import?async=1", "Half moved", true, unlimited)).status).toBe(202);
    const moved = await server.member("Half moved", owner);
    await joining`begin`;
    await joining`lock table company_memberships in share mode`;
    expect((await server.move("/api/companies/import?async=1", "Moved late", false, late.key)).status).toBe(202);
    await blockedBy(joining, 'insert into "company_memberships"%', AbortSignal.timeout(30_000));
    await saving`begin`;
    await saving`set local lock_timeout = '30s'`;
    await saving`lock table activity_log in share mode`;
    const order = async () =>
      expect((await server.change("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, first)).status).toBe(200);
    // The first row is on its way when its connection goes silent. The rest wait behind it.
    await order();
    silent = await blockedBy(saving, savingCall, AbortSignal.timeout(30_000));
    process.kill(silent, "SIGSTOP");
    await Promise.all(Array.from({ length: 12 }, order));
    await Promise.all(Array.from({ length: 7 }, () => refused(first)));
    for (const key of [stuck, second, stuck]) await refused(key);
    server.stop();
    await server.services();
    await saving`commit`;
    // Only now does the second import save its membership and finish.
    await joining`commit`;
    await server.stopped();
    const saved = (await calls()).slice(n);
    // The silent connection comes back too late, with a row that is saved already.
    process.kill(silent, "SIGCONT");
    const deadline = AbortSignal.timeout(30_000);
    while ((await db.$client`select 1 from pg_stat_activity where pid = ${silent}`).length) deadline.throwIfAborted();
    silent = undefined;
    const rows = (await calls()).slice(n);
    expect(rows).toEqual(saved);
    const mine = (key: Key) => rows.filter(row => row.entity_id === key.id).sort((a, b) => a.details.route < b.details.route ? 1 : -1);
    expect(mine(first)).toEqual([...Array(13).fill(keyRow(first, "PUT", "/api/sidebar-preferences/me", 200)),
      keyRow(first, "POST", "/api/companies/:companyId/onboarding-seed", 200),
      ...Array(7).fill(keyRow(first, "POST", "/api/companies/:companyId/issues", 403))]);
    expect(mine(unlimited)).toEqual([{ ...keyRow(unlimited, "POST", "/api/companies/import", 202), company_id: moved }]);
    expect(mine(late.key)).toEqual([{ ...keyRow(late.key, "POST", "/api/companies/import", 202), actor_id: late.id,
      company_id: await server.member("Moved late", late.id) }]);
  } finally {
    if (silent) process.kill(silent, "SIGCONT");
    for (const held of [saving, joining, holding, importing]) {
      await held`rollback`;
      held.release();
    }
    server.kill();
    await db.$client.unsafe("drop trigger hold_call on activity_log; drop function hold_call; alter table activity_log drop constraint refuse_call");
  }
}, 240_000);

it("records a request that the stop cuts off", async () => {
  const server = await startServer();
  const importing = await db.$client.reserve();
  try {
    const n = (await calls()).length;
    await importing`begin`;
    await importing`lock table projects in exclusive mode`;
    const cut = server.move("/api/companies/import", "Cut off", true, unlimited).then(reply => reply.status, () => "no answer");
    const moved = await server.member("Cut off", owner);
    server.stop();
    await server.stopped();
    expect(await cut).toBe("no answer");
    expect((await calls()).slice(n)).toEqual([{ ...keyRow(unlimited, "POST", "/api/companies/import", "client_left"), company_id: moved }]);
  } finally {
    await importing`rollback`;
    importing.release();
    server.kill();
  }
}, 240_000);

it("keeps an accepted invite's row in the joined company, even if the answer to its commit gets lost and the membership ends", async () => {
  const joined = (await api("POST", "companies", { name: "Linden" }, undefined, 201)).id as string;
  // Active in one other company, where the row lands if this one is missed.
  const member = await newCaller("Interrupted", false);
  await db.insert(companyMemberships).values([joined, companyId].map(id => ({ companyId: id, principalId: member.id,
    principalType: "user", membershipRole: "operator", status: id === joined ? "suspended" : "active" })));
  const { token } = await api("POST", "companies/" + joined + "/invites", { allowedJoinTypes: "human", humanRole: "operator" }, undefined, 201);
  const ended: unknown[] = [];
  const path = await databasePath((asked, reply, cut) => {
    // The first answer after which it can be ended says that it is saved. It never arrives.
    if (!ended.length && asked.includes('update "company_memberships"')) void db.$client`update company_memberships set status = 'suspended'
      where company_id = ${joined} and principal_id = ${member.id} and status = 'active' returning 1`.then(rows => {
      ended.push(...rows);
      if (rows.length) cut(); else reply();
    });
    else reply();
  });
  const server = await startServer({ databaseUrl: path.url });
  try {
    const n = (await calls()).length;
    expect((await server.change("POST", "/api/invites/" + token + "/accept", { requestType: "human" }, member.key)).status).toBe(500);
    expect(ended.length).toBe(1);
    server.stop();
    await server.stopped();
    expect((await calls()).slice(n)).toMatchObject([{ actor_id: member.id, entity_id: member.key.id, company_id: joined, details: { answer: 500 } }]);
  } finally {
    server.kill();
    path.close();
  }
}, 240_000);

it("doesn't take a refused join for a saved one if its transaction's number belongs to another one after a failover", async () => {
  const joined = (await api("POST", "companies", { name: "Sycamore" }, undefined, 201)).id as string;
  const member = await newCaller("Refused", false);
  await db.insert(companyMemberships).values([joined, companyId].map(id => ({ companyId: id, principalId: member.id,
    principalType: "user", membershipRole: "operator", status: id === joined ? "suspended" : "active" })));
  const { token } = await api("POST", "companies/" + joined + "/invites", { allowedJoinTypes: "human", humanRole: "operator" }, undefined, 201);
  // A committed transaction of somebody else. The next numbers have as many digits, so one can stand in for the other in an answer.
  let other = "";
  while (other.length !== String(Number(other) + 5_000).length) [{ other }] = await db.$client<{ other: string }[]>`select pg_current_xact_id()::text as other`;
  let changed = 0;
  const path = await databasePath((asked, reply) => reply(data => {
    if (changed || !/pg_current_xact_id\(\)::text as "?(id|transactionId)"?/.test(asked)) return data;
    return data.replace(/(D\0\0\0.\0[\x01\x02]\0\0\0.)\d{3,}/s, (own, start) => { changed = own.length - start.length; return start + other; });
  }));
  const server = await startServer({ databaseUrl: path.url });
  await db.$client.unsafe(`alter table company_memberships add constraint refuse_join check (principal_id <> '${member.id}' or company_id <> '${joined}' or status <> 'active') not valid`);
  try {
    const n = (await calls()).length;
    expect((await server.change("POST", "/api/invites/" + token + "/accept", { requestType: "human" }, member.key)).status).toBe(500);
    expect(changed).toBe(other.length);
    server.stop();
    await server.stopped();
    // Still suspended there, so that company must not get the row.
    expect((await calls()).slice(n)).toMatchObject([{ actor_id: member.id, entity_id: member.key.id, company_id: companyId, details: { answer: 500 } }]);
  } finally {
    server.kill();
    path.close();
    await db.$client`alter table company_memberships drop constraint refuse_join`;
  }
}, 240_000);

it.each(["invite", "new company", "import", "safe import"])("waits for a join by %s whose commit is still under way when its connection breaks", async way => {
  const member = await newCaller("Undecided-" + way.replace(" ", "-"), way !== "invite");
  const joined = way + " Magnolia";
  await db.insert(companyMemberships).values({ companyId, principalId: member.id, principalType: "user", membershipRole: way === "invite" ? "operator" : "owner", status: "active" });
  const path = await databasePath((_, reply) => reply());
  const server = await startServer({ databaseUrl: path.url });
  const holding = await db.$client.reserve();
  await db.$client.unsafe(`
    create function hold_commit() returns trigger language plpgsql as 'begin perform pg_advisory_xact_lock(4247); return new; end';
    create constraint trigger hold_commit after insert on company_memberships deferrable initially deferred for each row
      when (new.principal_id = '${member.id}') execute function hold_commit();
  `);
  const join = async () => {
    if (way === "new company") return server.change("POST", "/api/companies", { name: joined }, member.key);
    if (way !== "invite") return server.move(way === "import" ? "/api/companies/import" : "/api/companies/" + companyId + "/imports/apply", joined, false, member.key);
    const { id } = await api("POST", "companies", { name: joined }, undefined, 201);
    const { token } = await api("POST", "companies/" + id + "/invites", { allowedJoinTypes: "human", humanRole: "operator" }, undefined, 201);
    return server.change("POST", "/api/invites/" + token + "/accept", { requestType: "human" }, member.key);
  };
  try {
    const n = (await calls()).length;
    await holding`begin`;
    await holding`select pg_advisory_xact_lock(4247)`;
    const answer = join();
    await blockedBy(holding, "commit%", AbortSignal.timeout(30_000));
    path.cut('insert into "company_memberships"');
    expect((await answer).status).toBe(500);
    // Once this row is there, the other one has had its turn.
    expect((await server.change("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, first)).status).toBe(200);
    const rows = async () => Array.from(await db.$client`select entity_id, company_id from activity_log where action in (${keyAction}, ${toolAction}) order by created_at, id offset ${n}`);
    await server.until(async () => (await rows()).some(row => row.entity_id === first.id));
    expect(await rows()).toEqual([{ entity_id: first.id, company_id: companyId }]);
    await holding`commit`;
    await server.until(async () => (await rows()).length > 1);
    expect((await rows())[1]).toEqual({ entity_id: member.key.id, company_id: await server.member(joined, member.id) });
  } finally {
    await holding`rollback`;
    holding.release();
    server.kill();
    path.close();
    await db.$client.unsafe("drop trigger hold_commit on company_memberships; drop function hold_commit");
  }
}, 240_000);

it("ends by itself after a stop, even if the database has gone silent", async () => {
  const server = await startServer({ exits: false });
  const saving = await db.$client.reserve();
  let silent: number | undefined;
  try {
    await saving`begin`;
    await saving`set local lock_timeout = '30s'`;
    await saving`lock table activity_log in share mode`;
    expect((await server.change("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, first)).status).toBe(200);
    silent = await blockedBy(saving, savingCall, AbortSignal.timeout(30_000));
    process.kill(silent, "SIGSTOP");
    server.stop();
    // Sooner than an idle connection closes on its own.
    await server.stopped(30_000);
  } finally {
    if (silent) process.kill(silent, "SIGCONT");
    await saving`rollback`;
    saving.release();
    server.kill();
  }
}, 240_000);

it("saves the rows of ten companies before the server stops, past five stuck ones and although each write takes a while", async () => {
  const added = (await db.insert(companies).values(Array.from({ length: 15 }, (_, i) => ({ name: "Slow " + i, issuePrefix: "SLOW" + i }))).returning()).map(({ id }) => id);
  await db.insert(companyMemberships).values(added.map(id => ({ companyId: id, principalId: owner, principalType: "user", membershipRole: "owner", status: "active" })));
  const [stuck, free] = [added.slice(0, 5), added.slice(5)];
  const held = await makeKey("Stuck companies", null);
  const server = await startServer();
  const holding = await db.$client.reserve();
  await db.$client.unsafe(`
    create function slow_call() returns trigger language plpgsql as 'begin
      if new.details->>''keyName'' = ''Stuck companies'' then perform pg_advisory_xact_lock(4246); else perform pg_sleep(0.3); end if;
      return new; end';
    create trigger slow_call before insert on activity_log for each row when (new.action = '${keyAction}') execute function slow_call();
  `);
  try {
    const n = (await calls()).length;
    await holding`begin`;
    await holding`select pg_advisory_xact_lock(4246)`;
    for (const [ids, key] of [[stuck, held], [free, unlimited]] as const) {
      const replies = await Promise.all(ids.map(id => server.change("POST", "/api/companies/" + id + "/goals", { title: "Grow", level: "company" }, key)));
      expect(replies.map(({ status }) => status)).toEqual(ids.map(() => 201));
    }
    server.stop();
    await server.stopped();
    expect((await calls()).slice(n).map(row => row.company_id).sort()).toEqual([...free].sort());
  } finally {
    await holding`rollback`;
    holding.release();
    server.kill();
    await db.$client.unsafe("drop trigger slow_call on activity_log; drop function slow_call");
  }
}, 240_000);

it("saves five free companies at a stop when each locked batch also takes a slow statement", async () => {
  const keys = await Promise.all(Array.from({ length: 10 }, async (_, i) => {
    const { id } = await api("POST", "companies", { name: "Slow batch " + randomUUID() }, undefined, 201);
    return { key: await makeKey("Slow batch " + i, id), id };
  }));
  const server = await startServer();
  const holder = await db.$client.reserve();
  await db.$client.unsafe(`
    create function slow_batch() returns trigger language plpgsql as $$ begin
      if current_setting('application_name') = 'paperclip-call-activity' then perform pg_sleep(0.2); end if;
      return null;
    end $$;
    create trigger slow_batch before insert on activity_log for each statement execute function slow_batch();
  `);
  try {
    const n = (await calls()).length;
    await holder`begin`;
    // Each attempt pays for the statement before it needs the company's foreign key.
    for (const { id } of keys.slice(0, 5)) await holder`select id from companies where id = ${id} for update`;
    const free = keys.slice(5);
    for (const group of [keys.slice(0, 5), free]) {
      const replies = await Promise.all(group.flatMap(({ key }) => Array.from({ length: 12 }, () =>
        server.change("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, key))));
      expect(replies.map(({ status }) => status)).toEqual(replies.map(() => 200));
    }
    server.stop();
    await server.stopped();
    const saved = (await calls()).slice(n);
    expect(saved).toHaveLength(60);
    for (const { key, id } of free) {
      expect(saved.filter(row => row.entity_id === key.id)).toEqual(Array(12).fill({
        ...keyRow(key, "PUT", "/api/sidebar-preferences/me", 200), company_id: id,
      }));
    }
  } finally {
    await holder`rollback`;
    holder.release();
    server.kill();
    await db.$client.unsafe("drop trigger slow_batch on activity_log; drop function slow_batch");
  }
}, 240_000);

it("saves all rows before the server stops, although every write still fails when the stop begins and each one takes a while then", async () => {
  const keys = [first, ...await Promise.all(["Basil", "Sorrel"].map(async name =>
    makeKey(name + " key", (await api("POST", "companies", { name }, undefined, 201)).id)))];
  const server = await startServer();
  await db.$client.unsafe(`
    create sequence call_attempts;
    create function look_up() returns trigger language plpgsql as 'declare label text; begin
      perform nextval(''call_attempts''); select 1 into strict label where false; return null; end';
    create trigger look_up before insert on activity_log for each row when (new.action = '${keyAction}') execute function look_up();
    create function slow_write() returns trigger language plpgsql as 'begin perform pg_sleep(0.6); return null; end';
  `);
  const tried = async () => (await db.$client<{ tried: number }[]>`select last_value::int as tried from call_attempts`)[0]!.tried;
  try {
    const n = (await calls()).length;
    const replies = await Promise.all(keys.flatMap(key => Array.from({ length: 12 }, () =>
      server.change("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, key))));
    expect(replies.map(({ status }) => status)).toEqual(replies.map(() => 200));
    server.stop();
    await server.services();
    // As many failures as it takes to split all of them into single rows.
    const before = await tried();
    while (await tried() < before + 60) await new Promise(resolve => setTimeout(resolve, 10));
    await db.$client.unsafe(`drop trigger look_up on activity_log;
      create trigger slow_write before insert on activity_log for each statement execute function slow_write()`);
    await server.stopped();
    const saved = (await calls()).slice(n).map(row => row.entity_id);
    expect(saved.sort()).toEqual(keys.flatMap(key => Array(12).fill(key.id)).sort());
  } finally {
    server.kill();
    await db.$client.unsafe(`drop trigger if exists look_up on activity_log; drop trigger if exists slow_write on activity_log;
      drop function look_up; drop function slow_write; drop sequence call_attempts`);
  }
}, 240_000);

it.each(["four failures", "a lock after repeated failures"])("saves all six companies at a stop after %s", async fault => {
  const keys = await Promise.all(Array.from({ length: 6 }, async (_, i) => {
    const { id } = await api("POST", "companies", { name: "Batch " + randomUUID() }, undefined, 201);
    return { key: await makeKey("Batch " + i, id), id };
  }));
  const server = await startServer();
  const holder = await db.$client.reserve();
  // Keep all rows waiting. Count inserts only once the writer has its shutdown statement limit.
  await db.$client.unsafe(`
    create sequence drain_attempts;
    create function slow_drain() returns trigger language plpgsql as $$
    declare attempt int;
    begin
      if current_setting('application_name') <> 'paperclip-call-activity' then return null; end if;
      if current_setting('statement_timeout') <> '10s' then raise exception 'unavailable'; end if;
      attempt := nextval('drain_attempts');
      if attempt <= ${fault === "four failures" ? 4 : 5} then raise exception 'unavailable'; end if;
      if attempt = 6 then perform pg_advisory_xact_lock(4248); end if;
      perform pg_sleep(0.6);
      return null;
    end $$;
    create trigger slow_drain before insert on activity_log for each statement execute function slow_drain();
  `);
  try {
    const n = (await calls()).length;
    await holder`begin`;
    if (fault !== "four failures") await holder`select pg_advisory_xact_lock(4248)`;
    const replies = await Promise.all(keys.flatMap(({ key }) => Array.from({ length: 12 }, () =>
      server.change("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, key))));
    expect(replies.map(({ status }) => status)).toEqual(replies.map(() => 200));
    server.stop();
    await server.stopped();
    const saved = (await calls()).slice(n);
    expect(saved).toHaveLength(keys.length * 12);
    for (const { key, id } of keys) {
      expect(saved.filter(row => row.entity_id === key.id)).toEqual(Array(12).fill({
        ...keyRow(key, "PUT", "/api/sidebar-preferences/me", 200), company_id: id,
      }));
    }
  } finally {
    await holder`rollback`;
    holder.release();
    server.kill();
    await db.$client.unsafe("drop trigger slow_drain on activity_log; drop function slow_drain; drop sequence drain_attempts");
  }
}, 240_000);

it.each(["XX000", "ASSERT"])("saves the calls on both sides of a row that keeps failing with %s", async fault => {
  const server = await startServer();
  const holder = await db.$client.reserve();
  await db.$client.unsafe(`
    create function bad_label() returns trigger language plpgsql as $$ begin
      ${fault === "ASSERT" ? "assert false" : "raise exception 'bad label' using errcode = 'XX000'"};
      return new;
    end $$;
    create trigger bad_label before insert on activity_log for each row
      when (new.details->>'keyName' = 'Second key') execute function bad_label();
  `);
  try {
    const n = (await calls()).length;
    // Hold the first insert until the bad row has good neighbours waiting on both sides.
    await holder`begin`;
    await holder`lock table activity_log in share mode`;
    for (const key of [first, first, second, first]) {
      const reply = await server.change("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, key);
      expect(reply.status).toBe(200);
    }
    await holder`commit`;
    const deadline = AbortSignal.timeout(15_000);
    await server.until(async () => {
      deadline.throwIfAborted();
      return (await calls()).length >= n + 3;
    });
    expect((await calls()).slice(n)).toEqual(Array(3).fill(keyRow(first, "PUT", "/api/sidebar-preferences/me", 200)));
  } finally {
    await holder`rollback`;
    holder.release();
    server.kill();
    await db.$client.unsafe("drop trigger bad_label on activity_log; drop function bad_label");
  }
}, 240_000);

it("saves five good calls behind sixty that keep failing without stopping the server", async () => {
  const server = await startServer();
  const holder = await db.$client.reserve();
  await db.$client.unsafe(`
    create function missing_label() returns trigger language plpgsql as $$ begin raise exception 'missing label'; end $$;
    create trigger missing_label before insert on activity_log for each row
      when (new.details->>'keyName' = 'Second key') execute function missing_label();
  `);
  try {
    const n = (await calls()).length;
    await holder`begin`;
    await holder`lock table activity_log in share mode`;
    for (const [key, count] of [[second, 60], [first, 5]] as const) {
      const replies = await Promise.all(Array.from({ length: count }, () =>
        server.change("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, key)));
      expect(replies.map(({ status }) => status)).toEqual(replies.map(() => 200));
    }
    await holder`commit`;
    const deadline = AbortSignal.timeout(15_000);
    await server.until(async () => {
      deadline.throwIfAborted();
      return (await calls()).length >= n + 5;
    });
    expect((await calls()).slice(n)).toEqual(Array(5).fill(keyRow(first, "PUT", "/api/sidebar-preferences/me", 200)));
  } finally {
    await holder`rollback`;
    holder.release();
    server.kill();
    await db.$client.unsafe("drop trigger missing_label on activity_log; drop function missing_label");
  }
}, 240_000);

it("saves many rows in one write before the server stops, although one alone was too slow just before", async () => {
  const server = await startServer();
  await db.$client.unsafe(`
    create sequence call_attempts;
    create table call_pause as select 4::real as seconds;
    create function slow_write() returns trigger language plpgsql as 'begin perform nextval(''call_attempts''), pg_sleep(seconds) from call_pause; return null; end';
    create trigger slow_write before insert on activity_log for each statement execute function slow_write();
  `);
  const change = async () =>
    expect((await server.change("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, first)).status).toBe(200);
  try {
    const n = (await calls()).length;
    await change();
    // The first attempt ran out of time, and the second one will when the stop has begun.
    await server.until(async () => (await db.$client<{ tried: number }[]>`select last_value::int as tried from call_attempts`)[0]!.tried > 1);
    await Promise.all(Array.from({ length: 17 }, change));
    await db.$client`update call_pause set seconds = 0.6`;
    server.stop();
    await server.stopped();
    expect((await calls()).slice(n)).toEqual(Array(18).fill(keyRow(first, "PUT", "/api/sidebar-preferences/me", 200)));
  } finally {
    server.kill();
    await db.$client.unsafe("drop trigger slow_write on activity_log; drop function slow_write; drop table call_pause; drop sequence call_attempts");
  }
}, 240_000);

it("saves a row that takes the database most of the time it has before the server stops", async () => {
  const name = new URL(database.connectionString).pathname.slice(1);
  // With this, the database ends a statement once its client has left.
  await db.$client.unsafe(`alter database "${name}" set client_connection_check_interval = 100`);
  const server = await startServer();
  await db.$client.unsafe(`
    create function slow_call() returns trigger language plpgsql as 'begin perform pg_sleep(3); return new; end';
    create trigger slow_call before insert on activity_log for each row when (new.action = '${keyAction}') execute function slow_call();
  `);
  try {
    const n = (await calls()).length;
    expect((await server.change("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, first)).status).toBe(200);
    server.stop();
    await server.stopped();
    // The database finishes what it has begun, also without the server.
    await server.until(async () => !(await db.$client`select 1 from pg_stat_activity where application_name = 'paperclip-call-activity' and state = 'active'`).length, true);
    expect((await calls()).slice(n)).toEqual([keyRow(first, "PUT", "/api/sidebar-preferences/me", 200)]);
  } finally {
    server.kill();
    await db.$client.unsafe(`alter database "${name}" reset client_connection_check_interval; drop trigger slow_call on activity_log; drop function slow_call`);
  }
}, 240_000);

it("saves a row before the server stops, over a slow connection", async () => {
  // Every answer to the writer of these rows comes late. Opening its connection takes one or more of them already.
  const path = await databasePath((asked, reply) => { if (asked.includes("paperclip-call-activity")) setTimeout(reply, 1_000); else reply(); });
  const server = await startServer({ databaseUrl: path.url });
  try {
    const n = (await calls()).length;
    expect((await server.change("PUT", "/api/sidebar-preferences/me", { orderedIds: [companyId] }, first)).status).toBe(200);
    server.stop();
    await server.stopped();
    expect((await calls()).slice(n)).toEqual([keyRow(first, "PUT", "/api/sidebar-preferences/me", 200)]);
  } finally {
    server.kill();
    path.close();
  }
}, 240_000);
