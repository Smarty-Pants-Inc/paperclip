import { spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer as createHttpServer, type Server } from "node:http";
import { createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { fileURLToPath } from "node:url";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, createDb, heartbeatRuns, issues, principalPermissionGrants, toolCatalogEntries, toolConnections, toolMcpAppViews, toolProfileBindings, toolProfileEntries, toolProfiles } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { toolAccessService } from "../services/tool-access.js";
import { readConnectionAccessBoundaries } from "../services/tool-access/connection-access-boundary.js";

// A person archives or deletes a connection's access profile to take the access away. A refresh of the action list must
// leave it off, whoever or whatever starts the refresh: the Refresh button, opening a list older than 15 minutes, a new
// key, or a new sign-in. That holds too when the person takes the access away while a refresh is running.
// Adding the app again restores the access, and a connection that never had a profile gets one at its first refresh.
// A shared sign-in that ended and is renewed is not a new app: the access stays exactly as it was saved.
// These tests start the real server as its own process and act on it only through its HTTP API, signed in as a person:
// a real MCP server on loopback, and an agent's real calls through the gateway's own route. The database is changed only
// to seed the run (no route starts a run without an adapter), to make a saved action list 16 minutes old, to delete a
// profile the way a server without this change does, and to hold a row lock. The last step of an agent's request for an
// app is called on the service, because its route needs a running agent.
// What a person took away is off for every way in: the agent's own call, also when the agent may use tools in general, and
// a call that a person makes as that agent, from the Test window or from an app's view inside a task.
const support = await getEmbeddedPostgresTestSupport();
const serverRoot = fileURLToPath(new URL("../..", import.meta.url));
const STARTUP_DEADLINE_MS = 180_000;
type Answer = { status: number; body: any };

/** The real server, started as a child process on a free loopback port, with a signed-in instance admin. */
async function startServerProcess(databaseUrl: string, home: string) {
  const reservation = createNetServer();
  await new Promise<void>((resolve) => reservation.listen(0, "127.0.0.1", resolve));
  const port = (reservation.address() as AddressInfo).port;
  await new Promise<void>((resolve) => reservation.close(() => resolve()));
  const origin = `http://127.0.0.1:${port}`;
  const configPath = join(home, "config.json");
  await writeFile(configPath, JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: { mode: "postgres", connectionString: databaseUrl, backup: { enabled: false, intervalMinutes: 60, dir: join(home, "backups") } },
    logging: { mode: "file", logDir: join(home, "logs") },
    server: { deploymentMode: "authenticated", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
    auth: { baseUrlMode: "explicit", publicBaseUrl: origin },
    storage: { provider: "local_disk", localDisk: { baseDir: join(home, "storage") } },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(home, "master.key") } },
    telemetry: { enabled: false }, updates: { checkEnabled: false },
  }), { mode: 0o600 });
  const child: ChildProcess = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")], {
    cwd: serverRoot,
    stdio: ["ignore", "pipe", "pipe"],
    env: {
      PATH: process.env.PATH, TMPDIR: process.env.TMPDIR, HOME: home, NODE_ENV: "production",
      PAPERCLIP_HOME: home, PAPERCLIP_CONFIG: configPath, PAPERCLIP_INSTANCE_ID: "removed-access",
      PAPERCLIP_RUNNER_STATE_DIR: join(home, "durable-sessions"), CODEX_HOME: join(home, "codex"),
      DATABASE_URL: databaseUrl, PAPERCLIP_PUBLIC_URL: origin,
      PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
      PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
      PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
      PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info",
    },
  });
  const output: string[] = [];
  let exited = false;
  const exit = new Promise<void>((resolve) => child.once("exit", () => { exited = true; resolve(); }));
  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`The server did not finish starting by the deadline:\n${output.slice(-40).join("\n")}`)), STARTUP_DEADLINE_MS);
    void exit.then(() => { clearTimeout(timer); reject(new Error(`The server exited while starting:\n${output.slice(-40).join("\n")}`)); });
    for (const stream of [child.stdout!, child.stderr!]) {
      createInterface({ input: stream }).on("line", (text) => {
        let msg = text;
        try { msg = String((JSON.parse(text) as { msg?: unknown }).msg ?? ""); } catch { /* a plain line */ }
        output.push(msg.slice(0, 300));
        if (output.length > 200) output.shift();
        if (msg.startsWith("Server startup recovery complete")) { clearTimeout(timer); resolve(); }
      });
    }
  });
  let cookie = "";
  async function api(method: string, path: string, body?: unknown, headers: Record<string, string> = { cookie }): Promise<Answer> {
    const response = await fetch(`${origin}/api${path}`, {
      method,
      headers: { origin, ...(body === undefined ? {} : { "content-type": "application/json" }), ...headers },
      body: body === undefined ? undefined : JSON.stringify(body),
      redirect: "manual",
    });
    const saved = response.headers.getSetCookie().map((value) => value.split(";")[0]);
    if (saved.length > 0 && path.startsWith("/auth/")) cookie = saved.join("; ");
    const text = await response.text();
    let json: unknown = text;
    try { json = JSON.parse(text); } catch { /* not JSON */ }
    return { status: response.status, body: json };
  }
  const signedUp = await api("POST", "/auth/sign-up/email", { name: "Olive Operator", email: "olive@example.test", password: randomUUID() }, {});
  expect(signedUp.status, JSON.stringify(signedUp.body)).toBe(200);
  const claimed = await api("POST", "/bootstrap/claim", {});
  expect(claimed.status, JSON.stringify(claimed.body)).toBeLessThan(300);
  return { api, async stop() { if (!exited) { child.kill("SIGTERM"); await exit; } } };
}

/** A notes server with one action that reads and one that writes. It counts what reaches it, and can hold one listing. */
function notesServer() {
  const seen = { calls: 0, lists: 0 };
  let hold: { arrived: () => void; released: Promise<void> } | undefined;
  /** The next listing waits: `arrived` resolves when it is here, and `release` answers it. */
  function holdNextList() {
    let release!: () => void;
    let arrive!: () => void;
    const arrived = new Promise<void>((resolve) => { arrive = resolve; });
    hold = { arrived: arrive, released: new Promise<void>((resolve) => { release = resolve; }) };
    return { arrived, release };
  }
  const tools = [
    { name: "note_read", description: "Reads a note", annotations: { readOnlyHint: true } },
    { name: "note_write", description: "Writes a note", annotations: { readOnlyHint: false } },
  ].map((tool) => ({ ...tool, inputSchema: { type: "object", properties: {} } }));
  const http = createHttpServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    if (req.method !== "POST") { res.writeHead(req.method === "DELETE" ? 204 : 405).end(); return; }
    const rpc = JSON.parse(body || "{}") as { id?: unknown; method?: string };
    if (rpc.method === "notifications/initialized") { res.writeHead(202).end(); return; }
    if (rpc.method === "tools/list") {
      seen.lists += 1;
      const held = hold;
      hold = undefined;
      held?.arrived();
      await held?.released;
    }
    if (rpc.method === "tools/call") seen.calls += 1;
    const result = rpc.method === "initialize" ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "notes", version: "1" } }
      : rpc.method === "tools/list" ? { tools }
      : rpc.method === "tools/call" ? { content: [{ type: "text", text: "Quarterly figures are in the shared folder." }] }
      : undefined;
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ jsonrpc: "2.0", id: rpc.id, ...(result ? { result } : { error: { code: -32601, message: "Method not found" } }) }));
  });
  return { http, seen, tools, holdNextList };
}

/**
 * The same notes behind an OAuth sign-in: a provider that registers a client and gives a new token at each sign-in.
 * `end` ends the current sign-in: its token is refused and cannot be renewed. Only a new sign-in works again.
 */
function signedInNotesServer(tools: unknown[]) {
  let access = "";
  const seen = { tokens: 0 };
  const http = createHttpServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    const origin = `http://${req.headers.host}`;
    const path = new URL(req.url!, origin).pathname;
    const json = (value: unknown, status = 200) => { res.writeHead(status, { "content-type": "application/json" }); res.end(JSON.stringify(value)); };
    if (path.startsWith("/.well-known/oauth-protected-resource")) return json({ resource: `${origin}/mcp`, authorization_servers: [origin] });
    if (path === "/.well-known/oauth-authorization-server") {
      return json({ issuer: origin, authorization_endpoint: `${origin}/authorize`, token_endpoint: `${origin}/token`, registration_endpoint: `${origin}/register`,
        code_challenge_methods_supported: ["S256"], token_endpoint_auth_methods_supported: ["none"], scopes_supported: ["notes"],
        grant_types_supported: ["authorization_code", "refresh_token"] });
    }
    if (path === "/register") return json({ ...JSON.parse(body), client_id: "notes-client" });
    if (path === "/token") {
      if (new URLSearchParams(body).get("grant_type") === "refresh_token") return json({ error: "invalid_grant" }, 400);
      seen.tokens += 1;
      access = randomUUID();
      return json({ access_token: access, refresh_token: randomUUID(), expires_in: 3600, token_type: "Bearer", scope: "notes" });
    }
    if (path !== "/mcp") return json({}, 404);
    if (!access || req.headers.authorization !== `Bearer ${access}`) {
      res.setHeader("www-authenticate", `Bearer resource_metadata="${origin}/.well-known/oauth-protected-resource/mcp"`);
      return json({}, 401);
    }
    const rpc = JSON.parse(body || "{}") as { id?: unknown; method?: string };
    if (rpc.method === "notifications/initialized") { res.writeHead(202).end(); return; }
    json({ jsonrpc: "2.0", id: rpc.id, result: rpc.method === "initialize"
      ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "notes", version: "1" } } : { tools } });
  });
  return { http, seen, end: () => { access = ""; } };
}

describe.skipIf(!support.supported)("a refresh of the action list after a person took the access away, on the running server", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let server: Awaited<ReturnType<typeof startServerProcess>>;
  const notes = notesServer();
  const signedInNotes = signedInNotesServer(notes.tools);
  const providers: Server[] = [notes.http, signedInNotes.http];
  let mcpUrl = "";
  let signedInUrl = "";

  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "removed-access-"));
    await writeFile(join(home, "master.key"), randomBytes(32).toString("hex"), { mode: 0o600 });
    database = await startEmbeddedPostgresTestDatabase("paperclip-removed-access-");
    db = createDb(database.connectionString);
    [mcpUrl, signedInUrl] = await Promise.all(providers.map(async (http) => {
      await new Promise<void>((resolve) => http.listen(0, "127.0.0.1", resolve));
      return `http://127.0.0.1:${(http.address() as AddressInfo).port}/mcp`;
    })) as [string, string];
    server = await startServerProcess(database.connectionString, home);
  }, STARTUP_DEADLINE_MS + 60_000);
  afterAll(async () => {
    await server?.stop();
    await Promise.all(providers.map((http) => new Promise<void>((resolve) => http.close(() => resolve()))));
    await database?.cleanup();
    if (home) await rm(home, { recursive: true, force: true });
  }, 60_000);

  async function ok(method: string, path: string, body?: unknown) {
    const answer = await server.api(method, path, body);
    expect(answer.status, `${method} ${path}: ${JSON.stringify(answer.body)}`).toBeLessThan(300);
    return answer.body;
  }

  /** The person's return from the provider's sign-in page. */
  async function signIn(startUrl: string) {
    const url = new URL(startUrl);
    await ok("GET", `/tools/oauth/callback?${new URLSearchParams({ state: url.searchParams.get("state")!, code: "notes-code", iss: url.origin })}`);
  }

  /**
   * A company with an agent in a running run, and the notes app added by its link and a key. Nobody has the app yet. With
   * `signedIn`, the app is the one behind the sign-in, and the person signs in for the company or for themselves.
   */
  async function companyWithNotes(signedIn?: { link: string; grantKind: "organization" | "user" }) {
    const company = await ok("POST", "/companies", { name: `Notes ${randomUUID().slice(0, 8)}` });
    const companyId = company.id as string;
    const [agent] = await db.insert(agents).values({ companyId, name: "Notes agent", role: "engineer", status: "running",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {} }).returning();
    const issueId = randomUUID();
    const runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, issueNumber: 9001, identifier: `${company.issuePrefix}-9001`,
      title: "Read the quarterly notes", status: "in_progress", assigneeAgentId: agent!.id });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: agent!.id, status: "running", contextSnapshot: { issueId } });
    const add = async (more: Record<string, unknown> = {}) => {
      const added = await ok("POST", `/companies/${companyId}/tools/apps/connect`, { name: "Notes",
        ...(signedIn ?? { link: mcpUrl, authMode: "bearer", credentialValues: { "credentials.authorization": randomUUID() } }), ...more });
      // An app that is added again with a sign-in that still works does not ask for a new one.
      if (added.auth) await signIn(added.auth.startUrl);
      return added.connectionId as string;
    };
    const connectionId = await add();
    if (signedIn?.grantKind === "user") await ok("POST", `/companies/${companyId}/tools/apps/${connectionId}/finalize-oauth-access`, { grantKind: "user" });
    return { ...notesOf({ companyId, connectionId, agentId: agent!.id, runId, issueId }), add };
  }

  /** What the tests do with one connection to the notes app, as the person and as the agent in its run. */
  function notesOf(ids: { companyId: string; connectionId: string; agentId: string; runId: string; issueId: string }) {
    const { companyId, connectionId, agentId, runId, issueId } = ids;
    const catalog = async () => (await ok("GET", `/tool-connections/${connectionId}/catalog`)).catalog as Array<{ id: string; toolName: string; status: string }>;
    const profile = async () => ((await ok("GET", `/tool-connections/${connectionId}/profile-configuration`)).profiles as Array<{ id: string; profileKey: string; status: string }>)
      .find((candidate) => candidate.profileKey === `app:${connectionId}`);
    /** The Permissions tab's own save: the agent may read, and writing asks first or, with `writing: "off"`, is off. */
    const savePermissions = async (writing: "ask_first" | "off" = "ask_first") => {
      const entries = await catalog();
      const id = (name: string) => entries.find((entry) => entry.toolName === name)!.id;
      await ok("POST", `/companies/${companyId}/tools/apps/${connectionId}/finish`, { enabledCatalogEntryIds: writing === "off" ? [id("note_read")] : entries.map((entry) => entry.id),
        askFirstCatalogEntryIds: writing === "off" ? [] : [id("note_write")], reviewedCatalogEntryIds: entries.filter((entry) => entry.status === "quarantined").map((entry) => entry.id),
        access: { agentIds: [agentId] } });
    };
    /** What each action is for the agent: allowed, ask_first or off. */
    const access = async () => Object.fromEntries(((await ok("GET", `/tool-connections/${connectionId}/test-agents/${agentId}/access`)).access.tools as
      Array<{ toolName: string; decision: string }>).map((tool) => [tool.toolName, tool.decision]));
    /** The agent's own call of the reading action, in its run. Tells whether it reached the notes server. */
    const call = async () => {
      const session = await ok("POST", "/tool-gateway/sessions", { companyId, agentId, runId, issueId });
      const header = { "x-paperclip-tool-gateway-token": session.token as string };
      const listed = await server.api("GET", "/tool-gateway/tools", undefined, header);
      const offered = ((Array.isArray(listed.body) ? listed.body : listed.body.tools) as Array<{ name: string; upstreamToolName?: string }>)
        .find((tool) => tool.upstreamToolName === "note_read" || tool.name.endsWith("note-read"));
      if (offered) gatewayName = offered.name;
      const before = notes.seen.calls;
      const answer = await server.api("POST", "/tool-gateway/tools/call", { tool: gatewayName, parameters: {} }, header);
      return { offered: Boolean(offered), status: answer.status, reached: notes.seen.calls > before };
    };
    let gatewayName = "";
    /** The person's call of one action as the agent, from the Test window. */
    const test = async (toolName: "note_read" | "note_write") => {
      const before = notes.seen.calls;
      const answer = await ok("POST", `/tool-connections/${connectionId}/test-calls`, { agentId, toolName, parameters: {} });
      return { decision: answer.decision as string, reached: notes.seen.calls > before, actionRequestId: answer.actionRequestId as string,
        reasonCode: answer.error?.reasonCode as string | undefined };
    };
    /** The person approves a test call that asked first. Tells whether it then reached the notes server. */
    const approve = async (actionRequestId: string) => {
      const before = notes.seen.calls;
      await server.api("POST", `/tool-gateway/action-requests/${actionRequestId}/approve`, { companyId });
      const status = async () => (await ok("GET", `/tool-connections/${connectionId}/test-calls/${actionRequestId}`)) as { phase: string; error?: unknown };
      await expect.poll(async () => (await status()).phase, { timeout: 30_000 }).toBe("done");
      return { reached: notes.seen.calls > before, failed: Boolean((await status()).error) };
    };
    /** The agent may use tools: all of them, as every newly hired agent may, or only those the scope names. */
    const allowTools = async (scope: Record<string, unknown> | null = null) => {
      await db.insert(principalPermissionGrants).values({ companyId, principalType: "agent", principalId: agentId, permissionKey: "tools:use", scope });
    };
    /** The notes app once more, added by the API: nobody ever saved its Permissions tab, so no one has it installed. */
    const addedByApi = async () => {
      const created = await ok("POST", `/companies/${companyId}/tools/connections`,
        { name: `Notes by the API ${randomUUID().slice(0, 8)}`, transport: "mcp_remote", authKind: "none", status: "active", enabled: true, transportConfig: { url: mcpUrl } });
      await ok("POST", `/tool-connections/${created.id}/catalog/refresh`);
      return notesOf({ ...ids, connectionId: created.id as string });
    };
    return { ...ids, catalog, profile, savePermissions, access, call, test, approve, allowTools, addedByApi };
  }
  type Notes = ReturnType<typeof notesOf>;
  type AddedNotes = Awaited<ReturnType<typeof companyWithNotes>>;

  const ON = { note_read: "allowed", note_write: "ask_first" };
  const OFF = { note_read: "off", note_write: "off" };
  async function expectOn(f: Notes) {
    expect(await f.access()).toEqual(ON);
    expect(await f.call()).toEqual({ offered: true, status: 200, reached: true });
  }
  async function expectOff(f: Notes) {
    expect(await f.access()).toEqual(OFF);
    const called = await f.call();
    expect(called).toMatchObject({ offered: false, reached: false });
    expect(called.status).toBeGreaterThanOrEqual(400);
  }

  const takeAway = {
    archived: async (f: Notes) => { await ok("PATCH", `/tool-profiles/${(await f.profile())!.id}`, { status: "archived" }); },
    deleted: async (f: Notes) => { await ok("DELETE", `/tool-profiles/${(await f.profile())!.id}?force=true`, { force: true }); },
  };
  /** The provider ends the company's sign-in, and the next refresh finds it out: the connection is a draft again. */
  async function endSignIn(f: Notes) {
    signedInNotes.end();
    const refused = await server.api("POST", `/tool-connections/${f.connectionId}/catalog/refresh`);
    expect(refused.status, JSON.stringify(refused.body)).toBeGreaterThanOrEqual(400);
    expect((await ok("GET", `/tool-connections/${f.connectionId}`)).status).toBe("draft");
  }
  const reconnect = {
    "the Reconnect button": async (f: AddedNotes) => {
      const started = await ok("POST", `/tools/oauth/${f.connectionId}/start`, {});
      await signIn(started.authorizationUrl);
    },
    "the setup page": async (f: AddedNotes) => { await f.add({ resumeConnectionId: f.connectionId }); },
  };
  const refresh = {
    "the Refresh button": async (f: Notes) => { await ok("POST", `/tool-connections/${f.connectionId}/catalog/refresh`); },
    "a new key": async (f: Notes) => {
      await ok("POST", `/tool-connections/${f.connectionId}/reconnect`, { credentialValues: { "credentials.authorization": randomUUID() } });
    },
    "opening a list older than 15 minutes": async (f: Notes) => {
      // The list is served at once and refreshed behind it. That refresh is over when one more of its audit rows stands.
      const finished = async () => Array.from(await db.execute(sql`select 1 from tool_access_audit_events where company_id = ${f.companyId} and connection_id = ${f.connectionId}
        and action = 'tool_connection.catalog_refresh' and outcome = 'success' and actor_id = 'tool_catalog_cache'`) as Iterable<unknown>).length;
      const before = await finished();
      await db.update(toolConnections).set({ lastCatalogRefreshAt: new Date(Date.now() - 16 * 60_000) })
        .where(and(eq(toolConnections.companyId, f.companyId), eq(toolConnections.id, f.connectionId)));
      await f.catalog();
      await expect.poll(finished, { timeout: 30_000 }).toBe(before + 1);
    },
  };

  for (const kind of ["archived", "deleted"] as const) {
    for (const by of ["the Refresh button", "opening a list older than 15 minutes", "a new key"] as const) {
      it(`${kind}: ${by} leaves the access off, and the person's own save turns it on again as they set it`, async () => {
        const f = await companyWithNotes();
        await f.savePermissions();
        await expectOn(f);
        await takeAway[kind](f);
        await expectOff(f);

        const lists = notes.seen.lists;
        await refresh[by](f);
        expect(notes.seen.lists, "the refresh asked the notes server for its actions").toBeGreaterThan(lists);

        await expectOff(f);
        expect((await f.profile())?.status).toBe(kind === "archived" ? "archived" : undefined);
        await f.savePermissions();
        await expectOn(f);
        await refresh[by](f);
        await expectOn(f);
      });
    }

    it(`${kind} while a refresh is running: the access stays off when that refresh ends`, async () => {
      const f = await companyWithNotes();
      await f.savePermissions();
      const held = notes.holdNextList();
      const refreshing = refresh["the Refresh button"](f);
      await held.arrived;
      await takeAway[kind](f);
      held.release();
      await refreshing;
      await expectOff(f);
    });

    for (const grantKind of ["organization", "user"] as const) {
      it(`${kind}: a new sign-in (${grantKind}) leaves the access off, and adding the app again restores it`, async () => {
        const f = await companyWithNotes({ link: signedInUrl, grantKind });
        await f.savePermissions();
        expect(await f.access()).toEqual(ON);
        await takeAway[kind](f);
        expect(await f.access()).toEqual(OFF);

        const tokens = signedInNotes.seen.tokens;
        const started = await ok("POST", `/tools/oauth/${f.connectionId}/start`, grantKind === "user" ? { asCurrentUser: true } : {});
        await signIn(started.authorizationUrl);
        expect(signedInNotes.seen.tokens, "the provider gave a new token").toBe(tokens + 1);
        expect(await f.access()).toEqual(OFF);

        await f.add({ reconnectConnectionId: f.connectionId });
        expect((await f.profile())?.status).toBe("active");
      });
    }

    it(`${kind}: a refresh leaves the access off also on a custom server that keeps its access through a new setup`, async () => {
      const f = await companyWithNotes();
      await f.savePermissions();
      const saved = await ok("GET", `/tool-connections/${f.connectionId}`);
      await ok("PATCH", `/tool-connections/${f.connectionId}`, { config: { ...saved.config, mcpPreserveAccess: true } });
      await takeAway[kind](f);
      await refresh["the Refresh button"](f);
      await expectOff(f);
    });

    it(`${kind}: adding the app again restores the access`, async () => {
      const f = await companyWithNotes();
      await f.savePermissions();
      await takeAway[kind](f);
      await f.add({ reconnectConnectionId: f.connectionId });
      expect((await f.profile())?.status).toBe("active");
    });
  }

  for (const by of ["the Reconnect button", "the setup page"] as const) {
    for (const kind of ["archived", "deleted"] as const) {
      it(`${kind}, then the company's sign-in ends: ${by} leaves the access off, and the person's own save turns it on again`, async () => {
        const f = await companyWithNotes({ link: signedInUrl, grantKind: "organization" });
        await f.savePermissions();
        await takeAway[kind](f);
        await endSignIn(f);
        await reconnect[by](f);
        expect((await ok("GET", `/tool-connections/${f.connectionId}`)).status).toBe("active");
        expect(await f.access()).toEqual(OFF);
        expect((await f.profile())?.status).toBe(kind === "archived" ? "archived" : undefined);
        await refresh["the Refresh button"](f);
        expect(await f.access()).toEqual(OFF);
        await f.savePermissions();
        expect(await f.access()).toEqual(ON);
      });
    }

    it(`one action switched off, then the company's sign-in ends: ${by} leaves that action off and the other one on`, async () => {
      const f = await companyWithNotes({ link: signedInUrl, grantKind: "organization" });
      await f.savePermissions("off");
      const saved = { note_read: "allowed", note_write: "off" };
      expect(await f.access()).toEqual(saved);
      await endSignIn(f);
      await reconnect[by](f);
      expect((await ok("GET", `/tool-connections/${f.connectionId}`)).status).toBe("active");
      expect(await f.access()).toEqual(saved);
      // A later end of the same connection is no different: the first renewal leaves nothing behind that decides it.
      await endSignIn(f);
      await reconnect[by](f);
      expect(await f.access()).toEqual(saved);
    });
  }

  it("an app that is removed after its sign-in ended and then added again gets its access anew", async () => {
    const f = await companyWithNotes({ link: signedInUrl, grantKind: "organization" });
    await f.savePermissions();
    await takeAway.archived(f);
    await endSignIn(f);
    await ok("DELETE", `/tool-connections/${f.connectionId}`);
    await f.add({ reconnectConnectionId: f.connectionId });
    expect((await f.profile())?.status).toBe("active");
    expect(await f.access()).toMatchObject({ note_read: "allowed" });
  });

  it("a first sign-in that was broken off gets its access when it is done after all", async () => {
    const company = await ok("POST", "/companies", { name: `Notes ${randomUUID().slice(0, 8)}` });
    const { connectionId } = await ok("POST", `/companies/${company.id}/tools/apps/connect`, { name: "Notes", link: signedInUrl, grantKind: "organization" });
    const started = await ok("POST", `/tools/oauth/${connectionId}/start`, {});
    await signIn(started.authorizationUrl);
    const { profiles } = await ok("GET", `/tool-connections/${connectionId}/profile-configuration`);
    expect(profiles).toMatchObject([{ profileKey: `app:${connectionId}`, status: "active" }]);
    expect(profiles[0].entries).toHaveLength(2);
  });

  it("deleted by a server without this change: a refresh leaves the access off", async () => {
    const f = await companyWithNotes();
    await f.savePermissions();
    const { id } = (await f.profile())!;
    await db.delete(toolProfileBindings).where(eq(toolProfileBindings.profileId, id));
    await db.delete(toolProfileEntries).where(eq(toolProfileEntries.profileId, id));
    await db.delete(toolProfiles).where(eq(toolProfiles.id, id));
    await refresh["the Refresh button"](f);
    await expectOff(f);
    expect(await f.profile()).toBeUndefined();
  });

  it("an agent's request for the app does not turn back on what a person took away", async () => {
    const f = await companyWithNotes({ link: signedInUrl, grantKind: "organization" });
    const finishRequest = () => toolAccessService(db).finalizeOAuthAccess(f.companyId, f.connectionId, { grantKind: "organization" },
      { actorType: "user", actorId: "olive" }, f.agentId, { agentIds: [f.agentId] });
    await f.savePermissions("off");
    await finishRequest();
    expect(await f.access()).toEqual({ note_read: "allowed", note_write: "off" });
    await takeAway.archived(f);
    await expect(finishRequest()).rejects.toMatchObject({ status: 409 });
    expect(await f.access()).toEqual(OFF);
    expect((await f.profile())?.status).toBe("archived");
  });

  it("a deletion waits for the connection before it takes the profile, as a refresh does", async () => {
    const f = await companyWithNotes();
    await f.savePermissions();
    const { id } = (await f.profile())!;
    let deleting: Promise<void> | undefined;
    await db.transaction(async (tx) => {
      await tx.select({ id: toolConnections.id }).from(toolConnections).where(eq(toolConnections.id, f.connectionId)).for("update");
      deleting = takeAway.deleted(f);
      deleting.catch(() => undefined);
      await expect.poll(async () => Array.from(await db.execute(sql`select 1 from pg_locks where not granted`) as Iterable<unknown>).length, { timeout: 10_000 })
        .toBeGreaterThan(0);
      // The waiting deletion holds nothing that a refresh would need next.
      expect(await tx.select({ id: toolProfiles.id }).from(toolProfiles).where(eq(toolProfiles.id, id)).for("update", { noWait: true })).toHaveLength(1);
    });
    await deleting;
    await expectOff(f);
  });

  for (const kind of ["archived", "deleted"] as const) {
    it(`${kind}, on an app that only the API added: off for an agent that may use tools in general, until a person gives the access back`, async () => {
      const f = await (await companyWithNotes()).addedByApi();
      await f.allowTools();
      expect(await f.access()).toEqual({ note_read: "allowed", note_write: "allowed" });
      expect(await f.call()).toEqual({ offered: true, status: 200, reached: true });
      await takeAway[kind](f);
      await expectOff(f);
      expect(await f.test("note_read")).toMatchObject({ decision: "off", reached: false });
      await f.savePermissions();
      await expectOn(f);
    });

    it(`${kind}: a permission that names the app still opens it`, async () => {
      const f = await (await companyWithNotes()).addedByApi();
      await f.allowTools({ connectionId: f.connectionId });
      await takeAway[kind](f);
      expect(await f.access()).toEqual({ note_read: "allowed", note_write: "allowed" });
      expect(await f.call()).toEqual({ offered: true, status: 200, reached: true });
    });

    it(`${kind}: a person's call as the agent is off too, also one that was asked before and is approved after`, async () => {
      const f = await companyWithNotes();
      await f.allowTools();
      await f.savePermissions();
      const asked = await f.test("note_write");
      expect(asked).toMatchObject({ decision: "ask_first", reached: false });
      await takeAway[kind](f);
      for (const action of ["note_read", "note_write"] as const) {
        expect(await f.test(action)).toMatchObject({ decision: "off", reached: false });
      }
      expect(await f.approve(asked.actionRequestId)).toEqual({ reached: false, failed: true });
    });
  }

  it("an app that never had rules stays open for an agent that may use tools in general", async () => {
    const f = await (await companyWithNotes()).addedByApi();
    await f.allowTools();
    // No profile, nobody's install and no deletion on record: nothing says that this app ever had rules.
    await db.delete(toolProfiles).where(and(eq(toolProfiles.companyId, f.companyId), eq(toolProfiles.profileKey, `app:${f.connectionId}`)));
    expect(await f.profile()).toBeUndefined();
    expect(await f.access()).toEqual({ note_read: "allowed", note_write: "allowed" });
    expect(await f.call()).toEqual({ offered: true, status: 200, reached: true });
    expect(await f.test("note_read")).toMatchObject({ decision: "allowed", reached: true });
  });

  it("telling a taken away app from one that never had rules costs an app whose rules are in force no more reads", async () => {
    const f = await (await companyWithNotes()).addedByApi();
    // Every call of an agent reads this. Four reads: the connection, its installs, its profile, and who the profile is for.
    const reads = async () => {
      let count = 0;
      const counting = { select: (...args: Parameters<typeof db.select>) => { count += 1; return db.select(...args); } } as Pick<typeof db, "select">;
      const boundary = (await readConnectionAccessBoundaries(counting, { companyId: f.companyId, agentId: f.agentId, connectionIds: [f.connectionId] })).get(f.connectionId)!;
      return { count, governed: boundary.governedByAccessRules };
    };
    expect(await reads()).toEqual({ count: 4, governed: true });
    await takeAway.deleted(f);
    // Without a profile, the record of its deletion is read in place of who the profile is for.
    expect(await reads()).toEqual({ count: 4, governed: true });
  });

  it("a person's call as the agent follows the agent's rules and the person's own, and either no or ask first wins", async () => {
    const f = await companyWithNotes();
    await f.savePermissions();
    expect(await f.test("note_read")).toMatchObject({ decision: "allowed", reached: true });
    const asked = await f.test("note_write");
    expect(asked).toMatchObject({ decision: "ask_first", reached: false });
    expect(await f.approve(asked.actionRequestId)).toEqual({ reached: true, failed: false });

    await f.savePermissions("off");
    expect(await f.test("note_read")).toMatchObject({ decision: "allowed", reached: true });
    expect(await f.test("note_write")).toMatchObject({ decision: "off", reached: false });

    const policy = (policyType: string, priority: number) => ok("POST", `/companies/${f.companyId}/tools/policies`,
      { name: `People: ${policyType}`, policyType, selectors: { connectionId: f.connectionId, actorType: "user" }, priority });
    await policy("require_approval", 2);
    expect(await f.access(), "the agent's own rules are as before").toEqual({ note_read: "allowed", note_write: "off" });
    expect(await f.test("note_read")).toMatchObject({ decision: "ask_first", reached: false });
    expect(await f.test("note_write")).toMatchObject({ decision: "off", reached: false });
    await policy("block", 1);
    expect(await f.test("note_read")).toMatchObject({ decision: "off", reached: false });
  });

  it("a person's call as the agent counts once against a rate limit, also when it is approved first", async () => {
    const f = await companyWithNotes();
    await f.savePermissions();
    await ok("POST", `/companies/${f.companyId}/tools/policies`, { name: "Three notes a day", policyType: "rate_limit", priority: 1,
      selectors: { connectionId: f.connectionId }, config: { limit: 3, windowSeconds: 86_400, keyBy: ["company"] } });
    expect(await f.test("note_read")).toMatchObject({ decision: "allowed", reached: true });
    const asked = await f.test("note_write");
    expect(asked).toMatchObject({ decision: "ask_first", reached: false });
    expect(await f.approve(asked.actionRequestId)).toEqual({ reached: true, failed: false });
    expect(await f.test("note_read")).toMatchObject({ decision: "allowed", reached: true });
    expect(await f.test("note_read")).toMatchObject({ decision: "off", reasonCode: "rate_limited", reached: false });
  });

  it("an app's view inside a task cannot call what is off for its agent", async () => {
    const f = await companyWithNotes();
    await f.savePermissions();
    const entryOf = async (toolName: string) => (await f.catalog()).find((entry) => entry.toolName === toolName)!.id;
    const readId = await entryOf("note_read");
    // The notes app declares no view of its own, so the view and its leave to call the action are put in place here.
    await db.update(toolCatalogEntries).set({ uiMeta: { resourceUri: "ui://notes/list.html", visibility: ["model", "app"] } }).where(eq(toolCatalogEntries.id, readId));
    const [view] = await db.insert(toolMcpAppViews).values({ companyId: f.companyId, issueId: f.issueId, runId: f.runId, agentId: f.agentId, connectionId: f.connectionId,
      catalogEntryId: readId, applicationName: "Notes", toolName: "note_read", upstreamToolName: "note_read", resourceUri: "ui://notes/list.html", toolResult: {} }).returning();
    const callFromView = async () => {
      const before = notes.seen.calls;
      const answer = await ok("POST", `/issues/${f.issueId}/mcp-app-views/${view!.id}/tool-calls`, { name: "note_read", arguments: {} });
      return { refused: answer.isError === true, reached: notes.seen.calls > before };
    };
    expect(await callFromView()).toEqual({ refused: false, reached: true });
    await takeAway.archived(f);
    expect(await callFromView()).toEqual({ refused: true, reached: false });
  });

  it("a connection that never had a profile gets one at its first refresh", async () => {
    const f = await companyWithNotes();
    const created = await ok("POST", `/companies/${f.companyId}/tools/connections`,
      { name: "Notes by the API", transport: "mcp_remote", authKind: "none", status: "active", enabled: true, transportConfig: { url: mcpUrl } });
    await ok("POST", `/tool-connections/${created.id}/catalog/refresh`);
    const { profiles } = await ok("GET", `/tool-connections/${created.id}/profile-configuration`);
    expect(profiles).toMatchObject([{ profileKey: `app:${created.id}`, status: "active" }]);
    expect(profiles[0].entries).toHaveLength(2);
  });
});
