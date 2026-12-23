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
import { agents, createDb, heartbeatRuns, issues, toolConnections } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person archives or deletes a connection's access profile to take the access away. A refresh of the action list must
// leave it off, whoever or whatever starts the refresh: the Refresh button, opening a list older than 15 minutes, a new
// key, or a new sign-in. That holds too when the person takes the access away while a refresh is running.
// Adding the app again restores the access, and a connection that never had a profile gets one at its first refresh.
// These tests start the real server as its own process and act on it only through its HTTP API, signed in as a person:
// a real MCP server on loopback, and an agent's real calls through the gateway's own route. The database is changed only
// to seed the run (no route starts a run without an adapter) and to make a saved action list 16 minutes old.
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

/** The same notes behind an OAuth sign-in: a provider that registers a client and gives a new token at each sign-in. */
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
      seen.tokens += 1;
      access = randomUUID();
      return json({ access_token: access, refresh_token: randomUUID(), expires_in: 3600, token_type: "Bearer", scope: "notes" });
    }
    if (path !== "/mcp") return json({}, 404);
    if (req.headers.authorization !== `Bearer ${access}`) {
      res.setHeader("www-authenticate", `Bearer resource_metadata="${origin}/.well-known/oauth-protected-resource/mcp"`);
      return json({}, 401);
    }
    const rpc = JSON.parse(body || "{}") as { id?: unknown; method?: string };
    if (rpc.method === "notifications/initialized") { res.writeHead(202).end(); return; }
    json({ jsonrpc: "2.0", id: rpc.id, result: rpc.method === "initialize"
      ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "notes", version: "1" } } : { tools } });
  });
  return { http, seen };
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
    const catalog = async () => (await ok("GET", `/tool-connections/${connectionId}/catalog`)).catalog as Array<{ id: string; toolName: string; status: string }>;
    const profile = async () => ((await ok("GET", `/tool-connections/${connectionId}/profile-configuration`)).profiles as Array<{ id: string; profileKey: string; status: string }>)
      .find((candidate) => candidate.profileKey === `app:${connectionId}`);
    /** The Permissions tab's own save: the agent may read, and writing asks first. */
    const savePermissions = async () => {
      const entries = await catalog();
      const id = (name: string) => entries.find((entry) => entry.toolName === name)!.id;
      await ok("POST", `/companies/${companyId}/tools/apps/${connectionId}/finish`, { enabledCatalogEntryIds: entries.map((entry) => entry.id),
        askFirstCatalogEntryIds: [id("note_write")], reviewedCatalogEntryIds: entries.filter((entry) => entry.status === "quarantined").map((entry) => entry.id),
        access: { agentIds: [agent!.id] } });
    };
    /** What each action is for the agent: allowed, ask_first or off. */
    const access = async () => Object.fromEntries(((await ok("GET", `/tool-connections/${connectionId}/test-agents/${agent!.id}/access`)).access.tools as
      Array<{ toolName: string; decision: string }>).map((tool) => [tool.toolName, tool.decision]));
    /** The agent's own call of the reading action, in its run. Tells whether it reached the notes server. */
    const call = async () => {
      const session = await ok("POST", "/tool-gateway/sessions", { companyId, agentId: agent!.id, runId, issueId });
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
    return { companyId, connectionId, add, catalog, profile, savePermissions, access, call };
  }
  type Notes = Awaited<ReturnType<typeof companyWithNotes>>;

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
    deleted: async (f: Notes) => { await ok("DELETE", `/tool-profiles/${(await f.profile())!.id}`, {}); },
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
