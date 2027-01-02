import { randomUUID } from "node:crypto";
import { and, asc, desc, eq, like, sql } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import { activityLog, authUsers, companyMemberships, connectionGrants, heartbeatRuns, issues, toolApplications, toolConnections, toolOauthStates } from "@paperclipai/db";
import { startOAuthRefreshFixture } from "../../../scripts/mcp-fixtures/servers/oauth-refresh-fixture.mjs";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import type { PaperclipCloudConnector } from "../services/paperclip-cloud-connector.js";
import { GOOGLE_WORKSPACE_CONNECTOR_PROFILES } from "@paperclipai/shared";
import { toolAccessService } from "../services/tool-access.js";
import type { VercelConnectClient } from "../services/vercel-connect.js";
import { createConnectionManagementHarness } from "./helpers/connection-management-harness.js";

// The harness hires an agent; there's no provider program here that its first check could start.
vi.mock("../services/agent-lifecycle-driver.js", () => ({
  createLifecycleDriver: () => ({ requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" }),
}));

const url = "https://1.1.1.1/mcp", otherUrl = "https://1.0.0.1/mcp";
const json = (value: unknown, status = 200) => new Response(JSON.stringify(value), { status, headers: { "content-type": "application/json" } });
/** The other companies' servers: an MCP server, and a sign-in service for a machine (its secret is `machineSecret`). */
let machineSecret = "first secret";
/** Happens once, while the sign-in service is being asked for a token. */
let meanwhile: (() => Promise<unknown>) | null = null;
async function outside(address: string, init?: RequestInit): Promise<Response> {
  const issuer = "https://9.9.9.9", mcp = "https://8.8.8.8/mcp";
  if (address.startsWith("https://8.8.8.8/.well-known/oauth-protected-resource")) return json({ resource: mcp, authorization_servers: [issuer] });
  if (address === `${issuer}/.well-known/oauth-authorization-server`) return json({ issuer, token_endpoint: `${issuer}/token`, grant_types_supported: ["client_credentials"],
    token_endpoint_auth_methods_supported: ["client_secret_basic"] });
  if (address === `${issuer}/token`) {
    const happens = meanwhile;
    meanwhile = null;
    await happens?.();
    const [, secret] = Buffer.from(new Headers(init?.headers).get("authorization")!.slice(6), "base64").toString().split(":");
    return decodeURIComponent(secret!.replaceAll("+", " ")) === machineSecret ? json({ access_token: randomUUID(), token_type: "Bearer", expires_in: 3600 }) : json({ error: "invalid_client" }, 401);
  }
  if (init?.method !== "POST") return new Response(null, { status: 404 });
  const rpc = JSON.parse(String(init.body)) as { id?: unknown; method?: string; params?: { protocolVersion?: string } };
  if (address === mcp && !new Headers(init.headers).get("authorization")) return new Response(null, { status: 401 });
  if (rpc.id === undefined) return new Response(null, { status: 202 });
  const result = rpc.method === "initialize" ? { protocolVersion: rpc.params?.protocolVersion, capabilities: { tools: {} }, serverInfo: { name: "notes", version: "1" } }
    : { tools: [{ name: "save_note", description: "Save a note", inputSchema: { type: "object", properties: {} } }] };
  return json({ jsonrpc: "2.0", id: rpc.id, result });
}

/** The real server with its HTTP API and PostgreSQL. The person is signed in, the agent may configure connections. */
describe("the mark that a connection's writes may be repeated", () => {
  const harness = createConnectionManagementHarness(() => outside);
  type Fixture = Awaited<ReturnType<typeof harness.fixture>>;
  const refused = { status: 403, body: { details: { code: "repeatable_writes_person_only" } } };
  const db = () => harness.server.db;
  const stored = async (id: string) => (await db().select().from(toolConnections).where(eq(toolConnections.id, id)))[0]!;
  /** What the activity log says about the mark: who set it or took it away, and why it went. */
  const lines = async (id: string) => (await db().select().from(activityLog).where(and(eq(activityLog.entityId, id),
    like(activityLog.action, "tool_connection.repeatable_writes_%"))).orderBy(asc(activityLog.createdAt)))
    .map(row => `${row.actorType === "agent" ? "agent" : row.actorId} ${row.action.split("_").at(-1)} (${row.details?.reason})`);

  async function person(f: Fixture, userId = f.userId) {
    const cookie = await harness.server.humanSession(userId);
    return async (method: string, path: string, body?: unknown) => {
      const response = await fetch(`${harness.server.apiUrl}/api${path}`, { method, ...(body === undefined ? {} : { body: JSON.stringify(body) }),
        headers: { cookie, "Content-Type": "application/json", origin: harness.server.apiUrl } });
      return { status: response.status, body: await response.json().catch(() => null) };
    };
  }

  async function connection(config: Record<string, unknown> = { url }) {
    const f = await harness.fixture(), by = await person(f);
    const created = await by("POST", `/companies/${f.companyId}/tools/connections`, { name: "Notes", transport: "mcp_remote", authKind: "none", config });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const id = created.body.id as string, path = `/tool-connections/${id}`;
    return { f, id, path, person: by, agent: (body: unknown, token?: string) => f.request("PATCH", path, body, token) };
  }

  it("is a person's: an agent's request that sets it is refused whole, on a new connection too", async () => {
    const { f, id, agent } = await connection();
    expect(await agent({ name: "Our notes" }), "the agent may configure this connection").toMatchObject({ status: 200 });
    const before = await stored(id);
    for (const body of [{ config: { url, repeatableWrites: true } }, { transportConfig: { url, repeatableWrites: true } },
      { config: { url }, transportConfig: { url, repeatableWrites: true } }, { config: { url, repeatableWrites: false } }]) {
      const answer = await agent({ name: "Another name", ...body });
      expect(answer, JSON.stringify(body)).toMatchObject(refused);
      expect(answer.body.error).toMatch(/Only a person signed in at the board/);
    }
    expect(await stored(id)).toEqual(before);
    const count = async () => (await db().select().from(toolConnections).where(eq(toolConnections.companyId, f.companyId))).length, had = await count();
    expect(await f.request("POST", `/companies/${f.companyId}/tools/connections`, { name: "More notes", transport: "mcp_remote", authKind: "none", config: { url, repeatableWrites: true } })).toMatchObject(refused);
    expect(await count()).toBe(had);
    expect(await lines(id)).toEqual([]);
    expect(await agent({ config: { url: otherUrl } }), "without the mark the address is the agent's to change, as before").toMatchObject({ status: 200 });
  });

  it("is refused to a routine's run, and to a key that an agent has made", async () => {
    const { f, id, path, person: by, agent } = await connection();
    const mark = { name: "Another name", config: { url, repeatableWrites: true } }, before = await stored(id);
    const routine = await by("POST", `/companies/${f.companyId}/routines`, { title: "Tidy the notes", assigneeAgentId: f.agentId });
    expect(routine.status, JSON.stringify(routine.body)).toBe(201);
    const started = await by("POST", `/routines/${routine.body.id}/run`, {});
    expect(started.status, JSON.stringify(started.body)).toBeLessThan(300);
    const [task] = await db().select().from(issues).where(and(eq(issues.companyId, f.companyId), eq(issues.originKind, "routine_execution")));
    await db().update(issues).set({ status: "in_progress" }).where(eq(issues.id, task!.id));
    const [run] = await db().insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: task!.id, status: "running", responsibleUserId: f.userId,
      invocationSource: "automation", contextSnapshot: { issueId: task!.id } }).returning();
    const routinesToken = createLocalAgentJwt(f.agentId, f.companyId, "paperclip_runner", run!.id, f.userId)!;
    expect(await agent({ name: "Our notes" }, routinesToken), "the routine's run may configure this connection").toMatchObject({ status: 200 });
    expect(await agent(mark, routinesToken)).toMatchObject(refused);

    // An agent can't make a key by itself. It can ask for one, and a person lets it in; the key then has that person's rights.
    for (const [road, body] of [["/board-api-keys", { name: "mine" }], [`/agents/${f.agentId}/keys`, { name: "mine" }]] as const) {
      expect((await f.request("POST", road, body)).status, road).toBeGreaterThanOrEqual(401);
    }
    const asked = await f.request("POST", "/cli-auth/challenges", { command: "paperclipai login" });
    expect(await by("POST", `/cli-auth/challenges/${asked.body.id}/approve`, { token: asked.body.token })).toMatchObject({ status: 200, body: { approved: true } });
    const itsKey = asked.body.boardApiToken as string;
    expect(await agent({ name: "Our notes" }, itsKey), "the key opens this connection").toMatchObject({ status: 200 });
    expect(await agent(mark, itsKey)).toMatchObject(refused);
    // Nor does a run speak for the person whose sign-in it may have got hold of.
    const cookie = await harness.server.humanSession(f.userId);
    const fromARun = await fetch(`${harness.server.apiUrl}/api${path}`, { method: "PATCH", body: JSON.stringify(mark),
      headers: { cookie, "Content-Type": "application/json", origin: harness.server.apiUrl, "X-Paperclip-Run-Id": run!.id } });
    expect({ status: fromARun.status, body: await fromARun.json() }).toMatchObject(refused);
    expect(await stored(id)).toMatchObject({ name: "Our notes", config: before.config, transportConfig: before.transportConfig });
    expect(await lines(id)).toEqual([]);
  });

  it("is set and taken away by a person, whose name stands in both lines; an agent changes the rest", async () => {
    const { f, id, path, person: by, agent } = await connection();
    const marked = { url, repeatableWrites: true };
    expect(await by("PATCH", path, { config: marked })).toMatchObject({ status: 200, body: { config: marked } });
    const before = await stored(id);
    for (const body of [{ config: { url } }, { config: { url, repeatableWrites: false } }, { config: { ...marked, url: otherUrl } }, { config: marked, transportConfig: { ...marked, url: otherUrl } }]) {
      expect(await agent({ name: "Another name", ...body }), JSON.stringify(body)).toMatchObject(refused);
    }
    expect(await stored(id)).toEqual(before);
    expect(await agent({ name: "Our notes" })).toMatchObject({ status: 200 });
    expect(await agent({ config: { ...marked, note: "kept" } })).toMatchObject({ status: 200 });
    expect(await stored(id)).toMatchObject({ name: "Our notes", config: { ...marked, note: "kept" } });
    expect(await by("PATCH", path, { config: { url } })).toMatchObject({ status: 200 });
    expect((await stored(id)).config).toEqual({ url });
    expect(await lines(id)).toEqual([`${f.userId} set (settings)`, `${f.userId} removed (settings)`]);
  });

  it.each([["endpoint", otherUrl], ["remoteUrl", otherUrl], ["sourceTemplateKey", "gmail"]])("keeps an agent from putting another server under it by %s", async (field, value) => {
    const { id, path, person: by, agent } = await connection();
    // Stored as older set-ups wrote it: without a url of its own.
    const marked = { endpoint: url, repeatableWrites: true };
    await db().update(toolConnections).set({ config: { endpoint: url }, transportConfig: { endpoint: url } }).where(eq(toolConnections.id, id));
    expect(await by("PATCH", path, { repeatableWrites: true })).toMatchObject({ status: 200, body: { config: marked, transportConfig: marked } });
    const before = await stored(id);
    expect(await agent({ config: { ...marked, [field]: value } })).toMatchObject(refused);
    expect(await stored(id)).toEqual(before);
    expect(await agent({ config: { ...marked, note: "kept" } })).toMatchObject({ status: 200 });
  });

  it("goes when two keys trade places, but not when the same bindings are listed in reverse", async () => {
    const { f, id, path, person: by } = await connection();
    const refs = await Promise.all(["Authorization", "X-Other"].map(async key => {
      const secret = await by("POST", `/companies/${f.companyId}/secrets`, { name: randomUUID(), value: randomUUID() });
      expect(secret.status).toBe(201);
      return { name: key.toLowerCase(), key, placement: "header", secretId: secret.body.id };
    }));
    const save = async (credentialRefs: typeof refs) => expect((await by("PATCH", path, { credentialRefs })).status).toBe(200);
    const on = async () => (await by("GET", `${path}/grants`)).body.repeatableWrites.on;
    await save(refs);
    expect((await by("PATCH", path, { repeatableWrites: true })).status).toBe(200);
    await save([...refs].reverse());
    expect(await on()).toBe(true);
    await save(refs.map((ref, i) => ({ ...ref, secretId: refs[1 - i]!.secretId })));
    const [grant] = await db().select().from(connectionGrants).where(and(eq(connectionGrants.connectionId, id),
      eq(connectionGrants.kind, "organization"), eq(connectionGrants.status, "active"), eq(connectionGrants.isDefault, true)));
    expect(grant?.credentialSecretRefs.find(ref => ref.configPath === "credentials.authorization")?.secretId).toBe(refs[1]!.secretId);
    expect(await on()).toBe(false);
    expect(await lines(id)).toEqual([`${f.userId} set (settings)`, `${f.userId} removed (new_key)`]);
  });

  it.each(["a person", "an agent"])("goes when %s gives the connection a new key", async who => {
    const { f, id, path, person: by } = await connection({ url, note: "kept" });
    const does = who === "a person" ? by : f.request, name = who === "a person" ? f.userId : "agent";
    const mark = async () => expect(await by("PATCH", path, { config: { ...(await stored(id)).config, repeatableWrites: true } })).toMatchObject({ status: 200 });
    const gone = async () => {
      const row = await stored(id);
      for (const config of [row.config, row.transportConfig]) { expect(config).toMatchObject({ url, note: "kept" }); expect(config).not.toHaveProperty("repeatableWrites"); }
    };
    await mark();
    const answer = await does("POST", `${path}/reconnect`, { credentialValues: { "credentials.authorization": "new key" } });
    expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    expect(answer.body.connection.config).not.toHaveProperty("repeatableWrites");
    await gone();
    await mark();
    // The same refs again are no new key; another secret is one.
    const { credentialRefs, credentialSecretRefs } = await stored(id);
    expect(await does("PATCH", path, { credentialRefs, credentialSecretRefs })).toMatchObject({ status: 200 });
    expect((await stored(id)).config).toHaveProperty("repeatableWrites", true);
    const secret = await by("POST", `/companies/${f.companyId}/secrets`, { name: `Another key ${randomUUID()}`, value: "another key" });
    expect(secret.status, JSON.stringify(secret.body)).toBe(201);
    if (who === "a person") {
      const patched = await by("PATCH", path, { credentialRefs: [{ ...credentialRefs[0]!, secretId: secret.body.id }], credentialSecretRefs: [{ ...credentialSecretRefs[0]!, secretId: secret.body.id }] });
      expect(patched.status, JSON.stringify(patched.body)).toBe(200);
      await gone();
      expect(await lines(id)).toEqual(["set (settings)", "removed (new_key)", "set (settings)", "removed (new_key)"].map(line => `${name} ${line}`));
    } else expect(await lines(id)).toEqual([`${f.userId} set (settings)`, "agent removed (new_key)", `${f.userId} set (settings)`]);
  });

  it.each(["a person", "an agent"])("goes when %s adds another key and makes it the one in use", async who => {
    const { f, id, path, person: by } = await connection();
    const does = who === "a person" ? by : f.request, name = who === "a person" ? f.userId : "agent";
    expect(await by("PATCH", path, { repeatableWrites: true })).toMatchObject({ status: 200 });
    const secret = await by("POST", `/companies/${f.companyId}/secrets`, { name: `Another key ${randomUUID()}`, value: "another key" });
    // A secret that a person keeps isn't an agent's to use: it names an account without one.
    const key = who === "a person" ? { credentialSecretRefs: [{ secretId: secret.body.id, configPath: "credentials.authorization" }] } : {};
    const add = async (body: object) => { const answer = await does("POST", `${path}/grants/installations`, body); expect(answer.status, JSON.stringify(answer.body)).toBe(201); };
    await add({ providerTenant: { name: "Second" }, ...key });
    expect((await stored(id)).config, "an account beside the one in use").toEqual({ url, repeatableWrites: true });
    await add({ providerTenant: { name: "Third" }, ...key, isDefault: true });
    expect(await stored(id)).toMatchObject({ config: { url }, transportConfig: { url } });
    expect((await stored(id)).config).not.toHaveProperty("repeatableWrites");
    expect(await lines(id)).toEqual([`${f.userId} set (settings)`, `${name} removed (new_key)`]);
  });

  it("doesn't count when an agent wrote it before it had an effect, whoever sends it back; it's a person's switch that sets it", async () => {
    const { f, id, path, person: by, agent } = await connection();
    const written = { url, repeatableWrites: true };
    await db().update(toolConnections).set({ config: written, transportConfig: written }).where(eq(toolConnections.id, id));
    const says = async (ask: typeof by) => (await ask("GET", `${path}/grants`)).body.repeatableWrites;
    expect(await says(by)).toEqual({ on: false, canSet: true });
    // As before: the agent changes the rest and the address, sends the setting back or leaves it out.
    for (const config of [{ ...written, note: "kept" }, { ...written, url: otherUrl }, { url }, written]) {
      const answer = await agent({ config });
      if (config === written) expect(answer).toMatchObject(refused); else expect(answer, JSON.stringify(config)).toMatchObject({ status: 200 });
    }
    await db().update(toolConnections).set({ config: written, transportConfig: written }).where(eq(toolConnections.id, id));
    expect(await agent({ repeatableWrites: true })).toMatchObject(refused);
    expect(await by("PATCH", path, { config: { ...written, note: "a person's" } }), "the person changes something else").toMatchObject({ status: 200 });
    expect(await says(by)).toEqual({ on: false, canSet: true });
    expect(await lines(id)).toEqual([]);

    expect(await by("PATCH", path, { repeatableWrites: true })).toMatchObject({ status: 200, body: { config: { url, note: "a person's", repeatableWrites: true } } });
    expect(await says(by)).toEqual({ on: true, canSet: true });
    expect(await says(f.request as typeof by), "the agent sees it and can't change it").toEqual({ on: true, canSet: false });
    for (const body of [{ repeatableWrites: false }, { name: "Another name", repeatableWrites: false }]) expect(await agent(body)).toMatchObject(refused);
    expect(await agent({ repeatableWrites: true }), "as it stands").toMatchObject({ status: 200 });
    expect(await by("PATCH", path, { repeatableWrites: false })).toMatchObject({ status: 200 });
    expect((await stored(id)).config).toEqual({ url, note: "a person's" });
    expect(await says(by)).toEqual({ on: false, canSet: true });
    expect(await lines(id)).toEqual([`${f.userId} set (settings)`, `${f.userId} removed (settings)`]);
  });

  it("is shown to a person who may not configure the connection, and refused to them; its line can't be handed in", async () => {
    const { f, id, path, person: by } = await connection();
    expect(await by("PATCH", path, { repeatableWrites: true })).toMatchObject({ status: 200 });
    const viewer = randomUUID();
    await db().insert(authUsers).values({ id: viewer, name: "Viewer", email: `${viewer}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db().insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: viewer, status: "active", membershipRole: "viewer" });
    const views = await person(f, viewer);
    expect((await views("GET", `${path}/grants`)).body.repeatableWrites).toEqual({ on: true, canSet: false });
    expect((await views("PATCH", path, { repeatableWrites: false })).status).toBe(403);
    expect((await stored(id)).config).toEqual({ url, repeatableWrites: true });
    for (const what of ["set", "removed", "restored"]) {
      expect((await by("POST", `/companies/${f.companyId}/activity`, { actorType: "user", actorId: f.userId, entityType: "tool_connection", entityId: id,
        action: ` Tool_Connection.repeatable_writes_${what}` })).status).toBe(403);
    }
    expect(await lines(id)).toEqual([`${f.userId} set (settings)`]);
  });

  it("stays away when a person takes it away while a setup is being finished", async () => {
    const { f, id, path, person: by } = await connection(), service = toolAccessService(db());
    const { applicationId } = await stored(id), actor = { actorType: "user" as const, actorId: f.userId };
    const finish = { enabledCatalogEntryIds: [], askFirstCatalogEntryIds: [], access: { agentIds: [f.agentId] } };
    await service.finishGalleryAppConnection(f.companyId, id, finish, actor);
    const { config } = await stored(id), preserving = { ...config, mcpPreserveAccess: true };
    await db().update(toolConnections).set({ config: preserving, transportConfig: preserving }).where(eq(toolConnections.id, id));
    expect(await by("PATCH", path, { repeatableWrites: true })).toMatchObject({ status: 200 });
    // The setup has read the connection and waits for the application's row.
    let finishing!: Promise<unknown>;
    await db().transaction(async tx => {
      await tx.select().from(toolApplications).where(eq(toolApplications.id, applicationId)).for("update");
      finishing = service.finishGalleryAppConnection(f.companyId, id, finish, actor);
      await vi.waitFor(async () => expect((await db().execute(sql`select 1 from pg_stat_activity where wait_event_type = 'Lock' and query like '%tool_applications%'`)).length).toBeGreaterThan(0), { timeout: 10_000 });
      expect(await by("PATCH", path, { repeatableWrites: false })).toMatchObject({ status: 200 });
    });
    await finishing;
    const row = await stored(id);
    expect(row.config).toEqual(config);
    expect(row.transportConfig).not.toHaveProperty("repeatableWrites");
    expect(await lines(id)).toEqual([`${f.userId} set (settings)`, `${f.userId} removed (settings)`]);
  });

  /** Puts the mark on, lets `act` happen, and says whether it's still there and which line came. */
  async function after(f: Fixture, id: string, act: () => Promise<unknown>) {
    // The test's server isn't a cloud one, also where the sign-in is played with the cloud's connector.
    const cloud = process.env.PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN;
    vi.stubEnv("PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN", undefined);
    expect(await (await person(f))("PATCH", `/tool-connections/${id}`, { repeatableWrites: true })).toMatchObject({ status: 200 });
    vi.stubEnv("PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN", cloud);
    expect((await stored(id)).config.repeatableWrites).toBe(true);
    const before = (await lines(id)).length;
    await act();
    const row = await stored(id);
    expect(row.transportConfig.repeatableWrites).toBe(row.config.repeatableWrites);
    return { mark: row.config.repeatableWrites, status: row.status, lines: (await lines(id)).slice(before) };
  }

  it.each([["the company's account", undefined], ["one person's own account", "user"]] as const)("with a new sign-in to the same server with %s, then a new setup", async (_what, grantKind) => {
    const provider = await startOAuthRefreshFixture();
    try {
      const f = await harness.fixture(), service = toolAccessService(db()), actor = { actorType: "user" as const, actorId: f.userId };
      const redirectUri = "http://127.0.0.1:3100/api/tools/oauth/callback", kind = grantKind ? { grantKind } : {};
      const { connectionId } = await service.connectGalleryApp(f.companyId, { link: provider.mcpUrl, name: "Signed notes", ...kind }, actor);
      const signIn = async () => {
        const start = await service.startOAuth(f.companyId, connectionId, { redirectUri, actor, ...(grantKind ? { subjectUserId: f.userId } : {}) });
        const form = new URL(start.authorizationUrl).searchParams;
        form.set("decision", "allow");
        const consent = await fetch(start.authorizationUrl, { method: "POST", redirect: "manual", body: form });
        const back = new URL(consent.headers.get("location")!).searchParams;
        await service.completeOAuthCallback({ state: back.get("state")!, code: back.get("code")!, iss: back.get("iss")!, redirectUri, actor });
      };
      await signIn();
      expect(await after(f, connectionId, signIn)).toEqual(grantKind ? { mark: true, status: "active", lines: [] }
        : { mark: undefined, status: "active", lines: [`${f.userId} removed (new_sign_in)`] });
      if (grantKind) {
        // That person's account becomes everybody's.
        expect(await after(f, connectionId, () => service.finalizeOAuthAccess(f.companyId, connectionId, { grantKind: "organization" }, actor)))
          .toMatchObject({ mark: undefined, lines: [`${f.userId} removed (new_sign_in)`] });
      }
      const setUp = (link: string) => service.connectGalleryApp(f.companyId, { link, name: "Signed notes", reconnectConnectionId: connectionId }, actor);
      expect(await after(f, connectionId, () => setUp(provider.mcpUrl))).toMatchObject({ mark: undefined, lines: [`${f.userId} removed (new_setup)`] });
    } finally { await provider.close(); }
  });

  it.each([["Paperclip's Google connector", "organization"], ["Paperclip's Google connector", "user"], ["Vercel Connect", "organization"], ["Vercel Connect", "user"]] as const)(
    "with a new sign-in through %s, account: %s", async (road, grantKind) => {
      vi.stubEnv("PAPERCLIP_VERCEL_CONNECT_ENABLED", "true");
      vi.stubEnv("PAPERCLIP_VERCEL_CONNECT_ACCESS_TOKEN", "test-only");
      const f = await harness.fixture(), actor = { actorType: "user" as const, actorId: f.userId }, profile = "workspace.all" as const, soon = () => Date.now() + 3_600_000;
      const google = {
        getCapabilities: async () => [profile],
        startAuthorization: async ({ returnState }: { returnState: string }) => ({ authorizationUrl: `https://accounts.google.com/?state=${encodeURIComponent(returnState)}`, expiresAt: new Date(soon()).toISOString() }),
        claim: async () => ({ v: 1, accessToken: randomUUID(), refreshToken: randomUUID(), tokenType: "Bearer", accessTokenExpiresAt: new Date(soon()).toISOString(), refreshTokenExpiresAt: null,
          scopes: [...GOOGLE_WORKSPACE_CONNECTOR_PROFILES[profile].scopes], subject: f.userId, companyId: f.companyId, instanceId: "test", environment: "development", provider: "google", profile }),
      } as unknown as PaperclipCloudConnector;
      const connector = { id: "scl_notion", uid: "notion-paperclip", type: "oauth" };
      const vercel: VercelConnectClient = {
        getConnectorMetadata: async () => ({ ...connector, name: "Notion", service: "notion", createdAt: Date.now(), updatedAt: Date.now(), vendor: {} }),
        getToken: async () => ({ token: randomUUID(), tokenId: randomUUID(), expiresAt: soon(), connector, tenantId: "workspace" }),
        startAuthorization: async () => ({ request: "request", verifier: "verifier", url: "https://vercel.com/connect/authorize/1", expiresAt: soon() }),
        revoke: async () => undefined, evict: () => undefined,
      };
      const service = toolAccessService(db(), { paperclipCloudConnector: google, vercelConnectClient: vercel, remoteHttpRequest: outside, remoteHttpEndpointLookup: async () => [{ address: "8.8.8.8", family: 4 }] });
      const isGoogle = road !== "Vercel Connect";
      // Paperclip's Google app is offered in Paperclip's cloud only.
      if (isGoogle) vi.stubEnv("PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN", "test-only");
      const { connectionId } = await service.connectGalleryApp(f.companyId, { grantKind, name: "Signed notes", ...(isGoogle ? { galleryKey: "google-workspace", connectionMethodKey: "paperclip-workspace" }
        : { galleryKey: "notion", credentialSource: "vercel_connect" as const, vercelConnect: { connector: connector.uid } }) }, actor);
      const signIn = async () => {
        await service.startOAuth(f.companyId, connectionId, { actor, redirectUri: `https://paperclip.example/api/tools/oauth/${isGoogle ? "cloud-connector/" : ""}callback`,
          ...(isGoogle ? { workspaceServices: { gmail: "read" as const } } : {}), ...(grantKind === "user" ? { subjectUserId: f.userId } : {}) });
        const [{ state } = { state: "" }] = await db().select().from(toolOauthStates).where(eq(toolOauthStates.connectionId, connectionId)).orderBy(desc(toolOauthStates.createdAt)).limit(1);
        await (isGoogle ? service.completePaperclipCloudConnectorCallback({ state, claimId: randomUUID(), actor }) : service.completeVercelConnectCallback({ state, actor }));
      };
      await signIn();
      expect(await after(f, connectionId, signIn)).toMatchObject(grantKind === "user" ? { mark: true, lines: [] } : { mark: undefined, lines: [`${f.userId} removed (new_sign_in)`] });
    });
  afterEach(() => { vi.stubEnv("PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN", undefined); });

  it("goes with a machine sign-in's new secret, not with a fresh token of the same one", async () => {
    const f = await harness.fixture(), actor = { actorType: "user" as const, actorId: f.userId };
    const service = toolAccessService(db(), { remoteHttpRequest: outside, remoteHttpEndpointLookup: async () => [{ address: "8.8.8.8", family: 4 }] });
    machineSecret = "first secret";
    const { connectionId } = await service.createMachineSignIn(f.companyId, { link: "https://8.8.8.8/mcp", method: "client_secret", clientId: "notes", clientSecret: machineSecret }, actor);
    await service.testMachineSignIn(f.companyId, connectionId, {}, actor);
    expect(await after(f, connectionId, () => service.testMachineSignIn(f.companyId, connectionId, {}, actor))).toMatchObject({ mark: true, lines: [] });
    // A person takes the mark away while the test runs, which has read the settings before: it stays away.
    const { path, person: by } = { path: `/tool-connections/${connectionId}`, person: await person(f) };
    expect(await after(f, connectionId, async () => {
      meanwhile = async () => {
        const { repeatableWrites: _mark, ...config } = (await stored(connectionId)).config;
        expect(await by("PATCH", path, { config })).toMatchObject({ status: 200 });
      };
      await service.testMachineSignIn(f.companyId, connectionId, {}, actor);
      expect(meanwhile).toBeNull();
    })).toMatchObject({ mark: undefined, lines: [`${f.userId} removed (settings)`] });
    machineSecret = "second secret";
    expect(await after(f, connectionId, () => service.rotateMachineSignIn(f.companyId, connectionId, { method: "client_secret", clientSecret: machineSecret }, actor)))
      .toMatchObject({ mark: undefined, lines: [`${f.userId} removed (new_key)`] });
  });

  it("comes back when a new setup fails and the connection goes back to what it was", async () => {
    const { f, id } = await connection(), service = toolAccessService(db(), { remoteHttpRequest: async () => json({ error: "down" }, 500) });
    const { applicationId } = await stored(id);
    expect(applicationId).toBeTruthy();
    expect(await after(f, id, () => expect(service.connectGalleryApp(f.companyId, { link: url, name: "Notes", authMode: "none", reconnectConnectionId: id }, { actorType: "user", actorId: f.userId })).rejects.toBeDefined()))
      .toMatchObject({ mark: true, lines: [`${f.userId} removed (new_setup)`, `${f.userId} restored (setup_failed)`] });
  });
});
