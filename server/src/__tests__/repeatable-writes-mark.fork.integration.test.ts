import { eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { toolConnections } from "@paperclipai/db";
import { startOAuthRefreshFixture } from "../../../scripts/mcp-fixtures/servers/oauth-refresh-fixture.mjs";
import { toolAccessService } from "../services/tool-access.js";
import { createConnectionManagementHarness } from "./helpers/connection-management-harness.js";

vi.mock("../services/agent-lifecycle-driver.js", () => ({
  createLifecycleDriver: () => ({ requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" }),
}));

/** A marked connection's writes may be sent twice. The real server and its HTTP API: the agent may configure connections, the person is signed in. */
describe("who marks a connection's writes as repeatable", () => {
  const url = "https://1.1.1.1/mcp";
  /** The server at that address, for the check after a new key. */
  const harness = createConnectionManagementHarness(() => async (_url, init) => {
    const rpc = JSON.parse(String(init?.body ?? "{}")) as { id?: unknown; method?: string; params?: { protocolVersion?: string } };
    if (rpc.id === undefined) return new Response(null, { status: 202 });
    const result = rpc.method === "initialize"
      ? { protocolVersion: rpc.params?.protocolVersion, capabilities: { tools: {} }, serverInfo: { name: "notes", version: "1" } }
      : { tools: [{ name: "save_note", description: "Save a note", inputSchema: { type: "object", properties: {} } }] };
    return new Response(JSON.stringify({ jsonrpc: "2.0", id: rpc.id, result }), { status: 200, headers: { "content-type": "application/json" } });
  });

  async function connection() {
    const f = await harness.fixture();
    const cookie = await harness.server.humanSession(f.userId);
    const person = async (method: string, path: string, body: unknown) => {
      const response = await fetch(`${harness.server.apiUrl}/api${path}`, { method, body: JSON.stringify(body),
        headers: { cookie, "Content-Type": "application/json", origin: harness.server.apiUrl } });
      return { status: response.status, body: await response.json().catch(() => null) };
    };
    const base = { name: "Notes", transport: "mcp_remote", authKind: "none" };
    const create = (by: typeof person, config: Record<string, unknown>) => by("POST", `/companies/${f.companyId}/tools/connections`, { ...base, config });
    const created = await create(person, { url });
    expect(created.status, JSON.stringify(created.body)).toBe(201);
    const path = `/tool-connections/${created.body.id}`;
    const stored = async () => (await harness.server.db.select().from(toolConnections).where(eq(toolConnections.id, created.body.id)))[0]!;
    return { f, person, create, path, stored, agent: (body: unknown) => f.request("PATCH", path, body) };
  }
  const refused = { status: 403, body: { details: { code: "repeatable_writes_person_only" } } };

  it("refuses an agent that may configure connections, and changes nothing of its request", async () => {
    const { f, create, agent, stored } = await connection();
    expect(await agent({ name: "Our notes" }), "the agent may configure this connection").toMatchObject({ status: 200 });
    const before = await stored();
    for (const field of ["config", "transportConfig"]) {
      const answer = await agent({ name: "Another name", [field]: { url, repeatableWrites: true } });
      expect(answer).toMatchObject(refused);
      expect(answer.body.error).toMatch(/Only a person at the board/);
    }
    expect(await stored()).toEqual(before);
    expect(await create(f.request, { url, repeatableWrites: true })).toMatchObject(refused);
  });

  it("lets a person set the mark, and an agent change the rest of a marked connection, not the mark or the address", async () => {
    const { person, path, agent, stored } = await connection();
    expect(await person("PATCH", path, { config: { url, repeatableWrites: true } })).toMatchObject({ status: 200 });
    const marked = { url, repeatableWrites: true };
    expect((await stored()).config).toEqual(marked);
    for (const config of [{ url }, { url, repeatableWrites: false }, { url: "https://1.0.0.1/mcp", repeatableWrites: true }]) {
      expect(await agent({ config }), JSON.stringify(config)).toMatchObject(refused);
    }
    expect(await agent({ name: "Our notes", config: { ...marked, note: "kept" } })).toMatchObject({ status: 200 });
    expect(await stored()).toMatchObject({ name: "Our notes", config: { ...marked, note: "kept" } });
    expect(await person("PATCH", path, { config: { url } })).toMatchObject({ status: 200 });
    expect((await stored()).config).toEqual({ url });
  });

  it.each([
    ["endpoint", "https://1.0.0.1/mcp"], ["remoteUrl", "https://1.0.0.1/mcp"], ["sourceTemplateKey", "gmail"],
  ])("refuses an agent that puts another server under the mark by %s", async (field, value) => {
    const { f, agent, stored } = await connection();
    // Stored as older set-ups wrote it: without a url of its own.
    const marked = { endpoint: url, repeatableWrites: true };
    await harness.server.db.update(toolConnections).set({ config: marked, transportConfig: marked }).where(eq(toolConnections.id, (await stored()).id));
    const before = await stored();
    expect(await agent({ config: { ...marked, [field]: value } })).toMatchObject(refused);
    expect(await stored(), f.agentId).toEqual(before);
    expect(await agent({ config: { ...marked, note: "kept" } })).toMatchObject({ status: 200 });
  });

  it.each(["a person", "an agent"])("takes the mark away when %s reconnects the connection with a new key, and nothing else", async who => {
    const { f, person, path, stored } = await connection();
    expect(await person("PATCH", path, { config: { url, repeatableWrites: true, note: "kept" } })).toMatchObject({ status: 200 });
    const by = who === "a person" ? person : f.request;
    const answer = await by("POST", `${path}/reconnect`, { credentialValues: { "credentials.authorization": "new key" } });
    expect(answer.status, JSON.stringify(answer.body)).toBe(200);
    for (const config of [(await stored()).config, (await stored()).transportConfig]) {
      expect(config).toMatchObject({ url, note: "kept" });
      expect(config).not.toHaveProperty("repeatableWrites");
    }
    expect(answer.body.connection.config).not.toHaveProperty("repeatableWrites");
    // It can be set again.
    expect(await person("PATCH", path, { config: { ...(await stored()).config, repeatableWrites: true } })).toMatchObject({ status: 200 });
    expect((await stored()).config).toMatchObject({ repeatableWrites: true });
  });

  it.each([["the company's account", undefined, false], ["one person's own account", "user", true]] as const)(
    "a new sign-in to the same server with %s", async (_what, grantKind, stays) => {
      const provider = await startOAuthRefreshFixture();
      try {
        const { f } = await connection(), db = harness.server.db, service = toolAccessService(db);
        const actor = { actorType: "user" as const, actorId: f.userId }, redirectUri = "http://127.0.0.1:3100/api/tools/oauth/callback";
        const { connectionId } = await service.connectGalleryApp(f.companyId, { link: provider.mcpUrl, name: "Signed notes", ...(grantKind ? { grantKind } : {}) }, actor);
        const signIn = async () => {
          const start = await service.startOAuth(f.companyId, connectionId, { redirectUri, actor, ...(grantKind ? { subjectUserId: f.userId } : {}) });
          const form = new URL(start.authorizationUrl).searchParams;
          form.set("decision", "allow");
          const consent = await fetch(start.authorizationUrl, { method: "POST", redirect: "manual", body: form });
          const back = new URL(consent.headers.get("location")!).searchParams;
          await service.completeOAuthCallback({ state: back.get("state")!, code: back.get("code")!, iss: back.get("iss")!, redirectUri, actor });
          return (await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId)))[0]!;
        };
        const first = await signIn(), marked = { ...first.config, repeatableWrites: true };
        expect(first.status).toBe("active");
        await db.update(toolConnections).set({ config: marked, transportConfig: marked }).where(eq(toolConnections.id, connectionId));
        const again = await signIn();
        expect(again.config.url).toBe(first.config.url);
        for (const config of [again.config, again.transportConfig]) expect(config?.repeatableWrites).toBe(stays ? true : undefined);
        // Setting the same connection up anew takes it away in both cases.
        await db.update(toolConnections).set({ config: marked, transportConfig: marked }).where(eq(toolConnections.id, connectionId));
        await service.connectGalleryApp(f.companyId, { link: provider.mcpUrl, name: "Signed notes", reconnectConnectionId: connectionId, ...(grantKind ? { grantKind } : {}) }, actor);
        const [anew] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
        for (const config of [anew!.config, anew!.transportConfig]) expect(config).not.toHaveProperty("repeatableWrites");
      } finally { await provider.close(); }
    });
});
