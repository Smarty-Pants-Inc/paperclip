import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { agents, companies, createDb, toolApplications, toolCatalogEntries, toolConnections, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { toolAccessService } from "../services/tool-access.js";
import { createToolProfileService } from "../services/tool-access/profiles/service.js";
import { createOAuthCatalogCompletion } from "../services/tool-access/oauth/catalog-completion.js";

// A catalog refresh that adds a NEW tool whose risk is write or destructive must not admit it active by itself. Discovery used to store
// a new upstream tool active whenever the connection's template did not quarantine new entries, so a tool the upstream server published
// later (a write tool on a connection approved for reading) arrived allowed to every agent holding the connection. A new write or
// destructive entry on a catalog that already exists is now stored quarantined with the reason new_write_tool, whatever quarantineNewEntries says; a new
// read tool, an existing entry (changed or not), and a connection's first discovery keep today's rule.
const support = await getEmbeddedPostgresTestSupport();
const describeDatabase = support.supported ? describe : describe.skip;
const read = (name: string) => ({ name, description: "Reads a record", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } });
const write = (name: string) => ({ name, description: "Changes a record", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: false } });
const destructive = (name: string) => ({ name, description: "Deletes a record", inputSchema: { type: "object", properties: {} }, annotations: { destructiveHint: true } });

describeDatabase("a catalog refresh and a new write tool (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let companyId: string;
  let connectionId: string;
  beforeAll(async () => { database = await startEmbeddedPostgresTestDatabase("paperclip-catalog-new-write-"); db = createDb(database.connectionString); }, 90_000);
  afterAll(async () => { await database?.cleanup(); });
  beforeEach(async () => {
    companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Catalog write fixture", issuePrefix: `W${companyId.slice(0, 6)}` });
    const [application] = await db.insert(toolApplications).values({ companyId, name: "Fixture MCP", type: "mcp_http" }).returning();
    // The template does not quarantine new entries (the GitHub connections of the incident).
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: "Fixture connection", uid: randomUUID(),
      transport: "mcp_remote", authKind: "none", enabled: true, status: "active", config: { url: "https://mcp.example.test/mcp", quarantineNewEntries: false } }).returning();
    connectionId = connection!.id;
  });

  const serviceWithTools = (tools: unknown[]) => toolAccessService(db, {
    remoteHttpEndpointLookup: async () => [{ address: "8.8.8.8", family: 4 }],
    remoteHttpRequest: async (_url, init) => {
      const body = JSON.parse(String(init?.body));
      if (body.method === "notifications/initialized") return new Response(null, { status: 202 });
      return new Response(JSON.stringify({ jsonrpc: "2.0", id: body.id, result: body.method === "initialize" ? { protocolVersion: "2025-06-18" } : { tools } }),
        { headers: { "content-type": "application/json" } });
    },
  });
  const entries = async () => Object.fromEntries((await db.select().from(toolCatalogEntries).where(eq(toolCatalogEntries.connectionId, connectionId)))
    .map(row => [row.toolName, { status: row.status, risk: row.riskLevel, reason: row.quarantineReason, quarantined: row.quarantinedAt !== null }]));
  async function decide(toolName: string, agentId: string) {
    const [entry] = await db.select().from(toolCatalogEntries).where(and(eq(toolCatalogEntries.connectionId, connectionId), eq(toolCatalogEntries.toolName, toolName)));
    return await toolAccessPolicyService(db).decide({ companyId, actor: { actorType: "agent", actorId: agentId },
      request: { connectionId, catalogEntryId: entry!.id, toolName, arguments: {} } });
  }
  const agent = async () => (await db.insert(agents).values({ companyId, name: "Catalog write agent", role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {} }).returning())[0]!;

  it("a refresh that adds a write tool leaves it quarantined with a reason and denied by the policy check; the existing read tool stays allowed", async () => {
    const seat = await agent();
    await serviceWithTools([read("get_issue")]).refreshCatalog(connectionId);
    expect(await entries()).toMatchObject({ get_issue: { status: "active", risk: "read" } });
    await expect(decide("get_issue", seat.id)).resolves.toMatchObject({ decision: "allow", reasonCode: "allow_profile" });

    await serviceWithTools([read("get_issue"), write("update_issue_status")]).refreshCatalog(connectionId);

    expect(await entries()).toEqual({
      get_issue: { status: "active", risk: "read", reason: null, quarantined: false },
      update_issue_status: { status: "quarantined", risk: "write", reason: "new_write_tool", quarantined: true },
    });
    await expect(decide("update_issue_status", seat.id)).resolves.toMatchObject({ decision: "deny" });
    await expect(decide("get_issue", seat.id)).resolves.toMatchObject({ decision: "allow", reasonCode: "allow_profile" });
  });

  it("a new read tool stays active and allowed, and a new destructive tool is quarantined", async () => {
    const seat = await agent();
    await serviceWithTools([read("get_issue")]).refreshCatalog(connectionId);

    await serviceWithTools([read("get_issue"), read("list_issues"), destructive("delete_issue")]).refreshCatalog(connectionId);

    expect(await entries()).toEqual({
      get_issue: { status: "active", risk: "read", reason: null, quarantined: false },
      list_issues: { status: "active", risk: "read", reason: null, quarantined: false },
      delete_issue: { status: "quarantined", risk: "destructive", reason: "new_write_tool", quarantined: true },
    });
    await expect(decide("list_issues", seat.id)).resolves.toMatchObject({ decision: "allow", reasonCode: "allow_profile" });
    await expect(decide("delete_issue", seat.id)).resolves.toMatchObject({ decision: "deny" });
  });

  it("control: existing entries are untouched, whether the refresh changes them or not, and a quarantined tool stays quarantined", async () => {
    await serviceWithTools([read("get_issue"), write("close_issue")]).refreshCatalog(connectionId);
    // A connection's first discovery keeps today's rule: the operator's setup finds what the server offers.
    expect(await entries()).toMatchObject({ close_issue: { status: "active", risk: "write" } });

    const changed = { ...write("close_issue"), description: "Closes an issue, differently", inputSchema: { type: "object", properties: { reason: { type: "string" } } } };
    await serviceWithTools([read("get_issue"), changed, write("reopen_issue")]).refreshCatalog(connectionId);
    // The existing write tool, changed upstream, follows today's rule; the new write tool is quarantined.
    expect(await entries()).toMatchObject({ close_issue: { status: "active", risk: "write" }, reopen_issue: { status: "quarantined", risk: "write" } });

    await serviceWithTools([read("get_issue"), changed, write("reopen_issue")]).refreshCatalog(connectionId);
    expect(await entries()).toMatchObject({ close_issue: { status: "active" }, reopen_issue: { status: "quarantined", reason: "new_write_tool" } });
  });

  // A managed reconnect (the Paperclip Cloud OAuth callback on a connection that went back to draft) quarantines the first discovery and
  // then activates every quarantined action as reviewed (activateQuarantined), because no person reviews a managed setup one tool at a
  // time. A new write tool that a refresh found on a RETAINED catalog is not part of that setup: no person has seen it, so the completion
  // must leave it quarantined, and must not fail because it was left out of the review.
  it("a managed reconnect's completion activates the held setup entries but never a new write tool found on the retained catalog", async () => {
    const service = serviceWithTools([read("get_issue"), write("close_issue")]);
    await service.refreshCatalog(connectionId);
    // The managed draft setup held every entry for the completion to activate.
    await db.update(toolCatalogEntries).set({ status: "quarantined", quarantineReason: "pending_review", quarantinedAt: new Date() })
      .where(eq(toolCatalogEntries.connectionId, connectionId));
    // The reconnect's refresh finds a new write tool on the retained catalog.
    const refreshed = await serviceWithTools([read("get_issue"), write("close_issue"), write("update_issue_status")]).refreshCatalog(connectionId);
    expect(await entries()).toMatchObject({ update_issue_status: { status: "quarantined", reason: "new_write_tool" } });
    const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
    const finishOAuthCatalog = createOAuthCatalogCompletion(db, (...args) => service.finishGalleryAppConnection(...args));

    await finishOAuthCatalog({ connection: connection!, catalog: refreshed.catalog, activateQuarantined: true,
      suggestedDefaults: { access: "all_agents", askFirstRiskLevels: [] } as never });

    expect(await entries()).toMatchObject({
      get_issue: { status: "active" }, close_issue: { status: "active", reason: null },
      update_issue_status: { status: "quarantined", reason: "new_write_tool" },
    });
  });

  it("a person's own review of the new write tool releases it", async () => {
    const service = serviceWithTools([read("get_issue")]);
    await service.refreshCatalog(connectionId);
    const refreshed = await serviceWithTools([read("get_issue"), write("update_issue_status")]).refreshCatalog(connectionId);
    const held = refreshed.catalog.find(entry => entry.toolName === "update_issue_status")!;
    expect(held.status).toBe("quarantined");

    await service.finishGalleryAppConnection(companyId, connectionId, { enabledCatalogEntryIds: [held.id], askFirstCatalogEntryIds: [held.id],
      reviewedCatalogEntryIds: [held.id], access: "all_agents" }, { actorType: "user", actorId: "board" });

    expect(await entries()).toMatchObject({ update_issue_status: { status: "active", reason: null } });
  });

  // The person's release path is the connection's finish (POST .../tools/apps/:connectionId/finish, reviewedCatalogEntryIds): a tool listed there is
  // released, a tool left out stays quarantined. The profile new-tools review (POST /tool-profiles/:id/new-tools/review) only covers ACTIVE entries, so it
  // neither lists nor releases a held new write tool.
  it("a person's review that leaves the new write tool out keeps it quarantined, and the profile new-tools review neither lists nor releases it", async () => {
    const service = serviceWithTools([read("get_issue")]);
    await service.refreshCatalog(connectionId);
    const profiles = createToolProfileService(db);
    const profile = await profiles.createProfile(companyId, { profileKey: `p-${randomUUID()}`, name: "Review profile", status: "active", defaultAction: "deny", entries: [], bindings: [] } as never);
    await serviceWithTools([read("get_issue"), write("update_issue_status")]).refreshCatalog(connectionId);
    const [held] = await db.select().from(toolCatalogEntries).where(and(eq(toolCatalogEntries.connectionId, connectionId), eq(toolCatalogEntries.toolName, "update_issue_status")));
    const [other] = await db.select().from(toolCatalogEntries).where(and(eq(toolCatalogEntries.connectionId, connectionId), eq(toolCatalogEntries.toolName, "get_issue")));

    expect((await profiles.listProfileNewTools(profile.id, companyId)).tools.map(tool => tool.catalogEntryId)).not.toContain(held!.id);
    // Another action is held for review (an ordinary setup hold); the person reviews that one and leaves the new write tool out.
    await db.update(toolCatalogEntries).set({ status: "quarantined", quarantineReason: "pending_review", quarantinedAt: new Date() }).where(eq(toolCatalogEntries.id, other!.id));
    await service.finishGalleryAppConnection(companyId, connectionId, { enabledCatalogEntryIds: [other!.id], askFirstCatalogEntryIds: [],
      reviewedCatalogEntryIds: [other!.id], access: "all_agents" }, { actorType: "user", actorId: "board" });

    expect(await entries()).toMatchObject({ get_issue: { status: "active" }, update_issue_status: { status: "quarantined", reason: "new_write_tool" } });
  });

  it("control: a connection whose template quarantines new entries still quarantines a new read tool, as before", async () => {
    await serviceWithTools([read("get_issue")]).refreshCatalog(connectionId);
    await db.update(toolConnections).set({ config: { url: "https://mcp.example.test/mcp", quarantineNewEntries: true } }).where(eq(toolConnections.id, connectionId));

    await serviceWithTools([read("get_issue"), read("list_issues")]).refreshCatalog(connectionId);

    expect(await entries()).toMatchObject({ get_issue: { status: "active" }, list_issues: { status: "quarantined", reason: "pending_review" } });
  });
});
