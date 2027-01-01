import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, companies, companyMemberships, createDb, toolApplications, toolCatalogEntries, toolConnections, toolProfileEntries, type Db } from "@paperclipai/db";
import { cloudBrokerFixture } from "./helpers/cloud-broker-fixture.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { toolAccessService } from "../services/tool-access.js";
import { instanceSettingsService } from "../services/instance-settings.js";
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
  beforeAll(async () => {
    // The instance is a managed Cloud instance (the real switch, paperclipGoogleSignInAvailable() reads the environment), not a module mock.
    vi.stubEnv("PAPERCLIP_CLOUD_TENANT_SERVER_TOKEN", "fixture-tenant-token");
    database = await startEmbeddedPostgresTestDatabase("paperclip-catalog-new-write-"); db = createDb(database.connectionString); await instanceSettingsService(db).updateExperimental({ enableGoogleWorkspaceConnector: true }); }, 90_000);
  afterAll(async () => { vi.unstubAllEnvs(); await database?.cleanup(); });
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

  // For Dreamdata a list of reviewed tools says what each one does. A tool that isn't on it counts as a write, whatever the server says.
  it("holds a tool that Dreamdata adds later and calls read-only, and no agent may use it before a person reviews it", async () => {
    const seat = await agent();
    await instanceSettingsService(db).updateExperimental({ enableDreamdataConnector: true });
    await db.update(toolConnections).set({ config: { url: "https://mcp.example.test/mcp", sourceTemplateKey: "dreamdata", quarantineNewEntries: true } })
      .where(eq(toolConnections.id, connectionId));
    const reviewed = [read("list_my_accounts"), write("save_audience")];
    const service = serviceWithTools(reviewed);
    const setup = (await service.refreshCatalog(connectionId)).catalog.map(entry => entry.id);
    await service.finishGalleryAppConnection(companyId, connectionId, { enabledCatalogEntryIds: setup, askFirstCatalogEntryIds: [],
      reviewedCatalogEntryIds: setup, access: "all_agents" }, { actorType: "user", actorId: "board" });
    await expect(decide("list_my_accounts", seat.id)).resolves.toMatchObject({ decision: "allow" });

    const later = serviceWithTools([...reviewed, read("unlisted_dreamdata_tool")]);
    const found = (await later.refreshCatalog(connectionId, { actorType: "user", actorId: "board" }, { enableAllByDefault: true })).catalog;
    expect(await entries()).toMatchObject({
      list_my_accounts: { status: "active", risk: "read" }, save_audience: { status: "active", risk: "write" },
      unlisted_dreamdata_tool: { status: "quarantined", risk: "write", reason: "new_write_tool", quarantined: true },
    });
    await expect(decide("unlisted_dreamdata_tool", seat.id)).resolves.toMatchObject({ decision: "deny" });
    await expect(decide("list_my_accounts", seat.id)).resolves.toMatchObject({ decision: "allow" });

    const held = found.find(entry => entry.toolName === "unlisted_dreamdata_tool")!;
    await later.finishGalleryAppConnection(companyId, connectionId, { enabledCatalogEntryIds: [held.id], askFirstCatalogEntryIds: [],
      reviewedCatalogEntryIds: [held.id], access: "all_agents" }, { actorType: "user", actorId: "board" });
    await expect(decide("unlisted_dreamdata_tool", seat.id)).resolves.toMatchObject({ decision: "allow" });
    expect(await entries()).toMatchObject({ unlisted_dreamdata_tool: { status: "active", risk: "write", quarantined: false } });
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
    const profiles = createToolProfileService(db, () => new Date());
    // The profile includes one tool of the connection, so a tool of that connection first seen after the profile is created is a candidate for its
    // new-tools review (an empty profile lists nothing, which would prove nothing): a new READ tool is the positive control, and the held write tool
    // must not be listed with it.
    const [application] = await db.select().from(toolApplications).where(eq(toolApplications.companyId, companyId));
    const [first] = await db.select().from(toolCatalogEntries).where(and(eq(toolCatalogEntries.connectionId, connectionId), eq(toolCatalogEntries.toolName, "get_issue")));
    const profile = await profiles.createProfile(companyId, { profileKey: `p-${randomUUID()}`, name: "Review profile", status: "active", defaultAction: "deny",
      entries: [{ selectorType: "catalog_entry", effect: "include", applicationId: application!.id, connectionId, catalogEntryId: first!.id }], bindings: [] } as never);
    await new Promise(resolve => setTimeout(resolve, 20));
    await serviceWithTools([read("get_issue"), write("update_issue_status"), read("list_issues")]).refreshCatalog(connectionId);
    const [held] = await db.select().from(toolCatalogEntries).where(and(eq(toolCatalogEntries.connectionId, connectionId), eq(toolCatalogEntries.toolName, "update_issue_status")));
    const [other] = await db.select().from(toolCatalogEntries).where(and(eq(toolCatalogEntries.connectionId, connectionId), eq(toolCatalogEntries.toolName, "get_issue")));

    const [listed] = await db.select().from(toolCatalogEntries).where(and(eq(toolCatalogEntries.connectionId, connectionId), eq(toolCatalogEntries.toolName, "list_issues")));
    const pending = (await profiles.listProfileNewTools(profile.id, companyId)).tools.map(tool => tool.catalogEntryId);
    expect(pending).toContain(listed!.id);
    expect(pending).not.toContain(held!.id);
    // Another action is held for review (an ordinary setup hold); the person reviews that one and leaves the new write tool out.
    await db.update(toolCatalogEntries).set({ status: "quarantined", quarantineReason: "pending_review", quarantinedAt: new Date() }).where(eq(toolCatalogEntries.id, other!.id));
    await service.finishGalleryAppConnection(companyId, connectionId, { enabledCatalogEntryIds: [other!.id], askFirstCatalogEntryIds: [],
      reviewedCatalogEntryIds: [other!.id], access: "all_agents" }, { actorType: "user", actorId: "board" });

    expect(await entries()).toMatchObject({ get_issue: { status: "active" }, update_issue_status: { status: "quarantined", reason: "new_write_tool" } });
  });

  // The real managed reconnect (the Drive/Gmail case): a retained connection goes back to draft with quarantineNewEntries on, the callback refreshes with
  // the managed-draft option and then activates what it held. A new write tool found on that retained catalog is held under BOTH rules; the new write
  // tool reason must win, or the completion bulk-activates it as part of the setup.
  describe("a managed reconnect of a retained connection", () => {
    afterEach(() => { vi.restoreAllMocks(); });
    async function managedGmail(tools: () => unknown[]) {
      const companyId = randomUUID();
      const userId = `reconnect-${randomUUID()}`;
      await db.insert(companies).values({ id: companyId, name: "Managed reconnect fixture", issuePrefix: `M${companyId.slice(0, 6)}` });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner" });
      // The REAL connector client against a boundary fixture of the Cloud broker (signed requests, sealed credentials), not a local connector object.
      const broker = cloudBrokerFixture();
      const service = toolAccessService(db, {
        paperclipCloudConnector: broker.connector(),
        remoteHttpEndpointLookup: async () => [{ address: "8.8.8.8", family: 4 }],
        remoteHttpRequest: async (url, init) => fetch(url, init),
      });
      vi.spyOn(globalThis, "fetch").mockImplementation(async (_url, init) => {
        const body = JSON.parse(String(init?.body));
        if (body.method === "notifications/initialized") return new Response(null, { status: 202 });
        return Response.json({ jsonrpc: "2.0", id: body.id, result: body.method === "initialize" ? { protocolVersion: "2025-06-18" } : { tools: tools() } });
      });
      const actor = { actorType: "user" as const, actorId: userId };
      const connected = await service.connectGalleryApp(companyId, { galleryKey: "gmail", connectionMethodKey: "paperclip-draft", grantKind: "user", name: "Gmail" }, actor);
      const complete = async (claimId: string) => {
        const started = await service.startOAuth(companyId, connected.connectionId, { redirectUri: "https://paperclip.example/api/tools/oauth/cloud-connector/callback", actor });
        return await service.completePaperclipCloudConnectorCallback({ state: new URL(started.authorizationUrl).searchParams.get("state")!, claimId, actor });
      };
      return { companyId, connectionId: connected.connectionId, complete, broker };
    }
    const rowsOf = async (connectionId: string) => Object.fromEntries((await db.select().from(toolCatalogEntries).where(eq(toolCatalogEntries.connectionId, connectionId)))
      .map(row => [row.toolName, { id: row.id, status: row.status, reason: row.quarantineReason }]));

    it("leaves a new write tool quarantined as new_write_tool, out of the profile, and reports it quarantined", async () => {
      let tools: unknown[] = [read("get_message")];
      const { connectionId, complete, broker } = await managedGmail(() => tools);
      await complete("first-setup");
      expect(await rowsOf(connectionId)).toMatchObject({ get_message: { status: "active" } });
      // The completion went through the real client: a signed session request and a signed claim reached the broker.
      expect(broker.calls.map(call => call.operation)).toEqual(expect.arrayContaining(["sessions", "claims"]));

      // The retained connection goes back to draft with new entries quarantined.
      const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
      await db.update(toolConnections).set({ status: "draft", config: { ...connection!.config, quarantineNewEntries: true } }).where(eq(toolConnections.id, connectionId));
      tools = [read("get_message"), write("create_draft")];
      const reconnected = await complete("reconnect");

      const rows = await rowsOf(connectionId);
      expect(rows).toMatchObject({ get_message: { status: "active" }, create_draft: { status: "quarantined", reason: "new_write_tool" } });
      expect(await db.select().from(toolProfileEntries).where(eq(toolProfileEntries.catalogEntryId, rows.create_draft!.id))).toHaveLength(0);
      expect(reconnected.catalog.find(entry => entry.toolName === "create_draft")).toMatchObject({ status: "quarantined" });
    });

    it("keeps the new_write_tool reason when the held tool's metadata changes at a later refresh", async () => {
      let tools: unknown[] = [read("get_message")];
      const { connectionId, complete } = await managedGmail(() => tools);
      await complete("first-setup");
      const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
      await db.update(toolConnections).set({ status: "draft", config: { ...connection!.config, quarantineNewEntries: true } }).where(eq(toolConnections.id, connectionId));
      tools = [read("get_message"), write("create_draft")];
      await complete("reconnect");
      await db.update(toolConnections).set({ status: "draft" }).where(eq(toolConnections.id, connectionId));
      tools = [read("get_message"), { ...write("create_draft"), description: "Changes a record, now described differently" }];
      await complete("reconnect-again");

      expect(await rowsOf(connectionId)).toMatchObject({ create_draft: { status: "quarantined", reason: "new_write_tool" } });
    });
  });

  // A refresh reads the catalog, then publishes under the connection lock. A person's review that commits in between (the finish step releases the held tool)
  // must not be written back as the old hold: the publish reconciles against the locked rows, as the base's active result for a released entry.
  it("a review that commits while a refresh waits for the publish lock is not undone by that refresh", async () => {
    const service = serviceWithTools([read("get_issue")]);
    await service.refreshCatalog(connectionId);
    const racing = serviceWithTools([read("get_issue"), write("update_issue_status")]);
    await racing.refreshCatalog(connectionId);
    expect(await entries()).toMatchObject({ update_issue_status: { status: "quarantined", reason: "new_write_tool" } });
    const [held] = await db.select().from(toolCatalogEntries).where(and(eq(toolCatalogEntries.connectionId, connectionId), eq(toolCatalogEntries.toolName, "update_issue_status")));
    const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));

    let refresh: Promise<unknown> | null = null;
    await db.transaction(async tx => {
      // The same lock order as the publish: the application, then the connection.
      await tx.select({ id: toolApplications.id }).from(toolApplications).where(eq(toolApplications.id, connection!.applicationId)).for("update");
      await tx.select({ id: toolConnections.id }).from(toolConnections).where(eq(toolConnections.id, connectionId)).for("update");
      refresh = racing.refreshCatalog(connectionId);
      // Wait until the refresh has read the catalog and is blocked on the lock.
      for (let attempt = 0; attempt < 200; attempt++) {
        const waiting = await tx.execute(sql`select count(*)::int as n from pg_stat_activity where wait_event_type = 'Lock' and datname = current_database()`);
        if (Number((waiting as unknown as Array<{ n: number }>)[0]?.n ?? 0) > 0) break;
        await new Promise(resolve => setTimeout(resolve, 25));
      }
      // The review commits first: what the finish step writes for a reviewed tool.
      await tx.update(toolCatalogEntries).set({ status: "active", quarantineReason: null, quarantinedAt: null, reviewedAt: new Date(), reviewedByUserId: "board" })
        .where(eq(toolCatalogEntries.id, held!.id));
    });
    await refresh;

    expect(await entries()).toMatchObject({ update_issue_status: { status: "active", reason: null } });
    await racing.refreshCatalog(connectionId);
    expect(await entries()).toMatchObject({ update_issue_status: { status: "active", reason: null } });
  });

  // The same race, but the racing refresh also changes the reviewed tool's metadata: the ordinary rule of the template then decides, as it does for
  // any changed entry (held for review where the template quarantines new entries, active where it does not).
  it.each([
    { quarantineNewEntries: false, expected: { status: "active", reason: null } },
    { quarantineNewEntries: true, expected: { status: "quarantined", reason: "pending_review" } },
  ])("a review that commits during a refresh that also changes the tool follows the ordinary rule (quarantineNewEntries $quarantineNewEntries)", async ({ quarantineNewEntries, expected }) => {
    const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
    await db.update(toolConnections).set({ config: { ...connection!.config, quarantineNewEntries } }).where(eq(toolConnections.id, connectionId));
    await serviceWithTools([read("get_issue")]).refreshCatalog(connectionId);
    await serviceWithTools([read("get_issue"), write("update_issue_status")]).refreshCatalog(connectionId);
    const [held] = await db.select().from(toolCatalogEntries).where(and(eq(toolCatalogEntries.connectionId, connectionId), eq(toolCatalogEntries.toolName, "update_issue_status")));
    expect(held).toMatchObject({ status: "quarantined", quarantineReason: "new_write_tool" });
    const racing = serviceWithTools([read("get_issue"), { ...write("update_issue_status"), description: "Changes a record, described differently" }]);

    let refresh: Promise<unknown> | null = null;
    await db.transaction(async tx => {
      await tx.select({ id: toolApplications.id }).from(toolApplications).where(eq(toolApplications.id, connection!.applicationId)).for("update");
      await tx.select({ id: toolConnections.id }).from(toolConnections).where(eq(toolConnections.id, connectionId)).for("update");
      refresh = racing.refreshCatalog(connectionId);
      for (let attempt = 0; attempt < 200; attempt++) {
        const waiting = await tx.execute(sql`select count(*)::int as n from pg_stat_activity where wait_event_type = 'Lock' and datname = current_database()`);
        if (Number((waiting as unknown as Array<{ n: number }>)[0]?.n ?? 0) > 0) break;
        await new Promise(resolve => setTimeout(resolve, 25));
      }
      await tx.update(toolCatalogEntries).set({ status: "active", quarantineReason: null, quarantinedAt: null, reviewedAt: new Date(), reviewedByUserId: "board" })
        .where(eq(toolCatalogEntries.id, held!.id));
    });
    await refresh;

    expect(await entries()).toMatchObject({ update_issue_status: expected });
  });

  it("control: a connection whose template quarantines new entries still quarantines a new read tool, as before", async () => {
    await serviceWithTools([read("get_issue")]).refreshCatalog(connectionId);
    await db.update(toolConnections).set({ config: { url: "https://mcp.example.test/mcp", quarantineNewEntries: true } }).where(eq(toolConnections.id, connectionId));

    await serviceWithTools([read("get_issue"), read("list_issues")]).refreshCatalog(connectionId);

    expect(await entries()).toMatchObject({ get_issue: { status: "active" }, list_issues: { status: "quarantined", reason: "pending_review" } });
  });
});
