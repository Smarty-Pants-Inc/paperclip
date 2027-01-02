import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { accessService } from "../services/access.js";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests, toolProfileEntries, connectionGrantMembers, connectionGrants, toolApplications, toolCatalogEntries, toolConnectionInstalls, toolConnections,
  toolPolicies, toolProfileBindings, toolProfiles,
} from "@paperclipai/db";
import { createRuntimeToolsToken } from "../runtime-tools-token.js";
import { ONEPASSWORD_TOOLS } from "../services/connectors/onepassword/catalog.js";
import { descriptorHash, stableHash } from "../services/tool-catalog-hash.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe("1Password connections with several grants", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let db: typeof server.db;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    server = await startRunnerApiTestServer({ humanSessions: true });
    db = server.db;
  }, 60_000);

  afterAll(async () => {
    await server?.close();
    vi.unstubAllEnvs();
  });

  async function fixture() {
    const f = await server.fixture({ connectionScenario: "fresh" });
    const [profile] = await db.insert(toolProfiles).values({
      companyId: f.companyId, profileKey: randomUUID(), name: "1Password tools", defaultAction: "allow", status: "active",
    }).returning();
    await db.insert(toolProfileBindings).values({
      companyId: f.companyId, profileId: profile.id, targetType: "agent", targetId: f.agentId,
    });
    const token = createRuntimeToolsToken({
      companyId: f.companyId, agentId: f.agentId, runId: f.runId, responsibleUserId: f.responsibleUserId!,
    })!.token;
    async function call(name: string, args: Record<string, unknown>) {
      const response = await fetch(server.apiUrl + "/mcp/runtime-tools", {
        method: "POST", headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name, arguments: args } }),
      });
      const body = await response.json();
      expect(response.status, JSON.stringify(body.error)).toBe(200);
      expect(body.error).toBeUndefined();
      return body.result.structuredContent;
    }
    async function search() {
      const result = await call("connections_search", { query: "1password" });
      const item = result.results.find((row: { service: string }) => row.service === "1password");
      expect(item).toBeDefined();
      return item;
    }
    return { ...f, search, call, profile };
  }

  async function addOnePasswordConnection(
    f: Awaited<ReturnType<typeof fixture>>,
    name: string,
    options: {
      installed?: boolean;
      grantKind?: "organization" | "user" | "agent";
      grantStatus?: "active" | "needs_reauthorization";
      connectionStatus?: "active" | "draft";
      enabled?: boolean;
      healthStatus?: "ok" | "error";
    } = {},
  ) {
    const grantKind = options.grantKind ?? "organization";
    const [application] = await db.insert(toolApplications).values({
      companyId: f.companyId, applicationKey: randomUUID(), name: `${name} app ${randomUUID()}`, type: "rest_api",
      metadata: { sourceTemplateKey: "1password" },
    }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId: f.companyId, applicationId: application.id, uid: randomUUID(), name,
      transport: "rest_api", authKind: "api_key", credentialPolicy: "shared",
      status: options.connectionStatus ?? "active", enabled: options.enabled ?? true, healthStatus: options.healthStatus ?? "ok",
      config: {
        sourceTemplateKey: "1password", connectionMethodKey: "service-account", url: "https://my.1password.com/",
        methodConfig: { serverUrl: "https://my.1password.com/" },
      },
    }).returning();
    if (options.installed !== false) {
      await db.insert(toolConnectionInstalls).values({
        companyId: f.companyId, connectionId: connection.id, targetType: "agent", targetId: f.agentId,
      });
    }
    const [grant] = await db.insert(connectionGrants).values({
      companyId: f.companyId, connectionId: connection.id, kind: grantKind, isDefault: grantKind === "organization", status: options.grantStatus ?? "active",
      ...(grantKind === "user" ? { subjectUserId: f.responsibleUserId } : {}),
      ...(grantKind === "agent" ? { subjectAgentId: f.agentId } : {}),
    }).returning();
    const catalog = await db.insert(toolCatalogEntries).values(["onepassword_list_vaults", "onepassword_list_items"].map(toolName => {
      const tool = ONEPASSWORD_TOOLS.find(tool => tool.name === toolName)!;
      return {
        ...tool, companyId: f.companyId, applicationId: application.id, connectionId: connection.id, toolName,
        entryKind: "tool" as const, status: "active" as const, riskLevel: "read" as const, isReadOnly: true,
        versionHash: descriptorHash(tool, "read"), schemaHash: stableHash(tool.inputSchema),
      };
    })).returning();
    return { ...connection, catalog, grant };
  }

  it("reports ready and lists both installed organization-granted connections", async () => {
    const f = await fixture();
    const operations = await addOnePasswordConnection(f, "1Password Operations");
    const engineering = await addOnePasswordConnection(f, "1Password Engineering");
    const item = await f.search();
    expect(item).toMatchObject({
      service: "1password",
      state: "ready",
      connectionId: engineering.id,
      reason: "Connection is installed and usable by this agent",
    });
    expect(item.usableConnections).toEqual([
      { connectionId: engineering.id, name: "1Password Engineering" },
      { connectionId: operations.id, name: "1Password Operations" },
    ]);
    // The chosen connectionId stays stable across repeated searches.
    expect((await f.search()).connectionId).toBe(engineering.id);
  });

  it("breaks name ties by connection id", async () => {
    const f = await fixture();
    const a = await addOnePasswordConnection(f, "Shared");
    const b = await addOnePasswordConnection(f, "Shared");
    const ids = [a.id, b.id].sort();
    expect(await f.search()).toMatchObject({
      state: "ready", connectionId: ids[0], usableConnections: ids.map(connectionId => ({ connectionId, name: "Shared" })),
    });
  });

  it("keeps a single organization-granted connection ready without usableConnections", async () => {
    const f = await fixture();
    const connection = await addOnePasswordConnection(f, "1Password Single");
    const item = await f.search();
    expect(item).toMatchObject({
      service: "1password",
      state: "ready",
      connectionId: connection.id,
      reason: "Connection is installed and usable by this agent",
    });
    expect(item.usableConnections).toBeUndefined();
  });

  it("counts only the usable connection when the other organization grant needs reauthorization", async () => {
    const f = await fixture();
    const usable = await addOnePasswordConnection(f, "1Password Usable");
    await addOnePasswordConnection(f, "1Password Renew", {
      grantStatus: "needs_reauthorization", connectionStatus: "draft", enabled: false,
    });
    const item = await f.search();
    expect(item).toMatchObject({
      service: "1password",
      state: "ready",
      connectionId: usable.id,
      reason: "Connection is installed and usable by this agent",
    });
    expect(item.usableConnections).toBeUndefined();
  });

  it("counts only the installed connection when the other organization-granted connection is not installed", async () => {
    const f = await fixture();
    const installed = await addOnePasswordConnection(f, "1Password Installed");
    await addOnePasswordConnection(f, "1Password Not installed", { installed: false });
    const item = await f.search();
    expect(item).toMatchObject({
      service: "1password",
      state: "ready",
      connectionId: installed.id,
      reason: "Connection is installed and usable by this agent",
    });
    expect(item.usableConnections).toBeUndefined();
  });

  it("leaves two organization-granted connections that are not installed as before", async () => {
    const f = await fixture();
    await addOnePasswordConnection(f, "1Password Uninstalled A", { installed: false });
    await addOnePasswordConnection(f, "1Password Uninstalled B", { installed: false });
    const item = await f.search();
    expect(item).toMatchObject({
      service: "1password",
      state: "needs_user_action",
      connectionId: null,
      reason: "Review identity and access for this agent",
    });
    expect(item.usableConnections).toBeUndefined();
  });

  it("leaves none ready when one organization grant needs reauthorization and the other connection is not installed", async () => {
    const f = await fixture();
    await addOnePasswordConnection(f, "1Password Renew", {
      grantStatus: "needs_reauthorization", connectionStatus: "draft", enabled: false,
    });
    await addOnePasswordConnection(f, "1Password Uninstalled", { installed: false });
    const item = await f.search();
    expect(item).toMatchObject({ service: "1password", state: "needs_user_action", connectionId: null });
    expect(item.usableConnections).toBeUndefined();
  });

  async function runTools(f: Awaited<ReturnType<typeof fixture>>, catalogEntryIds: string[]) {
    const gateway = createToolGatewayService(db);
    const binding = { companyId: f.companyId, agentId: f.agentId, runId: f.runId, issueId: f.issueId };
    const session = await gateway.createSession(binding);
    return gateway.resolveRunTools({ ...binding, sessionToken: session.token, catalogEntryIds });
  }

  it("omits grants outside the runtime identity and the responsible user's audience", async () => {
    const f = await fixture();
    const working = await addOnePasswordConnection(f, "Working");
    const other = await addOnePasswordConnection(f, "Other audience");
    const nonDefault = await addOnePasswordConnection(f, "Not the default grant");
    await db.update(connectionGrants).set({ isDefault: false }).where(eq(connectionGrants.id, nonDefault.grant.id));
    await db.insert(connectionGrantMembers).values({
      companyId: f.companyId, grantId: other.grant.id, subjectType: "user", subjectId: randomUUID(),
    });
    const tools = await runTools(f, [working, other, nonDefault].flatMap(c => c.catalog.map(tool => tool.id)));
    expect(tools.map(tool => tool.connectionId)).toEqual([working.id, working.id]);
    const item = await f.search();
    expect(item).toMatchObject({ state: "ready", connectionId: working.id });
    expect(item.usableConnections).toBeUndefined();
  });

  it.each([{ healthStatus: "error" }, { enabled: false }] as const)(
    "reports just the working connection the gateway offers beside %j", async (options) => {
      const f = await fixture();
      const working = await addOnePasswordConnection(f, "Working");
      await addOnePasswordConnection(f, "Broken", options);
      const tools = await runTools(f, working.catalog.map(tool => tool.id));
      expect(tools.filter(tool => tool.connectionId === working.id).map(tool => tool.upstreamToolName).sort())
        .toEqual(["onepassword_list_items", "onepassword_list_vaults"]);
      const item = await f.search();
      expect(item).toMatchObject({ state: "ready", connectionId: working.id });
      expect(item.usableConnections).toBeUndefined();
    },
  );

  it("summarizes both allowed and approval-only tools beyond the first connection", async () => {
    const f = await fixture();
    const first = await addOnePasswordConnection(f, "A");
    const second = await addOnePasswordConnection(f, "B");
    await db.insert(toolPolicies).values([
      { companyId: f.companyId, name: "Off", policyType: "block", selectors: { connectionId: first.id }, priority: 100 },
      { companyId: f.companyId, name: "Ask", policyType: "require_approval",
        selectors: { connectionId: second.id, catalogEntryId: second.catalog[1]!.id }, priority: 100 },
    ]);
    const item = await f.search();
    expect(item.methods[0].management).toMatchObject({ canUse: true, requiresApproval: true });
    expect(item.connectionId).toBe(first.id);
  });

  it("keeps a dedicated agent grant ahead of organization grants", async () => {
    const f = await fixture();
    await addOnePasswordConnection(f, "1Password Organization");
    const dedicated = await addOnePasswordConnection(f, "1Password Dedicated", { grantKind: "agent" });
    const item = await f.search();
    expect(item).toMatchObject({
      service: "1password",
      state: "ready",
      connectionId: dedicated.id,
      reason: "Connection is installed and usable by this agent",
    });
    expect(item.usableConnections).toBeUndefined();
  });

  it("keeps the personal grant tier's single-grant rule", async () => {
    const f = await fixture();
    await addOnePasswordConnection(f, "1Password Personal A", { grantKind: "user" });
    await addOnePasswordConnection(f, "1Password Personal B", { grantKind: "user" });
    const item = await f.search();
    expect(item).toMatchObject({
      service: "1password",
      state: "needs_user_action",
      connectionId: null,
      reason: "Review identity and access for this agent",
    });
    expect(item.usableConnections).toBeUndefined();
  });

  async function vaultsOnly() {
    const f = await fixture();
    const a = await addOnePasswordConnection(f, "A");
    const b = await addOnePasswordConnection(f, "B");
    await db.update(toolProfiles).set({ defaultAction: "deny" }).where(eq(toolProfiles.id, f.profile.id));
    await db.insert(toolProfileEntries).values([a, b].map(connection => ({
      companyId: f.companyId, profileId: f.profile.id, selectorType: "catalog_entry" as const,
      catalogEntryId: connection.catalog[0]!.id, effect: "include" as const,
    })));
    return { ...f, a, b };
  }

  it("never reports an unscoped request ready when neither connection allows the requested tool", async () => {
    const f = await vaultsOnly();
    expect(await f.call("connection_request", { service: "1password", toolNames: ["onepassword_list_items"] }))
      .toMatchObject({ state: "needs_user_action", interactionId: expect.any(String) });
  });

  it("returns the selected connection when it already allows all requested tools", async () => {
    const f = await vaultsOnly();
    expect(await f.call("connection_request", {
      service: "1password", connectionId: f.b.id, toolNames: ["onepassword_list_vaults"],
    })).toMatchObject({ state: "ready", connectionId: f.b.id, interactionId: null });
  });

  it("does not report a blocked tool ready or substitute the other connection", async () => {
    const f = await fixture();
    await addOnePasswordConnection(f, "A");
    const b = await addOnePasswordConnection(f, "B");
    await db.insert(toolPolicies).values({
      companyId: f.companyId, name: "Off", policyType: "block", priority: 100,
      selectors: { connectionId: b.id, catalogEntryId: b.catalog[1]!.id },
    });
    const card = await f.call("connection_request", {
      service: "1password", connectionId: b.id, toolNames: ["onepassword_list_items"],
    });
    expect(card.state).toBe("needs_user_action");
    expect((await f.snapshot()).connectionInteractions).toMatchObject([
      { id: card.interactionId, payload: { accessRequest: { connectionId: b.id } } },
    ]);
  });

  it("does not use a second uninstalled connection to skip the requested tool check", async () => {
    const f = await vaultsOnly();
    await db.delete(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, f.b.id));
    expect(await f.call("connection_request", { service: "1password", toolNames: ["onepassword_list_items"] }))
      .toMatchObject({ state: "needs_user_action", interactionId: expect.any(String) });
  });

  it("keeps the card, acceptance and wake on the requested connection", async () => {
    const f = await vaultsOnly();
    const { interactionId, state } = await f.call("connection_request", {
      service: "1password", connectionId: f.b.id, toolNames: ["onepassword_list_vaults", "onepassword_list_items"],
    });
    expect(state).toBe("needs_user_action");
    expect((await f.snapshot()).connectionInteractions).toMatchObject([
      { id: interactionId, payload: { accessRequest: { connectionId: f.b.id } } },
    ]);
    const user = f.responsibleUserId!;
    const cookie = await server.humanSession(user);
    const complete = (connectionId: string) => fetch(server.apiUrl + `/api/connection-intents/${interactionId}/complete`, {
      method: "POST", headers: { cookie, origin: server.apiUrl, "Content-Type": "application/json" },
      body: JSON.stringify({ connectionId }),
    });
    expect((await complete(f.b.id)).status).toBe(403);
    await accessService(db).ensureRoleDefaultGrants(f.companyId, user, "operator", user);
    expect((await complete(f.a.id)).status).toBe(409);
    const response = await complete(f.b.id);
    const card = await response.json();
    expect(response.status, card.error).toBe(200);
    expect(card).toMatchObject({ status: "accepted", result: { outcome: "connected", connectionId: f.b.id } });
    expect((await f.snapshot()).connectionIntentDeliveries).toMatchObject([{ interactionId, deliveredAt: expect.any(Date) }]);
    const wakes = await db.select().from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.idempotencyKey, `connection-intent:${interactionId}:accepted`));
    expect(wakes).toMatchObject([{ agentId: f.agentId, companyId: f.companyId }]);
  });
});
