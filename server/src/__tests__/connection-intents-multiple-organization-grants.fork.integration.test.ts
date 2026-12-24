import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  authUsers,
  companies,
  companyMemberships,
  connectionGrants,
  createDb,
  heartbeatRuns,
  issues,
  toolApplications,
  toolCatalogEntries,
  toolConnectionInstalls,
  toolConnections,
  toolProfileBindings,
  toolProfiles,
} from "@paperclipai/db";
import { createRuntimeToolsToken } from "../runtime-tools-token.js";
import { runtimeConnectionIntentRoutes } from "../routes/connection-intents.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

describeEmbeddedPostgres("connections_search with several organization-granted 1Password connections", () => {
  let db!: ReturnType<typeof createDb>;
  let cleanup: (() => Promise<void>) | undefined;
  let app!: express.Express;
  let previousJwtSecret: string | undefined;

  beforeAll(async () => {
    previousJwtSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    const tempDb = await startEmbeddedPostgresTestDatabase("paperclip-connection-intents-org-grants-");
    cleanup = tempDb.cleanup;
    db = createDb(tempDb.connectionString);
    app = express();
    app.use(express.json());
    app.use(runtimeConnectionIntentRoutes(db));
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await cleanup?.();
    if (previousJwtSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = previousJwtSecret;
  });

  async function fixture() {
    const [company] = await db.insert(companies).values({
      name: "1Password organization connections", issuePrefix: `OP${randomUUID().slice(0, 6)}`,
    }).returning();
    const userId = randomUUID();
    await db.insert(authUsers).values({
      id: userId, name: "Responsible user", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date(),
    });
    await db.insert(companyMemberships).values({
      companyId: company.id, principalType: "user", principalId: userId, status: "active", membershipRole: "member",
    });
    const [agent] = await db.insert(agents).values({
      companyId: company.id, name: "Vault agent", role: "engineer", status: "active",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
    }).returning();
    const [issue] = await db.insert(issues).values({
      companyId: company.id, title: "Read a vault item", status: "in_progress", priority: "medium", assigneeAgentId: agent.id,
    }).returning();
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: company.id, agentId: agent.id, issueId: issue.id, scopeKind: "issue", invocationSource: "on_demand",
      status: "running", responsibleUserId: userId, contextSnapshot: { issueId: issue.id },
    }).returning();
    const [profile] = await db.insert(toolProfiles).values({
      companyId: company.id, profileKey: randomUUID(), name: "1Password allowed tools", defaultAction: "allow", status: "active",
    }).returning();
    await db.insert(toolProfileBindings).values({
      companyId: company.id, profileId: profile.id, targetType: "agent", targetId: agent.id,
    });
    const token = createRuntimeToolsToken({
      companyId: company.id, agentId: agent.id, runId: run.id, responsibleUserId: userId,
    })!.token;
    const search = async (query: string) => {
      const response = await request(app).post("/mcp/runtime-tools")
        .set("Authorization", `Bearer ${token}`)
        .send({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: "connections_search", arguments: { query } } })
        .expect(200);
      expect(response.body.error).toBeUndefined();
      const result = response.body.result.structuredContent as {
        results: Array<{ service: string; state: string; connectionId: string | null; usableConnections?: Array<{ connectionId: string; name: string }> }>;
      };
      const item = result.results.find(resultItem => resultItem.service === "1password");
      expect(item, JSON.stringify(result)).toBeDefined();
      return item!;
    };
    return { company, userId, agent, issue, run, token, search };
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
      companyId: f.company.id, applicationKey: randomUUID(), name: `${name} app`, type: "rest_api",
      metadata: { sourceTemplateKey: "1password" },
    }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId: f.company.id, applicationId: application.id, uid: randomUUID(), name,
      transport: "rest_api", authKind: "api_key", credentialPolicy: "shared",
      status: options.connectionStatus ?? "active", enabled: options.enabled ?? true, healthStatus: options.healthStatus ?? "ok",
      config: {
        sourceTemplateKey: "1password", connectionMethodKey: "service-account", url: "https://my.1password.com/",
        methodConfig: { serverUrl: "https://my.1password.com/" },
      },
    }).returning();
    if (options.installed !== false) {
      await db.insert(toolConnectionInstalls).values({
        companyId: f.company.id, connectionId: connection.id, targetType: "agent", targetId: f.agent.id,
      });
    }
    await db.insert(connectionGrants).values({
      companyId: f.company.id, connectionId: connection.id, kind: grantKind, status: options.grantStatus ?? "active",
      ...(grantKind === "user" ? { subjectUserId: f.userId } : {}),
      ...(grantKind === "agent" ? { subjectAgentId: f.agent.id } : {}),
    });
    await db.insert(toolCatalogEntries).values(["onepassword_list_vaults", "onepassword_list_items"].map((toolName, index) => ({
      companyId: f.company.id, connectionId: connection.id, name: toolName, toolName,
      entryKind: "tool" as const, status: "active" as const, riskLevel: "read" as const, versionHash: `fixture-v${index + 1}`,
    })));
    return connection;
  }

  it("reports ready and lists both installed organization-granted connections", async () => {
    const f = await fixture();
    const operations = await addOnePasswordConnection(f, "1Password Operations");
    const engineering = await addOnePasswordConnection(f, "1Password Engineering");
    const item = await f.search("1password");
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
    expect((await f.search("1password")).connectionId).toBe(engineering.id);
  });

  it("keeps a single organization-granted connection ready without usableConnections", async () => {
    const f = await fixture();
    const connection = await addOnePasswordConnection(f, "1Password Single");
    const item = await f.search("1password");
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
    const item = await f.search("1password");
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
    const item = await f.search("1password");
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
    const item = await f.search("1password");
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
    const item = await f.search("1password");
    expect(item).toMatchObject({ service: "1password", state: "needs_user_action", connectionId: null });
    expect(item.usableConnections).toBeUndefined();
  });

  it("keeps two active organization grants not ready when one granted connection is not usable", async () => {
    const f = await fixture();
    await addOnePasswordConnection(f, "1Password Healthy");
    await addOnePasswordConnection(f, "1Password Failing", { healthStatus: "error" });
    const item = await f.search("1password");
    expect(item).toMatchObject({
      service: "1password",
      state: "needs_user_action",
      connectionId: null,
      reason: "Connection needs attention",
    });
    expect(item.usableConnections).toBeUndefined();
  });

  it("keeps a dedicated agent grant ahead of organization grants", async () => {
    const f = await fixture();
    await addOnePasswordConnection(f, "1Password Organization");
    const dedicated = await addOnePasswordConnection(f, "1Password Dedicated", { grantKind: "agent" });
    const item = await f.search("1password");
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
    const item = await f.search("1password");
    expect(item).toMatchObject({
      service: "1password",
      state: "needs_user_action",
      connectionId: null,
      reason: "Review identity and access for this agent",
    });
    expect(item.usableConnections).toBeUndefined();
  });
});
