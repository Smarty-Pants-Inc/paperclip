import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  agents,
  companies,
  companyMemberships,
  createDb,
  toolCatalogEntries,
  toolConnectionInstalls,
  toolPolicies,
  toolProfileBindings,
  toolProfileEntries,
  toolProfiles,
} from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { errorHandler } from "../middleware/index.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A custom remote MCP server (no gallery template) publishes a recorded catalog
// with read, write and destructive tools. The product's real OAuth callback route
// must complete the draft connection without granting write or destructive tools
// to the installed agent before a board user finishes the connection.
const TOOLS = [
  { name: "list_records", description: "List records", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } },
  { name: "update_record", description: "Update a record", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: false } },
  { name: "delete_record", description: "Delete a record", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: false, destructiveHint: true } },
];

describe("custom remote MCP OAuth completion keeps write and destructive tools off", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let keyDir: string;
  let provider: ReturnType<typeof createServer>;
  let origin: string;
  let issuedCodeCount = 0;

  beforeAll(async () => {
    keyDir = await mkdtemp(join(tmpdir(), "oauth-custom-mcp-read-only-"));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(keyDir, "key"));
    vi.stubEnv("PAPERCLIP_PUBLIC_URL", "http://127.0.0.1:3100");
    vi.stubEnv("PAPERCLIP_TOOL_OAUTH_CLIENT_ID", "");
    vi.stubEnv("PAPERCLIP_TOOL_OAUTH_CLIENT_SECRET", "");
    database = await startEmbeddedPostgresTestDatabase("oauth-custom-mcp-read-only-");
    db = createDb(database.connectionString);

    provider = createServer(async (req, res) => {
      let body = "";
      for await (const chunk of req) body += chunk;
      const url = new URL(req.url!, origin);
      const path = url.pathname;
      const json = (value: unknown, status = 200) => {
        res.writeHead(status, { "content-type": "application/json" });
        res.end(JSON.stringify(value));
      };
      if (path.startsWith("/.well-known/oauth-protected-resource")) {
        return json({ resource: `${origin}/mcp`, authorization_servers: [origin] });
      }
      if (path === "/.well-known/oauth-authorization-server") {
        return json({
          issuer: origin,
          authorization_endpoint: `${origin}/authorize`,
          token_endpoint: `${origin}/token`,
          registration_endpoint: `${origin}/register`,
          code_challenge_methods_supported: ["S256"],
          token_endpoint_auth_methods_supported: ["none"],
          scopes_supported: ["mcp:read", "mcp:write", "offline_access"],
          grant_types_supported: ["authorization_code", "refresh_token"],
        });
      }
      if (path === "/register") {
        const requested = JSON.parse(body) as Record<string, unknown>;
        return json({
          ...requested,
          client_id: "fixture-client",
          grant_types: requested.grant_types,
          response_types: requested.response_types,
          token_endpoint_auth_method: "none",
        });
      }
      if (path === "/token") {
        issuedCodeCount += 1;
        return json({
          access_token: `fixture-access-${issuedCodeCount}`,
          refresh_token: `fixture-refresh-${issuedCodeCount}`,
          expires_in: 3600,
          token_type: "Bearer",
          scope: "mcp:read mcp:write",
        });
      }
      if (path === "/mcp") {
        if (!req.headers.authorization?.startsWith("Bearer fixture-access-")) {
          res.setHeader("www-authenticate", `Bearer resource_metadata="${origin}/.well-known/oauth-protected-resource/mcp"`);
          return json({}, 401);
        }
        const rpc = JSON.parse(body) as { id?: unknown; method?: string };
        if (rpc.method === "notifications/initialized") {
          res.writeHead(202).end();
          return;
        }
        if (rpc.method === "initialize") {
          return json({ jsonrpc: "2.0", id: rpc.id, result: { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "recorded-mcp", version: "1" } } });
        }
        return json({ jsonrpc: "2.0", id: rpc.id ?? "recorded-catalog", result: { tools: TOOLS } });
      }
      json({}, 404);
    });
    await new Promise<void>((resolve) => provider.listen(0, "127.0.0.1", resolve));
    origin = `http://127.0.0.1:${(provider.address() as AddressInfo).port}`;
  }, 90_000);

  afterAll(async () => {
    await new Promise<void>((resolve) => provider?.close(() => resolve()));
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (keyDir) await rm(keyDir, { recursive: true, force: true });
  });

  beforeEach(() => {
    issuedCodeCount = 0;
  });

  async function fixture(options: { install?: boolean } = {}) {
    const userId = `board-${randomUUID()}`;
    const [company] = await db.insert(companies).values({
      name: `Custom MCP OAuth ${randomUUID()}`,
      issuePrefix: `CM${randomUUID().slice(0, 5).toUpperCase()}`,
    }).returning();
    await db.insert(companyMemberships).values({
      companyId: company.id,
      principalType: "user",
      principalId: userId,
      status: "active",
      membershipRole: "admin",
    });
    const [agent] = await db.insert(agents).values({
      companyId: company.id,
      name: "Installed agent",
      role: "engineer",
      status: "active",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
    }).returning();
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = {
        type: "board",
        userId,
        userName: "Board User",
        userEmail: null,
        isInstanceAdmin: true,
        source: "local_implicit",
      };
      next();
    });
    app.use("/api", toolAccessRoutes(db, { deploymentMode: "local_trusted", deploymentExposure: "private", paperclipCloudConnector: null }));
    app.use(errorHandler);
    const started = await request(app)
      .post(`/api/companies/${company.id}/tools/apps/connect`)
      .send({ link: `${origin}/mcp`, name: "Custom recorded MCP" })
      .expect(201);
    const connectionId = started.body.connectionId as string;
    const startUrl = started.body.auth.startUrl as string;
    expect(startUrl).toBeTruthy();
    const install = options.install !== false;
    if (install) {
      const installs = await request(app)
        .put(`/api/tool-connections/${connectionId}/installs`)
        .send({ installs: [{ targetType: "agent", targetId: agent!.id }] })
        .expect(200);
      expect(installs.body.installs).toEqual([
        expect.objectContaining({ targetType: "agent", targetId: agent!.id }),
      ]);
      const profileBeforeSignIn = await profileFor();
      expect(profileBeforeSignIn).toMatchObject({ defaultAction: "deny" });
      expect(await db.select().from(toolProfileEntries).where(eq(toolProfileEntries.profileId, profileBeforeSignIn!.id))).toEqual([]);
      expect(await db.select().from(toolProfileBindings).where(eq(toolProfileBindings.profileId, profileBeforeSignIn!.id))).toEqual([
        expect.objectContaining({ targetType: "agent", targetId: agent!.id }),
      ]);
      expect(await db.select().from(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, connectionId))).toEqual([
        expect.objectContaining({ targetType: "agent", targetId: agent!.id }),
      ]);
    }
    async function profileFor() {
      const [profile] = await db.select().from(toolProfiles).where(and(
        eq(toolProfiles.companyId, company.id),
        eq(toolProfiles.profileKey, `app:${connectionId}`),
      ));
      return profile;
    }

    const signIn = async (authorizationUrl: string) => {
      const state = new URL(authorizationUrl).searchParams.get("state")!;
      return request(app)
        .get("/api/tools/oauth/callback")
        .query({ state, code: `fixture-code-${issuedCodeCount + 1}` })
        .expect(200);
    };
    const profileToolNames = async () => {
      const profile = await profileFor();
      if (!profile) return [];
      return (await db
        .select({ toolName: toolCatalogEntries.toolName })
        .from(toolProfileEntries)
        .innerJoin(toolCatalogEntries, eq(toolCatalogEntries.id, toolProfileEntries.catalogEntryId))
        .where(eq(toolProfileEntries.profileId, profile.id)))
        .map((row) => row.toolName)
        .sort();
    };
    return { company, userId, agent: agent!, app, connectionId, profileFor, startUrl, signIn, profileToolNames };
  }

  it("includes only read tools after OAuth sign-in on a connection installed to one agent; board finish keeps its explicit choice and a re-sign-in changes nothing", async () => {
    const f = await fixture();
    const completed = await f.signIn(f.startUrl);
    expect(completed.body.connection).toMatchObject({ status: "active", enabled: true });
    expect(completed.body.catalog.map((entry: { toolName: string }) => entry.toolName).sort()).toEqual([
      "delete_record",
      "list_records",
      "update_record",
    ]);

    expect(await f.profileToolNames()).toEqual(["list_records"]);

    const catalog = completed.body.catalog as Array<{ id: string; toolName: string; riskLevel: string }>;
    const read = catalog.find((entry) => entry.toolName === "list_records")!;
    const write = catalog.find((entry) => entry.toolName === "update_record")!;
    const destructive = catalog.find((entry) => entry.toolName === "delete_record")!;
    expect([read.riskLevel, write.riskLevel, destructive.riskLevel]).toEqual(["read", "write", "destructive"]);

    const policy = toolAccessPolicyService(db);
    const decide = (entry: { id: string; toolName: string }) => policy.decide({
      companyId: f.company.id,
      actor: { actorType: "agent", actorId: f.agent.id, agentId: f.agent.id },
      request: { connectionId: f.connectionId, catalogEntryId: entry.id, toolName: entry.toolName, arguments: {} },
    });
    await expect(decide(read)).resolves.toMatchObject({ allowed: true, reasonCode: "allow_profile" });
    await expect(decide(write)).resolves.toMatchObject({ allowed: false });
    await expect(decide(destructive)).resolves.toMatchObject({ allowed: false });
    expect(await db.select().from(toolPolicies).where(and(
      eq(toolPolicies.companyId, f.company.id),
      eq(toolPolicies.enabled, true),
    ))).toEqual([]);

    const finish = await request(f.app)
      .post(`/api/companies/${f.company.id}/tools/apps/${f.connectionId}/finish`)
      .send({
        enabledCatalogEntryIds: [read.id, write.id],
        askFirstCatalogEntryIds: [write.id],
        access: { agentIds: [f.agent.id] },
      })
      .expect(200);
    expect(finish.body.profileEntries.map((entry: { catalogEntryId: string }) => entry.catalogEntryId).sort()).toEqual([read.id, write.id].sort());
    expect(finish.body.policies).toEqual([
      expect.objectContaining({ policyType: "require_approval" }),
    ]);
    expect(await f.profileToolNames()).toEqual(["list_records", "update_record"]);
    await expect(decide(write)).resolves.toMatchObject({ allowed: false, decision: "require_approval" });
    await expect(decide(destructive)).resolves.toMatchObject({ allowed: false });

    const restart = await request(f.app)
      .post(`/api/tools/oauth/${f.connectionId}/start`)
      .send({})
      .expect(200);
    const restartUrl = restart.body.authorizationUrl as string;
    expect(restartUrl).toBeTruthy();
    await f.signIn(restartUrl);

    expect(await f.profileToolNames()).toEqual(["list_records", "update_record"]);
    await expect(decide(read)).resolves.toMatchObject({ allowed: true, reasonCode: "allow_profile" });
    await expect(decide(write)).resolves.toMatchObject({ allowed: false, decision: "require_approval" });
    await expect(decide(destructive)).resolves.toMatchObject({ allowed: false });
  });

  it("includes only read tools after OAuth sign-in on a custom remote MCP connection with no install", async () => {
    const f = await fixture({ install: false });
    await f.signIn(f.startUrl);

    expect(await f.profileToolNames()).toEqual(["list_records"]);
    const profile = await f.profileFor();
    expect(profile).toMatchObject({ defaultAction: "deny" });
    expect(await db.select().from(toolProfileBindings).where(eq(toolProfileBindings.profileId, profile!.id))).toEqual([
      expect.objectContaining({ targetType: "company", targetId: f.company.id }),
    ]);
  });
});
