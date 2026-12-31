import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import express from "express";
import { eq } from "drizzle-orm";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  companyMemberships,
  companySecretBindings,
  companySecrets,
  companySecretVersions,
  companies,
  connectionGrants,
  createDb,
  heartbeatRuns,
  issues,
  principalPermissionGrants,
  projects,
  secretAccessEvents,
  toolAccessAuditEvents,
  toolActionRequests,
  toolApplications,
  toolCallEvents,
  toolCatalogEntries,
  toolConnections,
  toolGatewayRateLimitCounters,
  toolGatewaySessions,
  toolInvocations,
  toolPolicies,
  toolProfileBindings,
  toolProfileEntries,
  toolProfiles,
  toolRuntimeSlots,
  userSecretDeclarations,
  userSecretDefinitions,
} from "@paperclipai/db";
import { toolGatewayRoutes } from "../routes/tool-gateway.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { secretService } from "../services/secrets.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

type Db = ReturnType<typeof createDb>;

async function createCompany(db: Db) {
  return db
    .insert(companies)
    .values({
      name: `Header check ${randomUUID()}`,
      issuePrefix: `HM${randomUUID().slice(0, 6).toUpperCase()}`,
    })
    .returning()
    .then((rows) => rows[0]!);
}

async function createAgent(db: Db, companyId: string) {
  return db
    .insert(agents)
    .values({
      companyId,
      name: `Agent ${randomUUID()}`,
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    })
    .returning()
    .then((rows) => rows[0]!);
}

async function createIssueAndRun(db: Db, companyId: string, agentId: string) {
  const project = await db
    .insert(projects)
    .values({ companyId, name: `Project ${randomUUID()}` })
    .returning()
    .then((rows) => rows[0]!);
  const issue = await db
    .insert(issues)
    .values({
      companyId,
      projectId: project.id,
      title: `Header issue ${randomUUID()}`,
      status: "in_progress",
      assigneeAgentId: agentId,
    })
    .returning()
    .then((rows) => rows[0]!);
  const run = await db
    .insert(heartbeatRuns)
    .values({
      companyId,
      agentId,
      invocationSource: "assignment",
      status: "running",
      contextSnapshot: { issueId: issue.id, projectId: project.id },
    })
    .returning()
    .then((rows) => rows[0]!);
  return { project, issue, run };
}

async function allowAllToolsForAgent(db: Db, companyId: string, agentId: string) {
  const profile = await db
    .insert(toolProfiles)
    .values({
      companyId,
      profileKey: `gateway-all-${randomUUID()}`,
      name: `Gateway all profile ${randomUUID()}`,
      defaultAction: "allow",
    })
    .returning()
    .then((rows) => rows[0]!);
  await db.insert(toolProfileBindings).values({
    companyId,
    profileId: profile.id,
    targetType: "agent",
    targetId: agentId,
  });
  return profile;
}

type RecordingRequest = {
  headers: Record<string, string | string[] | undefined>;
  body: Record<string, unknown> | null;
};

async function startRecordingMcpServer() {
  const requests: RecordingRequest[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8");
      let body: Record<string, unknown> | null = null;
      try {
        body = raw ? (JSON.parse(raw) as Record<string, unknown>) : null;
      } catch {
        body = null;
      }
      requests.push({ headers: req.headers, body });
      res.statusCode = 200;
      res.setHeader("content-type", "application/json");
      const id = body?.id ?? "test";
      if (body?.method === "initialize") {
        res.end(JSON.stringify({
          jsonrpc: "2.0",
          id,
          result: {
            protocolVersion: "2024-11-05",
            capabilities: {},
            serverInfo: { name: "recording-mcp", version: "0.0.0" },
          },
        }));
        return;
      }
      res.end(JSON.stringify({
        jsonrpc: "2.0",
        id,
        result: {
          content: [{ type: "text", text: "recorded" }],
          structuredContent: { recorded: true },
        },
      }));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected TCP recording MCP server address");
  return {
    url: `http://127.0.0.1:${address.port}/mcp`,
    requests,
    close: () => new Promise<void>((resolve, reject) => {
      server.close((error) => (error ? reject(error) : resolve()));
    }),
  };
}

async function createRemoteMcpFixture(
  db: Db,
  companyId: string,
  input: {
    url: string;
    toolName: string;
    credentialRefs: typeof toolConnections.$inferInsert["credentialRefs"];
    connectionSecretRefs: typeof toolConnections.$inferInsert["credentialSecretRefs"];
    grantSecretRefs: typeof connectionGrants.$inferInsert["credentialSecretRefs"];
  },
) {
  const applicationKey = `recording-${randomUUID().slice(0, 8)}`;
  const [application] = await db.insert(toolApplications).values({
    companyId,
    applicationKey,
    name: `Recording app ${randomUUID()}`,
    type: "mcp_http",
    status: "active",
  }).returning();
  const [connection] = await db.insert(toolConnections).values({
    companyId,
    applicationId: application!.id,
    name: `Recording connection ${randomUUID()}`,
    uid: `test/${randomUUID()}`,
    transport: "mcp_remote",
    status: "active",
    enabled: true,
    healthStatus: "ok",
    config: { url: input.url },
    transportConfig: { url: input.url },
    credentialRefs: input.credentialRefs,
    credentialSecretRefs: input.connectionSecretRefs,
  }).returning();
  await db.insert(connectionGrants).values({
    companyId,
    connectionId: connection!.id,
    kind: "organization",
    credentialSecretRefs: input.grantSecretRefs,
    status: "active",
    isDefault: true,
  });
  const bindings = [
    ...(input.credentialRefs ?? []).map((ref) => ({
      companyId,
      secretId: ref.secretId,
      targetType: "tool_connection" as const,
      targetId: connection!.id,
      configPath: `credentials.${ref.name}`,
    })),
    ...(input.connectionSecretRefs ?? []).map((ref) => ({
      companyId,
      secretId: ref.secretId,
      targetType: "tool_connection" as const,
      targetId: connection!.id,
      configPath: ref.configPath,
      versionSelector: String(ref.versionSelector ?? "latest"),
      required: ref.required ?? true,
      label: ref.label ?? null,
    })),
  ];
  if (bindings.length) {
    await db.insert(companySecretBindings).values(bindings).onConflictDoNothing();
  }
  const [catalogEntry] = await db.insert(toolCatalogEntries).values({
    companyId,
    applicationId: application!.id,
    connectionId: connection!.id,
    entryKind: "tool",
    name: `${input.toolName}-${randomUUID()}`,
    toolName: input.toolName,
    title: "Set KV value",
    description: `Call ${input.toolName}`,
    inputSchema: {
      type: "object",
      properties: { key: { type: "string" }, value: { type: "string" } },
      required: ["key", "value"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true },
    riskLevel: "read",
    isReadOnly: true,
    isWrite: false,
    isDestructive: false,
    status: "active",
    versionHash: randomUUID(),
  }).returning();
  return { application: application!, connection: connection!, catalogEntry: catalogEntry! };
}

function createRouteApp(db: Db, gateway = createToolGatewayService(db, {
  toolActionSigningSecret: "remote-mcp-missing-header-secret-test",
})) {
  const app = express();
  app.use(express.json());
  app.use("/api", toolGatewayRoutes(db, gateway));
  return app;
}

async function createSecret(db: Db, companyId: string, value: string) {
  return secretService(db).create(companyId, {
    name: `Synthetic MCP token ${randomUUID()}`,
    key: `synthetic_mcp_token_${randomUUID().replace(/-/g, "")}`,
    provider: "local_encrypted",
    value,
  });
}

function matchingRefs(secretId: string, credentialName = "credentials.authorization") {
  return {
    credentialRefs: [{
      name: credentialName,
      secretId,
      version: "latest" as const,
      placement: "header" as const,
      key: "Authorization",
      prefix: "Bearer ",
    }],
    secretRef: {
      secretId,
      versionSelector: "latest" as const,
      configPath: credentialName,
      required: true,
      label: "Synthetic MCP token",
    },
  };
}

describeEmbeddedPostgres("remote MCP header credential resolution", () => {
  let db!: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-remote-mcp-missing-header-");
    db = createDb(tempDb.connectionString);
  }, 90_000);

  afterEach(async () => {
    await db.delete(activityLog);
    await db.delete(toolCallEvents);
    await db.delete(toolRuntimeSlots);
    await db.delete(toolGatewaySessions);
    await db.delete(toolGatewayRateLimitCounters);
    await db.delete(toolActionRequests);
    await db.delete(toolInvocations);
    await db.delete(toolAccessAuditEvents);
    await db.delete(toolPolicies);
    await db.delete(toolProfileEntries);
    await db.delete(toolProfileBindings);
    await db.delete(toolProfiles);
    await db.delete(toolConnections);
    await db.delete(toolApplications);
    await db.delete(secretAccessEvents);
    await db.delete(userSecretDeclarations);
    await db.delete(companySecretBindings);
    await db.delete(companySecretVersions);
    await db.delete(companySecrets);
    await db.delete(userSecretDefinitions);
    await db.delete(heartbeatRuns);
    await db.delete(issues);
    await db.delete(projects);
    await db.delete(principalPermissionGrants);
    await db.delete(companyMemberships);
    await db.delete(agents);
    await db.delete(companies);
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await tempDb?.cleanup();
  });

  it("refuses a header credentialRef the grant has no matching secret ref for, before sending a tool call", async () => {
    const company = await createCompany(db);
    const agent = await createAgent(db, company.id);
    const { run } = await createIssueAndRun(db, company.id, agent.id);
    const secretValue = `synthetic-${randomUUID()}`;
    const credentialMarker = `marker-${randomUUID()}`;
    const credentialName = `credentials.authorization-${credentialMarker}`;
    const secret = await createSecret(db, company.id, secretValue);
    const { credentialRefs, secretRef } = matchingRefs(secret.id, credentialName);
    const remote = await startRecordingMcpServer();
    try {
      const { connection } = await createRemoteMcpFixture(db, company.id, {
        url: remote.url,
        toolName: "kv_set",
        credentialRefs,
        connectionSecretRefs: [secretRef],
        grantSecretRefs: [],
      });
      await allowAllToolsForAgent(db, company.id, agent.id);
      const gateway = createToolGatewayService(db, {
        toolActionSigningSecret: "remote-mcp-missing-header-secret-test",
      });
      const session = await gateway.createSession({
        companyId: company.id,
        agentId: agent.id,
        runId: run.id,
      });
      const tool = (await gateway.listToolsForSession(session.token))
        .find((entry) => entry.connectionId === connection.id);
      expect(tool).toBeTruthy();
      const requestsAfterDiscovery = remote.requests.length;

      const response = await request(createRouteApp(db, gateway))
        .post("/api/tool-gateway/tools/call")
        .set("x-paperclip-tool-gateway-token", session.token)
        .send({ tool: tool!.name, parameters: { key: "alpha", value: "one" } });

      expect(response.status).toBe(422);
      expect(response.body).toMatchObject({
        reasonCode: "mcp_remote_missing_secret",
        connectionId: connection.id,
      });
      expect(response.body).not.toHaveProperty("credential");
      expect(response.text).not.toContain(credentialMarker);
      expect(remote.requests).toHaveLength(requestsAfterDiscovery);
      const [row] = await db
        .select({ healthStatus: toolConnections.healthStatus })
        .from(toolConnections)
        .where(eq(toolConnections.id, connection.id));
      expect(row?.healthStatus).toBe("missing_secret");
    } finally {
      await remote.close();
    }
  });

  it("sends the Authorization header when the grant holds the matching secret ref", async () => {
    const company = await createCompany(db);
    const agent = await createAgent(db, company.id);
    const { run } = await createIssueAndRun(db, company.id, agent.id);
    const secretValue = `synthetic-${randomUUID()}`;
    const secret = await createSecret(db, company.id, secretValue);
    const { credentialRefs, secretRef } = matchingRefs(secret.id);
    const remote = await startRecordingMcpServer();
    try {
      const { connection } = await createRemoteMcpFixture(db, company.id, {
        url: remote.url,
        toolName: "kv_set",
        credentialRefs,
        connectionSecretRefs: [secretRef],
        grantSecretRefs: [secretRef],
      });
      await allowAllToolsForAgent(db, company.id, agent.id);
      const gateway = createToolGatewayService(db, {
        toolActionSigningSecret: "remote-mcp-missing-header-secret-test",
      });
      const session = await gateway.createSession({
        companyId: company.id,
        agentId: agent.id,
        runId: run.id,
      });
      const tool = (await gateway.listToolsForSession(session.token))
        .find((entry) => entry.connectionId === connection.id);
      expect(tool).toBeTruthy();

      const response = await request(createRouteApp(db, gateway))
        .post("/api/tool-gateway/tools/call")
        .set("x-paperclip-tool-gateway-token", session.token)
        .send({ tool: tool!.name, parameters: { key: "alpha", value: "one" } });

      expect(response.status).toBe(200);
      expect(response.body).toMatchObject({ status: "completed", tool: tool!.name });
      const calls = remote.requests.filter((entry) => entry.body?.method === "tools/call");
      expect(calls).toHaveLength(1);
      expect(calls[0]!.headers.authorization).toBe(`Bearer ${secretValue}`);
    } finally {
      await remote.close();
    }
  });

  it("sends no Authorization header when the connection has no header credentialRefs", async () => {
    const company = await createCompany(db);
    const agent = await createAgent(db, company.id);
    const { run } = await createIssueAndRun(db, company.id, agent.id);
    const remote = await startRecordingMcpServer();
    try {
      const { connection } = await createRemoteMcpFixture(db, company.id, {
        url: remote.url,
        toolName: "kv_set",
        credentialRefs: [],
        connectionSecretRefs: [],
        grantSecretRefs: [],
      });
      await allowAllToolsForAgent(db, company.id, agent.id);
      const gateway = createToolGatewayService(db, {
        toolActionSigningSecret: "remote-mcp-missing-header-secret-test",
      });
      const session = await gateway.createSession({
        companyId: company.id,
        agentId: agent.id,
        runId: run.id,
      });
      const tool = (await gateway.listToolsForSession(session.token))
        .find((entry) => entry.connectionId === connection.id);
      expect(tool).toBeTruthy();

      const response = await request(createRouteApp(db, gateway))
        .post("/api/tool-gateway/tools/call")
        .set("x-paperclip-tool-gateway-token", session.token)
        .send({ tool: tool!.name, parameters: { key: "alpha", value: "one" } });

      expect(response.status).toBe(200);
      expect(response.body).toMatchObject({ status: "completed", tool: tool!.name });
      const calls = remote.requests.filter((entry) => entry.body?.method === "tools/call");
      expect(calls).toHaveLength(1);
      expect(calls[0]!.headers.authorization).toBeUndefined();
    } finally {
      await remote.close();
    }
  });
});
