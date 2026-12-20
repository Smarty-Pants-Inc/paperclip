import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import express from "express";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  activityLog,
  agents,
  applyPendingMigrations,
  authUsers,
  closeRegisteredClients,
  companies,
  companyMemberships,
  companySecretBindings,
  companySecrets,
  companySecretVersions,
  createDb,
  heartbeatRuns,
  issueThreadInteractions,
  issues,
  principalPermissionGrants,
  projects,
  secretAccessEvents,
  toolAccessAuditEvents,
  toolActionRequests,
  toolApplications,
  toolCallEvents,
  toolCatalogEntries,
  toolConnectionInstalls,
  toolConnections,
  toolGatewaySessions,
  toolInvocations,
  toolMcpGateways,
  toolMcpGatewayTokens,
  toolOauthStates,
  toolProfileBindings,
  toolProfileEntries,
  toolProfiles,
  toolRuntimeSlots,
} from "@paperclipai/db";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { errorHandler } from "../middleware/index.js";
import { secretService } from "../services/secrets.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";

const externalTestDatabaseUrl = process.env.PAPERCLIP_TEST_DATABASE_URL?.trim();
const embeddedPostgresSupport = externalTestDatabaseUrl
  ? { supported: true }
  : await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

type Db = ReturnType<typeof createDb>;

type StubRequest = {
  method: string | null;
  headers: Record<string, string | string[] | undefined>;
};

async function startHeaderLoggingMcpStub() {
  const requests: StubRequest[] = [];
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.from(chunk));
    const raw = Buffer.concat(chunks).toString("utf8");
    let body: Record<string, unknown> | null = null;
    try {
      body = raw ? (JSON.parse(raw) as Record<string, unknown>) : null;
    } catch {
      body = null;
    }
    const method = typeof body?.method === "string" ? body.method : null;
    requests.push({ method, headers: req.headers });

    res.setHeader("content-type", "application/json");
    if (!body) {
      res.statusCode = 202;
      res.end();
      return;
    }
    if (body.id === undefined || method === "notifications/initialized") {
      res.statusCode = 202;
      res.end();
      return;
    }
    if (method === "tools/list") {
      res.end(JSON.stringify({
        jsonrpc: "2.0",
        id: body.id,
        result: {
          tools: [{
            name: "header_probe",
            title: "Header probe",
            description: "Reports whether the request carried an Authorization header.",
            inputSchema: { type: "object", properties: {}, additionalProperties: false },
            annotations: { readOnlyHint: true },
          }],
        },
      }));
      return;
    }
    if (method === "tools/call") {
      res.end(JSON.stringify({
        jsonrpc: "2.0",
        id: body.id,
        result: { content: [{ type: "text", text: "ok" }] },
      }));
      return;
    }
    if (method === "initialize") {
      res.end(JSON.stringify({
        jsonrpc: "2.0",
        id: body.id,
        result: {
          protocolVersion: "2025-11-25",
          capabilities: {},
          serverInfo: { name: "header-logging-stub", version: "0.0.0" },
        },
      }));
      return;
    }
    res.end(JSON.stringify({
      jsonrpc: "2.0",
      id: body.id,
      error: { code: -32601, message: "Method not found" },
    }));
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected TCP stub address");
  return {
    url: `http://127.0.0.1:${address.port}/mcp`,
    requests,
    close: () => new Promise<void>((resolve, reject) => {
      server.close((error) => (error ? reject(error) : resolve()));
    }),
  };
}

function createRouteApp(db: Db) {
  const app = express();
  app.use(express.json());
  app.use((req, _res, next) => {
    req.actor = {
      type: "board",
      userId: "board-user",
      userName: "Board User",
      userEmail: null,
      isInstanceAdmin: true,
      source: "local_implicit",
    };
    next();
  });
  app.use("/api", toolAccessRoutes(db));
  app.use(errorHandler);
  return app;
}

async function createCompany(db: Db) {
  const company = await db
    .insert(companies)
    .values({
      name: `Remote MCP header ${randomUUID()}`,
      issuePrefix: `MH${randomUUID().slice(0, 6).toUpperCase()}`,
    })
    .returning()
    .then((rows) => rows[0]!);
  await db.insert(companyMemberships).values({
    companyId: company.id,
    principalType: "user",
    principalId: "board-user",
    status: "active",
    membershipRole: "admin",
  });
  return company;
}

async function createAgent(db: Db, companyId: string) {
  return db
    .insert(agents)
    .values({
      companyId,
      name: `Agent ${randomUUID()}`,
      role: "engineer",
      status: "active",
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
      title: `Issue ${randomUUID()}`,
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

describeEmbeddedPostgres("remote MCP credential header controls", () => {
  let db!: Db;
  let tempDb: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    if (externalTestDatabaseUrl) {
      db = createDb(externalTestDatabaseUrl);
      await applyPendingMigrations(externalTestDatabaseUrl);
      return;
    }
    tempDb = await startEmbeddedPostgresTestDatabase("paperclip-remote-mcp-header-controls-");
    db = createDb(tempDb.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterEach(async () => {
    await db.delete(activityLog);
    await db.delete(toolCallEvents);
    await db.delete(toolRuntimeSlots);
    await db.delete(toolGatewaySessions);
    await db.delete(toolActionRequests);
    await db.delete(toolInvocations);
    await db.delete(toolAccessAuditEvents);
    await db.delete(toolMcpGatewayTokens);
    await db.delete(toolMcpGateways);
    await db.delete(toolProfileEntries);
    await db.delete(toolProfileBindings);
    await db.delete(toolProfiles);
    await db.delete(toolConnectionInstalls);
    await db.delete(toolCatalogEntries);
    await db.delete(toolOauthStates);
    await db.delete(toolConnections);
    await db.delete(toolApplications);
    await db.delete(secretAccessEvents);
    await db.delete(companySecretBindings);
    await db.delete(companySecretVersions);
    await db.delete(companySecrets);
    await db.delete(issueThreadInteractions);
    await db.delete(heartbeatRuns);
    await db.delete(issues);
    await db.delete(projects);
    await db.delete(principalPermissionGrants);
    await db.delete(companyMemberships);
    await db.delete(agents);
    await db.delete(companies);
    await db.delete(authUsers);
  });

  afterAll(async () => {
    if (externalTestDatabaseUrl) await closeRegisteredClients(externalTestDatabaseUrl);
    await tempDb?.cleanup();
  });

  it("keeps the product connect flow bearer header working and picks up rotation on the next call", async () => {
    const stub = await startHeaderLoggingMcpStub();
    const company = await createCompany(db);
    const agent = await createAgent(db, company.id);
    const { run } = await createIssueAndRun(db, company.id, agent.id);
    const initialToken = "synthetic-connect-flow-bearer-token";

    try {
      const app = createRouteApp(db);
      const connected = await request(app)
        .post(`/api/companies/${company.id}/tools/apps/connect`)
        .send({
          link: stub.url,
          name: "Connect flow bearer MCP",
          authMode: "bearer",
          credentialValues: { "credentials.authorization": initialToken },
        })
        .expect(201);
      const connectionId = connected.body.connectionId as string;
      const entry = connected.body.catalog.find(
        (candidate: { toolName?: string }) => candidate.toolName === "header_probe",
      );
      expect(entry).toBeTruthy();

      await request(app)
        .post(`/api/companies/${company.id}/tools/apps/${connectionId}/finish`)
        .send({
          enabledCatalogEntryIds: [entry.id],
          askFirstCatalogEntryIds: [],
          access: { agentIds: [agent.id] },
        })
        .expect(200);

      const gateway = createToolGatewayService(db, {
        toolActionSigningSecret: "test-tool-action-signing-secret",
      });
      const session = await gateway.createSession({
        companyId: company.id,
        agentId: agent.id,
        runId: run.id,
      });
      const tool = (await gateway.listToolsForSession(session.token))
        .find((candidate) => candidate.connectionId === connectionId);
      expect(tool).toBeTruthy();

      const first = await gateway.executeTool({
        sessionToken: session.token,
        tool: tool!.name,
        parameters: {},
      });
      expect(first.status).toBe("completed");
      const firstCall = stub.requests.filter((stubRequest) => stubRequest.method === "tools/call").at(-1);
      expect(firstCall?.headers.authorization).toBe(`Bearer ${initialToken}`);

      const [connectionRow] = await db
        .select({ refs: toolConnections.credentialSecretRefs })
        .from(toolConnections)
        .limit(1);
      const secretId = connectionRow!.refs.find(
        (ref) => ref.configPath === "credentials.authorization",
      )!.secretId;
      const rotatedToken = "synthetic-connect-flow-bearer-token-rotated";
      await secretService(db).rotate(secretId, { value: rotatedToken });

      const second = await gateway.executeTool({
        sessionToken: session.token,
        tool: tool!.name,
        parameters: {},
      });
      expect(second.status).toBe("completed");
      const secondCall = stub.requests.filter((stubRequest) => stubRequest.method === "tools/call").at(-1);
      expect(secondCall).not.toBe(firstCall);
      expect(secondCall?.headers.authorization).toBe(`Bearer ${rotatedToken}`);
    } finally {
      await stub.close();
    }
  });

  it("sends a credentialSecretRefs header during discovery and picks up rotation on the next call", async () => {
    const stub = await startHeaderLoggingMcpStub();
    const company = await createCompany(db);
    const agent = await createAgent(db, company.id);
    const { run } = await createIssueAndRun(db, company.id, agent.id);
    const initialValue = "synthetic-direct-secret-ref-initial";
    const rotatedValue = "synthetic-direct-secret-ref-rotated";
    const secret = await secretService(db).create(company.id, {
      name: `Remote MCP direct header ${randomUUID()}`,
      key: `remote_mcp_direct_header_${randomUUID().replace(/-/g, "")}`,
      provider: "local_encrypted",
      value: initialValue,
    });

    try {
      const app = createRouteApp(db);
      const created = await request(app)
        .post(`/api/companies/${company.id}/tools/connections`)
        .send({
          name: "Direct secret ref MCP",
          transport: "mcp_remote",
          authKind: "api_key",
          status: "active",
          enabled: true,
          config: { url: stub.url },
          transportConfig: { url: stub.url },
          credentialSecretRefs: [{
            secretId: secret.id,
            configPath: "headers.Authorization",
            versionSelector: "latest",
          }],
        })
        .expect(201);
      const connectionId = created.body.id as string;

      const refreshed = await request(app)
        .post(`/api/tool-connections/${connectionId}/catalog/refresh`)
        .send({})
        .expect(200);
      const entry = refreshed.body.catalog.find(
        (candidate: { toolName?: string }) => candidate.toolName === "header_probe",
      );
      expect(entry).toBeTruthy();
      const listCall = stub.requests.filter((stubRequest) => stubRequest.method === "tools/list").at(-1);
      expect(listCall?.headers.authorization).toBe(initialValue);

      await request(app)
        .post(`/api/companies/${company.id}/tools/apps/${connectionId}/finish`)
        .send({
          enabledCatalogEntryIds: [entry.id],
          askFirstCatalogEntryIds: [],
          access: { agentIds: [agent.id] },
        })
        .expect(200);

      const gateway = createToolGatewayService(db, {
        toolActionSigningSecret: "test-tool-action-signing-secret",
      });
      const session = await gateway.createSession({
        companyId: company.id,
        agentId: agent.id,
        runId: run.id,
      });
      const tool = (await gateway.listToolsForSession(session.token))
        .find((candidate) => candidate.connectionId === connectionId);
      expect(tool).toBeTruthy();

      const first = await gateway.executeTool({
        sessionToken: session.token,
        tool: tool!.name,
        parameters: {},
      });
      expect(first.status).toBe("completed");
      const firstCall = stub.requests.filter((stubRequest) => stubRequest.method === "tools/call").at(-1);
      expect(firstCall?.headers.authorization).toBe(initialValue);

      await secretService(db).rotate(secret.id, { value: rotatedValue });

      const second = await gateway.executeTool({
        sessionToken: session.token,
        tool: tool!.name,
        parameters: {},
      });
      expect(second.status).toBe("completed");
      const secondCall = stub.requests.filter((stubRequest) => stubRequest.method === "tools/call").at(-1);
      expect(secondCall).not.toBe(firstCall);
      expect(secondCall?.headers.authorization).toBe(rotatedValue);
    } finally {
      await stub.close();
    }
  });
});
