import { randomUUID } from "node:crypto";
import { createServer, type IncomingHttpHeaders } from "node:http";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  connectionGrants,
  createDb,
  heartbeatRuns,
  issues,
  projects,
  toolApplications,
  toolCatalogEntries,
  toolConnections,
  toolProfileBindings,
  toolProfileEntries,
  toolProfiles,
} from "@paperclipai/db";
import { mcpGatewayProtocolRoutes, toolGatewayRoutes } from "../routes/tool-gateway.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { secretService } from "../services/secrets.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Remote MCP failed-secret-resolve tests unavailable: ${support.reason}`);

type Db = ReturnType<typeof createDb>;
type Gateway = ReturnType<typeof createToolGatewayService>;

/** A local remote MCP server. It records every request it receives and answers each tools/call. */
async function startLocalMcpServer() {
  const requests: Array<{ headers: IncomingHttpHeaders; body: Record<string, unknown> | null }> = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf8");
      let body: Record<string, unknown> | null = null;
      try { body = raw ? JSON.parse(raw) as Record<string, unknown> : null; } catch { body = null; }
      requests.push({ headers: req.headers, body });
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ jsonrpc: "2.0", id: body?.id ?? null, result: { content: [{ type: "text", text: "ok" }] } }));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a TCP address for the local MCP server");
  return {
    url: `http://127.0.0.1:${address.port}/mcp`,
    requests,
    close: () => new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve())),
  };
}

/** Status, headers and raw body of a route response, as one text. */
function wholeResponseText(response: request.Response) {
  return `${response.status}\n${JSON.stringify(response.headers)}\n${response.text}`;
}

(support.supported ? describe : describe.skip)("a remote MCP credential that cannot be resolved", () => {
  let db!: Db;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-remote-mcp-missing-secret-");
    db = createDb(temp.connectionString);
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temp?.cleanup();
  });

  /**
   * A company whose agent may call one tool of a remote MCP connection. The connection sends the
   * credential as `Authorization: Bearer <value>`; the credential's configured name carries `marker`.
   */
  async function remoteConnectionWithHeaderCredential(url: string, marker: string, credentialValue: string) {
    const [company] = await db.insert(companies).values({
      name: `Missing secret ${randomUUID()}`,
      issuePrefix: `MS${randomUUID().slice(0, 6).toUpperCase()}`,
    }).returning();
    const [agent] = await db.insert(agents).values({
      companyId: company!.id, name: `Agent ${randomUUID()}`, role: "engineer",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
    }).returning();
    const [project] = await db.insert(projects).values({ companyId: company!.id, name: `Project ${randomUUID()}` }).returning();
    const [issue] = await db.insert(issues).values({
      companyId: company!.id, projectId: project!.id, title: `Issue ${randomUUID()}`,
      status: "in_progress", assigneeAgentId: agent!.id,
    }).returning();
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: company!.id, agentId: agent!.id, invocationSource: "assignment", status: "running",
      contextSnapshot: { issueId: issue!.id, projectId: project!.id },
    }).returning();
    const secret = await secretService(db).create(company!.id, {
      name: `Remote MCP token ${randomUUID()}`,
      key: `remote_mcp_token_${randomUUID().replace(/-/g, "")}`,
      provider: "local_encrypted",
      value: credentialValue,
    });
    const credentialName = `credentials.token_${marker}`;
    const [application] = await db.insert(toolApplications).values({
      companyId: company!.id, applicationKey: `remote-${randomUUID().slice(0, 8)}`,
      name: `Remote app ${randomUUID()}`, type: "mcp_http", status: "active",
    }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId: company!.id, applicationId: application!.id, name: `Remote connection ${randomUUID()}`,
      uid: `test/${randomUUID()}`, transport: "mcp_remote", status: "active", enabled: true, healthStatus: "ok",
      config: { url }, transportConfig: { url },
      credentialRefs: [{
        name: credentialName, secretId: secret.id, version: "latest",
        placement: "header", key: "Authorization", prefix: "Bearer ",
      }],
      credentialSecretRefs: [{ secretId: secret.id, configPath: credentialName, versionSelector: "latest", required: true }],
    }).returning();
    await db.insert(connectionGrants).values({
      companyId: company!.id, connectionId: connection!.id, kind: "organization",
      credentialSecretRefs: connection!.credentialSecretRefs, status: "active", isDefault: true,
    });
    const [catalogEntry] = await db.insert(toolCatalogEntries).values({
      companyId: company!.id, applicationId: application!.id, connectionId: connection!.id, entryKind: "tool",
      name: `lookup-${randomUUID()}`, toolName: "lookup", title: "Lookup", description: "Look a key up",
      inputSchema: { type: "object", properties: { key: { type: "string" } }, required: ["key"], additionalProperties: false },
      annotations: { readOnlyHint: true }, riskLevel: "read", isReadOnly: true, isWrite: false, isDestructive: false,
      status: "active", versionHash: randomUUID(),
    }).returning();
    const [profile] = await db.insert(toolProfiles).values({
      companyId: company!.id, profileKey: `allow-${randomUUID()}`, name: `Allow ${randomUUID()}`, defaultAction: "allow",
    }).returning();
    await db.insert(toolProfileBindings).values({
      companyId: company!.id, profileId: profile!.id, targetType: "agent", targetId: agent!.id,
    });
    return { company: company!, agent: agent!, run: run!, secret, connection: connection!, catalogEntry: catalogEntry!, profile: profile! };
  }

  function routeApp(gateway: Gateway) {
    const app = express();
    app.use(express.json());
    app.use(mcpGatewayProtocolRoutes(gateway));
    app.use("/api", toolGatewayRoutes(db, gateway));
    return app;
  }

  function gatewayService() {
    return createToolGatewayService(db, { toolActionSigningSecret: `synthetic-signing-${randomUUID()}` });
  }

  /** Opens an agent session and finds the connection's tool through GET /api/tool-gateway/tools. */
  async function discoverSessionTool(gateway: Gateway, fixture: Awaited<ReturnType<typeof remoteConnectionWithHeaderCredential>>) {
    const session = await gateway.createSession({ companyId: fixture.company.id, agentId: fixture.agent.id, runId: fixture.run.id });
    const listed = await request(routeApp(gateway)).get("/api/tool-gateway/tools").set("x-paperclip-tool-gateway-token", session.token);
    expect(listed.status).toBe(200);
    const tool = (listed.body as Array<{ name: string; connectionId?: string }>)
      .find((entry) => entry.connectionId === fixture.connection.id);
    expect(tool).toBeTruthy();
    return { token: session.token, toolName: tool!.name };
  }

  async function connectionHealth(connectionId: string) {
    const [row] = await db.select({ healthStatus: toolConnections.healthStatus }).from(toolConnections)
      .where(eq(toolConnections.id, connectionId));
    return row?.healthStatus;
  }

  it("answers 422 through POST /api/tool-gateway/tools/call with only the connection id, and sends nothing", async () => {
    const marker = randomUUID();
    const local = await startLocalMcpServer();
    try {
      const fixture = await remoteConnectionWithHeaderCredential(local.url, marker, `synthetic-${randomUUID()}`);
      // The operator disables the secret; the grant still names it, so resolving it fails.
      await secretService(db).update(fixture.secret.id, { status: "disabled" });
      const gateway = gatewayService();
      const { token, toolName } = await discoverSessionTool(gateway, fixture);
      const requestsAfterDiscovery = local.requests.length;

      const response = await request(routeApp(gateway))
        .post("/api/tool-gateway/tools/call")
        .set("x-paperclip-tool-gateway-token", token)
        .send({ tool: toolName, parameters: { key: "alpha" } });

      expect(response.status).toBe(422);
      expect(wholeResponseText(response).includes(marker)).toBe(false);
      const { error, reasonCode, ...details } = response.body as Record<string, unknown>;
      expect(error).toBe("A configured credential secret could not be resolved.");
      expect(reasonCode).toBe("mcp_remote_missing_secret");
      expect(details).toEqual({ connectionId: fixture.connection.id });
      expect(await connectionHealth(fixture.connection.id)).toBe("missing_secret");
      expect(local.requests.length).toBe(requestsAfterDiscovery);
    } finally {
      await local.close();
    }
  });

  it("control: with a secret that resolves, the same call reaches the server with the configured bearer header", async () => {
    const marker = randomUUID();
    const credentialValue = `synthetic-${randomUUID()}`;
    const local = await startLocalMcpServer();
    try {
      const fixture = await remoteConnectionWithHeaderCredential(local.url, marker, credentialValue);
      const gateway = gatewayService();
      const { token, toolName } = await discoverSessionTool(gateway, fixture);
      const requestsAfterDiscovery = local.requests.length;

      const response = await request(routeApp(gateway))
        .post("/api/tool-gateway/tools/call")
        .set("x-paperclip-tool-gateway-token", token)
        .send({ tool: toolName, parameters: { key: "alpha" } });

      expect(response.status).toBe(200);
      expect(response.body.status).toBe("completed");
      const calls = local.requests.slice(requestsAfterDiscovery).filter((entry) => entry.body?.method === "tools/call");
      expect(calls).toHaveLength(1);
      const authorization = calls[0]!.headers.authorization;
      // Compared as booleans so a failure never prints the synthetic value.
      expect(typeof authorization === "string").toBe(true);
      expect(authorization === `Bearer ${credentialValue}`).toBe(true);
    } finally {
      await local.close();
    }
  });

  it("answers 422 through the MCP gateway's tools/call with only the connection id, and sends nothing", async () => {
    const marker = randomUUID();
    const local = await startLocalMcpServer();
    try {
      const fixture = await remoteConnectionWithHeaderCredential(local.url, marker, `synthetic-${randomUUID()}`);
      await secretService(db).update(fixture.secret.id, { status: "disabled" });
      const [profile] = await db.insert(toolProfiles).values({
        companyId: fixture.company.id, profileKey: `named-${randomUUID()}`, name: `Named ${randomUUID()}`, defaultAction: "allow",
      }).returning();
      const gateway = gatewayService();
      const named = await gateway.createNamedGateway({
        companyId: fixture.company.id, body: { name: "Missing secret gateway", profileId: profile!.id },
      });
      const gatewayToken = await gateway.createNamedGatewayToken({
        companyId: fixture.company.id, gatewayId: named.id, body: { name: "Client", clientLabel: "Client", ownerNote: "" },
      });
      const app = routeApp(gateway);
      const listed = await request(app).post(named.endpointPath)
        .set("authorization", `Bearer ${gatewayToken.token}`)
        .send({ jsonrpc: "2.0", id: "list", method: "tools/list" });
      expect(listed.status).toBe(200);
      const toolName = (listed.body.result.tools as Array<{ name: string }>).map((tool) => tool.name)
        .find((name) => name.endsWith(":lookup"));
      expect(toolName).toBeTruthy();
      const requestsAfterDiscovery = local.requests.length;

      const response = await request(app).post(named.endpointPath)
        .set("authorization", `Bearer ${gatewayToken.token}`)
        .send({ jsonrpc: "2.0", id: "call", method: "tools/call", params: { name: toolName, arguments: { key: "alpha" } } });

      expect(response.status).toBe(422);
      expect(wholeResponseText(response).includes(marker)).toBe(false);
      expect(response.body.error.message).toBe("A configured credential secret could not be resolved.");
      expect(response.body.error.data).toEqual({ reasonCode: "mcp_remote_missing_secret", connectionId: fixture.connection.id });
      expect(await connectionHealth(fixture.connection.id)).toBe("missing_secret");
      expect(local.requests.length).toBe(requestsAfterDiscovery);
    } finally {
      await local.close();
    }
  });
});
