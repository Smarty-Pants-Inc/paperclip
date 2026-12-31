import { randomUUID } from "node:crypto";
import { existsSync, mkdtempSync, rmSync } from "node:fs";
import { createServer, type IncomingHttpHeaders } from "node:http";
import { tmpdir } from "node:os";
import path from "node:path";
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
  toolPolicies,
  toolProfileBindings,
  toolProfiles,
  toolStdioCommandTemplates,
} from "@paperclipai/db";
import { mcpGatewayProtocolRoutes, toolGatewayRoutes } from "../routes/tool-gateway.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { secretService } from "../services/secrets.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Gateway credential error detail tests unavailable: ${support.reason}`);

type Db = ReturnType<typeof createDb>;
type Gateway = ReturnType<typeof createToolGatewayService>;

/** A local remote MCP server. It records every request it receives and answers each call. */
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

(support.supported ? describe : describe.skip)("gateway credential errors", () => {
  let db!: Db;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-gateway-credential-errors-");
    db = createDb(temp.connectionString);
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temp?.cleanup();
  });

  /** A company with one agent in a running heartbeat on an issue, allowed every tool by its profile. */
  async function companyWithRunningAgent() {
    const [company] = await db.insert(companies).values({
      name: `Credential errors ${randomUUID()}`,
      issuePrefix: `CE${randomUUID().slice(0, 6).toUpperCase()}`,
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
    const [profile] = await db.insert(toolProfiles).values({
      companyId: company!.id, profileKey: `allow-${randomUUID()}`, name: `Allow ${randomUUID()}`, defaultAction: "allow",
    }).returning();
    await db.insert(toolProfileBindings).values({
      companyId: company!.id, profileId: profile!.id, targetType: "agent", targetId: agent!.id,
    });
    return { company: company!, agent: agent!, run: run! };
  }

  async function createSecret(companyId: string, value: string) {
    return secretService(db).create(companyId, {
      name: `Connection token ${randomUUID()}`,
      key: `connection_token_${randomUUID().replace(/-/g, "")}`,
      provider: "local_encrypted",
      value,
    });
  }

  /** A catalog tool `lookup` of the connection. */
  async function lookupTool(companyId: string, applicationId: string, connectionId: string) {
    await db.insert(toolCatalogEntries).values({
      companyId, applicationId, connectionId, entryKind: "tool",
      name: `lookup-${randomUUID()}`, toolName: "lookup", title: "Lookup", description: "Look a key up",
      inputSchema: { type: "object", properties: { key: { type: "string" } }, required: ["key"], additionalProperties: false },
      annotations: { readOnlyHint: true }, riskLevel: "read", isReadOnly: true, isWrite: false, isDestructive: false,
      status: "active", versionHash: randomUUID(),
    });
  }

  /**
   * A remote MCP connection that sends one credential as `Authorization: Bearer <value>`. The
   * credential's configured name, which is also the grant ref's configPath, is `credentialName`.
   * With `secretValue` null, the credential names a secret that does not exist.
   */
  async function remoteConnectionWithHeaderCredential(url: string, credentialName: string, secretValue: string | null) {
    const base = await companyWithRunningAgent();
    const secret = secretValue === null ? null : await createSecret(base.company.id, secretValue);
    const secretId = secret?.id ?? randomUUID();
    const [application] = await db.insert(toolApplications).values({
      companyId: base.company.id, applicationKey: `remote-${randomUUID().slice(0, 8)}`,
      name: `Remote app ${randomUUID()}`, type: "mcp_http", status: "active",
    }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId: base.company.id, applicationId: application!.id, name: `Remote connection ${randomUUID()}`,
      uid: `test/${randomUUID()}`, transport: "mcp_remote", status: "active", enabled: true, healthStatus: "ok",
      config: { url }, transportConfig: { url },
      credentialRefs: [{
        name: credentialName, secretId, version: "latest",
        placement: "header", key: "Authorization", prefix: "Bearer ",
      }],
      credentialSecretRefs: [{ secretId, configPath: credentialName, versionSelector: "latest", required: true }],
    }).returning();
    const [grant] = await db.insert(connectionGrants).values({
      companyId: base.company.id, connectionId: connection!.id, kind: "organization",
      credentialSecretRefs: connection!.credentialSecretRefs, status: "active", isDefault: true,
    }).returning();
    await lookupTool(base.company.id, application!.id, connection!.id);
    return { ...base, secret, connection: connection!, grant: grant! };
  }

  /**
   * A local stdio connection from the company's own approved command template. The template's
   * one environment key is `envKey`, so the grant ref's configPath is `env.<envKey>`. The command
   * writes `startedFile` as soon as it starts.
   */
  async function localStdioConnectionWithEnvCredential(envKey: string, secretId: string, startedFile: string) {
    const base = await companyWithRunningAgent();
    const [application] = await db.insert(toolApplications).values({
      companyId: base.company.id, applicationKey: `local-${randomUUID().slice(0, 8)}`,
      name: `Local stdio app ${randomUUID()}`, type: "mcp_stdio", status: "active",
    }).returning();
    const templateKey = `company.local-stdio.${randomUUID()}`;
    await db.insert(toolStdioCommandTemplates).values({
      companyId: base.company.id, templateKey, name: `Local stdio template ${randomUUID()}`,
      command: process.execPath,
      args: ["-e", `require("node:fs").writeFileSync(${JSON.stringify(startedFile)}, "started"); process.stdin.resume();`],
      envKeys: [envKey],
      tools: [{
        name: "lookup", title: "Lookup", description: "Look a key up",
        inputSchema: { type: "object", properties: { key: { type: "string" } }, required: ["key"], additionalProperties: false },
        annotations: { readOnlyHint: true },
      }],
    });
    const [connection] = await db.insert(toolConnections).values({
      companyId: base.company.id, applicationId: application!.id, name: `Local stdio connection ${randomUUID()}`,
      uid: `test/${randomUUID()}`, transport: "local_stdio", status: "active", enabled: true, healthStatus: "ok",
      config: { templateId: templateKey }, transportConfig: { templateId: templateKey },
      credentialSecretRefs: [{ secretId, configPath: `env.${envKey}`, versionSelector: "latest", required: true }],
    }).returning();
    await db.insert(connectionGrants).values({
      companyId: base.company.id, connectionId: connection!.id, kind: "organization",
      credentialSecretRefs: connection!.credentialSecretRefs, status: "active", isDefault: true,
    });
    await lookupTool(base.company.id, application!.id, connection!.id);
    return { ...base, connection: connection! };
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
  async function discoverSessionTool(
    gateway: Gateway,
    fixture: { company: { id: string }; agent: { id: string }; run: { id: string }; connection: { id: string } },
  ) {
    const session = await gateway.createSession({ companyId: fixture.company.id, agentId: fixture.agent.id, runId: fixture.run.id });
    const listed = await request(routeApp(gateway)).get("/api/tool-gateway/tools").set("x-paperclip-tool-gateway-token", session.token);
    expect(listed.status).toBe(200);
    const tool = (listed.body as Array<{ name: string; connectionId?: string }>)
      .find((entry) => entry.connectionId === fixture.connection.id);
    expect(tool).toBeTruthy();
    return { token: session.token, toolName: tool!.name };
  }

  async function callTool(gateway: Gateway, token: string, toolName: string) {
    return request(routeApp(gateway))
      .post("/api/tool-gateway/tools/call")
      .set("x-paperclip-tool-gateway-token", token)
      .send({ tool: toolName, parameters: { key: "alpha" } });
  }

  async function connectionHealth(connectionId: string) {
    const [row] = await db.select({ healthStatus: toolConnections.healthStatus }).from(toolConnections)
      .where(eq(toolConnections.id, connectionId));
    return row?.healthStatus;
  }

  it("a header credential whose grant ref fails the ownership check: grant_credential_invalid without the credential's name", async () => {
    const marker = randomUUID();
    const local = await startLocalMcpServer();
    try {
      // The grant names a secret that does not exist, so the ownership check refuses it.
      const fixture = await remoteConnectionWithHeaderCredential(local.url, `credentials.token_${marker}`, null);
      const gateway = gatewayService();
      const { token, toolName } = await discoverSessionTool(gateway, fixture);
      const requestsAfterDiscovery = local.requests.length;

      const response = await callTool(gateway, token, toolName);

      expect(wholeResponseText(response).includes(marker)).toBe(false);
      expect(response.status).toBe(422);
      const { error, reasonCode, ...details } = response.body as Record<string, unknown>;
      expect(error).toBe("This connection's credential does not belong to the selected identity. Its owner must reconnect it.");
      expect(reasonCode).toBe("grant_credential_invalid");
      expect(details).toEqual({ code: "grant_credential_invalid", connectionId: fixture.connection.id, grantId: fixture.grant.id });
      expect(await connectionHealth(fixture.connection.id)).toBe("missing_secret");
      expect(local.requests.length).toBe(requestsAfterDiscovery);
    } finally {
      await local.close();
    }
  });

  it("a call that needs approval while its credential's version cannot be resolved: 422 without the credential's name", async () => {
    const marker = randomUUID();
    const local = await startLocalMcpServer();
    try {
      const fixture = await remoteConnectionWithHeaderCredential(
        local.url, `credentials.token_${marker}`, `synthetic-${randomUUID()}`);
      // The operator disables the secret, and a policy asks for approval of every call to this connection.
      await secretService(db).update(fixture.secret!.id, { status: "disabled" });
      await db.insert(toolPolicies).values({
        companyId: fixture.company.id, name: "Review lookups", policyType: "require_approval",
        selectors: { connectionId: fixture.connection.id }, priority: 10,
      });
      const gateway = gatewayService();
      const { token, toolName } = await discoverSessionTool(gateway, fixture);
      const requestsAfterDiscovery = local.requests.length;

      const response = await callTool(gateway, token, toolName);

      expect(wholeResponseText(response).includes(marker)).toBe(false);
      expect(response.status).toBe(422);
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

  it("a local stdio env credential whose grant ref fails the ownership check: 422 without the env key", async () => {
    const marker = randomUUID().replace(/-/g, "").toUpperCase();
    const dir = mkdtempSync(path.join(tmpdir(), "paperclip-stdio-started-"));
    const startedFile = path.join(dir, "started");
    try {
      // The company's own template names the env key; the grant names a secret that does not exist.
      const fixture = await localStdioConnectionWithEnvCredential(`LOOKUP_KEY_${marker}`, randomUUID(), startedFile);
      const gateway = gatewayService();
      const { token, toolName } = await discoverSessionTool(gateway, fixture);

      const response = await callTool(gateway, token, toolName);

      expect(wholeResponseText(response).includes(marker)).toBe(false);
      expect(response.status).toBe(422);
      const { error, reasonCode, ...details } = response.body as Record<string, unknown>;
      expect(error).toBe("A configured local stdio credential could not be resolved.");
      expect(reasonCode).toBe("local_stdio_missing_secret");
      expect(details).toEqual({ connectionId: fixture.connection.id });
      expect(await connectionHealth(fixture.connection.id)).toBe("missing_secret");
      expect(existsSync(startedFile)).toBe(false);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it("control: with a secret that resolves, the call reaches the remote server with the configured bearer header", async () => {
    const marker = randomUUID();
    const credentialValue = `synthetic-${randomUUID()}`;
    const local = await startLocalMcpServer();
    try {
      const fixture = await remoteConnectionWithHeaderCredential(local.url, `credentials.token_${marker}`, credentialValue);
      const gateway = gatewayService();
      const { token, toolName } = await discoverSessionTool(gateway, fixture);
      const requestsAfterDiscovery = local.requests.length;

      const response = await callTool(gateway, token, toolName);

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
});
