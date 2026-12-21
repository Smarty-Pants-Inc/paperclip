import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  heartbeatRuns,
  issues,
  principalPermissionGrants,
  projects,
  toolConnections,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { secretRoutes } from "../routes/secrets.js";
import { toolGatewayRoutes } from "../routes/tool-gateway.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Remote connection health-through-grant tests unavailable: ${support.reason}`);

type Db = ReturnType<typeof createDb>;
type Gateway = ReturnType<typeof createToolGatewayService>;
type RemoteRequest = (url: string, init: RequestInit) => Promise<Response>;

const VERCEL_API_ORIGIN = "https://api.vercel.com";
const VERCEL_TEAM_ID = "team_healthcheckfixture";

async function startRecordingServer() {
  const requests: Array<{ what: string; authorization: string | undefined }> = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
    req.on("end", () => {
      const authorization = typeof req.headers.authorization === "string" ? req.headers.authorization : undefined;
      res.setHeader("content-type", "application/json");
      if (req.method === "GET" && req.url?.includes("/teams/")) {
        requests.push({ what: "GET teams", authorization });
        res.end(JSON.stringify({ id: decodeURIComponent(req.url.split("/teams/")[1]!.split("?")[0]!) }));
        return;
      }
      let body: Record<string, unknown> | null = null;
      try {
        const raw = Buffer.concat(chunks).toString("utf8");
        body = raw ? JSON.parse(raw) as Record<string, unknown> : null;
      } catch {
        body = null;
      }
      const method = typeof body?.method === "string" ? body.method : `${req.method} ${req.url}`;
      requests.push({ what: method, authorization });
      const id = body?.id ?? null;
      if (method.startsWith("notifications/")) {
        res.statusCode = 202;
        res.end();
        return;
      }
      if (method === "initialize") {
        res.end(JSON.stringify({ jsonrpc: "2.0", id, result: {
          protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "recording", version: "0.0.0" },
        } }));
        return;
      }
      if (method === "tools/list") {
        res.end(JSON.stringify({ jsonrpc: "2.0", id, result: { tools: [{
          name: "lookup", description: "Look a key up",
          inputSchema: { type: "object", properties: { key: { type: "string" } }, required: ["key"], additionalProperties: false },
          annotations: { readOnlyHint: true, destructiveHint: false },
        }] } }));
        return;
      }
      if (method === "tools/call") {
        res.end(JSON.stringify({ jsonrpc: "2.0", id, result: { content: [{ type: "text", text: "found" }] } }));
        return;
      }
      res.end(JSON.stringify({ jsonrpc: "2.0", id, error: { code: -32601, message: "Method not found" } }));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address();
  if (!address || typeof address === "string") throw new Error("Expected a TCP address for the recording server");
  const origin = `http://127.0.0.1:${address.port}`;
  return {
    mcpUrl: `${origin}/mcp`,
    requests,
    vercelToHere: ((url: string, init: RequestInit) =>
      fetch(url.startsWith(VERCEL_API_ORIGIN) ? `${origin}${url.slice(VERCEL_API_ORIGIN.length)}` : url, init)) as RemoteRequest,
    close: () => new Promise<void>((resolve, reject) => server.close((error) => error ? reject(error) : resolve())),
  };
}

(support.supported ? describe : describe.skip)("the health check of a shared remote connection and an agent's call read the same grant", () => {
  let db!: Db;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-remote-health-through-grant-");
    db = createDb(temp.connectionString);
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temp?.cleanup();
  });

  function routeApp(gateway: Gateway, remoteHttpRequest?: RemoteRequest) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = {
        type: "board", userId: "board-user", userName: "Board User", userEmail: null,
        isInstanceAdmin: true, source: "local_implicit",
      };
      next();
    });
    app.use("/api", toolAccessRoutes(db, { toolGateway: gateway, ...(remoteHttpRequest ? { remoteHttpRequest } : {}) }));
    app.use("/api", toolGatewayRoutes(db, gateway));
    app.use("/api", secretRoutes(db));
    app.use(errorHandler);
    return app;
  }

  function gatewayService(remoteHttpRequest?: RemoteRequest) {
    return createToolGatewayService(db, {
      toolActionSigningSecret: `synthetic-signing-${randomUUID()}`,
      ...(remoteHttpRequest ? { remoteHttpRequest } : {}),
    });
  }

  async function companyWithWorkingAgent() {
    const [company] = await db.insert(companies).values({
      name: `Health through grant ${randomUUID()}`,
      issuePrefix: `HG${randomUUID().slice(0, 6).toUpperCase()}`,
    }).returning();
    const [agent] = await db.insert(agents).values({
      companyId: company!.id, name: `Agent ${randomUUID()}`, role: "engineer", status: "active",
      adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {},
    }).returning();
    await db.insert(principalPermissionGrants).values({
      companyId: company!.id, principalType: "agent", principalId: agent!.id, permissionKey: "tools:use", scope: null,
    });
    const [project] = await db.insert(projects).values({ companyId: company!.id, name: `Project ${randomUUID()}` }).returning();
    const [issue] = await db.insert(issues).values({
      companyId: company!.id, projectId: project!.id, title: `Issue ${randomUUID()}`,
      status: "in_progress", assigneeAgentId: agent!.id,
    }).returning();
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: company!.id, agentId: agent!.id, invocationSource: "assignment", status: "running",
      contextSnapshot: { issueId: issue!.id, projectId: project!.id },
    }).returning();
    return { company: company!, agent: agent!, run: run! };
  }

  async function connectBearerMcp(app: express.Express, companyId: string, url: string, credentialValue: string,
    grantKind: "organization" | "user") {
    const connected = await request(app)
      .post(`/api/companies/${companyId}/tools/apps/connect`)
      .send({
        link: url, name: `Recording ${randomUUID().slice(0, 8)}`, authMode: "bearer", grantKind,
        credentialValues: { "credentials.authorization": credentialValue },
      });
    expect(connected.status).toBe(201);
    const catalog = connected.body.catalog as Array<{ id: string; toolName: string }>;
    expect(catalog.map((entry) => entry.toolName)).toEqual(["lookup"]);
    const finished = await request(app)
      .post(`/api/companies/${companyId}/tools/apps/${connected.body.connectionId}/finish`)
      .send({ enabledCatalogEntryIds: catalog.map((entry) => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" });
    expect(finished.status).toBe(200);
    const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, connected.body.connectionId));
    return connection!;
  }

  async function replaceHeaderKeyWhilePerPersonThenShare(app: express.Express, companyId: string, connectionId: string) {
    const replacementValue = `synthetic-${randomUUID()}`;
    const secret = await request(app).post(`/api/companies/${companyId}/secrets`)
      .send({ name: `Replacement key ${randomUUID().slice(0, 8)}`, value: replacementValue });
    expect(secret.status).toBe(201);
    const current = await request(app).get(`/api/tool-connections/${connectionId}`);
    expect(current.status).toBe(200);
    const credentialRefs = (current.body.credentialRefs as Array<Record<string, unknown>>).map((ref) => ref.placement === "header"
      ? { name: "credentials.replacement", secretId: secret.body.id, placement: "header", key: ref.key, prefix: ref.prefix ?? null }
      : ref);
    expect(credentialRefs.some((ref) => ref.name === "credentials.replacement")).toBe(true);
    const perPerson = await request(app).patch(`/api/tool-connections/${connectionId}`)
      .send({ credentialPolicy: "per_user", credentialRefs });
    expect({ status: perPerson.status, credentialPolicy: perPerson.body.credentialPolicy })
      .toEqual({ status: 200, credentialPolicy: "per_user" });
    const shared = await request(app).patch(`/api/tool-connections/${connectionId}`).send({ credentialPolicy: "shared" });
    expect({ status: shared.status, credentialPolicy: shared.body.credentialPolicy })
      .toEqual({ status: 200, credentialPolicy: "shared" });
    const grants = await request(app).get(`/api/tool-connections/${connectionId}/grants`);
    expect(grants.status).toBe(200);
    const defaultGrant = (grants.body.grants as Array<{
      kind: string; isDefault: boolean; status: string; credentialSecretRefs: Array<{ configPath: string }>;
    }>).find((grant) => grant.kind === "organization" && grant.isDefault);
    expect({
      status: defaultGrant?.status,
      holdsHeaderRef: defaultGrant?.credentialSecretRefs.some((ref) => ref.configPath === "credentials.replacement"),
    }).toEqual({ status: "active", holdsHeaderRef: false });
    return replacementValue;
  }

  function sentEither(authorization: string | undefined, ...values: string[]) {
    return values.some((value) => authorization === `Bearer ${value}`);
  }

  async function healthOf(connectionId: string) {
    const [row] = await db.select({ healthStatus: toolConnections.healthStatus }).from(toolConnections)
      .where(eq(toolConnections.id, connectionId));
    return row?.healthStatus;
  }

  async function healthCheck(app: express.Express, connectionId: string) {
    return request(app).post(`/api/tool-connections/${connectionId}/health-check`).send({});
  }

  async function catalogRefresh(app: express.Express, connectionId: string) {
    return request(app).post(`/api/tool-connections/${connectionId}/catalog/refresh`).send({});
  }

  async function healthRead(app: express.Express, connectionId: string) {
    const read = await request(app).get(`/api/tool-connections/${connectionId}`);
    expect(read.status).toBe(200);
    return read.body.healthStatus as string | undefined;
  }

  async function agentSessionTool(app: express.Express, gateway: Gateway,
    fixture: Awaited<ReturnType<typeof companyWithWorkingAgent>>, connectionId: string) {
    const session = await gateway.createSession({ companyId: fixture.company.id, agentId: fixture.agent.id, runId: fixture.run.id });
    const listed = await request(app).get("/api/tool-gateway/tools").set("x-paperclip-tool-gateway-token", session.token);
    expect(listed.status).toBe(200);
    const tool = (listed.body as Array<{ name: string; connectionId?: string }>).find((entry) => entry.connectionId === connectionId);
    return { token: session.token, toolName: tool?.name };
  }

  async function agentSession(app: express.Express, gateway: Gateway,
    fixture: Awaited<ReturnType<typeof companyWithWorkingAgent>>, connectionId: string) {
    const { token, toolName } = await agentSessionTool(app, gateway, fixture, connectionId);
    expect(toolName).toBeTruthy();
    return { token, toolName: toolName! };
  }

  async function agentCall(app: express.Express, session: { token: string; toolName: string }) {
    return request(app).post("/api/tool-gateway/tools/call").set("x-paperclip-tool-gateway-token", session.token)
      .send({ tool: session.toolName, parameters: { key: "alpha" } });
  }

  it("fault: a shared MCP connection whose default grant has no matching secret ref is unhealthy, as its calls are refused", async () => {
    const credentialValue = `synthetic-${randomUUID()}`;
    const local = await startRecordingServer();
    try {
      const fixture = await companyWithWorkingAgent();
      const gateway = gatewayService();
      const app = routeApp(gateway);
      const connection = await connectBearerMcp(app, fixture.company.id, local.mcpUrl, credentialValue, "organization");
      expect(connection.credentialPolicy).toBe("shared");
      const session = await agentSession(app, gateway, fixture, connection.id);
      const replacementValue = await replaceHeaderKeyWhilePerPersonThenShare(app, fixture.company.id, connection.id);

      const timeline: Array<string | undefined> = [];
      const firstCall = await agentCall(app, session);
      expect({ status: firstCall.status, reasonCode: firstCall.body.reasonCode })
        .toEqual({ status: 422, reasonCode: "mcp_remote_missing_secret" });
      timeline.push(await healthOf(connection.id));

      const sentBeforeCheck = local.requests.length;
      const checked = await healthCheck(app, connection.id);
      const sentByCheck = local.requests.slice(sentBeforeCheck);
      timeline.push(await healthOf(connection.id));
      const offeredAfterCheck = Boolean((await agentSessionTool(app, gateway, fixture, connection.id)).toolName);

      const secondCall = await agentCall(app, session);
      timeline.push(await healthOf(connection.id));

      expect({
        status: checked.status,
        code: checked.body.details?.code,
        reportedHealth: (checked.body.connection ?? checked.body.details?.connection)?.healthStatus,
        requestsSent: sentByCheck.length,
        credentialSent: sentByCheck.some((entry) => sentEither(entry.authorization, credentialValue, replacementValue)),
        offeredAfterCheck,
        secondCall: { status: secondCall.status, reasonCode: secondCall.body.reasonCode },
        toolCallsSent: local.requests.filter((entry) => entry.what === "tools/call").length,
        timeline,
      }).toEqual({
        status: 422,
        code: "mcp_remote_missing_secret",
        reportedHealth: "missing_secret",
        requestsSent: 0,
        credentialSent: false,
        offeredAfterCheck: false,
        secondCall: { status: 404, reasonCode: "tool_not_found" },
        toolCallsSent: 0,
        timeline: ["missing_secret", "missing_secret", "missing_secret"],
      });
    } finally {
      await local.close();
    }
  });

  it("fault: a shared REST connection whose default grant has no matching secret ref is unhealthy", async () => {
    const credentialValue = `synthetic-${randomUUID()}`;
    const local = await startRecordingServer();
    try {
      const fixture = await companyWithWorkingAgent();
      const gateway = gatewayService(local.vercelToHere);
      const app = routeApp(gateway, local.vercelToHere);
      const connected = await request(app)
        .post(`/api/companies/${fixture.company.id}/tools/apps/connect`)
        .send({
          galleryKey: "vercel", connectionMethodKey: "rest-api-key", name: `Vercel ${randomUUID().slice(0, 8)}`,
          grantKind: "organization",
          credentialValues: { "credentials.authorization": credentialValue },
          configValues: { teamId: VERCEL_TEAM_ID },
        });
      expect(connected.status).toBe(201);
      const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, connected.body.connectionId));
      expect(connection!.credentialPolicy).toBe("shared");
      expect(connection!.transport).toBe("rest_api");
      expect(local.requests.some((entry) => entry.what === "GET teams"
        && entry.authorization === `Bearer ${credentialValue}`)).toBe(true);
      const replacementValue = await replaceHeaderKeyWhilePerPersonThenShare(app, fixture.company.id, connection!.id);

      const sentBeforeCheck = local.requests.length;
      const checked = await healthCheck(app, connection!.id);
      const sentByCheck = local.requests.slice(sentBeforeCheck);

      expect({
        status: checked.status,
        code: checked.body.details?.code,
        health: await healthOf(connection!.id),
        requestsSent: sentByCheck.length,
        credentialSent: sentByCheck.some((entry) => sentEither(entry.authorization, credentialValue, replacementValue)),
      }).toEqual({
        status: 422,
        code: "mcp_remote_missing_secret",
        health: "missing_secret",
        requestsSent: 0,
        credentialSent: false,
      });
    } finally {
      await local.close();
    }
  });

  it("fault: a catalog refresh of a shared MCP connection whose default grant has no matching secret ref does not mark it healthy or offer its action again", async () => {
    const credentialValue = `synthetic-${randomUUID()}`;
    const local = await startRecordingServer();
    try {
      const fixture = await companyWithWorkingAgent();
      const gateway = gatewayService();
      const app = routeApp(gateway);
      const connection = await connectBearerMcp(app, fixture.company.id, local.mcpUrl, credentialValue, "organization");
      expect(connection.credentialPolicy).toBe("shared");
      const session = await agentSession(app, gateway, fixture, connection.id);
      const replacementValue = await replaceHeaderKeyWhilePerPersonThenShare(app, fixture.company.id, connection.id);

      const call = await agentCall(app, session);
      expect({ status: call.status, reasonCode: call.body.reasonCode })
        .toEqual({ status: 422, reasonCode: "mcp_remote_missing_secret" });
      const checked = await healthCheck(app, connection.id);
      expect({ status: checked.status, code: checked.body.details?.code })
        .toEqual({ status: 422, code: "mcp_remote_missing_secret" });
      expect(await healthRead(app, connection.id)).toBe("missing_secret");

      const sentBeforeRefresh = local.requests.length;
      const refreshed = await catalogRefresh(app, connection.id);
      const sentByRefresh = local.requests.slice(sentBeforeRefresh);
      const healthAfterRefresh = await healthRead(app, connection.id);
      const offeredAfterRefresh = Boolean((await agentSessionTool(app, gateway, fixture, connection.id)).toolName);

      expect({
        status: refreshed.status,
        code: refreshed.body.details?.code,
        requestsSent: sentByRefresh.length,
        credentialSent: sentByRefresh.some((entry) => sentEither(entry.authorization, credentialValue, replacementValue)),
        healthAfterRefresh,
        offeredAfterRefresh,
        toolCallsSent: local.requests.filter((entry) => entry.what === "tools/call").length,
      }).toEqual({
        status: 422,
        code: "mcp_remote_missing_secret",
        requestsSent: 0,
        credentialSent: false,
        healthAfterRefresh: "missing_secret",
        offeredAfterRefresh: false,
        toolCallsSent: 0,
      });
    } finally {
      await local.close();
    }
  });

  it("fault: a catalog refresh of a shared REST connection whose default grant has no matching secret ref does not mark it healthy", async () => {
    const credentialValue = `synthetic-${randomUUID()}`;
    const local = await startRecordingServer();
    try {
      const fixture = await companyWithWorkingAgent();
      const gateway = gatewayService(local.vercelToHere);
      const app = routeApp(gateway, local.vercelToHere);
      const connected = await request(app)
        .post(`/api/companies/${fixture.company.id}/tools/apps/connect`)
        .send({
          galleryKey: "vercel", connectionMethodKey: "rest-api-key", name: `Vercel ${randomUUID().slice(0, 8)}`,
          grantKind: "organization",
          credentialValues: { "credentials.authorization": credentialValue },
          configValues: { teamId: VERCEL_TEAM_ID },
        });
      expect(connected.status).toBe(201);
      const connectionId = connected.body.connectionId as string;
      const replacementValue = await replaceHeaderKeyWhilePerPersonThenShare(app, fixture.company.id, connectionId);
      const checked = await healthCheck(app, connectionId);
      expect({ status: checked.status, code: checked.body.details?.code })
        .toEqual({ status: 422, code: "mcp_remote_missing_secret" });

      const sentBeforeRefresh = local.requests.length;
      const refreshed = await catalogRefresh(app, connectionId);
      const sentByRefresh = local.requests.slice(sentBeforeRefresh);

      expect({
        status: refreshed.status,
        code: refreshed.body.details?.code,
        requestsSent: sentByRefresh.length,
        credentialSent: sentByRefresh.some((entry) => sentEither(entry.authorization, credentialValue, replacementValue)),
        healthAfterRefresh: await healthRead(app, connectionId),
      }).toEqual({
        status: 422,
        code: "mcp_remote_missing_secret",
        requestsSent: 0,
        credentialSent: false,
        healthAfterRefresh: "missing_secret",
      });
    } finally {
      await local.close();
    }
  });

  it("control: when the default grant holds the matching ref, the health check, a catalog refresh and an agent's call send the same bearer header", async () => {
    const credentialValue = `synthetic-${randomUUID()}`;
    const local = await startRecordingServer();
    try {
      const fixture = await companyWithWorkingAgent();
      const gateway = gatewayService();
      const app = routeApp(gateway);
      const connection = await connectBearerMcp(app, fixture.company.id, local.mcpUrl, credentialValue, "organization");
      expect(connection.credentialPolicy).toBe("shared");

      const sentBeforeCheck = local.requests.length;
      const checked = await healthCheck(app, connection.id);
      expect(checked.status).toBe(200);
      expect(checked.body.connection.healthStatus).toBe("ok");
      const listed = local.requests.slice(sentBeforeCheck).filter((entry) => entry.what === "tools/list");
      expect(listed.length).toBeGreaterThan(0);
      expect(listed.every((entry) => entry.authorization === `Bearer ${credentialValue}`)).toBe(true);

      const session = await agentSession(app, gateway, fixture, connection.id);
      const sentBeforeCall = local.requests.length;
      const called = await agentCall(app, session);
      expect(called.status).toBe(200);
      expect(called.body.status).toBe("completed");
      const calls = local.requests.slice(sentBeforeCall).filter((entry) => entry.what === "tools/call");
      expect(calls).toHaveLength(1);
      expect(calls[0]!.authorization === `Bearer ${credentialValue}`).toBe(true);
      expect(await healthOf(connection.id)).toBe("ok");

      const sentBeforeRefresh = local.requests.length;
      const refreshed = await catalogRefresh(app, connection.id);
      expect(refreshed.status).toBe(200);
      expect(refreshed.body.connection.healthStatus).toBe("ok");
      const refreshedList = local.requests.slice(sentBeforeRefresh).filter((entry) => entry.what === "tools/list");
      expect(refreshedList.length).toBeGreaterThan(0);
      expect(refreshedList.every((entry) => entry.authorization === `Bearer ${credentialValue}`)).toBe(true);
      expect(await healthRead(app, connection.id)).toBe("ok");
      expect((await agentSessionTool(app, gateway, fixture, connection.id)).toolName).toBeTruthy();
    } finally {
      await local.close();
    }
  });

  it("control: a personal connection's health check and catalog refresh send its owner's key", async () => {
    const credentialValue = `synthetic-${randomUUID()}`;
    const local = await startRecordingServer();
    try {
      const fixture = await companyWithWorkingAgent();
      const gateway = gatewayService();
      const app = routeApp(gateway);
      const connection = await connectBearerMcp(app, fixture.company.id, local.mcpUrl, credentialValue, "user");
      expect(connection.credentialPolicy).toBe("per_user");

      const sentBeforeCheck = local.requests.length;
      const checked = await healthCheck(app, connection.id);
      expect(checked.status).toBe(200);
      expect(checked.body.connection.healthStatus).toBe("ok");
      const listed = local.requests.slice(sentBeforeCheck).filter((entry) => entry.what === "tools/list");
      expect(listed.length).toBeGreaterThan(0);
      expect(listed.every((entry) => entry.authorization === `Bearer ${credentialValue}`)).toBe(true);

      const sentBeforeRefresh = local.requests.length;
      const refreshed = await catalogRefresh(app, connection.id);
      expect(refreshed.status).toBe(200);
      expect(refreshed.body.connection.healthStatus).toBe("ok");
      const refreshedList = local.requests.slice(sentBeforeRefresh).filter((entry) => entry.what === "tools/list");
      expect(refreshedList.length).toBeGreaterThan(0);
      expect(refreshedList.every((entry) => entry.authorization === `Bearer ${credentialValue}`)).toBe(true);
    } finally {
      await local.close();
    }
  });
});
