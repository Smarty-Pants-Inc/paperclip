import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  connectionGrants,
  createDb,
  getEmbeddedPostgresTestSupport,
  heartbeatRuns,
  startEmbeddedPostgresTestDatabase,
  toolApplications,
  toolCatalogEntries,
  toolConnectionInstalls,
  toolConnections,
  toolPolicies,
} from "@paperclipai/db";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { createToolGatewayService } from "../services/tool-gateway.js";

type Db = ReturnType<typeof createDb>;
type Fixture = Awaited<ReturnType<typeof createFixture>>;
type AgentRow = Fixture["agentA"];

const support = await getEmbeddedPostgresTestSupport();
const describeDb = support.supported ? describe : describe.skip;

describeDb("allow policy connection install boundary", () => {
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;

  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-allow-install-boundary-");
    db = createDb(temp.connectionString);
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temp?.cleanup();
  });

  async function createCompany() {
    return db.insert(companies).values({
      name: `Allow install boundary ${randomUUID()}`,
      issuePrefix: `AB${randomUUID().slice(0, 6).toUpperCase()}`,
    }).returning().then((rows) => rows[0]!);
  }

  async function createAgent(companyId: string, label: string) {
    return db.insert(agents).values({
      companyId,
      name: `${label} ${randomUUID().slice(0, 8)}`,
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    }).returning().then((rows) => rows[0]!);
  }

  async function createRun(companyId: string, agentId: string) {
    return db.insert(heartbeatRuns).values({
      companyId,
      agentId,
      invocationSource: "assignment",
      status: "running",
    }).returning().then((rows) => rows[0]!);
  }

  async function createFixture(installTarget: "agentA" | "company") {
    const company = await createCompany();
    const agentA = await createAgent(company.id, "Installed agent");
    const agentB = await createAgent(company.id, "Other agent");
    const application = await db.insert(toolApplications).values({
      companyId: company.id,
      applicationKey: `allow-boundary-${randomUUID()}`,
      name: `Allow boundary MCP ${randomUUID()}`,
      type: "mcp_http",
      status: "active",
    }).returning().then((rows) => rows[0]!);
    const connection = await db.insert(toolConnections).values({
      companyId: company.id,
      applicationId: application.id,
      name: "Secret password manager",
      uid: `test/${randomUUID()}`,
      transport: "mcp_remote",
      status: "active",
      enabled: true,
      healthStatus: "ok",
      credentialPolicy: "shared",
      config: { url: "https://8.8.8.8/mcp" },
    }).returning().then((rows) => rows[0]!);
    const catalogEntry = await db.insert(toolCatalogEntries).values({
      companyId: company.id,
      applicationId: application.id,
      connectionId: connection.id,
      entryKind: "tool",
      name: "read_secret",
      toolName: "read_secret",
      title: "Read secret",
      description: "Read one secret.",
      riskLevel: "read",
      isReadOnly: true,
      isWrite: false,
      isDestructive: false,
      status: "active",
      inputSchema: { type: "object", properties: {} },
      versionHash: randomUUID(),
      schemaHash: randomUUID(),
    }).returning().then((rows) => rows[0]!);
    await db.insert(toolConnectionInstalls).values({
      companyId: company.id,
      connectionId: connection.id,
      targetType: installTarget === "company" ? "company" : "agent",
      targetId: installTarget === "company" ? company.id : agentA.id,
    });
    await db.insert(connectionGrants).values({
      companyId: company.id,
      connectionId: connection.id,
      kind: "organization",
      credentialSecretRefs: [],
      status: "active",
      isDefault: true,
    });
    const runA = await createRun(company.id, agentA.id);
    const runB = await createRun(company.id, agentB.id);
    return { company, agentA, agentB, connection, catalogEntry, runA, runB };
  }

  async function insertAllowPolicy(companyId: string, selectors: Record<string, unknown>) {
    return db.insert(toolPolicies).values({
      companyId,
      name: `Allow read tools ${randomUUID()}`,
      policyType: "allow",
      priority: 100,
      enabled: true,
      selectors,
      config: {},
    }).returning().then((rows) => rows[0]!);
  }

  function decideFor(fixture: Fixture, agent: AgentRow) {
    return toolAccessPolicyService(db).decide({
      companyId: fixture.company.id,
      actor: { actorType: "agent", actorId: agent.id, agentId: agent.id },
      runContext: {},
      request: {
        connectionId: fixture.connection.id,
        catalogEntryId: fixture.catalogEntry.id,
        applicationId: fixture.catalogEntry.applicationId,
        toolName: fixture.catalogEntry.toolName,
        riskLevel: fixture.catalogEntry.riskLevel,
        arguments: {},
      },
    });
  }

  it("denies a company-wide read allow policy for an agent the connection is not installed for, while the installed agent stays allowed", async () => {
    const fixture = await createFixture("agentA");
    await insertAllowPolicy(fixture.company.id, { riskLevel: "read" });

    expect(await decideFor(fixture, fixture.agentA)).toMatchObject({
      allowed: true,
      decision: "allow",
      reasonCode: "allow_policy",
    });
    expect(await decideFor(fixture, fixture.agentB)).toMatchObject({
      allowed: false,
      decision: "deny",
      reasonCode: "deny_connection_not_installed",
    });
  });

  it("still admits an agent named by id in an allow policy when the connection is not installed for it", async () => {
    const fixture = await createFixture("agentA");
    await insertAllowPolicy(fixture.company.id, { riskLevel: "read", agentId: fixture.agentB.id });

    expect(await decideFor(fixture, fixture.agentB)).toMatchObject({
      allowed: true,
      decision: "allow",
      reasonCode: "allow_policy",
    });
    expect(await decideFor(fixture, fixture.agentA)).toMatchObject({
      allowed: false,
      decision: "deny",
      reasonCode: "deny_default",
    });
  });

  it("leaves a company-wide-installed connection usable through a company-wide allow policy", async () => {
    const fixture = await createFixture("company");
    await insertAllowPolicy(fixture.company.id, { riskLevel: "read" });

    for (const agent of [fixture.agentA, fixture.agentB]) {
      expect(await decideFor(fixture, agent)).toMatchObject({
        allowed: true,
        decision: "allow",
        reasonCode: "allow_policy",
      });
    }
  });

  it("excludes the tool from listing for the agent the connection is not installed for", async () => {
    const fixture = await createFixture("agentA");
    await insertAllowPolicy(fixture.company.id, { riskLevel: "read" });
    const gateway = createToolGatewayService(db);
    const sessionA = await gateway.createSession({
      companyId: fixture.company.id,
      agentId: fixture.agentA.id,
      runId: fixture.runA.id,
    });
    const sessionB = await gateway.createSession({
      companyId: fixture.company.id,
      agentId: fixture.agentB.id,
      runId: fixture.runB.id,
    });

    const toolsA = await gateway.listToolsForSession(sessionA.token);
    const toolsB = await gateway.listToolsForSession(sessionB.token);
    expect(toolsA.filter((tool) => tool.connectionId === fixture.connection.id)).toHaveLength(1);
    expect(toolsB.filter((tool) => tool.connectionId === fixture.connection.id)).toEqual([]);
  });
});
