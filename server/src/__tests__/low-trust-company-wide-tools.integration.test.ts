import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents,
  companies,
  companyMemberships,
  connectionGrants,
  createDb,
  heartbeatRuns,
  issueThreadInteractions,
  issues,
  principalPermissionGrants,
  toolActionRequests,
  toolApplications,
  toolCatalogEntries,
  toolConnectionInstalls,
  toolConnections,
  toolInvocations,
  toolPolicies,
  toolProfileBindings,
  toolProfileEntries,
  toolProfiles,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { createAgentLifecycle } from "../services/agent-lifecycle.js";
import { normalizeAgentPermissions } from "../lib/agent-permissions.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { toolAccessService } from "../services/tool-access.js";
import { connectionIntentService } from "../services/connection-intents.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { instanceSettingsService } from "../services/instance-settings.js";

vi.mock("../services/subscription-refresh.js", () => ({
  refreshSubscriptionConnection: vi.fn().mockResolvedValue(undefined),
}));

const GOOGLE_GMAIL_READ_SCOPE = "https://www.googleapis.com/auth/gmail.readonly";

type Db = ReturnType<typeof createDb>;

const support = await getEmbeddedPostgresTestSupport();
const describeDb = support.supported ? describe : describe.skip;

describeDb("low-trust company-wide tool gateway access", () => {
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let home: string;

  beforeAll(async () => {
    home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-low-trust-tools-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_INSTANCE_ID", "low-trust-tools-test");
    temp = await startEmbeddedPostgresTestDatabase("paperclip-low-trust-tools-");
    db = createDb(temp.connectionString);
    await instanceSettingsService(db).updateExperimental({ enableGoogleWorkspaceConnector: true });
  }, 90_000);

  afterAll(async () => {
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
    await db?.$client.end({ timeout: 1 });
    await temp?.cleanup();
    if (home) await rm(home, { recursive: true, force: true });
  });

  async function createCategoryFixture(input: {
    grant?: "company" | "none";
    lowTrust?: boolean;
    userId?: string;
    withAi?: boolean;
  } = {}) {
    const company = await db.insert(companies).values({
      name: `Low trust tools ${randomUUID()}`,
      issuePrefix: `LT${randomUUID().slice(0, 6).toUpperCase()}`,
    }).returning().then((rows) => rows[0]!);
    const userId = input.userId ?? `owner-${randomUUID().slice(0, 8)}`;
    await db.insert(companyMemberships).values({
      companyId: company.id,
      principalType: "user",
      principalId: userId,
      membershipRole: "owner",
      status: "active",
    });
    const standardAgent = await db.insert(agents).values({
      companyId: company.id,
      name: `Standard agent ${randomUUID().slice(0, 8)}`,
      role: "engineer",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    }).returning().then((rows) => rows[0]!);
    const lowTrustAgent = await db.insert(agents).values({
      companyId: company.id,
      name: `Low trust agent ${randomUUID().slice(0, 8)}`,
      role: "engineer",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: input.lowTrust === false ? {} : { trustPreset: "low_trust_review" },
    }).returning().then((rows) => rows[0]!);
    const issue = await db.insert(issues).values({
      companyId: company.id,
      title: "Company-wide tools",
      status: "in_progress",
      assigneeAgentId: lowTrustAgent.id,
    }).returning().then((rows) => rows[0]!);
    const run = await db.insert(heartbeatRuns).values({
      companyId: company.id,
      agentId: lowTrustAgent.id,
      invocationSource: "assignment",
      status: "running",
      responsibleUserId: userId,
      contextSnapshot: { issueId: issue.id },
    }).returning().then((rows) => rows[0]!);
    const standardRun = await db.insert(heartbeatRuns).values({
      companyId: company.id,
      agentId: standardAgent.id,
      invocationSource: "assignment",
      status: "running",
      responsibleUserId: userId,
      contextSnapshot: { issueId: null },
    }).returning().then((rows) => rows[0]!);

    const createConnection = async (inputConnection: {
      category: string;
      applicationKey: string;
      applicationName: string;
      name: string;
      toolName: string;
      config: Record<string, unknown>;
      authKind?: string;
      grantProviderTenant?: Record<string, unknown>;
      catalogGrant?: boolean;
    }) => {
      const application = await db.insert(toolApplications).values({
        companyId: company.id,
        applicationKey: inputConnection.applicationKey,
        name: inputConnection.applicationName,
        type: "mcp_http",
        status: "active",
      }).returning().then((rows) => rows[0]!);
      const connection = await db.insert(toolConnections).values({
        companyId: company.id,
        applicationId: application.id,
        name: inputConnection.name,
        uid: `test/${randomUUID()}`,
        transport: "mcp_remote",
        authKind: (inputConnection.authKind ?? "none") as (typeof toolConnections.$inferInsert)["authKind"],
        credentialPolicy: "shared",
        status: "active",
        enabled: true,
        healthStatus: "ok",
        config: inputConnection.config as (typeof toolConnections.$inferInsert)["config"],
      }).returning().then((rows) => rows[0]!);
      await db.insert(connectionGrants).values({
        companyId: company.id,
        connectionId: connection.id,
        kind: "organization",
        credentialSecretRefs: [],
        status: "active",
        isDefault: true,
        ...(inputConnection.grantProviderTenant ? { providerTenant: inputConnection.grantProviderTenant } : {}),
      });
      const catalogEntry = await db.insert(toolCatalogEntries).values({
        companyId: company.id,
        applicationId: application.id,
        connectionId: connection.id,
        entryKind: "tool",
        name: inputConnection.toolName,
        toolName: inputConnection.toolName,
        title: inputConnection.toolName,
        riskLevel: "read",
        isReadOnly: true,
        status: "active",
        versionHash: randomUUID(),
        schemaHash: randomUUID(),
      }).returning().then((rows) => rows[0]!);
      if (input.grant !== "none") {
        await db.insert(toolConnectionInstalls).values({
          companyId: company.id,
          connectionId: connection.id,
          targetType: "company",
          targetId: company.id,
        });
        const profile = await db.insert(toolProfiles).values({
          companyId: company.id,
          profileKey: `app:${connection.id}`,
          name: `${inputConnection.name} access`,
          description: "Company-wide installed connection",
          status: "active",
          defaultAction: "deny",
          metadata: {
            source: "app_gallery_finish",
            connectionId: connection.id,
          },
        }).returning().then((rows) => rows[0]!);
        await db.insert(toolProfileEntries).values({
          companyId: company.id,
          profileId: profile.id,
          selectorType: "catalog_entry",
          effect: "include",
          catalogEntryId: catalogEntry.id,
          connectionId: connection.id,
          applicationId: application.id,
        });
        await db.insert(toolProfileBindings).values({
          companyId: company.id,
          profileId: profile.id,
          targetType: "company",
          targetId: company.id,
          priority: 100,
          metadata: {
            source: "app_gallery_finish",
            connectionId: connection.id,
          },
        });
      }
      return { category: inputConnection.category, application, connection, catalogEntry };
    };

    const remoteMcp = await createConnection({
      category: "remote_mcp",
      applicationKey: "remote-mcp",
      applicationName: "Org Memory MCP",
      name: "Org Memory MCP",
      toolName: "remember_org_fact",
      config: { url: "https://8.8.8.8/mcp" },
    });
    const github = await createConnection({
      category: "github_app",
      applicationKey: "github",
      applicationName: "GitHub",
      name: "GitHub App",
      toolName: "search_issues",
      authKind: "oauth",
      config: {
        url: "https://8.8.8.8/mcp",
        sourceTemplateKey: "github",
        connectionMethodKey: "app-installation",
        methodConfig: { appId: "1234", installationId: "5678" },
      },
    });
    const googleWorkspace = await createConnection({
      category: "google_workspace",
      applicationKey: "google-workspace",
      applicationName: "Google Workspace",
      name: "Google Workspace",
      toolName: "gmail__get_message",
      authKind: "oauth",
      config: {
        url: "https://workspacemcp.googleapis.com/mcp/v1",
        sourceTemplateKey: "google-workspace",
      },
      grantProviderTenant: {
        oauth: { scopes: [GOOGLE_GMAIL_READ_SCOPE], scopeSource: "provider" },
      },
    });

    const companyWideAiConnections: Array<{ id: string; name: string; grantId: string }> = [];
    let agentAiConnection: { id: string; grantId: string; name: string } | null = null;
    if (input.withAi !== false) {
      const ai = aiConnectionService(db);
      for (let index = 0; index < 5; index += 1) {
        const saved = await ai.save(company.id, userId, {
          provider: "openai",
          method: "api_key",
          ownership: "shared",
          name: `Company model gateway ${index + 1}`,
          apiKey: `sk-company-fixture-${index + 1}`,
          agentIds: [],
          allAgents: true,
        }, `sk-company-fixture-${index + 1}`);
        companyWideAiConnections.push({
          id: saved.connectionId,
          grantId: saved.grantId,
          name: `Company model gateway ${index + 1}`,
        });
      }
      const own = await ai.save(company.id, userId, {
        provider: "openai",
        method: "api_key",
        ownership: "personal",
        name: "Low trust agent own model connection",
        apiKey: "sk-low-trust-own-fixture",
        agentIds: [lowTrustAgent.id],
        allAgents: false,
      }, "sk-low-trust-own-fixture");
      agentAiConnection = { id: own.connectionId, grantId: own.grantId, name: "Low trust agent own model connection" };
    }

    return {
      company,
      userId,
      standardAgent,
      lowTrustAgent,
      issue,
      run,
      standardRun,
      remoteMcp,
      github,
      googleWorkspace,
      companyWideAiConnections,
      agentAiConnection,
      categories: [remoteMcp, github, googleWorkspace],
    };
  }

  function createGateway() {
    const calls: Array<{ url: string; method: string; name?: string }> = [];
    const gateway = createToolGatewayService(db, {
      toolActionSigningSecret: "low-trust-test-signing-secret",
      remoteHttpRequest: async (url, init) => {
        const payload = JSON.parse(String(init.body)) as {
          id?: string | number;
          method?: string;
          params?: { name?: string; uri?: string };
        };
        calls.push({ url, method: payload.method ?? "", name: payload.params?.name });
        if (payload.method === "notifications/initialized") return new Response(null, { status: 202 });
        if (payload.method === "initialize") {
          return Response.json({
            jsonrpc: "2.0",
            id: payload.id,
            result: {
              protocolVersion: "2025-03-26",
              capabilities: { tools: {}, resources: {} },
              serverInfo: { name: "fixture-mcp", version: "1" },
            },
          });
        }
        if (payload.method === "resources/list") {
          return Response.json({
            jsonrpc: "2.0",
            id: payload.id,
            result: { resources: [{ uri: "fixture://org-memory/1", name: "Org memory" }] },
          });
        }
        if (payload.method === "resources/read") {
          return Response.json({
            jsonrpc: "2.0",
            id: payload.id,
            result: { contents: [{ uri: payload.params?.uri ?? "fixture://org-memory/1", mimeType: "text/plain", text: "fixture resource" }] },
          });
        }
        if (payload.method === "prompts/list") {
          return Response.json({
            jsonrpc: "2.0",
            id: payload.id,
            result: { prompts: [{ name: "summarize", title: "Summarize note" }] },
          });
        }
        if (payload.method === "prompts/get") {
          return Response.json({
            jsonrpc: "2.0",
            id: payload.id,
            result: { description: "Fixture prompt", messages: [{ role: "user", content: { type: "text", text: "fixture prompt" } }] },
          });
        }
        if (payload.method === "tools/call") {
          return Response.json({
            jsonrpc: "2.0",
            id: payload.id,
            result: { content: [{ type: "text", text: `called ${payload.params?.name ?? "tool"}` }] },
          });
        }
        return Response.json({ jsonrpc: "2.0", id: payload.id, result: { tools: [] } });
      },
    });
    return { gateway, calls };
  }

  it("denies every company-wide install category to a low-trust agent named by no policy and records low_trust_default_deny", async () => {
    const f = await createCategoryFixture();
    const { gateway } = createGateway();

    const categoryCounts = {
      remote_mcp: f.categories.filter((row) => row.category === "remote_mcp").length,
      github_app: f.categories.filter((row) => row.category === "github_app").length,
      google_workspace: f.categories.filter((row) => row.category === "google_workspace").length,
      company_wide_ai: f.companyWideAiConnections.length,
    };
    expect(categoryCounts).toEqual({
      remote_mcp: 1,
      github_app: 1,
      google_workspace: 1,
      company_wide_ai: 5,
    });

    const standardSession = await gateway.createSession({
      companyId: f.company.id,
      agentId: f.standardAgent.id,
      runId: f.standardRun.id,
    });
    const standardTools = await gateway.listToolsForSession(standardSession.token);
    const standardToolFor = (connectionId: string) =>
      standardTools.find((tool) => tool.connectionId === connectionId);
    const remoteTool = standardToolFor(f.remoteMcp.connection.id);
    const githubTool = standardToolFor(f.github.connection.id);
    const googleTool = standardToolFor(f.googleWorkspace.connection.id);
    expect(remoteTool).toBeDefined();
    expect(githubTool).toBeDefined();
    expect(googleTool).toBeDefined();

    const lowTrustSession = await gateway.createSession({
      companyId: f.company.id,
      agentId: f.lowTrustAgent.id,
      runId: f.run.id,
      issueId: f.issue.id,
    });
    const lowTrustTools = await gateway.listToolsForSession(lowTrustSession.token);
    const deniedConnectionIds = new Set([
      f.remoteMcp.connection.id,
      f.github.connection.id,
      f.googleWorkspace.connection.id,
    ]);
    expect(lowTrustTools.filter((tool) => tool.connectionId && deniedConnectionIds.has(tool.connectionId))).toEqual([]);

    await expect(gateway.executeTool({
      sessionToken: lowTrustSession.token,
      tool: remoteTool!.name,
      parameters: { fact: "fixture" },
    })).rejects.toMatchObject({ status: 403, reasonCode: "low_trust_default_deny" });

    const [remoteInvocation] = await db
      .select()
      .from(toolInvocations)
      .where(and(
        eq(toolInvocations.companyId, f.company.id),
        eq(toolInvocations.connectionId, f.remoteMcp.connection.id),
        eq(toolInvocations.agentId, f.lowTrustAgent.id),
      ));
    expect(remoteInvocation).toMatchObject({
      policyDecision: "deny",
      status: "denied",
      errorCode: "low_trust_default_deny",
    });

    const policy = toolAccessPolicyService(db);
    for (const category of f.categories) {
      const decision = await policy.decide({
        companyId: f.company.id,
        actor: { actorType: "agent", actorId: f.lowTrustAgent.id, agentId: f.lowTrustAgent.id },
        runContext: { heartbeatRunId: f.run.id, issueId: f.issue.id },
        request: {
          connectionId: category.connection.id,
          catalogEntryId: category.catalogEntry.id,
          toolName: category.catalogEntry.toolName,
        },
      });
      expect(decision, category.category).toMatchObject({
        allowed: false,
        decision: "deny",
        reasonCode: "low_trust_default_deny",
      });
    }
    for (const aiConnection of f.companyWideAiConnections) {
      const decision = await policy.decide({
        companyId: f.company.id,
        actor: { actorType: "agent", actorId: f.lowTrustAgent.id, agentId: f.lowTrustAgent.id },
        runContext: { heartbeatRunId: f.run.id, issueId: f.issue.id },
        request: {
          connectionId: aiConnection.id,
          toolName: "model_gateway",
          arguments: {},
        },
      });
      expect(decision, aiConnection.name).toMatchObject({
        allowed: false,
        decision: "deny",
        reasonCode: "low_trust_default_deny",
      });
    }
  });

  it("leaves standard agents and their company-wide tools unchanged", async () => {
    const f = await createCategoryFixture();
    const { gateway } = createGateway();
    const session = await gateway.createSession({
      companyId: f.company.id,
      agentId: f.standardAgent.id,
      runId: f.standardRun.id,
    });
    const tools = await gateway.listToolsForSession(session.token);
    for (const category of f.categories) {
      expect(tools.find((tool) => tool.connectionId === category.connection.id), category.category).toBeDefined();
    }
    const remoteTool = tools.find((tool) => tool.connectionId === f.remoteMcp.connection.id)!;
    await expect(gateway.executeTool({
      sessionToken: session.token,
      tool: remoteTool.name,
      parameters: { fact: "standard" },
    })).resolves.toBeDefined();
    const decision = await toolAccessPolicyService(db).decide({
      companyId: f.company.id,
      actor: { actorType: "agent", actorId: f.standardAgent.id, agentId: f.standardAgent.id },
      runContext: { heartbeatRunId: f.standardRun.id },
      request: {
        connectionId: f.remoteMcp.connection.id,
        catalogEntryId: f.remoteMcp.catalogEntry.id,
        toolName: f.remoteMcp.catalogEntry.toolName,
      },
    });
    expect(decision).toMatchObject({ allowed: true, decision: "allow", reasonCode: "allow_profile" });
  });

  it("allows only the connection named by an enabled allow policy that names the low-trust agent by id", async () => {
    const f = await createCategoryFixture();
    const { gateway } = createGateway();
    await db.insert(toolPolicies).values({
      companyId: f.company.id,
      name: "Allow org memory for this low-trust agent",
      description: "Explicit operator allow for one connection.",
      policyType: "allow",
      priority: 10,
      enabled: true,
      selectors: {
        agentId: f.lowTrustAgent.id,
        connectionId: f.remoteMcp.connection.id,
      },
    });
    const session = await gateway.createSession({
      companyId: f.company.id,
      agentId: f.lowTrustAgent.id,
      runId: f.run.id,
      issueId: f.issue.id,
    });
    const tools = await gateway.listToolsForSession(session.token);
    const allowedTools = tools.filter((tool) =>
      tool.connectionId === f.remoteMcp.connection.id
      || tool.connectionId === f.github.connection.id
      || tool.connectionId === f.googleWorkspace.connection.id);
    expect(allowedTools.map((tool) => tool.connectionId)).toEqual([f.remoteMcp.connection.id]);

    const remoteTool = allowedTools[0]!;
    await expect(gateway.executeTool({
      sessionToken: session.token,
      tool: remoteTool.name,
      parameters: { fact: "explicitly allowed" },
    })).resolves.toBeDefined();

    const otherDecision = await toolAccessPolicyService(db).decide({
      companyId: f.company.id,
      actor: { actorType: "agent", actorId: f.lowTrustAgent.id, agentId: f.lowTrustAgent.id },
      runContext: { heartbeatRunId: f.run.id, issueId: f.issue.id },
      request: {
        connectionId: f.github.connection.id,
        catalogEntryId: f.github.catalogEntry.id,
        toolName: f.github.catalogEntry.toolName,
      },
    });
    expect(otherDecision).toMatchObject({
      allowed: false,
      decision: "deny",
      reasonCode: "low_trust_default_deny",
    });
  });

  it("keeps the low-trust agent's own agent-target model connection serving adapter model calls while company-wide AI gateways are denied in the tool path", async () => {
    const f = await createCategoryFixture();
    expect(f.companyWideAiConnections).toHaveLength(5);
    expect(f.agentAiConnection).not.toBeNull();
    const policy = toolAccessPolicyService(db);
    for (const aiConnection of f.companyWideAiConnections) {
      await expect(policy.decide({
        companyId: f.company.id,
        actor: { actorType: "agent", actorId: f.lowTrustAgent.id, agentId: f.lowTrustAgent.id },
        runContext: { heartbeatRunId: f.run.id, issueId: f.issue.id },
        request: { connectionId: aiConnection.id, toolName: "model_gateway", arguments: {} },
      })).resolves.toMatchObject({
        allowed: false,
        decision: "deny",
        reasonCode: "low_trust_default_deny",
      });
    }
    const cwd = path.join(home, `project-${randomUUID().slice(0, 8)}`);
    await mkdir(cwd, { recursive: true });
    const runtime = await prepareManagedAiRuntime(db, {
      companyId: f.company.id,
      agentId: f.lowTrustAgent.id,
      responsibleUserId: f.userId,
      adapterType: "codex_local",
      binding: { provider: "openai", method: "api_key", mode: "responsible_user" },
      config: { cwd, model: "gpt-5.4" },
    });
    try {
      expect(runtime.attribution).toMatchObject({
        connectionId: f.agentAiConnection!.id,
        grantId: f.agentAiConnection!.grantId,
        provider: "openai",
      });
      expect(runtime.config.env.OPENAI_API_KEY).toBe("sk-low-trust-own-fixture");
    } finally {
      await runtime.cleanup();
    }
  });

  it("still lets an existing block policy win over an allow policy naming the low-trust agent", async () => {
    const f = await createCategoryFixture();
    const { gateway } = createGateway();
    await db.insert(toolPolicies).values([
      {
        companyId: f.company.id,
        name: "Block org memory",
        description: "Operator block.",
        policyType: "block",
        priority: 1,
        enabled: true,
        selectors: { connectionId: f.remoteMcp.connection.id },
      },
      {
        companyId: f.company.id,
        name: "Allow org memory to low-trust agent",
        description: "Lower-priority allow.",
        policyType: "allow",
        priority: 10,
        enabled: true,
        selectors: { agentId: f.lowTrustAgent.id, connectionId: f.remoteMcp.connection.id },
      },
    ]);
    const session = await gateway.createSession({
      companyId: f.company.id,
      agentId: f.lowTrustAgent.id,
      runId: f.run.id,
      issueId: f.issue.id,
    });
    const tools = await gateway.listToolsForSession(session.token);
    expect(tools.find((tool) => tool.connectionId === f.remoteMcp.connection.id)).toBeUndefined();
    const standardSession = await gateway.createSession({
      companyId: f.company.id,
      agentId: f.standardAgent.id,
      runId: f.standardRun.id,
    });
    const remoteTool = (await gateway.listToolsForSession(standardSession.token))
      .find((tool) => tool.connectionId === f.remoteMcp.connection.id);
    if (remoteTool) {
      await expect(gateway.executeTool({
        sessionToken: session.token,
        tool: remoteTool.name,
        parameters: {},
      })).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
    }
    const [blockedInvocation] = await db
      .select()
      .from(toolInvocations)
      .where(and(
        eq(toolInvocations.companyId, f.company.id),
        eq(toolInvocations.connectionId, f.remoteMcp.connection.id),
        eq(toolInvocations.agentId, f.lowTrustAgent.id),
      ));
    if (remoteTool) {
      expect(blockedInvocation).toMatchObject({
        policyDecision: "deny",
        status: "denied",
        errorCode: "deny_policy_block",
      });
    } else {
      const decision = await toolAccessPolicyService(db).decide({
        companyId: f.company.id,
        actor: { actorType: "agent", actorId: f.lowTrustAgent.id, agentId: f.lowTrustAgent.id },
        runContext: { heartbeatRunId: f.run.id, issueId: f.issue.id },
        request: {
          connectionId: f.remoteMcp.connection.id,
          catalogEntryId: f.remoteMcp.catalogEntry.id,
          toolName: f.remoteMcp.catalogEntry.toolName,
        },
      });
      expect(decision).toMatchObject({ allowed: false, decision: "deny", reasonCode: "deny_policy_block" });
    }
  });

  it("keeps a company approval policy in force when an allow names the low-trust agent, and still denies without the named allow", async () => {
    const f = await createCategoryFixture();
    const decide = () => toolAccessPolicyService(db).decide({
      companyId: f.company.id,
      actor: { actorType: "agent", actorId: f.lowTrustAgent.id, agentId: f.lowTrustAgent.id },
      runContext: { heartbeatRunId: f.run.id, issueId: f.issue.id },
      request: {
        connectionId: f.remoteMcp.connection.id,
        catalogEntryId: f.remoteMcp.catalogEntry.id,
        toolName: f.remoteMcp.catalogEntry.toolName,
      },
    });
    await db.insert(toolPolicies).values({
      companyId: f.company.id,
      name: "Approve org memory calls",
      description: "Company approval.",
      policyType: "require_approval",
      priority: 1,
      enabled: true,
      selectors: { connectionId: f.remoteMcp.connection.id },
    });
    // The approval alone names nobody, so it does not lift the low-trust default deny.
    expect(await decide()).toMatchObject({ allowed: false, reasonCode: "low_trust_default_deny" });
    await db.insert(toolPolicies).values({
      companyId: f.company.id,
      name: "Allow org memory to low-trust agent",
      description: "Lower-priority named allow.",
      policyType: "allow",
      priority: 10,
      enabled: true,
      selectors: { agentId: f.lowTrustAgent.id, connectionId: f.remoteMcp.connection.id },
    });
    // A named allow below the approval leads to approval, never to execution.
    expect(await decide()).toMatchObject({ allowed: false, reasonCode: "requires_approval_policy" });
  });

  it("does not expose company-wide MCP resources or prompts through a named gateway to a low-trust agent", async () => {
    const f = await createCategoryFixture();
    const { gateway } = createGateway();
    const [profile] = await db.insert(toolProfiles).values({
      companyId: f.company.id,
      profileKey: `named-context-${randomUUID()}`,
      name: "Named context gateway",
      status: "active",
    }).returning();
    await db.insert(toolProfileEntries).values({
      companyId: f.company.id,
      profileId: profile!.id,
      selectorType: "connection",
      effect: "include",
      connectionId: f.remoteMcp.connection.id,
    });
    const named = await gateway.createNamedGateway({
      companyId: f.company.id,
      body: {
        name: "Low trust context gateway",
        profileId: profile!.id,
        agentId: f.lowTrustAgent.id,
        issueId: f.issue.id,
      },
    });
    const token = await gateway.createNamedGatewayToken({
      companyId: f.company.id,
      gatewayId: named.id,
      body: { name: "Context client", clientLabel: "Context client", ownerNote: "" },
    });
    const listed = await gateway.executeContextForNamedGateway({
      gatewayPublicId: named.gatewayPublicId,
      bearerToken: token.token,
      method: "resources/list",
    });
    expect(listed.resources).toEqual([]);
  });

  it("lets an application block hide a named-allowed connection's MCP resources from a low-trust agent", async () => {
    const f = await createCategoryFixture();
    const { gateway } = createGateway();
    const [profile] = await db.insert(toolProfiles).values({
      companyId: f.company.id,
      profileKey: `named-context-block-${randomUUID()}`,
      name: "Named context gateway",
      status: "active",
    }).returning();
    await db.insert(toolProfileEntries).values({
      companyId: f.company.id,
      profileId: profile!.id,
      selectorType: "connection",
      effect: "include",
      connectionId: f.remoteMcp.connection.id,
    });
    await db.insert(toolPolicies).values({
      companyId: f.company.id,
      name: "Allow remote MCP to low-trust agent",
      description: "Named allow.",
      policyType: "allow",
      priority: 10,
      enabled: true,
      selectors: { agentId: f.lowTrustAgent.id, connectionId: f.remoteMcp.connection.id },
    });
    const named = await gateway.createNamedGateway({
      companyId: f.company.id,
      body: { name: "Low trust context gateway", profileId: profile!.id, agentId: f.lowTrustAgent.id, issueId: f.issue.id },
    });
    const token = await gateway.createNamedGatewayToken({
      companyId: f.company.id,
      gatewayId: named.id,
      body: { name: "Context client", clientLabel: "Context client", ownerNote: "" },
    });
    const list = async () => (await gateway.executeContextForNamedGateway({
      gatewayPublicId: named.gatewayPublicId,
      bearerToken: token.token,
      method: "resources/list",
    })) as { resources: unknown[] };
    // The named allow alone lets the agent see the connection's resources.
    expect((await list()).resources.length).toBeGreaterThan(0);
    // A company approval ahead of the named allow hides them too: resources have no approval step.
    const [approval] = await db.insert(toolPolicies).values({
      companyId: f.company.id,
      name: "Approve remote MCP use",
      description: "Company approval.",
      policyType: "require_approval",
      priority: 1,
      enabled: true,
      selectors: { connectionId: f.remoteMcp.connection.id },
    }).returning();
    expect((await list()).resources).toEqual([]);
    await db.delete(toolPolicies).where(eq(toolPolicies.id, approval!.id));
    expect((await list()).resources.length).toBeGreaterThan(0);
    await db.insert(toolPolicies).values({
      companyId: f.company.id,
      name: "Block the remote MCP application",
      description: "Application block.",
      policyType: "block",
      priority: 1,
      enabled: true,
      selectors: { applicationKey: "remote-mcp" },
    });
    expect((await list()).resources).toEqual([]);
  });

  it("denies a company-wide tool to an agent hired with nested low-trust settings in its list and its call", async () => {
    const f = await createCategoryFixture();
    const { gateway } = createGateway();
    const nestedAgent = await db.insert(agents).values({
      companyId: f.company.id,
      name: `Nested low trust agent ${randomUUID().slice(0, 8)}`,
      role: "engineer",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {
        authorizationPolicy: {
          trustPreset: "low_trust_review",
          trustBoundary: { mode: "low_trust_review", companyId: f.company.id, rootIssueId: f.issue.id },
        },
        canCreateAgents: false,
        canCreateSkills: true,
      },
    }).returning().then((rows) => rows[0]!);
    const nestedRun = await db.insert(heartbeatRuns).values({
      companyId: f.company.id,
      agentId: nestedAgent.id,
      invocationSource: "assignment",
      status: "running",
      contextSnapshot: { issueId: f.issue.id },
    }).returning().then((rows) => rows[0]!);
    const standardSession = await gateway.createSession({
      companyId: f.company.id,
      agentId: f.standardAgent.id,
      runId: f.standardRun.id,
    });
    const remoteTool = (await gateway.listToolsForSession(standardSession.token))
      .find((tool) => tool.connectionId === f.remoteMcp.connection.id);
    expect(remoteTool).toBeDefined();

    const nestedSession = await gateway.createSession({
      companyId: f.company.id,
      agentId: nestedAgent.id,
      runId: nestedRun.id,
      issueId: f.issue.id,
    });
    const nestedTools = await gateway.listToolsForSession(nestedSession.token);
    expect(nestedTools.find((tool) => tool.connectionId === f.remoteMcp.connection.id)).toBeUndefined();
    await expect(gateway.executeTool({
      sessionToken: nestedSession.token,
      tool: remoteTool!.name,
      parameters: { fact: "nested low trust" },
    })).rejects.toMatchObject({ status: 403, reasonCode: "low_trust_default_deny" });
  });

  it("denies a company-wide tool and MCP resources or prompts to an agent-bound named gateway client", async () => {
    const f = await createCategoryFixture();
    const { gateway } = createGateway();
    const standardSession = await gateway.createSession({
      companyId: f.company.id,
      agentId: f.standardAgent.id,
      runId: f.standardRun.id,
    });
    const remoteTool = (await gateway.listToolsForSession(standardSession.token))
      .find((tool) => tool.connectionId === f.remoteMcp.connection.id);
    expect(remoteTool).toBeDefined();

    const [profile] = await db.insert(toolProfiles).values({
      companyId: f.company.id,
      profileKey: `named-agent-bound-${randomUUID()}`,
      name: "Agent-bound context gateway",
      status: "active",
    }).returning();
    await db.insert(toolProfileEntries).values({
      companyId: f.company.id,
      profileId: profile!.id,
      selectorType: "connection",
      effect: "include",
      connectionId: f.remoteMcp.connection.id,
    });
    const named = await gateway.createNamedGateway({
      companyId: f.company.id,
      body: {
        name: "Agent-bound context gateway",
        profileId: profile!.id,
        agentId: f.lowTrustAgent.id,
        issueId: f.issue.id,
      },
    });
    const token = await gateway.createNamedGatewayToken({
      companyId: f.company.id,
      gatewayId: named.id,
      body: { name: "Agent-bound client", clientLabel: "Agent-bound client", ownerNote: "" },
    });

    const listed = await gateway.listToolsForNamedGateway({
      gatewayPublicId: named.gatewayPublicId,
      bearerToken: token.token,
    });
    expect(listed.find((tool) => tool.connectionId === f.remoteMcp.connection.id)).toBeUndefined();
    await expect(gateway.executeTool({
      gatewayPublicId: named.gatewayPublicId,
      sessionToken: token.token,
      tool: remoteTool!.name,
      parameters: { fact: "named low trust" },
    })).rejects.toMatchObject({ status: 403, reasonCode: "low_trust_default_deny" });

    const context = (
      method: "resources/list" | "resources/read" | "prompts/list" | "prompts/get",
      params?: Record<string, unknown>,
    ) => gateway.executeContextForNamedGateway({
      gatewayPublicId: named.gatewayPublicId,
      bearerToken: token.token,
      method,
      params,
    });
    await expect(context("resources/list")).resolves.toEqual({ resources: [] });
    await expect(context("prompts/list")).resolves.toEqual({ prompts: [] });
    const resourceUri = `paperclip-resource://${f.remoteMcp.connection.id}/${Buffer.from("fixture://org-memory/1").toString("base64url")}`;
    await expect(context("resources/read", { uri: resourceUri }))
      .rejects.toMatchObject({ status: 404, reasonCode: "mcp_resource_not_found" });
    const promptName = `paperclip-prompt://${f.remoteMcp.connection.id}/${Buffer.from("summarize").toString("base64url")}`;
    await expect(context("prompts/get", { name: promptName }))
      .rejects.toMatchObject({ status: 404, reasonCode: "mcp_prompt_not_found" });
  });

  it("completes a low-trust agent's Ask-first grant and lets it use the tool, while an explicit block still denies after the grant", async () => {
    const f = await createCategoryFixture({ withAi: false });
    const { gateway } = createGateway();
    const writeEntry = await db.insert(toolCatalogEntries).values({
      companyId: f.company.id,
      applicationId: f.remoteMcp.application.id,
      connectionId: f.remoteMcp.connection.id,
      entryKind: "tool",
      name: "remember_org_fact_write",
      toolName: "remember_org_fact_write",
      title: "remember_org_fact_write",
      riskLevel: "write",
      isReadOnly: false,
      status: "active",
      versionHash: randomUUID(),
      schemaHash: randomUUID(),
    }).returning().then((rows) => rows[0]!);
    const intent = connectionIntentService(db);
    const claims = {
      sub: f.lowTrustAgent.id,
      company_id: f.company.id,
      run_id: f.run.id,
      responsible_user_id: f.userId,
    };
    const requested = await intent.request(claims, `connection:${f.remoteMcp.connection.id}`, {
      connectionId: f.remoteMcp.connection.id,
      toolNames: [writeEntry.toolName],
    });
    const loaded = await intent.loadIntent(requested.interactionId!);
    expect(loaded.interaction).toMatchObject({
      payload: {
        accessRequest: {
          connectionId: f.remoteMcp.connection.id,
          tools: [{ catalogEntryId: writeEntry.id, permission: "ask_first" }],
        },
      },
    });
    await expect(intent.complete(requested.interactionId!, f.remoteMcp.connection.id, f.userId, { canManageOrganizationGrant: true }))
      .resolves.toMatchObject({ status: "accepted" });

    const session = await gateway.createSession({
      companyId: f.company.id,
      agentId: f.lowTrustAgent.id,
      runId: f.run.id,
      issueId: f.issue.id,
    });
    const grantedTool = (await gateway.listToolsForSession(session.token))
      .find((tool) => tool.connectionId === f.remoteMcp.connection.id && tool.name.includes("remember-org-fact-write"));
    expect(grantedTool).toBeDefined();
    await expect(gateway.executeTool({
      sessionToken: session.token,
      tool: grantedTool!.name,
      parameters: { fact: "granted" },
    })).rejects.toMatchObject({ status: 409, reasonCode: "approval_required" });
    const [actionRequest] = await db
      .select()
      .from(toolActionRequests)
      .where(eq(toolActionRequests.companyId, f.company.id));
    expect(actionRequest).toMatchObject({ status: "pending", invocationId: expect.any(String) });
    const approvedAt = new Date();
    await db.update(issueThreadInteractions).set({
      status: "accepted", resolvedByUserId: f.userId, resolvedAt: approvedAt, updatedAt: approvedAt,
    }).where(eq(issueThreadInteractions.id, actionRequest!.interactionId!));
    await db.update(toolActionRequests).set({
      status: "approved", resolvedByUserId: f.userId, resolvedAt: approvedAt, updatedAt: approvedAt,
    }).where(eq(toolActionRequests.id, actionRequest!.id));
    await db.update(toolInvocations).set({ approvalState: "approved", updatedAt: approvedAt })
      .where(eq(toolInvocations.id, actionRequest!.invocationId));
    await expect(gateway.executeTool({
      sessionToken: session.token,
      tool: grantedTool!.name,
      parameters: { fact: "granted" },
      approvedActionRequestId: actionRequest!.id,
    })).resolves.toMatchObject({ status: "completed" });

    await db.insert(toolPolicies).values({
      companyId: f.company.id,
      name: "Block the granted write tool",
      description: "Explicit block after the grant.",
      policyType: "block",
      priority: 1,
      enabled: true,
      selectors: { connectionId: f.remoteMcp.connection.id, catalogEntryId: writeEntry.id },
    });
    await expect(gateway.executeTool({
      sessionToken: session.token,
      tool: grantedTool!.name,
      parameters: { fact: "blocked" },
    })).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
  });

  it("applies a provider-type restriction to a named gateway's resources and prompts", async () => {
    const f = await createCategoryFixture({ withAi: false });
    const { gateway } = createGateway();
    const [profile] = await db.insert(toolProfiles).values({
      companyId: f.company.id,
      profileKey: `named-provider-${randomUUID()}`,
      name: "Named provider gateway",
      status: "active",
    }).returning();
    await db.insert(toolProfileEntries).values({
      companyId: f.company.id,
      profileId: profile!.id,
      selectorType: "connection",
      effect: "include",
      connectionId: f.remoteMcp.connection.id,
    });
    await db.insert(toolPolicies).values({
      companyId: f.company.id,
      name: "Allow remote MCP to low-trust agent",
      description: "Named allow.",
      policyType: "allow",
      priority: 10,
      enabled: true,
      selectors: { agentId: f.lowTrustAgent.id, connectionId: f.remoteMcp.connection.id },
    });
    const named = await gateway.createNamedGateway({
      companyId: f.company.id,
      body: { name: "Low trust provider gateway", profileId: profile!.id, agentId: f.lowTrustAgent.id, issueId: f.issue.id },
    });
    const token = await gateway.createNamedGatewayToken({
      companyId: f.company.id,
      gatewayId: named.id,
      body: { name: "Context client", clientLabel: "Context client", ownerNote: "" },
    });
    const context = (
      method: "resources/list" | "resources/read" | "prompts/list" | "prompts/get",
      params?: Record<string, unknown>,
    ) => gateway.executeContextForNamedGateway({
      gatewayPublicId: named.gatewayPublicId,
      bearerToken: token.token,
      method,
      params,
    });
    const resources = await context("resources/list");
    const prompts = await context("prompts/list");
    const resource = (resources.resources as Array<{ uri: string }>)[0]!;
    const prompt = (prompts.prompts as Array<{ name: string }>)[0]!;
    expect(resource.uri).toBeTruthy();
    expect(prompt.name).toBeTruthy();
    expect(await context("resources/read", { uri: resource.uri }))
      .toMatchObject({ contents: [{ uri: resource.uri, text: "fixture resource" }] });
    expect(await context("prompts/get", { name: prompt.name }))
      .toMatchObject({ messages: [{ role: "user" }] });

    await db.insert(toolPolicies).values({
      companyId: f.company.id,
      name: "Restrict remote HTTP MCP",
      description: "Provider-type restriction.",
      policyType: "block",
      priority: 1,
      enabled: true,
      selectors: { connectionId: f.remoteMcp.connection.id },
      conditions: { trustBoundary: { remoteHttpOnly: true } },
    });
    expect((await context("resources/list")).resources).toEqual([]);
    expect((await context("prompts/list")).prompts).toEqual([]);
    await expect(context("resources/read", { uri: resource.uri }))
      .rejects.toMatchObject({ status: 404, reasonCode: "mcp_resource_not_found" });
    await expect(context("prompts/get", { name: prompt.name }))
      .rejects.toMatchObject({ status: 404, reasonCode: "mcp_prompt_not_found" });
  });

  it("restores the base system actor for a board-issued named gateway client, hiding built-in issue tools from a standard agent's client while denying a low-trust agent's client its company-wide tool", async () => {
    const f = await createCategoryFixture({ withAi: false });
    await db.insert(principalPermissionGrants).values({
      companyId: f.company.id,
      principalType: "agent",
      principalId: f.standardAgent.id,
      permissionKey: "tools:use",
      scope: null,
    });
    const { gateway, calls } = createGateway();
    const [profile] = await db.insert(toolProfiles).values({
      companyId: f.company.id,
      profileKey: `named-scoped-${randomUUID()}`,
      name: "Named scoped gateway profile",
      status: "active",
    }).returning();
    await db.insert(toolProfileEntries).values({
      companyId: f.company.id,
      profileId: profile!.id,
      selectorType: "connection",
      effect: "include",
      connectionId: f.remoteMcp.connection.id,
    });
    const boardClientFor = async (agentId: string, name: string) => {
      const named = await gateway.createNamedGateway({
        companyId: f.company.id,
        body: { name, profileId: profile!.id, agentId, issueId: f.issue.id },
      });
      const token = await gateway.createNamedGatewayToken({
        companyId: f.company.id,
        gatewayId: named.id,
        body: { name: `${name} client`, clientLabel: `${name} client`, ownerNote: "" },
      });
      return { named, token: token.token };
    };

    const standardClient = await boardClientFor(f.standardAgent.id, "Standard bound gateway");
    const standardTools = await gateway.listToolsForNamedGateway({
      gatewayPublicId: standardClient.named.gatewayPublicId,
      bearerToken: standardClient.token,
    });
    expect(standardTools.find((tool) => tool.connectionId === f.remoteMcp.connection.id)).toBeDefined();
    expect(standardTools.filter((tool) => tool.providerType === "paperclip_self")).toEqual([]);
    expect(standardTools.map((tool) => tool.name)).not.toContain("paperclip-self:get_issue_context");
    await expect(gateway.executeTool({
      gatewayPublicId: standardClient.named.gatewayPublicId,
      sessionToken: standardClient.token,
      tool: "paperclip-self:get_issue_context",
      parameters: { issueId: f.issue.id },
    })).rejects.toMatchObject({ status: 403 });
    expect(calls.filter((call) => call.method === "tools/call")).toHaveLength(0);

    const lowTrustClient = await boardClientFor(f.lowTrustAgent.id, "Low trust bound gateway");
    const lowTrustTools = await gateway.listToolsForNamedGateway({
      gatewayPublicId: lowTrustClient.named.gatewayPublicId,
      bearerToken: lowTrustClient.token,
    });
    expect(lowTrustTools.find((tool) => tool.connectionId === f.remoteMcp.connection.id)).toBeUndefined();
    const standardSession = await gateway.createSession({
      companyId: f.company.id,
      agentId: f.standardAgent.id,
      runId: f.standardRun.id,
    });
    const remoteTool = (await gateway.listToolsForSession(standardSession.token))
      .find((tool) => tool.connectionId === f.remoteMcp.connection.id);
    expect(remoteTool).toBeDefined();
    await expect(gateway.executeTool({
      gatewayPublicId: lowTrustClient.named.gatewayPublicId,
      sessionToken: lowTrustClient.token,
      tool: remoteTool!.name,
      parameters: { fact: "low trust bound client" },
    })).rejects.toMatchObject({ status: 403, reasonCode: "low_trust_default_deny" });
  });

  it("treats a hire with top-level standard trustPreset and nested low_trust_review authorizationPolicy as low trust", async () => {
    const f = await createCategoryFixture({ withAi: false });
    const created = await createAgentLifecycle(db).requestHire(f.company.id, {
      name: `Masked low trust hire ${randomUUID().slice(0, 8)}`,
      role: "engineer",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {
        trustPreset: "standard",
        authorizationPolicy: { trustPreset: "low_trust_review" },
      },
    });
    const [stored] = await db.select({ permissions: agents.permissions }).from(agents)
      .where(eq(agents.id, created.id));
    expect(stored?.permissions).toMatchObject({ canCreateAgents: false });
    expect(normalizeAgentPermissions(stored?.permissions, { role: "engineer" }).canCreateAgents).toBe(false);
    expect(await db.select().from(principalPermissionGrants)
      .where(eq(principalPermissionGrants.principalId, created.id))).toEqual([]);
    const decision = await toolAccessPolicyService(db).decide({
      companyId: f.company.id,
      actor: { actorType: "agent", actorId: created.id, agentId: created.id },
      runContext: {},
      request: {
        connectionId: f.remoteMcp.connection.id,
        catalogEntryId: f.remoteMcp.catalogEntry.id,
        toolName: f.remoteMcp.catalogEntry.toolName,
      },
    });
    expect(decision).toMatchObject({
      allowed: false,
      decision: "deny",
      reasonCode: "low_trust_default_deny",
    });
  });

  it("fails closed and hides resources or prompts when the checked agent row is missing", async () => {
    const f = await createCategoryFixture({ withAi: false });
    const policy = toolAccessPolicyService(db);
    const contextInput = {
      companyId: f.company.id,
      connectionId: f.remoteMcp.connection.id,
      applicationId: f.remoteMcp.application.id,
      applicationKey: "remote-mcp",
      providerType: "mcp_remote_http",
      connectionTransport: "mcp_remote",
    };
    await expect(policy.lowTrustConnectionContextAllowed({
      ...contextInput,
      agentId: f.standardAgent.id,
    })).resolves.toBe(true);
    await expect(policy.lowTrustConnectionContextAllowed({
      ...contextInput,
      agentId: randomUUID(),
    })).resolves.toBe(false);
  });

  it("lets a low-trust agent grant and call a non-ask-first read tool on a company-wide install, while an explicit block added after still denies", async () => {
    const f = await createCategoryFixture({ withAi: false });
    const { gateway, calls } = createGateway();
    const readEntry = await db.insert(toolCatalogEntries).values({
      companyId: f.company.id,
      applicationId: f.remoteMcp.application.id,
      connectionId: f.remoteMcp.connection.id,
      entryKind: "tool",
      name: "remember_org_fact_read",
      toolName: "remember_org_fact_read",
      title: "remember_org_fact_read",
      riskLevel: "read",
      isReadOnly: true,
      status: "active",
      versionHash: randomUUID(),
      schemaHash: randomUUID(),
    }).returning().then((rows) => rows[0]!);
    const intent = connectionIntentService(db);
    const claims = {
      sub: f.lowTrustAgent.id,
      company_id: f.company.id,
      run_id: f.run.id,
      responsible_user_id: f.userId,
    };
    const requested = await intent.request(claims, `connection:${f.remoteMcp.connection.id}`, {
      connectionId: f.remoteMcp.connection.id,
      toolNames: [readEntry.toolName],
    });
    const loaded = await intent.loadIntent(requested.interactionId!);
    expect(loaded.interaction).toMatchObject({
      payload: {
        accessRequest: {
          connectionId: f.remoteMcp.connection.id,
          tools: [{ catalogEntryId: readEntry.id, permission: "allowed" }],
        },
      },
    });
    await expect(intent.complete(requested.interactionId!, f.remoteMcp.connection.id, f.userId, { canManageOrganizationGrant: true }))
      .resolves.toMatchObject({ status: "accepted" });

    const [allowPolicy] = await db.select().from(toolPolicies).where(and(
      eq(toolPolicies.companyId, f.company.id),
      eq(toolPolicies.name, `connection-intent-allow:${f.lowTrustAgent.id}:${readEntry.id}`),
    ));
    expect(allowPolicy).toMatchObject({
      policyType: "allow",
      enabled: true,
      selectors: { connectionId: f.remoteMcp.connection.id, catalogEntryId: readEntry.id },
      conditions: { actor: { agentId: f.lowTrustAgent.id } },
    });

    const session = await gateway.createSession({
      companyId: f.company.id,
      agentId: f.lowTrustAgent.id,
      runId: f.run.id,
      issueId: f.issue.id,
    });
    const listed = await gateway.listToolsForSession(session.token);
    const grantedTool = listed.find((tool) => tool.catalogEntryId === readEntry.id);
    expect(grantedTool).toBeDefined();
    const callsBefore = calls.filter((call) => call.method === "tools/call").length;
    await expect(gateway.executeTool({
      sessionToken: session.token,
      tool: grantedTool!.name,
      parameters: { fact: "read grant" },
    })).resolves.toMatchObject({ status: "completed" });
    expect(calls.filter((call) => call.method === "tools/call").length).toBe(callsBefore + 1);

    await db.insert(toolPolicies).values({
      companyId: f.company.id,
      name: "Block the granted read tool",
      description: "Explicit block after the grant.",
      policyType: "block",
      priority: 1,
      enabled: true,
      selectors: { connectionId: f.remoteMcp.connection.id, catalogEntryId: readEntry.id },
    });
    await expect(gateway.executeTool({
      sessionToken: session.token,
      tool: grantedTool!.name,
      parameters: { fact: "blocked" },
    })).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
  });

  it("removes a low-trust agent's named allow when its granted tool is taken out of the agent's grant, so the company-wide default deny applies again", async () => {
    const f = await createCategoryFixture({ withAi: false });
    const { gateway, calls } = createGateway();
    const readEntry = await db.insert(toolCatalogEntries).values({
      companyId: f.company.id,
      applicationId: f.remoteMcp.application.id,
      connectionId: f.remoteMcp.connection.id,
      entryKind: "tool",
      name: "remember_org_fact_revoked",
      toolName: "remember_org_fact_revoked",
      title: "remember_org_fact_revoked",
      riskLevel: "read",
      isReadOnly: true,
      status: "active",
      versionHash: randomUUID(),
      schemaHash: randomUUID(),
    }).returning().then((rows) => rows[0]!);
    const intent = connectionIntentService(db);
    const claims = { sub: f.lowTrustAgent.id, company_id: f.company.id, run_id: f.run.id, responsible_user_id: f.userId };
    const requested = await intent.request(claims, `connection:${f.remoteMcp.connection.id}`, {
      connectionId: f.remoteMcp.connection.id,
      toolNames: [readEntry.toolName],
    });
    await expect(intent.complete(requested.interactionId!, f.remoteMcp.connection.id, f.userId, { canManageOrganizationGrant: true }))
      .resolves.toMatchObject({ status: "accepted" });
    const allowName = `connection-intent-allow:${f.lowTrustAgent.id}:${readEntry.id}`;
    const allowRows = () => db.select().from(toolPolicies).where(and(
      eq(toolPolicies.companyId, f.company.id), eq(toolPolicies.name, allowName)));
    expect(await allowRows()).toHaveLength(1);

    const session = await gateway.createSession({ companyId: f.company.id, agentId: f.lowTrustAgent.id, runId: f.run.id, issueId: f.issue.id });
    const granted = (await gateway.listToolsForSession(session.token)).find((tool) => tool.catalogEntryId === readEntry.id);
    expect(granted).toBeDefined();
    await expect(gateway.executeTool({ sessionToken: session.token, tool: granted!.name, parameters: { fact: "before" } }))
      .resolves.toMatchObject({ status: "completed" });

    // Take the tool out of the agent's grant the way the product does: delete its entry in the
    // agent's connection-intent profile.
    const [profile] = await db.select().from(toolProfiles).where(and(
      eq(toolProfiles.companyId, f.company.id),
      eq(toolProfiles.profileKey, `connection-intent:${f.remoteMcp.connection.id}:${f.lowTrustAgent.id}`),
    ));
    expect(profile).toBeDefined();
    const [entry] = await db.select().from(toolProfileEntries).where(and(
      eq(toolProfileEntries.companyId, f.company.id),
      eq(toolProfileEntries.profileId, profile!.id),
      eq(toolProfileEntries.catalogEntryId, readEntry.id),
    ));
    expect(entry).toBeDefined();
    await toolAccessService(db).deleteProfileEntry(entry!.id);

    expect(await allowRows()).toHaveLength(0);
    const callsBefore = calls.filter((call) => call.method === "tools/call").length;
    const after = await gateway.executeTool({ sessionToken: session.token, tool: granted!.name, parameters: { fact: "after" } })
      .then(() => null, (error: { status?: number }) => error);
    expect(after?.status).toBeGreaterThanOrEqual(400);
    expect(calls.filter((call) => call.method === "tools/call").length).toBe(callsBefore);
  });
});
