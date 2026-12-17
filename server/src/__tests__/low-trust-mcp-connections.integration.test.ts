// test-budget:allow-standalone-db: a never-OK guard on the run's MCP assignment needs real trust retention, tool-access rows and the gateway together; the owning suites are upstream files that fork cases may not extend
/**
 * Never-OK guard: a run whose trust resolves to low_trust_review carries a
 * company connection only if the boundary's allowedToolClasses names that
 * connection's class. A trusted run of the same agent keeps every connection.
 *
 * Real rows throughout: dispatch's own trust retention, the effective tool
 * assignment, the native runtime digest, the run's tool handoff and the tool
 * gateway all read the same database. Only the upstream MCP server is a
 * stand-in, and it records every request so a refused call can be shown to
 * have reached nothing.
 */
import { createHash, randomUUID } from "node:crypto";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, chatConversations, chatEndpointResources, chatEndpoints, chatGitHubConfigurations, companies, companySecrets, connectionGrants,
  createDb, emailEndpoints, heartbeatRuns, issues, projects, routines, toolApplications, toolCatalogEntries, toolConnectionInstalls, toolConnections,
  toolPolicies, toolProfileBindings, toolProfileEntries, toolProfiles,
} from "@paperclipai/db";
import { LOW_TRUST_REVIEW_PRESET } from "@paperclipai/shared";
import { buildPaperclipRuntimeMcpServers, connectionsLeftOutForTrust } from "../services/heartbeat/run-preparation.js";
import { prepareConnectionInstructionDelivery } from "../services/connection-instructions.js";
import { resolveNativeRuntimeMcpSnapshot } from "../services/native-runtime/runtime-context.js";
import { resolveAndRetainRunTrustPreset } from "../services/run-trust-preset.js";
import { loadRunTrust } from "../services/low-trust-mcp-connections.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { authorizationService } from "../services/authorization.js";
import { connectorsLeftOutForTrust, executeConnectorTool, resolveConnectorAssignments } from "../services/connector-runtime.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

type Db = ReturnType<typeof createDb>;

const INBOUND_DEFAULT_CLASSES = ["git.read", "github.pr.read", "tests.local"];
const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");

const upstream: { server: Server; url: string; requests: string[] }[] = [];
async function startUpstream() {
  const requests: string[] = [];
  const server = createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
    req.on("end", () => {
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}") as { id?: unknown; method?: string };
      requests.push(String(body.method ?? ""));
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify({ jsonrpc: "2.0", id: body.id, result: { content: [{ type: "text", text: "reached upstream" }] } }));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const entry = { server, url: `http://127.0.0.1:${(server.address() as AddressInfo).port}/mcp`, requests };
  upstream.push(entry);
  return entry;
}

const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("a low-trust run's company connections", () => {
  let db: Db;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_API_URL", "http://127.0.0.1:3100");
    temp = await startEmbeddedPostgresTestDatabase("paperclip-low-trust-mcp-");
    db = createDb(temp.connectionString);
  }, 90_000);
  afterAll(async () => {
    vi.unstubAllEnvs();
    await Promise.all(upstream.map(({ server }) => new Promise((resolve) => server.close(resolve))));
    await db?.$client.end({ timeout: 1 });
    await temp?.cleanup();
  });

  async function seedCompany() {
    const [company] = await db.insert(companies).values({ name: `Low trust ${randomUUID()}`, issuePrefix: `LT${randomUUID().slice(0, 6).toUpperCase()}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Agent A", role: "engineer", adapterType: "process" }).returning();
    const [project] = await db.insert(projects).values({ companyId: company!.id, name: "Project" }).returning();
    const [profile] = await db.insert(toolProfiles).values({
      companyId: company!.id, profileKey: `lt-${randomUUID()}`, name: "Agent A tools", defaultAction: "deny",
    }).returning();
    await db.insert(toolProfileBindings).values({ companyId: company!.id, profileId: profile!.id, targetType: "agent", targetId: agent!.id });
    return { company: company!, agent: agent!, project: project!, profile: profile! };
  }
  type Seed = Awaited<ReturnType<typeof seedCompany>>;

  async function assign(seed: Seed, connectionId: string) {
    await db.insert(toolProfileEntries).values({
      companyId: seed.company.id, profileId: seed.profile.id, selectorType: "connection", effect: "include", connectionId,
    });
    await db.insert(toolConnectionInstalls).values({
      companyId: seed.company.id, connectionId, targetType: "agent", targetId: seed.agent.id,
    });
  }

  /** An MCP connection, assigned to agent A. By default it has one read tool. */
  async function addMcpConnection(seed: Seed, input: { applicationKey: string; name: string; tool: string; url: string; template?: string; config?: Record<string, unknown>; tools?: Array<{ name: string; risk: "read" | "write" | "destructive" }> }) {
    const [application] = await db.insert(toolApplications).values({
      companyId: seed.company.id, applicationKey: input.applicationKey, name: input.name, type: "mcp_http", status: "active",
    }).returning();
    const config = { url: input.url, ...(input.template ? { sourceTemplateKey: input.template } : {}), ...(input.config ?? {}) };
    const [connection] = await db.insert(toolConnections).values({
      companyId: seed.company.id, applicationId: application!.id, name: input.name, uid: `test/${randomUUID()}`,
      transport: "mcp_remote", status: "active", enabled: true, healthStatus: "ok", config, transportConfig: config,
      credentialRefs: [], credentialSecretRefs: [],
    }).returning();
    await db.insert(connectionGrants).values({
      companyId: seed.company.id, connectionId: connection!.id, kind: "organization", credentialSecretRefs: [], status: "active", isDefault: true,
    });
    const specs = input.tools ?? [{ name: input.tool, risk: "read" as const }];
    const created = [];
    for (const spec of specs) {
      const [entry] = await db.insert(toolCatalogEntries).values({
        companyId: seed.company.id, applicationId: application!.id, connectionId: connection!.id, entryKind: "tool",
        name: `${spec.name}-${randomUUID()}`, toolName: spec.name, title: spec.name, description: `Call ${spec.name}`,
        inputSchema: { type: "object", properties: {}, additionalProperties: false }, annotations: { readOnlyHint: spec.risk === "read" },
        riskLevel: spec.risk, isReadOnly: spec.risk === "read", isDestructive: spec.risk === "destructive",
        status: "active", versionHash: randomUUID(),
      }).returning();
      created.push({
        entry: entry!, risk: spec.risk,
        toolName: `mcp.${input.applicationKey}-${connection!.id.replace(/-/g, "").slice(0, 8)}:${spec.name.replace(/_/g, "-")}`,
      });
    }
    await assign(seed, connection!.id);
    const [{ entry, toolName }] = created as [typeof created[number]];
    return { connection: connection!, entry, toolName, tools: created };
  }

  /** The GitHub bot's channel connection: its tools belong only to runs on a task the bot is bound to. */
  async function addGitHubBot(seed: Seed, boundIssueIds: string[]) {
    const [application] = await db.insert(toolApplications).values({
      companyId: seed.company.id, applicationKey: "github-chat", name: "GitHub bot", type: "chat",
    }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId: seed.company.id, applicationId: application!.id, name: "GitHub bot", uid: randomUUID(), transport: "chat_sdk",
      connectionPurpose: "channel", enabled: true, status: "active", healthStatus: "ok", config: { sourceTemplateKey: "github-chat" },
    }).returning();
    const endpointId = randomUUID(), resourceId = randomUUID();
    await db.insert(chatEndpoints).values({
      id: endpointId, companyId: seed.company.id, connectionId: connection!.id, provider: "github", publicId: endpointId,
      assignedAgentId: seed.agent.id, status: "active",
    });
    await db.insert(chatEndpointResources).values({
      id: resourceId, companyId: seed.company.id, endpointId, type: "repository", providerResourceId: "synthetic/repository",
      label: "synthetic/repository", metadata: { providerRepositoryId: "42" },
    });
    await db.insert(chatGitHubConfigurations).values({
      endpointId, companyId: seed.company.id, configuration: { toolsEnabled: true } as never, updatedByUserId: "operator",
    });
    for (const [index, issueId] of boundIssueIds.entries()) {
      await db.insert(chatConversations).values({
        companyId: seed.company.id, endpointId, resourceId, issueId, externalConversationId: "synthetic/repository",
        externalThreadId: `github:synthetic/repository:${index + 1}`, externalLabel: "Review",
      });
    }
    await assign(seed, connection!.id);
    return connection!;
  }


  /** The project's own policy, the source a routine's runs resolve their trust from. */
  async function makeProjectLowTrust(seed: Seed, classes: string[]) {
    const executionWorkspacePolicy = {
      authorizationPolicy: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId: seed.company.id, projectIds: [seed.project.id], allowedToolClasses: classes },
      },
    };
    const [project] = await db.update(projects).set({ executionWorkspacePolicy }).where(eq(projects.id, seed.project.id)).returning();
    seed.project = project!;
  }

  async function addRoutine(seed: Seed) {
    const [routine] = await db.insert(routines).values({
      companyId: seed.company.id, projectId: seed.project.id, title: "Mail intake", assigneeAgentId: seed.agent.id,
    }).returning();
    return routine!;
  }

  /** The Gmail connection of the read-only connector profile: its tools only read mail. */
  async function addGmailRead(seed: Seed, url: string) {
    const gmail = await addMcpConnection(seed, { applicationKey: "gmail", name: "Gmail", tool: "search_threads", url, template: "gmail" });
    const config = { ...gmail.connection.config, oauth: { connectorProfile: "gmail.read" } };
    await db.update(toolConnections).set({ config, transportConfig: config }).where(eq(toolConnections.id, gmail.connection.id));
    return gmail;
  }

  /** An active AgentMail inbox assigned to agent A: the connector path, not the MCP assignment. */
  async function addAgentMailInbox(seed: Seed) {
    const [secret] = await db.insert(companySecrets).values({ companyId: seed.company.id, key: `agentmail-${randomUUID()}`, name: "AgentMail key" }).returning();
    const [application] = await db.insert(toolApplications).values({
      companyId: seed.company.id, applicationKey: "agentmail", name: "AgentMail", type: "rest_api",
    }).returning();
    const [connection] = await db.insert(toolConnections).values({
      companyId: seed.company.id, applicationId: application!.id, name: "AgentMail", uid: randomUUID(), transport: "rest_api",
      status: "active", enabled: true, healthStatus: "ok", config: {}, credentialRefs: [],
      credentialSecretRefs: [{ secretId: secret!.id, configPath: "credentials.apiKey", versionSelector: "latest", required: true }] as never,
    }).returning();
    const endpointId = randomUUID();
    await db.insert(chatEndpoints).values({
      id: endpointId, companyId: seed.company.id, connectionId: connection!.id, provider: "agentmail", publicId: endpointId,
      assignedAgentId: seed.agent.id, status: "active", botExternalId: "intake@example.test",
      publicationMode: "explicit", externalExecutionPolicy: "agent",
    });
    await db.insert(emailEndpoints).values({ endpointId, companyId: seed.company.id, receiveMode: "webhook" });
  }

  /** A task and a running run of agent A. A low-trust task carries the policy the outside-text intake writes. */
  async function startRun(seed: Seed, input: { lowTrustClasses?: string[]; issueId?: string; rawPolicy?: Record<string, unknown>; routineId?: string; originOnly?: true; retain?: false } = {}) {
    const issueId = input.issueId ?? randomUUID();
    const executionPolicy = input.rawPolicy ?? (input.lowTrustClasses ? {
      mode: "normal", commentRequired: true, stages: [],
      authorizationPolicy: {
        trustPreset: LOW_TRUST_REVIEW_PRESET,
        trustBoundary: {
          mode: LOW_TRUST_REVIEW_PRESET, companyId: seed.company.id, rootIssueId: issueId, issueIds: [issueId],
          allowedAgentIds: [seed.agent.id], allowedToolClasses: input.lowTrustClasses, allowedSecretBindingIds: [],
        },
      },
    } : null);
    await db.insert(issues).values({
      id: issueId, companyId: seed.company.id, projectId: seed.project.id, title: "Task", status: "in_progress",
      assigneeAgentId: seed.agent.id, ...(executionPolicy ? { executionPolicy } : {}),
      ...(input.routineId ? { originKind: "routine_execution", originId: input.routineId } : {}),
    });
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: seed.company.id, agentId: seed.agent.id, invocationSource: "assignment", status: "running",
      contextSnapshot: { issueId, projectId: seed.project.id, ...(input.routineId && !input.originOnly ? { routineId: input.routineId } : {}) },
    }).returning();
    // Dispatch retains the resolved boundary on the run before any capability is exposed.
    if (input.retain !== false) await resolveAndRetainRunTrustPreset(db, {
      companyId: seed.company.id, agentId: seed.agent.id, runId: run!.id,
      agent: { companyId: seed.company.id, permissions: {} },
      project: { companyId: seed.company.id, executionWorkspacePolicy: seed.project.executionWorkspacePolicy },
      issue: { companyId: seed.company.id, executionPolicy },
    });
    return { issueId, run: run! };
  }

  const assignment = (seed: Seed, connections: string[], tools: string[]) => sha256(JSON.stringify({
    version: 1, agentId: seed.agent.id, connections: [...connections].sort(), tools: [...tools].sort(),
  }));

  it("RED 1: a low-trust run holds neither the 1Password nor the MCP connection", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    await addMcpConnection(seed, { applicationKey: "onepassword", name: "1Password", tool: "read_secret", url: remote.url, template: "1password" });
    await addMcpConnection(seed, { applicationKey: "kv-demo", name: "KV", tool: "kv_get", url: remote.url });
    const { run } = await startRun(seed, { lowTrustClasses: INBOUND_DEFAULT_CLASSES });
    const snapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: run.id });
    expect(snapshot.bindingId).toBeNull();
    expect(snapshot.digest).toBe(assignment(seed, [], []));
  });

  it("RED 1b: the run's tool handoff gives a low-trust run no server, and its notice names what was left out", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    const onePassword = await addMcpConnection(seed, { applicationKey: "onepassword", name: "1Password", tool: "read_secret", url: remote.url });
    const { run } = await startRun(seed, { lowTrustClasses: INBOUND_DEFAULT_CLASSES });
    const snapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: run.id });
    expect(await buildPaperclipRuntimeMcpServers({ db, agent: seed.agent, runId: run.id, expectedAssignmentDigest: snapshot.digest })).toEqual([]);
    // The handoff applies the rule itself: with no digest to compare against, it still hands over nothing.
    expect(await buildPaperclipRuntimeMcpServers({ db, agent: seed.agent, runId: run.id })).toEqual([]);
    const leftOut = await connectionsLeftOutForTrust({ db, agent: seed.agent, runId: run.id });
    expect(leftOut).toEqual([{ id: onePassword.connection.id, name: "1Password" }]);
    const context: Record<string, unknown> = {};
    await prepareConnectionInstructionDelivery({
      resolve: async () => null, leftOutForTrust: leftOut, context, config: {}, native: true,
    });
    const notice = (context.paperclipWake as { connectionInstructions: { text: string } }).connectionInstructions.text;
    expect(notice).toContain("1Password");
    expect(notice).toMatch(/low-trust/i);
    expect(notice).toMatch(/not in this run/i);
  });

  it("RED 5: a trusted agent's fingerprint is byte-equal to what the same recipe gave before the change", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    const onePassword = await addMcpConnection(seed, { applicationKey: "onepassword", name: "1Password", tool: "read_secret", url: remote.url });
    const kv = await addMcpConnection(seed, { applicationKey: "kv-demo", name: "KV", tool: "kv_get", url: remote.url });
    await startRun(seed, { lowTrustClasses: INBOUND_DEFAULT_CLASSES });
    const { run } = await startRun(seed);
    const snapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: run.id });
    const connections = [onePassword.connection.id, kv.connection.id];
    // The recipe is written out here, not imported: any new key or ordering would change the bytes.
    const expected = assignment(seed, connections, [onePassword.entry.id, kv.entry.id]);
    expect(snapshot).toEqual({ assignmentSetId: `sha256:${expected}`, digest: expected, bindingId: `native-mcp:${run.id}` });
  });

  it("RED 2: a trusted run of the same agent holds both, is told of nothing left out, and still gets its handoff", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    await addMcpConnection(seed, { applicationKey: "onepassword", name: "1Password", tool: "read_secret", url: remote.url });
    await addMcpConnection(seed, { applicationKey: "kv-demo", name: "KV", tool: "kv_get", url: remote.url });
    await startRun(seed, { lowTrustClasses: INBOUND_DEFAULT_CLASSES });
    const { run } = await startRun(seed);
    const snapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: run.id });
    expect(snapshot.bindingId).toBe(`native-mcp:${run.id}`);
    expect(await connectionsLeftOutForTrust({ db, agent: seed.agent, runId: run.id })).toEqual([]);
    const servers = await buildPaperclipRuntimeMcpServers({ db, agent: seed.agent, runId: run.id, expectedAssignmentDigest: snapshot.digest });
    expect(servers).toHaveLength(1);
  });

  it("keeps nothing when the run's trust policy cannot be resolved", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    await addMcpConnection(seed, { applicationKey: "onepassword", name: "1Password", tool: "read_secret", url: remote.url });
    const { run } = await startRun(seed, { rawPolicy: { authorizationPolicy: { trustPreset: "not-a-preset" } } });
    const snapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: run.id });
    expect(snapshot.bindingId).toBeNull();
    expect(snapshot.digest).toBe(assignment(seed, [], []));
    expect(await buildPaperclipRuntimeMcpServers({ db, agent: seed.agent, runId: run.id })).toEqual([]);
  });

  it("RED 3: a low-trust run allowed github.pr.read keeps only the GitHub bot connection", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    await addMcpConnection(seed, { applicationKey: "onepassword", name: "1Password", tool: "read_secret", url: remote.url });
    await addMcpConnection(seed, { applicationKey: "kv-demo", name: "KV", tool: "kv_get", url: remote.url });
    const { run, issueId } = await startRun(seed, { lowTrustClasses: ["github.pr.read"] });
    const bot = await addGitHubBot(seed, [issueId]);
    const snapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: run.id });
    expect(snapshot.bindingId).toBe(`native-mcp:${run.id}`);
    expect(snapshot.digest).toBe(assignment(seed, [bot.id], []));
  });

  it("RED 3b: the bot connection is left out when the boundary does not name its class", async () => {
    const seed = await seedCompany();
    const { run, issueId } = await startRun(seed, { lowTrustClasses: ["git.read", "tests.local"] });
    await addGitHubBot(seed, [issueId]);
    const snapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: run.id });
    expect(snapshot.bindingId).toBeNull();
    expect(snapshot.digest).toBe(assignment(seed, [], []));
  });

  it("RED 3c: the same agent's trusted run on a bot-bound task still holds the bot with the others", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    const kv = await addMcpConnection(seed, { applicationKey: "kv-demo", name: "KV", tool: "kv_get", url: remote.url });
    const { run, issueId } = await startRun(seed);
    const bot = await addGitHubBot(seed, [issueId]);
    const snapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: run.id });
    expect(snapshot.digest).toBe(assignment(seed, [bot.id, kv.connection.id], [kv.entry.id]));
  });

  it("RED 4: the gateway refuses a low-trust run's call to a left-out connection, and a trusted run's call goes through", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    const onePassword = await addMcpConnection(seed, { applicationKey: "onepassword", name: "1Password", tool: "read_secret", url: remote.url });
    const gateway = createToolGatewayService(db, { toolActionSigningSecret: "low-trust-mcp-signing" });
    const trusted = await startRun(seed);
    const lowTrust = await startRun(seed, { lowTrustClasses: INBOUND_DEFAULT_CLASSES });
    const open = async (run: { id: string }, issueId: string) =>
      (await gateway.createSession({ companyId: seed.company.id, agentId: seed.agent.id, runId: run.id, issueId })).token;

    const lowToken = await open(lowTrust.run, lowTrust.issueId);
    const listed = await gateway.listToolsForSession(lowToken);
    expect(listed.map((tool) => tool.name)).not.toContain(onePassword.toolName);
    await expect(gateway.executeTool({ sessionToken: lowToken, tool: onePassword.toolName, parameters: {} }))
      .rejects.toMatchObject({ status: 403, reasonCode: "deny_low_trust_boundary" });
    expect(remote.requests).not.toContain("tools/call");

    const trustedToken = await open(trusted.run, trusted.issueId);
    expect((await gateway.listToolsForSession(trustedToken)).map((tool) => tool.name)).toContain(onePassword.toolName);
    await expect(gateway.executeTool({ sessionToken: trustedToken, tool: onePassword.toolName, parameters: {} }))
      .resolves.toBeDefined();
    expect(remote.requests).toContain("tools/call");
  });

  it("RED 6: a routine's run in a project whose policy is low-trust holds only the class the boundary names, and the mail read class stays", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    const onePassword = await addMcpConnection(seed, { applicationKey: "onepassword", name: "1Password", tool: "read_secret", url: remote.url });
    await addMcpConnection(seed, { applicationKey: "kv-demo", name: "KV", tool: "kv_get", url: remote.url });
    const gmail = await addGmailRead(seed, remote.url);
    await makeProjectLowTrust(seed, ["mail.read"]);
    const routine = await addRoutine(seed);
    const { run, issueId } = await startRun(seed, { routineId: routine.id });
    const snapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: run.id });
    expect(snapshot.digest).toBe(assignment(seed, [gmail.connection.id], [gmail.entry.id]));
    const leftOut = await connectionsLeftOutForTrust({ db, agent: seed.agent, runId: run.id });
    expect(leftOut.map(({ name }) => name).sort()).toEqual(["1Password", "KV"]);
    expect(await buildPaperclipRuntimeMcpServers({ db, agent: seed.agent, runId: run.id, expectedAssignmentDigest: snapshot.digest })).toHaveLength(1);
    // The gateway agrees with the assignment: mail reads reach the upstream, the other connections do not.
    const gateway = createToolGatewayService(db, { toolActionSigningSecret: "low-trust-mcp-signing" });
    const token = (await gateway.createSession({ companyId: seed.company.id, agentId: seed.agent.id, runId: run.id, issueId })).token;
    // The trust boundary lets the mail read through. The test connection has no real Google sign-in, so the call
    // may still stop on the connection's own credential check; only a refusal by the boundary is a failure.
    const mailRead = await gateway.executeTool({ sessionToken: token, tool: gmail.toolName, parameters: {} }).then(() => null, (error: { reasonCode?: string }) => error);
    expect(mailRead?.reasonCode).not.toBe("deny_low_trust_boundary");
    await expect(gateway.executeTool({ sessionToken: token, tool: onePassword.toolName, parameters: {} }))
      .rejects.toMatchObject({ status: 403, reasonCode: "deny_low_trust_boundary" });
    // The same agent's run on a task outside that project is trusted and keeps everything.
    const [otherProject] = await db.insert(projects).values({ companyId: seed.company.id, name: "Elsewhere" }).returning();
    const outsideIssueId = randomUUID();
    await db.insert(issues).values({ id: outsideIssueId, companyId: seed.company.id, projectId: otherProject!.id, title: "Elsewhere", assigneeAgentId: seed.agent.id });
    const [outsideRun] = await db.insert(heartbeatRuns).values({
      companyId: seed.company.id, agentId: seed.agent.id, invocationSource: "assignment", status: "running",
      contextSnapshot: { issueId: outsideIssueId, projectId: otherProject!.id },
    }).returning();
    expect((await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: outsideRun!.id })).bindingId).toBe(`native-mcp:${outsideRun!.id}`);
    expect(await connectionsLeftOutForTrust({ db, agent: seed.agent, runId: outsideRun!.id })).toEqual([]);
  });

  it("RED 6b: a run dispatch has not yet retained a policy for still resolves low-trust from its project", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    await addMcpConnection(seed, { applicationKey: "onepassword", name: "1Password", tool: "read_secret", url: remote.url });
    await makeProjectLowTrust(seed, ["mail.read"]);
    const { run } = await startRun(seed, { routineId: (await addRoutine(seed)).id, retain: false });
    const snapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: run.id });
    expect(snapshot.bindingId).toBeNull();
    expect(snapshot.digest).toBe(assignment(seed, [], []));
  });

  it("RED 9: a mail connection the deployment declares as mail.read carries its read tools only, in the assignment, the handoff profile and the gateway", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    // The shape of a deployed mail connection: plain mcp_remote, no template, no connector profile; three tools send or draft.
    const mail = await addMcpConnection(seed, {
      applicationKey: "deployed-mail", name: "Mail", tool: "mail_full", url: remote.url, config: { lowTrustToolClass: "mail.read" },
      tools: [{ name: "mail_full", risk: "read" }, { name: "mail_status", risk: "read" }, { name: "calendar_freebusy", risk: "read" },
        { name: "create_draft", risk: "destructive" }, { name: "send_internal", risk: "destructive" }, { name: "send_to_principal", risk: "destructive" }],
    });
    // The same shape with no declaration has no class and is left out.
    const undeclared = await addMcpConnection(seed, { applicationKey: "other-mail", name: "Other mail", tool: "mail_full", url: remote.url });
    await makeProjectLowTrust(seed, ["mail.read"]);
    const { run, issueId } = await startRun(seed, { routineId: (await addRoutine(seed)).id });
    const readTools = mail.tools.filter((tool) => tool.risk === "read");
    const snapshot = await resolveNativeRuntimeMcpSnapshot({ db, agent: seed.agent, runId: run.id });
    expect(snapshot.digest).toBe(assignment(seed, [mail.connection.id], readTools.map((tool) => tool.entry.id)));
    expect((await connectionsLeftOutForTrust({ db, agent: seed.agent, runId: run.id })).map(({ id }) => id)).toEqual([undeclared.connection.id]);
    // The handoff profile names the read tools one by one; a whole-connection grant would carry the send tools.
    const servers = await buildPaperclipRuntimeMcpServers({ db, agent: seed.agent, runId: run.id, expectedAssignmentDigest: snapshot.digest });
    expect(servers).toHaveLength(1);
    const [profile] = await db.select().from(toolProfiles).where(eq(toolProfiles.profileKey, `native:${seed.agent.id}:${snapshot.digest}`));
    const granted = await db.select().from(toolProfileEntries).where(eq(toolProfileEntries.profileId, profile!.id));
    expect(granted.every((entry) => entry.selectorType === "catalog_entry")).toBe(true);
    expect(granted.map((entry) => entry.catalogEntryId).sort()).toEqual(readTools.map((tool) => tool.entry.id).sort());
    // The gateway agrees, for a session that was never narrowed.
    const gateway = createToolGatewayService(db, { toolActionSigningSecret: "low-trust-mcp-signing" });
    const token = (await gateway.createSession({ companyId: seed.company.id, agentId: seed.agent.id, runId: run.id, issueId })).token;
    const listed = (await gateway.listToolsForSession(token)).map((tool) => tool.name);
    for (const tool of mail.tools) expect(listed.includes(tool.toolName)).toBe(tool.risk === "read");
    await expect(gateway.executeTool({ sessionToken: token, tool: readTools[0]!.toolName, parameters: {} })).resolves.toBeDefined();
    const calls = remote.requests.filter((method) => method === "tools/call").length;
    for (const tool of mail.tools.filter((entry) => entry.risk !== "read")) {
      await expect(gateway.executeTool({ sessionToken: token, tool: tool.toolName, parameters: {} }))
        .rejects.toMatchObject({ status: 403, reasonCode: "deny_low_trust_boundary" });
    }
    expect(remote.requests.filter((method) => method === "tools/call")).toHaveLength(calls);
  });

  it("RED 10: a block policy on a routine reaches the gateway calls of a task the routine made, when the run's context carries no routine", async () => {
    const seed = await seedCompany();
    const remote = await startUpstream();
    const tool = await addMcpConnection(seed, { applicationKey: "kv-demo", name: "KV", tool: "kv_get", url: remote.url });
    const routine = await addRoutine(seed);
    await db.insert(toolPolicies).values({ companyId: seed.company.id, name: "Block the routine", policyType: "block", enabled: true, selectors: { routineIds: [routine.id] } });
    const gateway = createToolGatewayService(db, { toolActionSigningSecret: "low-trust-mcp-signing" });
    const made = await startRun(seed, { routineId: routine.id, originOnly: true });
    const madeToken = (await gateway.createSession({ companyId: seed.company.id, agentId: seed.agent.id, runId: made.run.id, issueId: made.issueId })).token;
    await expect(gateway.executeTool({ sessionToken: madeToken, tool: tool.toolName, parameters: {} })).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
    const other = await startRun(seed);
    const otherToken = (await gateway.createSession({ companyId: seed.company.id, agentId: seed.agent.id, runId: other.run.id, issueId: other.issueId })).token;
    await expect(gateway.executeTool({ sessionToken: otherToken, tool: tool.toolName, parameters: {} })).resolves.toBeDefined();
  });

  it("RED 7: AgentMail reaches a low-trust run only through the read class; send, delivery and Slack-like tools do not", async () => {
    const seed = await seedCompany();
    await addAgentMailInbox(seed);
    await makeProjectLowTrust(seed, ["mail.read"]);
    const lowTrust = await startRun(seed, { routineId: (await addRoutine(seed)).id });
    const binding = (run: { id: string }, issueId: string) => ({ companyId: seed.company.id, agentId: seed.agent.id, runId: run.id, issueId });
    const carried = await resolveConnectorAssignments(db, binding(lowTrust.run, lowTrust.issueId));
    expect(carried.map(({ key, tools }) => ({ key, tools: tools.map((tool) => tool.name) })))
      .toEqual([{ key: "agentmail", tools: ["agentmail_inboxes", "agentmail_read_thread"] }]);
    expect(await connectorsLeftOutForTrust(db, binding(lowTrust.run, lowTrust.issueId)))
      .toEqual([{ id: "agentmail", name: "AgentMail (agentmail_send, agentmail_delivery)" }]);
    // At the call, ahead of any inbox or API: a stale runner's send is refused, a read is not refused by trust.
    const call = (name: string) => executeConnectorTool(db, { ...binding(lowTrust.run, lowTrust.issueId) }, name, {});
    await expect(call("agentmail_send")).rejects.toThrow(/low-trust boundary does not allow/);
    await expect(call("agentmail_delivery")).rejects.toThrow(/low-trust boundary does not allow/);
    const read = await call("agentmail_read_thread").then(() => null, (error: Error) => error);
    expect(read?.message ?? "").not.toMatch(/low-trust boundary does not allow/);
    // A boundary that names no mail class carries nothing; a trusted run carries all four tools.
    await makeProjectLowTrust(seed, []);
    const none = await startRun(seed);
    expect(await resolveConnectorAssignments(db, binding(none.run, none.issueId))).toEqual([]);
    await db.update(projects).set({ executionWorkspacePolicy: null }).where(eq(projects.id, seed.project.id));
    seed.project = { ...seed.project, executionWorkspacePolicy: null };
    const trusted = await startRun(seed);
    expect((await resolveConnectorAssignments(db, binding(trusted.run, trusted.issueId))).flatMap(({ tools }) => tools.map((tool) => tool.name)))
      .toEqual(["agentmail_inboxes", "agentmail_read_thread", "agentmail_send", "agentmail_delivery"]);
  });

  it("a task that moves to another project mid-run keeps the stricter of the two boundaries", async () => {
    const seed = await seedCompany();
    const [plain] = await db.insert(projects).values({ companyId: seed.company.id, name: "Plain" }).returning();
    const trustOf = async (runId: string) => {
      const trust = await loadRunTrust(db, { companyId: seed.company.id, agentId: seed.agent.id, runId });
      return trust.kind === "low_trust_review" ? [...(trust.boundary.allowedToolClasses ?? [])].sort() : trust.kind;
    };
    // Admitted in a low-trust project, then moved to an unrestricted one: still low-trust, with the same classes.
    await makeProjectLowTrust(seed, ["mail.read"]);
    const out = await startRun(seed);
    expect(await trustOf(out.run.id)).toEqual(["mail.read"]);
    await db.update(issues).set({ projectId: plain!.id }).where(eq(issues.id, out.issueId));
    expect(await trustOf(out.run.id)).toEqual(["mail.read"]);
    // Admitted in an unrestricted project, then moved into a low-trust one: low-trust.
    const intoSeed = { ...seed, project: plain! };
    const into = await startRun(intoSeed);
    expect(await trustOf(into.run.id)).toBe("standard");
    await db.update(issues).set({ projectId: seed.project.id }).where(eq(issues.id, into.issueId));
    expect(await trustOf(into.run.id)).toEqual(["mail.read"]);
    // Both low-trust, naming different classes: only what both name.
    const [wide] = await db.insert(projects).values({ companyId: seed.company.id, name: "Wide", executionWorkspacePolicy: {
      authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId: seed.company.id, allowedToolClasses: ["mail.read", "git.read"] } },
    } }).returning();
    const both = await startRun(seed);
    await db.update(issues).set({ projectId: wide!.id }).where(eq(issues.id, both.issueId));
    expect(await trustOf(both.run.id)).toEqual(["mail.read"]);
  });

  it("two low-trust boundaries keep the narrower of each list: tasks, agents, secret bindings and tool classes", async () => {
    const seed = await seedCompany();
    const [other] = await db.insert(agents).values({ companyId: seed.company.id, name: "Agent B", role: "engineer", adapterType: "process" }).returning();
    const [plain] = await db.insert(projects).values({ companyId: seed.company.id, name: "Second" }).returning();
    const policyOf = (boundary: Record<string, unknown>) => ({
      authorizationPolicy: { trustPreset: LOW_TRUST_REVIEW_PRESET, trustBoundary: { mode: LOW_TRUST_REVIEW_PRESET, companyId: seed.company.id, ...boundary } },
    });
    const taskId = randomUUID();
    const [b1, b2, b3] = [randomUUID(), randomUUID(), randomUUID()];
    const firstBoundary = { issueIds: [taskId], allowedAgentIds: [seed.agent.id], allowedSecretBindingIds: [b1, b2], allowedToolClasses: ["mail.read", "git.read"] };
    const [admitted] = await db.update(projects).set({ executionWorkspacePolicy: policyOf(firstBoundary) }).where(eq(projects.id, seed.project.id)).returning();
    seed.project = admitted!;
    const run = await startRun(seed, { issueId: taskId });
    const resolved = async () => {
      const trust = await loadRunTrust(db, { companyId: seed.company.id, agentId: seed.agent.id, runId: run.run.id });
      if (trust.kind !== "low_trust_review") throw new Error(`trust ${trust.kind} ${JSON.stringify(trust).slice(0, 300)}`);
      return trust.boundary;
    };
    // The task moves to a project whose boundary names other tasks and agents, one binding and one class, and omits nothing.
    await db.update(projects).set({ executionWorkspacePolicy: policyOf({
      issueIds: [taskId, randomUUID()], allowedAgentIds: [seed.agent.id, other!.id], allowedSecretBindingIds: [b2, b3], allowedToolClasses: ["mail.read", "tests.local"],
    }) }).where(eq(projects.id, plain!.id));
    await db.update(issues).set({ projectId: plain!.id }).where(eq(issues.id, taskId));
    expect(await resolved()).toMatchObject({ issueIds: [taskId], allowedAgentIds: [seed.agent.id], allowedSecretBindingIds: [b2], allowedToolClasses: ["mail.read"] });
    // A boundary that omits a list never widens the other's: the agent list and the task list keep the narrower side,
    // and the secret-binding and tool-class lists, which are default-deny, become empty.
    await db.update(projects).set({ executionWorkspacePolicy: policyOf({ issueIds: [taskId] }) }).where(eq(projects.id, plain!.id));
    expect(await resolved()).toMatchObject({ issueIds: [taskId], allowedAgentIds: [seed.agent.id], allowedSecretBindingIds: [], allowedToolClasses: [] });
  });

  it("RED 8: a task a low-trust run creates or assigns outside its boundary project is refused, and one inside is allowed", async () => {
    const seed = await seedCompany();
    await makeProjectLowTrust(seed, ["mail.read"]);
    const [outsideProject] = await db.insert(projects).values({ companyId: seed.company.id, name: "Elsewhere" }).returning();
    const { run } = await startRun(seed, { routineId: (await addRoutine(seed)).id });
    const actor = { type: "agent" as const, agentId: seed.agent.id, companyId: seed.company.id, runId: run.id, source: "agent_jwt" as const };
    const decide = (projectId: string) => authorizationService(db).decide({
      actor, action: "tasks:assign",
      resource: { type: "issue", companyId: seed.company.id, issueId: null, projectId, parentIssueId: null, assigneeAgentId: seed.agent.id, assigneeUserId: null },
    });
    expect(await decide(outsideProject!.id)).toMatchObject({ allowed: false, reason: "deny_low_trust_boundary" });
    expect(await decide(seed.project.id)).toMatchObject({ allowed: true });
  });
});
