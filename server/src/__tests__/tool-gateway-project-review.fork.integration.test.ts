import { randomUUID } from "node:crypto";
import { fileURLToPath } from "node:url";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { companyService } from "../services/companies.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { and, eq } from "drizzle-orm";
import { expect, it, onTestFinished, vi } from "vitest";
import { browserUseService } from "../services/browser-use.js";
import { buildPaperclipRuntimeMcpServers } from "../services/heartbeat/run-preparation.js";
import { heartbeatRuns, issues, principalPermissionGrants, projects, toolActionRequests, toolCatalogEntries, toolInvocations, toolPolicies, toolProfileBindings,
  toolProfileEntries, toolProfiles, toolRateLimitCounters } from "@paperclipai/db";
import { authUsers, browserUseRuns, browserUseSessions, companyMemberships, connectionGrants, toolAccessAuditEvents, toolApplications,
  toolCallEvents, toolConnections, toolGatewaySessions } from "@paperclipai/db";
import { secretService } from "../services/secrets.js";
import { findSatisfiedConnection } from "../services/satisfied-connection-intents.js";
import { createPluginToolDispatcher } from "../services/plugin-tool-dispatcher.js";
import { toolAccessService } from "../services/tool-access.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { commitToolActionReview } from "../services/tool-action-review.js";
import { toolAccessPolicyService } from "../services/tool-access-policy.js";
import { grantLegacyPluginTools } from "./helpers/legacy-plugin-tools.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";
import { createRemoteMcpToolFixture, createRunFixture, createTestToolGatewayService, createToolGatewayDbHarness, describeToolGatewayEmbeddedPostgres,
  runSessionInput } from "./helpers/tool-gateway-service-harness.js";

describeEmbeddedPostgres("connector access after a project move", () => {
  const h = useEmbeddedPostgres("project-connector-reviews-");
  it("keeps a changed-action review after placement without importing the destination's remembered grant", async () => {
    const db = h.db;
    const { company, agent, issue, run } = await createRunFixture(db);
    const companyId = company.id, issueId = issue.id;
    const [b] = await db.insert(projects).values({ companyId, name: "Destination" }).returning();
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
    const connectionId = connection.id;
    const configure = (enabled: boolean, ask: boolean) => toolAccessService(db).finishGalleryAppConnection(companyId, connectionId, {
      enabledCatalogEntryIds: enabled ? [catalogEntry.id] : [], askFirstCatalogEntryIds: ask ? [catalogEntry.id] : [],
      access: { agentIds: [agent.id] },
    });
    await configure(true, true);
    await db.update(issues).set({ projectId: b!.id }).where(eq(issues.id, issueId));
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId, projectId: b!.id, admittedProjectId: b!.id } }).where(eq(heartbeatRuns.id, run.id));
    const policy = toolAccessPolicyService(db);
    const input = (heartbeatRunId: string) => ({ companyId, actor: { actorType: "agent" as const, actorId: agent.id, agentId: agent.id },
      runContext: { heartbeatRunId, issueId }, request: { connectionId, catalogEntryId: catalogEntry.id,
        toolName: catalogEntry.toolName!, arguments: { limit: 10 } } });
    const decision = await policy.decide(input(run.id));
    expect(decision.decision).toBe("require_approval");
    const { actionRequest } = await policy.recordInvocation(input(run.id), decision);
    await commitToolActionReview(db, { companyId, actionRequestId: actionRequest!.id, actor: { userId: "reviewer" },
      decision: "approved", rememberAction: true });
    await configure(true, false);
    await db.update(issues).set({ projectId: null }).where(eq(issues.id, issueId));
    const [next] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent.id, issueId, status: "running",
      contextSnapshot: { issueId, admittedProjectId: null } }).returning();
    await db.update(issues).set({ projectId: b!.id }).where(eq(issues.id, issueId));
    const recheck = () => policy.decide(input(next!.id));
    expect((await recheck()).reasonCode).toBe("allow_profile");
    await db.update(toolCatalogEntries).set({ versionHash: randomUUID() }).where(eq(toolCatalogEntries.id, catalogEntry.id));
    expect.soft((await recheck()).reasonCode).toBe("requires_review_changed_tool");
    await configure(false, false);
    expect((await recheck()).decision).toBe("deny");
  });

  it("recognizes an already satisfied connection request after placement but still detects a new block", async () => {
    const db = h.db;
    const { company, agent, issue, run } = await createRunFixture(db);
    const companyId = company.id;
    const [b] = await db.insert(projects).values({ companyId, name: "Next" }).returning();
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: issue.id, admittedProjectId: null } }).where(eq(heartbeatRuns.id, run.id));
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
    await toolAccessService(db).finishGalleryAppConnection(companyId, connection.id, {
      enabledCatalogEntryIds: [catalogEntry.id], askFirstCatalogEntryIds: [], access: { agentIds: [agent.id] },
    });
    const intent = { id: randomUUID(), companyId, issueId: issue.id, kind: "connection_intent" as const, status: "pending" as const,
      sourceRunId: run.id, addresseeUserId: "local-board", payload: { version: 1, serviceSlug: `connection:${connection.id}`,
        serviceName: connection.name, requestingAgentId: agent.id, requestingAgentName: agent.name, phase: "requested" } as const };
    const ready = async (task: typeof issue) => (await findSatisfiedConnection(db, task, intent))?.id === connection.id;
    expect(await ready(issue)).toBe(true);
    const [placed] = await db.update(issues).set({ projectId: b!.id }).where(eq(issues.id, issue.id)).returning();
    expect(await ready(placed!)).toBe(true);
    await db.insert(toolPolicies).values({ companyId, name: "Disable in destination", policyType: "block",
      selectors: { connectionId: connection.id, projectId: b!.id } });
    expect(await ready(placed!)).toBe(false);
  });

  it.each([
    ...["browser_start", "browser_continue"].flatMap(name => ["lost response", "one slot"].map(mode => ({ name, mode }))),
    { name: "browser_start", mode: "gallery revocation" }, { name: "browser_start", mode: "adoption" },
  ])("rechecks $name after dispatch: $mode", async ({ name, mode }) => {
    const limited = mode === "one slot";
    const assigned = mode === "gallery revocation";
    const db = h.db;
    const { company, agent, issue, run } = await createRunFixture(db);
    const binding = { companyId: company.id, agentId: agent.id, issueId: issue.id, runId: run.id };
    const { companyId } = binding;
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: issue.id, admittedProjectId: null } }).where(eq(heartbeatRuns.id, run.id));
    const [b] = await db.insert(projects).values({ companyId, name: "Destination" }).returning();
    const [app] = await db.insert(toolApplications).values({ companyId, applicationKey: "app-gallery:browser-use-cloud",
      name: "Browser Use", type: "rest_api", status: "active" }).returning();
    const applicationId = app!.id;
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId, name: "Browser Use", uid: randomUUID(),
      transport: "rest_api", status: "active", enabled: true, healthStatus: "ok", credentialPolicy: "shared",
      config: { sourceTemplateKey: "browser-use-cloud", connectionMethodKey: "cloud-v4" } }).returning();
    const connectionId = connection!.id;
    const synthetic = await secretService(db).create(companyId, { name: "Browser test", key: "BROWSER_TEST", provider: "local_encrypted", value: randomUUID() });
    const [grant] = await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", status: "active", isDefault: true,
      credentialSecretRefs: [{ configPath: "credentials.apiKey", secretId: synthetic.id, versionSelector: "latest" }] }).returning();
    const [entry] = await db.insert(toolCatalogEntries).values({ companyId, applicationId, connectionId, name, toolName: name,
      versionHash: randomUUID(), schemaHash: randomUUID(), status: "active", riskLevel: "write" }).returning();
    const [status] = await db.insert(toolCatalogEntries).values({ companyId, applicationId, connectionId,
      name: "browser_status", toolName: "browser_status", versionHash: randomUUID(), schemaHash: randomUUID(), status: "active", riskLevel: "read" }).returning();
    const configure = (enabled: boolean) => toolAccessService(db).finishGalleryAppConnection(companyId, connectionId, {
      enabledCatalogEntryIds: enabled ? [entry!.id, status!.id] : [status!.id],
      askFirstCatalogEntryIds: mode === "adoption" ? [entry!.id] : [], access: { agentIds: [agent.id] },
    });
    await configure(true);
    // The provider boundary is local. Exercise receipt checks after both a lost response and a confirmed start.
    const gateway = createTestToolGatewayService(db, { remoteHttpRequest: async () => {
      if (mode === "lost response") throw new Error("No external dispatch");
      return Response.json({ id: randomUUID(), sessionId: randomUUID(), status: "running", model: "fixture" });
    } });
    vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
    onTestFinished(() => { vi.unstubAllEnvs(); });
    const [server] = assigned ? await buildPaperclipRuntimeMcpServers({ db, agent, runId: run.id }) : [];
    if (assigned) expect(Boolean(server?.token)).toBe(true);
    const auth = server ? { sessionToken: server.token, gatewayPublicId: server.url.split("/").at(-1)! }
      : { sessionToken: (await gateway.createSession(binding)).token };
    const tool = (await gateway.listToolsForSession((await gateway.createSession(binding)).token)).find(t => t.upstreamToolName === name);
    expect(tool).toBeDefined();
    const [prior] = name === "browser_continue" ? await db.insert(browserUseSessions).values({ ...binding, connectionId,
      grantId: grant!.id, providerSessionId: randomUUID(), status: "idle" }).returning() : [];
    if (limited) {
      await db.insert(toolPolicies).values({ companyId, name: "Allow browser", policyType: "allow", selectors: { connectionId } });
      await db.insert(toolPolicies).values({ companyId, name: "One browser", policyType: "rate_limit",
        selectors: { connectionId, projectId: b!.id }, config: { limit: 1, windowSeconds: 3600 } });
    }
    if (!assigned) await db.update(issues).set({ projectId: b!.id }).where(eq(issues.id, issue.id));
    const call = (task: string) => gateway.executeTool({ ...auth, tool: tool!.name,
      parameters: { task, ...(prior ? { sessionId: prior.id } : {}) } });
    const attempt = call("Check the fixture");
    if (mode === "adoption") {
      await expect(attempt).rejects.toMatchObject({ reasonCode: "approval_required" });
      const [request] = await db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, companyId));
      await expect(gateway.approveActionRequest({ companyId, actionRequestId: request!.id, actor: { userId: "board-user" } }))
        .resolves.toMatchObject({ status: "executed" });
    } else if (mode === "lost response") await expect.soft(attempt).rejects.toThrow(/could not be confirmed/);
    else await expect(attempt).resolves.toMatchObject({ status: "completed" });
    const [work] = await db.select().from(browserUseRuns).where(eq(browserUseRuns.companyId, companyId));
    expect.soft(work?.result).toMatchObject({ paperclipBudgetHold: { projectId: assigned ? null : b!.id, dispatchCommittedAt: expect.any(String) } });
    const [invocation] = await db.select().from(toolInvocations).where(eq(toolInvocations.companyId, companyId));
    const scope = { ...binding, connectionId, grantId: grant!.id, invocationId: invocation!.id };
    expect.soft(await gateway.browserUseSessionAuthorized(scope)).toBe(true);
    if (assigned) {
      expect(invocation!.gatewayId).not.toBeNull();
      await configure(false); // The assigned profile still lists start. Only status is permitted now.
      expect(await gateway.browserUseSessionAuthorized(scope)).toBe(false);
      return;
    }
    if (mode === "adoption") {
      expect(work!.detachedUntil).not.toBeNull();
      await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run.id));
      const [next] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent.id, issueId: issue.id, status: "running",
        contextSnapshot: { issueId: issue.id, admittedProjectId: b!.id } }).returning();
      await browserUseService(db, async () => { throw new Error("Status must be local"); }).execute({ ...binding, runId: next!.id },
        grant!, randomUUID(), "browser_status", { sessionId: work!.sessionId });
      const [owner] = await db.select().from(browserUseRuns).where(eq(browserUseRuns.id, work!.id));
      expect(owner).toMatchObject({ heartbeatRunId: next!.id, detachedUntil: null });
      // Reconcile already read the old heartbeat when browser_status adopted the work.
      expect.soft(await gateway.browserUseSessionAuthorized(scope)).toBe(true);
      expect(await gateway.browserUseSessionAuthorized({ ...scope, runId: next!.id })).toBe(true);
    }
    if (limited) {
      expect(await gateway.browserUseSessionAuthorized({ ...scope, grantId: randomUUID() })).toBe(false);
      await expect(call("Another request")).rejects.toMatchObject({ reasonCode: "rate_limited" });
      const counters = await db.select().from(toolRateLimitCounters).where(eq(toolRateLimitCounters.companyId, companyId));
      expect(counters.map(row => row.remaining)).toEqual([0]);
    }
    await db.insert(toolPolicies).values({ companyId, name: "Disable browsing", policyType: "block", selectors: { connectionId, projectId: b!.id } });
    expect(await gateway.browserUseSessionAuthorized(scope)).toBe(false);
  });

  it.each(["tool", "project", "explicit grant", "quota", "replay", "plugin route", "last slot", "concurrent", "assigned", "invalid context",
    "board replay", "board invalid context"])("preserves legacy connector restrictions after a move: %s", async scenario => {
    const scope = scenario.replace(/^board /, "");
    if (scenario.startsWith("board ")) {
      vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
      onTestFinished(() => { vi.unstubAllEnvs(); });
    }
    const board = scenario.startsWith("board ")
      ? await (await import("./helpers/runner-api-server.js")).startRunnerApiTestServer({ humanSessions: true }) : null;
    if (board) onTestFinished(() => board.close());
    const db = board?.db ?? h.db;
    const { company, agent, issue, run } = await createRunFixture(db);
    const action = scope === "plugin route" ? "write-status" : "read-status";
    const companyId = company.id, toolName = `example.legacy:${action}`;
    const [a, b] = await db.insert(projects).values([{ companyId, name: "First" }, { companyId, name: "Next" }]).returning();
    await db.update(issues).set({ projectId: a!.id }).where(eq(issues.id, issue.id));
    await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: issue.id, projectId: a!.id, admittedProjectId: a!.id } })
      .where(eq(heartbeatRuns.id, run.id));
    const workerManager = ["last slot", "concurrent"].includes(scope) ? createPluginWorkerManager() : undefined;
    const pluginToolDispatcher = createPluginToolDispatcher({ db, workerManager });
    const pluginId = randomUUID();
    const manifest: PaperclipPluginManifestV1 = {
      id: "example.legacy", apiVersion: 1, version: "1.0.0", displayName: "Legacy", description: "Legacy tools", author: "Tests",
      categories: ["connector"], capabilities: ["agent.tools.register", "companies.read"], entrypoints: { worker: "worker.js" },
      tools: [{ name: action, displayName: "Status", description: "Status", parametersSchema: { type: "object" } }],
    };
    pluginToolDispatcher.registerPluginTools("example.legacy", manifest, pluginId);
    let calls = 0;
    if (workerManager) {
      onTestFinished(() => workerManager.stopAll());
      await workerManager.startWorker(pluginId, {
        entrypointPath: fileURLToPath(new URL("./fixtures/plugin-worker-invocation-scope.cjs", import.meta.url)),
        manifest, config: {}, instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1,
        hostHandlers: { "companies.get": async ({ companyId: requested }) => {
          if (requested !== companyId) throw new Error("Wrong company");
          calls++;
          return companyService(db).getById(requested);
        } },
      });
    }
    const connection = await grantLegacyPluginTools(db, companyId, "example.legacy");
    const [entry] = await db.insert(toolCatalogEntries).values({ companyId, applicationId: connection.applicationId,
      connectionId: connection.id, name: action, toolName: action, status: "active", riskLevel: scope === "plugin route" ? "write" : "read",
      versionHash: randomUUID(), schemaHash: randomUUID() }).returning();
    if (scope === "explicit grant" || scope === "assigned") {
      await db.insert(principalPermissionGrants).values({ companyId, principalType: "agent", principalId: agent.id,
        permissionKey: "tools:use", scope: { toolName } });
    } else {
      const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: randomUUID(), name: "Legacy names",
        defaultAction: "deny" }).returning();
      await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agent.id });
      await db.insert(toolProfileEntries).values({ companyId, profileId: profile!.id, selectorType: "tool_name", effect: "include", toolName });
    }
    const [review] = await db.insert(toolPolicies).values({ companyId, name: "Review in destination", policyType: "require_approval",
      selectors: { ...(scope === "project" ? {} : { toolName }), projectId: b!.id }, enabled: scope !== "quota" && scope !== "replay" }).returning();
    const gateway = createTestToolGatewayService(db, { pluginToolDispatcher });
    const opener = randomUUID();
    async function openSession() {
      const input = runSessionInput(company, agent, run);
      if (!board) return gateway.createSession(input);
      await db.insert(authUsers).values({ id: opener, name: "Test member", email: `${opener}@fixture.invalid`,
        emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: opener, principalType: "user", status: "active", membershipRole: "operator" });
      const cookie = await board.humanSession(opener);
      const response = await fetch(`${board.apiUrl}/api/tool-gateway/sessions`, { method: "POST",
        headers: { cookie, origin: board.apiUrl, "Content-Type": "application/json" }, body: JSON.stringify(input) });
      expect(response.status).toBe(201);
      const created = await response.json() as { sessionId: string; token: string };
      const [stored] = await db.select({ userId: toolGatewaySessions.createdByUserId }).from(toolGatewaySessions)
        .where(eq(toolGatewaySessions.id, created.sessionId));
      expect(stored?.userId).toBe(opener);
      return created;
    }
    const session = await openSession();
    const tools = async () => (await gateway.listToolsForSession(session.token)).filter(tool => tool.name === toolName);
    const setEnabled = (enabled: boolean) => toolAccessService(db).finishGalleryAppConnection(companyId, connection.id, {
      enabledCatalogEntryIds: enabled ? [entry!.id] : [], askFirstCatalogEntryIds: [], access: "all_agents",
    });
    async function expectDenial(reasonCode: string) {
      const audits = await db.select().from(toolAccessAuditEvents).where(and(eq(toolAccessAuditEvents.companyId, companyId),
        eq(toolAccessAuditEvents.action, "tool_access.policy_decision"), eq(toolAccessAuditEvents.outcome, "denied")));
      const events = await db.select().from(toolCallEvents).where(and(eq(toolCallEvents.companyId, companyId),
        eq(toolCallEvents.eventType, "policy_decision"), eq(toolCallEvents.outcome, "denied")));
      expect.soft(audits.map(row => row.reasonCode)).toEqual([reasonCode]);
      expect(events.map(row => [row.reasonCode, row.runId, row.toolName, row.metadata?.legacyAuditEventId]))
        .toEqual([[reasonCode, run.id, toolName, audits[0]?.id]]);
      const expected = board ? opener : undefined;
      expect.soft((audits[0]?.details?.policyExplanation as Record<string, unknown> | null)?.sessionOpenedByUserId).toBe(expected);
      expect((events[0]?.metadata?.policyExplanation as Record<string, unknown> | null)?.sessionOpenedByUserId).toBe(expected);
    }
    if (scope === "invalid context") {
      await setEnabled(true);
      // An older run has no saved admission. Its open session still asserts the former project.
      await db.update(heartbeatRuns).set({ contextSnapshot: { issueId: issue.id } }).where(eq(heartbeatRuns.id, run.id));
      await db.update(issues).set({ projectId: b!.id }).where(eq(issues.id, issue.id));
      await expect(gateway.executeTool({ sessionToken: session.token, tool: toolName, parameters: {}, idempotencyKey: "invalid" }))
        .rejects.toMatchObject({ status: 403, reasonCode: "deny_run_context_mismatch" });
      expect(await db.select().from(toolInvocations).where(eq(toolInvocations.companyId, companyId))).toHaveLength(0);
      await expectDenial("deny_run_context_mismatch");
      return;
    }
    if (scope === "assigned") {
      await setEnabled(true);
      vi.stubEnv("PAPERCLIP_API_URL", "https://paperclip.example.test");
      onTestFinished(() => { vi.unstubAllEnvs(); });
      const [server] = await buildPaperclipRuntimeMcpServers({ db, agent, runId: run.id });
      expect(Boolean(server?.token)).toBe(true);
      const gatewayPublicId = server!.url.split("/").at(-1)!;
      const visible = async () => (await gateway.listToolsForNamedGateway({ gatewayPublicId, bearerToken: server!.token }))
        .some(tool => tool.name === toolName);
      expect.soft(await visible()).toBe(true);
      await setEnabled(false);
      expect(await visible()).toBe(false);
      return;
    }
    if (scope === "plugin route") {
      await setEnabled(true);
      const [limit] = await db.insert(toolPolicies).values({ companyId, name: "Two plugin calls", policyType: "rate_limit",
        selectors: { connectionId: connection.id }, config: { limit: 2, windowSeconds: 3600 } }).returning();
      const runContext = { companyId, agentId: agent.id, runId: run.id, projectId: a!.id };
      const invoke = (query: string) => gateway.executePluginTool({ actor: { type: "agent", ...runContext },
        runContext, tool: toolName, parameters: { query } });
      await expect(invoke("first")).rejects.toThrow(/no worker manager/i);
      await invoke("first");
      const charges = await db.select().from(toolRateLimitCounters).where(eq(toolRateLimitCounters.policyId, limit!.id));
      expect.soft(charges.map(row => row.remaining)).toEqual([1]);
      await expect(invoke("second")).rejects.toThrow(/no worker manager/i);
      await db.insert(toolPolicies).values({ companyId, name: "Deny replay", policyType: "block", priority: 0,
        selectors: { connectionId: connection.id } });
      await expect(invoke("first")).rejects.toMatchObject({ status: 403 });
      await expectDenial("deny_policy_block");
      return;
    }
    if (["replay", "last slot", "concurrent"].includes(scope)) {
      await setEnabled(true);
      const [limit] = await db.insert(toolPolicies).values({ companyId, name: "Distinct calls", policyType: "rate_limit",
        selectors: { connectionId: connection.id }, config: { limit: scope === "last slot" ? 1 : 2, windowSeconds: 3600 } }).returning();
      const invoke = (idempotencyKey: string, query = "first") => gateway.executeTool({ sessionToken: session.token,
        tool: toolName, parameters: { query, mode: "echo", requestedCompanyId: companyId }, idempotencyKey });
      const remaining = async () => (await db.select().from(toolRateLimitCounters)
        .where(eq(toolRateLimitCounters.policyId, limit!.id))).map(row => row.remaining);
      if (scope === "concurrent") {
        const concurrent = await Promise.all([invoke("K"), invoke("K")]);
        expect(concurrent.map(result => result.status).sort()).toEqual(["completed", "replayed"]);
        expect(concurrent[0]!.invocationId).toBe(concurrent[1]!.invocationId);
        expect(calls).toBe(1);
        expect(await remaining()).toEqual([1]);
        await expect(invoke("K2", "second")).resolves.toMatchObject({ status: "completed" });
        expect(calls).toBe(2);
        return;
      }
      if (scope === "last slot") {
        await expect(invoke("K")).resolves.toMatchObject({ status: "completed" });
        expect(await remaining()).toEqual([0]);
        await expect(invoke("K")).resolves.toMatchObject({ status: "replayed" });
        await expect(invoke("K2", "second")).rejects.toMatchObject({ reasonCode: "rate_limited" });
        expect(calls).toBe(1);
        return;
      }
      await expect(invoke("K")).rejects.toThrow(/no worker manager/i);
      await expect(invoke("K")).resolves.toMatchObject({ status: "replayed" });
      expect.soft(await remaining()).toEqual([1]);
      await expect(invoke("K2", "second")).rejects.toThrow(/no worker manager/i);
      expect(await remaining()).toEqual([0]);
      await expect(invoke("K", "changed")).rejects.toMatchObject({ status: 409 });
      await db.insert(toolPolicies).values({ companyId, name: "Revoke on replay", policyType: "block", priority: 0,
        selectors: { connectionId: connection.id } });
      await expect(invoke("K")).rejects.toMatchObject({ status: 403 });
      await expectDenial("deny_policy_block");
      expect(await remaining()).toEqual([0]);
      return;
    }
    await setEnabled(false);
    expect(await tools()).toHaveLength(0);
    await db.update(issues).set({ projectId: b!.id }).where(eq(issues.id, issue.id));
    expect(await tools()).toHaveLength(0);
    await expect(gateway.executeTool({ sessionToken: session.token, tool: toolName, parameters: {} })).rejects.toMatchObject({ status: 403 });
    expect(await db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, companyId))).toHaveLength(0);
    await setEnabled(true);
    const call = () => gateway.executeTool({ sessionToken: session.token, tool: toolName, parameters: {}, idempotencyKey: randomUUID() });
    if (scope === "quota") {
      const [common, specific] = await db.insert(toolPolicies).values([
        { companyId, name: "Common limit", policyType: "rate_limit", selectors: { toolName },
          config: { limit: 3, windowSeconds: 3600, keyBy: ["agent"] } },
        { companyId, name: "Connector limit", policyType: "rate_limit", selectors: { connectionId: connection.id, projectId: b!.id },
          config: { limit: 1, windowSeconds: 3600 } },
      ]).returning();
      // A real registry with no worker: stop after authorization and before external execution.
      await expect(call()).rejects.toThrow(/no worker manager/i);
      const charges = await db.select().from(toolRateLimitCounters).where(eq(toolRateLimitCounters.companyId, companyId));
      expect.soft(charges.map(row => [row.policyId, row.remaining]).sort()).toEqual([[common!.id, 2], [specific!.id, 0]].sort());
      const charged = (await db.select().from(toolInvocations).where(eq(toolInvocations.companyId, companyId)))
        .find(row => row.policyDecision === "allow");
      expect.soft(charged?.policyExplanation?.consumedRateAdmissions).toHaveLength(2);
      await expect(call()).rejects.toMatchObject({ reasonCode: "rate_limited" });
      const refused = (await db.select().from(toolInvocations).where(eq(toolInvocations.companyId, companyId)))
        .find(row => row.policyDecision === "rate_limited");
      expect(refused?.matchedPolicyIds).toEqual([specific!.id]);
      return;
    }
    // The legacy worker cannot execute outside the originating run: never offer a dead confirmation.
    expect.soft(await tools()).toHaveLength(0);
    await expect.soft(call()).rejects.toMatchObject({ status: 403 });
    expect.soft(await db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, companyId))).toHaveLength(0);
    await db.update(toolPolicies).set({ enabled: false }).where(eq(toolPolicies.id, review!.id));
    expect(await tools()).toHaveLength(1);
    // A rule scoped to both the connection and the legacy name is visible only to the second decision.
    await db.insert(toolPolicies).values({ companyId, name: "Block this connector action", policyType: "block",
      selectors: { connectionId: connection.id, toolName } });
    expect(await tools()).toHaveLength(0);
  });
});

// Exercise the shipped gateway's local fixture tools. No outside service or adapter is required.
describeToolGatewayEmbeddedPostgres("tool review after a project move", () => {
  const h = createToolGatewayDbHarness();
  const read = "mcp-remote-fixture:echo", write = "mcp-remote-fixture:update_note";
  async function prepare(from: "project" | "none" = "project", clear = false) {
    const { company, agent, issue, run } = await createRunFixture(h.db);
    const companyId = company.id;
    const [a, b] = await h.db.insert(projects).values([{ companyId, name: "Admitted" }, { companyId, name: "Current" }]).returning();
    const projectId = from === "project" ? a!.id : null;
    await h.db.update(issues).set({ projectId }).where(eq(issues.id, issue.id));
    await h.db.update(heartbeatRuns).set({ contextSnapshot: { issueId: issue.id, admittedProjectId: projectId, projectId } })
      .where(eq(heartbeatRuns.id, run.id));
    await initializeRunIdentity(h.db, { companyId, runId: run.id, issueId: issue.id, responsibleUserId: null, cause: "company_default" });
    await h.db.update(issues).set({ projectId: clear ? null : b!.id }).where(eq(issues.id, issue.id));
    const gateway = createTestToolGatewayService(h.db);
    const session = await gateway.createSession(runSessionInput(company, agent, run));
    const rule = (policyType: "require_approval" | "block" | "allow" | "rate_limit", toolName: string, priority: number, target?: string) =>
      h.db.insert(toolPolicies).values({ companyId, name: `${toolName}-${policyType}`, policyType, priority,
        selectors: { toolName, ...(target ? { projectIds: [target] } : {}) },
        ...(policyType === "rate_limit" ? { config: { limit: 1, windowSeconds: 3600, keyBy: ["agent", "tool"] } } : {}) });
    const call = (message: string) => gateway.executeTool({ sessionToken: session.token, tool: read, parameters: { message } });
    return { gateway, companyId, issue, rule, call, a: a!.id, b: b!.id, session };
  }

  // Stop at the real review transaction. No connected action is sent outside the test.
  async function connectedReview() {
    const db = h.db;
    const { company, agent, issue } = await createRunFixture(db);
    const companyId = company.id, issueId = issue.id;
    const [a, b] = await db.insert(projects).values([{ companyId, name: "First" }, { companyId, name: "Next" }]).returning();
    await grantLegacyPluginTools(db, companyId, "fixture");
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, companyId);
    await db.insert(toolPolicies).values({ companyId, name: "Ask about reads", policyType: "require_approval",
      selectors: { connectionId: connection.id } });
    const gateway = createTestToolGatewayService(db);
    const policy = toolAccessPolicyService(db);
    async function request(admitted: string | null, live: string | null) {
      await db.update(issues).set({ projectId: admitted }).where(eq(issues.id, issueId));
      const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId: agent.id, issueId, invocationSource: "assignment",
        status: "running", contextSnapshot: { issueId, projectId: admitted, admittedProjectId: admitted } }).returning();
      await db.update(issues).set({ projectId: live }).where(eq(issues.id, issueId));
      const session = await gateway.createSession(runSessionInput(company, agent, run!));
      const input = { companyId, actor: { actorType: "agent" as const, actorId: agent.id, agentId: agent.id },
        runContext: { heartbeatRunId: run!.id, issueId, projectId: session.projectId },
        request: { connectionId: connection.id, catalogEntryId: catalogEntry.id, toolName: catalogEntry.toolName!, arguments: { limit: 10 } } };
      const decision = await policy.decide(input);
      expect(decision.decision).toBe("require_approval");
      const { actionRequest } = await policy.recordInvocation(input, decision);
      return { companyId, actionRequestId: actionRequest!.id, actor: { userId: "reviewer" }, decision: "approved" as const };
    }
    return { request, a: a!.id, b: b!.id };
  }

  it.each(["removed", "changed", "added"])("refuses to remember across a project move but still permits one approval: %s", async move => {
    const f = await connectedReview();
    const review = await f.request(move === "added" ? null : f.a, move === "removed" ? null : f.b);
    await expect(commitToolActionReview(h.db, { ...review, rememberAction: true })).rejects.toThrow(/project/i);
    expect(await h.db.select().from(toolPolicies).where(eq(toolPolicies.policyType, "trust_rule"))).toHaveLength(0);
    await expect(commitToolActionReview(h.db, review)).resolves.toMatchObject({ status: "approved" });
  });

  it("does not count a moved approval towards the next project's permission", async () => {
    const f = await connectedReview();
    await commitToolActionReview(h.db, await f.request(f.a, f.b));
    const current = await f.request(f.b, f.b);
    await commitToolActionReview(h.db, current);
    const promote = (approvalThreshold: number) => toolAccessPolicyService(h.db).createTrustRuleFromActionRequest({
      ...current, body: { argumentMode: "action", approvalThreshold },
    });
    await expect(promote(2)).rejects.toThrow(/found 1/);
    await expect(promote(1)).resolves.toMatchObject({ selectors: { projectId: f.b }, config: { trustRule: { sourceApprovalCount: 1 } } });
  });

  it("a move to no project still applies the old block before a global allow", async () => {
    const f = await prepare("project", true);
    await f.rule("allow", read, 10);
    await f.rule("block", read, 100, f.a);
    await expect(f.call("blocked")).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
  });

  it("applies the third project's restrictions when a task moves again after the session opened", async () => {
    const f = await prepare();
    const [third] = await h.db.insert(projects).values({ companyId: f.companyId, name: "Third" }).returning();
    await f.rule("allow", read, 10, f.a);
    await f.rule("block", read, 100, third!.id);
    await expect(f.call("before second move")).resolves.toMatchObject({ status: "completed" });
    await h.db.update(issues).set({ projectId: third!.id }).where(eq(issues.id, f.issue.id));
    await expect(f.call("after second move")).rejects.toMatchObject({ status: 403, reasonCode: "deny_policy_block" });
  });

  it.each(["project", "none"] as const)("executes an approved action once after a move from %s", async from => {
    const f = await prepare(from);
    await f.rule("allow", write, 10);
    await f.rule("require_approval", write, 100, f.b);
    await expect(f.gateway.executeTool({ sessionToken: f.session.token, tool: write, parameters: { noteId: "one", body: "Review" } }))
      .rejects.toMatchObject({ status: 409, reasonCode: "approval_required" });
    const [card] = await h.db.select().from(toolActionRequests);
    const approved = await f.gateway.approveActionRequest({ companyId: f.companyId, actionRequestId: card!.id, actor: { userId: "board-user" } });
    expect(approved).toMatchObject({ status: "executed" });
    expect(await h.db.select().from(toolInvocations).where(eq(toolInvocations.status, "succeeded"))).toHaveLength(1);
  });

  it("a destination approval alone grants neither visibility nor a review card", async () => {
    const f = await prepare();
    await f.rule("require_approval", write, 1, f.b);
    const visible = await f.gateway.listToolsForSession(f.session.token);
    expect(visible.map(tool => tool.name)).not.toContain(write);
    await expect(f.gateway.executeTool({ sessionToken: f.session.token, tool: write, parameters: { noteId: "one", body: "Review" } }))
      .rejects.toMatchObject({ status: 403 });
    expect(await h.db.select().from(toolActionRequests)).toHaveLength(0);
  });

  it.each(["global", "destination"] as const)("enforces the %s rate limit once, even before approval", async source => {
    const f = await prepare("none");
    await f.rule("rate_limit", read, 1, source === "destination" ? f.b : undefined);
    await f.rule("allow", read, 10);
    await expect(f.call("first")).resolves.toMatchObject({ status: "completed" });
    const counters = await h.db.select().from(toolRateLimitCounters);
    expect(counters.map(row => row.remaining)).toEqual([0]);
    await f.rule("require_approval", read, 5);
    await expect(f.call("second")).rejects.toMatchObject({ reasonCode: "rate_limited" });
    expect(await h.db.select().from(toolActionRequests)).toHaveLength(0);
  });
});
