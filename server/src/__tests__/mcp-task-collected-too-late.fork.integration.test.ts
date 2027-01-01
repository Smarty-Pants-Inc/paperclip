import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { agents, companies, companyMemberships, heartbeatRuns, issues, toolConnections, toolMcpTasks } from "@paperclipai/db";
import { instanceSettingsService } from "../services/instance-settings.js";
import { forgetMcpHttpSessions, MCP_MODERN_PROTOCOL_VERSION } from "../services/mcp-http.js";
import { MCP_TASKS_EXTENSION_ID } from "../services/mcp-tasks.js";
import { toolAccessService } from "../services/tool-access.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { createToolGatewayDbHarness, describeToolGatewayEmbeddedPostgres } from "./helpers/tool-gateway-service-harness.js";

/** An app that answers "build" with a task and never finishes it. */
function builds() {
  const state = { away: false, started: 0 };
  return { state, async request(_url: string, init: RequestInit) {
    if (state.away) throw Object.assign(new TypeError("fetch failed"), { cause: Object.assign(new Error("connect ECONNREFUSED"), { code: "ECONNREFUSED", syscall: "connect" }) });
    const rpc = JSON.parse(String(init.body)) as { id?: unknown; method: string };
    const ok = (result: object) => Response.json({ jsonrpc: "2.0", id: rpc.id, result: { resultType: "complete", ...result } });
    const at = new Date().toISOString(), task = { taskId: "task-1", status: "working", createdAt: at, lastUpdatedAt: at, ttlMs: 3_600_000, pollIntervalMs: 20 };
    if (rpc.method === "server/discover") return ok({ supportedVersions: [MCP_MODERN_PROTOCOL_VERSION], capabilities: { tools: {}, extensions: { [MCP_TASKS_EXTENSION_ID]: {} } } });
    if (rpc.method === "tools/list") return ok({ tools: [{ name: "build", description: "build", inputSchema: { type: "object", properties: {} }, annotations: { readOnlyHint: true } }] });
    if (rpc.method === "tools/call") { state.started += 1; return ok({ ...task, resultType: "task" }); }
    if (rpc.method === "tasks/get") return ok(task);
    return Response.json({ jsonrpc: "2.0", id: rpc.id, error: { code: -32601, message: "Method not found" } }, { status: 404 });
  } };
}

describeToolGatewayEmbeddedPostgres("a provider's task that is collected too late", () => {
  const h = createToolGatewayDbHarness();

  it("is never started twice when collecting it failed before the app was reached and it is gone afterwards", async () => {
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "0".repeat(64));
    const db = h.db, app = builds(), actor = { actorType: "user" as const, actorId: "builder", actorSource: "local_implicit" as const };
    await instanceSettingsService(db).updateExperimental({ enableMcpTasks: true });
    try {
      const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
      await db.insert(companies).values({ id: companyId, name: "Builds", issuePrefix: `B${companyId.slice(0, 5).toUpperCase()}` });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: actor.actorId, status: "active", membershipRole: "admin" });
      await db.insert(agents).values({ id: agentId, companyId, name: "Builder", role: "engineer", adapterType: "process", adapterConfig: {}, runtimeConfig: {} });
      await db.insert(issues).values({ id: issueId, companyId, title: "Ship it", status: "in_progress", assigneeAgentId: agentId });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", contextSnapshot: { issueId } });
      const options = { deploymentMode: "local_trusted" as const, deploymentExposure: "private" as const, toolActionSigningSecret: "builds-signing-key",
        remoteHttpEndpointLookup: async () => [{ address: "8.8.8.8", family: 4 as const }], remoteHttpRequest: app.request };
      const access = toolAccessService(db, options);
      const { connectionId, catalog } = await access.connectGalleryApp(companyId, { link: "https://builds.example.com/mcp", name: "Builds" }, actor);
      await access.finishGalleryAppConnection(companyId, connectionId, { enabledCatalogEntryIds: catalog.map(entry => entry.id), askFirstCatalogEntryIds: [], access: "all_agents" }, actor);
      let gateway = createToolGatewayService(db, options);
      const session = await gateway.createSession({ companyId, agentId, runId });
      const tool = (await gateway.listToolsForSession(session.token)).find(item => item.connectionId === connectionId)!;
      const build = (timeoutMs: number) => gateway.executeTool({ sessionToken: session.token, tool: tool.name, parameters: { ref: "main" }, timeoutMs, idempotencyKey: "deploy-44" });
      await expect(build(400)).rejects.toMatchObject({ reasonCode: "provider_task_pending" });

      // Our server starts again, and the app is reached with a session by now: opening it is what fails.
      const [{ config }] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId)) as [typeof toolConnections.$inferSelect];
      await db.update(toolConnections).set({ config: { ...config, mcpSessionRequired: true, mcpProtocolVersion: "2025-06-18" } }).where(eq(toolConnections.id, connectionId));
      forgetMcpHttpSessions(connectionId);
      gateway = createToolGatewayService(db, options);
      app.state.away = true;
      await expect(build(2_000)).rejects.toMatchObject({ reasonCode: "mcp_remote_fetch_failed", message: expect.not.stringContaining("before it was sent") });
      app.state.away = false;
      // Finished and collected or forgotten long ago: nothing is left to attach to.
      await db.delete(toolMcpTasks).where(eq(toolMcpTasks.companyId, companyId));
      await expect(build(2_000)).rejects.toMatchObject({ reasonCode: "failed_call_not_repeated" });
      expect(app.state.started).toBe(1);
    } finally {
      await instanceSettingsService(db).updateExperimental({ enableMcpTasks: false });
      vi.unstubAllEnvs();
    }
  }, 40_000);
});
