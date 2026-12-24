// Fork: a direct app name outlives the identity that prepared the catalog, not its permissions.
import { randomUUID } from "node:crypto";
import { createServer, type ServerResponse } from "node:http";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { activityLog, agents, authUsers, companies, companyMemberships, connectionGrants, createDb, heartbeatRuns,
  issues, toolCatalogEntries, toolConnectionInstalls, toolConnections, toolProfiles } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createListingFixture, recordingDb } from "./helpers/tool-gateway-listing-fixture.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { acceptSteeredIdentity, captureRunIdentity, reserveSteeredIdentity } from "../services/run-identity.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { CALL_TOOL, SEARCH_TOOL } from "../services/native-runtime/assigned-mcp-tools.js";
import { createLiveAssignedMcpTools } from "../services/native-runtime/live-assigned-mcp-tools.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";

describe("direct names after an accepted instruction", () => {
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("paperclip-direct-identity-");
    db = createDb(temp.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temp?.cleanup(); });

  it.each(["different person", "same person", "revoked", "definition changed"] as const)("assignment then steer: %s", async scenario => {
    const calls: string[] = [];
    let finish: ServerResponse | undefined;
    const server = createServer(async (req, res) => {
      // The heartbeat's process is running, and remains so until the calls are complete.
      if (req.url === "/running") { finish = res; return; }
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(Buffer.from(chunk));
      const { id, method, params } = JSON.parse(Buffer.concat(chunks).toString() || "{}");
      if (method === "tools/call") calls.push(params.arguments.query);
      else if (method !== "initialize") { res.writeHead(method === "notifications/initialized" ? 202 : 204).end(); return; }
      const result = method === "initialize" ? { protocolVersion: "2025-03-26", capabilities: { tools: {} },
        serverInfo: { name: "Calendar", version: "1" } } : { content: [{ type: "text", text: "April" }] };
      res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ jsonrpc: "2.0", id, result }));
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("MCP fixture did not listen");
    const url = `http://127.0.0.1:${address.port}`;
    const heartbeat = heartbeatService(db);
    let active: { companyId: string; issueId: string } | undefined;
    let authority: PaperclipRunnerToolAuthority | undefined;
    try {
      const f = await createListingFixture(db, 3);
      const companyId = f.company.id, agentId = f.agent.id, issueId = f.issue.id, connectionId = f.connection.id;
      active = { companyId, issueId };
      const a = randomUUID(), b = randomUUID();
      await db.insert(authUsers).values([a, b].map(id => ({ id, name: id, email: `${id}@example.test`,
        emailVerified: true, createdAt: new Date(), updatedAt: new Date() })));
      await db.insert(companyMemberships).values([a, b].map(principalId => ({ companyId, principalType: "user" as const,
        principalId, status: "active" as const, membershipRole: "owner" as const })));
      await db.update(companies).set({ defaultResponsibleUserId: a }).where(eq(companies.id, companyId));
      await db.update(issues).set({ responsibleUserId: a }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
        .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, f.run.id)));
      await db.update(agents).set({ status: "idle", adapterConfig: { command: process.execPath, timeoutSec: 45,
        args: ["-e", `require('node:http').get('${url}/running', r => r.resume())`] } })
        .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
      await db.update(toolConnections).set({ config: { url: `${url}/mcp` } })
        .where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.id, connectionId)));
      await db.update(toolProfiles).set({ defaultAction: "allow" }).where(eq(toolProfiles.companyId, companyId));
      const run = await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
      expect(run).toBeTruthy();
      await heartbeat.resumeQueuedRuns();
      await expect.poll(() => Boolean(finish), { timeout: 15_000 }).toBe(true);
      const binding = { companyId, agentId, issueId, runId: run!.id };
      const initial = await captureRunIdentity(db, binding);
      expect(initial.context?.id).toBeTruthy();
      await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: agentId });
      await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", isDefault: true });
      const recorded = recordingDb(db);
      const gateway = createToolGatewayService(recorded.db, { toolActionSigningSecret: randomUUID() });
      const apps = createLiveAssignedMcpTools({ db, binding, gateway, budget: { toolCatalog: undefined } });
      authority = new PaperclipRunnerToolAuthority(db, { ...binding, assignedMcpTools: apps });
      await authority.prepareDirectTools();
      const search = async (query: string) => (await apps.execute({ tool: SEARCH_TOOL, arguments: { query } }) as
        Awaited<ReturnType<typeof gateway.searchRunTools>>).tools[0]!;
      const name = apps.directToolNames!.find(key => key.includes("tool_0001"))!;
      expect(name, JSON.stringify(apps.directToolNames)).toBeTruthy();
      const old = await search(name);
      expect(old.name).toBe(name); // A wrapper using the exact direct alias still owns its ref.
      const direct = (query: string) => apps.execute({ tool: name, arguments: { query } });
      const candidateReads = async (query: string) => {
        recorded.statements.length = 0;
        await direct(query);
        return recorded.statements.filter(s => s.includes('from "tool_catalog_entries" inner join "tool_connections"') &&
          s.includes('"version_hash"') && !s.includes('"input_schema"')).length;
      };
      const unchanged = await candidateReads("before");
      expect(unchanged).toBe(1); // Invocation only, no second lookup for discovery.
      expect(calls).toEqual(["before"]);
      const author = scenario === "different person" ? b : a;
      const message = await issueService(db).addComment(issueId, "Check April.", { userId: author }, { authorType: "user" });
      const pending = await reserveSteeredIdentity(db, { ...binding, messageId: message.id });
      await db.transaction(tx => acceptSteeredIdentity(tx, pending!));
      const current = await captureRunIdentity(db, binding);
      expect(current.context?.id).not.toBe(initial.context?.id);
      expect(current.context?.responsibleUserId).toBe(author);
      await authority.prepareDirectTools();
      const wrap = (item: typeof old) => apps.execute({ tool: CALL_TOOL, arguments: {
        name: item.name, ref: item.ref, arguments: { query: "wrapped" },
      } });
      await expect(wrap(old)).rejects.toMatchObject({ reasonCode: "run_tool_reference_invalid" });
      if (scenario === "different person") {
        // Accepted, not yet read: this can still be the first person's call.
        await expect(direct("after")).rejects.toMatchObject({ reasonCode: "run_tool_reference_invalid" });
        expect(calls).toEqual(["before"]);
        await wrap(await search("tool_0001"));
        expect(calls).toEqual(["before", "wrapped"]);
        return;
      }
      if (scenario === "revoked") {
        await db.delete(toolConnectionInstalls).where(and(eq(toolConnectionInstalls.companyId, companyId),
          eq(toolConnectionInstalls.connectionId, connectionId)));
        await expect(direct("after")).rejects.toMatchObject({ reasonCode: "run_tool_unavailable" });
      } else if (scenario === "definition changed") {
        await db.update(toolCatalogEntries).set({ versionHash: randomUUID() }).where(and(
          eq(toolCatalogEntries.companyId, companyId), eq(toolCatalogEntries.id, f.entries[1]!.id)));
        await expect(direct("after")).rejects.toMatchObject({ reasonCode: "tool_definition_changed" });
      } else {
        await wrap(await search("tool_0001"));
        expect(await candidateReads("after")).toBe(unchanged + 1);
        expect(await candidateReads("again")).toBe(unchanged);
        await expect(wrap(old)).rejects.toMatchObject({ reasonCode: "run_tool_reference_invalid" });
        expect(calls).toEqual(["before", "wrapped", "after", "again"]);
        const audit = await db.select({ user: activityLog.responsibleUserId }).from(activityLog).where(and(
          eq(activityLog.companyId, companyId), eq(activityLog.runId, run!.id), eq(activityLog.action, "tool_gateway.call_completed")))
          .orderBy(activityLog.createdAt);
        expect(audit.slice(-2)).toEqual([{ user: author }, { user: author }]);
        return;
      }
      expect(calls).toEqual(["before"]);
    } finally {
      authority?.close();
      if (active && finish) await db.update(issues).set({ status: "done", completedAt: new Date() })
        .where(and(eq(issues.companyId, active.companyId), eq(issues.id, active.issueId)));
      finish?.end();
      await heartbeat.drainActiveRunExecutions();
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  }, 90_000);
});
