import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, companyMemberships, companySecrets, connectionGrants, createDb,
  heartbeatRuns, issues, toolAccessAuditEvents, toolCallEvents, toolConnections, toolInvocations, toolProfileEntries, toolProfiles, userSecretDeclarations } from "@paperclipai/db";
import { mcpGatewayProtocolRoutes, toolGatewayRoutes } from "../routes/tool-gateway.js";
import { createRunOutputSecretStore, redactRegisteredSecretValues } from "../services/run-secret-redaction.js";
import { toolAccessService } from "../services/tool-access.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const live = process.env.PAPERCLIP_ONEPASSWORD_LIVE === "1";
const fixtureState = vi.hoisted(() => ({ calls: 0, items: new Map<string, Record<string, unknown>>() }));
vi.mock("../services/connectors/onepassword/client.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/connectors/onepassword/client.js")>();
  const callOnePassword = async (headers: Record<string, string>, tool: string, parameters: unknown, ms?: number) => {
    if (process.env.PAPERCLIP_ONEPASSWORD_LIVE === "1") return actual.callOnePassword(headers, tool, parameters, ms);
    if (headers.Authorization === "Bearer ops_malformed") return actual.callOnePassword(headers, tool, parameters, ms);
    const { onePasswordArguments } = await import("../services/connectors/onepassword/catalog.js");
    const args = onePasswordArguments(tool, parameters);
    fixtureState.calls++;
    if (headers.Authorization === "Bearer ops_rejected") throw new Error("1Password rejected the fixture credential");
    if (tool === "onepassword_list_vaults") return [{ id: "a".repeat(26), title: "Disposable test vault" }];
    if (tool === "onepassword_create_item") {
      const item = { ...args, id: "b".repeat(26), version: 1 };
      fixtureState.items.set(String(item.id), item); return item;
    }
    if (tool === "onepassword_update_item") {
      const item = { ...fixtureState.items.get(String(args.itemId)), ...args };
      fixtureState.items.set(String(args.itemId), item); return item;
    }
    if (tool === "onepassword_get_item") return fixtureState.items.get(String(args.itemId));
    if (tool === "onepassword_list_items") return [...fixtureState.items.values()].filter(item => item.vaultId === args.vaultId && !item.archived);
    if (tool === "onepassword_resolve_secret") return { value: "disposable-secret" };
    if (tool === "onepassword_archive_item") {
      const item = fixtureState.items.get(String(args.itemId));
      if (item) item.archived = true;
      return { archived: true };
    }
    if (tool === "onepassword_delete_item") {
      fixtureState.items.delete(String(args.itemId));
      return { deleted: true };
    }
    return { success: true };
  };
  return { ...actual, callOnePassword, executeOnePasswordTool: (input: Parameters<typeof actual.executeOnePasswordTool>[0]) =>
    process.env.PAPERCLIP_ONEPASSWORD_LIVE === "1" ? actual.executeOnePasswordTool(input)
      : callOnePassword(input.headers, input.toolName, input.parameters) };
});

const support = await getEmbeddedPostgresTestSupport();
const actor = { actorType: "user" as const, actorId: "onepassword-reviewer" };
const credential = live ? process.env.OP_SERVICE_ACCOUNT_TOKEN! : "ops_fixture-credential";

(support.supported ? describe : describe.skip)(live ? "1Password LIVE governed lifecycle" : "1Password governed lifecycle", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    if (!credential) throw new Error("Live proof requires OP_SERVICE_ACCOUNT_TOKEN");
    temp = await startEmbeddedPostgresTestDatabase("onepassword-connector-");
    db = createDb(temp.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temp?.cleanup(); });

  async function fixture(personal = false) {
    const [company] = await db.insert(companies).values({ name: "1Password connector test", issuePrefix: `OP${randomUUID().slice(0, 6)}` }).returning();
    await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: actor.actorId, membershipRole: "admin", status: "active" });
    const service = toolAccessService(db, { deploymentMode: "authenticated" });
    const connected = await service.connectGalleryApp(company.id, { galleryKey: "1password", connectionMethodKey: "service-account",
      ...(personal ? { grantKind: "user" as const } : {}), credentialValues: { "credentials.authorization": credential } }, actor);
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Vault test agent", role: "engineer", adapterType: "process" }).returning();
    await service.finishGalleryAppConnection(company.id, connected.connectionId, {
      enabledCatalogEntryIds: connected.catalog.map(entry => entry.id), askFirstCatalogEntryIds: [], access: { agentIds: [agent.id] },
    }, actor);
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Disposable connector proof", assigneeAgentId: agent.id }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, issueId: issue.id,
      scopeKind: "issue", invocationSource: "on_demand", status: "running", responsibleUserId: actor.actorId, contextSnapshot: { issueId: issue.id } }).returning();
    const gateway = createToolGatewayService(db);
    const session = await gateway.createSession({ companyId: company.id, agentId: agent.id, runId: run.id, issueId: issue.id });
    const tools = await gateway.listToolsForSession(session.token);
    const call = async (name: string, parameters: unknown) => {
      if (live) console.info(`Live 1Password action: ${name}`);
      const tool = tools.find(entry => entry.upstreamToolName === name);
      if (!tool) throw new Error(`Missing reviewed tool: ${name}`);
      const output = await gateway.executeTool({ sessionToken: session.token, tool: tool.name, parameters, idempotencyKey: randomUUID() });
      expect(JSON.stringify(output).includes(credential)).toBe(false);
      return output as { result?: { content?: string; data?: { structuredContent?: unknown } } };
    };
    return { company, service, connected, agent, run, issue, gateway, session, tools, call };
  }

  it.each([false, true])("vaults credentials with the selected ownership and runs reads/writes (personal=%s)", async personal => {
    const f = await fixture(personal);
    const [grant] = await db.select().from(connectionGrants).where(eq(connectionGrants.connectionId, f.connected.connectionId));
    const [secret] = await db.select().from(companySecrets).where(eq(companySecrets.id, grant.credentialSecretRefs[0]!.secretId));
    expect(secret.scope).toBe(personal ? "user" : "company");
    expect(secret.ownerUserId).toBe(personal ? actor.actorId : null);
    if (personal) {
      const declarations = await db.select().from(userSecretDeclarations).where(eq(userSecretDeclarations.companyId, f.company.id));
      expect(declarations.some(entry => entry.configPath === "credentials.authorization")).toBe(true);
    }
    expect(f.tools).toHaveLength(8);
    expect(f.connected.catalog.find(entry => entry.toolName === "onepassword_delete_item")?.riskLevel).toBe("destructive");
    expect(f.connected.catalog.find(entry => entry.toolName === "onepassword_create_item")?.riskLevel).toBe("write");
    expect(JSON.stringify(await f.service.getConnection(f.connected.connectionId)).includes(credential)).toBe(false);
    const vaults = await f.call("onepassword_list_vaults", {});
    const data = vaults.result?.data?.structuredContent as Array<{ id: string }>;
    expect(Array.isArray(data) && data.length > 0).toBe(true);
    const vaultId = data[0]!.id;
    let itemId: string | undefined;
    try {
      const created = await f.call("onepassword_create_item", { vaultId, title: `Paperclip disposable connector proof ${randomUUID()}`,
        category: "SecureNote", notes: "Synthetic connector test data", fields: [{ id: "test_secret", title: "Test secret", fieldType: "Concealed", value: "disposable-secret" }] });
      itemId = (created.result?.data?.structuredContent as { id: string }).id;
      expect(typeof itemId === "string").toBe(true);
      const listed = await f.call("onepassword_list_items", { vaultId });
      expect((listed.result?.data?.structuredContent as Array<{ id: string }>).some(item => item.id === itemId)).toBe(true);
      const read = await f.call("onepassword_get_item", { vaultId, itemId });
      expect(JSON.stringify(read).includes("Synthetic connector test data")).toBe(true);
      await f.call("onepassword_update_item", { vaultId, itemId, notes: "Updated synthetic connector test data" });
      const reread = await f.call("onepassword_get_item", { vaultId, itemId });
      expect(JSON.stringify(reread).includes("Updated synthetic connector test data")).toBe(true);
      const resolved = await f.call("onepassword_resolve_secret", { reference: `op://${vaultId}/${itemId}/test_secret` });
      expect(JSON.stringify(resolved).includes("disposable-secret")).toBe(true);
      // The agent reads the value in one step: `content` is the bare value, and the structured result is still { value }.
      expect(resolved.result?.content).toBe("disposable-secret");
      expect(resolved.result?.data?.structuredContent).toEqual({ value: "disposable-secret" });
      await f.service.refreshCatalog(f.connected.connectionId, actor);
      await f.service.reconnectGalleryApp(f.connected.connectionId, f.company.id, { credentialValues: { "credentials.authorization": credential } }, actor);
      await f.call("onepassword_get_item", { vaultId, itemId });
      const archived = await f.call("onepassword_archive_item", { vaultId, itemId });
      expect(archived.result?.data?.structuredContent).toEqual({ archived: true });
    } finally {
      if (itemId) {
        const deleted = await f.call("onepassword_delete_item", { vaultId, itemId });
        expect(deleted.result?.data?.structuredContent).toEqual({ deleted: true });
      }
    }
    const remaining = await f.call("onepassword_list_items", { vaultId });
    expect((remaining.result?.data?.structuredContent as Array<{ id: string }>).some(item => item.id === itemId)).toBe(false);
    const audit = await db.select().from(toolAccessAuditEvents).where(eq(toolAccessAuditEvents.companyId, f.company.id));
    expect(audit.length > 0).toBe(true);
    expect(JSON.stringify(audit).includes(credential)).toBe(false);
    await f.service.archiveConnection(f.connected.connectionId, f.company.id, actor);
    await expect(f.call("onepassword_list_vaults", {})).rejects.toThrow();
    expect(await f.gateway.listToolsForSession(f.session.token)).toHaveLength(0);
  }, 180_000);

  it.skipIf(live)("hands a resolved secret to the agent as its bare value through the gateway API and the MCP route, and keeps every stored copy masked", async () => {
    const f = await fixture();
    const reference = `op://${"a".repeat(26)}/${"b".repeat(26)}/test_secret`;
    const resolveTool = f.tools.find(entry => entry.upstreamToolName === "onepassword_resolve_secret")!;
    const vaultsTool = f.tools.find(entry => entry.upstreamToolName === "onepassword_list_vaults")!;
    const app = express();
    app.use(express.json());
    app.use(mcpGatewayProtocolRoutes(f.gateway));
    app.use("/api", toolGatewayRoutes(db, f.gateway));
    const api = (tool: string, parameters: unknown) => request(app).post("/api/tool-gateway/tools/call")
      .set("x-paperclip-tool-gateway-token", f.session.token).send({ tool, parameters, idempotencyKey: randomUUID() }).expect(200);
    // The gateway API (the path a code-mode agent's call takes): the value is the whole text, not JSON, and the structured result keeps { value }.
    const resolved = await api(resolveTool.name, { reference });
    expect(resolved.body.result.content).toBe("disposable-secret");
    expect(resolved.body.result.data.structuredContent).toEqual({ value: "disposable-secret" });
    // Another action's text is still its JSON.
    const vaults = await api(vaultsTool.name, {});
    expect(vaults.body.result.content).toBe(JSON.stringify(vaults.body.result.data.structuredContent));
    // Registered for the run's redaction before the result left, so every copy read back for the run masks the bare value.
    const registered = await createRunOutputSecretStore(db).valuesForRun(f.company.id, f.run.id);
    expect(registered).toContain("disposable-secret");
    expect(JSON.stringify(redactRegisteredSecretValues(resolved.body.result, registered)).includes("disposable-secret")).toBe(false);
    // The MCP route: the text content is the bare value too.
    const [profile] = await db.insert(toolProfiles).values({ companyId: f.company.id, profileKey: `op-${randomUUID()}`, name: "1Password bare value", defaultAction: "deny" }).returning();
    await db.insert(toolProfileEntries).values({ companyId: f.company.id, profileId: profile.id, selectorType: "tool_name", effect: "include", toolName: resolveTool.name });
    const named = await f.gateway.createNamedGateway({ companyId: f.company.id, body: { name: "1Password bare value", profileId: profile.id } });
    const token = await f.gateway.createNamedGatewayToken({ companyId: f.company.id, gatewayId: named.id, body: { name: "Test", clientLabel: "Test", ownerNote: "" } });
    const mcp = await request(app).post(named.endpointPath).set("authorization", `Bearer ${token.token}`)
      .send({ jsonrpc: "2.0", id: 1, method: "tools/call", params: { name: resolveTool.name, arguments: { reference } } }).expect(200);
    expect(mcp.body.result.content).toEqual([{ type: "text", text: "disposable-secret" }]);
    // Stored copies of all three calls (the MCP client has no run to register the value for): the invocation records, call events and audit trail never hold it.
    const stored = JSON.stringify([
      await db.select().from(toolInvocations).where(eq(toolInvocations.companyId, f.company.id)),
      await db.select().from(toolCallEvents).where(eq(toolCallEvents.companyId, f.company.id)),
      await db.select().from(toolAccessAuditEvents).where(eq(toolAccessAuditEvents.companyId, f.company.id)),
    ]);
    expect(stored.includes("disposable-secret")).toBe(false);
  }, 120_000);

  it.skipIf(live)("enforces action policy, company scope, and revocation on retained sessions", async () => {
    const f = await fixture();
    await f.service.finishGalleryAppConnection(f.company.id, f.connected.connectionId, {
      enabledCatalogEntryIds: f.connected.catalog.filter(entry => entry.riskLevel === "read").map(entry => entry.id),
      askFirstCatalogEntryIds: [], access: { agentIds: [f.agent.id] },
    }, actor);
    let before = fixtureState.calls;
    await expect(f.call("onepassword_create_item", { vaultId: "a".repeat(26), title: "Blocked", category: "SecureNote" })).rejects.toThrow();
    expect(fixtureState.calls).toBe(before);
    await expect(f.gateway.createSession({ companyId: randomUUID(), agentId: f.agent.id, runId: f.run.id, issueId: f.issue.id })).rejects.toThrow();
    await db.update(toolConnections).set({ enabled: false }).where(and(eq(toolConnections.id, f.connected.connectionId), eq(toolConnections.companyId, f.company.id)));
    before = fixtureState.calls;
    await expect(f.call("onepassword_list_vaults", {})).rejects.toThrow();
    expect(fixtureState.calls).toBe(before);
  });

  it.skipIf(live)("answers a malformed service account token with 422, not a server failure", async () => {
    const [company] = await db.insert(companies).values({ name: "1Password invalid token", issuePrefix: `OP${randomUUID().slice(0, 6)}` }).returning();
    await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: actor.actorId, membershipRole: "admin", status: "active" });
    const service = toolAccessService(db, { deploymentMode: "authenticated" });
    const error = await service.connectGalleryApp(company.id, { galleryKey: "1password", connectionMethodKey: "service-account",
      credentialValues: { "credentials.authorization": "ops_malformed" } }, actor).then(() => null, (caught: unknown) => caught);
    expect(error).toMatchObject({
      status: 422,
      message: "Enter a valid 1Password service account token for a 1Password.com, .ca, or .eu account.",
      details: { code: "onepassword_credential_invalid" },
    });
  });

  it.skipIf(!live)("qualifies a read-only service account through connect, gateway, reconnect and removal", async () => {
    const f = await fixture(true);
    await f.call("onepassword_list_vaults", {});
    await f.service.refreshCatalog(f.connected.connectionId, actor);
    const reconnected = await f.service.reconnectGalleryApp(f.connected.connectionId, f.company.id, {
      credentialValues: { "credentials.authorization": credential },
    }, actor);
    expect(reconnected.connection.id).toBe(f.connected.connectionId);
    await f.call("onepassword_list_vaults", {});
    const audit = await db.select().from(toolAccessAuditEvents).where(eq(toolAccessAuditEvents.companyId, f.company.id));
    expect(audit.length > 0 && !JSON.stringify(audit).includes(credential)).toBe(true);
    await f.service.archiveConnection(f.connected.connectionId, f.company.id, actor);
    await expect(f.call("onepassword_list_vaults", {})).rejects.toThrow();
    expect(await f.gateway.listToolsForSession(f.session.token)).toHaveLength(0);
  }, 120_000);
});
