import { EventEmitter } from "node:events";
import { PassThrough } from "node:stream";
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, companyMemberships, createDb, heartbeatRuns, issues, toolAccessAuditEvents, toolCallEvents,
  toolInvocations, activityLog, issueThreadInteractions, toolActionRequests, toolPolicies } from "@paperclipai/db";
import { mcpGatewayProtocolRoutes, toolGatewayRoutes } from "../routes/tool-gateway.js";
import { summarizeToolValue } from "../services/tool-content-guards.js";
import { createRunOutputSecretStore, redactRegisteredSecretValues } from "../services/run-secret-redaction.js";
import { toolAccessService } from "../services/tool-access.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// The provider is stubbed at the 1Password SDK boundary: the SDK's client (createClient) and the worker thread it runs in. Everything of ours
// between the gateway and the SDK is real: the gateway, the connector's client.ts (token check, arguments, result limits), worker.ts and sdk.ts.
const stub = vi.hoisted(() => ({ secret: "disposable-secret", resolveCalls: 0, worker: null as null | { emitter: import("node:events").EventEmitter; data: unknown }, runs: 0 }));
vi.mock("@1password/sdk", async importOriginal => {
  const actual = await importOriginal<typeof import("@1password/sdk")>();
  return { ...actual, createClient: async () => ({
    vaults: { list: async () => [{ id: "a".repeat(26), title: "Disposable test vault" }] },
    secrets: { resolve: async () => { stub.resolveCalls++; return stub.secret; } },
    items: { create: async (params: Record<string, unknown>) => ({ ...params, id: "c".repeat(26), version: 1 }) },
  }) };
});
vi.mock("node:worker_threads", async importOriginal => {
  const actual = await importOriginal<typeof import("node:worker_threads")>();
  const { EventEmitter: Emitter } = await import("node:events");
  const { PassThrough: Pass } = await import("node:stream");
  // A worker for a 1Password action runs the connector's own worker module in this process; any other worker is the real one.
  class StubWorker extends Emitter {
    stdout = new Pass(); stderr = new Pass();
    constructor(source: string | URL, options: { workerData?: { tool?: unknown } } & Record<string, unknown>) {
      super();
      if (typeof options?.workerData?.tool !== "string" || !options.workerData.tool.startsWith("onepassword_"))
        return new actual.Worker(source as never, options as never) as never;
      stub.worker = { emitter: this, data: options.workerData };
      queueMicrotask(() => { vi.resetModules(); stub.runs++; void import("../services/connectors/onepassword/worker.js"); });
    }
    async terminate() { return 0; }
  }
  return { ...actual, Worker: StubWorker, get parentPort() { return { postMessage: (message: unknown) => stub.worker!.emitter.emit("message", message) }; },
    get workerData() { return stub.worker?.data; } };
});

const support = await getEmbeddedPostgresTestSupport();
const actor = { actorType: "user" as const, actorId: "onepassword-reviewer" };
const serviceAccountToken = `ops_${Buffer.from(JSON.stringify({ signInAddress: "my.1password.com" })).toString("base64url")}`;

(support.supported ? describe : describe.skip)("1Password resolve_secret bare value (fork)", () => {
  let db: ReturnType<typeof createDb>;
  let temp: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temp = await startEmbeddedPostgresTestDatabase("onepassword-bare-value-");
    db = createDb(temp.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await temp?.cleanup(); });

  async function fixture(personal = false) {
    const [company] = await db.insert(companies).values({ name: "1Password connector test", issuePrefix: `OP${randomUUID().slice(0, 6)}` }).returning();
    await db.insert(companyMemberships).values({ companyId: company.id, principalType: "user", principalId: actor.actorId, membershipRole: "admin", status: "active" });
    const service = toolAccessService(db, { deploymentMode: "authenticated" });
    const connected = await service.connectGalleryApp(company.id, { galleryKey: "1password", connectionMethodKey: "service-account",
      ...(personal ? { grantKind: "user" as const } : {}), credentialValues: { "credentials.authorization": serviceAccountToken } }, actor);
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
      const tool = tools.find(entry => entry.upstreamToolName === name);
      if (!tool) throw new Error(`Missing reviewed tool: ${name}`);
      const output = await gateway.executeTool({ sessionToken: session.token, tool: tool.name, parameters, idempotencyKey: randomUUID() });
      return output as { result?: { content?: string; data?: { structuredContent?: unknown } } };
    };
    return { company, service, connected, agent, run, issue, gateway, session, tools, call };
  }


  const reference = `op://${"a".repeat(26)}/${"b".repeat(26)}/test_secret`;
  const storedCopies = async (companyId: string) => JSON.stringify([
    await db.select().from(toolInvocations).where(eq(toolInvocations.companyId, companyId)),
    await db.select().from(toolCallEvents).where(eq(toolCallEvents.companyId, companyId)),
    await db.select().from(toolAccessAuditEvents).where(eq(toolAccessAuditEvents.companyId, companyId)),
    await db.select().from(activityLog).where(eq(activityLog.companyId, companyId)),
    await db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, companyId)),
    await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.companyId, companyId)),
  ]);
  const appFor = (f: Awaited<ReturnType<typeof fixture>>) => {
    const router = express();
    router.use(express.json());
    router.use(mcpGatewayProtocolRoutes(f.gateway));
    router.use("/api", toolGatewayRoutes(db, f.gateway));
    return router;
  };

  // Every path that stores a result summary, for a long value and for a short one (PIN, CVV, a short password: under the run registry's
  // minimum length, so only the call's own note of what it handed over can mask it).
  it.each([["disposable-secret", "a long value"], ["pin123", "a 6-character value"]])("hands %s to the agent as its bare value on every run-bound path and an operator's test call, and stores no copy (%s)", async secret => {
    stub.secret = secret;
    const f = await fixture();
    const resolveTool = f.tools.find(entry => entry.upstreamToolName === "onepassword_resolve_secret")!;
    const vaultsTool = f.tools.find(entry => entry.upstreamToolName === "onepassword_list_vaults")!;
    const server = appFor(f);
    const api = (tool: string, parameters: unknown) => request(server).post("/api/tool-gateway/tools/call")
      .set("x-paperclip-tool-gateway-token", f.session.token).send({ tool, parameters, idempotencyKey: randomUUID() }).expect(200);
    // What a code-mode agent receives (the assigned tools return the gateway's result): the value is the whole text, not JSON.
    const direct = await f.gateway.executeTool({ sessionToken: f.session.token, tool: resolveTool.name, parameters: { reference }, idempotencyKey: randomUUID() }) as
      { result: { content: string; data: { structuredContent: unknown } } };
    expect(direct.result.content).toBe(secret);
    expect(direct.result.data.structuredContent).toEqual({ value: secret });
    const resolved = await api(resolveTool.name, { reference });
    expect(resolved.body.result.content).toBe(secret);
    expect(resolved.body.result.data.structuredContent).toEqual({ value: secret });
    // Another action's text is still its JSON.
    const vaults = await api(vaultsTool.name, {});
    expect(vaults.body.result.content).toBe(JSON.stringify(vaults.body.result.data.structuredContent));
    // A long value is registered for the run before the result left, so every copy read back for the run masks it.
    const registered = await createRunOutputSecretStore(db).valuesForRun(f.company.id, f.run.id);
    if (secret.length >= 8) {
      expect(registered).toContain(secret);
      expect(JSON.stringify(redactRegisteredSecretValues(resolved.body.result, registered)).includes(secret)).toBe(false);
    }
    // An operator's test call (the board's Test action; it has no run).
    const test = await f.gateway.executeTestCall({ companyId: f.company.id, connectionId: f.connected.connectionId, agentId: f.agent.id,
      userId: actor.actorId, toolName: "onepassword_resolve_secret", parameters: { reference } });
    expect(test).toMatchObject({ decision: "allowed" });
    // The stored hash of a resolve is a shape digest, not the hash of the serialization: that text is predictable around a short value, so a
    // hash of it would let the value be guessed offline. The plain hash appears nowhere, and the summaries say the digest is a shape's.
    const plain = summarizeToolValue(direct.result);
    const stored = await db.select().from(toolInvocations).where(eq(toolInvocations.companyId, f.company.id));
    const resolves = stored.filter(row => row.toolName === resolveTool.name || row.resultSummary);
    expect(resolves.some(row => row.resultHash === plain.sha256)).toBe(false);
    expect((await storedCopies(f.company.id)).includes(plain.sha256)).toBe(false);
    expect(stored.filter(row => (row.resultSummary as { redactedFields?: string[] } | null)?.redactedFields?.includes("withheld_shape_digest")).length).toBeGreaterThanOrEqual(3);
    // Stored copies of all four calls (and the connection's setup): the invocation records, call events and audit trail never hold the value.
    const invocations = await db.select().from(toolInvocations).where(eq(toolInvocations.companyId, f.company.id));
    expect(invocations.length).toBeGreaterThanOrEqual(4);
    expect((await storedCopies(f.company.id)).includes(secret)).toBe(false);
  }, 120_000);

  // Ask first: a 1Password value read cannot wait for approval (the policy denies it), so the approved-execution path never runs
  // resolve_secret; it does run an Ask-first write whose result hands a secret over (a concealed field), for any length.
  it("denies an Ask-first resolve_secret before any provider call", async () => {
    const f = await fixture();
    await db.insert(toolPolicies).values({ companyId: f.company.id, name: "Review 1Password", policyType: "require_approval", selectors: { connectionId: f.connected.connectionId }, priority: 10 });
    const resolveTool = f.tools.find(entry => entry.upstreamToolName === "onepassword_resolve_secret")!;
    const before = stub.resolveCalls;
    await expect(f.gateway.executeTool({ sessionToken: f.session.token, tool: resolveTool.name, parameters: { reference }, idempotencyKey: randomUUID() }))
      .rejects.toMatchObject({ status: 403, reasonCode: "deny_ask_first_secret_read" });
    expect(stub.resolveCalls).toBe(before);
    expect(await db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, f.company.id))).toHaveLength(0);
  }, 120_000);

  it.each([["disposable-secret", "a long value"], ["pin123", "a 6-character value"]])("stores no copy of %s handed over by an approved Ask-first write (%s)", async secret => {
    const f = await fixture();
    await db.insert(toolPolicies).values({ companyId: f.company.id, name: "Review 1Password", policyType: "require_approval", selectors: { connectionId: f.connected.connectionId }, priority: 10 });
    const createTool = f.tools.find(entry => entry.upstreamToolName === "onepassword_create_item")!;
    await expect(f.gateway.executeTool({ sessionToken: f.session.token, tool: createTool.name, idempotencyKey: randomUUID(),
      parameters: { vaultId: "a".repeat(26), title: "Disposable", category: "SecureNote", fields: [{ id: "pin", title: "PIN", fieldType: "Concealed", value: secret }] } }))
      .rejects.toMatchObject({ status: 409, reasonCode: "approval_required" });
    const [pending] = await db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, f.company.id));
    await f.gateway.approveActionRequest({ companyId: f.company.id, actionRequestId: pending!.id, actor: { userId: actor.actorId } });
    const [executed] = await db.select().from(toolActionRequests).where(eq(toolActionRequests.id, pending!.id));
    expect(executed!.status).toBe("executed");
    expect((await db.select().from(toolInvocations).where(eq(toolInvocations.companyId, f.company.id))).some(row => row.status === "succeeded")).toBe(true);
    expect((await storedCopies(f.company.id)).includes(secret)).toBe(false);
  }, 120_000);
});
