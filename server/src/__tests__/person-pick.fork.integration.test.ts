import { createHash, randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentApiKeys, agents, authUsers, companies, companyMemberships, environments, instanceSettings, issues, issueComments, principalPermissionGrants, toolConnectionInstalls,
} from "@paperclipai/db";
import { aiConnectionService } from "../services/ai-connections.js";
import { companyPortabilityService } from "../services/company-portability.js";
import { modelPolicyDigest } from "../services/model-policy.js";
import { writeSelectionCatalog } from "./helpers/selection-catalog.js";
import { createPluginEventBus } from "../services/plugin-event-bus.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

const sha = (value: string) => createHash("sha256").update(value).digest("hex");
const models = ["gpt-example-one", "gpt-example-two"];
const choice = { model: "paperclip/" + models[1], piRpcThinkingLevel: "high" };
const other = { model: "paperclip/" + models[0], piRpcThinkingLevel: "high" };

describe("a person's task and chat model selection", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let fixture: Awaited<ReturnType<typeof server.fixture>>;
  let account: { connectionId: string; grantId: string };
  const editor = randomUUID(), key = randomUUID(), worker = randomUUID();
  const gateway = createServer((_req, res) => {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ data: models.map(id => ({ id })) }));
  });
  const env = ["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_MODEL_POLICY_FILE", "PAPERCLIP_MODEL_POLICY_SHA256", "PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT"];
  const original = env.map(name => process.env[name]);
  const binding = () => ({ ...account, mode: "shared", provider: "openai", method: "api_key" } as const);
  const selection = () => ({ aiConnection: binding(), adapterConfig: choice });
  const picked = () => ({ ...selection(), personPick: { act: "pick", userId: fixture.userId!, at: new Date().toISOString() } });

  beforeAll(async () => {
    for (const name of env) delete process.env[name];
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true });
    fixture = await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true });
    const { companyId, agentId, userId, runId } = fixture;
    console.info("Selection test run", runId, "company", companyId);
    const { db } = server;
    await db.insert(instanceSettings).values({}).onConflictDoNothing();
    await db.insert(authUsers).values({ id: editor, name: "Editor", email: editor + "@example.test",
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: editor,
      status: "active", membershipRole: "operator" });
    await db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: userId!, permissionKey: "tasks:assign" });
    await db.insert(agentApiKeys).values({ companyId, agentId, responsibleUserId: userId, keyHash: sha(key), name: "Local" });
    const [environment] = await db.insert(environments).values({ name: "Selection test", driver: "sandbox",
      config: { provider: "daytona" }, status: "active" }).returning();
    await writeSelectionCatalog(server.root, models);
    process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT = JSON.stringify({ [environment!.id]: server.root });
    await db.insert(agents).values({ companyId, id: worker, name: "Designer", role: "designer", status: "idle",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", ...other }, defaultEnvironmentId: environment!.id });
    await new Promise<void>(resolve => gateway.listen(0, "127.0.0.1", resolve));
    const { port } = gateway.address() as { port: number };
    account = await aiConnectionService(db).save(companyId, userId!, {
      name: "Local models", method: "api_key", provider: "openai", ownership: "shared", agentIds: [worker], allAgents: false,
      routing: { kind: "gateway", baseUrl: "http://127.0.0.1:" + port, protocol: "responses", auth: "none",
        models: models.map(id => ({ id })) },
    }, randomUUID());
    await db.update(agents).set({ runtimeConfig: { aiConnection: binding(), heartbeat: { enabled: false, wakeOnDemand: false } } })
      .where(eq(agents.id, worker));
  }, 120_000);

  afterAll(async () => {
    env.forEach((name, i) => { if (original[i] === undefined) delete process.env[name]; else process.env[name] = original[i]; });
    gateway.closeAllConnections();
    await new Promise<void>(resolve => gateway.close(() => resolve()));
    await server?.close();
  });

  async function task(options: Partial<typeof issues.$inferInsert> = {}) {
    const id = randomUUID();
    await server.db.insert(issues).values({ id, title: "Design", companyId: fixture.companyId, projectId: fixture.projectId,
      createdByUserId: fixture.userId, responsibleUserId: fixture.userId, status: "backlog", assigneeAgentId: worker, ...options });
    return id;
  }
  function chat(owner = fixture.userId!) {
    return task({ conversationAgentId: worker, conversationUserId: owner, conversationState: "active",
      status: "in_progress", assigneeAdapterOverrides: picked() });
  }
  async function call(id: string, user: string, method: string, body?: unknown) {
    const headers: Record<string, string> = { "Content-Type": "application/json", Origin: server.apiUrl };
    if (user === "agent") {
      headers.Authorization = "Bearer " + key;
      headers["X-Paperclip-Run-Id"] = fixture.runId;
    } else headers.Cookie = await server.humanSession(user);
    const response = await fetch(server.apiUrl + "/api/issues/" + id, { method, headers, body: JSON.stringify(body) });
    const result = await response.json();
    return { status: response.status, result };
  }
  const save = (id: string, user: string, assigneeAdapterOverrides: unknown) =>
    call(id, user, "PATCH", { assigneeAdapterOverrides });
  async function read(id: string) {
    const { status, result } = await call(id, fixture.userId!, "GET");
    expect(status).toBe(200);
    return result.assigneeAdapterOverrides;
  }

  it.each([true, false])("refuses another board editor (responsible person present: %s)", async assigned => {
    const id = await task({ responsibleUserId: assigned ? fixture.userId : null });
    expect(await save(id, editor, selection())).toMatchObject({ status: 403, result: { code: "person_pick_not_allowed" } });
    expect(await read(id)).toBeNull();
  });

  it("checks the chat owner on the settings write too", async () => {
    const id = await chat(editor);
    expect(await save(id, fixture.userId!, null)).toMatchObject({ status: 403, result: { code: "person_pick_not_allowed" } });
    expect(await read(id)).toMatchObject(selection());
  });

  it("records a board pick on creation and refuses a plug-in creation with the same actor field", async () => {
    const { companyId, userId } = fixture;
    const input = { title: "New design", status: "backlog", assigneeAgentId: worker, assigneeAdapterOverrides: selection() };
    const response = await fetch(server.apiUrl + "/api/companies/" + companyId + "/issues", {
      method: "POST", headers: { "Content-Type": "application/json", Cookie: await server.humanSession(userId!), Origin: server.apiUrl },
      body: JSON.stringify(input),
    });
    const created = await response.json();
    expect(response.status, created.error).toBe(201);
    expect.soft(await read(created.id)).toMatchObject({ ...selection(), personPick: { act: "pick", userId } });
    const host = buildHostServices(server.db, randomUUID(), "example.extension", createPluginEventBus());
    try {
      await expect(host.issues.create({ companyId, ...input, actorUserId: userId! }))
        .rejects.toMatchObject({ details: { code: "person_pick_not_allowed" } });
    } finally { host.dispose(); }
  });

  it("refuses even a well-formed client record", async () => {
    const id = await task();
    expect(await save(id, fixture.userId!, picked())).toMatchObject({ status: 422, result: { code: "person_pick_read_only" } });
    expect(await read(id)).toBeNull();
  });

  it("records a model-only choice and protects it until a recorded reset", async () => {
    const id = await task(), userId = fixture.userId!;
    expect(await save(id, userId, { adapterConfig: { model: choice.model } })).toMatchObject({ status: 200 });
    expect(await read(id)).toMatchObject({ personPick: { act: "pick", userId } });
    expect(await save(id, "agent", null)).toMatchObject({ status: 403, result: { code: "person_pick_locked" } });
    expect(await save(id, userId, null)).toMatchObject({ status: 200 });
    expect(await save(id, "agent", { adapterConfig: other })).toMatchObject({ status: 200 });
    expect(await read(id)).toEqual({ adapterConfig: other });
  });

  it("records a person's save and keeps only the reset on return", async () => {
    const id = await task(), userId = fixture.userId!;
    expect(await save(id, userId, selection())).toMatchObject({ status: 200 });
    expect(await read(id)).toEqual({ ...selection(), personPick: { act: "pick", userId, at: expect.any(String) } });
    expect(await save(id, userId, null)).toMatchObject({ status: 200 });
    expect(await read(id)).toEqual({ personPick: { act: "reset", userId, at: expect.any(String) } });
  });

  it.each(["model", "clear", "level", "connection"])("refuses an agent key's %s change", async change => {
    const saved = picked(), id = await task({ assigneeAdapterOverrides: saved });
    const next = change === "clear" ? null : change === "connection" ? { adapterConfig: choice }
      : { ...selection(), adapterConfig: change === "model" ? other : { model: choice.model, effort: "low" } };
    expect(await save(id, "agent", next)).toMatchObject({ status: 403, result: { code: "person_pick_locked" } });
    expect(await read(id)).toEqual(saved);
  });

  it("allows an unchanged agent echo without dropping the record", async () => {
    const saved = picked(), id = await task({ assigneeAdapterOverrides: saved });
    expect(await save(id, "agent", selection())).toMatchObject({ status: 200 });
    expect(await read(id)).toEqual(saved);
  });

  it.each([false, true])("a plug-in cannot clear a pick with actor fields (policy: %s)", async pinned => {
    const saved = picked(), issueId = await task({ assigneeAdapterOverrides: saved });
    const host = buildHostServices(server.db, randomUUID(), "example.extension", createPluginEventBus());
    try {
      if (pinned) {
        const body = { version: 1, rows: [{ class: "design", v1_roles: [], v2_roles: ["designer"],
          v2_points: ["task_reassign"], allowed: [{ model: other.model, thinking: "high", provider_family: "openai" }],
          reviewer_provider_differs_from_writer: false, workload: { id: "design", text: "Design" } }],
          exceptions: [], floors: { "*": "low" } };
        const sha256 = modelPolicyDigest(body);
        const file = join(server.root, "policy.json");
        await writeFile(file, JSON.stringify({ ...body, sha256 }));
        process.env.PAPERCLIP_MODEL_POLICY_FILE = file;
        process.env.PAPERCLIP_MODEL_POLICY_SHA256 = sha256;
      }
      await expect(host.issues.update({ companyId: fixture.companyId, issueId, patch: {
        actorUserId: fixture.userId, assigneeAdapterOverrides: pinned ? { adapterConfig: other } : null,
      } })).rejects.toMatchObject({ details: { code: "person_pick_locked" } });
      expect(await read(issueId)).toEqual(saved);
    } finally {
      host.dispose();
      delete process.env.PAPERCLIP_MODEL_POLICY_FILE;
      delete process.env.PAPERCLIP_MODEL_POLICY_SHA256;
    }
  });

  it("an agent cannot add a connection without a previous pick", async () => {
    const id = await task();
    expect(await save(id, "agent", selection())).toMatchObject({ status: 403, result: { code: "person_pick_not_allowed" } });
    expect(await read(id)).toBeNull();
  });

  it("keeps ordinary model and level choices on the agent's own binding", async () => {
    const id = await task();
    expect(await save(id, "agent", { adapterConfig: choice })).toMatchObject({ status: 200 });
    expect(await read(id)).toEqual({ adapterConfig: choice });
  });

  it("does not require the new assignee to have the old connection on a board handoff", async () => {
    const id = await task({ assigneeAdapterOverrides: picked() });
    const moved = await call(id, fixture.userId!, "PATCH", {
      assigneeAgentId: fixture.agentId, assigneeAdapterOverrides: selection(),
    });
    expect(moved).toMatchObject({ status: 200, result: { assigneeAgentId: fixture.agentId, assigneeAdapterOverrides: null } });
    expect(await read(id)).toBeNull();
  });

  it("a handoff with explicitly repeated settings also clears the choice", async () => {
    const id = await task({ assigneeAgentId: fixture.agentId, assigneeAdapterOverrides: picked() });
    const host = buildHostServices(server.db, randomUUID(), "example.extension", createPluginEventBus());
    try {
      await host.issues.update({ companyId: fixture.companyId, issueId: id,
        patch: { assigneeAgentId: worker, assigneeAdapterOverrides: selection() } });
      expect(await read(id)).toBeNull();
    } finally { host.dispose(); }
  });

  it("rejects a model not served by the assignee even without a person pick", async () => {
    const issueId = await task();
    const host = buildHostServices(server.db, randomUUID(), "example.extension", createPluginEventBus());
    try {
      await expect(host.issues.update({ companyId: fixture.companyId, issueId, patch: {
        assigneeAdapterOverrides: { adapterConfig: { ...other, model: "paperclip/deepseek-example" } },
      } })).rejects.toMatchObject({ status: 422 });
      expect(await read(issueId)).toBeNull();
    } finally { host.dispose(); }
  });

  it("a native handoff does not pass the previous person's settings to the new agent", async () => {
    const id = await task({ assigneeAgentId: fixture.agentId, assigneeAdapterOverrides: picked() });
    await fixture.authority.execute({ tool: "reassign_task", callId: randomUUID(), arguments: {
      taskId: id, assigneeActorId: worker, expectedAssigneeActorId: fixture.agentId, expectedStatusVersion: 0,
      reason: "Hand over design", idempotencyKey: randomUUID(),
    } });
    const response = await call(id, fixture.userId!, "GET");
    expect(response.result).toMatchObject({ assigneeAgentId: worker, assigneeAdapterOverrides: null });
  });

  it("refuses a stale composer settings write before it can replace the other tab's choice", async () => {
    const id = await task({ conversationAgentId: fixture.agentId, conversationUserId: editor,
      conversationState: "active", status: "in_progress", assigneeAgentId: fixture.agentId,
      assigneeAdapterOverrides: { adapterConfig: choice } });
    expect(await call(id, editor, "PATCH", {
      expectedChatSelection: { adapterConfig: other }, assigneeAdapterOverrides: null,
    })).toMatchObject({ status: 409, result: { code: "chat_selection_changed" } });
  });

  it("rejects stale Send before storing a comment", async () => {
    const id = await chat();
    const sent = await call(id + "/comments", fixture.userId!, "POST", {
      body: "Please continue", clientRequestId: randomUUID(), chatSelection: { ...selection(), adapterConfig: other },
    });
    const comments = () => server.db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.issueId, id));
    expect.soft(sent).toMatchObject({ status: 409, result: { code: "chat_selection_changed" } });
    expect(await comments()).toEqual([]);
    const message = { body: "Use this model", clientRequestId: randomUUID(), chatSelection: selection() };
    const send = () => call(id + "/comments", fixture.userId!, "POST", message);
    const accepted = await send();
    expect(accepted.status).toBe(201);
    expect(await save(id, fixture.userId!, null)).toMatchObject({ status: 200 });
    expect((await send()).result.id).toBe(accepted.result.id);
    expect(await comments()).toEqual([{ id: accepted.result.id }]);
  });

  async function newChat(saved: ReturnType<typeof picked> | null) {
    const { companyId } = fixture, user = fixture.userId!, agentId = randomUUID();
    const [source] = await server.db.select().from(agents).where(eq(agents.id, worker));
    await server.db.insert(agents).values({ id: agentId, companyId, name: "Chat " + agentId, status: "idle",
      adapterType: source!.adapterType, adapterConfig: source!.adapterConfig, defaultEnvironmentId: source!.defaultEnvironmentId,
      runtimeConfig: source!.runtimeConfig });
    await server.db.insert(toolConnectionInstalls).values({ companyId, connectionId: account.connectionId,
      targetType: "agent", targetId: agentId, createdByUserId: user });
    const id = await task({ assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: user,
      conversationState: "active", status: "in_progress", assigneeAdapterOverrides: saved });
    return { id, user, agentId };
  }

  it.each(["saved", "just selected", "stale draft"])("accepts /new with a %s connection and keeps the choice", async state => {
    const { id, user } = await newChat(state === "just selected" ? null : picked());
    if (state === "just selected") expect((await save(id, user, selection())).status).toBe(200);
    const before = await read(id);
    expect(before).toMatchObject({ ...selection(), personPick: { act: "pick", userId: user } });
    const command = { body: "/new", clientRequestId: randomUUID(),
      ...(state === "stale draft" ? { chatSelection: { adapterConfig: other } } : {}) };
    const reset = () => call(id + "/comments", user, "POST", command);
    const receipt = await reset();
    expect(receipt.status, receipt.result.error).toBe(201);
    expect(receipt.result.body).toBe("/new");
    expect((await reset()).result.id).toBe(receipt.result.id);
    expect(await read(id)).toEqual(before);
  });

  it("can reset saved settings even when the inherited level needs repair", async () => {
    const { id, user, agentId } = await newChat(null);
    expect((await save(id, user, selection())).status).toBe(200);
    await server.db.update(agents).set({ adapterConfig: { provider: "pi_rpc", ...other, piRpcThinkingLevel: "obsolete" } })
      .where(eq(agents.id, agentId));
    const cleared = await call(id, user, "PATCH", { expectedChatSelection: selection(), assigneeAdapterOverrides: null });
    expect(cleared.status, cleared.result.error).toBe(200);
    expect(await read(id)).toEqual({ personPick: { act: "reset", userId: user, at: expect.any(String) } });
  });

  it.each([{ model: choice.model }, { effort: "high" }])("reserves a first task edit %j for the responsible person", async adapterConfig => {
    const id = await task();
    expect(await save(id, editor, { adapterConfig })).toMatchObject({ status: 403, result: { code: "person_pick_not_allowed" } });
    expect(await read(id)).toBeNull();
    const userId = fixture.userId!;
    expect((await save(id, userId, { adapterConfig })).status).toBe(200);
    expect(await read(id)).toEqual({ adapterConfig, personPick: { act: "pick", userId, at: expect.any(String) } });
  });

  it("an editor cannot erase the responsible person's reset with a model-only write", async () => {
    const id = await task(), userId = fixture.userId!;
    expect((await save(id, userId, selection())).status).toBe(200);
    expect((await save(id, userId, null)).status).toBe(200);
    const reset = await read(id);
    expect(reset).toEqual({ personPick: { act: "reset", userId, at: expect.any(String) } });
    expect.soft((await save(id, editor, { adapterConfig: other })).status).toBe(403);
    expect(await read(id)).toEqual(reset);
  });

  it.each([true, false])("protects a model with no prior record (responsible person present: %s)", async assigned => {
    const userId = fixture.userId!, saved = { adapterConfig: other };
    const id = await task({ responsibleUserId: assigned ? userId : null, assigneeAdapterOverrides: saved });
    expect((await save(id, editor, null)).status).toBe(403);
    expect(await read(id)).toEqual(saved);
    if (assigned) {
      expect((await save(id, userId, null)).status).toBe(200);
      expect(await read(id)).toEqual({ personPick: { act: "reset", userId, at: expect.any(String) } });
    }
  });

  it("does not let an assignment editor choose the new agent's model for someone else", async () => {
    const id = await task({ assigneeAgentId: fixture.agentId, responsibleUserId: editor });
    const assigned = await call(id, fixture.userId!, "PATCH", {
      assigneeAgentId: worker, assigneeAdapterOverrides: { adapterConfig: choice },
    });
    expect(assigned).toMatchObject({ status: 403, result: { code: "person_pick_not_allowed" } });
    const after = await call(id, fixture.userId!, "GET");
    expect(after.result).toMatchObject({ assigneeAgentId: fixture.agentId, assigneeAdapterOverrides: null });
  });

  it("records a new model chosen when assigning a task without a previous pick", async () => {
    const id = await task({ assigneeAgentId: null }), userId = fixture.userId!;
    const assigned = await call(id, userId, "PATCH", { assigneeAgentId: worker, assigneeAdapterOverrides: { adapterConfig: choice } });
    expect(assigned.status, assigned.result.error).toBe(200);
    expect(await read(id)).toEqual({ adapterConfig: choice, personPick: { act: "pick", userId, at: expect.any(String) } });
  });

  it("drops both company-specific fields when importing a company", async () => {
    const companyId = randomUUID();
    await server.db.insert(companies).values({ id: companyId, name: "Source", issuePrefix: "X" + companyId.slice(0, 7) });
    await task({ companyId, projectId: null, assigneeAgentId: null, assigneeAdapterOverrides: picked() });
    const portability = companyPortabilityService(server.db, server.storage);
    const include = { company: true, agents: false, projects: false, issues: true };
    const source = await portability.exportBundle(companyId, { include });
    const imported = await portability.importBundle({
      source: { type: "inline", rootPath: source.rootPath, files: source.files }, include,
      target: { mode: "new_company", newCompanyName: "Copy" }, agents: "all", collisionStrategy: "rename",
    }, fixture.userId!);
    const [copy] = await server.db.select().from(issues).where(eq(issues.companyId, imported.company.id));
    expect(copy!.assigneeAdapterOverrides).toEqual({ adapterConfig: choice });
  }, 60_000);
});
