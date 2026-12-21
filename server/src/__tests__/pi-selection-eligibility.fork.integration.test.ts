import { createHash, randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { eq } from "drizzle-orm";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { agents, agentTaskSessions, connectionGrantMembers, connectionGrants, environments, heartbeatRunEvents, heartbeatRuns, instanceSettings, issueComments, issues,
  toolApplications, toolConnectionInstalls, toolConnections } from "@paperclipai/db";
import request from "supertest";
import { afterAll, beforeAll, expect, it } from "vitest";
import { issueRoutes } from "../routes/issues.js";
import { agentRoutes } from "../routes/agents.js";
import { describeEmbeddedPostgres, routeApp, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const { PROVIDER_PACK_SCHEMA, canonicalJson } = await import(
  pathToFileURL(resolve(import.meta.dirname, "../../../scripts/runner-image-layout.mjs")).href
);
const sha = (text: string) => `sha256:${createHash("sha256").update(text).digest("hex")}`;
const artifact = (path: string) => ({ path, sha256: sha(path) });
const chatLevels = ["off", "low", "high", "max"];
const chatLimits = { contextWindow: 262144, compactAbove: 245760, input: ["text"] };
const chatModels = {
  openai: { "gpt-sample": ["high", "xhigh"] },
  anthropic: { "claude-sample": ["medium", "xhigh"] },
  "paperclip-chat": { "deepseek-sample": chatLevels },
};
const limits = { "paperclip-chat": { "deepseek-sample": chatLimits } };

describeEmbeddedPostgres("Pi selections on a managed environment", () => {
  const ctx = useEmbeddedPostgres("pi-selection-");
  const previous = process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT;
  const roots: Record<string, string> = {};
  let gatewayUrl: string;
  const gateway = createServer((req, res) => {
    if (!req.url?.startsWith("/limited/")) res.writeHead(503).end();
    else res.end(JSON.stringify({ data: [{ id: "claude-sample" }] }));
  });
  beforeAll(async () => {
    await new Promise<void>(done => gateway.listen(0, "127.0.0.1", done));
    const address = gateway.address();
    if (!address || typeof address === "string") throw new Error("No gateway address");
    gatewayUrl = `http://127.0.0.1:${address.port}`;
    await ctx.db.insert(instanceSettings).values({}).onConflictDoNothing();
  });
  afterAll(async () => {
    await new Promise<void>(done => gateway.close(() => done()));
    if (previous === undefined) delete process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT;
    else process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT = previous;
    for (const root of Object.values(roots)) await rm(root, { recursive: true, force: true });
  });

  async function pin(models: object, chatModelLimits?: object) {
    const id = randomUUID();
    await ctx.db.insert(environments).values({ id, name: `Test sandbox ${id}`, driver: "sandbox" });
    const root = await mkdtemp(join(tmpdir(), "pi-selection-"));
    roots[id] = root;
    const payload = {
      compatibility: { pi_rpc: 1 }, pins: { nodeMinimum: "24.11.0" }, target: { platform: "linux", architecture: "x64" },
      runnerSourceRevision: "a".repeat(40), distDigest: sha("dist"),
      artifacts: { nodeCommand: artifact("node_modules/node/bin/node"), productionLock: artifact("pnpm-lock.yaml") },
      pi_rpc: { version: "test", runtime: artifact("pi-runtime"), resources: artifact("pi-resources"),
        chatModels: models, ...(chatModelLimits ? { chatModelLimits } : {}) },
    };
    await writeFile(join(root, "provider-pack.json"), JSON.stringify({
      schema: PROVIDER_PACK_SCHEMA, payload, digest: sha(canonicalJson(payload)),
    }));
    process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT = JSON.stringify(roots);
    return id;
  }

  async function catalog(models: object, modelLimits?: object) {
    const environmentId = await pin(models, modelLimits);
    const { companyId, actor } = await seedCompanyWithBoardAccess(ctx.db, "Catalog");
    const res = await request(routeApp(ctx.db, actor, agentRoutes))
      .get(`/api/companies/${companyId}/adapters/paperclip_runner/models`).query({ provider: "pi_rpc", environmentId });
    expect(res.status, res.text).toBe(200);
    return res.body;
  }

  async function fixture(options: { task?: boolean; known?: boolean; noChat?: boolean; sized?: boolean } = {}) {
    const { companyId, actor, userId } = await seedCompanyWithBoardAccess(ctx.db, "Selection");
    const environmentId = await pin(options.noChat ? { anthropic: chatModels.anthropic } : chatModels,
      options.sized ? { ...limits, openai: { "gpt-sample": chatLimits } } : limits);
    const applicationId = randomUUID();
    await ctx.db.insert(toolApplications).values({ id: applicationId, companyId, name: "Gateway", type: "mcp_http" });
    const agentId = randomUUID();
    async function install(name: string, protocol: string, ids: string[], target: "company" | "agent" = "company") {
      const connectionId = randomUUID(), grantId = randomUUID();
      const provider = protocol === "messages" ? "anthropic" : "openai";
      const method = "api_key";
      const routing = { kind: "gateway", protocol, auth: "none", models: ids.map(id => ({ id })),
        baseUrl: gatewayUrl + (options.known ? "/limited" : "/unknown") };
      await ctx.db.insert(toolConnections).values({
        id: connectionId, companyId, applicationId, uid: connectionId, name, connectionPurpose: "ai",
        transport: "runtime_auth", status: "active", enabled: true, healthStatus: "ok", config: { ai: { provider, method, routing } },
      });
      await ctx.db.insert(connectionGrants).values({ id: grantId, companyId, connectionId, kind: "organization" });
      await ctx.db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: target,
        targetId: target === "company" ? companyId : agentId });
      return { mode: "shared", connectionId, grantId, provider, method };
    }
    const own = await install("Messages", "messages", ["claude-sample"]);
    await ctx.db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", status: "idle",
      adapterType: "paperclip_runner", defaultEnvironmentId: environmentId, runtimeConfig: { aiConnection: own },
      adapterConfig: { provider: "pi_rpc", model: claude.id, piRpcThinkingLevel: "xhigh" } });
    const responses = await install("Responses", "responses", ["gpt-sample", "gpt-unpacked"]);
    const deep = await install("Chat gateway", "chat", ["deepseek-sample"], "agent");
    const issueId = randomUUID();
    await ctx.db.insert(issues).values({ id: issueId, companyId, title: "Pick a model", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: userId,
      ...(!options.task ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" as const } : {}) });
    const app = routeApp(ctx.db, actor, issueRoutes);
    const path = `/api/issues/${issueId}`;
    const save = (assigneeAdapterOverrides: object | null) => request(app).patch(path).send({ assigneeAdapterOverrides });
    const read = () => request(app).get(path);
    const send = (chatSelection: object | null = null) => request(app).post(`${path}/comments`)
      .send({ body: "Continue", clientRequestId: randomUUID(), chatSelection });
    const remove = (id: string) => ctx.db.delete(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, id));
    const list = (id = agentId) => request(app).get(`${path}/pi-selection-rows`).query({ agentId: id });
    return { own, responses, deep, save, send, read, remove, install, companyId, issueId, agentId, list };
  }

  function pick(aiConnection?: object, model?: string, piRpcThinkingLevel?: string) {
    return { aiConnection, adapterConfig: { model, piRpcThinkingLevel } };
  }

  async function refused(response: PromiseLike<request.Response>, code: string, message: RegExp) {
    const res = await response;
    expect(res.status, res.body.error).toBe(422);
    expect(res.body).toMatchObject({ code, error: expect.stringMatching(message) });
  }

  it("lists every installed route for a model and drops a family only after its last install", async () => {
    const f = await fixture({ task: true });
    const dedicated = await f.install("Dedicated", "responses", ["gpt-sample"], "agent");
    const first = await f.list().expect(200);
    expect(first.body).toMatchObject([
      { model: claude.id, aiConnection: f.own, isAgentDefault: true, available: true, family: "anthropic" },
      { model: chat.id, aiConnection: f.deep, family: "deepseek", harness: "pi_rpc", levels: chatLevels, ...chatLimits },
      { model: open.id, aiConnection: dedicated, family: "openai", levels: open.levels },
      { model: open.id, aiConnection: f.responses, family: "openai", levels: open.levels },
    ]);
    await f.remove(f.own.connectionId);
    expect((await f.list().expect(200)).body).toMatchObject([
      { isAgentDefault: true, available: false, unavailableReason: expect.stringMatching(/not available/i) },
      { model: chat.id, aiConnection: f.deep },
      { model: open.id, aiConnection: dedicated },
      { model: open.id, aiConnection: f.responses },
    ]);
    await f.remove(dedicated.connectionId);
    expect((await f.list().expect(200)).body[2].aiConnection).toEqual(f.responses);
    await f.remove(f.responses.connectionId);
    expect((await f.list().expect(200)).body).toMatchObject([
      { isAgentDefault: true, available: false, unavailableReason: expect.stringMatching(/not available/i) },
      { model: chat.id, available: true },
    ]);
  });

  it("lists every working connection for the default model even when the default is unavailable", async () => {
    const f = await fixture({ task: true });
    const other = await f.install("Other messages", "messages", ["claude-sample"]);
    const direct = await f.install("Team messages", "messages", ["claude-sample"], "agent");
    await f.remove(f.own.connectionId);
    const listed = await f.list().expect(200);
    for (const binding of [direct, other]) {
      const choice = pick(binding, claude.id, "xhigh");
      await f.save(choice).expect(200);
      expect((await f.read().expect(200)).body.assigneeAdapterOverrides).toMatchObject(choice);
    }
    expect(listed.body.filter((row: { model: string }) => row.model === claude.id)).toMatchObject([
      { isAgentDefault: true, available: false, unavailableReason: expect.stringMatching(/not available/i) },
      { isAgentDefault: false, available: true, aiConnection: direct, connectionName: "Team messages" },
      { isAgentDefault: false, available: true, aiConnection: other, connectionName: "Other messages" },
    ]);
  });

  it("requires the current assignee and the task's responsible person for the list", async () => {
    const f = await fixture({ task: true });
    await f.list(randomUUID()).expect(422);
    await ctx.db.update(issues).set({ responsibleUserId: null }).where(eq(issues.id, f.issueId));
    await f.list().expect(403);
  });

  it("offers the opaque checkpoint writer only while it is still eligible", async () => {
    const f = await fixture();
    const dedicated = await f.install("Dedicated", "responses", ["gpt-sample"], "agent");
    expect((await f.list().expect(200)).body[2].aiConnection).toEqual(dedicated);
    const id = randomUUID();
    const sessionId = randomUUID();
    const scope = { companyId: f.companyId, agentId: f.agentId };
    await ctx.db.insert(heartbeatRuns).values({ ...scope, id, issueId: f.issueId, nativeIssueId: f.issueId,
      nativeSessionId: sessionId, runtimeMode: "native", status: "succeeded",
      contextSnapshot: { aiSelection: { ...f.responses, model: open.id, protocol: "responses" } } });
    await ctx.db.insert(agentTaskSessions).values({ ...scope, taskKey: f.issueId, adapterType: "paperclip_runner",
      sessionParamsJson: { sessionId, paperclipPiCheckpoint: { state: "opaque", provider: "openai", api: "openai-responses",
        model: "gpt-sample", baseUrl: gatewayUrl, reportedByRunId: id } } });
    const bound = (await f.list().expect(200)).body;
    expect(bound[2].aiConnection).toEqual(f.responses);
    expect(bound[2].carries).toBe(true);
    expect(bound[2].notice).toBeUndefined();
    expect(bound[0]).toMatchObject({ isAgentDefault: true, aiConnection: f.own, carries: false });
    expect(bound[0].notice).toMatch(/up to 24 KB.*not earlier tool results or files/);
    await f.remove(f.responses.connectionId);
    const after = (await f.list().expect(200)).body;
    expect(after[2]).toMatchObject({ aiConnection: dedicated, carries: false, notice: bound[0].notice });
    expect((await f.read()).body.assigneeAdapterOverrides).toBeNull();
  });

  it("uses reported size and separate pack thresholds for the chat list", async () => {
    const f = await fixture({ sized: true });
    const runId = randomUUID();
    const base = { companyId: f.companyId, agentId: f.agentId };
    await ctx.db.insert(heartbeatRuns).values({ ...base, id: runId, issueId: f.issueId, status: "succeeded" });
    const session = randomUUID();
    async function report(seq: number, usedTokens: number) {
      await ctx.db.insert(heartbeatRunEvents).values({ ...base, runId, seq, eventType: "item.completed",
        payload: { prpEvent: { normalizedSessionId: session, payload: { kind: "usage",
          usage: { context: { usedTokens, windowTokens: 500000 } } } } } });
      return (await f.list().expect(200)).body;
    }
    const below = await report(1, chatLimits.compactAbove);
    expect(below[2].notice).toBeUndefined();
    const within = await report(2, chatLimits.contextWindow);
    expect(within[0].notice).toBeUndefined();
    expect(within[1].notice).toBe("deepseek-sample summarizes this chat when it arrives.");
    expect(within[2]).toMatchObject({ available: true, notice: expect.stringMatching(/leaving gpt-sample starts a new session/) });
    const above = await report(3, chatLimits.contextWindow + 1);
    expect(above[0].available).toBe(true);
    expect(above[1].available).toBe(false);
    expect(above[2].available).toBe(false);
  });

  it("refuses a connection without a model", async () => {
    const f = await fixture();
    await refused(f.save(pick(f.deep)), "pi_selection_model_required", /choose a model/i);
  });

  it("names the eligible row instead of routing a pasted model through the wrong family", async () => {
    const f = await fixture({ task: true });
    await f.install("Dedicated", "responses", ["gpt-sample"], "agent");
    await refused(f.save(pick(undefined, open.id, "high")), "pi_selection_connection_required", /gpt-sample.*Dedicated/);
  });

  it("refuses an account that is not installed for this agent", async () => {
    const f = await fixture();
    await f.remove(f.responses.connectionId);
    await refused(f.save(pick(f.responses, open.id, "high")), "pi_selection_connection_unavailable", /not available/i);
  });

  it("does not offer or accept a shared connection outside the responsible person's audience", async () => {
    const f = await fixture({ task: true });
    await ctx.db.insert(connectionGrantMembers).values({
      companyId: f.companyId, grantId: f.responses.grantId, subjectType: "user", subjectId: randomUUID(),
    });
    await refused(f.save(pick(f.responses, open.id, "high")), "pi_selection_connection_unavailable", /not available/i);
    await refused(f.save(pick(undefined, open.id, "high")), "pi_selection_model_unavailable", /No available connection/);
  });

  it("refuses a mismatched grant instead of dropping the selection", async () => {
    const f = await fixture({ task: true });
    await refused(f.save(pick({ ...f.responses, grantId: f.deep.grantId }, open.id, "high")),
      "pi_selection_connection_unavailable", /not available/i);
  });

  it("checks the selected protocol's offered levels on tasks and the inherited level in chats", async () => {
    const task = await fixture({ task: true });
    await refused(task.save(pick(task.responses, open.id, "medium")), "pi_selection_level_unavailable", /medium.*high, xhigh/);
    const f = await fixture();
    for (const level of ["xhigh", undefined]) {
      await refused(f.save(pick(f.deep, chat.id, level)), "pi_selection_level_unavailable", /xhigh.*off, low, high, max/);
    }
  });

  it("does not accept a declaration missing from the pack, a foreign protocol, or an unserved pasted ID", async () => {
    const f = await fixture({ task: true });
    await refused(f.save(pick(undefined, "paperclip/gpt-unpacked")), "pi_selection_model_unavailable", /No available connection/);
    await refused(f.save(pick(f.responses, "paperclip/gpt-unpacked")), "pi_selection_model_unavailable", /does not serve/);
    await refused(f.save(pick(f.deep, open.id, "high")), "pi_selection_model_unavailable", /does not serve/);
    for (const id of ["gpt-6.2-sol", "gpt-unknown"]) {
      await refused(f.save(pick(undefined, id)), "pi_selection_model_unavailable", /No available connection/);
    }
  });

  it("does not accept a protocol missing from the environment pack", async () => {
    const f = await fixture({ noChat: true });
    await refused(f.save(pick(f.deep, chat.id, "high")), "pi_selection_model_unavailable", /does not serve/);
  });

  it("saves a listed choice, reads it back and refuses the next Send after removal even with a duplicate", async () => {
    const f = await fixture();
    const chosen = pick(f.deep, chat.id, "high");
    expect((await f.save(chosen)).status).toBe(200);
    expect((await f.read()).body.assigneeAdapterOverrides).toMatchObject(chosen);
    await f.install("Alternate", "chat", ["deepseek-sample"]);
    await f.remove(f.deep.connectionId);
    await refused(f.send(chosen), "pi_selection_connection_unavailable", /not available/i);
    expect((await f.read()).body.assigneeAdapterOverrides).toMatchObject(chosen);
    expect(await ctx.db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(0);
  });

  it("checks stored settings again on Send without requiring the agent default to be listed", async () => {
    const f = await fixture({ noChat: true });
    const stored = pick(f.deep, chat.id, "high");
    await ctx.db.update(issues).set({ assigneeAdapterOverrides: stored }).where(eq(issues.id, f.issueId));
    await refused(f.send(stored), "pi_selection_model_unavailable", /does not serve/);
    // A paused agent accepts the message into its outbox without starting a provider turn.
    await ctx.db.update(agents).set({
      status: "paused", runtimeConfig: { aiConnection: f.deep },
      adapterConfig: { provider: "pi_rpc", model: chat.id, piRpcThinkingLevel: "high" },
    }).where(eq(agents.id, f.agentId));
    expect((await f.save(null)).status).toBe(200);
    expect((await f.send()).status).toBe(201);
    expect(await ctx.db.select({ body: issueComments.body }).from(issueComments)
      .where(eq(issueComments.issueId, f.issueId))).toEqual([{ body: "Continue" }]);
  });

  it("checks inherited reasoning on Send, before writing the comment", async () => {
    const f = await fixture();
    await ctx.db.update(agents).set({ status: "paused",
      adapterConfig: { provider: "pi_rpc", model: claude.id, piRpcThinkingLevel: "max" },
    }).where(eq(agents.id, f.agentId));
    const result = await f.send();
    expect(result.status).toBe(422);
    expect(result.body.error).toMatch(/does not offer max reasoning/);
    expect(await ctx.db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(0);
  });

  it("checks the inherited model against the cached offer after clearing a choice", async () => {
    const f = await fixture({ known: true });
    await ctx.db.update(agents).set({ status: "paused",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/claude-other", piRpcThinkingLevel: "xhigh" },
    }).where(eq(agents.id, f.agentId));
    await f.save(pick(undefined, claude.id)).expect(200);
    await f.save(null).expect(200);
    const result = await f.send();
    expect(result.status).toBe(422);
    expect(result.body.error).toMatch(/not offered by the gateway/);
  });

  it("saves and sends a direct provider model without choosing a shared connection", async () => {
    const f = await fixture();
    await ctx.db.update(agents).set({ status: "paused", runtimeConfig: {},
      adapterConfig: { provider: "pi_rpc", model: "anthropic/claude-sample", piRpcThinkingLevel: "high" },
    }).where(eq(agents.id, f.agentId));
    const choice = pick(undefined, "anthropic/claude-other");
    await f.save(choice).expect(200);
    expect((await f.read()).body.assigneeAdapterOverrides.adapterConfig.model).toBe(choice.adapterConfig.model);
    await f.send(choice).expect(201);
  });

  it.each(["local", "kubernetes"])("keeps model-only settings without a sandbox catalog on %s", async mode => {
    const f = await fixture();
    await ctx.db.insert(environments).values({ name: "Local", driver: "local" }).onConflictDoNothing();
    const [local] = await ctx.db.select().from(environments).where(eq(environments.driver, "local"));
    await ctx.db.update(agents).set({ status: "paused", ...(mode === "local" ? { defaultEnvironmentId: local.id } : {}) })
      .where(eq(agents.id, f.agentId));
    if (mode === "kubernetes") await ctx.db.update(instanceSettings).set({ general: { executionMode: mode } });
    try {
      const choice = pick(undefined, claude.id);
      await f.save(choice).expect(200);
      await f.send(choice).expect(201);
      await f.save(pick(f.responses, open.id, "high")).expect(422);
    } finally {
      if (mode === "kubernetes") await ctx.db.update(instanceSettings).set({ general: {} });
    }
  });

  it("releases a task's provider wait when a model edit also changes the connection", async () => {
    const f = await fixture({ task: true });
    await f.save(pick(f.own, claude.id, "xhigh")).expect(200);
    const run = { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, contextSnapshot: { issueId: f.issueId } };
    const [held] = await ctx.db.insert(heartbeatRuns).values({ ...run, status: "cancelled", errorCode: "provider_limit_wait",
      finishedAt: new Date(), resultJson: { providerLimitWait: { grantId: f.own.grantId } } }).returning();
    const [waiting] = await ctx.db.insert(heartbeatRuns).values({ ...run, status: "scheduled_retry", retryOfRunId: held.id,
      scheduledRetryAt: new Date(Date.now() + 3600_000), scheduledRetryReason: "provider_limit_wait" }).returning();

    const next = pick(f.responses, open.id, "xhigh");
    await f.save(next).expect(200);
    expect((await f.read()).body.assigneeAdapterOverrides).toMatchObject(next);
    const [released] = await ctx.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, waiting.id));
    expect(released.contextSnapshot?.providerLimitRecheck).toMatchObject({ reason: "ai_connection_changed" });
    expect(released.scheduledRetryAt!.getTime()).toBeLessThan(waiting.scheduledRetryAt!.getTime());
    console.info("Model and connection recheck", waiting.id);
  });

  it("uses the selected gateway's list and only retains an unchanged eligible chat choice with a prior run", async () => {
    const f = await fixture({ known: true });
    const chosen = pick(f.responses, open.id, "high");
    await refused(f.save(chosen), "pi_selection_gateway_unavailable", /not offered by the gateway/);
    await ctx.db.update(issues).set({ assigneeAdapterOverrides: chosen }).where(eq(issues.id, f.issueId));
    await refused(f.send(chosen), "pi_selection_gateway_unavailable", /not offered by the gateway/);
    const runId = randomUUID();
    await ctx.db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId,
      issueId: f.issueId, status: "succeeded", invocationSource: "on_demand" });
    expect((await f.save(chosen)).status).toBe(200);
    await refused(f.save(pick(undefined, "gpt-6.2-sol", "high")), "pi_selection_model_unavailable", /No available connection/);
    await refused(f.save(pick(f.responses, open.id, "xhigh")), "pi_selection_gateway_unavailable", /not offered by the gateway/);
    await refused(f.save(pick(f.responses, "paperclip/gpt-unpacked", "high")), "pi_selection_model_unavailable", /does not serve/);
  });

  const open = { id: "paperclip/gpt-sample", label: "gpt-sample", levels: ["high", "xhigh"] };
  const claude = { id: "paperclip/claude-sample", label: "claude-sample", levels: ["medium", "xhigh"] };
  const chat = { id: "paperclip/deepseek-sample", label: "deepseek-sample", levels: chatLevels };

  it("lists the Chat Completions levels and limits from the mapped pack", async () => {
    expect(await catalog(chatModels, limits)).toEqual([open, claude, { ...chat, ...chatLimits }]);
  });

  it("keeps the exact level-only response without a limits table", async () => {
    expect(await catalog({ openai: chatModels.openai, anthropic: chatModels.anthropic })).toEqual([open, claude]);
    expect(await catalog(chatModels)).toEqual([open, claude, chat]);
  });

  it("drops a damaged provider's entire limits table but not its levels or another provider's limits", async () => {
    for (const invalid of [{ compactAbove: 0 }, { compactAbove: chatLimits.contextWindow }, { contextWindow: 1e20 },
      { input: [] }, { input: ["video"] }]) {
      expect(await catalog(chatModels, { ...limits, openai: {
        "gpt-sample": chatLimits, "gpt-other": { ...chatLimits, ...invalid },
      } })).toEqual([open, claude, { ...chat, ...chatLimits }]);
    }
  });

  it("intersects levels and inputs and takes each smaller limit across protocols", async () => {
    expect(await catalog({ openai: chatModels.openai, "paperclip-chat": { "gpt-sample": chatLevels } }, {
      openai: { "gpt-sample": { ...chatLimits, compactAbove: 150000 } },
      "paperclip-chat": { "gpt-sample": { contextWindow: 200000, compactAbove: 180000, input: ["text", "image"] } },
    })).toEqual([{ ...open, levels: ["high"], contextWindow: 200000, compactAbove: 150000, input: ["text"] }]);
  });
});
