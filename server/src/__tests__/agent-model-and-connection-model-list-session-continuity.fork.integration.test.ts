// Fork integration test (real embedded Postgres, the real agent PATCH route, the real AI connection
// runtime and the real session preparation; no provider is started). A qualified Pi model switch
// preserves conversations. The full-list writer resets once on a catalog edit, then resumes.
// Provider changes, non-Pi model changes and removal of the selected model still reset.
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import priorSession from "./fixtures/pi-routing-session.fork.json" with { type: "json" };
import { validatePiGatewayModelSelection } from "../adapters/pi-model-selection.js";
import { mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentRuntimeState, agentTaskSessions, companies, companyMemberships, createDb, heartbeatRuns, issues, plugins, toolConnections } from "@paperclipai/db";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { aiConnectionRoutes } from "../routes/ai-connections.js";
import { aiProviderPluginService } from "../services/ai-provider-plugin.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { agentRoutes } from "../routes/agents.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { prepareHeartbeatSession, resolveHeartbeatAdapterSession } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { attachPaperclipSessionMetadataToSessionParams, sessionCatalogDigest, SESSION_OMITTED_CATALOG_KEY, stripPaperclipSessionMetadataFromSessionParams } from "../services/heartbeat/workspaces.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const describePostgres = support.supported ? describe : describe.skip;
if (!support.supported) console.warn(`Skipping model-switch and connection-model-list continuity tests: ${support.reason ?? "embedded Postgres unavailable"}`);

describePostgres("a saved Pi session across agent and connection model edits (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let app: express.Express;
  let actorCompanyId = "";
  let actorUserId = "";
  let actorSource: "local_implicit" | "session" = "local_implicit";
  let fixtureNumber = 0;

  type Fixture = Awaited<ReturnType<typeof seedAgentFixture>>;
  type SessionOptions = {
    taskSession?: typeof agentTaskSessions.$inferSelect | null;
    runtimeConfig?: Record<string, unknown>;
    managedAiRuntime?: Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
    aiBinding?: Record<string, unknown>;
    issueOverrides?: Record<string, unknown>;
    beforeCompletion?: () => Promise<void>;
    save?: boolean;
    sessionId?: string;
  };

  beforeAll(async () => {
    home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-model-list-session-")));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("PAPERCLIP_INSTANCE_ID", "model-list-session-fixture");
    database = await startEmbeddedPostgresTestDatabase("paperclip-model-list-session-");
    db = createDb(database.connectionString);
    app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: actorSource, userId: actorUserId, companyIds: [actorCompanyId] };
      next();
    });
    app.use("/api", agentRoutes(db));
    app.use((error: { status?: number; message: string }, _req: express.Request, res: express.Response, _next: express.NextFunction) => {
      res.status(error.status ?? 500).json({ error: error.message });
    });
  }, 90_000);

  afterAll(async () => {
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (home) await rm(home, { recursive: true, force: true });
  });

  async function seedAgentFixture(input: { provider: string; model: string }) {
    const sequence = ++fixtureNumber;
    const companyId = randomUUID();
    const agentId = randomUUID();
    const userId = randomUUID();
    const issueIds = [randomUUID(), randomUUID()];
    await db.insert(companies).values({ id: companyId, name: `Model list session ${sequence}`, issuePrefix: `M${String(sequence).padStart(4, "0")}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Continuity agent", status: "idle", adapterType: "paperclip_runner",
      adapterConfig: { provider: input.provider, model: input.model }, runtimeConfig: {} });
    await db.insert(agentRuntimeState).values({ companyId, agentId, adapterType: "paperclip_runner", sessionId: "legacy-session", stateJson: { kept: true } });
    await db.insert(issues).values([
      { id: issueIds[0], companyId, title: "First kept task", status: "in_progress", assigneeAgentId: agentId, issueNumber: 1 },
      { id: issueIds[1], companyId, title: "Second kept task", status: "in_progress", assigneeAgentId: agentId, issueNumber: 2 },
    ]);
    return { companyId, agentId, userId, issueIds };
  }

  async function runAsActorLikePatch(f: Fixture) {
    actorCompanyId = f.companyId;
    actorUserId = f.userId;
  }

  async function prepareSession(f: Fixture, issueId: string, options: SessionOptions = {}) {
    const { taskSession = null, runtimeConfig, managedAiRuntime, aiBinding, save = false, sessionId = randomUUID() } = options;
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId, taskKey: issueId } }).returning();
    const effectiveRuntimeConfig = runtimeConfig ?? (agent!.adapterConfig as Record<string, unknown>);
    const prepared = await prepareHeartbeatSession(db, {
      run: run!, agent: agent!,
      task: { context: { issueId, taskKey: issueId }, issueRef: { id: issueId }, issueContext: null, taskProjectContext: null,
        workspaceProjectContext: null, wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null, explicitResumeSessionParams: null,
        explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
      config: { runtimeConfig: effectiveRuntimeConfig, agentIdentity: undefined, issueAssigneeOverrides: options.issueOverrides ?? null,
        originalAiIssueOverrides: options.issueOverrides ?? null,
        ...(managedAiRuntime ? { managedAiRuntime } : {}), ...(aiBinding ? { aiBinding } : {}),
        secretManifest: [], runtimeSkillEntries: [], routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
      getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
    } as never);
    if (managedAiRuntime) {
      await resolveHeartbeatAdapterSession({
        agent: agent!,
        task: { context: { issueId, taskKey: issueId }, taskKey: issueId, issueId, continuationSummary: null, executionContinuation: null },
        session: { runtime: { sessionId: null }, taskSession: taskSession as never, sessionCodec: getAdapterSessionCodec("paperclip_runner"),
          explicitResumeSessionDisplayId: null, runtimeSessionParams: prepared.previousSessionParams, managedAiRuntime, prepared },
        workspace: { latestWorkspaceConfigMetadata: {}, workspaceConfigFreshness: {}, resolvedWorkspaceReusePolicy: {}, workspaceReuseRequest: {},
          runtimeWorkspaceWarnings: [] } as never,
        evaluateSessionCompaction: createHeartbeatRunState(db).evaluateSessionCompaction,
      });
    }
    if (save) {
      await options.beforeCompletion?.();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
      const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId }, prepared.configuredModel, prepared.sessionConfigMetadata)!;
      await createHeartbeatRunState(db).upsertTaskSession({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner",
        taskKey: issueId, sessionParamsJson, sessionDisplayId: sessionId, lastRunId: run!.id, lastError: null });
    }
    return { run: run!, prepared, sessionId };
  }

  async function readTaskSession(f: Fixture, issueId: string) {
    const [row] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, f.companyId),
      eq(agentTaskSessions.agentId, f.agentId), eq(agentTaskSessions.taskKey, issueId)));
    return row ?? null;
  }

  async function seedKeptSessions(f: Fixture, options: Omit<SessionOptions, "save" | "taskSession"> = {}) {
    const first = await prepareSession(f, f.issueIds[0]!, { ...options, save: true });
    const second = await prepareSession(f, f.issueIds[1]!, { ...options, save: true });
    return { first, second };
  }

  async function seedGatewayFixture(baseUrl = "http://127.0.0.1:9/v1") {
    const f = await seedAgentFixture({ provider: "pi_rpc", model: "paperclip/model-a" });
    const account = await aiConnectionService(db).save(f.companyId, f.userId, {
      provider: "openai", method: "api_key", ownership: "personal", name: "Fixture gateway", apiKey: "fixture-gateway-key",
      agentIds: [f.agentId], allAgents: false,
      routing: { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl,
        models: [{ id: "model-a", label: "Model A" }, { id: "model-b", label: "Model B" }] },
    }, "fixture-gateway-key");
    const binding = { provider: "openai" as const, method: "api_key" as const, mode: "delegated" as const,
      connectionId: account.connectionId, grantId: account.grantId };
    await db.update(agents).set({ runtimeConfig: { aiConnection: binding } }).where(eq(agents.id, f.agentId));
    return { f, account, binding };
  }

  it("does not turn a gateway reconnect into a catalog editor", async () => {
    const { f, account } = await seedGatewayFixture();
    await expect(aiConnectionService(db).save(f.companyId, f.userId, {
      provider: "openai", method: "api_key", ownership: "personal", name: "Fixture gateway", apiKey: "fixture-gateway-key",
      agentIds: [f.agentId], allAgents: false, connectionId: account.connectionId,
      routing: { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: "http://127.0.0.1:9/v1", models: [{ id: "model-c" }] },
    }, "fixture-gateway-key")).rejects.toThrow("Reconnect must retain");
  });

  it("reads a session saved with the original routing list on an unchanged follow-up, not on a different destination", async () => {
    // Exact task-session params saved by b820330e with this synthetic routing input.
    const model = "paperclip/model-a";
    const f = await seedAgentFixture({ provider: "pi_rpc", model });
    const issueId = f.issueIds[0]!;
    const routing = { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: "http://127.0.0.1:9/v1", models: [{ id: "model-a" }] };
    const [writer] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId,
      scopeKind: "issue", status: "succeeded", contextSnapshot: { issueId, taskKey: issueId } }).returning();
    await createHeartbeatRunState(db).upsertTaskSession({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner",
      taskKey: issueId, sessionParamsJson: priorSession, sessionDisplayId: priorSession.sessionId, lastRunId: writer!.id, lastError: null });
    const taskSession = await readTaskSession(f, issueId);
    const followUp = (managedAiRouting: typeof routing) => prepareSession(f, issueId, { taskSession,
      runtimeConfig: { provider: "pi_rpc", model, managedAiRouting } });
    expect((await followUp({ ...routing, baseUrl: "http://127.0.0.1:8/v1" })).prepared.resetTaskSession).toBe(true);
    // If the catalog changed before the first follow-up, its previous bytes
    // cannot be inferred from the saved hash. Do not waive the whole adapter.
    const expanded = { ...routing, models: [...routing.models, { id: "model-b" }] };
    expect((await followUp(expanded)).prepared.resetTaskSession).toBe(true);
    const next = await followUp(routing);
    expect(next.prepared.resetTaskSession, String(next.prepared.sessionResetReason)).toBe(false);
    expect(next.prepared.taskResumeSessionId).toBe(priorSession.sessionId);
    const saved = await prepareSession(f, issueId, { taskSession, sessionId: priorSession.sessionId, save: true,
      runtimeConfig: { provider: "pi_rpc", model, managedAiRouting: routing } });
    expect(saved.prepared.taskResumeSessionId).toBe(priorSession.sessionId);
    const published = await readTaskSession(f, issueId);
    // The earlier reader knows only the full-list form. A catalog-compatible
    // follow-up must not change that primary fingerprint on an unchanged save.
    expect.soft(published?.sessionParamsJson?.__paperclipConfigFingerprint).toBe(priorSession.__paperclipConfigFingerprint);
    expect.soft(published?.sessionParamsJson?.__paperclipConfigCategoryFingerprints).toEqual(priorSession.__paperclipConfigCategoryFingerprints);
    // Another destination is another account. This row says where it was kept.
    const moved = await prepareSession(f, issueId, { taskSession: published, runtimeConfig: { provider: "pi_rpc", model,
      managedAiRouting: { ...routing, baseUrl: "http://127.0.0.1:8/v1" } } });
    expect(moved.prepared.resetTaskSession).toBe(true);
    expect(moved.prepared.taskResumeSessionId).toBeNull();
    const runtimeConfig = { provider: "pi_rpc", model, managedAiRouting: expanded };
    // A longer list is the same login (conversation-keep-rule.fork.ts).
    const later = await prepareSession(f, issueId, { taskSession: published, sessionId: priorSession.sessionId, runtimeConfig, save: true });
    expect(later.prepared.sessionResetReason).toBeNull();
    expect(later.prepared.taskResumeSessionId).toBe(priorSession.sessionId);
    const again = await prepareSession(f, issueId, { taskSession: await readTaskSession(f, issueId), runtimeConfig });
    expect(again.prepared.resetTaskSession).toBe(false);
    expect(again.prepared.taskResumeSessionId).toBe(later.sessionId);
  });

  it("reads a previously list-free session after an addition, and after removal of the selected model", async () => {
    const model = "paperclip/model-a";
    const f = await seedAgentFixture({ provider: "pi_rpc", model });
    const issueId = f.issueIds[0]!;
    const routing = { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: "http://127.0.0.1:9/v1" };
    const previous = await prepareSession(f, issueId, { runtimeConfig: { provider: "pi_rpc", model, managedAiRouting: routing }, save: true });
    const saved = await readTaskSession(f, issueId);
    const taskSession = { ...saved!, sessionParamsJson: { ...saved!.sessionParamsJson,
      [SESSION_OMITTED_CATALOG_KEY]: sessionCatalogDigest([{ id: "model-a" }]) } };
    const read = (ids: string[]) => prepareSession(f, issueId, { taskSession,
      runtimeConfig: { provider: "pi_rpc", model, managedAiRouting: { ...routing, models: ids.map(id => ({ id })) } } });
    expect((await read(["model-a", "model-b"])).prepared.taskResumeSessionId).toBe(previous.sessionId);
    // Whether the account still serves the model shows when the turn starts. It does not end the conversation.
    expect((await read(["model-b"])).prepared.taskResumeSessionId).toBe(previous.sessionId);
  });

  it("switches to a gateway-offered task model outside the connection hints without resetting", async () => {
    const server = createServer((_req, res) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ data: [{ id: "model-a" }, { id: "model-c" }] }));
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    try {
      const address = server.address();
      if (!address || typeof address === "string") throw new Error("No test gateway");
      const { f, binding } = await seedGatewayFixture(`http://127.0.0.1:${address.port}/v1`);
      const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
      const overrides = (model: string) => ({ adapterConfig: { model } });
      await expect(validatePiGatewayModelSelection(db, agent!, f.userId, overrides("paperclip/absent"))).rejects.toThrow("not offered");
      const selected = "paperclip/model-c";
      await validatePiGatewayModelSelection(db, agent!, f.userId, overrides(selected));
      const issueId = f.issueIds[0]!;
      const turn = async (model: string, save: boolean) => {
        const runtime = await prepareManagedAiRuntime(db, { companyId: f.companyId, agentId: f.agentId, responsibleUserId: f.userId,
          adapterType: "paperclip_runner", binding, config: { provider: "pi_rpc", model } });
        try {
          return await prepareSession(f, issueId, { taskSession: await readTaskSession(f, issueId), runtimeConfig: runtime.config,
            managedAiRuntime: runtime, aiBinding: binding, issueOverrides: save ? undefined : overrides(model), save });
        } finally { await runtime.cleanup(); }
      };
      const saved = await turn("paperclip/model-a", true);
      const next = await turn(selected, false);
      expect(next.prepared.configuredModel).toBe(selected);
      expect(next.prepared.resetTaskSession, String(next.prepared.sessionResetReason)).toBe(false);
      expect(next.prepared.taskResumeSessionId).toBe(saved.sessionId);
    } finally { server.close(); }
  });

  it("a live default change outside the shared gateway hints is not a catalog removal for a pinned task", async () => {
    const model = "paperclip/model-a", nextDefault = "paperclip/model-b";
    const f = await seedAgentFixture({ provider: "pi_rpc", model });
    const issueId = f.issueIds[0]!;
    const issueOverrides = { adapterConfig: { model } };
    await db.update(issues).set({ assigneeAdapterOverrides: issueOverrides }).where(eq(issues.id, issueId));
    let served = false;
    const server = createServer((req, res) => {
      served = req.url === "/v1/models";
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ data: [{ id: "model-a" }, { id: "model-b" }] }));
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    try {
      const address = server.address();
      if (!address || typeof address === "string") throw new Error("No test gateway");
      const { connectionId, grantId } = await aiConnectionService(db).save(f.companyId, f.userId, {
        provider: "openai", method: "api_key", ownership: "shared", name: "Gateway", apiKey: "test-only", agentIds: [], allAgents: true,
        routing: { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: `http://127.0.0.1:${address.port}/v1`, models: [{ id: "model-a" }] },
      }, "test-only");
      const binding = { provider: "openai" as const, method: "api_key" as const, mode: "shared" as const, connectionId, grantId };
      await db.update(agents).set({ runtimeConfig: { aiConnection: binding } }).where(eq(agents.id, f.agentId));
      const turn = async (beforeCompletion?: () => Promise<void>, saved?: SessionOptions["taskSession"], legacy = false) => {
        const runtime = await prepareManagedAiRuntime(db, { companyId: f.companyId, agentId: f.agentId, responsibleUserId: f.userId,
          adapterType: "paperclip_runner", binding, config: { provider: "pi_rpc", model } });
        try {
          // Reconstruct the earlier list-free writer independently of the current writer.
          const { models, ...routing } = runtime.config.managedAiRouting!;
          const runtimeConfig = legacy ? { ...runtime.config, managedAiRouting: routing } : runtime.config;
          const prepared = await prepareSession(f, issueId, { taskSession: saved ?? await readTaskSession(f, issueId), runtimeConfig,
            managedAiRuntime: runtime, aiBinding: binding, issueOverrides, beforeCompletion, save: !!beforeCompletion });
          return { ...prepared, digest: sessionCatalogDigest(models) };
        } finally { await runtime.cleanup(); }
      };
      const legacy = await turn(undefined, null, true);
      const initial = await turn(async () => {
        await runAsActorLikePatch(f);
        const response = await request(app).patch(`/api/agents/${f.agentId}`).send({ adapterConfig: { model: nextDefault } });
        expect(response.status, response.body.error).toBe(200);
        expect(served).toBe(true);
        const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
        expect(agent!.adapterConfig.model).toBe(nextDefault);
      });
      const saved = await readTaskSession(f, issueId);
      expect(saved?.sessionDisplayId).toBe(initial.sessionId);
      expect(saved!.sessionParamsJson).not.toHaveProperty(SESSION_OMITTED_CATALOG_KEY);
      const params = attachPaperclipSessionMetadataToSessionParams({ sessionId: initial.sessionId }, model, {
        ...legacy.prepared.sessionConfigMetadata, omittedCatalogDigest: legacy.digest,
      })!;
      expect(params[SESSION_OMITTED_CATALOG_KEY]).toMatch(/^[0-9a-f]{64}$/);
      expect(stripPaperclipSessionMetadataFromSessionParams(params)).not.toHaveProperty(SESSION_OMITTED_CATALOG_KEY);
      const { [SESSION_OMITTED_CATALOG_KEY]: _digest, ...missing } = params;
      for (const sessionParamsJson of [missing, { ...missing, [SESSION_OMITTED_CATALOG_KEY]: "0".repeat(64) }]) {
        const unverified = await turn(undefined, { ...saved!, sessionParamsJson });
        // The list cannot be proven unchanged, and need not be: it is not part of the account.
        expect(unverified.prepared.resetTaskSession).toBe(false);
      }
      const next = await turn();
      expect(next.prepared.configuredModel).toBe(model);
      expect(next.prepared.resetTaskSession, String(next.prepared.sessionResetReason)).toBe(false);
      expect(next.prepared.taskResumeSessionId).toBe(initial.sessionId);
      const prior = await turn(undefined, { ...saved!, sessionParamsJson: params });
      expect(prior.prepared.taskResumeSessionId).toBe(initial.sessionId);
      // A new save binds the full list and must not carry over the old proof.
      const published = attachPaperclipSessionMetadataToSessionParams(params, model, next.prepared.sessionConfigMetadata);
      expect(published).not.toHaveProperty(SESSION_OMITTED_CATALOG_KEY);
      expect(published?.__paperclipConfigFingerprint).not.toBe(params.__paperclipConfigFingerprint);
      expect((await turn(undefined, { ...saved!, sessionParamsJson: published })).prepared.taskResumeSessionId).toBe(initial.sessionId);
    } finally { server.close(); }
  });

  it.each(["pi_rpc", "codex"])("keeps a saved %s conversation when its agent's warm idle override is set and cleared", async provider => {
    const f = await seedAgentFixture({ provider, model: "paperclip/model-a" });
    const issue = f.issueIds[0]!;
    await runAsActorLikePatch(f);
    // Use a real configuration write so provider defaults are already present on the saved session.
    await request(app).patch(`/api/agents/${f.agentId}`).send({ adapterConfig: { lifecycleMode: "warm" } }).expect(200);
    const first = await prepareSession(f, issue, { save: true });
    const patch = (runnerIdleTimeoutOverrideMs: number | null) => request(app)
      .patch(`/api/agents/${f.agentId}`).send({ adapterConfig: { runnerIdleTimeoutOverrideMs } });
    await runAsActorLikePatch(await seedAgentFixture({ provider: "pi_rpc", model: "paperclip/model-a" }));
    actorSource = "session";
    try { expect([403, 404]).toContain((await patch(10_800_000)).status); }
    finally { actorSource = "local_implicit"; }
    await runAsActorLikePatch(f);
    for (const ms of [10_800_000, null]) {
      expect((await patch(ms)).status).toBe(200);
      const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
      expect(agent!.adapterConfig.runnerIdleTimeoutOverrideMs ?? null).toBe(ms);
      const turn = await prepareSession(f, issue, { taskSession: await readTaskSession(f, issue), save: true, sessionId: first.sessionId });
      expect.soft(turn.prepared.taskResumeSessionId, String(turn.prepared.sessionResetReason)).toBe(first.sessionId);
      expect.soft(turn.prepared.sessionConfigMetadata.fingerprint).toBe(first.prepared.sessionConfigMetadata.fingerprint);
    }
  });

  it("a saved Pi model change to another qualified model of the same provider keeps both sessions and resumes the same session with the new model", async () => {
    const f = await seedAgentFixture({ provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" });
    const { first, second } = await seedKeptSessions(f);
    await runAsActorLikePatch(f);
    const response = await request(app).patch(`/api/agents/${f.agentId}`).send({ adapterConfig: { model: "paperclip/gpt-6.2-sol" } });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect((await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!.adapterConfig).toMatchObject({ provider: "pi_rpc", model: "paperclip/gpt-6.2-sol" });
    const sessions = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    expect(sessions).toHaveLength(2);
    expect(sessions.map(row => row.sessionDisplayId).sort()).toEqual([first.sessionId, second.sessionId].sort());
    const [state] = await db.select().from(agentRuntimeState).where(eq(agentRuntimeState.agentId, f.agentId));
    expect(state?.sessionId).toBe("legacy-session");
    expect(state?.stateJson).toEqual({ kept: true });
    const saved = await readTaskSession(f, f.issueIds[0]!);
    const next = await prepareSession(f, f.issueIds[0]!, { taskSession: saved });
    expect(next.prepared.resetTaskSession, String(next.prepared.sessionResetReason)).toBe(false);
    expect(next.prepared.taskResumeSessionId).toBe(first.sessionId);
    expect(next.prepared.configuredModel).toBe("paperclip/gpt-6.2-sol");
  }, 120_000);

  it.each(["reconnect", "managed sync"])("%s: neither expanding a plugin catalog nor removing the selected model ends the conversation", async writer => {
    const model = "paperclip/model-a";
    const f = await seedAgentFixture({ provider: "pi_rpc", model });
    const issueId = f.issueIds[0]!;
    const manager = createPluginWorkerManager();
    const pluginId = randomUUID(), catalog = path.join(home, pluginId);
    const manifest: PaperclipPluginManifestV1 = {
      id: `catalog.${pluginId}`, apiVersion: 1, version: "1.0.0", author: "Tests", displayName: "Catalog", description: "File catalog",
      categories: ["connector"], capabilities: ["ai.providers.provide", "http.outbound"], entrypoints: { worker: "connection-catalog.fork.mjs" },
      aiProvider: { name: "Catalog", protocol: "responses", description: "Offers models",
        ...(writer === "managed sync" ? { managedHarness: { baseHarness: "codex_local", autoEnable: true,
          hideModelSelector: false, hideFromPlugins: true } } : {}) },
    };
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: manifest.id,
      version: manifest.version, apiVersion: 1, status: "ready", categories: manifest.categories, manifestJson: manifest });
    const providers = aiProviderPluginService(db, manager);
    const api = express();
    api.use(express.json());
    api.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", userId: f.userId, companyIds: [f.companyId], isInstanceAdmin: true };
      next();
    });
    api.use("/api", aiConnectionRoutes(db, { pluginWorkerManager: manager }));
    const save = async (ids: string[], connectionId?: string) => {
      await writeFile(catalog, JSON.stringify(ids));
      if (writer === "managed sync") {
        await providers.ensureManagedConnectionsForPlugin(manifest.id);
        const entries = await providers.listProviders({ companyId: f.companyId });
        return entries.find(entry => entry.pluginKey === manifest.id)!.managedConnection!;
      }
      const res = await request(api).post(`/api/companies/${f.companyId}/ai-connections`).send({ connectionId,
        provider: "openai", method: "api_key", name: "Account", ownership: "shared", allAgents: true,
        routing: { kind: "plugin", pluginKey: manifest.id, protocol: "responses", auth: "bearer" } });
      expect(res.status, res.body.error).toBe(201);
      return res.body as { connectionId: string; grantId: string };
    };
    try {
      await manager.startWorker(pluginId, { entrypointPath: path.join(import.meta.dirname, "fixtures", manifest.entrypoints.worker),
        manifest, env: { CATALOG_FILE: catalog }, config: {}, hostHandlers: {}, execArgv: ["--import", import.meta.resolve("tsx")],
        apiVersion: 1, instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" } });
      const { connectionId, grantId } = await save(["model-a", "model-b"]);
      const binding = { provider: "openai" as const, method: "api_key" as const, mode: "shared" as const, connectionId, grantId };
      await db.update(agents).set({ runtimeConfig: { aiConnection: binding } }).where(eq(agents.id, f.agentId));
      const turn = async (saveSession: boolean) => {
        const runtime = await prepareManagedAiRuntime(db, { companyId: f.companyId, agentId: f.agentId, responsibleUserId: f.userId,
          adapterType: "paperclip_runner", binding, config: { provider: "pi_rpc", model }, pluginWorkerManager: manager });
        try {
          const taskSession = await readTaskSession(f, issueId);
          if (taskSession) expect(taskSession.sessionParamsJson?.paperclipAiCredentialIdentity).toBe(runtime.sessionIdentity);
          return await prepareSession(f, issueId, { taskSession, runtimeConfig: runtime.config, managedAiRuntime: runtime, aiBinding: binding, save: saveSession });
        } finally { await runtime.cleanup(); }
      };
      const saved = await turn(true);
      for (const ids of [["model-a", "model-b", "model-c"], ["model-b", "model-c"]]) {
        expect(await save(ids, connectionId)).toMatchObject({ connectionId, grantId });
        const [row] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
        expect(row?.config.ai).toMatchObject({ routing: { models: ids.map(id => ({ id })) } });
        const next = await turn(false);
        expect(next.prepared.sessionResetReason).toBeNull();
        expect(next.prepared.configuredModel).toBe(model);
        expect(next.prepared.taskResumeSessionId).toBe(saved.sessionId);
      }
    } finally { await manager.stopAll(); }
  }, 120_000);

  it("a provider change on a runner agent still deletes its task sessions and clears runtime state", async () => {
    const f = await seedAgentFixture({ provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" });
    await seedKeptSessions(f);
    await runAsActorLikePatch(f);
    const response = await request(app).patch(`/api/agents/${f.agentId}`).send({ adapterConfig: { provider: "codex", model: "gpt-5.6-sol" } });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect(await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId))).toEqual([]);
    const [state] = await db.select().from(agentRuntimeState).where(eq(agentRuntimeState.agentId, f.agentId));
    expect(state?.sessionId).toBeNull();
    expect(state?.stateJson).toEqual({});
  }, 120_000);

  it("a non-Pi model change still deletes its task sessions and clears runtime state", async () => {
    const f = await seedAgentFixture({ provider: "codex", model: "gpt-5.6-sol" });
    await seedKeptSessions(f);
    await runAsActorLikePatch(f);
    const response = await request(app).patch(`/api/agents/${f.agentId}`).send({ adapterConfig: { model: "gpt-5.6-luna" } });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect((await db.select().from(agents).where(eq(agents.id, f.agentId)))[0]!.adapterConfig).toMatchObject({ provider: "codex", model: "gpt-5.6-luna" });
    expect(await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId))).toEqual([]);
    const [state] = await db.select().from(agentRuntimeState).where(eq(agentRuntimeState.agentId, f.agentId));
    expect(state?.sessionId).toBeNull();
    expect(state?.stateJson).toEqual({});
  }, 120_000);
});
