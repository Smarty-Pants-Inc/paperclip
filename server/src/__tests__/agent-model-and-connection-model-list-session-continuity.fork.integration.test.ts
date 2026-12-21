// Fork integration test (real embedded Postgres, the real agent PATCH route, the real AI connection
// runtime and the real session preparation; no provider is started). Two shapes of an edit must keep
// a bound agent's saved Pi conversations: changing the agent to another qualified Pi model of the
// same provider, and editing its AI connection's model list while the agent's selected model stays in
// the list. Controls keep the stock resets: a provider change, a non-Pi model change, and removing
// the agent's own model from the connection list.
import { randomUUID } from "node:crypto";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentRuntimeState, agentTaskSessions, companies, companyMemberships, createDb, heartbeatRuns, issues, toolConnections } from "@paperclipai/db";
import { agentRoutes } from "../routes/agents.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { prepareHeartbeatSession, resolveHeartbeatAdapterSession } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const describePostgres = support.supported ? describe : describe.skip;
if (!support.supported) console.warn(`Skipping model-switch and connection-model-list continuity tests: ${support.reason ?? "embedded Postgres unavailable"}`);

describePostgres("an agent model change or a connection model-list edit keeps a saved Pi session (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  let app: express.Express;
  let actorCompanyId = "";
  let actorUserId = "";
  let fixtureNumber = 0;

  type Fixture = Awaited<ReturnType<typeof seedAgentFixture>>;
  type SessionOptions = {
    taskSession?: typeof agentTaskSessions.$inferSelect | null;
    runtimeConfig?: Record<string, unknown>;
    managedAiRuntime?: Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
    aiBinding?: Record<string, unknown>;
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
      req.actor = { type: "board", source: "local_implicit", userId: actorUserId, companyIds: [actorCompanyId] };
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
      scopeKind: "issue", status: save ? "succeeded" : "running", contextSnapshot: { issueId, taskKey: issueId } }).returning();
    const effectiveRuntimeConfig = runtimeConfig ?? (agent!.adapterConfig as Record<string, unknown>);
    const prepared = await prepareHeartbeatSession(db, {
      run: run!, agent: agent!,
      task: { context: { issueId, taskKey: issueId }, issueRef: { id: issueId }, issueContext: null, taskProjectContext: null,
        workspaceProjectContext: null, wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null, explicitResumeSessionParams: null,
        explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
      config: { runtimeConfig: effectiveRuntimeConfig, agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null,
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

  async function seedGatewayFixture() {
    const f = await seedAgentFixture({ provider: "pi_rpc", model: "paperclip/model-a" });
    const account = await aiConnectionService(db).save(f.companyId, f.userId, {
      provider: "openai", method: "api_key", ownership: "personal", name: "Fixture gateway", apiKey: "fixture-gateway-key",
      agentIds: [f.agentId], allAgents: false,
      routing: { kind: "gateway", protocol: "responses", auth: "bearer", baseUrl: "http://127.0.0.1:9/v1",
        models: [{ id: "model-a", label: "Model A" }, { id: "model-b", label: "Model B" }] },
    }, "fixture-gateway-key");
    const binding = { provider: "openai" as const, method: "api_key" as const, mode: "delegated" as const,
      connectionId: account.connectionId, grantId: account.grantId };
    await db.update(agents).set({ runtimeConfig: { aiConnection: binding } }).where(eq(agents.id, f.agentId));
    return { f, account, binding };
  }

  async function setConnectionRoutingModels(connectionId: string, modelIds: string[]) {
    const [row] = await db.select({ config: toolConnections.config }).from(toolConnections).where(eq(toolConnections.id, connectionId));
    const config = (row!.config ?? {}) as Record<string, unknown>;
    const ai = (config.ai ?? {}) as Record<string, unknown>;
    const routing = (ai.routing ?? {}) as Record<string, unknown>;
    await db.update(toolConnections).set({ config: { ...config, ai: { ...ai, routing: { ...routing,
      models: modelIds.map(id => ({ id, label: id })) } } }, updatedAt: new Date() }).where(eq(toolConnections.id, connectionId));
  }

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

  it("editing the bound AI connection model list keeps the agent's session when its selected model is still listed", async () => {
    const { f, account, binding } = await seedGatewayFixture();
    const issueId = f.issueIds[0]!;
    const input = { companyId: f.companyId, agentId: f.agentId, responsibleUserId: f.userId, adapterType: "paperclip_runner",
      binding, config: { provider: "pi_rpc", model: "paperclip/model-a" } };
    const beforeRuntime = await prepareManagedAiRuntime(db, input);
    const beforeIdentity = beforeRuntime.sessionIdentity;
    let saved: Awaited<ReturnType<typeof prepareSession>>;
    try {
      saved = await prepareSession(f, issueId, { runtimeConfig: beforeRuntime.config, managedAiRuntime: beforeRuntime, aiBinding: binding, save: true });
    } finally {
      await beforeRuntime.cleanup();
    }
    const savedTaskSession = await readTaskSession(f, issueId);
    expect(savedTaskSession).not.toBeNull();
    expect((savedTaskSession!.sessionParamsJson as Record<string, unknown>).paperclipAiCredentialIdentity).toBe(beforeIdentity);
    await setConnectionRoutingModels(account.connectionId, ["model-a", "model-b", "model-c"]);
    const afterRuntime = await prepareManagedAiRuntime(db, input);
    try {
      expect(afterRuntime.sessionIdentity).toBe(beforeIdentity);
      const next = await prepareSession(f, issueId, { taskSession: savedTaskSession, runtimeConfig: afterRuntime.config,
        managedAiRuntime: afterRuntime, aiBinding: binding });
      expect(next.prepared.resetTaskSession, String(next.prepared.sessionResetReason)).toBe(false);
      expect(next.prepared.taskResumeSessionId).toBe(saved.sessionId);
      expect(next.prepared.configuredModel).toBe("paperclip/model-a");
    } finally {
      await afterRuntime.cleanup();
    }
  }, 120_000);

  it("removing the agent's selected model from the bound connection list still resets its session", async () => {
    const { f, account, binding } = await seedGatewayFixture();
    const issueId = f.issueIds[0]!;
    const input = { companyId: f.companyId, agentId: f.agentId, responsibleUserId: f.userId, adapterType: "paperclip_runner",
      binding, config: { provider: "pi_rpc", model: "paperclip/model-a" } };
    const beforeRuntime = await prepareManagedAiRuntime(db, input);
    try {
      await prepareSession(f, issueId, { runtimeConfig: beforeRuntime.config, managedAiRuntime: beforeRuntime, aiBinding: binding, save: true });
    } finally {
      await beforeRuntime.cleanup();
    }
    const savedTaskSession = await readTaskSession(f, issueId);
    await setConnectionRoutingModels(account.connectionId, ["model-b", "model-c"]);
    const afterRuntime = await prepareManagedAiRuntime(db, input);
    try {
      const next = await prepareSession(f, issueId, { taskSession: savedTaskSession, runtimeConfig: afterRuntime.config,
        managedAiRuntime: afterRuntime, aiBinding: binding });
      expect(next.prepared.resetTaskSession).toBe(true);
      expect(next.prepared.taskResumeSessionId).toBeNull();
      expect(next.prepared.sessionResetReason).toContain("adapter config");
    } finally {
      await afterRuntime.cleanup();
    }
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
