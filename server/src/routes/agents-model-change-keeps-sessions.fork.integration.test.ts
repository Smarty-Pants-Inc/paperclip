// Fork integration test: changing a native Pi agent's model through PATCH /api/agents/:id must keep every saved task
// session and let the next run reuse it. Real embedded Postgres, the real agents HTTP route (mounted behind the real
// error handler), and the product's own session save path (prepareHeartbeatSession + runState.upsertTaskSession).
// The provider is never started: the next run's selection is prepared with the real configuration and session pipeline.
import { createHash, randomUUID } from "node:crypto";
import { appendFile, mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentRuntimeState, agentTaskSessions, createDb, heartbeatRuns, issues, plugins, type Db,
} from "@paperclipai/db";
import { agentRoutes } from "./agents.js";
import { pluginManagedAgentService } from "../services/plugin-managed-agents.js";
import { agentService } from "../services/agents.js";
import { providerTraceStore } from "../services/provider-trace-store.js";
import type { PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { routeApp, seedCompanyWithBoardAccess } from "../__tests__/helpers/route-test-harness.js";
import { companySkillService } from "../services/company-skills.js";
import { environmentService } from "../services/environments.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import {
  prepareHeartbeatSession, resolveHeartbeatAdapterSession, type HeartbeatAdapterSessionInput,
} from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { removeNativeHarnessBackup } from "../services/native-runtime/native-harness-backup-cleanup.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping model change session continuity tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

const MODEL_A = "paperclip/fixture-model-a";
const MODEL_B = "paperclip/fixture-model-b";

describePostgres("a Paperclip Runner model change through PATCH /api/agents/:id (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("model-change-session-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-model-change-session-"));
    process.env.PAPERCLIP_HOME = home;
  }, 90_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await removeNativeHarnessBackup(home);
  });

  type Fixture = Awaited<ReturnType<typeof seedAgent>>;

  async function seedAgent(options: {
    adapterType?: string;
    provider?: string;
    model?: string;
    level?: string;
    adapterConfig?: Record<string, unknown>;
    sessionCount?: number;
  } = {}) {
    const company = await seedCompanyWithBoardAccess(db, "Model change");
    const adapterType = options.adapterType ?? "paperclip_runner";
    const adapterConfig = options.adapterConfig ?? (adapterType === "paperclip_runner"
      ? { provider: options.provider ?? "pi_rpc", model: options.model ?? MODEL_A, piRpcThinkingLevel: options.level ?? "high" }
      : { model: options.model ?? "gpt-5.6-sol" });
    const [agent] = await db.insert(agents).values({
      companyId: company.companyId, name: "Model change agent", status: "idle", adapterType, adapterConfig,
    }).returning();
    const sessionCount = options.sessionCount ?? 2;
    const issueRows = await db.insert(issues).values(Array.from({ length: sessionCount }, (_, index) => ({
      companyId: company.companyId, title: `Session task ${index + 1}`, status: "in_progress" as const,
      assigneeAgentId: agent!.id, issueNumber: index + 1,
    }))).returning();
    const app = routeApp(db, company.actor, agentRoutes);
    return { ...company, agent: agent!, issues: issueRows, app };
  }

  /** The agent's current adapter config as a fresh row. */
  async function readAgent(f: Fixture) {
    const [row] = await db.select().from(agents).where(and(eq(agents.companyId, f.companyId), eq(agents.id, f.agent.id)));
    return row!;
  }

  async function readSessionRows(agentId: string, companyId: string) {
    return db.select().from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId),
    ));
  }

  /** One heartbeat's real configuration and session preparation; the provider is never started. */
  async function prepareRun(f: Fixture, issueId: string) {
    const agent = await readAgent(f);
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: agent.id, issueId, scopeKind: "issue", status: "running",
      contextSnapshot: { issueId, taskKey: issueId },
    }).returning();
    const runState = createHeartbeatRunState(db);
    const environment = await environmentService(db).ensureLocalEnvironment();
    const resolvedInstanceSettings = await instanceSettingsService(db).get();
    const configured = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!, agent,
      task: { issueId, context: { issueId }, responsibleUserId: null, adoptingLiveRunner: false,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null } },
      config: { sourceWorkspaceConfig: agent.adapterConfig, aiBinding: undefined },
      policy: { trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} }, useIsolatedTaskDirectory: false,
        explicitTaskDirectory: false, requestedExecutionWorkspaceMode: "shared_workspace" },
      environment: { selectedEnvironmentId: environment.id, selectedEnvironmentForConfig: environment,
        environmentSelectionSnapshot: null, resolvedInstanceSettings, persistedNativeExecutionInput: null },
      services: { secretsSvc: secretService(db), companySkills: companySkillService(db),
        appendRunEvent: async (runRow: { companyId: string; id: string; agentId: string }, event: object) => {
          await appendHeartbeatRunEvent(db, { companyId: runRow.companyId, runId: runRow.id, agentId: runRow.agentId, ...event } as never);
        },
        finalizeAiConnectionBusyDeferral: async () => { throw new Error("no shared AI connection is bound in this fixture"); } },
      onFailureSecretsResolved: () => {}, onManagedAiRuntimeAcquired: () => {}, onIdentityRedactorPrepared: () => {},
    } as Parameters<typeof prepareHeartbeatExecutionConfiguration>[1]);
    if (!configured.prepared) throw new Error("configuration did not finish");
    const [taskSession] = await db.select().from(agentTaskSessions).where(and(
      eq(agentTaskSessions.companyId, f.companyId), eq(agentTaskSessions.agentId, agent.id),
      eq(agentTaskSessions.adapterType, agent.adapterType), eq(agentTaskSessions.taskKey, issueId),
    ));
    const context: Record<string, unknown> = { issueId };
    const session = await prepareHeartbeatSession(db, {
      run: run!, agent,
      task: { context, issueRef: { id: issueId }, issueContext: { updatedAt: new Date("2026-12-13T00:00:00Z") },
        taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession: taskSession ?? null, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
        explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec(agent.adapterType) },
      config: { runtimeConfig: configured.runtimeConfig, agentIdentity: configured.agentIdentity, issueAssigneeOverrides: null,
        originalAiIssueOverrides: null, managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined,
        secretManifest: configured.secretManifest, runtimeSkillEntries: configured.runtimeSkillEntries,
        routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { source: "instance_default" }, selectedEnvironmentId: environment.id,
        selectedEnvironmentForConfig: environment },
      getLatestAgentConfigRevision: runState.getLatestAgentConfigRevision,
    } as unknown as Parameters<typeof prepareHeartbeatSession>[1]);
    return { run: run!, configured, session, taskSession: taskSession ?? null, runState };
  }

  /** Saves one task session per seeded task through the product's own run writer. */
  async function saveTaskSessions(f: Fixture) {
    const saved = [];
    for (const issue of f.issues) {
      const sessionId = randomUUID();
      const prepared = await prepareRun(f, issue.id);
      await db.update(heartbeatRuns).set({ status: "succeeded" }).where(and(
        eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, prepared.run.id)));
      const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams(
        { sessionId }, prepared.session.configuredModel, prepared.session.sessionConfigMetadata,
      );
      const row = await prepared.runState.upsertTaskSession({
        companyId: f.companyId, agentId: f.agent.id, adapterType: f.agent.adapterType, taskKey: issue.id,
        sessionParamsJson, sessionDisplayId: sessionId, lastRunId: prepared.run.id, lastError: null,
      });
      saved.push({ issueId: issue.id, sessionId, row: row! });
    }
    return saved;
  }

  /** The next run's real preparation and adapter session decision for one saved task. */
  async function nextRunSelection(f: Fixture, issueId: string) {
    const prepared = await prepareRun(f, issueId);
    const taskSession = prepared.taskSession;
    const adapterSession = await resolveHeartbeatAdapterSession({
      agent: await readAgent(f),
      task: { context: prepared.run.contextSnapshot!, taskKey: issueId, issueId, continuationSummary: null, executionContinuation: null },
      session: { runtime: { sessionId: null }, taskSession, sessionCodec: getAdapterSessionCodec("paperclip_runner"),
        explicitResumeSessionDisplayId: null, runtimeSessionParams: null, managedAiRuntime: undefined, prepared: prepared.session },
      workspace: { latestWorkspaceConfigMetadata: {}, workspaceConfigFreshness: {}, resolvedWorkspaceReusePolicy: {}, workspaceReuseRequest: {},
        runtimeWorkspaceWarnings: [] } as unknown as HeartbeatAdapterSessionInput["workspace"],
      evaluateSessionCompaction: createHeartbeatRunState(db).evaluateSessionCompaction,
    });
    return { prepared, taskSession, adapterSession };
  }

  async function expectSavedSessionsReused(f: Fixture, saved: Awaited<ReturnType<typeof saveTaskSessions>>, model = MODEL_A) {
    const rows = await readSessionRows(f.agent.id, f.companyId);
    expect(rows.map(row => row.id).sort()).toEqual(saved.map(entry => entry.row.id).sort());
    for (const entry of saved) {
      const row = rows.find(candidate => candidate.id === entry.row.id);
      expect(row?.taskKey).toBe(entry.issueId);
      const next = await nextRunSelection(f, entry.issueId);
      expect(next.prepared.configured.runtimeConfig.model).toBe(model);
      expect(next.prepared.session.configuredModel).toBe(model);
      expect(next.taskSession?.id, "the saved task session is still selected").toBe(entry.row.id);
      expect(next.prepared.session.resetTaskSession, String(next.prepared.session.sessionResetReason)).toBe(false);
      expect(next.prepared.session.taskSessionForRun?.id).toBe(entry.row.id);
      expect(next.prepared.session.taskResumeSessionId).toBe(entry.sessionId);
      expect(next.adapterSession.configFreshnessResultMetadata.session.taskSessionReused).toBe(true);
      expect(next.adapterSession.configFreshnessResultMetadata.session.changedCategories).not.toContain("adapter");
    }
  }

  it("keeps both saved task sessions when the model changes and the next run reuses each one", async () => {
    const f = await seedAgent();
    const saved = await saveTaskSessions(f);
    expect(await readSessionRows(f.agent.id, f.companyId)).toHaveLength(2);

    const response = await request(f.app).patch(`/api/agents/${f.agent.id}`)
      .send({ adapterConfig: { model: MODEL_B } });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    const after = await readAgent(f);
    expect(after.adapterConfig).toMatchObject({ provider: "pi_rpc", model: MODEL_B, piRpcThinkingLevel: "high" });
    expect(after.adapterType).toBe("paperclip_runner");

    const rows = await readSessionRows(f.agent.id, f.companyId);
    expect(rows, "model change must keep every saved task session").toHaveLength(2);
    await expectSavedSessionsReused(f, saved, MODEL_B);
  }, 120_000);

  it("control: a thinking-level-only change keeps the saved task sessions and their selection", async () => {
    const f = await seedAgent();
    const saved = await saveTaskSessions(f);

    const response = await request(f.app).patch(`/api/agents/${f.agent.id}`)
      .send({ adapterConfig: { piRpcThinkingLevel: "max" } });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect((await readAgent(f)).adapterConfig).toMatchObject({
      provider: "pi_rpc", model: MODEL_A, piRpcThinkingLevel: "max",
    });
    await expectSavedSessionsReused(f, saved);
  }, 120_000);

  it("control: a provider change without confirmation is refused with 409, the count, and no deletion", async () => {
    const f = await seedAgent();
    const saved = await saveTaskSessions(f);

    const response = await request(f.app).patch(`/api/agents/${f.agent.id}`)
      .send({ adapterConfig: { provider: "codex", model: "gpt-5.6-sol" } });
    expect(response.status, JSON.stringify(response.body)).toBe(409);
    expect(response.body.code).toBe("agent_config_change_resets_conversations");
    expect(response.body.error).toContain("2");
    expect(response.body.details).toMatchObject({ code: "agent_config_change_resets_conversations", savedSessionCount: 2 });
    expect((await readAgent(f)).adapterConfig).toMatchObject({ provider: "pi_rpc", model: MODEL_A });
    const rows = await readSessionRows(f.agent.id, f.companyId);
    expect(rows.map(row => row.id).sort()).toEqual(saved.map(entry => entry.row.id).sort());
  }, 120_000);

  it("control: the same provider change with confirmResetConversations deletes the saved sessions as before", async () => {
    const f = await seedAgent();
    await saveTaskSessions(f);

    const change = { adapterConfig: { provider: "codex", model: "gpt-5.6-sol" } };
    const prompt = await request(f.app).patch(`/api/agents/${f.agent.id}`).send(change).expect(409);
    const response = await request(f.app).patch(`/api/agents/${f.agent.id}`)
      .send({ ...change, confirmResetConversations: true, savedSessionFingerprint: prompt.body.details.savedSessionFingerprint });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect((await readAgent(f)).adapterConfig).toMatchObject({ provider: "codex", model: "gpt-5.6-sol" });
    expect(await readSessionRows(f.agent.id, f.companyId)).toHaveLength(0);
    const state = await db.select().from(agentRuntimeState).where(and(
      eq(agentRuntimeState.companyId, f.companyId), eq(agentRuntimeState.agentId, f.agent.id),
    ));
    expect(state.every(row => row.sessionId === null)).toBe(true);
  }, 120_000);

  it.each(["new task", "same count"])("asks again if a session is saved before confirmation: %s", async change => {
    const f = await seedAgent();
    const saved = await saveTaskSessions(f);
    const patch = (consent = {}) => request(f.app).patch(`/api/agents/${f.agent.id}`)
      .send({ adapterConfig: { provider: "codex", model: "gpt-5.6-sol" }, ...consent });
    const prompt = await patch().expect(409);
    expect(prompt.body.details.savedSessionCount).toBe(2);
    const key = change === "new task" ? randomUUID() : saved[0]!.issueId;
    const sessionId = randomUUID();
    await createHeartbeatRunState(db).upsertTaskSession({ companyId: f.companyId, agentId: f.agent.id,
      adapterType: f.agent.adapterType, taskKey: key, sessionDisplayId: sessionId,
      sessionParamsJson: { sessionId }, lastRunId: null, lastError: null });
    const confirm = (savedSessionFingerprint?: string) => patch({ confirmResetConversations: true, savedSessionFingerprint });
    const stale = await confirm(prompt.body.details.savedSessionFingerprint).expect(409);
    expect(stale.body.details.savedSessionCount).toBe(change === "new task" ? 3 : 2);
    expect(stale.body.details.savedSessionFingerprint).toMatch(/^[a-f0-9]{64}$/);
    expect(stale.body.details.savedSessionFingerprint).not.toBe(prompt.body.details.savedSessionFingerprint);
    await confirm().expect(409);
    expect((await readAgent(f)).adapterConfig.provider).toBe("pi_rpc");
    const kept = await readSessionRows(f.agent.id, f.companyId);
    expect(kept).toHaveLength(stale.body.details.savedSessionCount);
    expect(kept.find(row => row.taskKey === key)?.sessionDisplayId).toBe(sessionId);
    await confirm(stale.body.details.savedSessionFingerprint).expect(200);
    expect(await readSessionRows(f.agent.id, f.companyId)).toHaveLength(0);
  });

  it("preserves the original trace across a resumed session write and an authorized reset", async () => {
    const f = await seedAgent({ sessionCount: 1 });
    const [saved] = await saveTaskSessions(f);
    const runId = saved!.row.lastRunId!;
    const traces = providerTraceStore(db);
    const capture = await traces.prepare({ runId, companyId: f.companyId, provider: "pi_rpc", requestedBy: f.userId });
    const frame = Buffer.from("Generated conversation fixture");
    const bytes = Buffer.from([
      { kind: "frame", debugChannel: "rust_native", debugSequence: 1, frameId: 1, byteLength: frame.length,
        rawBase64: frame.toString("base64"), digest: `sha256:${createHash("sha256").update(frame).digest("hex")}` },
      { kind: "trace_status", debugChannel: "rust_native", debugSequence: 2, acknowledgedDebugSequence: 1, status: "complete" },
      { kind: "trace_status", debugChannel: "typescript_runnerd_rehydration", debugSequence: 1, acknowledgedDebugSequence: 0, status: "complete" },
    ].map(entry => JSON.stringify(entry)).join("\n") + "\n");
    await appendFile(capture.path, bytes);
    expect((await traces.finalize(runId, f.companyId))?.status).toBe("complete");
    const path = `/api/agents/${f.agent.id}`;
    await request(f.app).patch(path).send({ adapterConfig: { model: MODEL_B } }).expect(200);
    const { prepared } = await nextRunSelection(f, saved!.issueId);
    expect(prepared.session.taskResumeSessionId).toBe(saved!.sessionId);
    const resumed = await prepared.runState.upsertTaskSession({ companyId: f.companyId, agentId: f.agent.id,
      adapterType: f.agent.adapterType, taskKey: saved!.issueId, lastRunId: prepared.run.id, lastError: null,
      sessionDisplayId: saved!.sessionId, sessionParamsJson: attachPaperclipSessionMetadataToSessionParams(
        { sessionId: saved!.sessionId }, prepared.session.configuredModel, prepared.session.sessionConfigMetadata) });
    expect(resumed).toMatchObject({ id: saved!.row.id, lastRunId: prepared.run.id });
    expect((await traces.download(runId, f.companyId))?.bytes.equals(bytes)).toBe(true);
    const change = { adapterType: "codex_local", adapterConfig: { model: "gpt-5.6-sol" } };
    const prompt = await request(f.app).patch(path).send(change).expect(409);
    await request(f.app).patch(path).send({ ...change, confirmResetConversations: true,
      savedSessionFingerprint: prompt.body.details.savedSessionFingerprint }).expect(200);
    expect(await readSessionRows(f.agent.id, f.companyId)).toHaveLength(0);
    expect((await traces.download(runId, f.companyId))?.bytes.equals(bytes)).toBe(true);
    expect(await traces.download(runId, randomUUID())).toBeNull();
  });

  it("control: an adapterType change without confirmation is refused with 409 and deletes nothing", async () => {
    const f = await seedAgent();
    const saved = await saveTaskSessions(f);

    const response = await request(f.app).patch(`/api/agents/${f.agent.id}`)
      .send({ adapterType: "codex_local", adapterConfig: { model: "gpt-5.6-sol" } });
    expect(response.status, JSON.stringify(response.body)).toBe(409);
    expect(response.body.code).toBe("agent_config_change_resets_conversations");
    expect(response.body.details).toMatchObject({ code: "agent_config_change_resets_conversations", savedSessionCount: 2 });
    expect((await readAgent(f)).adapterType).toBe("paperclip_runner");
    const rows = await readSessionRows(f.agent.id, f.companyId);
    expect(rows.map(row => row.id).sort()).toEqual(saved.map(entry => entry.row.id).sort());
  }, 120_000);

  it("asks before changing the ACP agent within a provider, but not when no session exists", async () => {
    const f = await seedAgent();
    const patch = (acpxAgent: string) => request(f.app).patch(`/api/agents/${f.agent.id}`)
      .send({ adapterType: "paperclip_runner", adapterConfig: { provider: "acpx", acpxAgent, model: "provider-model" } });
    const first = await patch("cursor");
    expect(first.status, JSON.stringify(first.body)).toBe(200);
    await db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: f.agent.id, adapterType: "paperclip_runner",
      taskKey: f.issues[0]!.id, sessionParamsJson: { sessionId: randomUUID() } });
    const response = await patch("claude");
    expect(response.status, JSON.stringify(response.body)).toBe(409);
    expect(response.body.details).toMatchObject({ code: "agent_config_change_resets_conversations", savedSessionCount: 1 });
    expect((await readAgent(f)).adapterConfig).toMatchObject({ acpxAgent: "cursor" });
  });

  it("keeps an explicit revision rollback outside the PATCH confirmation contract", async () => {
    const f = await seedAgent();
    const service = agentService(db);
    await service.update(f.agent.id, { title: "Saved configuration" }, { recordRevision: { source: "patch" } });
    const [revision] = await service.listConfigRevisions(f.agent.id);
    await service.update(f.agent.id, { adapterType: "process", adapterConfig: { command: "true" } });
    await db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: f.agent.id, adapterType: "process",
      taskKey: f.issues[0]!.id, sessionParamsJson: { sessionId: randomUUID() } });
    const restored = await service.rollbackConfigRevision(f.agent.id, revision!.id, { userId: f.userId });
    expect(restored?.adapterType).toBe("paperclip_runner");
    expect(await readSessionRows(f.agent.id, f.companyId)).toHaveLength(0);
  });

  it("still resets an explicitly managed agent to its declared adapter", async () => {
    const { companyId } = await seedCompanyWithBoardAccess(db, "Managed reset");
    const pluginId = randomUUID();
    const manifest: PaperclipPluginManifestV1 = {
      id: "paperclip.reset-check", apiVersion: 1, version: "0.1.0", displayName: "Reset check", description: "Test plugin",
      author: "Paperclip", categories: ["automation"], capabilities: ["agents.managed"], entrypoints: { worker: "./dist/worker.js" },
      agents: [{ agentKey: "writer", displayName: "Writer", role: "engineer", adapterType: "process", adapterConfig: { command: "true" } }],
    };
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "@paperclipai/reset-check",
      version: manifest.version, apiVersion: manifest.apiVersion, categories: manifest.categories, manifestJson: manifest,
      status: "ready", installOrder: 1 });
    const managed = pluginManagedAgentService(db, { pluginId, pluginKey: manifest.id, manifest });
    const { agentId } = await managed.reconcile("writer", companyId);
    await db.update(agents).set({ adapterType: "codex_local", adapterConfig: {} })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId!)));
    await db.insert(agentTaskSessions).values({ companyId, agentId: agentId!, adapterType: "codex_local",
      taskKey: randomUUID(), sessionParamsJson: { sessionId: randomUUID() } });
    expect((await managed.reset("writer", companyId)).agent?.adapterType).toBe("process");
    expect(await readSessionRows(agentId!, companyId)).toHaveLength(0);
  });

  it("control: a non-Paperclip-Runner model change behaves as today and keeps its session rows", async () => {
    const f = await seedAgent({ adapterType: "codex_local", sessionCount: 2 });
    const issueRows = f.issues;
    const seededSessions = await db.insert(agentTaskSessions).values(issueRows.map(issue => ({
      companyId: f.companyId, agentId: f.agent.id, adapterType: "codex_local", taskKey: issue.id,
      sessionParamsJson: { sessionId: randomUUID() }, sessionDisplayId: randomUUID(),
    }))).returning();

    const response = await request(f.app).patch(`/api/agents/${f.agent.id}`)
      .send({ adapterConfig: { model: "gpt-5.6-luna" } });
    expect(response.status, JSON.stringify(response.body)).toBe(200);
    expect((await readAgent(f)).adapterConfig).toMatchObject({ model: "gpt-5.6-luna" });
    const rows = await readSessionRows(f.agent.id, f.companyId);
    expect(rows.map(row => row.id).sort()).toEqual(seededSessions.map(row => row.id).sort());
  }, 120_000);
});
