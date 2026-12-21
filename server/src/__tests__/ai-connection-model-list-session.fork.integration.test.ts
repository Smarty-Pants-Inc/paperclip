// Integration test (real embedded Postgres, real configuration and session preparation; the provider is never
// started). Two native Pi agents share one routed AI connection and each holds a saved task session. Editing only
// the connection's stored model list must keep both saved sessions. Rotating the connection's credential, or
// moving its grant, must still start them over. A session saved before the model list left the fingerprint
// (the previous composition, which hashed it) resumes once and is saved again under the new one.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agentTaskSessions,
  agents,
  authUsers,
  companies,
  companyMemberships,
  companySecrets,
  connectionGrants,
  createDb,
  heartbeatRuns,
  issues,
  toolConnections,
} from "@paperclipai/db";
import { agentInstructionsService } from "../services/agent-instructions.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { companySkillService } from "../services/company-skills.js";
import { environmentService } from "../services/environments.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { prepareHeartbeatSession, resolveHeartbeatAdapterSession } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { managedAiHomeEnvironment, managedAiSessionFingerprintConfig } from "@paperclipai/adapter-utils/managed-ai-runtime-env";
import { attachPaperclipSessionMetadataToSessionParams, buildEffectiveRunSessionConfigMetadata } from "../services/heartbeat/workspaces.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { removeNativeHarnessBackup } from "../services/native-runtime/native-harness-backup-cleanup.js";
import { secretService } from "../services/secrets.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping AI connection model list session tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

type Runtime = Awaited<ReturnType<typeof import("../services/ai-connection-runtime.js").prepareManagedAiRuntime>>;

describePostgres("an AI connection's stored model list and saved Pi sessions", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;
  const oldInstanceId = process.env.PAPERCLIP_INSTANCE_ID;
  const runtimes: Runtime[] = [];

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("ai-connection-model-list-session-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-ai-connection-model-list-session-"));
    process.env.PAPERCLIP_HOME = home;
    process.env.PAPERCLIP_INSTANCE_ID = "ai-connection-model-list-session";
  }, 60_000);

  afterEach(async () => {
    for (const runtime of runtimes.splice(0)) await runtime.cleanup();
  });

  afterAll(async () => {
    for (const runtime of runtimes.splice(0)) await runtime.cleanup();
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (oldInstanceId === undefined) delete process.env.PAPERCLIP_INSTANCE_ID; else process.env.PAPERCLIP_INSTANCE_ID = oldInstanceId;
    if (home) {
      await removeNativeHarnessBackup(home);
      await rm(home, { recursive: true, force: true });
    }
  });

  const piConfig = {
    provider: "pi_rpc",
    model: "openrouter/openai/base-model",
    piRpcThinkingLevel: "medium",
  };
  const baseRouting = {
    kind: "openrouter" as const,
    protocol: "chat" as const,
    auth: "bearer" as const,
    models: [{ id: "openai/base-model" }],
  };
  const cloneRouting = (routing = baseRouting) => ({ ...routing, models: routing.models.map(model => ({ ...model })) });

  async function seed() {
    const companyId = randomUUID();
    const ownerId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "AI connection model list fixture",
      issuePrefix: `ML${companyId.slice(0, 6)}`,
    });
    await db.insert(authUsers).values({
      id: ownerId,
      name: "Model list owner",
      email: `${ownerId}@example.test`,
      emailVerified: true,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalId: ownerId,
      principalType: "user",
      status: "active",
      membershipRole: "owner",
    });
    const connection = await aiConnectionService(db).save(companyId, ownerId, {
      provider: "openrouter",
      method: "api_key",
      ownership: "shared",
      name: "Shared routed account",
      apiKey: "fixture-shared-key",
      agentIds: [],
      allAgents: true,
      routing: cloneRouting(),
    }, "fixture-shared-key");

    const makeAgent = async (index: number) => {
      const agentId = randomUUID();
      const issueId = randomUUID();
      await db.insert(agents).values({
        id: agentId,
        companyId,
        name: `Pi agent ${index}`,
        adapterType: "paperclip_runner",
        status: "idle",
        adapterConfig: piConfig,
        runtimeConfig: {
          aiConnection: {
            mode: "shared",
            provider: "openrouter",
            method: "api_key",
            connectionId: connection.connectionId,
            grantId: connection.grantId,
          },
          heartbeat: { enabled: false },
        },
      });
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      const bundle = await agentInstructionsService(db).materializeManagedBundle(agent!, {
        "AGENTS.md": "# Instructions\nShared instructions.\n",
      }, { entryFile: "AGENTS.md", replaceExisting: true });
      await db.update(agents).set({ adapterConfig: { ...bundle.adapterConfig, ...piConfig } }).where(eq(agents.id, agentId));
      await db.insert(issues).values({
        id: issueId,
        companyId,
        title: `Task ${index}`,
        status: "in_progress",
        assigneeAgentId: agentId,
        issueNumber: index,
      });
      return { agentId, issueId, sessionId: randomUUID() };
    };

    const first = await makeAgent(1);
    const second = await makeAgent(2);
    return { companyId, ownerId, connection, agents: [first, second], binding: {
      mode: "shared" as const,
      provider: "openrouter" as const,
      method: "api_key" as const,
      ...connection,
    } };
  }

  type Fixture = Awaited<ReturnType<typeof seed>>;
  type Binding = Awaited<ReturnType<typeof seed>>["binding"];

  /** One heartbeat's real configuration and session selection; the provider is never started. */
  async function prepareRun(f: Fixture, target: Fixture["agents"][number], binding: Binding = f.binding) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, target.agentId));
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: f.companyId,
      agentId: target.agentId,
      issueId: target.issueId,
      scopeKind: "issue",
      status: "running",
      responsibleUserId: f.ownerId,
      contextSnapshot: { issueId: target.issueId, taskKey: target.issueId },
    }).returning();
    const runState = createHeartbeatRunState(db);
    const environment = await environmentService(db).ensureLocalEnvironment();
    const resolvedInstanceSettings = await instanceSettingsService(db).get();
    let managedAiRuntime: Runtime | undefined;
    const configured = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!,
      agent: agent!,
      task: {
        issueId: target.issueId,
        context: { issueId: target.issueId },
        responsibleUserId: f.ownerId,
        adoptingLiveRunner: false,
        acceptedPlanContinuationWake: false,
        acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: null,
        routineEnvContext: { routineId: null, env: null, responsibleUserId: null },
      },
      config: { sourceWorkspaceConfig: agent!.adapterConfig, aiBinding: binding },
      policy: {
        trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} },
        useIsolatedTaskDirectory: false,
        explicitTaskDirectory: false,
        requestedExecutionWorkspaceMode: "shared_workspace",
      },
      environment: {
        selectedEnvironmentId: environment.id,
        selectedEnvironmentForConfig: environment,
        environmentSelectionSnapshot: null,
        resolvedInstanceSettings,
        persistedNativeExecutionInput: null,
      },
      services: {
        secretsSvc: secretService(db),
        companySkills: companySkillService(db),
        appendRunEvent: async (runRow: { companyId: string; id: string; agentId: string }, event: object) => {
          await appendHeartbeatRunEvent(db, { companyId: runRow.companyId, runId: runRow.id, agentId: runRow.agentId, ...event } as never);
        },
        finalizeAiConnectionBusyDeferral: async () => { throw new Error("no AI connection busy deferral in this fixture"); },
      },
      onFailureSecretsResolved: () => {},
      onManagedAiRuntimeAcquired: runtime => {
        managedAiRuntime = runtime;
        runtimes.push(runtime);
      },
      onIdentityRedactorPrepared: () => {},
    } as Parameters<typeof prepareHeartbeatExecutionConfiguration>[1]);
    if (!configured.prepared) throw new Error("configuration did not finish");
    if (!managedAiRuntime) throw new Error("managed AI runtime was not prepared");
    const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, target.agentId));
    const taskContext: Record<string, unknown> = { issueId: target.issueId, taskKey: target.issueId };
    const session = await prepareHeartbeatSession(db, {
      run: run!,
      agent: agent!,
      task: {
        context: taskContext,
        issueRef: { id: target.issueId },
        issueContext: { updatedAt: new Date("2026-12-13T00:00:00Z") },
        taskProjectContext: null,
        workspaceProjectContext: null,
        wakeCommentId: null,
        acceptedPlanContinuationWake: false,
        acceptedPlanWakeRoutingDecision: null,
      },
      session: {
        taskSession: taskSession ?? null,
        taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
        explicitResumeSessionParams: null,
        explicitResumeSessionDisplayId: null,
        sessionCodec: getAdapterSessionCodec("paperclip_runner"),
      },
      config: {
        runtimeConfig: configured.runtimeConfig,
        agentIdentity: configured.agentIdentity,
        issueAssigneeOverrides: null,
        originalAiIssueOverrides: null,
        managedAiRuntime,
        responsibleUserId: f.ownerId,
        aiBinding: binding,
        requestedAiBinding: binding,
        secretManifest: configured.secretManifest,
        runtimeSkillEntries: configured.runtimeSkillEntries,
        routineEnvContext: { env: null },
        connectionInstructionOmissions: configured.connectionInstructionOmissions,
      },
      workspace: {
        requestedExecutionWorkspaceMode: "shared_workspace",
        effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null,
        issueExecutionWorkspaceSettings: null,
        executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null,
        reusableExistingExecutionWorkspace: null,
      },
      environment: {
        environmentResolution: { source: "instance_default" },
        selectedEnvironmentId: environment.id,
        selectedEnvironmentForConfig: environment,
      },
      getLatestAgentConfigRevision: runState.getLatestAgentConfigRevision,
    } as unknown as Parameters<typeof prepareHeartbeatSession>[1]);
    await resolveHeartbeatAdapterSession({
      agent: agent!,
      task: { context: taskContext, taskKey: target.issueId, issueId: target.issueId, continuationSummary: null, executionContinuation: null },
      session: {
        runtime: { sessionId: null },
        taskSession: taskSession ?? null,
        sessionCodec: getAdapterSessionCodec("paperclip_runner"),
        explicitResumeSessionDisplayId: null,
        runtimeSessionParams: null,
        managedAiRuntime,
        prepared: session,
      },
      workspace: {
        latestWorkspaceConfigMetadata: { version: 1, categories: [], fingerprint: null },
        workspaceConfigFreshness: { action: "none", changedCategories: [], reasons: [], storedFingerprintPresent: false, storedFingerprint: null, inferredFingerprint: null, nextFingerprint: null },
        reusedExecutionWorkspace: null,
        resolvedWorkspaceReusePolicy: { shouldRefreshWorkspaceConfigSnapshot: false },
        persistedExecutionWorkspace: null,
        runtimeWorkspaceWarnings: [],
        requestedShouldReuseExisting: false,
        workspaceReuseRequest: { requestedExecutionWorkspaceId: null },
      },
      evaluateSessionCompaction: runState.evaluateSessionCompaction,
    } as never);
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run!.id));
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams(
      { sessionId: target.sessionId },
      session.configuredModel,
      session.sessionConfigMetadata,
    );
    await runState.upsertTaskSession({
      companyId: f.companyId,
      agentId: target.agentId,
      adapterType: "paperclip_runner",
      taskKey: target.issueId,
      sessionParamsJson,
      sessionDisplayId: target.sessionId,
      lastRunId: run!.id,
      lastError: null,
    });
    return { run: run!, session };
  }

  async function saveKeptSessions(f: Fixture, target = f.agents) {
    for (const agent of target) await prepareRun(f, agent);
    for (const agent of target) {
      const kept = await prepareRun(f, agent);
      expect(kept.session.resetTaskSession, String(kept.session.sessionResetReason)).toBe(false);
      expect(kept.session.taskSessionForRun).not.toBeNull();
      expect(kept.session.taskResumeSessionId).toBe(agent.sessionId);
    }
  }

  async function storedRouting(connectionId: string, grantId: string) {
    const [row] = await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId));
    const config = row!.config as Record<string, unknown>;
    const ai = config.ai as { routing: typeof baseRouting };
    return { row: row!, config, ai, routing: ai.routing, grantId };
  }

  it("adding one model to the connection's stored list keeps both Pi agents' saved task sessions", async () => {
    const f = await seed();
    await saveKeptSessions(f);

    const before = await storedRouting(f.connection.connectionId, f.connection.grantId);
    const [secretBefore] = await db.select().from(companySecrets).where(eq(companySecrets.companyId, f.companyId));
    const [grantBefore] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, f.connection.grantId));
    expect(secretBefore?.aiSessionEpoch).toBe(0);
    const addedModel = { id: "openai/newly-offered-model" };
    const nextConfig = {
      ...before.config,
      ai: {
        ...before.ai,
        routing: {
          ...before.routing,
          models: [...before.routing.models, addedModel],
        },
      },
    };
    await db.update(toolConnections).set({ config: nextConfig, updatedAt: new Date() })
      .where(eq(toolConnections.id, f.connection.connectionId));

    const [secretAfter] = await db.select().from(companySecrets).where(eq(companySecrets.companyId, f.companyId));
    const [grantAfter] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, f.connection.grantId));
    expect(secretAfter?.aiSessionEpoch).toBe(0);
    expect(grantAfter?.updatedAt).toEqual(grantBefore?.updatedAt);
    const after = await storedRouting(f.connection.connectionId, f.connection.grantId);
    expect(after.routing.models).toEqual([...before.routing.models, addedModel]);
    expect(after.routing.kind).toBe(before.routing.kind);
    expect(after.routing.protocol).toBe(before.routing.protocol);
    expect(after.routing.auth).toBe(before.routing.auth);

    const nextRuns = [];
    for (const agent of f.agents) {
      const next = await prepareRun(f, agent);
      nextRuns.push({ agent, next });
    }
    expect(nextRuns.map(({ next }) => ({
      reset: next.session.resetTaskSession,
      reason: next.session.sessionResetReason,
    }))).toEqual([
      { reset: false, reason: null },
      { reset: false, reason: null },
    ]);
    expect(nextRuns.map(({ next }) => next.session.taskSessionForRun != null)).toEqual([true, true]);
    expect(nextRuns.map(({ next }) => next.session.taskResumeSessionId)).toEqual(f.agents.map(agent => agent.sessionId));
    expect(nextRuns.map(({ next }) => next.session.sessionConfigFreshness.changedCategories)).toEqual([[], []]);
  }, 180_000);

  it("control: rotating the connection's secret still starts its saved session over", async () => {
    const f = await seed();
    const [agent] = f.agents;
    await saveKeptSessions(f, [agent!]);
    const before = await storedRouting(f.connection.connectionId, f.connection.grantId);
    const [secretBefore] = await db.select().from(companySecrets).where(eq(companySecrets.companyId, f.companyId));
    expect(secretBefore?.aiSessionEpoch).toBe(0);

    await aiConnectionService(db).save(f.companyId, f.ownerId, {
      provider: "openrouter",
      method: "api_key",
      ownership: "shared",
      name: "Shared routed account",
      connectionId: f.connection.connectionId,
      apiKey: "fixture-rotated-key",
      agentIds: [],
      allAgents: true,
      routing: { ...before.routing, models: before.routing.models.map(model => ({ ...model })) },
    }, "fixture-rotated-key");
    const [secretAfter] = await db.select().from(companySecrets).where(eq(companySecrets.companyId, f.companyId));
    expect(secretAfter?.aiSessionEpoch).not.toBe(0);

    const next = await prepareRun(f, agent!, f.binding);
    expect(next.session.resetTaskSession).toBe(true);
    expect(next.session.sessionResetReason).not.toBeNull();
  }, 180_000);

  it("control: moving the same settings to another grant still starts its saved session over", async () => {
    const f = await seed();
    const [agent] = f.agents;
    await saveKeptSessions(f, [agent!]);
    const before = await storedRouting(f.connection.connectionId, f.connection.grantId);

    const second = await aiConnectionService(db).save(f.companyId, f.ownerId, {
      provider: "openrouter",
      method: "api_key",
      ownership: "shared",
      name: "Shared routed account, second grant",
      apiKey: "fixture-shared-key",
      agentIds: [],
      allAgents: true,
      routing: { ...before.routing, models: before.routing.models.map(model => ({ ...model })) },
    }, "fixture-shared-key");
    expect(second.grantId).not.toBe(f.connection.grantId);
    const [storedAgent] = await db.select().from(agents).where(eq(agents.id, agent!.agentId));
    const oldRuntimeConfig = storedAgent!.runtimeConfig as Record<string, unknown>;
    await db.update(agents).set({
      runtimeConfig: {
        ...oldRuntimeConfig,
        aiConnection: {
          ...(oldRuntimeConfig.aiConnection as Record<string, unknown>),
          connectionId: second.connectionId,
          grantId: second.grantId,
        },
      },
    }).where(eq(agents.id, agent!.agentId));
    const nextBinding: Binding = {
      mode: "shared",
      provider: "openrouter",
      method: "api_key",
      ...second,
    };

    const next = await prepareRun(f, agent!, nextBinding);
    expect(next.session.resetTaskSession).toBe(true);
    expect(next.session.sessionResetReason).not.toBeNull();
  }, 180_000);

  /** The previous composition (fix-line 4733e2b8), frozen: it hashed managedAiRouting with its models list. */
  function previousFingerprintConfig(config: Record<string, unknown>, managedHome: string | undefined): Record<string, unknown> {
    if (!managedHome) return config;
    const env = { ...(config.env as Record<string, unknown> | undefined) };
    const stable = managedAiHomeEnvironment("<managed-ai-home>");
    for (const [key, value] of Object.entries(managedAiHomeEnvironment(managedHome))) {
      if (env[key] === value) env[key] = stable[key];
    }
    if (env.GEMINI_HOME === path.join(managedHome, "provider")) env.GEMINI_HOME = path.join("<managed-ai-home>", "provider");
    const managed = config.managedAiConnection as Record<string, unknown> | undefined;
    if (managed?.sessionIdentity) {
      for (const key of [
        "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN",
        "OPENAI_API_KEY", "CODEX_API_KEY", "OPENROUTER_API_KEY", "XAI_API_KEY",
        "GROK_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY",
        "OPENCODE_AUTH_JSON", "OPENCODE_CONFIG_CONTENT",
      ]) {
        if (env[key]) env[key] = "<managed-ai-credential>";
      }
    }
    return {
      ...config,
      env,
      ...(managed?.sessionIdentity ? { managedAiConnection: { ...managed, identity: managed.sessionIdentity } } : {}),
    };
  }

  it("upgrade: a session saved under the previous fingerprint (model list hashed) resumes once, then is saved under the new one", async () => {
    const f = await seed();
    const [agent] = f.agents;
    await saveKeptSessions(f, [agent!]);
    const current = await prepareRun(f, agent!);
    const input = current.session.sessionConfigMetadataInput;
    const routing = input.effectiveAdapterConfig.managedAiRouting as Record<string, unknown> | undefined;
    expect(routing?.models, "the run's routing carries the stored model list").toEqual(baseRouting.models);

    // The compatibility candidate hashes exactly what the previous composition hashed.
    expect(managedAiSessionFingerprintConfig(input.effectiveAdapterConfig, input.managedAiHome, { retainRoutingModels: true }))
      .toEqual(previousFingerprintConfig(input.effectiveAdapterConfig, input.managedAiHome));
    const previous = await buildEffectiveRunSessionConfigMetadata({ ...input, retainManagedAiRoutingModels: true });
    expect(previous.fingerprint).not.toBe(current.session.sessionConfigMetadata.fingerprint);

    // Save the task session as the previous build did.
    const [row] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, agent!.agentId));
    await db.update(agentTaskSessions).set({
      sessionParamsJson: attachPaperclipSessionMetadataToSessionParams(
        row!.sessionParamsJson as Record<string, unknown>, current.session.configuredModel, previous),
    }).where(eq(agentTaskSessions.id, row!.id));

    const upgraded = await prepareRun(f, agent!);
    expect(upgraded.session.resetTaskSession, String(upgraded.session.sessionResetReason)).toBe(false);
    expect(upgraded.session.taskResumeSessionId).toBe(agent!.sessionId);

    const [resaved] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, agent!.agentId));
    const savedParams = resaved!.sessionParamsJson as Record<string, unknown>;
    expect(Object.values(savedParams)).toContain(upgraded.session.sessionConfigMetadata.fingerprint);
    expect(Object.values(savedParams)).not.toContain(previous.fingerprint);

    const after = await prepareRun(f, agent!);
    expect(after.session.resetTaskSession).toBe(false);
    expect(after.session.taskResumeSessionId).toBe(agent!.sessionId);
  }, 180_000);
});
