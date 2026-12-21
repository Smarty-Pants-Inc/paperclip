// Fork integration test (real embedded Postgres, the real configuration and session preparation; the provider is never
// started). Changing a sandbox plugin's box size (`driverConfig.type`, small -> default) keeps a kept Pi conversation:
// it re-attaches through a new Runner, like a change of `from`. A non-Pi conversation still starts over, any other
// driverConfig key still starts a Pi conversation over, and a Pi session saved before the exclusion is still accepted
// while the box size is unchanged.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  agentTaskSessions,
  companies,
  createDb,
  environments,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { agentInstructionsService } from "../services/agent-instructions.js";
import { companySkillService } from "../services/company-skills.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import {
  attachPaperclipSessionMetadataToSessionParams,
  buildEffectiveRunSessionConfigMetadata,
} from "../services/heartbeat/workspaces.js";
import { ENVIRONMENT_CONFIG_KEYS_HASHED_BEFORE_POOL_EXCLUSION, sessionEnvironment } from "../services/heartbeat/session-fingerprint-inputs.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping environment box-size session continuity tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

const ISSUE_UPDATED_AT = new Date("2026-12-13T00:00:00Z");
const PLUGIN_KEY = "paperclip.box-size-provider";
const DRIVER_KEY = "tasks";
const SMALL_BOX = { type: "small", region: "us-east" };
const DEFAULT_BOX = { type: "default", region: "us-east" };

describePostgres("a sandbox plugin's box size in task session continuity (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("environment-box-size-session-");
    db = createDb(temporary.connectionString);
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  function environmentConfig(driverConfig: Record<string, unknown>) {
    return { pluginKey: PLUGIN_KEY, driverKey: DRIVER_KEY, driverConfig };
  }

  async function seed(adapterConfig: Record<string, unknown>, adapterType = "paperclip_runner") {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const environmentId = randomUUID();
    const sessionId = randomUUID();
    const environmentName = `Sandbox ${environmentId}`;
    await db.insert(companies).values({ id: companyId, name: environmentName, issuePrefix: `F${companyId.slice(0, 6)}` });
    await db.insert(environments).values({
      id: environmentId,
      name: environmentName,
      driver: "plugin",
      status: "active",
      config: environmentConfig(SMALL_BOX),
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Primary",
      adapterType,
      status: "idle",
      adapterConfig,
      defaultEnvironmentId: environmentId,
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Daily work",
      status: "in_progress",
      assigneeAgentId: agentId,
      issueNumber: 1,
    });
    return { companyId, agentId, issueId, environmentId, sessionId };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function setDriverConfig(f: Fixture, driverConfig: Record<string, unknown>) {
    await db.update(environments).set({
      config: environmentConfig(driverConfig),
      updatedAt: new Date(),
    }).where(eq(environments.id, f.environmentId));
  }

  /** The exact session configuration metadata input prepareHeartbeatSession builds for this fixture. */
  async function sessionMetadataInput(f: Fixture, agent: typeof agents.$inferSelect, environment: typeof environments.$inferSelect,
    configured: { runtimeConfig: Record<string, unknown>; agentIdentity?: { keyId: string } | undefined;
      secretManifest: Parameters<typeof buildEffectiveRunSessionConfigMetadata>[0]["secretManifest"]; runtimeSkillEntries: unknown }) {
    const runState = createHeartbeatRunState(db);
    const [latestAgentConfigRevision, managedInstructions] = await Promise.all([
      runState.getLatestAgentConfigRevision(agent.companyId, agent.id),
      agentInstructionsService(db).getManagedEntryFingerprint({ ...agent, adapterConfig: configured.runtimeConfig }),
    ]);
    const piSession = agent.adapterType === "paperclip_runner" && configured.runtimeConfig.provider === "pi_rpc";
    const piModelSelection = piSession && agent.adapterConfig.provider === "pi_rpc";
    return {
      retainPiModel: !piModelSelection,
      agentIdentityKeyId: configured.agentIdentity?.keyId,
      adapterType: agent.adapterType,
      effectiveAdapterConfig: configured.runtimeConfig,
      managedInstructions,
      managedAiHome: undefined,
      agentRuntimeConfig: agent.runtimeConfig,
      issueOverrides: null,
      workspaceConfig: {
        requestedMode: "shared_workspace",
        effectiveMode: "shared_workspace",
        issueConfigRevisionAt: ISSUE_UPDATED_AT.toISOString(),
        projectConfigRevisionAt: null,
        projectPolicy: null,
        issueSettings: null,
        reusableExecutionWorkspaceConfig: null,
        existingExecutionWorkspace: null,
      },
      environment: {
        selectionSource: "instance_default",
        selectedEnvironmentId: environment.id,
        selectedEnvironment: {
          id: environment.id,
          driver: environment.driver,
          config: environment.config,
          configRevisionAt: environment.updatedAt.toISOString(),
        },
        executionPolicy: null,
      },
      environmentEnv: environment.envVars ?? null,
      projectEnv: null,
      routineEnv: null,
      secretManifest: configured.secretManifest,
      runtimeSkills: configured.runtimeSkillEntries,
      agentConfigRevision: latestAgentConfigRevision
        ? {
            id: latestAgentConfigRevision.id,
            changedKeys: latestAgentConfigRevision.changedKeys,
            configRevisionAt: latestAgentConfigRevision.createdAt.toISOString(),
          }
        : null,
    };
  }

  /** One heartbeat's real configuration and session selection; the provider is never started. */
  async function prepareRun(f: Fixture) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [environment] = await db.select().from(environments).where(eq(environments.id, f.environmentId));
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: f.companyId,
      agentId: f.agentId,
      issueId: f.issueId,
      scopeKind: "issue",
      status: "running",
      contextSnapshot: { issueId: f.issueId, taskKey: f.issueId },
    }).returning();
    const runState = createHeartbeatRunState(db);
    const resolvedInstanceSettings = await instanceSettingsService(db).get();
    const configured = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!,
      agent: agent!,
      task: {
        issueId: f.issueId,
        context: { issueId: f.issueId },
        responsibleUserId: null,
        adoptingLiveRunner: false,
        acceptedPlanContinuationWake: false,
        acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: null,
        routineEnvContext: { routineId: null, env: null, responsibleUserId: null },
      },
      config: { sourceWorkspaceConfig: agent!.adapterConfig, aiBinding: undefined },
      policy: {
        trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} },
        useIsolatedTaskDirectory: false,
        explicitTaskDirectory: false,
        requestedExecutionWorkspaceMode: "shared_workspace",
      },
      environment: {
        selectedEnvironmentId: environment!.id,
        selectedEnvironmentForConfig: environment!,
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
        finalizeAiConnectionBusyDeferral: async () => { throw new Error("no shared AI connection is bound in this fixture"); },
      },
      onFailureSecretsResolved: () => {},
      onManagedAiRuntimeAcquired: () => {},
      onIdentityRedactorPrepared: () => {},
    } as Parameters<typeof prepareHeartbeatExecutionConfiguration>[1]);
    if (!configured.prepared) throw new Error("configuration did not finish");
    const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const session = await prepareHeartbeatSession(db, {
      run: run!,
      agent: agent!,
      task: {
        context: { issueId: f.issueId },
        issueRef: { id: f.issueId },
        issueContext: { updatedAt: ISSUE_UPDATED_AT },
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
        sessionCodec: getAdapterSessionCodec(agent!.adapterType),
      },
      config: {
        runtimeConfig: configured.runtimeConfig,
        agentIdentity: configured.agentIdentity,
        issueAssigneeOverrides: null,
        originalAiIssueOverrides: null,
        managedAiRuntime: undefined,
        aiBinding: undefined,
        requestedAiBinding: undefined,
        secretManifest: configured.secretManifest,
        runtimeSkillEntries: configured.runtimeSkillEntries,
        routineEnvContext: { env: null },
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
        selectedEnvironmentId: environment!.id,
        selectedEnvironmentForConfig: environment!,
      },
      getLatestAgentConfigRevision: runState.getLatestAgentConfigRevision,
    } as unknown as Parameters<typeof prepareHeartbeatSession>[1]);
    return { run: run!, agent: agent!, environment: environment!, configured, session };
  }

  /** Save the task session exactly as the run writer does. */
  async function saveSession(f: Fixture, prepared: Awaited<ReturnType<typeof prepareRun>>, metadata = prepared.session.sessionConfigMetadata) {
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, prepared.run.id));
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams(
      { sessionId: f.sessionId },
      prepared.session.configuredModel,
      metadata,
    );
    await createHeartbeatRunState(db).upsertTaskSession({
      companyId: f.companyId,
      agentId: f.agentId,
      adapterType: prepared.agent.adapterType,
      taskKey: f.issueId,
      sessionParamsJson,
      sessionDisplayId: f.sessionId,
      lastRunId: prepared.run.id,
      lastError: null,
    });
  }

  it("keeps a Pi session when the environment's driverConfig.type changes (small -> default)", async () => {
    const f = await seed({ provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" });
    const saved = await prepareRun(f);
    await saveSession(f, saved);
    await setDriverConfig(f, DEFAULT_BOX);

    const next = await prepareRun(f);

    expect(next.environment.config).toMatchObject({ driverConfig: { type: "default" } });
    expect(next.session.resetTaskSession).toBe(false);
    expect(next.session.sessionConfigFreshness.reasons).toEqual([]);
    expect(next.session.sessionResetReasons).toEqual([]);
    expect(next.session.taskResumeSessionId).toBe(f.sessionId);
    expect(next.session.taskSessionForRun).not.toBeNull();
  });

  it("starts over a non-Pi session when driverConfig.type changes", async () => {
    const f = await seed({ provider: "codex", model: "test-model" });
    const first = await prepareRun(f);
    expect(first.configured.runtimeConfig.provider).toBe("codex");
    await saveSession(f, first);
    await setDriverConfig(f, DEFAULT_BOX);

    const next = await prepareRun(f);

    expect(next.session.resetTaskSession).toBe(true);
    expect(next.session.sessionConfigFreshness.reasons).toEqual(["effective run configuration changed: environment"]);
    expect(next.session.sessionResetReasons).toContain("effective run configuration changed: environment");
    expect(next.session.sessionResetReason).toContain("environment");
    expect(next.session.taskResumeSessionId).toBeNull();
  });

  it("starts over a Pi session when another driverConfig key changes", async () => {
    const f = await seed({ provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" });
    const saved = await prepareRun(f);
    await saveSession(f, saved);
    await setDriverConfig(f, { ...SMALL_BOX, region: "eu-west" });

    const next = await prepareRun(f);

    expect(next.session.resetTaskSession).toBe(true);
    expect(next.session.sessionConfigFreshness.reasons).toEqual(["effective run configuration changed: environment"]);
    expect(next.session.sessionResetReasons).toContain("effective run configuration changed: environment");
    expect(next.session.taskResumeSessionId).toBeNull();
  });

  it("keeps a pre-exclusion-shaped Pi session when driverConfig.type is unchanged", async () => {
    const f = await seed({ provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" });
    const first = await prepareRun(f);
    const baseInput = await sessionMetadataInput(f, first.agent, first.environment, first.configured);
    const currentMetadata = await buildEffectiveRunSessionConfigMetadata(baseInput);
    expect(currentMetadata.fingerprint).toBe(first.session.sessionConfigMetadata.fingerprint);
    // The code's own legacy candidate: the same inputs with the pre-exclusion environment keys put back.
    const legacyMetadata = await buildEffectiveRunSessionConfigMetadata({
      ...baseInput,
      retainEnvironmentConfigKeys: ENVIRONMENT_CONFIG_KEYS_HASHED_BEFORE_POOL_EXCLUSION,
    });
    expect(legacyMetadata.fingerprint).not.toBe(currentMetadata.fingerprint);
    expect(sessionEnvironment(baseInput.environment, { piReattach: true })).not.toEqual(baseInput.environment);
    await saveSession(f, first, legacyMetadata);

    const next = await prepareRun(f);

    expect(next.session.resetTaskSession).toBe(false);
    expect(next.session.sessionConfigFreshness.reasons).toEqual([]);
    expect(next.session.sessionResetReasons).toEqual([]);
    expect(next.session.taskResumeSessionId).toBe(f.sessionId);
  });

  it("starts over a pre-exclusion-shaped Pi session when driverConfig.type changes", async () => {
    const f = await seed({ provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" });
    const first = await prepareRun(f);
    const baseInput = await sessionMetadataInput(f, first.agent, first.environment, first.configured);
    const legacyMetadata = await buildEffectiveRunSessionConfigMetadata({
      ...baseInput,
      retainEnvironmentConfigKeys: ENVIRONMENT_CONFIG_KEYS_HASHED_BEFORE_POOL_EXCLUSION,
    });
    await saveSession(f, first, legacyMetadata);
    await setDriverConfig(f, DEFAULT_BOX);

    const next = await prepareRun(f);

    expect(next.session.resetTaskSession).toBe(true);
    expect(next.session.sessionConfigFreshness.reasons).toEqual(["effective run configuration changed: environment"]);
    expect(next.session.sessionResetReasons).toContain("effective run configuration changed: environment");
    expect(next.session.sessionResetReason).toContain("environment");
    expect(next.session.taskResumeSessionId).toBeNull();
  });
});
