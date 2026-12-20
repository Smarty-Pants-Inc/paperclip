// Fork integration test (real embedded Postgres, the real execution configuration and session preparation; the provider
// is never started). A saved Pi task session is kept when the environment changes only a key that re-attaches its
// Runner (including the pack 'from' and the lifecycle/pool keys), while a non-Pi agent starts fresh on the same change,
// a move to another selected environment starts fresh for both, and an older saved Pi session that still hashes 'from'
// starts fresh when 'from' changes.
import { randomUUID } from "node:crypto";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentTaskSessions, companies, createDb, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { agentInstructionsService } from "../services/agent-instructions.js";
import { companySkillService } from "../services/company-skills.js";
import { environmentService } from "../services/environments.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { appendHeartbeatRunEvent } from "../services/heartbeat-run-events.js";
import { attachPaperclipSessionMetadataToSessionParams, buildEffectiveRunSessionConfigMetadata } from "../services/heartbeat/workspaces.js";
import { removeNativeHarnessBackup } from "../services/native-runtime/native-harness-backup-cleanup.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping environment re-attach session tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

const PI_CONFIG = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };
const NON_PI_CONFIG = { provider: "codex", model: "gpt-5.6-sol" };

/** Environment config that differs only in the keys that decide how a Pi session re-attaches its Runner. */
const BASE_ENVIRONMENT_CONFIG: Record<string, unknown> = {
  pluginKey: "plugin-a",
  driverKey: "tasks",
  driverConfig: { image: "image-a" },
  runnerLifecycleMode: "warm",
  runnerIdleTimeoutMs: 60_000,
  reuseLease: false,
  from: "pack-a",
};

const REATTACH_CHANGES: Array<[string, unknown]> = [
  ["from", "pack-b"],
  ["runnerLifecycleMode", "per_turn"],
  ["runnerIdleTimeoutMs", 300_000],
  ["reuseLease", true],
];

describePostgres("the environment re-attach guards for a saved task session (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("environment-reattach-session-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-environment-reattach-session-"));
    process.env.PAPERCLIP_HOME = home;
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await removeNativeHarnessBackup(home);
  });

  interface Fixture {
    companyId: string;
    agentId: string;
    issueId: string;
    sessionId: string;
  }

  async function seed(adapterConfig: Record<string, unknown> = PI_CONFIG): Promise<Fixture> {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Environment re-attach fixture", issuePrefix: `E${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Primary", adapterType: "paperclip_runner", status: "idle",
      adapterConfig });
    await db.insert(issues).values({ id: issueId, companyId, title: "Daily work", status: "in_progress", assigneeAgentId: agentId, issueNumber: 1 });
    // A real native session id: the kept session resumes only when the id names a native session.
    return { companyId, agentId, issueId, sessionId: randomUUID() };
  }

  async function setLocalEnvironmentConfig(config: Record<string, unknown>) {
    const local = await environmentService(db).ensureLocalEnvironment();
    const updated = await environmentService(db).update(local.id, { config });
    if (!updated) throw new Error("local environment was not updated");
    return updated;
  }

  /** One heartbeat's real configuration and session selection; the provider is never started. */
  async function prepareRun(f: Fixture, environmentId?: string) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    if (!agent) throw new Error("agent missing");
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId: f.issueId, taskKey: f.issueId } }).returning();
    const runState = createHeartbeatRunState(db);
    const environment = environmentId
      ? await environmentService(db).getById(environmentId)
      : await environmentService(db).ensureLocalEnvironment();
    if (!environment) throw new Error("selected environment missing");
    const resolvedInstanceSettings = await instanceSettingsService(db).get();
    const configured = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!, agent: agent!,
      task: { issueId: f.issueId, context: { issueId: f.issueId }, responsibleUserId: null, adoptingLiveRunner: false,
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
    const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const session = await prepareHeartbeatSession(db, {
      run: run!, agent: agent!,
      task: { context: { issueId: f.issueId }, issueRef: { id: f.issueId }, issueContext: { updatedAt: new Date("2026-12-13T00:00:00Z") },
        taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession: taskSession ?? null, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
        explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec("paperclip_runner") },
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
    // Settle the run, then save it as the run writer does: the task session keeps this run's fingerprint.
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run!.id));
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId: f.sessionId },
      session.configuredModel, session.sessionConfigMetadata);
    await runState.upsertTaskSession({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
      sessionParamsJson, sessionDisplayId: f.sessionId, lastRunId: run!.id, lastError: null });
    return { run: run!, agent: agent!, configured, session, environment };
  }

  /** Rewrite the saved task session row to the fingerprint an older build saved, when 'from' was still hashed for Pi. */
  async function saveLegacySessionRetainingFrom(f: Fixture, prepared: Awaited<ReturnType<typeof prepareRun>>) {
    const runState = createHeartbeatRunState(db);
    const latestAgentConfigRevision = await runState.getLatestAgentConfigRevision(f.companyId, f.agentId);
    const managedInstructions = await agentInstructionsService(db).getManagedEntryFingerprint({
      ...prepared.agent, adapterConfig: prepared.configured.runtimeConfig });
    const selectedEnvironment = prepared.environment;
    const metadata = await buildEffectiveRunSessionConfigMetadata({
      agentIdentityKeyId: prepared.configured.agentIdentity?.keyId,
      adapterType: prepared.agent.adapterType,
      effectiveAdapterConfig: prepared.configured.runtimeConfig,
      managedInstructions,
      managedAiHome: undefined,
      agentRuntimeConfig: prepared.agent.runtimeConfig,
      issueOverrides: null,
      workspaceConfig: {
        requestedMode: "shared_workspace",
        effectiveMode: "shared_workspace",
        issueConfigRevisionAt: new Date("2026-12-13T00:00:00Z").toISOString(),
        projectConfigRevisionAt: null,
        projectPolicy: null,
        issueSettings: null,
        reusableExecutionWorkspaceConfig: null,
        existingExecutionWorkspace: null,
      },
      environment: {
        selectionSource: "instance_default",
        selectedEnvironmentId: selectedEnvironment.id,
        selectedEnvironment: {
          id: selectedEnvironment.id,
          driver: selectedEnvironment.driver,
          config: selectedEnvironment.config,
          configRevisionAt: selectedEnvironment.updatedAt instanceof Date
            ? selectedEnvironment.updatedAt.toISOString()
            : (selectedEnvironment.updatedAt ?? null),
        },
        executionPolicy: null,
      },
      environmentEnv: selectedEnvironment.envVars ?? null,
      projectEnv: null,
      routineEnv: null,
      secretManifest: prepared.configured.secretManifest,
      runtimeSkills: prepared.configured.runtimeSkillEntries,
      agentConfigRevision: latestAgentConfigRevision
        ? { id: latestAgentConfigRevision.id, changedKeys: latestAgentConfigRevision.changedKeys,
            configRevisionAt: latestAgentConfigRevision.createdAt.toISOString() }
        : null,
      retainPiModel: false,
      retainEnvironmentConfigKeys: ["from"],
    } as Parameters<typeof buildEffectiveRunSessionConfigMetadata>[0]);
    const sessionParamsJson = attachPaperclipSessionMetadataToSessionParams({ sessionId: f.sessionId },
      prepared.session.configuredModel, metadata);
    await runState.upsertTaskSession({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner", taskKey: f.issueId,
      sessionParamsJson, sessionDisplayId: f.sessionId, lastRunId: prepared.run.id, lastError: null });
  }

  function expectKept(session: Awaited<ReturnType<typeof prepareRun>>["session"], sessionId: string) {
    expect(session.resetTaskSession, String(session.sessionResetReason)).toBe(false);
    expect(session.sessionResetReason).toBeNull();
    expect(session.taskResumeSessionId).toBe(sessionId);
    expect(session.taskSessionForRun).not.toBeNull();
  }

  function expectSaved(session: Awaited<ReturnType<typeof prepareRun>>["session"]) {
    expect(session.resetTaskSession, String(session.sessionResetReason)).toBe(false);
    expect(session.sessionResetReason).toBeNull();
  }

  function expectFresh(session: Awaited<ReturnType<typeof prepareRun>>["session"]) {
    expect(session.resetTaskSession).toBe(true);
    expect(session.sessionResetReason).toContain("environment");
    expect(session.taskResumeSessionId).toBeNull();
    expect(session.taskSessionForRun).toBeNull();
  }

  it.each(REATTACH_CHANGES)("a Pi task session keeps its conversation when the re-attach key %s changes", async (key, value) => {
    const f = await seed(PI_CONFIG);
    await setLocalEnvironmentConfig(BASE_ENVIRONMENT_CONFIG);
    const saved = await prepareRun(f);
    expectSaved(saved.session);

    await setLocalEnvironmentConfig({ ...BASE_ENVIRONMENT_CONFIG, [key]: value });
    const next = await prepareRun(f);
    expectKept(next.session, f.sessionId);
  }, 120_000);

  it.each(REATTACH_CHANGES)("a non-Pi task session starts fresh when the re-attach key %s changes", async (key, value) => {
    const f = await seed(NON_PI_CONFIG);
    await setLocalEnvironmentConfig(BASE_ENVIRONMENT_CONFIG);
    const saved = await prepareRun(f);
    expectSaved(saved.session);

    await setLocalEnvironmentConfig({ ...BASE_ENVIRONMENT_CONFIG, [key]: value });
    const next = await prepareRun(f);
    expectFresh(next.session);
  }, 120_000);

  it("a selected environment id change starts a Pi task session fresh", async () => {
    const local = await setLocalEnvironmentConfig(BASE_ENVIRONMENT_CONFIG);
    const other = await environmentService(db).create({ name: `Other environment ${randomUUID()}`, driver: "sandbox",
      status: "active", config: BASE_ENVIRONMENT_CONFIG });
    const f = await seed(PI_CONFIG);
    const saved = await prepareRun(f, local.id);
    expectSaved(saved.session);

    const next = await prepareRun(f, other.id);
    expectFresh(next.session);
  }, 120_000);

  it("a selected environment id change starts a non-Pi task session fresh", async () => {
    const local = await setLocalEnvironmentConfig(BASE_ENVIRONMENT_CONFIG);
    const other = await environmentService(db).create({ name: `Other environment ${randomUUID()}`, driver: "sandbox",
      status: "active", config: BASE_ENVIRONMENT_CONFIG });
    const f = await seed(NON_PI_CONFIG);
    const saved = await prepareRun(f, local.id);
    expectSaved(saved.session);

    const next = await prepareRun(f, other.id);
    expectFresh(next.session);
  }, 120_000);

  it("an older saved Pi session that retains 'from' starts fresh on a 'from' change", async () => {
    // Control: the older fingerprint is still compatible while 'from' is unchanged.
    const control = await seed(PI_CONFIG);
    await setLocalEnvironmentConfig(BASE_ENVIRONMENT_CONFIG);
    const controlPrepared = await prepareRun(control);
    await saveLegacySessionRetainingFrom(control, controlPrepared);
    expectKept((await prepareRun(control)).session, control.sessionId);

    // A 'from' change resets the older session instead of keeping it through the retained-'from' compatibility.
    const changed = await seed(PI_CONFIG);
    await setLocalEnvironmentConfig(BASE_ENVIRONMENT_CONFIG);
    const changedPrepared = await prepareRun(changed);
    await saveLegacySessionRetainingFrom(changed, changedPrepared);
    await setLocalEnvironmentConfig({ ...BASE_ENVIRONMENT_CONFIG, from: "pack-b" });
    expectFresh((await prepareRun(changed)).session);
  }, 120_000);
});
