// Fork integration test (real embedded Postgres, the real configuration and session preparation; the provider is never
// started). The secret manifest reaches the session fingerprint through its resolved version. A Pi session should keep
// its saved thread when a bound secret rotates or a new secret-bound env key is added: a new Runner receives the
// current environment at process start and resumes the same history. A non-Pi adapter keeps resetting on either change.
import { randomUUID } from "node:crypto";
import { mkdtemp } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentTaskSessions, companies, companySecretBindings, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { agentInstructionsService } from "../services/agent-instructions.js";
import { companySkillService } from "../services/company-skills.js";
import { environmentService } from "../services/environments.js";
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
import { removeNativeHarnessBackup } from "../services/native-runtime/native-harness-backup-cleanup.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping secret environment manifest session continuity tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

describePostgres("a saved session and changes to a secret-bound environment manifest (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  const oldHome = process.env.PAPERCLIP_HOME;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("secret-env-manifest-session-");
    db = createDb(temporary.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-secret-env-manifest-session-"));
    process.env.PAPERCLIP_HOME = home;
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await removeNativeHarnessBackup(home);
  });

  const piConfig = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };
  const codexConfig = { provider: "codex", model: "gpt-5.6-sol" };

  async function seed(lane: "pi" | "codex") {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Secret env manifest fixture", issuePrefix: `S${companyId.slice(0, 6)}` });
    const secrets = secretService(db);
    const serviceToken = await secrets.create(companyId, { name: "SERVICE_TOKEN", provider: "local_encrypted", value: randomUUID() });
    const laneConfig = lane === "pi" ? piConfig : codexConfig;
    await db.insert(agents).values({ id: agentId, companyId, name: "Primary", adapterType: "paperclip_runner", status: "idle",
      adapterConfig: { ...laneConfig } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Secret env work", status: "in_progress", assigneeAgentId: agentId, issueNumber: 1 });
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const bundle = await agentInstructionsService(db).materializeManagedBundle(agent!, { "AGENTS.md": "# Secret env fixture\n" },
      { entryFile: "AGENTS.md", replaceExisting: true });
    const adapterConfig = { ...bundle.adapterConfig, ...laneConfig,
      env: { SERVICE_TOKEN: { type: "secret_ref", secretId: serviceToken.id } } };
    await db.update(agents).set({ adapterConfig }).where(eq(agents.id, agentId));
    await db.insert(companySecretBindings).values({ companyId, secretId: serviceToken.id, targetType: "agent", targetId: agentId,
      configPath: "env.SERVICE_TOKEN" });
    // A real native session id: the kept session is resumed only when the id names a native session.
    return { companyId, agentId, issueId, secretId: serviceToken.id, sessionId: randomUUID() };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function addSecretBoundKey(f: Fixture, envKey: string) {
    const secret = await secretService(db).create(f.companyId, { name: envKey, provider: "local_encrypted", value: randomUUID() });
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const adapterConfig = agent!.adapterConfig as Record<string, unknown>;
    const env = (adapterConfig.env ?? {}) as Record<string, unknown>;
    await db.update(agents).set({ adapterConfig: { ...adapterConfig,
      env: { ...env, [envKey]: { type: "secret_ref", secretId: secret.id } } } }).where(eq(agents.id, f.agentId));
    await db.insert(companySecretBindings).values({ companyId: f.companyId, secretId: secret.id, targetType: "agent",
      targetId: f.agentId, configPath: `env.${envKey}` });
  }

  /** One heartbeat's real configuration and session selection; the provider is never started. */
  async function prepareRun(f: Fixture) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId: f.issueId, taskKey: f.issueId } }).returning();
    const runState = createHeartbeatRunState(db);
    const environment = await environmentService(db).ensureLocalEnvironment();
    const resolvedInstanceSettings = await instanceSettingsService(db).get();
    const configured = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!, agent: agent!,
      task: { issueId: f.issueId, context: { issueId: f.issueId }, responsibleUserId: null, adoptingLiveRunner: false,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null } },
      config: { sourceWorkspaceConfig: agent!.adapterConfig, aiBinding: undefined },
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
    return { run: run!, configured, session };
  }

  function report(label: string, prepared: Awaited<ReturnType<typeof prepareRun>>) {
    console.log("[secret-env-manifest]", JSON.stringify({
      case: label,
      reset: prepared.session.resetTaskSession,
      resetReason: prepared.session.sessionResetReason,
      taskResumeSessionId: prepared.session.taskResumeSessionId,
      changedCategories: prepared.session.sessionConfigFreshness.changedCategories,
      keptChangedCategories: prepared.session.sessionConfigFreshness.keptChangedCategories,
      manifest: prepared.configured.secretManifest.map(({ configPath, envKey, secretId, version, bindingId, provider, providerVersionRef, outcome }) => ({
        configPath, envKey, secretId, version, bindingId, provider, providerVersionRef, outcome,
      })),
    }));
  }

  async function unchangedBaseline(f: Fixture) {
    await prepareRun(f);
    const baseline = await prepareRun(f);
    report("baseline", baseline);
    expect(baseline.session.resetTaskSession, String(baseline.session.sessionResetReason)).toBe(false);
    expect(baseline.session.taskResumeSessionId).toBe(f.sessionId);
  }

  it("a Pi session keeps its saved thread when a bound secret's value rotates under latest", async () => {
    const f = await seed("pi");
    await unchangedBaseline(f);
    await secretService(db).rotate(f.secretId, { value: randomUUID(), preserveAiSessionEpoch: true });
    const rotated = await prepareRun(f);
    report("pi-rotate", rotated);
    expect.soft(rotated.session.resetTaskSession, `reset=${rotated.session.resetTaskSession}; reason=${rotated.session.sessionResetReason}`).toBe(false);
    expect.soft(rotated.session.taskResumeSessionId, `reset=${rotated.session.resetTaskSession}; reason=${rotated.session.sessionResetReason}`).toBe(f.sessionId);
  }, 90_000);

  it("a Pi session keeps its saved thread when a new secret-bound environment key is added", async () => {
    const f = await seed("pi");
    await unchangedBaseline(f);
    await addSecretBoundKey(f, "NEW_SERVICE_TOKEN");
    const added = await prepareRun(f);
    report("pi-add-key", added);
    expect.soft(added.session.resetTaskSession, `reset=${added.session.resetTaskSession}; reason=${added.session.sessionResetReason}`).toBe(false);
    expect.soft(added.session.taskResumeSessionId, `reset=${added.session.resetTaskSession}; reason=${added.session.sessionResetReason}`).toBe(f.sessionId);
  }, 90_000);

  it("a non-Pi session still resets when a bound secret's value rotates", async () => {
    const f = await seed("codex");
    await unchangedBaseline(f);
    await secretService(db).rotate(f.secretId, { value: randomUUID(), preserveAiSessionEpoch: true });
    const rotated = await prepareRun(f);
    report("codex-rotate", rotated);
    expect(rotated.session.resetTaskSession, String(rotated.session.sessionResetReason)).toBe(true);
    expect(rotated.session.taskResumeSessionId).toBeNull();
    expect(rotated.session.sessionConfigFreshness.changedCategories).toContain("secrets");
  }, 90_000);

  it("a non-Pi session still resets when a new secret-bound environment key is added", async () => {
    const f = await seed("codex");
    await unchangedBaseline(f);
    await addSecretBoundKey(f, "NEW_SERVICE_TOKEN");
    const added = await prepareRun(f);
    report("codex-add-key", added);
    expect(added.session.resetTaskSession, String(added.session.sessionResetReason)).toBe(true);
    expect(added.session.taskResumeSessionId).toBeNull();
    expect(added.session.sessionConfigFreshness.changedCategories).toContain("secrets");
  }, 90_000);

  it("saves a second secret-independent fingerprint on a Pi task session only", async () => {
    const pi = await seed("pi");
    await prepareRun(pi);
    const [piSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, pi.agentId));
    expect(typeof (piSession!.sessionParamsJson as Record<string, unknown>).__paperclipConfigFingerprintSecretIndependent).toBe("string");
    const codex = await seed("codex");
    await prepareRun(codex);
    const [codexSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, codex.agentId));
    expect((codexSession!.sessionParamsJson as Record<string, unknown>).__paperclipConfigFingerprintSecretIndependent).toBeUndefined();
  }, 90_000);

  it("a Pi session with no stored second fingerprint still resets when a bound secret rotates", async () => {
    const f = await seed("pi");
    await unchangedBaseline(f);
    const [saved] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, f.agentId));
    const params = { ...(saved!.sessionParamsJson as Record<string, unknown>) };
    delete params.__paperclipConfigFingerprintSecretIndependent;
    await db.update(agentTaskSessions).set({ sessionParamsJson: params }).where(eq(agentTaskSessions.agentId, f.agentId));
    await secretService(db).rotate(f.secretId, { value: randomUUID(), preserveAiSessionEpoch: true });
    const rotated = await prepareRun(f);
    report("pi-rotate-without-second-fingerprint", rotated);
    expect(rotated.session.resetTaskSession, String(rotated.session.sessionResetReason)).toBe(true);
    expect(rotated.session.taskResumeSessionId).toBeNull();
  }, 90_000);

  it("a Pi session still resets when a non-secret environment value changes", async () => {
    const f = await seed("pi");
    await unchangedBaseline(f);
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const adapterConfig = agent!.adapterConfig as Record<string, unknown>;
    await db.update(agents).set({ adapterConfig: { ...adapterConfig,
      env: { ...((adapterConfig.env ?? {}) as Record<string, unknown>), PLAIN_SETTING: "updated" } } })
      .where(eq(agents.id, f.agentId));
    const changed = await prepareRun(f);
    report("pi-plain-env-change", changed);
    expect(changed.session.resetTaskSession, String(changed.session.sessionResetReason)).toBe(true);
    expect(changed.session.taskResumeSessionId).toBeNull();
  }, 90_000);

  it("keeps the primary Pi session fingerprint byte-identical to the base build with and without a secret-bound env entry", async () => {
    const common = {
      adapterType: "paperclip_runner",
      managedInstructions: { entryFile: "AGENTS.md", contentHash: "a".repeat(64) },
      agentRuntimeConfig: { aiConnection: { mode: "shared" } },
      issueOverrides: null,
      workspaceConfig: { requestedMode: "shared_workspace", effectiveMode: "shared_workspace" },
      environment: {
        selectionSource: "instance_default",
        selectedEnvironmentId: "environment-1",
        selectedEnvironment: { id: "environment-1", driver: "local", config: {}, configRevisionAt: "2026-12-13T00:00:00.000Z" },
        executionPolicy: null,
      },
      environmentEnv: null,
      projectEnv: null,
      routineEnv: null,
      runtimeSkills: [],
      agentConfigRevision: { id: "revision-1", changedKeys: ["adapterConfig"], configRevisionAt: "2026-12-13T00:00:00.000Z" },
    };
    // Base build fingerprints for these exact inputs.
    const baseWithSecret = "v1:sha256:0acc5320462c08e92163329eb664caae90a0ae05c0749c9acfe1e0f4b2708b77";
    const baseWithoutSecret = "v1:sha256:adc5d237ac08898db3219c2f376fe9ca9fe909c4484f27b927dff5c1f4c01521";
    const withSecret = await buildEffectiveRunSessionConfigMetadata({
      ...common,
      effectiveAdapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol",
        env: { SERVICE_TOKEN: { type: "secret_ref", secretId: "secret-1" } } },
      secretManifest: [{ configPath: "env.SERVICE_TOKEN", envKey: "SERVICE_TOKEN", secretId: "secret-1",
        bindingId: "binding-1", version: 1, provider: "local_encrypted", providerVersionRef: "pv-1", outcome: "success" }],
    } as Parameters<typeof buildEffectiveRunSessionConfigMetadata>[0]);
    const withoutSecret = await buildEffectiveRunSessionConfigMetadata({
      ...common,
      effectiveAdapterConfig: { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" },
      secretManifest: [],
    } as Parameters<typeof buildEffectiveRunSessionConfigMetadata>[0]);
    console.log("[cross-build-primary-fingerprint]", JSON.stringify({ baseWithSecret, headWithSecret: withSecret.fingerprint,
      baseWithoutSecret, headWithoutSecret: withoutSecret.fingerprint }));
    expect(withSecret.fingerprint).toBe(baseWithSecret);
    expect(withoutSecret.fingerprint).toBe(baseWithoutSecret);
  });
});
