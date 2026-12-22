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
import { agents, agentTaskSessions, companies, companySecretBindings, createDb, heartbeatRuns, issues, projects } from "@paperclipai/db";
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
    const [binding] = await db.insert(companySecretBindings).values({ companyId, secretId: serviceToken.id, targetType: "agent", targetId: agentId,
      configPath: "env.SERVICE_TOKEN" }).returning();
    // A real native session id: the kept session is resumed only when the id names a native session.
    return { companyId, agentId, issueId, secretId: serviceToken.id, bindingId: binding!.id, sessionId: randomUUID(), projectId: null as string | null };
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

  async function rebindSecret(f: Fixture, envKey = "SERVICE_TOKEN") {
    const replacement = await secretService(db).create(f.companyId, {
      name: `${envKey}_REPLACEMENT`, provider: "local_encrypted", value: randomUUID(),
    });
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const adapterConfig = agent!.adapterConfig as Record<string, unknown>;
    const env = { ...((adapterConfig.env ?? {}) as Record<string, unknown>),
      [envKey]: { type: "secret_ref", secretId: replacement.id } };
    await db.update(agents).set({ adapterConfig: { ...adapterConfig, env } }).where(eq(agents.id, f.agentId));
    await db.update(companySecretBindings).set({ secretId: replacement.id }).where(eq(companySecretBindings.id, f.bindingId));
    return replacement;
  }

  /** Save the agent's environment as an agent save does: the configuration and its environment bindings together. */
  async function saveAgentEnv(f: Fixture, env: Record<string, unknown>) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    await db.update(agents).set({ adapterConfig: { ...(agent!.adapterConfig as Record<string, unknown>), env } }).where(eq(agents.id, f.agentId));
    await secretService(db).syncEnvBindingsForTarget(f.companyId, { targetType: "agent", targetId: f.agentId }, env);
  }

  /** The task's project binds the same environment key as the agent, to a secret of its own. */
  async function bindProjectKey(f: Fixture, envKey = "SERVICE_TOKEN") {
    const secret = await secretService(db).create(f.companyId, { name: `PROJECT_${envKey}`, provider: "local_encrypted", value: randomUUID() });
    const env = { [envKey]: { type: "secret_ref" as const, secretId: secret.id, version: "latest" as const } };
    const [project] = await db.insert(projects).values({ companyId: f.companyId, name: "Shared key project", env }).returning();
    await db.update(issues).set({ projectId: project!.id }).where(eq(issues.id, f.issueId));
    await secretService(db).syncEnvBindingsForTarget(f.companyId, { targetType: "project", targetId: project!.id }, env);
    f.projectId = project!.id;
    return secret;
  }

  /** One heartbeat's real configuration and session selection; the provider is never started. */
  async function prepareRun(f: Fixture) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId: f.issueId, taskKey: f.issueId } }).returning();
    const runState = createHeartbeatRunState(db);
    const environment = await environmentService(db).ensureLocalEnvironment();
    const [taskProject = null] = f.projectId ? await db.select().from(projects).where(eq(projects.id, f.projectId)) : [];
    const resolvedInstanceSettings = await instanceSettingsService(db).get();
    const configured = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!, agent: agent!,
      task: { issueId: f.issueId, context: { issueId: f.issueId }, responsibleUserId: null, adoptingLiveRunner: false,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: taskProject, routineEnvContext: { routineId: null, env: null, responsibleUserId: null } },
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
        taskProjectContext: taskProject, workspaceProjectContext: null, wakeCommentId: null,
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

  it("a Pi session resets when a secret-bound environment binding is REMOVED", async () => {
    const f = await seed("pi");
    await unchangedBaseline(f);
    await secretService(db).remove(f.secretId, { authorizeRuntimeRemoval: async () => {} });
    const removed = await prepareRun(f);
    report("pi-remove-binding", removed);
    expect.soft(removed.session.resetTaskSession, `reset=${removed.session.resetTaskSession}; reason=${removed.session.sessionResetReason}`).toBe(true);
    expect.soft(removed.session.taskResumeSessionId, `reset=${removed.session.resetTaskSession}; reason=${removed.session.sessionResetReason}`).toBeNull();
  }, 90_000);

  it("a Pi session resets when a secret-bound environment key is REBOUND to a different secret", async () => {
    const f = await seed("pi");
    await unchangedBaseline(f);
    await rebindSecret(f);
    const rebound = await prepareRun(f);
    report("pi-rebind-binding", rebound);
    expect.soft(rebound.session.resetTaskSession, `reset=${rebound.session.resetTaskSession}; reason=${rebound.session.sessionResetReason}`).toBe(true);
    expect.soft(rebound.session.taskResumeSessionId, `reset=${rebound.session.resetTaskSession}; reason=${rebound.session.sessionResetReason}`).toBeNull();
  }, 90_000);

  it("a Pi session resets when the agent's grant for a key the project also binds is REMOVED", async () => {
    const f = await seed("pi");
    await bindProjectKey(f);
    await unchangedBaseline(f);
    await saveAgentEnv(f, {});
    const removed = await prepareRun(f);
    report("pi-overlap-remove-agent-grant", removed);
    // The project's own grant is all that is left; the saved conversation still held the agent's secret.
    expect(removed.configured.secretManifest.map(entry => entry.dispatchRevision?.binding?.targetType)).toEqual(["project"]);
    expect.soft(removed.session.resetTaskSession, `reset=${removed.session.resetTaskSession}; reason=${removed.session.sessionResetReason}`).toBe(true);
    expect.soft(removed.session.taskResumeSessionId, `reset=${removed.session.resetTaskSession}; reason=${removed.session.sessionResetReason}`).toBeNull();
  }, 90_000);

  it("a Pi session keeps its saved thread when one secret of a key two scopes bind rotates under latest", async () => {
    const f = await seed("pi");
    await bindProjectKey(f);
    await unchangedBaseline(f);
    await secretService(db).rotate(f.secretId, { value: randomUUID(), preserveAiSessionEpoch: true });
    const rotated = await prepareRun(f);
    report("pi-overlap-rotate", rotated);
    expect.soft(rotated.session.resetTaskSession, `reset=${rotated.session.resetTaskSession}; reason=${rotated.session.sessionResetReason}`).toBe(false);
    expect.soft(rotated.session.taskResumeSessionId, `reset=${rotated.session.resetTaskSession}; reason=${rotated.session.sessionResetReason}`).toBe(f.sessionId);
  }, 90_000);

  it("a Pi session resets when a binding moves from latest to an EARLIER explicit version", async () => {
    const f = await seed("pi");
    await secretService(db).rotate(f.secretId, { value: randomUUID(), preserveAiSessionEpoch: true });
    await unchangedBaseline(f);
    await saveAgentEnv(f, { SERVICE_TOKEN: { type: "secret_ref", secretId: f.secretId, version: 1 } });
    const pinned = await prepareRun(f);
    report("pi-latest-to-earlier-pin", pinned);
    expect(pinned.configured.secretManifest.map(entry => [entry.version, entry.dispatchRevision?.versionSelector])).toEqual([[1, 1]]);
    expect.soft(pinned.session.resetTaskSession, `reset=${pinned.session.resetTaskSession}; reason=${pinned.session.sessionResetReason}`).toBe(true);
    expect.soft(pinned.session.taskResumeSessionId, `reset=${pinned.session.resetTaskSession}; reason=${pinned.session.sessionResetReason}`).toBeNull();
  }, 90_000);

  it("a Pi session resets when an API-only access grant is added beside an existing binding", async () => {
    const f = await seed("pi");
    await unchangedBaseline(f);
    const reporting = await secretService(db).create(f.companyId, { name: "REPORTING", provider: "local_encrypted", value: randomUUID() });
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    await db.update(agents).set({ adapterConfig: { ...(agent!.adapterConfig as Record<string, unknown>),
      "access.REPORTING": { type: "secret_ref", secretId: reporting.id, version: "latest" } } }).where(eq(agents.id, f.agentId));
    await secretService(db).createBinding({ companyId: f.companyId, secretId: reporting.id, targetType: "agent", targetId: f.agentId,
      configPath: "access.REPORTING" });
    const granted = await prepareRun(f);
    report("pi-add-api-only-grant", granted);
    // The grant is no environment variable: nothing about it reaches the environment manifest.
    expect(granted.configured.secretManifest.map(entry => entry.configPath)).toEqual(["env.SERVICE_TOKEN"]);
    expect.soft(granted.session.resetTaskSession, `reset=${granted.session.resetTaskSession}; reason=${granted.session.sessionResetReason}`).toBe(true);
    expect.soft(granted.session.taskResumeSessionId, `reset=${granted.session.resetTaskSession}; reason=${granted.session.sessionResetReason}`).toBeNull();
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

});
