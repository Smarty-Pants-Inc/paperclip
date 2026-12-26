import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, companySecretBindings, companySecretVersions, createDb, heartbeatRuns, issues, projects } from "@paperclipai/db";
import { companySkillService } from "../services/company-skills.js";
import * as connectorRuntime from "../services/connector-runtime.js";
import { prepareHeartbeatExecutionConfiguration } from "../services/heartbeat/execution-configuration.js";
import { ConfigurationSupersededFailure } from "../services/heartbeat/execution-configuration-fence.js";
import { ConfigurationIncompleteFailure } from "../services/heartbeat/run-preparation.js";
import { agentIdentityService } from "../services/agent-identity.js";
import { environmentService } from "../services/environments.js";
import { runAgentPrewarmWork } from "../services/heartbeat/agent-prewarm.js";
import {
  computeWarmTurnPrepareInputDigest,
  computeWarmTurnWorkspacePolicyScope,
  WarmTurnPrepareCache,
} from "../services/heartbeat/warm-turn-prepare-cache.js";
import { resolveCoreTrustPreset } from "../services/trust-preset-resolver.js";
import { seedCompanyWithBoardAccess } from "./helpers/route-test-harness.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { reserveRunBudget } from "../services/budget-reservations.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { secretService } from "../services/secrets.js";
import type { createAgentIdentityRedactor } from "../services/agent-identity-redaction.js";
import { startEmbeddedPostgresTestDatabase, getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";

// Runs a test-provided step right after the warm re-check returns, before the cached
// preparation is used: a configuration change that lands between the check and the use.
const afterSecretCheck = vi.hoisted(() => ({ step: null as null | (() => Promise<void>) }));
vi.mock("../services/heartbeat/execution-configuration-fence.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../services/heartbeat/execution-configuration-fence.js")>();
  return {
    ...actual,
    runtimeSecretManifestIsCurrent: async (...args: Parameters<typeof actual.runtimeSecretManifestIsCurrent>) => {
      const current = await actual.runtimeSecretManifestIsCurrent(...args);
      const step = afterSecretCheck.step;
      afterSecretCheck.step = null;
      await step?.();
      return current;
    },
  };
});

const embeddedSupport = await getEmbeddedPostgresTestSupport();
const describeEmbedded = embeddedSupport.supported ? describe : describe.skip;

type Redactor = ReturnType<typeof createAgentIdentityRedactor>;

// Fork guard: a warm follow-up must mask the same secret-backed environment values
// as the cold preparation, with or without a managed AI binding.
describeEmbedded("WarmTurnPrepareCache keeps environment secret masks (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const oldHome = process.env.PAPERCLIP_HOME;
  let home: string;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("warm-turn-prepare-cache-fork-");
    db = createDb(database.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-warm-prepare-cache-fork-"));
    process.env.PAPERCLIP_HOME = home;
  }, 90_000);

  afterEach(() => {
    vi.restoreAllMocks();
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME;
    else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await rm(home, { recursive: true, force: true });
  });

  it("refuses a projectless digest but reuses the project's prewarm for its first task", async () => {
    const { companyId, userId } = await seedCompanyWithBoardAccess(db, "Project prewarm");
    const agentId = randomUUID();
    const projectId = randomUUID();
    const issueId = randomUUID();
    const [agent] = await db.insert(agents).values({
      id: agentId, companyId, name: "Project assistant", status: "idle", adapterType: "process", adapterConfig: {},
    }).returning();
    await agentIdentityService(db).ensureAgentIdentity(companyId, agentId);
    const [project] = await db.insert(projects).values({ id: projectId, companyId, name: "Project A" }).returning();
    const cache = new WarmTurnPrepareCache();
    await runAgentPrewarmWork(db, { warmPrepareCache: cache }, {
      companyId, userId, agentId, projectId, source: "composer", mode: "memory_only",
      mentionedSkillKeys: [], signal: new AbortController().signal,
    });
    await db.insert(issues).values({
      id: issueId, companyId, projectId, title: "First message", status: "todo", assigneeAgentId: agentId,
    });

    const selectedEnvironmentId = (await instanceSettingsService(db).get()).defaultEnvironmentId ?? null;
    const selectedEnvironmentForConfig = selectedEnvironmentId ? await environmentService(db).getById(selectedEnvironmentId) : null;
    const policy = {
      trustPreset: resolveCoreTrustPreset({ companyId, agent: agent!, project: project! }),
      useIsolatedTaskDirectory: false, explicitTaskDirectory: false, requestedExecutionWorkspaceMode: "shared_workspace",
    };
    const agentKey = {
      companyId, agentId, actingUserId: userId, adapterType: agent!.adapterType,
      workspacePolicyScope: computeWarmTurnWorkspacePolicyScope({ projectId, selectedEnvironmentId, ...policy }),
    };
    // Keep the key fixed: even with the right workspace scope the digest must identify the project.
    const lookup = (projectId?: string) => cache.getValidatedDetailed(db, { companyId, agentId, issueId },
      computeWarmTurnPrepareInputDigest({
        responsibleUserId: userId, selectedEnvironmentId, selectedEnvironmentForConfig,
        aiBinding: undefined, sourceWorkspaceConfig: {}, ...policy,
        ...(projectId ? { projectId } : {}), projectEnv: project!.env,
      }), { selectedEnvironmentId, agentKey });
    expect(await lookup()).toMatchObject({ hit: false, reason: "input_digest_changed" });
    expect(await lookup(projectId)).toMatchObject({ hit: true, scope: "agent" });
  });

  async function seedFixture(secretValue: string, options: { projectSecretValue?: string } = {}) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const projectId = randomUUID();
    const userId = `warm-mask-user-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Warm mask user", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Warm mask company", issuePrefix: `M${companyId.slice(0, 6).toUpperCase()}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(projects).values({ id: projectId, companyId, name: "Warm mask project" });
    const secret = await secretService(db).create(companyId, { name: "DEPLOY_TOKEN", provider: "local_encrypted", value: secretValue });
    // A second form: a project environment secret (a project-target binding, not an agent one).
    const projectSecret = options.projectSecretValue === undefined ? null
      : await secretService(db).create(companyId, { name: "PROJECT_TOKEN", provider: "local_encrypted", value: options.projectSecretValue });
    if (projectSecret) {
      await db.update(projects).set({ env: { PROJECT_TOKEN: { type: "secret_ref", secretId: projectSecret.id } } }).where(eq(projects.id, projectId));
      await db.insert(companySecretBindings).values({ companyId, secretId: projectSecret.id, targetType: "project", targetId: projectId, configPath: "env.PROJECT_TOKEN" });
    }
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Warm mask agent",
      adapterType: "paperclip_runner",
      status: "idle",
      adapterConfig: {
        provider: "codex", model: "agent-model", paperclipSkillSync: { desiredSkills: [] },
        env: { DEPLOY_TOKEN: { type: "secret_ref", secretId: secret.id } },
      },
      runtimeConfig: {},
    });
    await db.insert(companySecretBindings).values({ companyId, secretId: secret.id, targetType: "agent", targetId: agentId, configPath: "env.DEPLOY_TOKEN" });
    await db.insert(issues).values({ id: issueId, companyId, projectId, title: "Warm mask fixture", status: "todo", assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: 1 });
    return { companyId, agentId, issueId, projectId, userId, secretId: secret.id, projectSecretId: projectSecret?.id ?? null };
  }

  async function runPrepare(f: Awaited<ReturnType<typeof seedFixture>>, warmPrepareCache: WarmTurnPrepareCache) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const context: Record<string, unknown> = { issueId: f.issueId };
    const [run] = await db.insert(heartbeatRuns).values({
      companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, scopeKind: "issue", status: "running", contextSnapshot: context,
    }).returning();
    let redactor: Redactor | undefined;
    const prepared = await prepareHeartbeatExecutionConfiguration(db, {
      run: run!,
      agent: agent!,
      task: {
        issueId: f.issueId, context, responsibleUserId: f.userId, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
        taskProjectContext: f.projectSecretId ? { id: f.projectId, env: null } : null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null }, pinnedSkillTest: null,
        issueLaunchConfiguration: (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0] ?? null,
      },
      config: { sourceWorkspaceConfig: agent!.adapterConfig as Record<string, unknown>, aiBinding: undefined },
      policy: {
        trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} },
        useIsolatedTaskDirectory: false, requestedExecutionWorkspaceMode: "agent_default", explicitTaskDirectory: false,
      },
      environment: {
        selectedEnvironmentId: null, selectedEnvironmentForConfig: null, existingExecutionWorkspace: null,
        resolvedInstanceSettings: await instanceSettingsService(db).get(), persistedNativeExecutionInput: null,
      },
      services: {
        secretsSvc: secretService(db), companySkills: companySkillService(db), appendRunEvent: vi.fn(async () => {}) as never,
        finalizeAiConnectionBusyDeferral: vi.fn(async () => ({}) as never), warmPrepareCache,
      },
      onFailureSecretsResolved: vi.fn(),
      onManagedAiRuntimeAcquired: vi.fn(),
      onIdentityRedactorPrepared: ((value: Redactor) => { redactor = value; }) as never,
    });
    return { prepared, redactor, runId: run!.id };
  }

  it("masks a secret-backed environment value on a warm follow-up without a managed AI binding", async () => {
    const secretValue = "deploy-token-warm-fixture-value-0123456789";
    const f = await seedFixture(secretValue);
    const cache = new WarmTurnPrepareCache();
    const connectorSpy = vi.spyOn(connectorRuntime, "resolveConnectorAssignments");

    const cold = await runPrepare(f, cache);
    expect(cold.prepared.prepared).toBe(true);
    expect(connectorSpy).toHaveBeenCalledTimes(1);
    expect(cache.size).toBe(1);
    expect(cold.redactor?.secretSources).toContain(secretValue);
    connectorSpy.mockClear();

    const warm = await runPrepare(f, cache);
    expect(warm.prepared.prepared).toBe(true);
    expect(connectorSpy).not.toHaveBeenCalled(); // a cache hit
    if (warm.prepared.prepared) expect((warm.prepared.resolvedConfig.env as Record<string, unknown>).DEPLOY_TOKEN).toBe(secretValue);
    // The executor hands secretSources to the run output store and native output masking.
    expect(warm.redactor?.secretSources).toContain(secretValue);
    expect(warm.redactor?.redact(`token=${secretValue}`)).not.toContain(secretValue);
    expect(warm.redactor?.chunk("stdout", `echo ${secretValue}\n`)).not.toContain(secretValue);
  });

  // A credential refresh writes a new secret version under the same AI session epoch. A warm
  // follow-up must resolve the new value, never serve the cached previous one.
  it("does not reuse a cached environment secret after a same-epoch version refresh", async () => {
    const oldValue = "deploy-token-before-refresh-0123456789";
    const newValue = "deploy-token-after-refresh-9876543210";
    const f = await seedFixture(oldValue);
    const cache = new WarmTurnPrepareCache();
    const cold = await runPrepare(f, cache);
    expect(cold.prepared.prepared).toBe(true);
    expect(cache.size).toBe(1);

    await secretService(db).rotate(f.secretId, { value: newValue, preserveAiSessionEpoch: true });

    const warm = await runPrepare(f, cache);
    expect(warm.prepared.prepared).toBe(true);
    if (warm.prepared.prepared) expect((warm.prepared.resolvedConfig.env as Record<string, unknown>).DEPLOY_TOKEN).toBe(newValue);
    expect(warm.redactor?.secretSources).toContain(newValue);
  });

  it("does not reuse a cached environment secret whose version was revoked", async () => {
    const value = "deploy-token-revoked-version-0123456789";
    const f = await seedFixture(value);
    const cache = new WarmTurnPrepareCache();
    const cold = await runPrepare(f, cache);
    expect(cold.prepared.prepared).toBe(true);
    expect(cache.size).toBe(1);

    await db.update(companySecretVersions).set({ revokedAt: new Date() }).where(eq(companySecretVersions.secretId, f.secretId));

    const served = await runPrepare(f, cache).then(
      ({ prepared }) => prepared.prepared ? (prepared.resolvedConfig.env as Record<string, unknown>).DEPLOY_TOKEN : undefined,
      () => undefined,
    );
    expect(served).not.toBe(value);
    expect(cache.size).toBe(0);
  });
  // The production dispatch gate: final ownership locks, the prepared fence, then the handoff.
  async function dispatchThroughGate(f: Awaited<ReturnType<typeof seedFixture>>, warm: Awaited<ReturnType<typeof runPrepare>>) {
    if (!warm.prepared.prepared) throw new Error("expected a prepared turn");
    const reservation = await reserveRunBudget(db, f.companyId, warm.runId, null);
    const handoff = vi.fn(async () => "provider response");
    const outcome = await createPostgresRunDispatchAdapter(db).dispatchResolvedInteractionIfCurrent({
      companyId: f.companyId, runId: warm.runId, reservationId: reservation.id, expectedStatus: "running", now: new Date(),
      // An ordinary follow-up, as heartbeat dispatches it: no continuation ownership claim.
      enforceContinuationOwnership: false, configurationFence: warm.prepared.assertConfigurationCurrent, dispatch: handoff,
    }).then(value => ({ value }), (error: unknown) => ({ error }));
    return { outcome, handoff };
  }
  const servedEnv = (prepared: Awaited<ReturnType<typeof runPrepare>>["prepared"]) =>
    prepared.prepared ? prepared.resolvedConfig.env as Record<string, unknown> : undefined;

  // The re-check is keyed on the manifest entry (secret, version, semantic binding), not on how the
  // value is projected; a project environment secret reaches the same manifest as an agent one.
  it("does not reuse a cached project environment secret after a same-epoch version refresh", async () => {
    const f = await seedFixture("deploy-token-project-form-0123456789", { projectSecretValue: "project-token-before-0123456789" });
    const cache = new WarmTurnPrepareCache();
    const cold = await runPrepare(f, cache);
    expect(servedEnv(cold.prepared)?.PROJECT_TOKEN).toBe("project-token-before-0123456789");
    expect(cache.size).toBe(1);

    await secretService(db).rotate(f.projectSecretId!, { value: "project-token-after-9876543210", preserveAiSessionEpoch: true });

    const warm = await runPrepare(f, cache);
    expect(servedEnv(warm.prepared)?.PROJECT_TOKEN).toBe("project-token-after-9876543210");
    expect(warm.redactor?.secretSources).toContain("project-token-after-9876543210");
  });

  it("does not reuse a cached project environment secret whose version was revoked", async () => {
    const f = await seedFixture("deploy-token-project-revoke-0123456789", { projectSecretValue: "project-token-revoked-0123456789" });
    const cache = new WarmTurnPrepareCache();
    expect((await runPrepare(f, cache)).prepared.prepared).toBe(true);
    expect(cache.size).toBe(1);

    await db.update(companySecretVersions).set({ revokedAt: new Date() }).where(eq(companySecretVersions.secretId, f.projectSecretId!));

    const served = await runPrepare(f, cache).then(({ prepared }) => servedEnv(prepared)?.PROJECT_TOKEN, () => undefined);
    expect(served).not.toBe("project-token-revoked-0123456789");
    expect(cache.size).toBe(0);
  });

  // Same environment name, other secret: the old secret is deleted and a new one with the same name
  // is bound in its place. The follow-up must serve the newly bound value. (The agent configuration
  // edit also changes the warm input digest, so this case misses before the secret re-check runs.)
  it("does not reuse a cached secret after its binding is reassigned to another secret of the same name", async () => {
    const f = await seedFixture("deploy-token-first-secret-0123456789");
    const cache = new WarmTurnPrepareCache();
    expect(servedEnv((await runPrepare(f, cache)).prepared)?.DEPLOY_TOKEN).toBe("deploy-token-first-secret-0123456789");
    expect(cache.size).toBe(1);

    await secretService(db).remove(f.secretId, { authorizeRuntimeRemoval: async () => {} });
    const replacement = await secretService(db).create(f.companyId, { name: "DEPLOY_TOKEN", provider: "local_encrypted", value: "deploy-token-second-secret-9876543210" });
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const adapterConfig = agent!.adapterConfig as Record<string, unknown>;
    await db.update(agents).set({ adapterConfig: { ...adapterConfig, env: { DEPLOY_TOKEN: { type: "secret_ref", secretId: replacement.id } } } })
      .where(eq(agents.id, f.agentId));
    await db.delete(companySecretBindings).where(eq(companySecretBindings.targetId, f.agentId));
    await db.insert(companySecretBindings).values({ companyId: f.companyId, secretId: replacement.id, targetType: "agent", targetId: f.agentId, configPath: "env.DEPLOY_TOKEN" });

    const warm = await runPrepare(f, cache);
    expect(servedEnv(warm.prepared)?.DEPLOY_TOKEN).toBe("deploy-token-second-secret-9876543210");
    expect(warm.redactor?.secretSources).toContain("deploy-token-second-secret-9876543210");
  });

  // The binding row alone is repointed at another, already existing secret, by a write that leaves
  // updated_at and the agent configuration untouched: the warm revision fingerprint cannot see it, only
  // the semantic binding check can. The reused preparation must not keep the old secret's value.
  it("does not reuse a cached secret after only its binding row is repointed", async () => {
    const f = await seedFixture("deploy-token-binding-only-0123456789");
    const other = await secretService(db).create(f.companyId, { name: "OTHER_TOKEN", provider: "local_encrypted", value: "other-token-binding-only-9876543210" });
    const cache = new WarmTurnPrepareCache();
    expect((await runPrepare(f, cache)).prepared.prepared).toBe(true);
    expect(cache.size).toBe(1);

    await db.update(companySecretBindings).set({ secretId: other.id }).where(eq(companySecretBindings.targetId, f.agentId));

    const served = await runPrepare(f, cache).then(({ prepared }) => servedEnv(prepared)?.DEPLOY_TOKEN, () => undefined);
    expect(served).not.toBe("deploy-token-binding-only-0123456789");
    expect(cache.size).toBe(0);
  });

  // A change that lands AFTER the re-check and BEFORE the use. What the use reads: only the cached,
  // in-memory values the re-check certified (resolvedConfig, secretKeys, manifest); nothing re-reads
  // the secret tables after the check. So this turn launches with exactly the certified values (never
  // a mixture) - the same window a cold preparation has between resolving and launching. The production
  // dispatch gate runs the prepared fence (the same predicate under SHARE locks) inside its final
  // ownership lock: it refuses the handoff, drops the cached preparation, and the next turn resolves afresh.
  it("serves the certified values when a rotation lands between the check and the use; the dispatch gate then refuses them", async () => {
    const f = await seedFixture("deploy-token-before-race-0123456789");
    const cache = new WarmTurnPrepareCache();
    expect((await runPrepare(f, cache)).prepared.prepared).toBe(true);
    expect(cache.size).toBe(1);

    let rotated = false;
    afterSecretCheck.step = async () => {
      await secretService(db).rotate(f.secretId, { value: "deploy-token-after-race-9876543210", preserveAiSessionEpoch: true });
      rotated = true;
    };
    const warm = await runPrepare(f, cache);
    expect(rotated).toBe(true);
    expect(warm.prepared.prepared).toBe(true);
    if (!warm.prepared.prepared) return;
    expect(servedEnv(warm.prepared)?.DEPLOY_TOKEN).toBe("deploy-token-before-race-0123456789");
    expect(warm.redactor?.secretSources).toContain("deploy-token-before-race-0123456789");
    expect(cache.size).toBe(1);

    const gate = await dispatchThroughGate(f, warm);
    expect(gate.handoff).not.toHaveBeenCalled();
    expect("error" in gate.outcome && gate.outcome.error).toBeInstanceOf(ConfigurationSupersededFailure);
    expect(cache.size).toBe(0);

    const next = await runPrepare(f, cache);
    expect(servedEnv(next.prepared)?.DEPLOY_TOKEN).toBe("deploy-token-after-race-9876543210");
  });

  it("refuses at the dispatch gate a version revoked between the check and the use", async () => {
    const f = await seedFixture("deploy-token-revoked-race-0123456789");
    const cache = new WarmTurnPrepareCache();
    expect((await runPrepare(f, cache)).prepared.prepared).toBe(true);

    afterSecretCheck.step = async () => {
      await db.update(companySecretVersions).set({ revokedAt: new Date() }).where(eq(companySecretVersions.secretId, f.secretId));
    };
    const warm = await runPrepare(f, cache);
    expect(warm.prepared.prepared).toBe(true);
    if (!warm.prepared.prepared) return;
    const gate = await dispatchThroughGate(f, warm);
    expect(gate.handoff).not.toHaveBeenCalled();
    const refusal = "error" in gate.outcome ? gate.outcome.error : null;
    expect(refusal).toBeInstanceOf(ConfigurationIncompleteFailure);
    expect(JSON.stringify(refusal)).not.toContain("deploy-token-revoked-race-0123456789");
    expect(cache.size).toBe(0);
  });
});
