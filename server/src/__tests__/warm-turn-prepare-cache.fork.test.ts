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
import { WarmTurnPrepareCache } from "../services/heartbeat/warm-turn-prepare-cache.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { secretService } from "../services/secrets.js";
import type { createAgentIdentityRedactor } from "../services/agent-identity-redaction.js";
import { startEmbeddedPostgresTestDatabase, getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";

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

  async function seedFixture(secretValue: string) {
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
    return { companyId, agentId, issueId, userId, secretId: secret.id };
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
        taskProjectContext: null, routineEnvContext: { routineId: null, env: null, responsibleUserId: null }, pinnedSkillTest: null,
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
    return { prepared, redactor };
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
});
