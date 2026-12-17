import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, authUsers, companies, companyMemberships, companySecretBindings, createDb, heartbeatRuns, issues, projects } from "@paperclipai/db";

// The provider's worker is replaced by a counter that answers every read; nothing reaches 1Password.
const reads = vi.hoisted(() => ({ resolve: 0, verify: 0 }));
vi.mock("../secrets/onepassword/client.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("../secrets/onepassword/client.js")>();
  return {
    ...actual,
    callOnePasswordProviderWorker: async (input: { operation: string; references?: string[]; vaultId?: string; itemId?: string; sectionId?: string | null; fieldId?: string }) => {
      if (input.operation === "provider_verify") {
        reads.verify += 1;
        return { vaultId: input.vaultId, itemId: input.itemId, sectionId: input.sectionId ?? null, fieldId: input.fieldId, fieldType: "Concealed",
          byteLength: 10, sha256: "0".repeat(64), archived: false, carriesServiceTags: false, fitsConnectorResultLimit: true };
      }
      if (input.operation === "provider_resolve") {
        reads.resolve += 1;
        return { results: (input.references ?? []).map((reference) => {
          const [vaultId, itemId] = reference.slice("op://".length).split("/");
          return { reference, ok: true, value: "onepassword-warm-fixture-value", itemId, vaultId };
        }) };
      }
      throw actual.onePasswordProviderError("provider_unavailable", input.operation);
    },
  };
});

const { companySkillService } = await import("../services/company-skills.js");
const { prepareHeartbeatExecutionConfiguration } = await import("../services/heartbeat/execution-configuration.js");
const { WarmTurnPrepareCache } = await import("../services/heartbeat/warm-turn-prepare-cache.js");
const { instanceSettingsService } = await import("../services/instance-settings.js");
const { secretService } = await import("../services/secrets.js");
const { startEmbeddedPostgresTestDatabase, getEmbeddedPostgresTestSupport } = await import("./helpers/embedded-postgres.js");

const embeddedSupport = await getEmbeddedPostgresTestSupport();
const describeEmbedded = embeddedSupport.supported ? describe : describe.skip;
const VAULT = "v".repeat(26);
const ITEM = "i".repeat(26);

// Fork guard: a prepared setup that holds a value read from 1Password is never kept for warm turns, so each turn
// reads 1Password again and a change or revocation there is seen at the next turn.
describeEmbedded("WarmTurnPrepareCache never keeps a 1Password value (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const oldHome = process.env.PAPERCLIP_HOME;
  let home: string;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("warm-turn-onepassword-fork-");
    db = createDb(database.connectionString);
    home = await mkdtemp(path.join(tmpdir(), "paperclip-warm-onepassword-fork-"));
    process.env.PAPERCLIP_HOME = home;
  }, 90_000);

  afterEach(() => {
    vi.restoreAllMocks();
    vi.unstubAllEnvs();
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await database?.cleanup();
    if (oldHome === undefined) delete process.env.PAPERCLIP_HOME;
    else process.env.PAPERCLIP_HOME = oldHome;
    if (home) await rm(home, { recursive: true, force: true });
  });

  it("stores no warm setup for a run that received a 1Password value, and reads 1Password on every turn", async () => {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const projectId = randomUUID();
    const userId = `warm-onepassword-user-${companyId}`;
    vi.stubEnv("PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN", "ops_synthetic-warm-token");
    vi.stubEnv("PAPERCLIP_SECRETS_ONEPASSWORD_ALLOWED_VAULTS", `${companyId}:${VAULT}`);
    vi.stubEnv("PAPERCLIP_SECRETS_ONEPASSWORD_DENIED_ITEMS", "");
    await db.insert(authUsers).values({ id: userId, name: "Warm user", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Warm 1Password company", issuePrefix: `W${companyId.slice(0, 6).toUpperCase()}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "member" });
    await db.insert(projects).values({ id: projectId, companyId, name: "Warm project" });
    const vault = await secretService(db).createProviderConfig(companyId, { provider: "onepassword", displayName: "Synthetic vault", config: { vaultId: VAULT } });
    const secret = await secretService(db).create(companyId, {
      name: "ignored", provider: "onepassword", providerConfigId: vault.id, managedMode: "external_reference", externalRef: `op://${VAULT}/${ITEM}/credential`,
    });
    await db.insert(agents).values({
      id: agentId, companyId, name: "Warm agent", adapterType: "paperclip_runner", status: "idle",
      adapterConfig: {
        provider: "codex", model: "agent-model", paperclipSkillSync: { desiredSkills: [] },
        env: { VAULT_TOKEN: { type: "secret_ref", secretId: secret.id } },
      },
      runtimeConfig: {},
    });
    await db.insert(companySecretBindings).values({ companyId, secretId: secret.id, targetType: "agent", targetId: agentId, configPath: "env.VAULT_TOKEN" });
    await db.insert(issues).values({ id: issueId, companyId, projectId, title: "Warm fixture", status: "todo", assigneeAgentId: agentId, responsibleUserId: userId, issueNumber: 1 });

    const cache = new WarmTurnPrepareCache();
    const prepare = async () => {
      const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
      const context: Record<string, unknown> = { issueId };
      const [run] = await db.insert(heartbeatRuns).values({
        companyId, agentId, issueId, scopeKind: "issue", status: "running", contextSnapshot: context,
      }).returning();
      return prepareHeartbeatExecutionConfiguration(db, {
        run: run!,
        agent: agent!,
        task: {
          issueId, context, responsibleUserId: userId, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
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
          finalizeAiConnectionBusyDeferral: vi.fn(async () => ({}) as never), warmPrepareCache: cache,
        },
        onFailureSecretsResolved: vi.fn(),
        onManagedAiRuntimeAcquired: vi.fn(),
        onIdentityRedactorPrepared: vi.fn() as never,
      });
    };

    const cold = await prepare();
    expect(cold.prepared).toBe(true);
    if (cold.prepared) expect((cold.resolvedConfig.env as Record<string, unknown>).VAULT_TOKEN).toBe("onepassword-warm-fixture-value");
    expect(cache.size).toBe(0);
    expect(reads.resolve).toBe(1);

    const next = await prepare();
    expect(next.prepared).toBe(true);
    expect(cache.size).toBe(0);
    expect(reads.resolve).toBe(2);
  });
});
