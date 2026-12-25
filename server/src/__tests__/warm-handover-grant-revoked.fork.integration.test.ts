import { readdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { agents, connectionGrants, toolConnections } from "@paperclipai/db";
import { ConfigurationIncompleteFailure } from "../services/heartbeat/run-preparation.js";
import { secretService } from "../services/secrets.js";
import { aiConnectionService } from "../services/ai-connections.js";
import type { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { prefetchHeartbeatWarmExecutionConfiguration, type WarmPrepareSpeculation } from "../services/heartbeat/warm-prepare-speculation.js";
import { WarmTurnPrepareCache } from "../services/heartbeat/warm-turn-prepare-cache.js";
import { bindHeartbeatRunnerHomeMode } from "../services/heartbeat/execution-configuration.js";
import { toolAccessService } from "../services/tool-access.js";
import { getEmbeddedPostgresTestSupport } from "./helpers/embedded-postgres.js";
import { createWarmTurnPrepareTestHarness, type WarmTurnPrepareFixture } from "./helpers/warm-turn-prepare-cache-fixture.js";

// Fork integration proof: a managed AI connection grant revoked after the warm
// prefetch has resolved its speculative runtime, and before the turn hands that
// runtime over, must never reach the turn's resolved configuration.

type ManagedAiRuntime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;
type PreparedTurn = Awaited<ReturnType<Awaited<ReturnType<typeof createWarmTurnPrepareTestHarness>>["runPrepare"]>>["prepared"];

const embeddedSupport = await getEmbeddedPostgresTestSupport();
const describeEmbedded = embeddedSupport.supported ? describe : describe.skip;

const aiBinding = { provider: "openai" as const, method: "api_key" as const, mode: "responsible_user" as const };

function runtimeCredential(runtime: ManagedAiRuntime): string | undefined {
  const env = runtime.config.env as Record<string, unknown> | undefined;
  const value = env?.OPENAI_API_KEY ?? env?.CODEX_API_KEY;
  return typeof value === "string" ? value : undefined;
}

function servedCredential(prepared: PreparedTurn): string | undefined {
  if (!prepared.prepared) return undefined;
  const env = prepared.resolvedConfig.env as Record<string, unknown>;
  const value = env.OPENAI_API_KEY ?? env.CODEX_API_KEY;
  return typeof value === "string" ? value : undefined;
}

async function aiHomeDirs(companyId: string): Promise<string[]> {
  const entries = await readdir(tmpdir(), { withFileTypes: true });
  const prefix = `paperclip-ai-${companyId}-`;
  return entries.filter((entry) => entry.isDirectory() && entry.name.startsWith(prefix)).map((entry) => entry.name);
}

describeEmbedded("warm hand-over of a managed AI runtime when the underlying grant is revoked (fork)", () => {
  let harness: Awaited<ReturnType<typeof createWarmTurnPrepareTestHarness>>;
  let db: Awaited<ReturnType<typeof createWarmTurnPrepareTestHarness>>["db"];

  beforeAll(async () => {
    harness = await createWarmTurnPrepareTestHarness("warm-handover-grant-revoked-");
    db = harness.db;
  }, 90_000);

  afterAll(async () => {
    await harness?.cleanup();
  });

  const runtimeCleanup = {
    all: [] as Array<() => Promise<void>>,
    track(runtime: ManagedAiRuntime) {
      this.all.push(() => runtime.cleanup());
    },
  };

  afterEach(async () => {
    await runtimeCleanup.all.splice(0).reduce((chain, cleanup) => chain.then(cleanup), Promise.resolve());
  });

  async function seedManagedConnection(f: WarmTurnPrepareFixture, credential: string) {
    return await aiConnectionService(db).save(f.companyId, f.userId, {
      provider: "openai",
      method: "api_key",
      ownership: "personal",
      name: "Managed OpenAI fixture",
      apiKey: credential,
      agentIds: [f.agentId],
      allAgents: false,
    }, credential);
  }

  async function prefetchWarm(f: WarmTurnPrepareFixture, cache: WarmTurnPrepareCache, run: Parameters<typeof prefetchHeartbeatWarmExecutionConfiguration>[1]["run"]) {
    const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
    const spec = prefetchHeartbeatWarmExecutionConfiguration(db, {
      run,
      agent: agent!,
      issueId: f.issueId,
      context: { issueId: f.issueId },
      responsibleUserId: f.userId,
      acceptedPlanContinuationWake: false,
      taskProjectContext: null,
      routineEnvContext: { routineId: null, env: null },
      sourceWorkspaceConfig: agent!.adapterConfig as Record<string, unknown>,
      aiBinding,
      policy: {
        trustPreset: { kind: "standard", preset: "standard", boundary: null, sourcePresets: {} },
        useIsolatedTaskDirectory: false,
        explicitTaskDirectory: false,
        requestedExecutionWorkspaceMode: "agent_default",
      },
      environment: {
        selectedEnvironmentId: null,
        selectedEnvironmentForConfig: null,
        persistedNativeExecutionInput: null,
      },
      warmPrepareCache: cache,
      bindHomeMode: bindHeartbeatRunnerHomeMode,
    });
    expect(spec).not.toBeNull();
    return spec!;
  }

  async function coldTurnAndResolvePrefetch(f: WarmTurnPrepareFixture, credential: string) {
    const cache = new WarmTurnPrepareCache();
    const acquired: ManagedAiRuntime[] = [];
    const cold = await harness.runPrepare(f, cache, {
      aiBinding,
      onManagedAiRuntimeAcquired: (runtime) => {
        acquired.push(runtime);
        runtimeCleanup.track(runtime);
      },
    });
    expect(cold.prepared.prepared).toBe(true);
    if (!cold.prepared.prepared) throw new Error("cold warm-cache preparation did not prepare");
    // The warm snapshot carries an explicitly empty secret manifest: the managed
    // AI credential is not among the run's ordinary environment secret entries.
    expect(cold.prepared.secretManifest).toEqual([]);
    expect(cache.size).toBe(1);
    for (const runtime of acquired.splice(0)) await runtime.cleanup();
    expect(await aiHomeDirs(f.companyId)).toEqual([]);

    const spec: WarmPrepareSpeculation = await prefetchWarm(f, cache, cold.run);
    // Let the prefetch's lookup and speculative runtime settle, as they do during
    // the parallel workspace/task preparation before the turn consumes the
    // speculation. consume() neither claims the speculation nor transfers the
    // runtime's ownership, so the turn's hand-over below still decides the grant.
    const consumed = await spec.consume();
    expect(consumed.lookup.hit).toBe(true);
    expect(consumed.aiRuntimePromise).not.toBeNull();
    const prefetchedRuntime = await consumed.aiRuntimePromise!;
    runtimeCleanup.track(prefetchedRuntime);
    expect(runtimeCredential(prefetchedRuntime)).toBe(credential);
    return { cache, spec, prefetchedRuntime };
  }

  it("control: an unchanged grant hands the prefetched runtime over once with no extra acquisition", async () => {
    const credential = "fixture-grant-control-credential-0123456789";
    const f = await harness.seedFixture();
    await seedManagedConnection(f, credential);
    const { cache, spec, prefetchedRuntime } = await coldTurnAndResolvePrefetch(f, credential);
    expect(await aiHomeDirs(f.companyId)).toHaveLength(1);

    const acquired: ManagedAiRuntime[] = [];
    const turn = await harness.runPrepare(f, cache, {
      aiBinding,
      prefetchedWarm: spec,
      onManagedAiRuntimeAcquired: (runtime) => {
        acquired.push(runtime);
        runtimeCleanup.track(runtime);
      },
    });
    expect(turn.prepared.prepared).toBe(true);
    expect(acquired).toHaveLength(1);
    expect(acquired[0]).toBe(prefetchedRuntime);
    expect(servedCredential(turn.prepared)).toBe(credential);
    expect(await aiHomeDirs(f.companyId)).toHaveLength(1);
    await spec.dispose();
  });

  it("does not hand a revoked grant's prefetched credential to the turn", async () => {
    const revokedCredential = "fixture-grant-revoked-credential-0123456789";
    const f = await harness.seedFixture();
    const account = await seedManagedConnection(f, revokedCredential);
    const { cache, spec } = await coldTurnAndResolvePrefetch(f, revokedCredential);

    // Revoke through the real service after the warm prefetch resolved its runtime
    // and before the turn's hand-over.
    await toolAccessService(db).revokeConnectionGrant(account.connectionId, account.grantId, {
      actorType: "user",
      actorId: f.userId,
    });
    const [grant] = await db.select({ status: connectionGrants.status }).from(connectionGrants)
      .where(eq(connectionGrants.id, account.grantId));
    expect(grant?.status).toBe("revoked");

    const acquired: ManagedAiRuntime[] = [];
    let served: string | undefined;
    let failure: unknown;
    try {
      const turn = await harness.runPrepare(f, cache, {
        aiBinding,
        prefetchedWarm: spec,
        onManagedAiRuntimeAcquired: (runtime) => {
          acquired.push(runtime);
          runtimeCleanup.track(runtime);
        },
      });
      served = servedCredential(turn.prepared);
    } catch (error) {
      failure = error;
    } finally {
      await spec.dispose();
    }

    const outcome = failure instanceof Error
      ? `turn preparation failed: ${failure.name}: ${failure.message}`
      : "turn preparation returned without error";
    expect(served, outcome).not.toBe(revokedCredential);
    expect(acquired.map(runtimeCredential)).not.toContain(revokedCredential);
    expect(acquired).toHaveLength(0);
    expect(await aiHomeDirs(f.companyId)).toEqual([]);
  });

  it("reacquires after a same-grant secret rotation even when the session epoch is preserved", async () => {
    const f = await harness.seedFixture();
    const before = "fixture-before-rotation-0123456789";
    const after = "fixture-after-rotation-0123456789";
    const account = await seedManagedConnection(f, before);
    const { cache, spec, prefetchedRuntime } = await coldTurnAndResolvePrefetch(f, before);
    const [grant] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, account.grantId));
    const ref = grant!.credentialSecretRefs.find(entry => entry.configPath === "ai.credential")!;
    await secretService(db).rotate(ref.secretId, { value: after, preserveAiSessionEpoch: true });

    const acquired: ManagedAiRuntime[] = [];
    const turn = await harness.runPrepare(f, cache, {
      aiBinding, prefetchedWarm: spec,
      onManagedAiRuntimeAcquired(runtime) {
        acquired.push(runtime);
        runtimeCleanup.track(runtime);
      },
    });
    expect(acquired).toHaveLength(1);
    expect(acquired[0] === prefetchedRuntime).toBe(false);
    expect(runtimeCredential(acquired[0]!) === after).toBe(true);
    expect(servedCredential(turn.prepared) === after).toBe(true);
    expect(await aiHomeDirs(f.companyId)).toHaveLength(1);
  });

  it("refuses a disabled connection before transferring its prefetched runtime", async () => {
    const f = await harness.seedFixture();
    const value = "fixture-disable-connection-0123456789";
    const account = await seedManagedConnection(f, value);
    const { cache, spec } = await coldTurnAndResolvePrefetch(f, value);
    const [disabled] = await db.update(toolConnections).set({ enabled: false })
      .where(eq(toolConnections.id, account.connectionId)).returning({ enabled: toolConnections.enabled });
    expect(disabled?.enabled).toBe(false);

    const acquired: ManagedAiRuntime[] = [];
    let failure: unknown;
    try {
      await harness.runPrepare(f, cache, {
        aiBinding, prefetchedWarm: spec,
        onManagedAiRuntimeAcquired(runtime) {
          acquired.push(runtime);
          runtimeCleanup.track(runtime);
        },
      });
    } catch (error) {
      failure = error;
    }
    expect(acquired).toHaveLength(0);
    expect(failure).toBeInstanceOf(ConfigurationIncompleteFailure);
    expect(await aiHomeDirs(f.companyId)).toEqual([]);
  });
});
