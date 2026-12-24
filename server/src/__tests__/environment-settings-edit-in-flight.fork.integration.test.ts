import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it, vi } from "vitest";
import { agentWakeupRequests, agents, authUsers, companyMemberships, environments, issueRecoveryActions } from "@paperclipai/db";
import { describeEmbeddedPostgres } from "./helpers/native-restart.js";
import { environmentService } from "../services/environments.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { heartbeatService } from "../services/heartbeat.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { prepareHeartbeatWorkspace } from "../services/heartbeat/workspace-preparation.js";
import {
  assertExecutionConfigurationCurrent,
  readExecutionConfigurationRows,
} from "../services/heartbeat/execution-configuration-fence.js";
import {
  db,
  fixture,
  leases,
  useWorkspacePreparationHarness,
} from "../services/heartbeat/__tests__/workspace-preparation-harness.js";

// Test seam for the retry fallback proof: the first workspace preparation of
// the marked wake refuses its retained workspace after an environment edit
// commits; all other calls reach the real preparation.
const retryRefusalSeam = vi.hoisted(() => ({ hook: null as null | (() => Promise<void>) }));
vi.mock("../services/heartbeat/workspace-preparation.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/heartbeat/workspace-preparation.js")>();
  return {
    ...actual,
    prepareHeartbeatWorkspace: async (...args: Parameters<typeof actual.prepareHeartbeatWorkspace>) => {
      const hook = retryRefusalSeam.hook;
      if (hook) {
        retryRefusalSeam.hook = null;
        await hook();
        throw new actual.RetryWorkspaceRefused();
      }
      return actual.prepareHeartbeatWorkspace(...args);
    },
  };
});

// Fork integration proof: a run start that has already read an environment's
// settings keeps those settings through workspace acquisition. An edit that
// lands after that read applies to later starts, including an edit that revokes
// provider access or the execution allowlist.

function sandboxConfig(image: string, provider = "fake") {
  return { provider, image, reuseLease: false };
}

async function seedSandboxEnvironment(image: string) {
  const [row] = await db.insert(environments).values({
    name: `Environment edit ${randomUUID()}`,
    driver: "sandbox",
    status: "active",
    config: sandboxConfig(image),
    envVars: { SETTINGS_REVISION: image },
  }).returning();
  return row!;
}

describeEmbeddedPostgres("environment settings edit while a run start is in flight (fork)", () => {
  useWorkspacePreparationHarness();

  async function prepareForEnvironment(
    environment: NonNullable<Awaited<ReturnType<ReturnType<typeof environmentService>["getById"]>>>,
    options: { executionMode?: "any" | "kubernetes" } = {},
  ) {
    const f = await fixture();
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: {} })
      .where(eq(agents.id, f.input.agent.id));
    f.input.agent = { ...f.input.agent, adapterType: "paperclip_runner", adapterConfig: {} };
    f.input.environment.selectedEnvironmentId = environment.id;
    f.input.environment.selectedEnvironmentForConfig = environment;
    f.input.environment.environmentResolution = { environmentId: environment.id, source: "agent" };
    f.input.policy.executionPolicy = { executionMode: options.executionMode ?? "any" };
    return f;
  }

  it("keeps the settings the start read when an edit lands before acquisition", async () => {
    const seeded = await seedSandboxEnvironment("image-before");
    const selected = await environmentService(db).getById(seeded.id);
    expect(selected?.config).toMatchObject({ provider: "fake", image: "image-before" });
    const f = await prepareForEnvironment(selected!);

    // The edit commits after the start selected its environment, before the
    // run reaches lease acquisition and box creation.
    await environmentService(db).update(seeded.id, {
      config: sandboxConfig("image-after"),
    });

    const prepared = await prepareHeartbeatWorkspace(db, f.input);
    const [lease] = await leases(f.input.run.id);
    expect(lease?.metadata).toMatchObject({ provider: "fake", image: "image-before" });
    expect(prepared.selectedEnvironment?.config).toMatchObject({ provider: "fake", image: "image-before" });
  });

  it("control: a start after the edit uses the new settings", async () => {
    const seeded = await seedSandboxEnvironment("image-before");
    await environmentService(db).update(seeded.id, {
      config: sandboxConfig("image-after"),
    });

    const fresh = await environmentService(db).getById(seeded.id);
    expect(fresh?.config).toMatchObject({ image: "image-after" });
    const f = await prepareForEnvironment(fresh!);
    const prepared = await prepareHeartbeatWorkspace(db, f.input);
    const [lease] = await leases(f.input.run.id);
    expect(lease?.metadata).toMatchObject({ provider: "fake", image: "image-after" });
    expect(prepared.selectedEnvironment?.config).toMatchObject({ provider: "fake", image: "image-after" });
  });

  it("control: an edit that revokes the box provider is refused for a later start", async () => {
    const seeded = await seedSandboxEnvironment("image-before");
    await environmentService(db).update(seeded.id, {
      config: sandboxConfig("image-after", "revoked-provider"),
    });

    const fresh = await environmentService(db).getById(seeded.id);
    const f = await prepareForEnvironment(fresh!);
    await expect(prepareHeartbeatWorkspace(db, f.input)).rejects.toThrow(
      'Sandbox provider "revoked-provider" is not registered as a built-in provider and no matching plugin is available.',
    );
    expect(await leases(f.input.run.id)).toEqual([]);
  });

  it("control: the execution allowlist refuses a later start on an environment that no longer meets it", async () => {
    const seeded = await seedSandboxEnvironment("image-before");
    const fresh = await environmentService(db).getById(seeded.id);
    const f = await prepareForEnvironment(fresh!, { executionMode: "kubernetes" });
    await expect(prepareHeartbeatWorkspace(db, f.input)).rejects.toThrow(
      "Untrusted execution on a non-Kubernetes environment is refused.",
    );
  });

  it("the dispatch configuration fence does not refuse a start for an environment edit it pinned", async () => {
    const seeded = await seedSandboxEnvironment("image-before");
    const snapshot = await readExecutionConfigurationRows(db, {
      companyId: randomUUID(),
      environmentId: seeded.id,
      projectId: null,
    });
    await environmentService(db).update(seeded.id, {
      config: sandboxConfig("image-after"),
    });
    await expect(db.transaction(async tx => {
      await assertExecutionConfigurationCurrent(tx as never, snapshot, [], 0);
    })).resolves.toBeUndefined();

    // A deleted environment is still refused: the start cannot outlive its row.
    await environmentService(db).remove(seeded.id);
    await expect(db.transaction(async tx => {
      await assertExecutionConfigurationCurrent(tx as never, snapshot, [], 0);
    })).rejects.toThrow("Configuration changed before launch");
  });
  it("refuses to use SSH host authentication after the live row turns it off before provider work", async () => {
    const f = await fixture();
    const [seeded] = await db.insert(environments).values({
      name: `SSH access ${randomUUID()}`,
      driver: "ssh",
      status: "active",
      config: { host: "fixture.invalid", username: "fixture", remoteWorkspacePath: "/workspace", useHostAuth: true },
    }).returning();
    const snapshot = await environmentService(db).getById(seeded.id);
    expect(snapshot?.config).toMatchObject({ useHostAuth: true });
    const configurationRows = await readExecutionConfigurationRows(db, {
      companyId: f.input.agent.companyId,
      environmentId: seeded.id,
      projectId: null,
    });
    await environmentService(db).update(seeded.id, {
      config: { host: "fixture.invalid", username: "fixture", remoteWorkspacePath: "/workspace", useHostAuth: false },
    });
    await expect(db.transaction(async tx => {
      await assertExecutionConfigurationCurrent(tx as never, configurationRows, [], 0);
    })).rejects.toThrow("Configuration changed before launch");
    await expect(f.envOrchestrator.resolveEnvironment({
      companyId: f.input.agent.companyId,
      selectedEnvironmentId: seeded.id,
      localEnvironmentId: f.input.environment.localEnvironment.id,
      environmentSnapshot: snapshot!,
    })).rejects.toThrow("Configuration changed before launch");
  });

  it("refuses a start whose live environment row was archived after it selected the snapshot", async () => {
    const seeded = await seedSandboxEnvironment("image-before");
    const snapshot = await environmentService(db).getById(seeded.id);
    const f = await prepareForEnvironment(snapshot!);
    await environmentService(db).update(seeded.id, { status: "archived" });
    await expect(prepareHeartbeatWorkspace(db, f.input)).rejects.toThrow("is not active (status: archived)");
    expect(await leases(f.input.run.id)).toEqual([]);
  });

  it("keeps the selected environment snapshot through a retained-workspace retry fallback", async () => {
    const f = await fixture();
    const seeded = await seedSandboxEnvironment("image-before");
    const userId = randomUUID();
    await db.insert(authUsers).values({ id: userId, name: "Retry user", email: `${userId}@example.test`,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({
      companyId: f.input.agent.companyId, principalType: "user", principalId: userId, status: "active", membershipRole: "owner",
    });
    const account = await aiConnectionService(db).save(f.input.agent.companyId, userId, {
      provider: "openai", method: "api_key", ownership: "personal", name: "Fixture account",
      apiKey: "fixture-key", agentIds: [], allAgents: true,
    }, "fixture-key");
    await db.update(agents).set({
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-6.1-sol", lifecycleMode: "per_turn" },
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "delegated",
        connectionId: account.connectionId, grantId: account.grantId } },
      defaultEnvironmentId: seeded.id,
    }).where(eq(agents.id, f.input.agent.id));
    const heartbeat = heartbeatService(db, {
      nativeSessionBackendFactory: () => { throw new Error("synthetic_native_boundary_reached"); },
      beforeRunAttempt: async (runId) => {
        const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.runId, runId)).limit(1);
        const retryIntentId = wake?.id ?? randomUUID();
        if (wake) {
          await db.update(agentWakeupRequests).set({ payload: { ...(wake.payload ?? {}), issueId: f.issue.id } })
            .where(eq(agentWakeupRequests.id, wake.id));
        } else {
          await db.insert(agentWakeupRequests).values({ id: retryIntentId, companyId: f.input.agent.companyId,
            agentId: f.input.agent.id, source: "on_demand", payload: { issueId: f.issue.id }, runId });
        }
        const sourceRunId = randomUUID();
        const generation = createSystemRecovery(sourceRunId);
        await db.insert(issueRecoveryActions).values({
          companyId: f.input.agent.companyId, sourceIssueId: f.issue.id, kind: "system_recovery",
          cause: "execution_failed", fingerprint: `retry-${runId}`, nextAction: "none",
          evidence: {
            runId: sourceRunId,
            explicitUserContinuation: { runId, readiness: { mode: "fresh_isolated_workspace",
              retryIntentId, sourceRunId, retainedSourceIds: [] } },
            systemRecovery: { ...generation, state: "exhausted", freshAttemptRunId: runId },
          },
        });
      },
    });
    retryRefusalSeam.hook = async () => {
      // The settings edit commits after execution configuration read the
      // environment and before the retry fallback reselects it.
      await environmentService(db).update(seeded.id, {
        config: sandboxConfig("image-after"),
        envVars: { SETTINGS_REVISION: "image-after" },
      });
    };
    try {
      const run = await heartbeat.wakeup(f.input.agent.id, {
        source: "on_demand", triggerDetail: "manual", requestedByActorType: "user", requestedByActorId: userId,
        contextSnapshot: { issueId: f.issue.id, responsibleUserId: userId },
      });
      expect(run).not.toBeNull();
      await vi.waitFor(async () => {
        const current = await heartbeat.getRun(run!.id);
        expect(current?.status).not.toBe("queued");
        expect(current?.status).not.toBe("running");
      }, { timeout: 15_000 });
      await heartbeat.drainActiveRunExecutions();
      const runLeases = await leases(run!.id);
      expect(runLeases.length).toBeGreaterThan(0);
      expect(runLeases[0]?.metadata).toMatchObject({ image: "image-before" });
    } finally {
      retryRefusalSeam.hook = null;
      await heartbeat.drainActiveRunExecutions();
    }
  }, 30_000);

});
