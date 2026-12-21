// Fork suite. A reusable sandbox whose unretired owner ended in terminal_failure
// (no committed result) must be kept for custody and replaced by a fresh sandbox
// restored from the committed workspace snapshot, never resumed into the same
// "could not be retired" failure. Real PostgreSQL and the plugin provider test seam.
import { createHash, randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  activityLog,
  agents,
  companies,
  completionContracts,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases,
  environments,
  executionWorkspaceSnapshots,
  executionWorkspaces,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  nativeRunResults,
  plugins,
  projects,
  type Db,
} from "@paperclipai/db";
import type { Environment, EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { createEffectiveRunConfigFingerprints } from "./effective-run-config-fingerprints.js";
import { reusableSandboxReplacementPlan } from "./reusable-sandbox-resume-replacement.js";
import type { PluginWorkerManager } from "./plugin-worker-manager.js";

function stableStringify(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(stableStringify).join(",")}]`;
  if (value && typeof value === "object") {
    const record = value as Record<string, unknown>;
    return `{${Object.keys(record).sort().map(key => `${JSON.stringify(key)}:${stableStringify(record[key])}`).join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

function runtimeFingerprint(config: Record<string, unknown>) {
  return createHash("sha256").update(stableStringify({
    provider: "fake-plugin", adapterType: "paperclip_runner", config,
  })).digest("hex");
}

describe("a kept reusable sandbox whose unretired owner ended in terminal_failure (fork)", () => {
  let db: Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("reusable-sandbox-unretired-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterEach(async () => {
    await db.transaction(async tx => {
      await tx.execute(sql`set local client_min_messages = warning`);
      await tx.execute(sql`truncate companies, plugins cascade`);
    });
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  type OwnerState = "terminal_failure" | "committed" | "none";
  type SnapshotState = "committed" | "pending" | "missing";

  async function fixture(options: {
    owner: OwnerState;
    marker: boolean;
    dirty?: boolean;
    snapshot?: SnapshotState;
  }) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const projectId = randomUUID();
    const environmentId = randomUUID();
    const workspaceId = randomUUID();
    const leaseId = randomUUID();
    const snapshotId = randomUUID();
    const pluginId = randomUUID();
    const predecessorRunId = randomUUID();
    const failedRunId = randomUUID();
    const nextRunId = randomUUID();
    const oldProviderLeaseId = `kept-box-${leaseId.slice(0, 8)}`;
    const status = new Date().toISOString();
    const snapshotState = options.snapshot ?? "committed";
    const providerConfig = {
      provider: "fake-plugin",
      image: "fake:test",
      timeoutMs: 1234,
      reuseLease: true,
    };
    const leaseFingerprint = createEffectiveRunConfigFingerprints({
      lease: {
        companyId,
        environment: { id: environmentId, driver: "sandbox" },
        executionWorkspaceId: workspaceId,
        agentId,
        adapterType: "paperclip_runner",
        provider: "fake-plugin",
        providerPlugin: { id: pluginId, pluginKey: "acme.reusable-sandbox-provider", packageName: "@acme/reusable-sandbox-provider", version: "1.0.0" },
        providerConfig: { provider: "fake-plugin", image: "fake:test", timeoutMs: 1234 },
        secrets: [],
      },
      secretManifest: [],
    }).leaseFingerprint;

    await db.insert(companies).values({
      id: companyId,
      name: `Sandbox custody ${companyId.slice(0, 8)}`,
      issuePrefix: `C${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}`,
      status: "active",
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Sandbox worker",
      role: "engineer",
      status: "idle",
      adapterType: "paperclip_runner",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(environments).values({
      id: environmentId,
      name: `reusable-sandbox-${environmentId.slice(0, 8)}`,
      driver: "sandbox",
      status: "active",
      config: providerConfig,
    });
    await db.insert(plugins).values({
      id: pluginId,
      pluginKey: "acme.reusable-sandbox-provider",
      packageName: "@acme/reusable-sandbox-provider",
      version: "1.0.0",
      apiVersion: 1,
      categories: ["automation"],
      manifestJson: {
        id: "acme.reusable-sandbox-provider",
        apiVersion: 1,
        version: "1.0.0",
        displayName: "Reusable Sandbox Provider",
        description: "Test provider with reusable lease support",
        author: "Paperclip",
        categories: ["automation"],
        capabilities: ["environment.drivers.register"],
        entrypoints: { worker: "dist/worker.js" },
        environmentDrivers: [{
          driverKey: "fake-plugin",
          kind: "sandbox_provider",
          displayName: "Fake Plugin",
          supportsReusableLeases: true,
          configSchema: {
            type: "object",
            properties: {
              image: { type: "string" },
              timeoutMs: { type: "number" },
              reuseLease: { type: "boolean" },
            },
          },
        }],
      },
      status: "ready",
      installOrder: 1,
      updatedAt: new Date(),
    } as never);
    await db.insert(projects).values({ id: projectId, companyId, name: "Reusable workspace", status: "active" });
    await db.insert(issues).values({
      id: issueId, companyId, projectId, title: "Continue on a fresh sandbox", status: "in_progress",
      assigneeAgentId: agentId,
    });
    await db.insert(executionWorkspaces).values({
      id: workspaceId,
      companyId,
      projectId,
      sourceIssueId: issueId,
      mode: "shared_workspace",
      strategyType: "project_primary",
      name: "Reusable workspace",
      status: "active",
      providerType: "local_fs",
      metadata: {
        remoteWorkspace: {
          schema: "paperclip.remote-workspace.v1",
          epoch: 7,
          snapshotId: snapshotState === "missing" ? null : snapshotId,
          source: { kind: "empty" },
          location: { environmentId, leaseId, providerLeaseId: oldProviderLeaseId, remoteCwd: "/workspace" },
          writerRunId: null,
          dirty: options.dirty ?? false,
        },
      },
    });
    if (snapshotState !== "missing") {
      await db.insert(executionWorkspaceSnapshots).values({
        id: snapshotId,
        companyId,
        executionWorkspaceId: workspaceId,
        sourceOperationId: randomUUID(),
        sourceRunId: predecessorRunId,
        generation: 1,
        epoch: 7,
        status: snapshotState === "pending" ? "pending" : "committed",
        objectKey: "saved-workspace-object",
        sha256: "a".repeat(64),
        byteSize: 1,
      });
    }

    const finishedAt = new Date(Date.now() - 5 * 60_000);
    const [predecessorRun] = await db.insert(heartbeatRuns).values({
      id: predecessorRunId,
      companyId,
      agentId,
      issueId,
      nativeIssueId: issueId,
      status: options.owner === "committed" ? "succeeded" : "failed",
      runtimeMode: "native",
      invocationSource: "assignment",
      contextSnapshot: { issueId },
      createdAt: finishedAt,
      startedAt: finishedAt,
      finishedAt,
      ...(options.owner === "terminal_failure" ? { errorCode: "native_provider_terminal_failed" } : {}),
    }).returning();
    await db.insert(heartbeatRuns).values({
      id: failedRunId,
      companyId,
      agentId,
      issueId,
      nativeIssueId: issueId,
      status: "failed",
      runtimeMode: "native",
      invocationSource: "assignment",
      contextSnapshot: { issueId },
      createdAt: finishedAt,
      startedAt: finishedAt,
      finishedAt,
      errorCode: "adapter_failed",
    });
    await db.insert(heartbeatRuns).values({
      id: nextRunId,
      companyId,
      agentId,
      issueId,
      nativeIssueId: issueId,
      status: "running",
      runtimeMode: "native",
      invocationSource: "assignment",
      contextSnapshot: { issueId },
      createdAt: new Date(),
      startedAt: new Date(),
    });

    if (options.owner === "terminal_failure") {
      await db.insert(nativeRunFinalizations).values({
        companyId, issueId, runId: predecessorRunId, phase: "terminal_failure", attempt: 3,
        leaseOwner: null, leaseExpiresAt: null, resultId: null,
        failureCode: "native_provider_terminal_failed",
      });
    } else if (options.owner === "committed") {
      const contractId = randomUUID();
      const resultId = randomUUID();
      await db.insert(completionContracts).values({
        id: contractId, companyId, issueId, revision: 1, schemaVersion: "v1", policyVersion: "v1",
        risk: "low", completionAuthority: "agent", incompleteCriteriaPolicy: "block",
        contractJson: {}, canonicalSha256: "c".repeat(64), createdByActorType: "system", createdByActorId: "test",
      });
      await db.update(heartbeatRuns).set({ completionContractId: contractId })
        .where(eq(heartbeatRuns.id, predecessorRunId));
      await db.insert(nativeRunResults).values({
        id: resultId, companyId, issueId, runId: predecessorRunId, completionContractId: contractId,
        serverFingerprint: "result", schemaStatus: "accepted", resultJson: { saved: true },
        canonicalSha256: "d".repeat(64),
      });
      await db.insert(nativeRunFinalizations).values({
        companyId, issueId, runId: predecessorRunId, phase: "committed", attempt: 3,
        leaseOwner: null, leaseExpiresAt: null, resultId,
      });
    }

    // The predecessor previously owned this same provider box. Its historical
    // lease row keeps the box from being classified as never launched.
    await db.insert(environmentLeases).values({
      id: randomUUID(),
      companyId,
      environmentId,
      executionWorkspaceId: workspaceId,
      issueId,
      heartbeatRunId: predecessorRunId,
      status: "expired",
      leasePolicy: "reuse_by_environment",
      provider: "fake-plugin",
      providerLeaseId: oldProviderLeaseId,
      acquiredAt: new Date(finishedAt.getTime() - 30 * 60_000),
      lastUsedAt: new Date(finishedAt.getTime() - 10 * 60_000),
      releasedAt: new Date(finishedAt.getTime() - 10 * 60_000),
      metadata: {
        agentId,
        driver: "sandbox",
        pluginId,
        pluginKey: "acme.reusable-sandbox-provider",
        sandboxProviderPlugin: true,
        provider: "fake-plugin",
        image: providerConfig.image,
        timeoutMs: providerConfig.timeoutMs,
        reuseLease: true,
      },
    });
    const [lease] = await db.insert(environmentLeases).values({
      id: leaseId,
      companyId,
      environmentId,
      executionWorkspaceId: workspaceId,
      issueId,
      heartbeatRunId: failedRunId,
      status: "released",
      leasePolicy: "reuse_by_environment",
      provider: "fake-plugin",
      providerLeaseId: oldProviderLeaseId,
      releasedAt: finishedAt,
      lastUsedAt: finishedAt,
      metadata: {
        agentId,
        driver: "sandbox",
        pluginId,
        pluginKey: "acme.reusable-sandbox-provider",
        sandboxProviderPlugin: true,
        ...providerConfig,
        reusableSandboxLease: {
          version: 1,
          companyId,
          environmentId,
          executionWorkspaceId: workspaceId,
          agentId,
          adapterType: "paperclip_runner",
          provider: "fake-plugin",
          runtimeFingerprint: runtimeFingerprint(providerConfig),
          leaseFingerprint: {
            version: leaseFingerprint.version,
            category: leaseFingerprint.category,
            algorithm: leaseFingerprint.algorithm,
            fingerprint: leaseFingerprint.fingerprint,
          },
        },
        ...(options.marker ? {
          replaceBeforeReuse: {
            schema: "paperclip.replace-before-reuse.v1",
            runId: failedRunId,
            predecessorRunId,
            recordedAt: status,
          },
        } : {}),
      },
    }).returning();
    const [environmentRow] = await db.select().from(environments).where(eq(environments.id, environmentId));
    const environment: Environment = {
      id: environmentId,
      name: environmentRow!.name,
      description: null,
      driver: "sandbox",
      status: "active",
      config: providerConfig,
      envVars: {},
      metadata: null,
      createdAt: environmentRow!.createdAt,
      updatedAt: environmentRow!.updatedAt,
    };
    return {
      companyId, agentId, issueId, environmentId, workspaceId, leaseId, snapshotId, pluginId,
      predecessorRunId, failedRunId, nextRunId, oldProviderLeaseId, environment,
      lease: lease! as EnvironmentLease, predecessorRun,
    };
  }

  function pluginWorker(pluginId: string, oldProviderLeaseId: string, options: {
    created?: string[];
    resumeError?: unknown;
  } = {}) {
    const calls: Array<{ method: string; params: Record<string, unknown> }> = [];
    const call = vi.fn(async (_pluginId: string, method: string, params: Record<string, unknown>) => {
      calls.push({ method, params });
      if (method === "environmentResumeLease") {
        if (options.resumeError) throw options.resumeError;
        return { providerLeaseId: oldProviderLeaseId, metadata: { remoteCwd: "/workspace" } };
      }
      if (method === "environmentAcquireLease") {
        const providerLeaseId = `fresh-box-${calls.length}`;
        options.created?.push(providerLeaseId);
        return {
          providerLeaseId,
          metadata: {
            provider: "fake-plugin", image: "fake:test", timeoutMs: 1234, reuseLease: true, remoteCwd: "/workspace",
          },
        };
      }
      if (method === "environmentDestroyLease" || method === "environmentStopLease" || method === "environmentReleaseLease") {
        return { providerLeaseId: params.providerLeaseId, state: method === "environmentDestroyLease" ? "destroyed" : "stopped" };
      }
      throw new Error(`Unexpected plugin method: ${method}`);
    });
    const workerManager = {
      isRunning: (id: string) => id === pluginId,
      call,
      getWorker: () => ({ supportedMethods: [
        "environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease", "environmentStopLease",
      ] }),
    } as unknown as PluginWorkerManager;
    return { workerManager, call, calls };
  }

  async function acquire(f: Awaited<ReturnType<typeof fixture>>, workerManager: PluginWorkerManager) {
    return environmentRuntimeService(db, { pluginWorkerManager: workerManager }).acquireRunLease({
      companyId: f.companyId,
      environment: f.environment,
      issueId: f.issueId,
      agentId: f.agentId,
      adapterType: "paperclip_runner",
      heartbeatRunId: f.nextRunId,
      persistedExecutionWorkspace: { id: f.workspaceId, mode: "shared_workspace" },
    });
  }

  it("keeps the terminal_failure owner's box for custody and starts the run on a fresh box from the committed snapshot", async () => {
    const f = await fixture({ owner: "terminal_failure", marker: true });
    const created: string[] = [];
    const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId, { created });

    const acquired = await acquire(f, worker.workerManager);

    // Fresh box, never the old provider lease, and never a resume or destroy of the kept box.
    expect(acquired.lease.providerLeaseId).toBe(created[0]);
    expect(acquired.lease.providerLeaseId).not.toBe(f.oldProviderLeaseId);
    expect(acquired.lease.metadata?.sandboxLeaseAcquisition).toEqual({
      outcome: "replacement", reason: "resume_failed", cause: "native_predecessor_retirement_unproven",
    });
    expect(worker.calls.map(call => call.method)).toEqual(["environmentAcquireLease"]);

    // The old box stays in custody, marked kept, with no cleanup or destroy requested.
    const [kept] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.leaseId));
    expect(kept).toMatchObject({
      status: "released",
      cleanupStatus: null,
      providerLeaseId: f.oldProviderLeaseId,
      metadata: {
        reusableSandboxKeptAfterReplacement: {
          runId: f.nextRunId,
          replacementLeaseId: acquired.lease.id,
          recordedAt: expect.any(String),
        },
      },
    });

    // The committed workspace snapshot remains the restore source.
    const authority = (await db.select().from(executionWorkspaces)
      .where(eq(executionWorkspaces.id, f.workspaceId)))[0]!.metadata?.remoteWorkspace;
    expect(authority).toMatchObject({ snapshotId: f.snapshotId, dirty: false, writerRunId: null });
    const [snapshot] = await db.select().from(executionWorkspaceSnapshots)
      .where(eq(executionWorkspaceSnapshots.id, f.snapshotId));
    expect(snapshot?.status).toBe("committed");

    // One activity row names the kept box and the predecessor run.
    const activities = await db.select().from(activityLog).where(and(
      eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "environment.lease_replacement_kept"),
    ));
    expect(activities).toHaveLength(1);
    expect(activities[0]).toMatchObject({
      actorType: "system",
      entityType: "environment_lease",
      entityId: f.leaseId,
      runId: f.nextRunId,
      details: {
        providerLeaseId: f.oldProviderLeaseId,
        predecessorRunId: f.predecessorRunId,
        replacementLeaseId: acquired.lease.id,
      },
    });
  }, 60_000);

  it("keeps a committed owner's box as on base", async () => {
    const f = await fixture({ owner: "committed", marker: true });
    const created: string[] = [];
    const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId, { created });
    const acquired = await acquire(f, worker.workerManager);

    expect(acquired.lease.providerLeaseId).toBe(created[0]);
    expect(worker.calls.map(call => call.method)).toEqual(["environmentAcquireLease"]);
    const [kept] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.leaseId));
    expect(kept?.status).toBe("released");
    expect(kept?.metadata).toHaveProperty("reusableSandboxKeptAfterReplacement");
    const activities = await db.select().from(activityLog).where(and(
      eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "environment.lease_replacement_kept"),
    ));
    expect(activities).toHaveLength(0);
  }, 60_000);

  it.each([
    ["dirty authority", { dirty: true, snapshot: "committed" as const }],
    ["pending snapshot", { dirty: false, snapshot: "pending" as const }],
    ["no snapshot", { dirty: false, snapshot: "missing" as const }],
  ])("gives no replacement for %s, as on base: never a fresh box over unsaved files", async (_name, state) => {
    const f = await fixture({ owner: "terminal_failure", marker: true, ...state });
    const created: string[] = [];
    const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId, { created });

    const acquired = await acquire(f, worker.workerManager);

    expect(created).toEqual([]);
    expect(acquired.lease.providerLeaseId).toBe(f.oldProviderLeaseId);
    expect(worker.calls.map(call => call.method)).toEqual(["environmentResumeLease"]);
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.leaseId));
    expect(lease?.metadata).not.toHaveProperty("reusableSandboxKeptAfterReplacement");
    const activities = await db.select().from(activityLog).where(and(
      eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "environment.lease_replacement_kept"),
    ));
    expect(activities).toHaveLength(0);
  }, 60_000);

  it("gives no replacement for a provider access refusal (401/403), as on base", async () => {
    for (const status of [401, 403]) {
      const f = await fixture({ owner: "terminal_failure", marker: true });
      const denial = Object.assign(new Error(`provider refused access (${status})`), { status });
      expect(await reusableSandboxReplacementPlan({
        db,
        lease: f.lease,
        companyId: f.companyId,
        heartbeatRunId: f.nextRunId,
        executionWorkspaceId: f.workspaceId,
        adapterType: "paperclip_runner",
        cause: denial,
        unretiredOwnerRunId: f.predecessorRunId,
      })).toBeNull();
      await db.transaction(async tx => {
        await tx.execute(sql`truncate companies, plugins cascade`);
      });
    }
  });

  it("resumes the same box when there is no replace-before-reuse marker, as on base", async () => {
    const f = await fixture({ owner: "terminal_failure", marker: false });
    const created: string[] = [];
    const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId, { created });

    const acquired = await acquire(f, worker.workerManager);

    expect(created).toEqual([]);
    expect(acquired.lease.providerLeaseId).toBe(f.oldProviderLeaseId);
    expect(worker.calls.map(call => call.method)).toEqual(["environmentResumeLease"]);
    const activities = await db.select().from(activityLog).where(and(
      eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "environment.lease_replacement_kept"),
    ));
    expect(activities).toHaveLength(0);
  }, 60_000);
});
