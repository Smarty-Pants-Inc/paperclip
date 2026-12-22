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
  budgetPolicies,
  budgetReservations,
  companies,
  completionContracts,
  costEvents,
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
  sandboxCreationOperations,
  type Db,
} from "@paperclipai/db";
import type { Environment, EnvironmentLease } from "@paperclipai/shared";
import { JsonRpcCallError } from "@paperclipai/plugin-sdk";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { reserveRunBudget } from "./budget-reservations.js";
import { environmentRunOrchestrator } from "./environment-run-orchestrator.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { heartbeatService } from "./heartbeat.js";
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
    /** The old box was kept running for the next turn (a warm release) and is still running. */
    running?: boolean;
    /** The unretired owner launched its Runner, so its session is on the old box. */
    ownerLaunched?: boolean;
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
      ...(options.ownerLaunched ? { processPid: 4242 } : {}),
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
      status: options.running ? "retained" : "released",
      ...(options.running ? { cleanupStatus: "success" } : {}),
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
        ...(options.running ? { warmSandboxIdleTimeoutMs: 1_800_000 } : {}),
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
      companyId, agentId, issueId, projectId, environmentId, workspaceId, leaseId, snapshotId, pluginId,
      predecessorRunId, failedRunId, nextRunId, oldProviderLeaseId, environment,
      lease: lease! as EnvironmentLease, predecessorRun,
    };
  }

  function pluginWorker(pluginId: string, oldProviderLeaseId: string, options: {
    created?: string[];
    resumeError?: unknown;
    acquireError?: unknown;
    /** Runs while the provider makes the sandbox. */
    whileCreating?: () => Promise<unknown>;
    /** The provider has no way to stop a sandbox. */
    withoutStop?: boolean;
  } = {}) {
    const calls: Array<{ method: string; params: Record<string, unknown> }> = [];
    const call = vi.fn(async (_pluginId: string, method: string, params: Record<string, unknown>) => {
      calls.push({ method, params });
      if (method === "environmentResumeLease") {
        if (options.resumeError) throw options.resumeError;
        return { providerLeaseId: params.providerLeaseId, metadata: { remoteCwd: "/workspace" } };
      }
      if (method === "environmentAcquireLease") {
        if (options.acquireError) throw options.acquireError;
        await options.whileCreating?.();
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
        "environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease", ...(options.withoutStop ? [] : ["environmentStopLease"]),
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

  // ---------------------------------------------------------------------------
  // Round 2: admission before the second box, and an end for the kept one.
  // ---------------------------------------------------------------------------

  type Fixture = Awaited<ReturnType<typeof fixture>>;

  /** A company budget of 100 cents that estimates 60 cents for each run. */
  async function budget(f: Fixture) {
    await db.insert(budgetPolicies).values({
      companyId: f.companyId, scopeType: "company", scopeId: f.companyId, windowKind: "calendar_month_utc",
      amount: 100, reservationCents: "60",
    });
  }

  async function spendWholeBudget(f: Fixture) {
    await budget(f);
    await db.insert(costEvents).values({
      companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, provider: "made-up", model: "made-up",
      costCents: 100, occurredAt: new Date(),
    });
  }

  /** Another unfinished run holds 60 of the 100 cents, so this run's 60 do not fit. */
  async function reserveBudgetForAnotherRun(f: Fixture) {
    await budget(f);
    const otherRunId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: otherRunId, companyId: f.companyId, agentId: f.agentId, status: "running", invocationSource: "assignment",
      contextSnapshot: {}, startedAt: new Date(),
    });
    await db.insert(budgetReservations).values({
      companyId: f.companyId, runId: otherRunId, agentId: f.agentId, amountCents: "60", providerStartedAt: new Date(),
    });
  }

  /** Everything the kept box and its saved files rest on. */
  async function custody(f: Fixture) {
    return {
      leases: await db.select().from(environmentLeases).where(eq(environmentLeases.companyId, f.companyId))
        .orderBy(environmentLeases.id),
      workspace: await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId)),
      snapshots: await db.select().from(executionWorkspaceSnapshots)
        .where(eq(executionWorkspaceSnapshots.executionWorkspaceId, f.workspaceId)),
      creations: await db.select().from(sandboxCreationOperations)
        .where(eq(sandboxCreationOperations.companyId, f.companyId)),
      kept: await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
        eq(activityLog.action, "environment.lease_replacement_kept"))),
    };
  }

  const refusalOf = async (work: Promise<unknown>) => {
    const error = await work.then(() => null, (thrown: unknown) => thrown) as (Error & { status?: number }) | null;
    return error && { name: error.name, status: error.status, message: error.message };
  };

  async function row(id: string) {
    const [found] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, id));
    return found!;
  }

  async function sweep(workerManager: PluginWorkerManager) {
    const environmentRuntime = environmentRuntimeService(db, { pluginWorkerManager: workerManager });
    await heartbeatService(db, { environmentRuntime, pluginWorkerManager: workerManager })
      .sweepPendingCleanupLeases({ backoffMs: 5 * 60_000 });
    return environmentRuntime;
  }

  it.each([
    ["the budget is spent", spendWholeBudget, "Company is paused because its budget hard-stop was reached."],
    ["other unfinished runs hold the budget", reserveBudgetForAnotherRun, "Available budget is reserved by unfinished runs"],
  ] as const)("creates no second box when %s: the old box and its snapshot stay, and the run gets the fresh start's refusal",
    async (_name, exhaust, reason) => {
      const f = await fixture({ owner: "terminal_failure", marker: true, running: true });
      await exhaust(f);
      const created: string[] = [];
      const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId, { created });
      const before = await custody(f);

      const refusal = await refusalOf(acquire(f, worker.workerManager));

      expect(created).toEqual([]);
      expect(worker.calls).toEqual([]);
      expect(await custody(f)).toEqual(before);
      // The admission a run on a fresh box meets before provider work refuses it in the same words.
      expect(refusal).toEqual({ name: "Error", status: 409, message: reason });
      expect(refusal).toEqual(await refusalOf(reserveRunBudget(db, f.companyId, f.nextRunId, f.projectId)));

      // The run's own road hands the refusal on as it is, not as a lease failure, and trying again changes nothing.
      const runtime = environmentRuntimeService(db, { pluginWorkerManager: worker.workerManager });
      expect(await refusalOf(environmentRunOrchestrator(db, { environmentRuntime: runtime }).acquireForRun({
        companyId: f.companyId, selectedEnvironmentId: f.environmentId, localEnvironmentId: randomUUID(),
        adapterType: "paperclip_runner", adapterConfig: { lifecycleMode: "warm" }, issueId: f.issueId,
        heartbeatRunId: f.nextRunId, agentId: f.agentId,
        persistedExecutionWorkspace: { id: f.workspaceId, mode: "shared_workspace" }, executionWorkspaceSettings: null,
      }))).toEqual(refusal);
      expect(worker.calls).toEqual([]);
      expect(await custody(f)).toEqual(before);

      // Once the budget allows it, the same run starts on one fresh box.
      await db.update(budgetPolicies).set({ amount: 1_000 }).where(eq(budgetPolicies.companyId, f.companyId));
      const acquired = await acquire(f, worker.workerManager);
      expect(created).toEqual([acquired.lease.providerLeaseId]);
    }, 60_000);

  it("creates no second box when another run takes the budget after the first check, before the provider is asked", async () => {
    const f = await fixture({ owner: "terminal_failure", marker: true, running: true });
    const created: string[] = [];
    const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId, { created });
    const before = await custody(f);
    // The run's own intent to create waits behind another writer, as behind a slow commit.
    let release = () => {}, blocked = () => {};
    const locked = new Promise<void>(resolve => { blocked = resolve; });
    const blocker = db.transaction(async tx => {
      await tx.execute(sql`lock table ${sandboxCreationOperations} in exclusive mode`);
      blocked();
      await new Promise<void>(resolve => { release = resolve; });
    });
    await locked;
    const refused = refusalOf(acquire(f, worker.workerManager));
    try {
      await vi.waitFor(async () => {
        const [waiting] = await db.execute<{ n: number }>(sql`select count(*)::int n from pg_locks where not granted and relation = 'sandbox_creation_operations'::regclass`);
        expect(waiting!.n).toBe(1);
      }, { timeout: 20_000 });
      await reserveBudgetForAnotherRun(f);
    } finally { release(); }
    await blocker;

    expect(await refused).toEqual({ name: "Error", status: 409, message: "Available budget is reserved by unfinished runs" });
    expect(created).toEqual([]);
    const after = await custody(f);
    expect({ ...after, creations: [] }).toEqual({ ...before, creations: [] });
    // Nothing was asked of the provider, so nothing waits for a person or for a sweep.
    expect(after.creations.map(operation => operation.state)).toEqual(["resolved"]);

    // The same run starts once there is room again.
    await db.update(budgetPolicies).set({ amount: 1_000 }).where(eq(budgetPolicies.companyId, f.companyId));
    expect((await acquire(f, worker.workerManager)).lease.providerLeaseId).toBe(created[0]);
  }, 60_000);

  it("destroys the second box when another run takes the budget while the provider makes it", async () => {
    const f = await fixture({ owner: "terminal_failure", marker: true, running: true, ownerLaunched: true });
    const created: string[] = [];
    const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId, { created, whileCreating: () => reserveBudgetForAnotherRun(f) });
    const old = await row(f.leaseId);

    expect(await refusalOf(acquire(f, worker.workerManager)))
      .toEqual({ name: "Error", status: 409, message: "Available budget is reserved by unfinished runs" });
    expect(created).toHaveLength(1);
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.nextRunId));
    await sweep(worker.workerManager);

    // The new box is gone, the old one and its lease are as they were.
    expect(worker.calls.map(call => [call.method, call.params.providerLeaseId])).toEqual([
      ["environmentAcquireLease", undefined], ["environmentDestroyLease", created[0]],
    ]);
    expect(await row(f.leaseId)).toEqual(old);
    expect((await custody(f)).kept).toEqual([]);
  }, 60_000);

  it("makes no second box while the old one runs and the provider can't stop it", async () => {
    const f = await fixture({ owner: "terminal_failure", marker: true, running: true });
    const created: string[] = [];
    const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId, { created, withoutStop: true });

    expect((await acquire(f, worker.workerManager)).lease.providerLeaseId).toBe(f.oldProviderLeaseId);

    expect(created).toEqual([]);
    expect(worker.calls.map(call => call.method)).toEqual(["environmentResumeLease"]);
    expect((await custody(f)).kept).toEqual([]);
  }, 60_000);

  it("leaves the old box as it is when the provider has no capacity for the fresh one", async () => {
    const f = await fixture({ owner: "terminal_failure", marker: true, running: true });
    const acquireError = new JsonRpcCallError({ code: -32000, message: "sandbox quota reached", data: { httpStatus: 429 } });
    const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId, { acquireError });
    const before = await custody(f);

    await expect(acquire(f, worker.workerManager)).rejects.toBe(acquireError);

    expect(worker.calls.map(call => call.method)).toEqual(["environmentAcquireLease"]);
    const after = await custody(f);
    expect({ ...after, creations: [] }).toEqual({ ...before, creations: [] });
  }, 60_000);

  it("creates one fresh box, stops the kept one, and never resumes it", async () => {
    const f = await fixture({ owner: "terminal_failure", marker: true, running: true, ownerLaunched: true });
    const created: string[] = [];
    const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId, { created });

    const acquired = await acquire(f, worker.workerManager);
    expect(created).toEqual([acquired.lease.providerLeaseId]);
    await sweep(worker.workerManager);

    // Stopped once, with its disk kept; nothing resumed or destroyed it.
    expect(worker.calls.map(call => [call.method, call.params.providerLeaseId])).toEqual([
      ["environmentAcquireLease", undefined],
      ["environmentStopLease", f.oldProviderLeaseId],
    ]);
    const kept = await row(f.leaseId);
    expect(kept).toMatchObject({
      status: "released", cleanupStatus: "success", leasePolicy: "reuse_by_environment",
      metadata: {
        remoteExecutionTermination: { state: "stopped", providerLeaseId: f.oldProviderLeaseId },
        reusableSandboxKeptAfterReplacement: { runId: f.nextRunId, replacementLeaseId: acquired.lease.id },
      },
    });
    expect((await row(acquired.lease.id)).status).toBe("active");

    // The task's next run takes the fresh box again, never the kept one.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.nextRunId));
    await db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() })
      .where(eq(environmentLeases.id, acquired.lease.id));
    const laterRunId = randomUUID();
    await db.insert(heartbeatRuns).values({
      id: laterRunId, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, nativeIssueId: f.issueId,
      status: "running", runtimeMode: "native", invocationSource: "assignment", contextSnapshot: { issueId: f.issueId },
      startedAt: new Date(),
    });
    const later = await acquire({ ...f, nextRunId: laterRunId }, worker.workerManager);
    expect(later.lease.providerLeaseId).toBe(created[0]);
    expect(worker.calls.at(-1)).toMatchObject({ method: "environmentResumeLease", params: { providerLeaseId: created[0] } });
    expect(created).toHaveLength(1);
  }, 60_000);

  it.each([
    ["destroys the kept box when its task ends", false],
    ["keeps the kept box stopped when its task ends while it holds the owner's only session copy", true],
  ] as const)("%s, as any other released box", async (_name, ownerLaunched) => {
    const f = await fixture({ owner: "terminal_failure", marker: true, running: true, ownerLaunched });
    const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId);
    await acquire(f, worker.workerManager);
    const runtime = await sweep(worker.workerManager);
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, f.issueId));

    await runtime.destroyReusableSandboxLeases({ companyId: f.companyId, issueId: f.issueId });

    const destroyed = worker.calls.filter(call => call.method === "environmentDestroyLease").map(call => call.params.providerLeaseId);
    expect(destroyed).toEqual(ownerLaunched ? [] : [f.oldProviderLeaseId]);
    expect(await row(f.leaseId)).toMatchObject(ownerLaunched
      ? { status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } }
      : { status: "expired", cleanupStatus: "success" });
  }, 60_000);

  it("still holds a committed owner's box when its task ends, as on base", async () => {
    const f = await fixture({ owner: "committed", marker: true, running: true });
    const worker = pluginWorker(f.pluginId, f.oldProviderLeaseId);
    await acquire(f, worker.workerManager);
    const kept = await row(f.leaseId);
    const runtime = await sweep(worker.workerManager);
    await runtime.destroyReusableSandboxLeases({ companyId: f.companyId, issueId: f.issueId });
    expect(kept.status).toBe("retained");
    expect(await row(f.leaseId)).toEqual(kept);
    expect(worker.calls.map(call => call.method)).toEqual(["environmentAcquireLease"]);
  }, 60_000);
});
