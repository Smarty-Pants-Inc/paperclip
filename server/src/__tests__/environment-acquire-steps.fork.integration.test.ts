import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { trace } from "@opentelemetry/api";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { completionContracts, createDb, environmentLeases, environments, heartbeatRuns, issues, plugins } from "@paperclipai/db";
import type { Environment, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { environmentRunOrchestrator } from "../services/environment-run-orchestrator.js";
import { resolveEnvironmentExecutionTarget } from "../services/environment-execution-target.js";
import { resolveHeartbeatNativeLifecyclePolicy } from "../services/heartbeat/native-lifecycle.js";
import { buildNativeCompletionContract } from "../services/native-runtime/completion-contracts.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { matchesRemoteWarmExecution } from "../services/native-runtime/native-session-executor.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { warmWindowEndsAtSql } from "../services/warm-sandbox-expiry.js";
import { environmentRuntimeService, waitForSettlingReusableLease } from "../services/environment-runtime.js";
import { createRunPreparationTiming, drainRunPreparationPhases } from "../services/execution-preparation-timing.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { recordWorkerProviderSpan } from "../services/plugin-host-services.js";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";

describeEmbeddedPostgres("the host prepares a second run on an existing sandbox", () => {
  const fixture = nativeRestartFixture();
  const manager = createPluginWorkerManager();
  const pluginId = randomUUID();
  const driverKey = "directory-lease";
  const manifest: PaperclipPluginManifestV1 = {
    id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Directory lease",
    description: "Lease a temporary working directory", author: "Paperclip", categories: ["automation"],
    capabilities: ["environment.drivers.register"], entrypoints: { worker: "directory-lease.fork.mjs" },
    environmentDrivers: [{ driverKey, kind: "sandbox_provider", displayName: "Directory", supportsReusableLeases: true,
      configSchema: { type: "object", properties: { root: { type: "string" }, reuseLease: { type: "boolean" } } } },
      { driverKey: "tasks", kind: "environment_driver", displayName: "Tasks", supportsTasks: true, warmTaskVersion: 1,
        configSchema: { type: "object", properties: { root: { type: "string" } } } }],
  };
  beforeAll(async () => {
    const db = createDb(fixture.current.temporary.connectionString);
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "directory-lease",
      version: manifest.version, apiVersion: 1, categories: manifest.categories, status: "ready", manifestJson: manifest });
    await manager.startWorker(pluginId, {
      entrypointPath: join(import.meta.dirname, "fixtures", "directory-lease.fork.mjs"), manifest, config: {},
      execArgv: ["--import", import.meta.resolve("tsx")],
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1,
      hostHandlers: { "span.record": async (params, context) => recordWorkerProviderSpan(params, context) },
    });
  });
  afterAll(async () => { await manager.stopAll(); });

  it("keeps plugin task placement when the warm idle override changes", async () => {
    const { db, issueId, runId } = await fixture.seedRun("TASK");
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const [environment] = await db.insert(environments).values({ name: runId, driver: "plugin", status: "active",
      config: { pluginKey: manifest.id, driverKey: "tasks", driverConfig: { root: runtimeRoot }, runnerIdleTimeoutMs: 3_600_000 } }).returning();
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const orchestrator = environmentRunOrchestrator(db, { environmentRuntime: runtime });
    let box: string | undefined;
    for (const runnerIdleTimeoutOverrideMs of [undefined, 10_800_000, undefined]) {
      const heartbeatRunId = box ? randomUUID() : runId;
      if (box) await db.insert(heartbeatRuns).values({ id: heartbeatRunId, companyId, agentId, issueId, status: "running" });
      const { lease } = await orchestrator.acquireForRun({ companyId, agentId, issueId, heartbeatRunId,
        selectedEnvironmentId: environment!.id, localEnvironmentId: "local", managedAiCredentialIdentity: "account:generation",
        adapterType: "paperclip_runner", adapterConfig: { provider: "codex", runnerIdleTimeoutOverrideMs },
        persistedExecutionWorkspace: null, executionWorkspaceSettings: null });
      box ??= lease.providerLeaseId!;
      expect(lease.providerLeaseId).toBe(box);
      expect(lease.metadata?.runnerTaskLifecyclePolicy).toEqual({ mode: "warm", idleTimeoutMs: runnerIdleTimeoutOverrideMs ?? 3_600_000 });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, heartbeatRunId));
      await runtime.releaseRunLeases(heartbeatRunId, "released", undefined, "keep_running");
    }
  });

  it.each(["warm", "inherit"])("%s: uses the agent's warm idle override for Runner, expiry and provider on one sandbox", async runnerLifecycleMode => {
    const { db, issueId, runId, native } = await fixture.seedRun("IDLE-" + runnerLifecycleMode);
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const runtimeContext = nativeRuntimeContextFixture();
    let previous: ReturnType<typeof buildNativeExecutionInput> | undefined;
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const hour = 3_600_000;
    const [environment] = await db.insert(environments).values({ name: runId, driver: "sandbox", status: "active",
      config: { provider: driverKey, root: runtimeRoot, runnerLifecycleMode, runnerIdleTimeoutMs: hour } }).returning();
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const orchestrator = environmentRunOrchestrator(db, { environmentRuntime: runtime });
    const adapterType = "paperclip_runner";
    let box: string | undefined;
    for (const [override, expected] of [[undefined, hour], [3 * hour, 3 * hour], [undefined, hour],
      ["10800000", hour], [24 * hour + 1, hour], [24 * hour, 24 * hour], [3 * hour, null]] as const) {
      const perTurn = expected === null;
      const lifecycleMode = !perTurn && override === 3 * hour ? "warm" : undefined;
      const adapterConfig = { provider: perTurn ? "muse" : "codex", lifecycleMode, idleTimeoutMs: 123_000, runnerIdleTimeoutOverrideMs: override };
      const heartbeatRunId = box ? randomUUID() : runId;
      if (box) await db.insert(heartbeatRuns).values({ id: heartbeatRunId, companyId, agentId, nativeIssueId: issueId,
        invocationSource: "assignment", runtimeMode: "native", status: "running" });
      const acquired = await orchestrator.acquireForRun({ companyId, agentId, issueId, adapterType, adapterConfig,
        selectedEnvironmentId: environment!.id, localEnvironmentId: "local", heartbeatRunId,
        persistedExecutionWorkspace: null, executionWorkspaceSettings: null });
      const { lease } = acquired;
      const target = await resolveEnvironmentExecutionTarget({ db, companyId, adapterType, environmentRuntime: runtime,
        environment: acquired.environment, lease, leaseMetadata: lease.metadata, preResolvedSandboxConfig: acquired.preResolvedSandboxConfig });
      if (target?.kind !== "remote" || target.transport !== "sandbox") throw new Error("Expected a sandbox");
      const policy = resolveHeartbeatNativeLifecyclePolicy({ adapterType, backend: perTurn ? "muse_external" : "codex_app_server",
        agentMode: lifecycleMode, agentIdleTimeoutMs: adapterConfig.idleTimeoutMs, environmentPolicy: target.runnerLifecyclePolicy,
        managedAiSelected: false, taskOwned: false, remoteSandboxTarget: { reusableLease: lease.leasePolicy === "reuse_by_environment",
          idleTimeoutMs: target.runnerIdleTimeoutMs } });
      expect.soft(policy.idleTimeoutMs).toBe(expected);
      expect.soft(await readFile(join(runtimeRoot, lease.providerLeaseId!, "window"), "utf8")).toBe(String(expected ?? undefined));
      expect.soft(lease.metadata?.warmSandboxIdleTimeoutMs).toBe(expected ?? undefined);
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, heartbeatRunId));
      await runtime.releaseRunLeases(heartbeatRunId, "released", undefined, perTurn ? undefined : "keep_running");
      if (perTurn) continue;
      const execution = buildNativeExecutionInput({ companyId, runId: heartbeatRunId, agentId, issue: issue!,
        taskPrompt: "Continue", provider: "codex", normalizedSessionId: native.normalizedSessionId, runtimeContext,
        workspace: { id: heartbeatRunId, cwd: target.remoteCwd, repoUrl: null, repoRef: null, branchName: null },
        lifecyclePolicy: policy, completionContract: { id: contract!.id, sha256: contract!.canonicalSha256,
          schemaVersion: contract!.schemaVersion, contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
      if (previous) expect.soft(matchesRemoteWarmExecution(previous, execution)).toBe(true);
      previous = execution;
      box ??= lease.providerLeaseId!;
      expect(lease.providerLeaseId).toBe(box);
      const [row] = await db.select({ status: environmentLeases.status, used: environmentLeases.lastUsedAt, end: warmWindowEndsAtSql() })
        .from(environmentLeases).where(eq(environmentLeases.id, lease.id));
      expect(row!.status).toBe("retained");
      expect.soft(Number(row!.end) - row!.used.getTime()).toBeCloseTo(expected + 120_000, -1);
    }
  }, 60_000);

  it("polls an active predecessor, then reads the released lease's last run before resuming that same directory", async () => {
    const { db, issueId, runId } = await fixture.seedRun("ACQUIRE");
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const [environment] = await db.insert(environments).values({ name: runId, driver: "sandbox", status: "active",
      config: { provider: driverKey, root: runtimeRoot, reuseLease: true } }).returning();
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const input = { companyId, agentId, issueId, environment: environment as unknown as Environment,
      adapterType: "paperclip_runner", persistedExecutionWorkspace: null };
    const { lease } = await runtime.acquireRunLease({ ...input, heartbeatRunId: runId });
    expect(lease.leasePolicy).toBe("reuse_by_environment");
    const heartbeatRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: heartbeatRunId, companyId, agentId, nativeIssueId: issueId,
      invocationSource: "assignment", runtimeMode: "native", status: "running" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    const scope = { companyId, agentId, issueId, environmentId: environment!.id, executionWorkspaceId: null, heartbeatRunId };
    const prepare = createRunPreparationTiming(heartbeatRunId);
    // Only the arbitration deadline limits this real poll. No provider call or test timer ends it.
    const active = await prepare("workspace_environment_acquire", () => waitForSettlingReusableLease(db, {
      ...scope, arbitration: { leaseId: randomUUID(), deadlineAt: performance.now() + 600 },
    }));
    expect(active.waited).toBe(true);
    const wait = drainRunPreparationPhases(heartbeatRunId).find(phase => phase.name === "environment.acquire.settle_wait");
    expect(wait?.outcome).toBe("ok");
    expect(wait!.endedAtMs - wait!.startedAtMs).toBeGreaterThanOrEqual(250);
    const released = await runtime.releaseRunLeases(runId);
    expect(released[0]?.lease.status).toBe("released");
    expect(await prepare("workspace_environment_acquire", () => waitForSettlingReusableLease(db, scope))).toEqual({ waited: false });

    // Capture even sub-50ms steps through the same spans an OTLP exporter sees.
    const previousEndpoint = process.env.OTEL_EXPORTER_OTLP_ENDPOINT;
    const exporter = new InMemorySpanExporter();
    const provider = new TracerProvider({ spanProcessors: [new SimpleSpanProcessor({ exporter })] });
    expect(trace.setGlobalTracerProvider(provider)).toBe(true);
    process.env.OTEL_EXPORTER_OTLP_ENDPOINT = "http://127.0.0.1:1";
    try {
      const resumed = await prepare("workspace_environment_acquire", () => runtime.acquireRunLease({ ...input, heartbeatRunId }));
      expect(resumed.lease.providerLeaseId).toBe(lease.providerLeaseId);
      expect(await readFile(join(runtimeRoot, lease.providerLeaseId!, "owner"), "utf8")).toBe(heartbeatRunId);
      await provider.forceFlush();
      const steps = exporter.getFinishedSpans().map(span => span.name);
      const index = (name: string) => steps.indexOf(`environment.acquire.${name}`);
      for (const name of ["config", "snapshot_qualification", "settle_wait", "fingerprint", "pass_over", "candidates", "guards",
        "guard_export_pending", "guard_legacy_shutdown", "guard_never_launched", "last_run", "resume_rpc"]) {
        expect(index(name), name).toBeGreaterThanOrEqual(0);
      }
      // Candidate and fingerprint reads can overlap. Both must finish before the last-run lookup.
      expect(index("candidates")).toBeLessThan(index("guards"));
      expect(Math.max(index("guards"), index("fingerprint"))).toBeLessThan(index("last_run"));
      expect(index("last_run")).toBeLessThan(index("resume_rpc"));
      expect(index("create_rpc")).toBe(-1);
    } finally {
      if (previousEndpoint === undefined) delete process.env.OTEL_EXPORTER_OTLP_ENDPOINT;
      else process.env.OTEL_EXPORTER_OTLP_ENDPOINT = previousEndpoint;
      trace.disable();
      await provider.shutdown();
    }
  }, 60_000);
});
