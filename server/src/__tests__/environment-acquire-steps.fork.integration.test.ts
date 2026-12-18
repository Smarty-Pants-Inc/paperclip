import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { trace } from "@opentelemetry/api";
import { InMemorySpanExporter, SimpleSpanProcessor, TracerProvider } from "@opentelemetry/sdk-trace";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it } from "vitest";
import { environments, heartbeatRuns, plugins } from "@paperclipai/db";
import type { Environment, PaperclipPluginManifestV1 } from "@paperclipai/shared";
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
      configSchema: { type: "object", properties: { root: { type: "string" }, reuseLease: { type: "boolean" } } } }],
  };
  beforeAll(async () => {
    await manager.startWorker(pluginId, {
      entrypointPath: join(import.meta.dirname, "fixtures", "directory-lease.fork.mjs"), manifest, config: {},
      execArgv: ["--import", import.meta.resolve("tsx")],
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1,
      hostHandlers: { "span.record": async (params, context) => recordWorkerProviderSpan(params, context) },
    });
  });
  afterAll(async () => { await manager.stopAll(); });

  it("polls an active predecessor, then reads the released lease's last run before resuming that same directory", async () => {
    const { db, issueId, runId } = await fixture.seedRun("ACQUIRE");
    const { companyId, agentId, runtimeRoot } = fixture.current;
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: "directory-lease",
      version: manifest.version, apiVersion: 1, categories: manifest.categories, status: "ready", manifestJson: manifest });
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
