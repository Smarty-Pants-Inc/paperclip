import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { agents, applyPendingMigrations, companies, createDb, environments, heartbeatRuns, issues, plugins } from "@paperclipai/db";
import type { Environment } from "@paperclipai/shared";
import type { PluginWorkerManager } from "../plugin-worker-manager.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import * as timing from "../execution-preparation-timing.js";
import * as providers from "../sandbox-provider-runtime.js";

// The host's work before the provider is asked to resume a kept sandbox is named step by step, so a slow acquisition shows where it spends its time.
describe("environment acquire steps before the provider call", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    const external = resolveExternalTestDatabaseUrl("PAPERCLIP_WORKSPACE_RECOVERY_TEST_DATABASE_URL");
    if (external) { await applyPendingMigrations(external); temporary = { connectionString: external, cleanup: async () => {} }; }
    else temporary = await startEmbeddedPostgresTestDatabase("acquire-steps-");
    db = createDb(temporary.connectionString);
  }, 30_000);
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  async function seed(plugin: boolean, release = true) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), pluginId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Native warm fence", issuePrefix: `W${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep the source", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    const provider = plugin ? "native-fence-plugin" : "fake";
    if (plugin) await db.insert(plugins).values({ id: pluginId, pluginKey: `native-fence.${pluginId}`,
      packageName: "native-fence-provider", version: "1.0.0", apiVersion: 1, categories: ["automation"], status: "ready",
      manifestJson: { id: `native-fence.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Native fence provider",
        description: "Controlled lifecycle boundary", author: "Paperclip", categories: ["automation"],
        capabilities: ["environment.drivers.register"], entrypoints: { worker: "dist/worker.js" },
        environmentDrivers: [{ driverKey: provider, kind: "sandbox_provider", displayName: "Native fence", supportsReusableLeases: true,
          configSchema: { type: "object", properties: { image: { type: "string" }, reuseLease: { type: "boolean" } } } }] } });
    const [environment] = await db.insert(environments).values({ name: runId, driver: "sandbox", status: "active",
      config: { provider, image: "fake:test", reuseLease: true } }).returning();
    const providerLeaseId: string = randomUUID();
    let acquisitions = 0;
    const call = vi.fn(async (_id: string, method: string, input?: Record<string, unknown>) => {
      if (method === "environmentAcquireLease") return { providerLeaseId: acquisitions++ ? randomUUID() : providerLeaseId,
        metadata: { remoteCwd: "/work" } };
      if (method === "environmentResumeLease") return { providerLeaseId: String(input?.providerLeaseId ?? providerLeaseId), metadata: { remoteCwd: "/work" } };
      if (["environmentReleaseLease", "environmentStopLease"].includes(method)) return { providerLeaseId, state: "stopped" };
      if (method === "environmentDestroyLease") return { providerLeaseId, state: "destroyed" };
      throw new Error(method);
    });
    const worker = { isRunning: () => true, call, getWorker: () => ({ supportedMethods: ["environmentResumeLease",
      "environmentReleaseLease", "environmentStopLease", "environmentDestroyLease"] }) } as unknown as PluginWorkerManager;
    if (!plugin) {
      const original = providers.getSandboxProvider;
      vi.spyOn(providers, "getSandboxProvider").mockImplementation(key => {
        const value = original(key);
        return value && key === "fake" ? Object.assign(Object.create(value), { supportsReusableLeases: true }) : value;
      });
    }
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: worker });
    const input = { companyId, agentId, issueId, environment: environment as unknown as Environment,
      heartbeatRunId: runId, persistedExecutionWorkspace: null };
    const acquired = await runtime.acquireRunLease(input);
    if (release) await runtime.releaseRunLeases(runId, "released", undefined, "keep_running");
    const reference = { schema: "paperclip.native-workspace-sync/v3", state: "prepared", leaseId: acquired.lease.id,
      providerLeaseId: acquired.lease.providerLeaseId, workspaceId: issueId, remoteCwd: "/work", resourceDisposition: "keep_running",
      descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64), finalHostSha256: null };
    if (release) await db.update(heartbeatRuns).set({ status: "failed", runnerProfileJson: { nativeWorkspaceSync: reference } }).where(eq(heartbeatRuns.id, runId));
    const nextRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: nextRunId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    call.mockClear();
    return { runtime, input, runId, nextRunId, reference, lease: acquired.lease, call };
  }

  it("names config, fingerprint, pass-over, candidates, guards and the last-run read, in order, before the resume dispatch", async () => {
    const f = await seed(true);
    const order: string[] = [];
    const measure = vi.spyOn(timing, "measureRunPhase").mockImplementation(((phase: string, work: () => unknown) => { order.push(phase); return work(); }) as never);
    f.call.mockImplementation(async (_id: string, method: string, input?: Record<string, unknown>) => {
      order.push(`rpc:${method}`);
      if (method === "environmentResumeLease") return { providerLeaseId: String(input?.providerLeaseId), metadata: { remoteCwd: "/work" } };
      throw new Error(method);
    });
    try {
      await f.runtime.acquireRunLease({ ...f.input, heartbeatRunId: f.nextRunId });
    } catch { /* the resume outcome does not matter: the steps before it do */ }
    finally { measure.mockRestore(); }
    const before = order.slice(0, order.findIndex(step => step === "rpc:environmentResumeLease") === -1 ? order.length : order.findIndex(step => step === "rpc:environmentResumeLease"));
    const named = before.filter(step => step.startsWith("environment.acquire."));
    expect(named).toEqual(expect.arrayContaining(["environment.acquire.config_resolve", "environment.acquire.snapshot_qualification", "environment.acquire.fingerprint", "environment.acquire.pass_over",
      "environment.acquire.settle_wait", "environment.acquire.candidates", "environment.acquire.guards",
      "environment.acquire.guard_export_pending"])); // the later guards run only when this one finds nothing pending
    expect(named.indexOf("environment.acquire.config_resolve")).toBeLessThan(named.indexOf("environment.acquire.fingerprint"));
    expect(named.indexOf("environment.acquire.candidates")).toBeLessThan(named.indexOf("environment.acquire.guards"));
  });
});
