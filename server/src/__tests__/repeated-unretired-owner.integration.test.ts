import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import {
  agents,
  companies,
  createDb,
  environmentLeases,
  environments,
  executionWorkspaces,
  executionWorkspaceSnapshots,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  plugins,
  projects,
} from "@paperclipai/db";
import type { Environment } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { resolveRunnerEnvironmentForRun } from "../services/runner-environment-lifecycle.js";
import { preparePredecessorRetirementFallback } from "../services/heartbeat/predecessor-retirement-fallback.js";
import { NativePredecessorRetirementUnprovenError } from "../services/native-runtime/predecessor-retirement.js";
import type { PluginWorkerManager } from "../services/plugin-worker-manager.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * A run that cannot retire the warm Runner its failed predecessor left on a reused sandbox asks for a fresh
 * sandbox. Without the predecessor's harness backup, the next acquisition resumes the same sandbox, which
 * refuses again. One such refusal keeps today's resume; when the same predecessor's Runner refuses again, the
 * next run starts on a fresh sandbox from the committed save, and its session is named a start-over.
 */
suite("a reused sandbox whose failed predecessor's Runner cannot be retired", () => {
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-repeated-unretired-owner-");
    db = createDb(temporary.connectionString);
  }, 60_000);

  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  /** A company whose agent works a task on a warm sandbox from a reusable sandbox provider. */
  async function warmSandboxTask() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID();
    const pluginId = randomUUID(), projectId = randomUUID(), workspaceId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Fresh sandbox", issuePrefix: `FS${companyId.slice(0, 4)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write it", status: "in_progress", assigneeAgentId: agentId });
    const config = { provider: "fake-plugin", image: "fake:test", timeoutMs: 1234, reuseLease: true };
    await db.insert(plugins).values({ id: pluginId, pluginKey: "acme.reusable-sandbox-provider",
      packageName: "@acme/reusable-sandbox-provider", version: "1.0.0", apiVersion: 1, categories: ["automation"],
      manifestJson: { id: "acme.reusable-sandbox-provider", apiVersion: 1, version: "1.0.0", displayName: "Reusable sandboxes",
        description: "Test provider", author: "Paperclip", categories: ["automation"],
        capabilities: ["environment.drivers.register"], entrypoints: { worker: "dist/worker.js" },
        environmentDrivers: [{ driverKey: "fake-plugin", kind: "sandbox_provider", displayName: "Fake Plugin",
          supportsReusableLeases: true, configSchema: { type: "object", properties: { image: { type: "string" },
            timeoutMs: { type: "number" }, reuseLease: { type: "boolean" } } } }] },
      status: "ready", installOrder: 1, updatedAt: new Date() } as never);
    const [environmentRow] = await db.insert(environments).values({ id: environmentId, name: `Sandbox ${environmentId}`,
      driver: "sandbox", status: "active", config }).returning();
    await db.insert(projects).values({ id: projectId, companyId, name: "Project", status: "active" });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, projectId, mode: "shared_workspace",
      strategyType: "project_primary", name: "Task workspace", status: "active", providerType: "local_fs" });
    const environment = { ...environmentRow!, envVars: {} } as unknown as Environment;
    return { companyId, agentId, issueId, workspaceId, environment };
  }

  async function run(task: Awaited<ReturnType<typeof warmSandboxTask>>, fields: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
    const [row] = await db.insert(heartbeatRuns).values({ companyId: task.companyId, agentId: task.agentId,
      nativeIssueId: task.issueId, runtimeMode: "native", status: "running", contextSnapshot: { issueId: task.issueId },
      ...fields }).returning();
    return row!.id;
  }

  it("starts on a fresh sandbox, keeping the old one, once the same Runner refuses again, and names the start-over", async () => {
    const task = await warmSandboxTask();
    const resumed: string[] = [];
    let created = 0;
    const call = vi.fn(async (_pluginId: string, method: string, input: any) => {
      if (method === "environmentAcquireLease") return { providerLeaseId: `box-${++created}`, metadata: { remoteCwd: "/workspace" } };
      if (method === "environmentResumeLease") {
        resumed.push(input.providerLeaseId);
        return { providerLeaseId: input.providerLeaseId, metadata: { remoteCwd: "/workspace", creationOperationId: randomUUID() } };
      }
      if (["environmentReleaseLease", "environmentStopLease", "environmentDestroyLease"].includes(method)) {
        return { providerLeaseId: input.providerLeaseId, state: method === "environmentDestroyLease" ? "destroyed" : "stopped" };
      }
      throw new Error(`Unexpected provider method: ${method}`);
    });
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: { isRunning: () => true, call,
      getWorker: () => ({ supportedMethods: ["environmentResumeLease", "environmentReleaseLease", "environmentStopLease",
        "environmentDestroyLease"] }) } as unknown as PluginWorkerManager });
    const environment = resolveRunnerEnvironmentForRun(task.environment, "paperclip_runner", { lifecycleMode: "warm" },
      undefined, "selected-account:generation");
    const acquire = (heartbeatRunId: string) => runtime.acquireRunLease({ companyId: task.companyId, agentId: task.agentId,
      issueId: task.issueId, adapterType: "paperclip_runner", environment, heartbeatRunId,
      persistedExecutionWorkspace: { id: task.workspaceId, mode: "shared_workspace" as const } });

    // The predecessor talked with the agent on box-1, then failed with no result; its Runner keeps holding box-1.
    const previousSession = randomUUID();
    const predecessor = await run(task, { nativeSessionId: previousSession });
    const first = await acquire(predecessor);
    expect(first.lease.providerLeaseId).toBe("box-1");
    await runtime.releaseRunLeases(predecessor, "released", undefined, "stop_and_retain");
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "setup_failed", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, predecessor));
    await db.insert(nativeRunFinalizations).values({ runId: predecessor, companyId: task.companyId, issueId: task.issueId,
      phase: "terminal_failure" });
    // Its work is saved: a clean workspace whose saved version is a committed snapshot of box-1.
    const snapshotId = randomUUID();
    await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId: task.companyId,
      executionWorkspaceId: task.workspaceId, sourceOperationId: randomUUID(), generation: 1, epoch: 1, status: "committed" });
    await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1",
      epoch: 1, snapshotId, source: { kind: "empty" }, location: { environmentId: task.environment.id, leaseId: first.lease.id,
        providerLeaseId: "box-1", remoteCwd: "/workspace" }, writerRunId: null, dirty: false } } })
      .where(eq(executionWorkspaces.id, task.workspaceId));

    /** A run resumes the box, is refused by the predecessor's Runner before any provider work, and asks for a fresh box. */
    const refused = async (owner = predecessor) => {
      const id = await run(task);
      const lease = await acquire(id);
      await preparePredecessorRetirementFallback(db, { id, companyId: task.companyId },
        new NativePredecessorRetirementUnprovenError(owner, lease.lease.providerLeaseId,
          new Error("runner_port_holder_owner_not_settled")));
      await runtime.releaseRunLeases(id, "released", undefined, "stop_and_retain");
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "adapter_failed", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, id));
      return lease.lease.providerLeaseId;
    };
    // Another failed run's Runner refused once here before: that is not this Runner refusing again.
    const other = await run(task, { status: "failed", errorCode: "setup_failed", finishedAt: new Date() });
    expect(await refused(other), "another Runner's refusal resumes box-1").toBe("box-1");
    expect(await refused(), "the first attempt resumes box-1").toBe("box-1");
    expect(await refused(), "one refusal keeps today's resume").toBe("box-1");

    // The same Runner refused twice: the next run starts on a fresh box restored from the committed save.
    // Admission has already bound the new run's own session id.
    const next = await run(task, { nativeSessionId: randomUUID() });
    const lease = await acquire(next);
    expect(lease.lease.providerLeaseId, "a fresh box").toBe("box-2");
    expect(resumed).toEqual(["box-1", "box-1", "box-1"]);
    const oldLeases = await db.select({ status: environmentLeases.status }).from(environmentLeases)
      .where(eq(environmentLeases.providerLeaseId, "box-1"));
    expect(oldLeases.map((row) => row.status), "box-1 is kept, never destroyed").not.toContain("pending_cleanup");
    expect(call.mock.calls.filter(([, method]) => method === "environmentDestroyLease")).toEqual([]);

    const [started] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, next));
    expect(started?.profile?.sessionContinuity, "the new session is a named start-over").toMatchObject({
      freshWithPriorConversation: true, reason: "the previous box could not be resumed",
      previousNativeSessionId: previousSession });
  }, 60_000);
});
