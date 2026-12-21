import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  environments,
  environmentLeases,
  executionWorkspaces,
  heartbeatRuns,
  issues,
  plugins,
  projects,
} from "@paperclipai/db";
import type { Environment, PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { environmentStartupReuse } from "@paperclipai/adapter-utils/startup-reuse";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { environmentService } from "../services/environments.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { recordWorkerProviderSpan } from "../services/plugin-host-services.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Real PostgreSQL, the real environment runtime, and the directory-lease sandbox provider
// worker used by the existing environment fork tests. No provider network call is made.
describe("a retained reusable sandbox is reused across tasks of the same agent", () => {
  const manager = createPluginWorkerManager();
  const pluginId = randomUUID();
  const driverKey = "directory-lease";
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let runtimeRoot: string;

  const manifest: PaperclipPluginManifestV1 = {
    id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Directory lease",
    description: "Lease a temporary working directory", author: "Paperclip", categories: ["automation"],
    capabilities: ["environment.drivers.register"], entrypoints: { worker: "directory-lease.fork.mjs" },
    environmentDrivers: [{
      driverKey, kind: "sandbox_provider", displayName: "Directory", supportsReusableLeases: true,
      configSchema: { type: "object", properties: { root: { type: "string" }, reuseLease: { type: "boolean" } } },
    }],
  };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("cross-task-reuse-");
    db = createDb(temporary.connectionString);
    runtimeRoot = await mkdtemp(join(tmpdir(), "paperclip-cross-task-reuse-"));
    await manager.startWorker(pluginId, {
      entrypointPath: join(import.meta.dirname, "fixtures", "directory-lease.fork.mjs"), manifest, config: {},
      execArgv: ["--import", import.meta.resolve("tsx")],
      instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1,
      hostHandlers: { "span.record": async (params, context) => recordWorkerProviderSpan(params, context) },
    });
    await db.insert(plugins).values({
      id: pluginId, pluginKey: manifest.id, packageName: "directory-lease", version: manifest.version,
      apiVersion: 1, categories: manifest.categories, status: "ready", manifestJson: manifest,
    });
  }, 90_000);

  afterAll(async () => {
    await manager.stopAll();
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
    if (runtimeRoot) await rm(runtimeRoot, { recursive: true, force: true });
  });

  async function seedEnvironment(label: string) {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const projectId = randomUUID();
    const environmentRoot = join(runtimeRoot, label, randomUUID());
    await mkdir(environmentRoot, { recursive: true });
    await db.insert(companies).values({
      id: companyId, name: `Cross-task reuse ${label}`, issuePrefix: `X${companyId.slice(0, 6)}`,
    });
    await db.insert(agents).values({
      id: agentId, companyId, name: "Cross-task reuse agent", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {},
    });
    await db.insert(projects).values({ id: projectId, companyId, name: `Cross-task reuse project ${label}` });
    const [environment] = await db.insert(environments).values({
      name: `Cross-task reuse environment ${label}`, driver: "sandbox", status: "active",
      config: { provider: driverKey, root: environmentRoot, reuseLease: true },
    }).returning();
    return { companyId, agentId, projectId, environment: environment!, environmentRoot };
  }

  async function seedTask(
    fixture: Awaited<ReturnType<typeof seedEnvironment>>,
    label: string,
  ) {
    const issueId = randomUUID();
    const workspaceId = randomUUID();
    const runId = randomUUID();
    const branchName = `task-${label}`;
    await db.insert(issues).values({
      id: issueId, companyId: fixture.companyId, projectId: fixture.projectId,
      identifier: `REUSE-${label}`, title: `Task ${label}`, status: "in_progress",
      assigneeAgentId: fixture.agentId,
    });
    await db.insert(executionWorkspaces).values({
      id: workspaceId, companyId: fixture.companyId, projectId: fixture.projectId,
      sourceIssueId: issueId, mode: "isolated_workspace", strategyType: "git_worktree",
      name: `Task ${label} worktree`, status: "active", providerType: "cloud_sandbox",
      providerRef: driverKey, branchName, baseRef: "main",
      cwd: join(fixture.environmentRoot, "worktrees", branchName), metadata: {},
    });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId: fixture.companyId, agentId: fixture.agentId, status: "running",
      runtimeMode: "native", nativeIssueId: issueId, invocationSource: "assignment",
      contextSnapshot: { issueId, executionWorkspaceId: workspaceId },
    }).returning();
    return { issueId, workspaceId, runId, branchName };
  }

  function acquire(
    fixture: Awaited<ReturnType<typeof seedEnvironment>>,
    task: Awaited<ReturnType<typeof seedTask>>,
    extra?: { runnerTaskResumeSessionId?: string | null },
  ) {
    return environmentRuntimeService(db, { pluginWorkerManager: manager }).acquireRunLease({
      companyId: fixture.companyId,
      agentId: fixture.agentId,
      issueId: task.issueId,
      environment: fixture.environment as unknown as Environment,
      adapterType: "paperclip_runner",
      heartbeatRunId: task.runId,
      persistedExecutionWorkspace: { id: task.workspaceId, mode: "isolated_workspace" },
      ...extra,
    });
  }

  async function settleRetained(
    fixture: Awaited<ReturnType<typeof seedEnvironment>>,
    task: Awaited<ReturnType<typeof seedTask>>,
    leaseId: string,
  ) {
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const released = await runtime.releaseRunLeases(task.runId);
    expect(released[0]?.lease.status).toBe("released");
    const retained = await environmentService(db).releaseLease(leaseId, "retained", { cleanupStatus: "success" });
    expect(retained?.status).toBe("retained");
    const [row] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
    expect(row?.status).toBe("retained");
    expect(row?.heartbeatRunId).toBe(task.runId);
    expect(row?.executionWorkspaceId).toBe(task.workspaceId);
    return row!;
  }

  it("RED: a new task reuses the idle retained box with a new worktree, leaving task 1's files untouched", async () => {
    const fixture = await seedEnvironment("reuse");
    const taskOne = await seedTask(fixture, "one");
    const first = await acquire(fixture, taskOne);
    expect(first.lease.leasePolicy).toBe("reuse_by_environment");
    expect(first.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "created" });
    const boxPath = join(fixture.environmentRoot, first.lease.providerLeaseId!);
    // A box retained from task 1 already has task 1's isolated worktree and clones.
    const taskOneWorktree = join(boxPath, "worktrees", "task-one");
    const taskOneFile = join(taskOneWorktree, "owned.ts");
    await mkdir(taskOneWorktree, { recursive: true });
    await writeFile(taskOneFile, "// task one owned file\n");
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, taskOne.runId));
    await settleRetained(fixture, taskOne, first.lease.id);

    const taskTwo = await seedTask(fixture, "two");
    const second = await acquire(fixture, taskTwo);
    const acquisition = second.lease.metadata?.sandboxLeaseAcquisition as { outcome: string; reason?: string };
    // This is the same evidence the run log prints as "startup reuse: environment (reused)".
    expect(environmentStartupReuse({
      kind: "sandbox", transport: "sandbox", sandboxLeaseAcquisition: acquisition,
    })).toEqual({ state: "reused", reason: "verified_reuse" });
    expect(acquisition).toMatchObject({ outcome: "resumed" });

    // Same idle box, rebound to task 2's NEW isolated workspace (new worktree and branch),
    // rather than a fresh provider allocation.
    expect(second.lease.providerLeaseId).toBe(first.lease.providerLeaseId);
    expect(second.lease.executionWorkspaceId).toBe(taskTwo.workspaceId);
    expect(second.lease.executionWorkspaceId).not.toBe(taskOne.workspaceId);
    expect(second.lease.metadata?.reusableSandboxLease).toMatchObject({
      executionWorkspaceId: taskTwo.workspaceId,
    });
    const [taskTwoWorkspace] = await db.select().from(executionWorkspaces)
      .where(eq(executionWorkspaces.id, taskTwo.workspaceId));
    expect(taskTwoWorkspace?.branchName).toBe(taskTwo.branchName);
    expect(taskTwoWorkspace?.branchName).not.toBe(taskOne.branchName);

    // Task 1's files and workspace are untouched; the retained box was not destroyed.
    expect(await readFile(taskOneFile, "utf8")).toBe("// task one owned file\n");
    expect(await readFile(join(boxPath, "released"), "utf8")).toBe(taskOne.runId);
    await stat(boxPath);
    await expect(stat(`${boxPath}.retired`)).rejects.toThrow();
    const [taskOneWorkspace] = await db.select().from(executionWorkspaces)
      .where(eq(executionWorkspaces.id, taskOne.workspaceId));
    expect(taskOneWorkspace?.branchName).toBe(taskOne.branchName);
    expect(taskOneWorkspace?.status).toBe("active");
  }, 60_000);

  it("GREEN: two concurrent new tasks never claim the same retained box", async () => {
    const fixture = await seedEnvironment("concurrent");
    const first = await seedTask(fixture, "first");
    const acquired = await acquire(fixture, first);
    const boxPath = join(fixture.environmentRoot, acquired.lease.providerLeaseId!);
    const firstWorktree = join(boxPath, "worktrees", "task-first");
    await mkdir(firstWorktree, { recursive: true });
    await writeFile(join(firstWorktree, "owned.ts"), "// concurrent task one\n");
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, first.runId));
    await settleRetained(fixture, first, acquired.lease.id);

    const taskA = await seedTask(fixture, "alpha");
    const taskB = await seedTask(fixture, "beta");
    const results = await Promise.all([acquire(fixture, taskA), acquire(fixture, taskB)]);
    const providerIds = results.map(result => result.lease.providerLeaseId);
    expect(new Set(providerIds).size).toBe(2);
    expect(providerIds).toContain(acquired.lease.providerLeaseId);
    expect(results.map(result => result.lease.executionWorkspaceId).sort())
      .toEqual([taskA.workspaceId, taskB.workspaceId].sort());
    // Exactly one acquired by resuming the old box; the other started fresh.
    const outcomes = results.map(result => (result.lease.metadata?.sandboxLeaseAcquisition as { outcome: string }).outcome).sort();
    expect(outcomes).toEqual(["created", "resumed"]);
    expect(await readFile(join(firstWorktree, "owned.ts"), "utf8")).toBe("// concurrent task one\n");
  }, 60_000);

  it("CONTROL: a restore workspace still gets its own box", async () => {
    const fixture = await seedEnvironment("restore");
    const first = await seedTask(fixture, "origin");
    const acquired = await acquire(fixture, first);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, first.runId));
    await settleRetained(fixture, first, acquired.lease.id);

    const restored = await seedTask(fixture, "restore");
    const restoredRun = randomUUID();
    const restoreWorkspace = randomUUID();
    const restoreIssue = randomUUID();
    await db.insert(issues).values({
      id: restoreIssue, companyId: fixture.companyId, projectId: fixture.projectId,
      identifier: "REUSE-restore-2", title: "Restore task", status: "in_progress",
      assigneeAgentId: fixture.agentId,
    });
    await db.insert(executionWorkspaces).values({
      id: restoreWorkspace, companyId: fixture.companyId, projectId: fixture.projectId,
      sourceIssueId: restoreIssue, mode: "isolated_workspace", strategyType: "git_worktree",
      name: "Restore worktree", status: "active", providerType: "cloud_sandbox",
      providerRef: "directory-lease", branchName: "task-restore", baseRef: "main",
      cwd: join(fixture.environmentRoot, "worktrees", "task-restore"),
      metadata: { remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 2, snapshotId: randomUUID(),
        source: { kind: "empty" }, location: {
          environmentId: fixture.environment.id, leaseId: randomUUID(),
          providerLeaseId: acquired.lease.providerLeaseId, remoteCwd: "/tmp/restored",
        },
        writerRunId: restoredRun, dirty: false,
      } },
    });
    await db.insert(heartbeatRuns).values({
      id: restoredRun, companyId: fixture.companyId, agentId: fixture.agentId, status: "running",
      runtimeMode: "native", nativeIssueId: restoreIssue, invocationSource: "assignment",
      contextSnapshot: { issueId: restoreIssue, executionWorkspaceId: restoreWorkspace },
    }).returning();
    const restoreTask = { issueId: restoreIssue, workspaceId: restoreWorkspace, runId: restoredRun, branchName: "task-restore" };
    const result = await acquire(fixture, restoreTask);
    expect(result.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "created" });
    expect(result.lease.providerLeaseId).not.toBe(acquired.lease.providerLeaseId);
    void restored;
  }, 60_000);

  it("CONTROL: a kept-conversation resume does not reuse another task's box", async () => {
    const fixture = await seedEnvironment("conversation");
    const first = await seedTask(fixture, "conversation-one");
    const acquired = await acquire(fixture, first);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, first.runId));
    await settleRetained(fixture, first, acquired.lease.id);

    const resumed = await seedTask(fixture, "conversation-two");
    const result = await acquire(fixture, resumed, { runnerTaskResumeSessionId: randomUUID() });
    expect(result.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "created" });
    expect(result.lease.providerLeaseId).not.toBe(acquired.lease.providerLeaseId);
  }, 60_000);

  it("CONTROL: a retained box whose recorded run is still running is not taken", async () => {
    const fixture = await seedEnvironment("busy");
    // A run has not finished yet; its box must not become another task's workspace.
    const busyTask = await seedTask(fixture, "busy");
    const busy = await acquire(fixture, busyTask);
    const boxPath = join(fixture.environmentRoot, busy.lease.providerLeaseId!);
    const busyWorktree = join(boxPath, "worktrees", "task-busy");
    await mkdir(busyWorktree, { recursive: true });
    await writeFile(join(busyWorktree, "in-flight.ts"), "// still owned by task busy\n");
    await settleRetained(fixture, busyTask, busy.lease.id);
    const [runningRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, busyTask.runId));
    expect(runningRun?.status).toBe("running");

    const nextTask = await seedTask(fixture, "next");
    const next = await acquire(fixture, nextTask);
    expect(next.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "created" });
    expect(next.lease.providerLeaseId).not.toBe(busy.lease.providerLeaseId);
    expect(next.lease.executionWorkspaceId).toBe(nextTask.workspaceId);

    // The busy box, its files and its retained lease are left alone.
    expect(await readFile(join(busyWorktree, "in-flight.ts"), "utf8")).toBe("// still owned by task busy\n");
    const [busyLease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, busy.lease.id));
    expect(busyLease?.status).toBe("retained");
    expect(busyLease?.executionWorkspaceId).toBe(busyTask.workspaceId);
    const [stillRunning] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, busyTask.runId));
    expect(stillRunning?.status).toBe("running");
  }, 60_000);
});
