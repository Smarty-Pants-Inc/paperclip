// test-budget:allow-standalone-db: fork-only reproduction of a stopped run's first remote-workspace save waiting on the pending in-sandbox capture; the owning orchestrator unit suite stubs the prepare call and cannot reach the real save path
import { execFile } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import {
  activityLog,
  agents,
  companies,
  createDb,
  environmentLeases,
  environments,
  executionWorkspaceSnapshots,
  executionWorkspaces,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
  workspaceOperations,
} from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { Environment, EnvironmentLease } from "@paperclipai/shared";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { environmentRunOrchestrator } from "../services/environment-run-orchestrator.js";
import { readRemoteWorkspaceAuthority, reserveRemoteWorkspace } from "../services/remote-workspaces.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageService } from "../storage/types.js";

const exec = promisify(execFile);

const storageRef = vi.hoisted(() => ({ current: null as StorageService | null }));
vi.mock("../storage/index.js", () => ({
  getStorageService: () => {
    if (!storageRef.current) throw new Error("Test storage was not configured");
    return storageRef.current;
  },
}));

const targets = vi.hoisted(() => new Map<string, Extract<AdapterExecutionTarget, { transport: "sandbox" }>>());
vi.mock("../services/environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("../services/environment-execution-target.js")>();
  return {
    ...actual,
    resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
      (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input),
  };
});

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

if (!embeddedPostgresSupport.supported) {
  console.warn(
    `Skipping embedded Postgres stop-during-first-save tests on this host: ${embeddedPostgresSupport.reason ?? "unsupported environment"}`,
  );
}

type SandboxTarget = Extract<AdapterExecutionTarget, { transport: "sandbox" }>;

describeEmbeddedPostgres("a stop while a new remote workspace's first save is pending (fork)", () => {
  let stopDb: (() => Promise<void>) | null = null;
  let db!: ReturnType<typeof createDb>;
  let databaseUrl: string;
  let root: string;
  let storage: StorageService;
  let sequence = 0;

  beforeAll(async () => {
    const started = await startEmbeddedPostgresTestDatabase("stop-during-first-save");
    stopDb = started.cleanup;
    databaseUrl = started.connectionString;
  }, 120_000);

  afterAll(async () => {
    await stopDb?.();
  });

  beforeEach(async () => {
    vi.stubEnv("DATABASE_URL", databaseUrl);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    db = createDb(databaseUrl);
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pc-stop-first-save-")));
    storage = {
      ...createStorageService(createLocalDiskStorageProvider(path.join(root, "objects"))),
      provider: "s3",
    };
    storageRef.current = storage;
    targets.clear();
  });

  afterEach(async () => {
    for (const row of await db.select().from(executionWorkspaceSnapshots)) {
      if (row.objectKey) await storage.deleteObject(row.companyId, row.objectKey).catch(() => undefined);
    }
    await db.delete(executionWorkspaceSnapshots);
    await db.delete(workspaceOperations);
    await db.delete(activityLog);
    await db.delete(environmentLeases);
    await db.delete(heartbeatRunEvents);
    await db.delete(heartbeatRuns);
    await db.update(issues).set({ executionWorkspaceId: null });
    await db.delete(executionWorkspaces);
    await db.delete(issues);
    await db.delete(agents);
    await db.delete(companies);
    await db.delete(environments);
    await db.$client.end({ timeout: 1 });
    await fs.rm(root, { recursive: true, force: true });
    targets.clear();
    storageRef.current = null;
    vi.unstubAllEnvs();
  });

  async function transfer(operations: Parameters<NonNullable<CommandManagedRuntimeRunner["syncIn"]>>[0]) {
    const results = [];
    for (const operation of operations) {
      let bytes = 0;
      for (const file of operation.files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
        if (file.kind === "file") bytes += (await fs.stat(file.targetPath)).size;
      }
      results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: bytes });
    }
    return { operations: results };
  }

  function isFirstSaveCapture(input: { command: string; args?: string[] }) {
    return input.command === "node"
      && (input.args?.[1] ?? "").includes("const [helper,root,directory,budget]");
  }

  /** An independent local sandbox directory with a command runner; its first capture can be held open. */
  async function seedFirstSave(options: { holdFirstSave?: boolean } = {}) {
    sequence += 1;
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    const environmentId = randomUUID();
    const leaseId = randomUUID();
    const now = new Date();
    const environmentName = `first-save-env-${sequence}-${environmentId.slice(0, 8)}`;

    await db.insert(companies).values({ id: companyId, name: `First save tenant ${sequence}`, issuePrefix: `FS${sequence}` });
    await db.insert(agents).values({ id: agentId, companyId, name: `First save runner ${sequence}`, adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Save a new workspace", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(environments).values({
      id: environmentId, name: environmentName, driver: "sandbox", status: "active", config: {},
    });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", invocationSource: "manual", status: "running",
    });
    await db.insert(environmentLeases).values({
      id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "daytona", providerLeaseId: `allocation-${leaseId}`, leasePolicy: "ephemeral", status: "active",
    });

    const remoteCwd = path.join(root, `sandbox-${sequence}`);
    await fs.mkdir(remoteCwd, { recursive: true });
    const hold = options.holdFirstSave ? Promise.withResolvers<void>() : null;
    const captureStarted = Promise.withResolvers<void>();
    const execute: CommandManagedRuntimeRunner["execute"] = async input => {
      if (hold && isFirstSaveCapture(input)) {
        captureStarted.resolve();
        const signal = (input as { signal?: AbortSignal }).signal;
        if (signal) {
          if (signal.aborted) throw signal.reason instanceof Error ? signal.reason : new Error("Run stopped during first save");
          await new Promise<never>((_resolve, reject) => {
            const onAbort = () => reject(signal.reason instanceof Error ? signal.reason : new Error("Run stopped during first save"));
            signal.addEventListener("abort", onAbort, { once: true });
            void hold.promise.then(() => {
              signal.removeEventListener("abort", onAbort);
              reject(new Error("First save gate released after Stop"));
            });
          });
        }
        await hold.promise;
        throw new Error("First save gate released after Stop");
      }
      try {
        const result = await exec(input.command, input.args ?? [], {
          cwd: input.cwd ?? remoteCwd,
          env: { ...process.env, ...input.env },
          timeout: input.timeoutMs,
          maxBuffer: 4 * 1024 * 1024,
        });
        return { exitCode: 0, stdout: result.stdout, stderr: result.stderr, timedOut: false, signal: null,
          pid: process.pid, startedAt: new Date().toISOString() };
      } catch (error) {
        const failed = error as { code?: number; stdout?: string; stderr?: string };
        return { exitCode: typeof failed.code === "number" ? failed.code : 1, stdout: failed.stdout ?? "",
          stderr: failed.stderr ?? "", timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
      }
    };
    const runner: CommandManagedRuntimeRunner = {
      execute,
      syncIn: async operations => transfer(operations),
      syncOut: async operations => transfer(operations),
    };
    const target: SandboxTarget = {
      kind: "remote", transport: "sandbox", remoteCwd, runner, provider: "daytona",
      leaseId, sandboxId: `allocation-${leaseId}`, timeoutMs: 300_000,
    };
    targets.set(leaseId, target);

    const workspace = await reserveRemoteWorkspace({
      db, storage, companyId, issueId, runId, agentId, environmentId,
      projectId: null, projectWorkspaceId: null, existingWorkspaceId: null, source: { kind: "empty" },
    });
    const [environmentRow] = await db.select().from(environments).where(eq(environments.id, environmentId));
    const [leaseRow] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
    const environment: Environment = {
      id: environmentRow!.id,
      name: environmentRow!.name,
      description: environmentRow!.description ?? null,
      driver: "sandbox",
      status: "active",
      config: environmentRow!.config ?? {},
      envVars: environmentRow!.envVars ?? {},
      metadata: environmentRow!.metadata ?? null,
      createdAt: environmentRow!.createdAt,
      updatedAt: environmentRow!.updatedAt,
    };
    return {
      companyId, agentId, issueId, runId, environmentId, leaseId,
      environment, lease: leaseRow! as EnvironmentLease, workspace,
      hold, captureStarted, remoteCwd,
    };
  }

  function orchestrate(input: Awaited<ReturnType<typeof seedFirstSave>>, signal: AbortSignal) {
    const assertOwned = async () => {
      const [current] = await db.select({ status: heartbeatRuns.status })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, input.runId));
      if (current?.status !== "running") throw new Error("run_stopped_during_first_save");
      signal.throwIfAborted();
    };
    const executionWorkspace = {
      baseCwd: "/workspace",
      source: "task_session",
      projectId: null,
      workspaceId: null,
      repoUrl: null,
      repoRef: null,
      strategy: "project_primary",
      cwd: input.workspace.cwd,
      branchName: null,
      worktreePath: null,
      branchCreatedByRuntime: false,
      warnings: [],
      created: false,
    };
    const orchestrator = environmentRunOrchestrator(db);
    return orchestrator.realizeForRun({
      environment: input.environment,
      lease: input.lease,
      adapterType: "paperclip_runner",
      companyId: input.companyId,
      issueId: input.issueId,
      heartbeatRunId: input.runId,
      executionWorkspace,
      effectiveExecutionWorkspaceMode: "isolated_workspace",
      persistedExecutionWorkspace: input.workspace,
      signal,
      assertOwned,
    });
  }

  it("ends the run's preparation within 5,000 ms when Stop lands while the first save is still pending", async () => {
    const seeded = await seedFirstSave({ holdFirstSave: true });
    const controller = new AbortController();
    const preparation = orchestrate(seeded, controller.signal);
    let waitTimer: ReturnType<typeof setTimeout> | undefined;
    try {
      await seeded.captureStarted.promise;
      await db.update(heartbeatRuns).set({
        status: "cancelled", finishedAt: new Date(), errorCode: "cancelled", error: "Stopped during first save",
      }).where(eq(heartbeatRuns.id, seeded.runId));
      controller.abort(new Error("Stopped during first save"));

      let outcome: "settled" | "still-waiting";
      try {
        outcome = await Promise.race([
          preparation.then(() => "settled" as const, () => "settled" as const),
          new Promise<"still-waiting">(resolve => {
            waitTimer = setTimeout(() => resolve("still-waiting"), 5_000); // test-budget:allow-sleep: the Stop case proves preparation settles inside this 5,000 ms deadline while the first save command stays pending
          }),
        ]);
      } finally {
        if (waitTimer) clearTimeout(waitTimer);
      }
      expect(
        outcome,
        "realizeForRun must settle within 5000 ms after Stop while the first save is pending",
      ).toBe("settled");
    } finally {
      seeded.hold?.resolve();
      await preparation.catch(() => undefined);
    }
  }, 30_000);

  it("completes a first save that returns at once", async () => {
    const seeded = await seedFirstSave();
    const controller = new AbortController();
    const controllerLease = controller.signal;
    try {
      const result = await orchestrate(seeded, controllerLease);
      expect(result.executionTarget).toMatchObject({
        kind: "remote", transport: "sandbox",
        remoteCwd: expect.stringContaining(".paperclip-workspaces"),
      });
      expect(result.persistedExecutionWorkspace).not.toBeNull();
      const [stored] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, seeded.workspace.id));
      expect(readRemoteWorkspaceAuthority(stored?.metadata)).toMatchObject({
        epoch: 1,
        dirty: true,
        writerRunId: seeded.runId,
        snapshotId: expect.any(String),
      });
    } finally {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, seeded.runId));
    }
  }, 30_000);
});
