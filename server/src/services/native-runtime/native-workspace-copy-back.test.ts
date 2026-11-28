import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { execFile } from "node:child_process";
import { promisify } from "node:util";
const command = promisify(execFile);
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import { agents, companies, completionContracts, createDb, environments, environmentLeases, executionWorkspaces,
  heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults, plugins, workspaceOperations, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { workspaceCopyBackScratchBase } from "@paperclipai/adapter-utils/workspace-copy-back";
import { assertSyncOperationsConfined, type SandboxSyncOperation } from "@paperclipai/adapter-utils/sandbox-managed-runtime";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { environmentService } from "../environments.js";
import { subscribeCompanyLiveEvents } from "../live-events.js";
import { environmentRuntimeService, type EnvironmentRuntimeService } from "../environment-runtime.js";
import * as targets from "../environment-execution-target.js";
import type { PluginWorkerManager } from "../plugin-worker-manager.js";
import { RetainedSandboxAbsentError } from "../retained-sandbox-absent-error.js";
import { abandonProviderConfirmedGoneCopyBack } from "./native-workspace-copy-back-gone.js";
import { hasPendingRunCleanup } from "../execution-blocker.js";
import { nativeWorkspaceSyncRetentionService } from "./native-workspace-sync-retention.js";
import { prepareNativeWorkspaceSync, resumeNativeWorkspaceSync, nativeWorkspaceSyncInternals } from "./native-workspace-sync.js";
import { attemptNativeWorkspaceFinalization } from "./native-workspace-finalizer.js";
import { nativeWorkspaceFinalizationWork } from "./native-workspace-finalization-work.js";
import { nativeWorkspaceExportPendingForResource } from "./native-workspace-finalization-state.js";
import * as harnessBackups from "./native-harness-backup-storage.js";
import { claimNativeCopyBackRecoveryNote } from "./native-workspace-copy-back-recovery.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { buildNativeModelEnvelope } from "../../vendor/paperclip-runner/index.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { capturedCopyBackLeaseMayContinue, markNativeWorkspaceCopyBackTransferred, nativeCopyBackTransferPendingForLease,
  publishNativeWorkspaceCopyBack, readNativeWorkspaceCopyBack, settleNativeWorkspaceCopyBack } from "./native-workspace-copy-back.js";

function gate() { let resolve!: () => void; const promise = new Promise<void>(r => { resolve = r; }); return { promise, resolve }; }

describe("workspace-owned copy-back after a settled turn", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db, home: string;
  beforeAll(async () => {
    home = await fs.mkdtemp(path.join(os.tmpdir(), "native-detached-copy-"));
    vi.stubEnv("PAPERCLIP_HOME", home); vi.stubEnv("PAPERCLIP_INSTANCE_ID", "test");
    vi.stubEnv("WORKSPACE_OPERATION_LOG_BASE_PATH", path.join(home, "logs"));
    database = await startEmbeddedPostgresTestDatabase("native-detached-copy-"); db = createDb(database.connectionString, { maxConnections: 8 });
  }, 30_000);
  const testPluginIds: string[] = [], testUnsubscribers: Array<() => void> = [];
  afterEach(async () => {
    for (const unsubscribe of testUnsubscribers.splice(0)) unsubscribe();
    vi.restoreAllMocks(); delete process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION;
    for (const id of testPluginIds.splice(0)) await db.delete(plugins).where(eq(plugins.id, id));
  });
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); vi.unstubAllEnvs(); await fs.rm(home, { recursive: true, force: true }); });

  async function fixture(git = false, plugin = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), workspaceId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Copy-back invariants", issuePrefix: `CB${companyId.slice(0, 5)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Local boundary", adapterType: "paperclip_runner" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Keep the conversation and its files", assigneeAgentId: agentId, status: "in_progress" });
    const root = path.join(home, companyId), host = path.join(root, "host"), box = path.join(root, "box");
    await fs.mkdir(host, { recursive: true }); await fs.mkdir(box);
    await fs.writeFile(path.join(host, "file"), "old\n");
    if (git) {
      for (const args of [["init", "-q"], ["config", "user.name", "Local copy proof"], ["config", "user.email", "copy-proof@paperclip.test"],
        ["add", "."], ["commit", "-qm", "old"]]) await command("git", ["-C", host, ...args]);
    }
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId,
      name: "Task-owned workspace", cwd: host, providerRef: host, providerType: "local_fs", mode: "isolated_workspace", strategyType: "directory", status: "active" });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    const providerKey = plugin ? `copy-back-${companyId}` : "fake";
    const [environment] = await db.insert(environments).values({ name: companyId, driver: "sandbox", status: "active", config: { provider: providerKey, image: "fake:test", reuseLease: true, ...(plugin ? { timeoutMs: 100 } : {}) } }).returning();
    const providerLeaseId = randomUUID(), sessionId = randomUUID();
    const service = environmentService(db);
    const pluginId = randomUUID();
    if (plugin) {
      testPluginIds.push(pluginId);
      await db.insert(plugins).values({ id: pluginId, pluginKey: `copy-back-${companyId}`, packageName: "@test/copy-back-provider",
        version: "0.4.12", apiVersion: 1, categories: ["automation"], status: "ready", installOrder: 1,
        manifestJson: { id: `copy-back-${companyId}`, apiVersion: 1, version: "0.4.12", displayName: "Copy-back provider", description: "Local test", author: "Test",
          categories: ["automation"], capabilities: ["environment.drivers.register"], entrypoints: { worker: "dist/worker.js" },
          environmentDrivers: [{ driverKey: providerKey, kind: "sandbox_provider", displayName: "Fake", supportsReusableLeases: true,
            configSchema: { type: "object", properties: { image: { type: "string" }, reuseLease: { type: "boolean" } } } }] } } as never);
    }
    let acquisitions = 0;
    const provider = { resume: async (): Promise<unknown> => ({ providerLeaseId: null, metadata: { expired: true, absence: "not_found_proven" } }), failAcquire: false, replacementCwd: box };
    const calls: string[] = [];
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: {
      isRunning: (id: string) => id === pluginId,
      getWorker: () => ({ supportedMethods: ["environmentResumeLease", "environmentReleaseLease", "environmentDestroyLease"] }),
      call: async (_id: string, method: string) => {
        calls.push(method);
        if (method === "environmentResumeLease") return provider.resume();
        if (method === "environmentAcquireLease") {
          if (provider.failAcquire) throw new Error("injected replacement creation failure");
          const initial = ++acquisitions === 1;
          return { providerLeaseId: initial ? providerLeaseId : `${providerLeaseId}-replacement`,
            metadata: { provider: providerKey, image: "fake:test", reuseLease: true, remoteCwd: initial ? box : provider.replacementCwd } };
        }
        throw new Error(`unexpected method ${method}`);
      },
    } as unknown as PluginWorkerManager });
    if (plugin) vi.spyOn(harnessBackups, "verifyRecoverableNativeHarnessBackup").mockImplementation(async input =>
      (input.stamp as { authorizedProviderLeaseId?: unknown } | null)?.authorizedProviderLeaseId === input.providerLeaseId);
    const runner: CommandManagedRuntimeRunner = {
      execute: input => new Promise((resolve, reject) => {
        const child = execFile(input.command, input.args ?? [], { cwd: input.cwd, env: { ...process.env, ...input.env }, timeout: input.timeoutMs, maxBuffer: 32 * 1024 * 1024 },
          (error, stdout, stderr) => resolve({ exitCode: error ? typeof error.code === "number" ? error.code : 1 : 0,
            signal: error?.signal ?? null, timedOut: error?.killed ?? false, stdout, stderr, pid: null, startedAt: null }));
        child.stdin?.on("error", (e: NodeJS.ErrnoException) => { if (e.code !== "EPIPE") reject(e); }); child.stdin?.end(input.stdin ?? "");
      }),
    };
    const transfer = async (operations: SandboxSyncOperation[], outbound = false) => {
      const remoteRoots = [box, workspaceCopyBackScratchBase(box)!, provider.replacementCwd, workspaceCopyBackScratchBase(provider.replacementCwd)!];
      assertSyncOperationsConfined(operations, outbound ? { sourceRoots: remoteRoots, targetRoots: [os.tmpdir()] }
        : { sourceRoots: [os.tmpdir()], targetRoots: remoteRoots });
      for (const operation of operations) {
        for (const file of operation.files) {
          await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
          await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true });
        }
        for (const command of operation.postUploadCommands ?? []) {
          const result = await runner.execute({ command: "sh", args: ["-c", command.command], cwd: command.cwd ?? box, timeoutMs: command.timeoutMs });
          if (result.exitCode !== 0) throw new Error(result.stderr);
        }
      }
      return { operations: operations.map(op => ({ operationId: op.operationId, filesTransferred: op.files.length, bytesTransferred: 0 })) };
    };
    runner.syncIn = operations => transfer(operations); runner.syncOut = operations => transfer(operations, true);
    let revision = 0;
    async function turn(previousLeaseId?: string, admission: EnvironmentRuntimeService | undefined = plugin ? runtime : undefined) {
      const runId = randomUUID(), contractId = randomUUID(), resultId = randomUUID();
      await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: ++revision, schemaVersion: "paperclip.completion-contract.v1",
        policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
        contractJson: {}, canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, completionContractId: contractId, runtimeMode: "native", status: admission ? "running" : "succeeded", finishedAt: admission ? null : new Date(), sessionIdBefore: sessionId, sessionIdAfter: sessionId });
      const lease = admission ? (await admission.acquireRunLease({ companyId, environment: environment as never, issueId, agentId, adapterType: "paperclip_runner",
        heartbeatRunId: runId, persistedExecutionWorkspace: { id: workspaceId, mode: "isolated_workspace" } })).lease
        : await service.acquireLease({ companyId, environmentId: environment.id, executionWorkspaceId: workspaceId, issueId,
          heartbeatRunId: runId, leasePolicy: "reuse_by_environment", provider: providerKey, providerLeaseId,
          replacesReusableLeaseId: previousLeaseId, metadata: { agentId, remoteCwd: box } });
      if (plugin) await service.updateLeaseMetadata(lease.id, { ...lease.metadata, nativeHarnessBackup: { authorizedProviderLeaseId: lease.providerLeaseId } });
      let execution: ReturnType<typeof buildNativeExecutionInput> | null = null;
      if (admission) {
        const workspaceRecoveryNote = await claimNativeCopyBackRecoveryNote(db, companyId, workspaceId, runId);
        execution = buildNativeExecutionInput({ companyId, runId, agentId, provider: "codex", normalizedSessionId: sessionId,
          resumedSession: true, issue: { id: issueId, identifier: null, title: "Keep the conversation and its files", description: null, workMode: "standard" }, taskPrompt: "Continue the task.", workspaceRecoveryNote,
          workspace: { id: workspaceId, cwd: host, repoUrl: null, repoRef: null, branchName: null },
          completionContract: { id: contractId, sha256: "a".repeat(64), schemaVersion: "paperclip.completion-contract.v1", contract: { revision: String(revision), objective: "Continue", criteria: [{ id: "done", requirement: "Continue" }] } }, runtimeContext: nativeRuntimeContextFixture() });
        await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, runId));
      }
      const target: AdapterSandboxExecutionTarget = { kind: "remote", transport: "sandbox", leaseId: lease.id, providerKey, remoteCwd: typeof lease.metadata?.remoteCwd === "string" ? lease.metadata.remoteCwd : box,
        runner, timeoutMs: 30_000, sandboxLeaseAcquisition: { outcome: lease.providerLeaseId !== providerLeaseId ? "replacement" : previousLeaseId ? "resumed" : "created", providerLeaseId: lease.providerLeaseId! } };
      const prepared = (await prepareNativeWorkspaceSync({ db, runId, companyId, workspaceId, workspaceLocalDir: host, target, lease }))!;
      await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
        serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed", resultId });
      if (admission) await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      return { runId, lease, prepared, target, execution };
    }
    async function capture(t: Awaited<ReturnType<typeof turn>>) {
      const checkpoint = await t.prepared.captureCopyBack!(); expect(checkpoint).not.toBeNull();
      return publishNativeWorkspaceCopyBack(db, { companyId, runId: t.runId, workspaceId, leaseId: t.lease.id, providerLeaseId: t.lease.providerLeaseId!, ...checkpoint! });
    }
    return { companyId, agentId, issueId, workspaceId, host, box, providerLeaseId, runner, turn, capture, service, environment, sessionId, provider, calls, runtime };
  }

  it.each(["saved", "incomplete"] as const)("keeps the frozen checkpoint counts on the source run after %s and the next capture", async state => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "turn one\n"); await f.capture(first);
    const counts = { changedFiles: 1, payloadBytes: 9, scannedFiles: 1 };
    const sourceCopy = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId)))[0].runnerProfileJson?.nativeWorkspaceCopyBack;
    expect(await sourceCopy()).toMatchObject({ state: "pending", ...counts });
    const next = await f.turn(first.lease.id);
    await fs.writeFile(path.join(f.box, "file"), "different bytes for the next turn\n"); await f.capture(next);
    if (state === "saved") await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId,
      state === "incomplete" ? { reason: "workspace_copy_failed", permanent: true } : undefined);
    expect(await sourceCopy()).toMatchObject({ state, ...counts });
    const [successor] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, next.runId));
    expect(successor.runnerProfileJson?.nativeWorkspaceCopyBack).toMatchObject({ state: "pending", changedFiles: 1, payloadBytes: 34, scannedFiles: 1 });
  });

  it("a missing checkpoint receipt records unknown counts without blocking capture or saving", async () => {
    const f = await fixture(), first = await f.turn();
    const run = f.runner.execute;
    f.runner.execute = async input => {
      if (input.args?.some(arg => arg.includes("receipt.json"))) throw new Error("injected count receipt unavailable");
      return run(input);
    };
    // Exercise the actual capture, descriptor and database publication path.
    await fs.writeFile(path.join(f.box, "file"), "still saved\n");
    await f.capture(first);
    const [captured] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(captured.runnerProfileJson?.nativeWorkspaceCopyBack).toMatchObject({ state: "pending", changedFiles: null, payloadBytes: null, scannedFiles: null });
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("still saved\n");
  });

  it("full-export fallback saves normally without inventing sparse counts or a captured-copy record", async () => {
    const f = await fixture(), first = await f.turn();
    const run = f.runner.execute;
    f.runner.execute = async input => {
      if (input.args?.some(arg => arg.includes("node:sqlite"))) throw new Error("injected sparse checkpoint unavailable");
      return run(input);
    };
    await fs.writeFile(path.join(f.box, "file"), "full export\n");
    expect(await first.prepared.captureCopyBack!()).toBeNull();
    await first.prepared.restoreWorkspace();
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("full export\n");
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(source.runnerProfileJson?.nativeWorkspaceCopyBack ?? null).toBeNull();
    expect(source.runnerProfileJson?.nativeWorkspaceSync).toMatchObject({ state: "finalized" });
  });

  it.each(["pending", "saved"] as const)("uses the captured box END, never stale inbound host bytes, whether admission races %s", async state => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "turn one\n"); await f.capture(first);
    if (state === "saved") {
      await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
      await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    }
    const next = await f.turn(first.lease.id);
    expect(next.prepared.mode).toBe("adopt_remote");
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("turn one\n");
    const descriptor = await nativeWorkspaceSyncInternals.readDescriptor({ runId: next.runId, reference: next.prepared.reference });
    const previousDescriptor = await nativeWorkspaceSyncInternals.readDescriptor({ runId: first.runId, reference: first.prepared.reference });
    expect(descriptor.descriptor.baselineSha256).not.toBe(previousDescriptor.descriptor.baselineSha256);
    await fs.writeFile(path.join(f.box, "file"), "turn two\n"); await f.capture(next);
    if (state === "pending") { await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target }); await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId); }
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("turn one\n");
    await resumeNativeWorkspaceSync({ db, runId: next.runId, target: next.target }); await settleNativeWorkspaceCopyBack(db, f.companyId, next.runId);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("turn two\n");
  });

  it("replays two captured Git deltas in order while the next commit advances the live repository", async () => {
    const f = await fixture(true), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "commit one\n");
    await command("git", ["-C", f.box, "add", "."]);
    await command("git", ["-C", f.box, "-c", "user.name=Local", "-c", "user.email=copy-proof@paperclip.test", "commit", "-qm", "one"]);
    const firstHead = (await command("git", ["-C", f.box, "rev-parse", "HEAD"])).stdout.trim();
    await f.capture(first);
    const next = await f.turn(first.lease.id);
    await fs.writeFile(path.join(f.box, "file"), "commit two\n");
    await command("git", ["-C", f.box, "add", "."]);
    await command("git", ["-C", f.box, "-c", "user.name=Local", "-c", "user.email=copy-proof@paperclip.test", "commit", "-qm", "two"]);
    const nextHead = (await command("git", ["-C", f.box, "rev-parse", "HEAD"])).stdout.trim();
    await f.capture(next);
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    expect((await command("git", ["-C", f.host, "rev-parse", "HEAD"])).stdout.trim()).toBe(firstHead);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("commit one\n");
    await resumeNativeWorkspaceSync({ db, runId: next.runId, target: next.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, next.runId);
    expect((await command("git", ["-C", f.host, "rev-parse", "HEAD"])).stdout.trim()).toBe(nextHead);
    expect((await command("git", ["-C", f.host, "status", "--porcelain"])).stdout.trim()).toBe("");
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("commit two\n");
  });

  it("serializes real durable copy jobs, not the next turn's file edits or admission", async () => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "one\n"); await f.capture(first);
    const next = await f.turn(first.lease.id);
    const transferStarted = gate(), finishTransfer = gate();
    const original = f.runner.syncOut!;
    f.runner.syncOut = async (operations, options) => {
      if (operations.some(op => op.files.some(file => file.sourcePath.endsWith("/output")))) { transferStarted.resolve(); await finishTransfer.promise; }
      return original(operations, options);
    };
    vi.spyOn(targets, "resolveEnvironmentExecutionTarget").mockImplementation(async input => input.leaseId === first.lease.id ? first.target : next.target);
    const runtime = {} as EnvironmentRuntimeService;
    const copying = attemptNativeWorkspaceFinalization({ db, runId: first.runId, environmentRuntime: runtime });
    await transferStarted.promise;
    try {
      // Model work and capture N+1 do not wait for the held N transfer.
      expect(await hasPendingRunCleanup(db, f.companyId, first.runId)).toBe(false);
      await fs.writeFile(path.join(f.box, "file"), "two\n"); await f.capture(next);
      const second = await attemptNativeWorkspaceFinalization({ db, runId: next.runId, environmentRuntime: runtime });
      expect(second.kind).toBe("retry");
      expect(await db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, next.runId))).toHaveLength(0);
    } finally { finishTransfer.resolve(); expect((await copying).kind).toBe("completed"); }
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("one\n");
    expect((await attemptNativeWorkspaceFinalization({ db, runId: next.runId, environmentRuntime: runtime })).kind).toBe("completed");
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("two\n");
  });

  it("a synchronous successor fallback cannot overtake an earlier frozen copy", async () => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "one\n"); await f.capture(first);
    const next = await f.turn(first.lease.id);
    await fs.writeFile(path.join(f.box, "file"), "two\n");
    // Deliberately omit capture N+1, as when sparse support becomes unavailable.
    await expect(next.prepared.restoreWorkspace()).rejects.toThrow("native_copy_back_predecessor_pending");
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("old\n");
    expect((await attemptNativeWorkspaceFinalization({ db, runId: next.runId, environmentRuntime: {} as EnvironmentRuntimeService })).kind).toBe("retry");
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    await next.prepared.restoreWorkspace();
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("two\n");
  });

  it("a synchronous fallback advances the baseline before a later sparse turn", async () => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "one\n"); await f.capture(first);
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    const fallback = await f.turn(first.lease.id);
    await fs.writeFile(path.join(f.box, "file"), "two\n");
    await fallback.prepared.restoreWorkspace();
    // The ordinary synchronous run releases its logical lease after saving.
    await db.update(environmentLeases).set({ status: "released" }).where(eq(environmentLeases.id, fallback.lease.id));
    const next = await f.turn(fallback.lease.id);
    // This boundary fixture does not inherit the fallback lease's warm stamp;
    // host_current is now safe because that synchronous copy was fully saved.
    expect(next.prepared.mode).toBe("host_current");
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("two\n");
    await fs.writeFile(path.join(f.box, "file"), "three\n"); await f.capture(next);
    await resumeNativeWorkspaceSync({ db, runId: next.runId, target: next.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, next.runId);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("three\n");
  });

  it("pins the physical sandbox across a logical lease handoff until every source transfer finishes", async () => {
    const f = await fixture(), first = await f.turn(); await f.capture(first);
    expect(await capturedCopyBackLeaseMayContinue(db, { companyId: f.companyId, leaseId: first.lease.id, workspaceId: f.workspaceId, issueId: f.issueId, runId: first.runId })).toBe(true);
    const next = await f.turn(first.lease.id);
    expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, first.lease.id)))[0].status).toBe("expired");
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, next.lease.id)).toBe(true);
    expect(await nativeWorkspaceExportPendingForResource(db, next.lease, next.runId, { allowCapturedContinuation: true })).toBe(false);
    const runtime = environmentRuntimeService(db);
    for (const disposition of ["keep_running", "stop_and_retain", "destroy"] as const) {
      expect(await runtime.releaseRunLeases(next.runId, "released", undefined, disposition)).toEqual([]);
    }
    expect((await db.select().from(environmentLeases).where(eq(environmentLeases.id, next.lease.id)))[0].status).toBe("active");
    await markNativeWorkspaceCopyBackTransferred(db, f.companyId, first.runId);
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, next.lease.id)).toBe(false);
    expect(await capturedCopyBackLeaseMayContinue(db, { companyId: randomUUID(), leaseId: next.lease.id, workspaceId: f.workspaceId, issueId: f.issueId, runId: next.runId })).toBe(false);
  });

  it("lost source records one incomplete fact and system notice, retains last whole bytes, never rewrites the settled result", async () => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "not transferred\n"); const copy = await f.capture(first);
    const [before] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    vi.spyOn(targets, "resolveEnvironmentExecutionTarget").mockResolvedValue(first.target);
    f.runner.syncOut = async () => { throw new Error("daytona_sandbox_not_found"); };
    const work = nativeWorkspaceFinalizationWork(db, { environmentRuntime: {} as EnvironmentRuntimeService, onWorkspaceSettled: vi.fn(async () => {}) });
    const [entry] = await work.load({ companyId: f.companyId }); expect(entry).toBeTruthy();
    expect(await work.check(entry)).toBeNull();
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    expect(workspace.metadata?.copyBack).toEqual({ state: "incomplete", runId: first.runId, startedAt: copy.startedAt,
      finishedAt: expect.any(String), lastWholeCopyAt: copy.lastWholeCopyAt, reason: "sandbox_copy_unavailable" });
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(after.status).toBe(before.status); expect(after.sessionIdAfter).toBe(before.sessionIdAfter); expect(after.resultJson).toEqual(before.resultJson);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("old\n");
    expect((await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first.runId)))[0].phase).toBe("committed");
    const notices = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    expect(notices).toHaveLength(1); expect(notices[0].body).toBe("Some files from the last turn could not be saved.");
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, { reason: "another failure", permanent: true });
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(1);
    await expect(f.turn(first.lease.id)).rejects.toThrow();
  });

  it("an incomplete successor reports a predecessor saved after its capture, not a stale last-whole time", async () => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "whole predecessor\n"); await f.capture(first);
    const next = await f.turn(first.lease.id);
    await fs.writeFile(path.join(f.box, "file"), "unsaved successor\n"); const pending = await f.capture(next);
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    const saved = await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    expect(saved!.lastWholeCopyAt).not.toBe(pending.lastWholeCopyAt);
    const incomplete = await settleNativeWorkspaceCopyBack(db, f.companyId, next.runId, { reason: "sandbox_copy_unavailable", permanent: true });
    expect(incomplete!.lastWholeCopyAt).toBe(saved!.lastWholeCopyAt);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("whole predecessor\n");
    expect((await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId)))[0].body).toBe("Some files from the last turn could not be saved.");
  });

  it.each(["saved", "incomplete"] as const)("publishes one live issue refresh after the %s transition commits, none on replay", async state => {
    const f = await fixture(), first = await f.turn();
    const events: Array<{ payload: Record<string, unknown> }> = [];
    const unsubscribe = subscribeCompanyLiveEvents(f.companyId, event => { if (event.type === "activity.logged") events.push(event); });
    try {
      await f.capture(first);
      expect(events).toHaveLength(1);
      expect(events[0].payload).toMatchObject({ action: "issue.updated", entityType: "issue", entityId: f.issueId,
        details: { executionWorkspaceId: f.workspaceId, copyBackState: "pending" } });
      events.length = 0;
      const failure = state === "incomplete" ? { reason: "workspace_copy_failed", permanent: true } : undefined;
      await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, failure);
      const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
      expect((workspace.metadata?.copyBack as { state: string }).state).toBe(state);
      expect(events).toHaveLength(1);
      expect(events[0].payload).toMatchObject({ action: "issue.updated", entityId: f.issueId, details: { copyBackState: state } });
      await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, failure);
      expect(events).toHaveLength(1);
    } finally { unsubscribe(); }
  });

  it.each([true, false])("an incomplete copy does not block the next message (source reachable: %s)", async reachable => {
    const f = await fixture(); let first = await f.turn();
    let predecessorLeaseId: string | null = null;
    if (reachable) {
      await fs.writeFile(path.join(f.box, "predecessor-only"), "an earlier uncopied turn\n"); await f.capture(first);
      predecessorLeaseId = first.lease.id; first = await f.turn(first.lease.id);
    }
    await fs.writeFile(path.join(f.box, "file"), "previous turn\n"); await f.capture(first);
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, { reason: "sandbox_copy_unavailable", permanent: true });
    const [before] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    const resume = vi.fn(async () => { if (!reachable) throw new Error("timeout, not proof of loss"); return first.lease; });
    vi.spyOn(targets, "resolveEnvironmentExecutionTarget").mockResolvedValue(first.target);
    vi.spyOn(harnessBackups, "verifyRecoverableNativeHarnessBackup").mockResolvedValue(true);
    const runtime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox", resumeRunLease: resume,
      resolveCapabilities: async () => { throw new Error("unexpected capability read"); },
      releaseRunLease: async () => { throw new Error("must not stop or delete the pinned source"); },
      acquireRunLease: async input => f.service.acquireLease({ companyId: f.companyId, environmentId: f.environment.id, executionWorkspaceId: f.workspaceId,
        issueId: f.issueId, heartbeatRunId: input.heartbeatRunId, leasePolicy: "reuse_by_environment", provider: "fake",
        providerLeaseId: reachable ? f.providerLeaseId : `${f.providerLeaseId}-replacement`, metadata: { agentId: f.agentId, remoteCwd: f.box } }),
    }] });
    if (!reachable) { await fs.rm(f.box, { recursive: true }); await fs.mkdir(f.box); }
    const next = await f.turn(first.lease.id, runtime);
    expect(next.execution!.session.normalizedSessionId).toBe(f.sessionId);
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(after.resultJson).toEqual(before.resultJson); expect(after.status).toBe(before.status); expect(after.sessionIdAfter).toBe(before.sessionIdAfter);
    const selected = JSON.stringify(buildNativeModelEnvelope(next.execution!, { resumedSession: true }));
    if (reachable) {
      expect(resume).toHaveBeenCalledTimes(1);
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("previous turn\n");
      expect(await fs.readFile(path.join(f.host, "predecessor-only"), "utf8")).toBe("an earlier uncopied turn\n");
      expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, predecessorLeaseId!)).toBe(false);
      expect(readNativeWorkspaceCopyBack(after.runnerProfileJson?.nativeWorkspaceCopyBack)?.state).toBe("saved");
      expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(false);
      expect(selected).not.toContain("still on the previous sandbox");
    } else {
      expect(resume).toHaveBeenCalledTimes(3);
      for (const [input] of resume.mock.calls as unknown as Array<[{ timeoutMs: number }]>) expect(input.timeoutMs).toBeLessThanOrEqual(18_000);
      expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("old\n");
      expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("old\n");
      expect(readNativeWorkspaceCopyBack(after.runnerProfileJson?.nativeWorkspaceCopyBack)).toMatchObject({ state: "incomplete", reason: "source_unreachable" });
      expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(true);
      expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
      const note = "The files from your last turn are still on the previous sandbox, which is kept; they could not be copied here.";
      expect(selected.split(note)).toHaveLength(2);
      expect(selected).toContain("The workspace is at the last whole copy from");
      expect(await claimNativeCopyBackRecoveryNote(db, f.companyId, f.workspaceId, next.runId)).toContain(note);
      const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
      expect(comments.filter(comment => comment.body === "Some files from the last turn are still on the previous sandbox, which is kept. They could not be copied here.")).toHaveLength(1);
      expect((await attemptNativeWorkspaceFinalization({ db, runId: first.runId, environmentRuntime: runtime })).kind).toBe("inactive");
    }
  });

  it("repairs a failed merge from its durable download before considering an unreachable source or host fallback", async () => {
    const f = await fixture(), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "durable turn\n"); await f.capture(first);
    await expect(resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target, assertOwnership: async () => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
      if (readNativeWorkspaceCopyBack(run.runnerProfileJson?.nativeWorkspaceCopyBack)?.transferredAt) throw new Error("held after durable transfer, before merge");
    } })).rejects.toThrow("held after durable transfer");
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, { reason: "workspace_copy_failed", permanent: true });
    await fs.rm(f.box, { recursive: true }); await fs.mkdir(f.box);
    vi.spyOn(targets, "resolveEnvironmentExecutionTarget").mockResolvedValue(first.target);
    vi.spyOn(harnessBackups, "verifyRecoverableNativeHarnessBackup").mockResolvedValue(true);
    const resume = vi.fn(async () => { throw new Error("source gone, but bytes are already local"); });
    const runtime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox", resumeRunLease: resume,
      resolveCapabilities: async () => { throw new Error("unexpected capability read"); }, releaseRunLease: async () => null,
      acquireRunLease: async input => f.service.acquireLease({ companyId: f.companyId, environmentId: f.environment.id, executionWorkspaceId: f.workspaceId,
        issueId: f.issueId, heartbeatRunId: input.heartbeatRunId, leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId: `${f.providerLeaseId}-replacement`, metadata: { agentId: f.agentId, remoteCwd: f.box } }),
    }] });
    const next = await f.turn(first.lease.id, runtime);
    expect(resume).not.toHaveBeenCalled();
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("durable turn\n");
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("durable turn\n");
    expect(next.execution!.task.prompt).not.toContain("still on the previous sandbox");
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(false);
  });

  it.each(["not_found_proven", "data_expired", "cancelled"] as const)("guarded gone (%s) resumes a pending copy on the replacement road, with one notice and agent input, never a destroy", async absence => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "true";
    const f = await fixture(false, true), first = await f.turn();
    f.provider.resume = async () => ({ providerLeaseId: null, metadata: { expired: true, absence } });
    await fs.writeFile(path.join(f.box, "file"), "lost turn\n"); const copy = await f.capture(first);
    const events: string[] = [];
    testUnsubscribers.push(subscribeCompanyLiveEvents(f.companyId, event => {
      if (event.type === "activity.logged") events.push(String((event.payload.details as { copyBackState?: string })?.copyBackState));
    }));
    const [before] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    await fs.rm(f.box, { recursive: true }); await fs.mkdir(f.box);
    const next = await f.turn(first.lease.id);
    expect(next.lease.providerLeaseId).toBe(`${f.providerLeaseId}-replacement`);
    expect(next.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "replacement", reason: "not_found" });
    expect(next.execution!.session.normalizedSessionId).toBe(f.sessionId);
    const note = `The files from your last turn were not saved: the sandbox they were on is gone. The workspace is at the last whole copy from ${copy.lastWholeCopyAt}; redo any work from that turn that is not there.`;
    expect(JSON.stringify(buildNativeModelEnvelope(next.execution!, { resumedSession: true })).split(note)).toHaveLength(2);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("old\n");
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("old\n");
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(readNativeWorkspaceCopyBack(after.runnerProfileJson?.nativeWorkspaceCopyBack)).toMatchObject({ state: "incomplete", reason: "source_sandbox_gone", sourceGoneAt: expect.any(String), lastWholeCopyAt: copy.lastWholeCopyAt });
    expect(after.resultJson).toEqual(before.resultJson); expect(after.status).toBe(before.status); expect(after.sessionIdAfter).toBe(before.sessionIdAfter);
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(false);
    expect(await nativeWorkspaceExportPendingForResource(db, first.lease, null)).toBe(false);
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("expired");
    expect(f.calls).not.toContain("environmentDestroyLease"); expect(f.calls).not.toContain("environmentReleaseLease");
    expect(await abandonProviderConfirmedGoneCopyBack({ db, companyId: f.companyId, workspaceId: f.workspaceId, issueId: f.issueId,
      leaseId: first.lease.id, runId: next.runId, reply: { providerLeaseId: null, metadata: { expired: true, absence } } })).toBe(true);
    expect(events).toEqual(["incomplete"]);
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    expect(comments.map(comment => comment.body)).toEqual(["Some files from the last turn could not be saved: the sandbox they were on is gone."]);
    await fs.writeFile(path.join(f.box, "file"), "next turn\n"); await f.capture(next);
    await resumeNativeWorkspaceSync({ db, runId: next.runId, target: next.target }); await settleNativeWorkspaceCopyBack(db, f.companyId, next.runId);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("next turn\n");
  });

  it("a changed source binding rolls back every gone update and event in the physical chain", async () => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "true";
    const f = await fixture(), first = await f.turn(); await f.capture(first);
    const next = await f.turn(first.lease.id); await f.capture(next);
    await db.update(nativeRunFinalizations).set({ phase: "observed" }).where(eq(nativeRunFinalizations.runId, next.runId));
    await expect(abandonProviderConfirmedGoneCopyBack({ db, companyId: f.companyId, workspaceId: f.workspaceId, issueId: f.issueId,
      leaseId: next.lease.id, runId: next.runId, reply: { providerLeaseId: null, metadata: { expired: true, absence: "not_found_proven" } } })).rejects.toThrow("binding_changed");
    for (const runId of [first.runId, next.runId]) {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(readNativeWorkspaceCopyBack(run.runnerProfileJson?.nativeWorkspaceCopyBack)?.state).toBe("pending");
    }
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(true);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(0);
  });

  it("a failed replacement retains the durable gone proof and original session backup for retry", async () => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "true";
    const f = await fixture(false, true), first = await f.turn(); await f.capture(first);
    f.provider.failAcquire = true;
    await expect(f.turn(first.lease.id)).rejects.toThrow("injected replacement creation failure");
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("expired");
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(false);
    // Switching OFF forbids new decisions, but cannot resurrect this proven
    // absent allocation or consume its durable retry/session-backup binding.
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "false";
    f.provider.failAcquire = false;
    const next = await f.turn(first.lease.id);
    expect(next.lease.providerLeaseId).toBe(`${f.providerLeaseId}-replacement`);
    expect(next.execution!.session.normalizedSessionId).toBe(f.sessionId);
    expect(JSON.stringify(buildNativeModelEnvelope(next.execution!, { resumedSession: true })).split("The files from your last turn were not saved:")).toHaveLength(2);
    expect(f.calls.filter(call => call === "environmentResumeLease")).toHaveLength(1);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(1);
    expect(f.calls).not.toContain("environmentDestroyLease");
  });

  it.each(["off", "timeout", "5xx", "unknown", "bare_expired", "sentinel_unrecorded", "sentinel_mismatch", "unrecognized_absence", "identity_mismatch", "error_text"] as const)("pending copy stays fail-closed for %s, without disposal or false gone notice", async mode => {
    if (mode !== "off") process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "true";
    const f = await fixture(false, true), first = await f.turn(); await f.capture(first);
    f.provider.resume = async () => {
      if (["timeout", "5xx", "error_text"].includes(mode)) throw new Error(mode === "error_text" ? "sandbox_data_expired 404 gone" : mode === "5xx" ? "HTTP 500" : "provider resume timed out");
      return { providerLeaseId: null, metadata: mode === "off" ? { expired: true, absence: "not_found_proven" }
        : mode === "bare_expired" ? { expired: true }
        : mode === "sentinel_unrecorded" || mode === "sentinel_mismatch" ? { expired: true, absence: mode }
        : mode === "unrecognized_absence" ? { expired: true, absence: "unknown" }
        : mode === "identity_mismatch" ? { expired: true, absence: "not_found_proven", workspaceSentinel: { result: "mismatch" } } : {} };
    };
    await expect(f.turn(first.lease.id)).rejects.toThrow();
    expect(f.calls.filter(call => call === "environmentAcquireLease")).toHaveLength(1);
    expect(f.calls).not.toContain("environmentDestroyLease"); expect(f.calls).not.toContain("environmentReleaseLease");
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(true);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(0);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(readNativeWorkspaceCopyBack(run.runnerProfileJson?.nativeWorkspaceCopyBack)?.state).toBe("pending");
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
  });

  it.each([
    { name: "bare expired", metadata: { expired: true } },
    { name: "sentinel unrecorded", metadata: { expired: true, absence: "sentinel_unrecorded" } },
    { name: "sentinel mismatch", metadata: { expired: true, absence: "sentinel_mismatch" } },
    { name: "sentinel mismatch without proof", metadata: { expired: true, workspaceSentinel: { result: "mismatch" } } },
    { name: "unknown absence", metadata: { expired: true, absence: "unknown" } },
    { name: "sentinel mismatch with proof", metadata: { expired: true, absence: "not_found_proven", workspaceSentinel: { result: "mismatch" } } },
  ])("an unproved incomplete source ($name) takes F1 with its live files pinned and the agent warned", async ({ metadata }) => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "true";
    const f = await fixture(false, true), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "live uncopied turn\n"); const copy = await f.capture(first);
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, { reason: "sandbox_copy_unavailable", permanent: true });
    // The source is already settled, not inside the unrelated 20s recent-lease grace window.
    await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - 3 * 60_000) }).where(eq(heartbeatRuns.id, first.runId));
    const [before] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    f.provider.resume = async () => ({ providerLeaseId: null, metadata });
    f.provider.replacementCwd = path.join(f.box, "..", "replacement");
    await fs.mkdir(f.provider.replacementCwd);
    const next = await f.turn(first.lease.id);
    expect(next.lease.providerLeaseId).toBe(`${f.providerLeaseId}-replacement`);
    expect(next.execution!.session.normalizedSessionId).toBe(f.sessionId);
    const note = `The files from your last turn are still on the previous sandbox, which is kept; they could not be copied here. The workspace is at the last whole copy from ${copy.lastWholeCopyAt}; redo any work from that turn that is not there.`;
    const selected = JSON.stringify(buildNativeModelEnvelope(next.execution!, { resumedSession: true }));
    expect(selected.split(note)).toHaveLength(2); expect(selected).not.toContain("the sandbox they were on is gone");
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("old\n");
    expect(await fs.readFile(path.join(f.provider.replacementCwd, "file"), "utf8")).toBe("old\n");
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("live uncopied turn\n");
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    const incomplete = readNativeWorkspaceCopyBack(after.runnerProfileJson?.nativeWorkspaceCopyBack);
    expect(incomplete).toMatchObject({ state: "incomplete", reason: "source_unreachable", lastWholeCopyAt: copy.lastWholeCopyAt });
    expect(incomplete?.sourceGoneAt).toBeUndefined();
    expect(after.status).toBe(before.status); expect(after.resultJson).toEqual(before.resultJson); expect(after.sessionIdAfter).toBe(before.sessionIdAfter);
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(true);
    expect(await nativeWorkspaceExportPendingForResource(db, first.lease, null)).toBe(true);
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
    expect(f.calls.filter(call => call === "environmentResumeLease")).toHaveLength(3);
    expect(f.calls).not.toContain("environmentReleaseLease"); expect(f.calls).not.toContain("environmentDestroyLease");
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    expect(comments.map(comment => comment.body)).toEqual([
      "Some files from the last turn could not be saved.",
      "Some files from the last turn are still on the previous sandbox, which is kept. They could not be copied here.",
    ]);
  });

  it.each([false, true].flatMap(enabled => ["not_found_proven", "data_expired", "cancelled"].map(absence => ({ enabled, absence }))))("incomplete provider-confirmed $absence obeys the gone switch ($enabled), otherwise keeps the trace pinned", async ({ enabled, absence }) => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = String(enabled);
    const f = await fixture(), first = await f.turn(); await f.capture(first);
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, { reason: "workspace_copy_failed", permanent: true });
    const resume = vi.fn(async () => { throw new RetainedSandboxAbsentError({ providerLeaseId: null, metadata: { expired: true, absence } }); });
    vi.spyOn(harnessBackups, "verifyRecoverableNativeHarnessBackup").mockResolvedValue(true);
    const runtime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox", resumeRunLease: resume,
      resolveCapabilities: async () => { throw new Error("unexpected capability read"); }, releaseRunLease: async () => { throw new Error("must not dispose source"); },
      acquireRunLease: async input => f.service.acquireLease({ companyId: f.companyId, environmentId: f.environment.id, executionWorkspaceId: f.workspaceId,
        issueId: f.issueId, heartbeatRunId: input.heartbeatRunId, leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId: `${f.providerLeaseId}-replacement`, metadata: { agentId: f.agentId, remoteCwd: f.box } }),
    }] });
    const next = await f.turn(first.lease.id, runtime);
    const selected = JSON.stringify(buildNativeModelEnvelope(next.execution!, { resumedSession: true }));
    expect(selected.split(enabled ? "The files from your last turn were not saved: the sandbox they were on is gone." : "The files from your last turn are still on the previous sandbox, which is kept; they could not be copied here.")).toHaveLength(2);
    expect(resume).toHaveBeenCalledTimes(enabled ? 1 : 3);
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(!enabled);
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe(enabled ? "expired" : "active");
  });

  it.each([false, true])("a synchronous recovery successor advances the workspace tail without re-exporting the old incomplete source (gone: %s)", async gone => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = String(gone);
    const f = await fixture(), first = await f.turn(); await f.capture(first);
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, { reason: "workspace_copy_failed", permanent: true });
    const resume = vi.fn(async () => { if (gone) throw new RetainedSandboxAbsentError({ providerLeaseId: null, metadata: { expired: true, absence: "not_found_proven" } }); throw new Error("unreachable"); });
    vi.spyOn(harnessBackups, "verifyRecoverableNativeHarnessBackup").mockResolvedValue(true);
    const runtime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox", resumeRunLease: resume,
      resolveCapabilities: async () => { throw new Error("unexpected capability read"); }, releaseRunLease: async () => { throw new Error("must not dispose old source"); },
      acquireRunLease: async input => f.service.acquireLease({ companyId: f.companyId, environmentId: f.environment.id, executionWorkspaceId: f.workspaceId,
        issueId: f.issueId, heartbeatRunId: input.heartbeatRunId, leasePolicy: "reuse_by_environment", provider: "fake", providerLeaseId: `${f.providerLeaseId}-replacement`, metadata: { agentId: f.agentId, remoteCwd: f.box } }),
    }] });
    const next = await f.turn(first.lease.id, runtime);
    await fs.writeFile(path.join(f.box, "file"), "synchronous new work\n");
    // No sparse capture: this provider must keep the ordinary full-export road.
    await next.prepared.restoreWorkspace();
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    expect(workspace.metadata?.copyBack).toMatchObject({ state: "saved", runId: next.runId });
    expect(workspace.metadata?.nativeWorkspaceCopyBackTail).toEqual({ runId: next.runId, synchronous: true });
    const [old] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(readNativeWorkspaceCopyBack(old.runnerProfileJson?.nativeWorkspaceCopyBack)?.state).toBe("incomplete");
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(!gone);
    await resumeNativeWorkspaceSync({ db, runId: next.runId, target: next.target });
    const third = await f.turn(next.lease.id, runtime);
    expect(resume).toHaveBeenCalledTimes(gone ? 1 : 3);
    expect(third.execution!.task.prompt).not.toContain("last whole copy from");
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("synchronous new work\n");
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("synchronous new work\n");
    // A finalized old successor replay cannot consume a later loss receipt.
    await f.capture(third);
    await settleNativeWorkspaceCopyBack(db, f.companyId, third.runId, { reason: "workspace_copy_failed", permanent: true });
    const fourth = await f.turn(third.lease.id, runtime);
    await db.insert(heartbeatRunEvents).values({ companyId: f.companyId, agentId: f.agentId, runId: fourth.runId, seq: 1, eventType: "turn.started" });
    await resumeNativeWorkspaceSync({ db, runId: next.runId, target: next.target });
    const [later] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, f.workspaceId));
    expect(later.metadata?.copyBack).toMatchObject({ state: "incomplete", runId: third.runId });
  });

  it("retention cannot remove a pending checkpoint or the last captured baseline of an idle conversation", async () => {
    const f = await fixture(), first = await f.turn(); await f.capture(first);
    await db.update(heartbeatRuns).set({ finishedAt: new Date("2020-01-01") }).where(eq(heartbeatRuns.id, first.runId));
    const retention = nativeWorkspaceSyncRetentionService(db, { now: () => new Date("2040-01-01"), dryRun: true });
    const result = await retention.tick({ maxEntries: 200 });
    expect(result.skipped.copy_back_baseline_owned).toBeGreaterThan(0);
    const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.id, first.runId)));
    expect(readNativeWorkspaceCopyBack(run.runnerProfileJson?.nativeWorkspaceCopyBack)?.state).toBe("pending");
  });
});
