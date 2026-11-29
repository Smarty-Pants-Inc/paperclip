import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { execFile, spawn } from "node:child_process";
import { once } from "node:events";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";
const command = promisify(execFile);
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import { agents, companies, completionContracts, createDb, environments, environmentLeases, executionWorkspaces,
  heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, plugins, workspaceOperations, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { workspaceCopyBackScratchBase } from "@paperclipai/adapter-utils/workspace-copy-back";
import { assertSyncOperationsConfined, type SandboxSyncOperation } from "@paperclipai/adapter-utils/sandbox-managed-runtime";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { environmentService } from "../environments.js";
import { subscribeCompanyLiveEvents } from "../live-events.js";
import { environmentRuntimeService, ReusableSandboxResumeError, RunnerHarnessBackupUnavailableError, type EnvironmentRuntimeService } from "../environment-runtime.js";
import { createNativeHarnessBackupStamp, nativeHarnessStateBase } from "./native-harness-backup-stamp.js";
import * as targets from "../environment-execution-target.js";
import type { PluginWorkerManager } from "../plugin-worker-manager.js";
import { RetainedSandboxAbsentError } from "../retained-sandbox-absent-error.js";
import { logger } from "../../middleware/logger.js";
import { abandonProviderConfirmedGoneCopyBack } from "./native-workspace-copy-back-gone.js";
import { hasPendingRunCleanup } from "../execution-blocker.js";
import { nativeWorkspaceSyncRetentionService } from "./native-workspace-sync-retention.js";
import { prepareNativeWorkspaceSync, resumeNativeWorkspaceSync, nativeWorkspaceSyncInternals } from "./native-workspace-sync.js";
import { attemptNativeWorkspaceFinalization } from "./native-workspace-finalizer.js";
import { nativeWorkspaceFinalizationWork } from "./native-workspace-finalization-work.js";
import { nativeWorkspaceExportPendingForResource } from "./native-workspace-finalization-state.js";
import * as harnessBackups from "./native-harness-backup-storage.js";
import { claimNativeCopyBackRecoveryNote, nativeCopyBackRecoveryNote, recoverIncompleteCopyBackForAdmission } from "./native-workspace-copy-back-recovery.js";
import * as recoveryNoticeNotifications from "../native-recovery-notice-notifications.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { nativeRecoveryNoticeWork } from "./native-recovery-notice-work.js";
import { resolveCommittedNativeRecoveryNotices } from "./native-recovery-notices.js";
import { resumeNativeWorkspaceAfterOwnerStop } from "./native-workspace-owner-recovery.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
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
        if (method === "environmentDestroyLease") return undefined;
        if (method === "environmentAcquireLease") {
          if (provider.failAcquire) throw new Error("injected replacement creation failure");
          const initial = ++acquisitions === 1;
          return { providerLeaseId: initial ? providerLeaseId : `${providerLeaseId}-replacement`,
            metadata: { provider: providerKey, image: "fake:test", reuseLease: true, remoteCwd: initial ? box : provider.replacementCwd } };
        }
        throw new Error(`unexpected method ${method}`);
      },
    } as unknown as PluginWorkerManager });
    vi.spyOn(harnessBackups, "verifyRecoverableNativeHarnessBackup").mockImplementation(async input =>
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
    async function turn(previousLeaseId?: string, admission: EnvironmentRuntimeService | undefined = plugin ? runtime : undefined,
      deferredResult = false, beforeNativeBinding = false) {
      const runId = randomUUID(), contractId = randomUUID(), resultId = randomUUID(), sourceInstanceId = randomUUID();
      await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: ++revision, schemaVersion: "paperclip.completion-contract.v1",
        policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
        contractJson: deferredResult ? { revision: "standalone-v1", objective: "Finish",
          criteria: [{ id: "objective", requirement: "Complete the task" }] } : {},
        canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: beforeNativeBinding ? null : issueId,
        completionContractId: contractId, completionContractSha256: contractId, nativeSessionId: runId,
        runnerInstanceId: sourceInstanceId, contextSnapshot: { issueId }, runtimeMode: "native",
        status: admission || deferredResult ? "running" : "succeeded", finishedAt: admission || deferredResult ? null : new Date(),
        sessionIdBefore: sessionId, sessionIdAfter: sessionId });
      // Queue admission owns the issue before acquisition; nativeIssueId is
      // only bound later, in heartbeat/runtime-selection.ts.
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      const lease = admission ? (await admission.acquireRunLease({ companyId, environment: environment as never, issueId, agentId, adapterType: "paperclip_runner",
        heartbeatRunId: runId, persistedExecutionWorkspace: { id: workspaceId, mode: "isolated_workspace" } })).lease
        : await service.acquireLease({ companyId, environmentId: environment.id, executionWorkspaceId: workspaceId, issueId,
          heartbeatRunId: runId, leasePolicy: "reuse_by_environment", provider: providerKey, providerLeaseId,
          replacesReusableLeaseId: previousLeaseId, metadata: { agentId, remoteCwd: box } });
      await service.updateLeaseMetadata(lease.id, { ...lease.metadata, nativeHarnessBackup: {
        schema: "paperclip.native-harness-backup-stamp.v2", normalizedSessionId: sessionId, runnerInstanceId: sourceInstanceId,
        sessionScopeSha256: "a".repeat(64), sourceProviderLeaseId: lease.providerLeaseId, authorizedProviderLeaseId: lease.providerLeaseId,
        manifestSha256: `sha256:${"a".repeat(64)}`, completedAt: new Date().toISOString(),
      } });
      if (beforeNativeBinding) await db.update(heartbeatRuns).set({ nativeIssueId: issueId }).where(eq(heartbeatRuns.id, runId));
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
      if (!deferredResult) {
        await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId, completionContractId: contractId,
          serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
        await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed", resultId });
      }
      if (admission) await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const acceptResult = async () => new PaperclipControlPlanePort(db, { companyId, issueId, runId, agentId,
        sessionId: runId, completionContractId: contractId, completionContractSha256: contractId, sourceInstanceId,
        controlPlaneSourceInstanceId: "bug42-copy-test" }).completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT,
          terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, callerResultId: `${runId}:result` });
      return { runId, lease, prepared, target, execution, acceptResult };
    }
    async function capture(t: Awaited<ReturnType<typeof turn>>) {
      const checkpoint = await t.prepared.captureCopyBack!(); expect(checkpoint).not.toBeNull();
      return publishNativeWorkspaceCopyBack(db, { companyId, runId: t.runId, workspaceId, leaseId: t.lease.id, providerLeaseId: t.lease.providerLeaseId!, ...checkpoint! });
    }
    return { companyId, agentId, issueId, workspaceId, host, box, providerLeaseId, runner, turn, capture, service, environment, sessionId, provider, calls, runtime };
  }

  // catch: https://github.com/Smarty-Pants-Inc/paperclip/commit/b99da72ee43c2de9e6ad0dc9300ea21eab302bda
  // Local PostgreSQL + real frozen files and SIGKILL; not the aws5 live acceptance.
  async function interruptedCapturedCopy(legacyOwner = true) {
    const f = await fixture(), first = await f.turn(undefined, undefined, true);
    for (let index = 0; index < 35; index++) await fs.writeFile(path.join(f.box, `saved-${index}`), `turn one ${index}\n`);
    await f.capture(first);
    const inputPath = path.join(home, `${first.runId}.json`);
    await fs.writeFile(inputPath, JSON.stringify({ connectionString: database.connectionString, companyId: f.companyId,
      runId: first.runId, leaseId: first.lease.id, providerKey: first.target.providerKey,
      remoteCwd: f.box, providerLeaseId: f.providerLeaseId }), { mode: 0o600 });
    const child = spawn(process.execPath, ["--import", fileURLToPath(new URL("../../../node_modules/tsx/dist/loader.mjs", import.meta.url)),
      fileURLToPath(new URL("./native-workspace-copy-back-killed-owner.fixture.ts", import.meta.url)), inputPath],
      { stdio: ["ignore", "pipe", "pipe"], detached: true });
    let output = "", errors = "";
    child.stdout!.on("data", chunk => { output += String(chunk); });
    child.stderr!.on("data", chunk => { errors += String(chunk); });
    const closed = once(child, "close");
    try {
      await vi.waitFor(() => {
        if (child.exitCode !== null) throw new Error(`copy controller exited ${child.exitCode}: ${errors}`);
        expect(output).toContain("BUG42_COPY_IN_PROGRESS");
      }, { timeout: 30_000 });
    } finally { child.kill("SIGKILL"); await closed; await fs.rm(inputPath); }
    const [killed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    const stamped = killed.runnerProfileJson!.nativeWorkspaceFinalizationOwner as Record<string, unknown>;
    expect(stamped.pid).toBe(child.pid);
    // A historical receipt without a child-group stamp cannot be released just
    // because this test observed its parent die. It needs the board attestation.
    expect(stamped.processGroupId).toBe(child.pid);
    const { processGroupId: _legacyGroup, ...historicalOwner } = stamped;
    const owner = legacyOwner ? historicalOwner : stamped;
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...killed.runnerProfileJson,
      nativeWorkspaceFinalizationOwner: owner } }).where(eq(heartbeatRuns.id, first.runId));
    await first.acceptResult();
    const work = nativeWorkspaceFinalizationWork(db, { environmentRuntime: {} as EnvironmentRuntimeService,
      onWorkspaceSettled: async () => {} });
    vi.spyOn(targets, "resolveEnvironmentExecutionTarget").mockResolvedValue(first.target);
    const [entry] = await work.load({ companyId: f.companyId, runId: first.runId });
    expect(entry).toBeDefined();
    const hold = async () => issueRecoveryActionService(db).getActiveForIssue(f.companyId, f.issueId);
    const confirm = async (overrides: Partial<Parameters<typeof resumeNativeWorkspaceAfterOwnerStop>[0]> = {}) => {
      const action = await hold(); expect(action).not.toBeNull();
      return resumeNativeWorkspaceAfterOwnerStop({ db, companyId: f.companyId, issueId: f.issueId,
        runId: first.runId, actionId: action!.id, ownerToken: String(owner.token), controllerAndCopybackStopped: true,
        actorId: "operator", stopEvidence: `SIGKILL and joined close of the exact copy controller ${child.pid}; all its copy commands had joined before the interrupted staging copy.`, ...overrides });
    };
    const saved = async (alreadySaved = false) => {
      if (!alreadySaved) expect((await attemptNativeWorkspaceFinalization({ db, runId: first.runId,
        environmentRuntime: {} as EnvironmentRuntimeService })).kind).toBe("completed");
      for (let index = 0; index < 35; index++) expect(await fs.readFile(path.join(f.host, `saved-${index}`), "utf8")).toBe(`turn one ${index}\n`);
    };
    return { f, first, owner, work, entry, hold, confirm, saved };
  }

  it.each(["finalizer", "notice worker"] as const)("BUG42 keeps the killed copy's owner action open through %s until SAVED", async caller => {
    const row = await interruptedCapturedCopy();
    if (caller === "notice worker") await finalizeNativeRun({ db, runId: row.first.runId, workspaceFinalizeStatus: "pending",
      projectRunStatus: true, skipNativeReviewResponse: true, skipNativeRecoveryNotices: true });
    await row.work.check(row.entry);
    const held = await row.hold(); expect(held).toMatchObject({ status: "active", evidence: { workspaceOwnerRecovery: { state: "operator_required" } } });
    if (caller === "finalizer") await finalizeNativeRun({ db, runId: row.first.runId, workspaceFinalizeStatus: "pending",
      projectRunStatus: true, skipNativeReviewResponse: true });
    else {
      const notices = nativeRecoveryNoticeWork(db);
      const [entry] = await notices.load({ companyId: row.f.companyId, runId: row.first.runId });
      expect(entry).toBeDefined(); await notices.check(entry);
    }
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, held!.id));
    expect(action.status).toBe("active"); expect(action.resolvedAt).toBeNull();
    // The already-committed branch is a second production caller too.
    await finalizeNativeRun({ db, runId: row.first.runId, workspaceFinalizeStatus: "pending", projectRunStatus: true,
      skipNativeReviewResponse: true });
    expect((await row.hold())!.id).toBe(held!.id);
    expect(await fs.readdir(row.f.host)).toEqual(["file"]);
    await row.confirm(); await row.saved();
    const notices = nativeRecoveryNoticeWork(db);
    const [entry] = await notices.load({ companyId: row.f.companyId, runId: row.first.runId });
    expect(entry).toBeDefined(); await notices.check(entry);
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, held!.id)))[0])
      .toMatchObject({ status: "resolved", outcome: "restored" });
  }, 60_000);

  it("BUG42 rechecks a pending captured owner at +30s without spending a copy attempt or loosening proof", async () => {
    const row = await interruptedCapturedCopy();
    await finalizeNativeRun({ db, runId: row.first.runId, workspaceFinalizeStatus: "pending", projectRunStatus: true,
      skipNativeReviewResponse: true, skipNativeRecoveryNotices: true });
    const before = Date.now(), next = await row.work.check(row.entry), after = Date.now();
    expect(next).not.toBeNull();
    expect(next!.dueAt).toBeGreaterThanOrEqual(before + 30_000); expect(next!.dueAt).toBeLessThanOrEqual(after + 30_000);
    for (let recheck = 0; recheck < 3; recheck++) expect(await row.work.check(next!)).not.toBeNull();
    const held = await row.hold(); expect(held!.attemptCount).toBe(1);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, row.first.runId));
    expect(run.runnerProfileJson?.nativeWorkspaceFinalizationOwner).toEqual(row.owner);
    expect(run.runnerProfileJson?.nativeWorkspaceCopyBack).toMatchObject({ state: "pending", attempt: 0 });
    expect(await fs.readdir(row.f.host)).toEqual(["file"]);
  }, 60_000);

  it("BUG42 admits the completed capture's board proof after a successor owns the issue, then saves the 35 files", async () => {
    const row = await interruptedCapturedCopy();
    await finalizeNativeRun({ db, runId: row.first.runId, workspaceFinalizeStatus: "pending", projectRunStatus: true,
      skipNativeReviewResponse: true, skipNativeRecoveryNotices: true });
    await row.work.check(row.entry);
    const successor = await row.f.turn(row.first.lease.id);
    await db.update(issues).set({ executionRunId: successor.runId }).where(eq(issues.id, row.f.issueId));
    await fs.writeFile(path.join(row.f.box, "saved-0"), "turn two\n"); await row.f.capture(successor);
    await fs.writeFile(path.join(row.f.host, "file"), "person's unrelated edit\n");
    const outside = path.join(path.dirname(row.f.host), "outside"); await fs.writeFile(outside, "untouched\n");
    vi.mocked(targets.resolveEnvironmentExecutionTarget).mockImplementation(async input =>
      input.leaseId === row.first.lease.id ? row.first.target : successor.target);
    expect((await attemptNativeWorkspaceFinalization({ db, runId: successor.runId,
      environmentRuntime: {} as EnvironmentRuntimeService })).kind).toBe("retry");
    await expect(row.confirm()).resolves.toMatchObject({ runId: row.first.runId, status: "queued" });
    await expect(row.confirm()).resolves.toMatchObject({ runId: row.first.runId, status: "queued" });
    await row.saved(); // Frozen turn one, never the turn-two live box bytes.
    expect(await fs.readFile(path.join(row.f.host, "file"), "utf8")).toBe("person's unrelated edit\n");
    expect((await attemptNativeWorkspaceFinalization({ db, runId: successor.runId,
      environmentRuntime: {} as EnvironmentRuntimeService })).kind).toBe("completed");
    expect(await fs.readFile(path.join(row.f.host, "saved-0"), "utf8")).toBe("turn two\n");
    expect(await fs.readFile(outside, "utf8")).toBe("untouched\n");
    expect((await db.select().from(issues).where(eq(issues.id, row.f.issueId)))[0].executionRunId).toBe(successor.runId);
  }, 60_000);

  it("BUG42 rediscovers a prematurely resolved hold without rewriting its history", async () => {
    const row = await interruptedCapturedCopy();
    await finalizeNativeRun({ db, runId: row.first.runId, workspaceFinalizeStatus: "pending", projectRunStatus: true,
      skipNativeReviewResponse: true, skipNativeRecoveryNotices: true });
    await row.work.check(row.entry);
    const original = await row.hold();
    // Reproduce the already-shipped bad transition through the untouched pin,
    // not a direct action-state rewrite. Production consumers now guard it.
    await resolveCommittedNativeRecoveryNotices(db, { companyId: row.f.companyId, issueId: row.f.issueId, runId: row.first.runId });
    const [history] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, original!.id));
    expect(history.status).toBe("resolved");
    const restarted = nativeWorkspaceFinalizationWork(db, { environmentRuntime: {} as EnvironmentRuntimeService,
      onWorkspaceSettled: async () => {} });
    const [entry] = await restarted.load({ companyId: row.f.companyId, runId: row.first.runId });
    expect(await restarted.check(entry)).not.toBeNull();
    const repaired = await row.hold();
    expect(repaired).toMatchObject({ status: "active", fingerprint: original!.fingerprint, attemptCount: 1 });
    expect(repaired!.id).not.toBe(original!.id);
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, original!.id)))[0]).toEqual(history);
    await row.confirm(); await row.saved();
    const notices = nativeRecoveryNoticeWork(db), [notice] = await notices.load({ companyId: row.f.companyId, runId: row.first.runId });
    await notices.check(notice);
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, repaired!.id)))[0].status).toBe("resolved");
  }, 60_000);

  it("BUG42 automatically saves after both the killed controller and its stamped child group are proved stopped", async () => {
    const row = await interruptedCapturedCopy(false);
    await finalizeNativeRun({ db, runId: row.first.runId, workspaceFinalizeStatus: "pending", projectRunStatus: true,
      skipNativeReviewResponse: true, skipNativeRecoveryNotices: true });
    expect(await row.work.check(row.entry)).toBeNull();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, row.first.runId));
    expect(run.runnerProfileJson?.nativeWorkspaceCopyBack).toMatchObject({ state: "saved", attempt: 0 });
    expect(run.runnerProfileJson?.nativeWorkspaceFinalizationOwner).toBeUndefined();
    await row.saved(true);
  }, 60_000);

  it.each(["local replay", "reachable export"] as const)("BUG42 settles and wakes the hold after real incomplete-copy recovery by %s without inventing an operation receipt", async route => {
    const row = await interruptedCapturedCopy();
    await finalizeNativeRun({ db, runId: row.first.runId, workspaceFinalizeStatus: "pending", projectRunStatus: true,
      skipNativeReviewResponse: true, skipNativeRecoveryNotices: true });
    await row.work.check(row.entry);
    const held = await row.hold(); await row.confirm();
    if (route === "local replay") {
      await expect(resumeNativeWorkspaceSync({ db, runId: row.first.runId, target: row.first.target, assertOwnership: async () => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, row.first.runId));
        if (readNativeWorkspaceCopyBack(run.runnerProfileJson?.nativeWorkspaceCopyBack)?.transferredAt) throw new Error("held after durable transfer, before merge");
      } })).rejects.toThrow("held after durable transfer");
    }
    // Exercise the existing failure-settlement seam; no saved fact is seeded.
    await settleNativeWorkspaceCopyBack(db, row.f.companyId, row.first.runId, { reason: "workspace_copy_failed", permanent: true });
    const notices = nativeRecoveryNoticeWork(db), scope = { companyId: row.f.companyId, runId: row.first.runId };
    const [pending] = await notices.load(scope); await notices.check(pending);
    expect((await row.hold())!.id).toBe(held!.id);
    const wake = vi.spyOn(recoveryNoticeNotifications, "notifyNativeRecoveryNotices");
    const resumed = vi.fn(async () => row.first.lease);
    await expect(recoverIncompleteCopyBackForAdmission({ db, runtime: { resumeRunLease: resumed } as unknown as EnvironmentRuntimeService,
      companyId: row.f.companyId, workspaceId: row.f.workspaceId, issueId: row.f.issueId, runId: randomUUID(),
      agentId: row.f.agentId, environment: row.f.environment as never })).resolves.toMatchObject({ fallback: route === "local replay" });
    expect(resumed).toHaveBeenCalledTimes(route === "local replay" ? 0 : 1);
    await row.saved(true);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, row.first.runId));
    expect(run.runnerProfileJson?.nativeWorkspaceCopyBack).toMatchObject({ state: "saved" });
    expect(await db.select().from(workspaceOperations).where(and(eq(workspaceOperations.heartbeatRunId, row.first.runId),
      eq(workspaceOperations.status, "succeeded")))).toEqual([]);
    // Even SAVED does not authorize settlement with a mismatched allocation.
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...run.runnerProfileJson,
      nativeWorkspaceCopyBack: { ...(run.runnerProfileJson!.nativeWorkspaceCopyBack as Record<string, unknown>), providerLeaseId: randomUUID() } } })
      .where(eq(heartbeatRuns.id, row.first.runId));
    const [mismatched] = await notices.load(scope); await notices.check(mismatched);
    expect((await row.hold())!.id).toBe(held!.id);
    await db.update(heartbeatRuns).set({ runnerProfileJson: run.runnerProfileJson }).where(eq(heartbeatRuns.id, row.first.runId));
    const [savedNotice] = await notices.load(scope); await notices.check(savedNotice);
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, held!.id)))[0])
      .toMatchObject({ status: "resolved", outcome: "restored" });
    expect(wake).toHaveBeenCalledWith(expect.anything(), scope);
  }, 60_000);

  it.each(["token", "fingerprint", "workspace", "source lease", "provider allocation", "accepted result", "company"] as const)(
    "BUG42 rejects changed %s at the completed-capture board door without writing files or clearing the owner", async change => {
      const row = await interruptedCapturedCopy();
      await finalizeNativeRun({ db, runId: row.first.runId, workspaceFinalizeStatus: "pending", projectRunStatus: true,
        skipNativeReviewResponse: true, skipNativeRecoveryNotices: true });
      await row.work.check(row.entry);
      const [before] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, row.first.runId));
      const profile = before.runnerProfileJson!;
      if (change === "fingerprint") await db.update(heartbeatRuns).set({ runnerProfileJson: { ...profile,
        nativeWorkspaceFinalizationOwner: { ...row.owner, processGroupId: 999999 } } }).where(eq(heartbeatRuns.id, before.id));
      if (change === "workspace" || change === "source lease" || change === "provider allocation") {
        const key = change === "workspace" ? "workspaceId" : change === "source lease" ? "leaseId" : "providerLeaseId";
        const copy = { ...(profile.nativeWorkspaceCopyBack as Record<string, unknown>), [key]: randomUUID() };
        await db.update(heartbeatRuns).set({ runnerProfileJson: { ...profile, nativeWorkspaceCopyBack: copy } }).where(eq(heartbeatRuns.id, before.id));
      }
      if (change === "accepted result") {
        const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, before.id));
        await db.update(nativeRunResults).set({ schemaStatus: "rejected" }).where(eq(nativeRunResults.id, coordinator.resultId!));
      }
      const [fenced] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, before.id));
      await expect(row.confirm(change === "token" ? { ownerToken: randomUUID() } : change === "company" ? { companyId: randomUUID() } : {})).rejects.toThrow();
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, before.id)))[0]).toEqual(fenced);
      expect((await row.hold())!.status).toBe("active");
      expect(await fs.readdir(row.f.host)).toEqual(["file"]);
    }, 60_000);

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

  // catch: https://github.com/Smarty-Pants-Inc/paperclip/commit/80ed6a00f5
  // BUG58: the captured continuation marker also covers SAVED copies. Only
  // wholly SAVED captures may bypass the default-OFF gone-source guard.
  it.each([true, false])("BUG58 SAVED + gone takes the stock replacement road with a verified backup (expired: %s)", async expired => {
    const f = await fixture(false, true), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "saved turn\n"); await f.capture(first);
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
    const [before] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(before.runnerProfileJson?.nativeWorkspaceSync).toMatchObject({ copyBackCaptured: true });
    expect(readNativeWorkspaceCopyBack(before.runnerProfileJson?.nativeWorkspaceCopyBack)?.state).toBe("saved");

    // Use the real lease-bound verifier, not this suite's pending-copy stub.
    vi.restoreAllMocks();
    const sessionScopeId = randomUUID(), runnerInstanceId = randomUUID();
    const backupRoot = path.join(nativeHarnessStateBase(), createHash("sha256").update(sessionScopeId).digest("hex"), "failover-backups", "current");
    await fs.mkdir(path.join(backupRoot, "runner"), { recursive: true });
    await fs.mkdir(path.join(backupRoot, "codex-home", "sessions"), { recursive: true });
    await fs.writeFile(path.join(backupRoot, "runner", "runner-state.json"), "runner-state");
    await fs.writeFile(path.join(backupRoot, "codex-home", "sessions", "thread.jsonl"), "same-conversation\n");
    const { buildNativeHarnessBackupManifest } = await import("./native-session-executor.js");
    const manifest = buildNativeHarnessBackupManifest({ backupRoot, runnerInstanceId,
      execution: { ...first.execution!, provider: { kind: "codex", model: null, approvalPolicy: "never" },
        session: { ...first.execution!.session, driverKind: "codex_app_server", protocolVersion: 1 } } as never,
      providerSessionIdentity: { providerSessionId: "thread-1", providerBackendSessionId: "session-1", providerSessionIdentity: null },
      sourceProviderLeaseId: f.providerLeaseId });
    const manifestPath = path.join(backupRoot, "manifest.json");
    await fs.writeFile(manifestPath, JSON.stringify(manifest));
    const stamp = createNativeHarnessBackupStamp({ manifestPath, sessionScopeId, runnerInstanceId,
      authorizedProviderLeaseId: f.providerLeaseId, normalizedSessionId: f.sessionId, completedAt: manifest.completedAt });
    await f.service.updateLeaseMetadata(first.lease.id, { ...first.lease.metadata, nativeHarnessBackup: stamp });
    expect(await harnessBackups.verifyRecoverableNativeHarnessBackup({ db, companyId: f.companyId, stamp, providerLeaseId: f.providerLeaseId })).toBe(true);
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "false";
    f.provider.resume = async () => ({ providerLeaseId: null, metadata: { expired } });
    await fs.rm(f.box, { recursive: true }); await fs.mkdir(f.box);

    const next = await f.turn(first.lease.id);
    expect(next.lease.providerLeaseId).toBe(`${f.providerLeaseId}-replacement`);
    expect(next.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "replacement", reason: expired ? "not_found" : "expired" });
    expect(next.execution!.session.normalizedSessionId).toBe(f.sessionId);
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("saved turn\n");
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("saved turn\n");
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("expired");
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(after.runnerProfileJson?.nativeWorkspaceCopyBack).toEqual(before.runnerProfileJson?.nativeWorkspaceCopyBack);
    expect(after.sessionIdAfter).toBe(before.sessionIdAfter);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(0);
  });

  // A lease can have multiple committed captures. Keep the older SAVED row
  // first in insertion order: neither it nor a state-filtered lookup may hide
  // a newer unsaved capture, including an unknown or missing state.
  it.each(["pending", "incomplete", null, "future_state", "saved"] as const)("BUG58 older SAVED + newer %s on one lease keeps the gone guard unless every capture is SAVED", async state => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "false";
    const f = await fixture(false, true), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "saved turn\n"); await f.capture(first);
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    const [older] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    const copy = readNativeWorkspaceCopyBack(older.runnerProfileJson?.nativeWorkspaceCopyBack)!;
    const runId = randomUUID(), resultId = randomUUID();
    // Persist a second committed result/capture with the SAME lease/workspace/
    // issue/agent bindings, without handing ownership to a new logical lease.
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, id: runId,
      issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native", status: "succeeded",
      completionContractId: older.completionContractId, completionContractSha256: older.completionContractSha256,
      nativeSessionId: runId, sessionIdBefore: f.sessionId, sessionIdAfter: f.sessionId,
      createdAt: new Date(older.createdAt.getTime() + 1_000), finishedAt: new Date(),
      runnerProfileJson: { ...older.runnerProfileJson, nativeWorkspaceCopyBack: { ...copy,
        runId, predecessorRunId: first.runId, state, startedAt: new Date().toISOString() } } });
    await db.insert(nativeRunResults).values({ id: resultId, companyId: f.companyId, issueId: f.issueId, runId,
      completionContractId: older.completionContractId!, serverFingerprint: resultId,
      schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId,
      runId, phase: "committed", resultId });
    await fs.rm(f.box, { recursive: true }); await fs.mkdir(f.box);

    if (state === "saved") {
      const next = await f.turn(first.lease.id);
      expect(next.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "replacement", reason: "not_found" });
      expect(next.lease.providerLeaseId).toBe(`${f.providerLeaseId}-replacement`);
      expect(next.execution!.session.normalizedSessionId).toBe(f.sessionId);
      expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("saved turn\n");
    } else {
      const error = await f.turn(first.lease.id).catch(error => error);
      expect(error).toBeInstanceOf(ReusableSandboxResumeError);
      expect(error.message).toContain("cause=native_workspace_copy_back_source_must_be_retained");
      expect(error.message).toContain("the lease was preserved and no replacement was created");
      expect(error.cause).toMatchObject({ code: "native_workspace_copy_back_source_must_be_retained",
        message: "native_workspace_copy_back_source_must_be_retained" });
      expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
      expect(await f.service.listLeases(f.environment.id)).toHaveLength(1);
      expect(f.calls).not.toContain("environmentDestroyLease");
      const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(after.runnerProfileJson?.nativeWorkspaceCopyBack).toMatchObject({ state });
    }
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("saved turn\n");
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(0);
  });

  // catch: https://github.com/Smarty-Pants-Inc/paperclip/commit/80ed6a00f5
  // A terminal-failure capture still owns unsaved bytes. A later run without
  // any capture on this lease owns no copy obligation and contributes no row.
  it.each([
    ["older_saved_newer_failed_pending_gone", true],
    ["saved_plus_uncaptured_later_run_gone_replaces", false],
  ] as const)("BUG58 %s", async (_cell, captured) => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "false";
    const f = await fixture(false, true), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "saved turn\n"); await f.capture(first);
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    const [older] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    const copy = readNativeWorkspaceCopyBack(older.runnerProfileJson?.nativeWorkspaceCopyBack)!;
    expect(copy.state).toBe("saved");
    // This is B's new pending capture, not A's completed transfer receipt.
    const { transferredAt: _transferredAt, finishedAt: _finishedAt, ...pendingCopy } = copy;
    const runId = randomUUID(), resultId = randomUUID();
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, id: runId,
      issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native", status: captured ? "failed" : "succeeded",
      completionContractId: older.completionContractId, completionContractSha256: older.completionContractSha256,
      nativeSessionId: runId, sessionIdBefore: f.sessionId, sessionIdAfter: f.sessionId,
      createdAt: new Date(older.createdAt.getTime() + 1_000), finishedAt: new Date(),
      runnerProfileJson: captured ? { ...older.runnerProfileJson, nativeWorkspaceCopyBack: { ...pendingCopy,
        runId, predecessorRunId: first.runId, state: "pending", startedAt: new Date().toISOString() } } : {} });
    if (!captured) await db.insert(nativeRunResults).values({ id: resultId, companyId: f.companyId, issueId: f.issueId, runId,
      completionContractId: older.completionContractId!, serverFingerprint: resultId,
      schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId,
      phase: captured ? "terminal_failure" : "committed", resultId: captured ? null : resultId });
    await fs.rm(f.box, { recursive: true }); await fs.mkdir(f.box);

    if (captured) {
      const error = await f.turn(first.lease.id).catch(error => error);
      expect(error).toBeInstanceOf(ReusableSandboxResumeError);
      expect(error.message).toContain("cause=native_workspace_copy_back_source_must_be_retained");
      expect(error.message).toContain("the lease was preserved and no replacement was created");
      expect(error.cause).toMatchObject({ code: "native_workspace_copy_back_source_must_be_retained" });
      expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
      expect(await f.service.listLeases(f.environment.id)).toHaveLength(1);
      expect(f.calls.filter(call => call === "environmentAcquireLease")).toHaveLength(1);
      expect(f.calls).not.toContain("environmentDestroyLease");
      expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(true);
    } else {
      const next = await f.turn(first.lease.id);
      expect(next.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "replacement", reason: "not_found" });
      expect(next.lease.providerLeaseId).toBe(`${f.providerLeaseId}-replacement`);
      expect(next.execution!.session.normalizedSessionId).toBe(f.sessionId);
      expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("saved turn\n");
      expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("expired");
    }
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [finalization] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    expect(after.runnerProfileJson?.nativeWorkspaceCopyBack).toEqual(captured
      ? expect.objectContaining({ state: "pending", leaseId: first.lease.id, workspaceId: f.workspaceId }) : undefined);
    expect(finalization.phase).toBe(captured ? "terminal_failure" : "committed");
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("saved turn\n");
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(0);
  });

  // catch: https://github.com/Smarty-Pants-Inc/paperclip/commit/80ed6a00f5
  // Capture custody does not depend on the run being in a terminal-status list.
  // Both rows are distinct from the asking run and bound to this same lease.
  it.each([
    ["older_saved_newer_interrupted_pending_gone", "interrupted"],
    ["older_saved_other_running_pending_gone", "running"],
  ] as const)("BUG58 %s", async (_cell, status) => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "false";
    const f = await fixture(false, true), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "saved turn\n"); await f.capture(first);
    await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
    await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    const [older] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    const copy = readNativeWorkspaceCopyBack(older.runnerProfileJson?.nativeWorkspaceCopyBack)!;
    expect(copy.state).toBe("saved");
    const { transferredAt: _transferredAt, finishedAt: _finishedAt, ...pendingCopy } = copy;
    const runId = randomUUID();
    const pendingCapture = { ...pendingCopy, runId, predecessorRunId: first.runId,
      state: "pending", startedAt: new Date().toISOString() };
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, id: runId,
      issueId: f.issueId, nativeIssueId: f.issueId, runtimeMode: "native", status,
      completionContractId: older.completionContractId, completionContractSha256: older.completionContractSha256,
      nativeSessionId: runId, sessionIdBefore: f.sessionId, sessionIdAfter: f.sessionId,
      createdAt: new Date(older.createdAt.getTime() + 1_000), finishedAt: status === "running" ? null : new Date(),
      runnerProfileJson: { ...older.runnerProfileJson, nativeWorkspaceCopyBack: pendingCapture } });
    await fs.rm(f.box, { recursive: true }); await fs.mkdir(f.box);

    const error = await f.turn(first.lease.id).catch(error => error);
    expect(error).toBeInstanceOf(ReusableSandboxResumeError);
    expect(error.message).toContain("cause=native_workspace_copy_back_source_must_be_retained");
    expect(error.message).toContain("the lease was preserved and no replacement was created");
    expect(error.cause).toMatchObject({ code: "native_workspace_copy_back_source_must_be_retained" });
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
    expect(await f.service.listLeases(f.environment.id)).toHaveLength(1);
    expect(f.calls.filter(call => call === "environmentAcquireLease")).toHaveLength(1);
    expect(f.calls).not.toContain("environmentDestroyLease");
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(true);
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [olderAfter] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(after.status).toBe(status);
    expect(after.runnerProfileJson?.nativeWorkspaceCopyBack).toEqual(pendingCapture);
    expect(olderAfter.runnerProfileJson?.nativeWorkspaceCopyBack).toEqual(older.runnerProfileJson?.nativeWorkspaceCopyBack);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("saved turn\n");
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(0);
  });

  it("BUG58 PENDING + gone + switch OFF preserves the source and carries the real inner cause", async () => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "false";
    const f = await fixture(false, true), first = await f.turn(); await f.capture(first);
    const error = await f.turn(first.lease.id).catch(error => error);
    expect(error).toBeInstanceOf(ReusableSandboxResumeError);
    expect(error.message).toContain("cause=native_workspace_copy_back_source_must_be_retained");
    expect(error.message).toContain("the lease was preserved and no replacement was created");
    expect(error.cause).toMatchObject({ code: "native_workspace_copy_back_source_must_be_retained", message: "native_workspace_copy_back_source_must_be_retained" });
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
    expect((await f.service.listLeases(f.environment.id))).toHaveLength(1);
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(true);
    expect(f.calls.filter(call => call === "environmentAcquireLease")).toHaveLength(1);
    expect(f.calls).not.toContain("environmentDestroyLease");
  });

  it("BUG58 a capture becoming INCOMPLETE during gone resume remains guarded until positively SAVED", async () => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "false";
    const f = await fixture(false, true), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "uncopied turn\n"); await f.capture(first);
    f.provider.resume = async () => {
      await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId, { reason: "sandbox_copy_unavailable", permanent: true });
      return { providerLeaseId: null, metadata: { expired: true, absence: "not_found_proven" } };
    };
    const error = await f.turn(first.lease.id).catch(error => error);
    expect(f.calls).not.toContain("environmentDestroyLease");
    expect((await f.service.listLeases(f.environment.id))).toHaveLength(1);
    expect(error).toBeInstanceOf(ReusableSandboxResumeError);
    expect(error.message).toContain("cause=native_workspace_copy_back_source_must_be_retained");
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(true);
    expect(await fs.readFile(path.join(f.host, "file"), "utf8")).toBe("old\n");
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("uncopied turn\n");
  });

  it.each(["pending", "saved"] as const)("BUG58 %s + gone without a verified backup preserves the stock safety refusal", async state => {
    const f = await fixture(false, true), first = await f.turn(); await f.capture(first);
    if (state === "saved") {
      await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
      await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    }
    await f.service.updateLeaseMetadata(first.lease.id, { ...first.lease.metadata, nativeHarnessBackup: null });
    const error = await f.turn(first.lease.id).catch(error => error);
    if (state === "pending") {
      expect(error).toBeInstanceOf(ReusableSandboxResumeError);
      expect(error.message).toContain("cause=runner_harness_backup_unavailable");
      expect(error.message).toContain("the lease was preserved and no replacement was created");
      expect(error.cause).toBeInstanceOf(RunnerHarnessBackupUnavailableError);
      expect(error.cause).toMatchObject({ code: "runner_harness_backup_unavailable", message: expect.stringContaining("no complete verified failover backup is available") });
    } else expect(error).toBeInstanceOf(RunnerHarnessBackupUnavailableError);
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
    expect((await f.service.listLeases(f.environment.id))).toHaveLength(1);
    expect(f.calls.filter(call => call === "environmentAcquireLease")).toHaveLength(1);
    expect(f.calls).not.toContain("environmentDestroyLease");
  });

  it.each(["pending", "saved"] as const)("BUG58 %s capture still admits active-lease continuation on the same allocation", async state => {
    const f = await fixture(false, true), first = await f.turn();
    await fs.writeFile(path.join(f.box, "file"), "captured turn\n"); await f.capture(first);
    if (state === "saved") {
      await resumeNativeWorkspaceSync({ db, runId: first.runId, target: first.target });
      await settleNativeWorkspaceCopyBack(db, f.companyId, first.runId);
    }
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
    f.provider.resume = async () => ({ providerLeaseId: f.providerLeaseId, metadata: { remoteCwd: f.box } });
    const next = await f.turn(first.lease.id);
    expect(next.lease.providerLeaseId).toBe(f.providerLeaseId);
    expect(next.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "resumed" });
    expect(next.prepared.mode).toBe("adopt_remote");
    expect(next.execution!.session.normalizedSessionId).toBe(f.sessionId);
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("captured turn\n");
    expect(f.calls.filter(call => call === "environmentAcquireLease")).toHaveLength(1);
    expect(f.calls).not.toContain("environmentDestroyLease");
  });

  // catch: BUGS-53, aws2 HO b0 recall runs 8624e50a / 8dcfa811 (brief).
  // Real PostgreSQL and the real lease-bound backup verifier, not the fixture's stub.
  async function verifiedGoneSave(f: Awaited<ReturnType<typeof fixture>>, first: Awaited<ReturnType<Awaited<ReturnType<typeof fixture>>["turn"]>>) {
    vi.mocked(harnessBackups.verifyRecoverableNativeHarnessBackup).mockRestore();
    const sessionScopeId = randomUUID(), runnerInstanceId = randomUUID();
    const backupRoot = path.join(nativeHarnessStateBase(), createHash("sha256").update(sessionScopeId).digest("hex"), "failover-backups", "current");
    await fs.mkdir(path.join(backupRoot, "runner"), { recursive: true });
    await fs.mkdir(path.join(backupRoot, "codex-home", "sessions"), { recursive: true });
    await fs.writeFile(path.join(backupRoot, "runner", "runner-state.json"), "settled-runner-state");
    await fs.writeFile(path.join(backupRoot, "codex-home", "sessions", "thread.jsonl"), "saved-conversation\n");
    const { buildNativeHarnessBackupManifest } = await import("./native-session-executor.js");
    const manifest = buildNativeHarnessBackupManifest({ backupRoot, runnerInstanceId, execution: first.execution!,
      providerSessionIdentity: { providerSessionId: "thread-1", providerBackendSessionId: "session-1", providerSessionIdentity: null },
      sourceProviderLeaseId: f.providerLeaseId });
    const manifestPath = path.join(backupRoot, "manifest.json");
    await fs.writeFile(manifestPath, JSON.stringify(manifest));
    const stamp = createNativeHarnessBackupStamp({ manifestPath, sessionScopeId, runnerInstanceId,
      authorizedProviderLeaseId: f.providerLeaseId, normalizedSessionId: f.sessionId, completedAt: manifest.completedAt });
    const lease = (await f.service.getLeaseById(first.lease.id))!;
    await f.service.updateLeaseMetadata(lease.id, { ...lease.metadata, nativeHarnessBackup: stamp });
    expect(await harnessBackups.verifyRecoverableNativeHarnessBackup({ db, companyId: f.companyId, stamp, providerLeaseId: f.providerLeaseId })).toBe(true);
    return { stamp, backupRoot };
  }

  it("BUG53 historical gone receipts do not invent a missing conversation save time", () => {
    expect(nativeCopyBackRecoveryNote({ reason: "source_sandbox_gone", lastWholeCopyAt: "2026-11-28T19:00:00.000Z" })).toBe(
      "The sandbox was deleted. The conversation continues from its last save (save time unavailable). Files changed in that sandbox after 2026-11-28T19:00:00.000Z could not be recovered.");
  });

  it("BUG53 b0: NULL native_issue_id admitted to this task continues with saved-at notice and incomplete copy", async () => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "true";
    const f = await fixture(false, true), first = await f.turn();
    const { stamp } = await verifiedGoneSave(f, first);
    await fs.writeFile(path.join(f.box, "file"), "unrecoverable newer files\n");
    const copy = await f.capture(first);
    let successorId: string | undefined;
    f.provider.resume = async () => {
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "running")));
      const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      expect(run.nativeIssueId).toBeNull(); expect(run.contextSnapshot?.issueId).toBe(f.issueId);
      expect(issue.executionRunId).toBe(run.id); successorId = run.id;
      return { providerLeaseId: null, metadata: { expired: true, absence: "not_found_proven" } };
    };
    await fs.rm(f.box, { recursive: true }); await fs.mkdir(f.box);
    const next = await f.turn(first.lease.id, f.runtime, false, true);
    expect(next.runId).toBe(successorId);
    expect(next.lease.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "replacement", reason: "not_found" });
    expect(next.execution!.session.normalizedSessionId).toBe(f.sessionId);
    const note = `The sandbox was deleted. The conversation continues from its last save, at ${stamp.completedAt}. Files changed in that sandbox after ${copy.lastWholeCopyAt} could not be recovered.`;
    expect(next.execution!.task.prompt).toContain(`System note: ${note}`);
    expect(JSON.stringify(buildNativeModelEnvelope(next.execution!, { resumedSession: true })).split(note)).toHaveLength(2);
    expect((await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).map(comment => comment.body)).toEqual([note]);
    const [source] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, first.runId));
    expect(readNativeWorkspaceCopyBack(source.runnerProfileJson?.nativeWorkspaceCopyBack)).toMatchObject({ state: "incomplete", reason: "source_sandbox_gone", lastWholeCopyAt: copy.lastWholeCopyAt });
    expect(await fs.readFile(path.join(f.box, "file"), "utf8")).toBe("old\n");
    expect(f.calls).not.toContain("environmentDestroyLease");
  });

  it("BUG53 unverified stamped backup refuses and logs its fixed preservationFailure", async () => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "true";
    const f = await fixture(false, true), first = await f.turn(); await f.capture(first);
    const { stamp, backupRoot } = await verifiedGoneSave(f, first);
    await fs.writeFile(path.join(backupRoot, "runner", "runner-state.json"), "tampered payload");
    expect(await harnessBackups.verifyRecoverableNativeHarnessBackup({ db, companyId: f.companyId, stamp, providerLeaseId: f.providerLeaseId })).toBe(false);
    const warning = vi.spyOn(logger, "warn");
    const error = await f.turn(first.lease.id, f.runtime, false, true).catch(error => error);
    expect(error).toBeInstanceOf(ReusableSandboxResumeError);
    expect(error.message).toContain("cause=runner_harness_backup_unavailable");
    expect(warning).toHaveBeenCalledWith(expect.objectContaining({ preservationFailure: "runner_harness_backup_unavailable", companyId: f.companyId, leaseId: first.lease.id }), expect.any(String));
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(true);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(0);
    expect(f.calls.filter(call => call === "environmentAcquireLease")).toHaveLength(1);
  });

  it.each(["another task", "no execution lock", "conflicting native task", "conflicting privacy task", "conflicting context task"] as const)("BUG53 refuses a successor with %s", async binding => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "true";
    const f = await fixture(false, true), first = await f.turn(); await f.capture(first);
    await verifiedGoneSave(f, first);
    const [other] = await db.insert(issues).values({ companyId: f.companyId, title: "Another task", status: "in_progress", assigneeAgentId: f.agentId }).returning();
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, status: "running",
      issueId: binding === "another task" || binding === "conflicting privacy task" ? other.id : f.issueId,
      nativeIssueId: binding === "conflicting native task" ? other.id : null,
      contextSnapshot: { issueId: binding === "another task" || binding === "conflicting context task" ? other.id : f.issueId } });
    await db.update(issues).set({ executionRunId: binding === "another task" || binding === "no execution lock" ? null : runId }).where(eq(issues.id, f.issueId));
    if (binding === "another task") await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, other.id));
    await expect(abandonProviderConfirmedGoneCopyBack({ db, companyId: f.companyId, workspaceId: f.workspaceId, issueId: f.issueId,
      leaseId: first.lease.id, runId, reply: { providerLeaseId: null, metadata: { expired: true, absence: "not_found_proven" } } })).resolves.toBe(false);
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(true);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(0);
    expect(f.calls.filter(call => call === "environmentAcquireLease")).toHaveLength(1);
    expect(f.calls).not.toContain("environmentDestroyLease");
  });

  it.each(["5xx", "timeout"])("BUG53 %s is not absence proof with a verified save and NULL native issue", async failure => {
    process.env.PAPERCLIP_NATIVE_COPY_BACK_GONE_CONTINUATION = "true";
    const f = await fixture(false, true), first = await f.turn(); await f.capture(first);
    await verifiedGoneSave(f, first);
    f.provider.resume = async () => { throw new Error(failure === "5xx" ? "HTTP 503" : "provider resume timed out"); };
    await expect(f.turn(first.lease.id, f.runtime, false, true)).rejects.toBeInstanceOf(ReusableSandboxResumeError);
    expect((await f.service.getLeaseById(first.lease.id))?.status).toBe("active");
    expect(await nativeCopyBackTransferPendingForLease(db, f.companyId, first.lease.id)).toBe(true);
    expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId))).toHaveLength(0);
    expect(f.calls.filter(call => call === "environmentAcquireLease")).toHaveLength(1);
    expect(f.calls).not.toContain("environmentDestroyLease");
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
    const stamp = (await f.service.getLeaseById(first.lease.id))!.metadata!.nativeHarnessBackup as { completedAt: string };
    const note = `The sandbox was deleted. The conversation continues from its last save, at ${stamp.completedAt}. Files changed in that sandbox after ${copy.lastWholeCopyAt} could not be recovered.`;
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
    expect(comments.map(comment => comment.body)).toEqual([note]);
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
    expect(JSON.stringify(buildNativeModelEnvelope(next.execution!, { resumedSession: true })).split("The sandbox was deleted.")).toHaveLength(2);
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
    expect(selected.split(note)).toHaveLength(2); expect(selected).not.toContain("The sandbox was deleted.");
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
    expect(selected.split(enabled ? "The sandbox was deleted." : "The files from your last turn are still on the previous sandbox, which is kept; they could not be copied here.")).toHaveLength(2);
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
