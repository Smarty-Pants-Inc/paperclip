import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import { cp, mkdir, mkdtemp, readFile, realpath, rename, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, closeRegisteredClients, companies, createDb, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions, issues, workspaceOperations } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../__tests__/helpers/recovery-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { executionWorkspaceService } from "./execution-workspaces.js";
import { readFreshWorkspaceReadiness, verifyRetryWorkspace } from "./fresh-workspace-continuation.js";
import { createSavedWorkspaceLoader, prepareRemoteWorkspace, readRemoteWorkspaceAuthority,
  reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";
import { createSystemRecovery } from "./system-recovery-state.js";
import { requestTaskRetry } from "./task-retry.js";

// As in the remote workspace lifecycle suite, run the actual sandbox commands in separate
// directories and transfer the encrypted snapshots through a temporary local object store.
const exec = promisify(execFile);
const transfer: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => {
  const results = [];
  for (const operation of operations) {
    let bytes = 0;
    for (const file of operation.files) {
      await mkdir(dirname(file.targetPath), { recursive: true });
      await cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
      if (file.kind === "file") bytes += (await stat(file.targetPath)).size;
    }
    results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: bytes });
  }
  return { operations: results };
};

describe.skipIf(!recoveryPostgresSupport.supported)("a fresh Retry after a task workspace was saved", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  let root: string;
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("retry-task-save-");
    db = createDb(temporary.connectionString);
    vi.stubEnv("DATABASE_URL", temporary.connectionString);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
  }, 120_000);
  afterEach(async () => { if (root) await rm(root, { recursive: true, force: true }); });
  afterAll(async () => {
    vi.unstubAllEnvs();
    if (temporary) {
      await closeRegisteredClients(temporary.connectionString);
      await temporary.cleanup();
    }
  });

  it.each([
    "reassigned", "same assignee", "automatic handoff", "no save", "shared with another task",
    "interrupted reservation", "save withdrawn after reservation", "newer save after reservation",
    "manual Retry after a blocked save was fixed",
  ])("prepares the right files: %s", async mode => {
    root = await realpath(await mkdtemp(join(tmpdir(), "retry-task-")));
    const storage = { ...createStorageService(createLocalDiskStorageProvider(join(root, "objects"))), provider: "s3" as const };
    const companyId = randomUUID(), issueId = randomUUID(), sender = randomUUID(), environmentId = randomUUID();
    const receiver = mode === "reassigned" || mode === "automatic handoff" ? randomUUID() : sender;
    const source = { kind: "empty" as const };
    const scope = { db, storage, companyId, issueId, environmentId, source, projectId: null, projectWorkspaceId: null };
    await db.insert(companies).values({ id: companyId, name: "Retry workspace", issuePrefix: `W${companyId.slice(0, 6)}` });
    for (const id of new Set([sender, receiver])) await db.insert(agents).values({ id, companyId, name: id, adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: environmentId, driver: "sandbox" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Continue the task", status: "in_progress", assigneeAgentId: sender });
    const sandbox = async (runId: string) => {
      const remoteCwd = join(root, runId);
      await mkdir(remoteCwd);
      const [lease] = await db.insert(environmentLeases).values({ companyId, environmentId, issueId, heartbeatRunId: runId,
        provider: "daytona", providerLeaseId: randomUUID(), status: "active" }).returning();
      const runner: CommandManagedRuntimeRunner = { syncIn: transfer, syncOut: transfer, execute: async input => {
        const startedAt = new Date().toISOString();
        const result = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd,
          env: { ...process.env, ...input.env }, timeout: input.timeoutMs }).then(
          ({ stdout, stderr }) => ({ stdout, stderr, exitCode: 0 }),
          (error: { code?: number; stdout: string; stderr: string }) => {
            if (typeof error.code !== "number") throw error;
            return { stdout: error.stdout, stderr: error.stderr, exitCode: error.code };
          });
        return { ...result, startedAt, pid: process.pid, timedOut: false, signal: null };
      } };
      const target = { kind: "remote", transport: "sandbox", remoteCwd, runner, leaseId: lease!.id,
        sandboxId: lease!.providerLeaseId, timeoutMs: 30_000 } as AdapterSandboxExecutionTarget;
      return { target, lease: lease! as EnvironmentLease };
    };

    const runId = randomUUID();
    let saved: { workspaceId: string; snapshotId: string } | undefined;
    let finishSave: (() => Promise<string>) | undefined;
    const expected = mode === "newer save after reservation" ? "late final save\n" : "last committed work\n";
    if (mode !== "no save") {
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: sender, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
      const workspace = await reserveRemoteWorkspace({ ...scope, runId, agentId: sender, existingWorkspaceId: null, mode: "shared_workspace" });
      const first = await sandbox(runId);
      const prepared = await prepareRemoteWorkspace({ db, storage, runId, workspace, ...first });
      const save = (boundary = "final") => saveRemoteWorkspace({ db, storage, runId, workspace: prepared.workspace,
        lease: prepared.lease, target: first.target, boundary, assertOwned: async () => undefined });
      const marker = join(prepared.remoteRoot, "handover.md");
      const blocked = mode === "manual Retry after a blocked save was fixed";
      if (blocked) {
        await writeFile(marker, "older checkpoint\n");
        expect((await save("checkpoint")).generation).toBe(2);
        await exec("git", ["init", "--template=", "--initial-branch=main", prepared.remoteRoot]);
        const operation = join(prepared.remoteRoot, ".git", "rebase-merge");
        await mkdir(operation);
        await writeFile(marker, "work before recovery\n");
        await expect(save()).rejects.toThrow("remote_workspace_archive_git_operation_in_progress");
        // The operator clears the unfinished Git state in the retained workspace.
        await rename(operation, join(root, "retained-rebase-state"));
      }
      await writeFile(marker, "last committed work\n");
      const snapshot = await save(mode === "newer save after reservation" ? "checkpoint" : "final");
      expect(snapshot.generation).toBe(blocked ? 3 : 2);
      if (mode === "newer save after reservation") {
        // The retained writer can still publish its final save after a checkpoint.
        finishSave = async () => {
          await writeFile(marker, "late final save\n");
          const final = await save();
          expect(final.generation).toBe(3);
          return final.snapshotId;
        };
      }
      saved = { workspaceId: workspace.id, snapshotId: snapshot.snapshotId };
      await writeFile(join(prepared.remoteRoot, "handover.md"), "uncommitted change\n");
      await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: receiver === sender ? "cancelled" : "issue_reassigned",
        finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.update(issues).set({ assigneeAgentId: receiver }).where(eq(issues.id, issueId));
      if (receiver !== sender) {
        const actionId = randomUUID(), operationId = randomUUID();
        await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
          cause: "native_continuation_requires_reconciliation", ownerType: "system", status: "resolved", outcome: "blocked",
          fingerprint: `native-workspace:${runId}`, evidence: { runId, workspaceRestoreFailure: "restore_failed",
            workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [prepared.lease.id] },
            automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", runId },
            systemRecovery: { ...createSystemRecovery(runId), state: "complete", preservationOperationIds: [operationId] },
            workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "recovered", stage: "saving_receipts", attempt: 1, requestIds: [] },
          }, nextAction: "Recovered without replay." });
        await db.insert(workspaceOperations).values([{ id: operationId, companyId, issueId, heartbeatRunId: runId,
          executionWorkspaceId: workspace.id, phase: "workspace_recovery", status: "succeeded",
          metadata: { recoveryActionId: actionId, snapshotId: snapshot.snapshotId } },
        { companyId, issueId, heartbeatRunId: runId, phase: "workspace_finalize", status: "succeeded",
          metadata: { owningService: "workspace_recovery", preservationOperationIds: [operationId] } }]);
        expect(await getExecutionBlocker(db, companyId, issueId)).toBeNull();
      }
    }
    if (mode === "shared with another task") {
      await db.insert(issues).values({ companyId, title: "Another task", executionWorkspaceId: saved!.workspaceId });
    }
    // The most recent attempt was stopped at dispatch: it has neither a workspace reference nor a lease.
    const refusedId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: refusedId, companyId, agentId: receiver, status: "cancelled", runtimeMode: "legacy",
      errorCode: "execution_reconciliation_required", finishedAt: new Date(), contextSnapshot: { issueId } });
    async function reserveAttempt(previousRunId: string) {
      const nextId = randomUUID();
      const retry = mode === "automatic handoff" ? null : await requestTaskRetry({ db, companyId, issueId, actorId: "board",
        actorSource: "local_implicit", observedRunId: previousRunId, idempotencyKey: randomUUID() });
      if (retry) expect(retry.accepted).toBe(true);
      // The run is still marked legacy until the runtime selector promotes it.
      const [next] = await db.insert(heartbeatRuns).values({ id: nextId, companyId, agentId: receiver, issueId,
        runtimeMode: "legacy", status: "running", contextSnapshot: { issueId, ...(retry
          ? { taskRetryRequestId: retry.requestId, previousRunId, wakeReason: "task_retry" } : { wakeReason: "transient_failure_retry" }) } }).returning();
      if (retry) await db.update(agentWakeupRequests).set({ runId: nextId, status: "coalesced", finishedAt: new Date() })
        .where(eq(agentWakeupRequests.id, retry.requestId!));
      const selected = await readFreshWorkspaceReadiness(db, next!);
      const readiness = selected && await verifyRetryWorkspace(db, undefined, next!, issueId, "board", selected);
      if (retry) expect(readiness?.mode).toBe("fresh_isolated_workspace");
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      const reserved = await reserveRemoteWorkspace({ ...scope, agentId: receiver, runId: nextId, existingWorkspaceId: task!.executionWorkspaceId,
        ...(readiness?.mode === "fresh_isolated_workspace" ? { fresh: { attemptId: readiness.retryIntentId,
          previousWorkspaceId: task!.executionWorkspaceId, expectedBindingRevision: task!.workspaceBindingRevision },
          recoverySourceRunIds: [readiness.sourceRunId] } : {}) });
      expect(reserved.id).toBe(retry?.requestId ?? saved!.workspaceId);
      // The heartbeat writes its configuration between reservation and realization.
      await executionWorkspaceService(db).update(reserved.id, { metadata: { source: "task_session" } });
      const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, reserved.id));
      return { workspace: workspace!, nextId, retry };
    }
    let attempt = await reserveAttempt(refusedId);
    if (finishSave) {
      saved!.snapshotId = await finishSave();
      // An existing attempt cannot switch its selection. A new Retry must see the new save.
      await expect(prepareRemoteWorkspace({ db, storage, runId: attempt.nextId, workspace: attempt.workspace,
        ...await sandbox(attempt.nextId) })).rejects.toThrow("remote_workspace_retry_seed_changed");
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "setup_failed", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, attempt.nextId));
      attempt = await reserveAttempt(attempt.nextId);
    }
    if (mode === "interrupted reservation") {
      await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, attempt.nextId));
      attempt = await reserveAttempt(attempt.nextId);
    }
    const { workspace, nextId, retry } = attempt;
    const input = { db, storage, workspace, runId: nextId, ...await sandbox(nextId),
      provisionCommand: "printf 'from source' > source.txt" };
    if (mode === "save withdrawn after reservation") {
      await db.update(executionWorkspaceSnapshots).set({ status: "superseded" })
        .where(eq(executionWorkspaceSnapshots.id, saved!.snapshotId));
      await expect(prepareRemoteWorkspace(input)).rejects.toThrow("remote_workspace_snapshot_missing");
      const [unprepared] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id));
      expect(readRemoteWorkspaceAuthority(unprepared!.metadata)).toMatchObject({ snapshotId: null, location: null });
      return;
    }
    const result = await prepareRemoteWorkspace(input);
    const current = readRemoteWorkspaceAuthority(result.workspace.metadata)!;
    expect(current.snapshotId).toBeTruthy();
    const marker = join(result.remoteRoot, "handover.md");
    if (!saved || mode === "shared with another task") {
      expect(await readFile(join(result.remoteRoot, "source.txt"), "utf8")).toBe("from source");
      await expect(stat(marker)).rejects.toMatchObject({ code: "ENOENT" });
      return;
    }
    expect(await readFile(marker, "utf8")).toBe(expected);
    await expect(stat(join(result.remoteRoot, "source.txt"))).rejects.toMatchObject({ code: "ENOENT" });
    if (retry) {
      expect(current.snapshotId).not.toBe(saved.snapshotId);
      const operations = await db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, nextId));
      expect(operations.filter(op => op.phase === "remote_workspace_restore")).toMatchObject([{
        status: "succeeded", executionWorkspaceId: workspace.id,
        metadata: { sourceWorkspaceId: saved.workspaceId, snapshotId: saved.snapshotId },
      }]);
      const [earlier] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, saved.workspaceId));
      expect(readRemoteWorkspaceAuthority(earlier!.metadata)?.snapshotId).toBe(saved.snapshotId);
    }
    const loaded = await createSavedWorkspaceLoader(db, storage)({ companyId, workspaceId: workspace.id, snapshotId: current.snapshotId! });
    try { expect(await readFile(join(loaded.root, "handover.md"), "utf8")).toBe(expected); }
    finally { await loaded.cleanup(); }
  }, 60_000);
});
