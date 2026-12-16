import { execFile } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import { cp, mkdir, mkdtemp, readFile, readdir, realpath, rename, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, closeRegisteredClients, companies, companyMemberships, createDb, environmentLeases, environments,
  executionWorkspaceRepositories, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions, issues,
  connectionGrants, projects, toolApplications, toolConnections, workspaceOperations } from "@paperclipai/db";
import type { EnvironmentLease, RemoteWorkspaceSource } from "@paperclipai/shared";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../__tests__/helpers/recovery-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { verifyRemoteWorkspaceInventory } from "./remote-workspace-snapshot-archive.js";
import { executionWorkspaceService, toExecutionWorkspace } from "./execution-workspaces.js";
import { executionWorkspaceRepositoryService, taskRepositoryRelativePath } from "./execution-workspace-repositories.js";
import { resolveRemoteWorkspaceSource } from "./heartbeat/remote-workspace-source.js";
import { resolveGitHubCompletionCredentials, resolveGitHubOperationCredentials, resolveGitHubWorkspacePrepareCredentials } from "./github-operation-credentials.js";
import { initializeRunIdentity } from "./run-identity.js";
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

  it("refuses unverified stores and broken manifests before sandbox transfer", async () => {
    root = await realpath(await mkdtemp(join(tmpdir(), "retry-manifest-")));
    const archive = join(root, "workspace.pcws");
    const checkout = ".paperclip-repositories/allowed";
    const directory = (path: string) => ({ path, type: "directory", mode: 0o700 });
    const tree = [directory(".paperclip-repositories"), directory(checkout), directory(`${checkout}/.git`)];
    // Use the actual restore worker. The ordinary capture drops borrowed
    // stores, so build these otherwise unreachable inventory shapes directly.
    async function inspect(extra: object[], truncate = false) {
      const manifest = Buffer.from(JSON.stringify({ schema: "paperclip.remote-workspace-archive.v1", entries: [...tree, ...extra] }));
      const prefix = Buffer.alloc(10);
      prefix.write("PCWS1\n");
      prefix.writeUInt32BE(manifest.length, 6);
      await writeFile(archive, Buffer.concat([prefix, truncate ? manifest.subarray(0, -1) : manifest]));
      await verifyRemoteWorkspaceInventory(archive, createHash("sha256").update(manifest).digest("hex"), new Set([checkout]));
    }
    await inspect([directory(`${checkout}/.git/objects`)]);
    for (const name of ["modules", "worktrees"]) {
      await expect(inspect([directory(`${checkout}/.git/${name}`)])).rejects.toThrow("repository_unverified");
    }
    await expect(inspect([directory(`${checkout}/nested`), directory(`${checkout}/nested/.git`)])).rejects.toThrow("repository_unverified");
    await expect(inspect([directory(`${checkout}/.git/objects`), directory(`${checkout}/.git/objects/info`), {
      type: "file", mode: 0o600, path: `${checkout}/.git/objects/info/alternates`, size: 0,
      sha256: createHash("sha256").digest("hex"),
    }])).rejects.toThrow("repository_unverified");
    await expect(inspect([{ path: `${checkout}/other`, type: "symlink", target: "../another" }])).rejects.toThrow("unsafe_symlink");
    await expect(inspect([directory(checkout)])).rejects.toThrow("invalid_entry");
    await expect(inspect([{ path: "bad", type: "unknown" }])).rejects.toThrow("invalid_type");
    await expect(inspect([], true)).rejects.toThrow("truncated");
  });

  it.each([
    "reassigned", "same assignee", "automatic handoff", "no save", "shared with another task",
    "interrupted reservation", "save withdrawn after reservation", "newer save after reservation",
    "manual Retry after a blocked save was fixed", "revoked catalog", "public repository", "formerly mentioned project",
    "project access revoked during reservation", "unknown inventory", "stale inventory", "mismatched receipt",
    "denied later Git operation", "inventory lookup failure", "catalog re-add after revocation", "later cold restore",
    "revoked before upload",
    "same recovery snapshot", "retired recovery directory", "untracked repository entry", "nested recovered repository",
    "earlier checkout as recovery copy",
  ])("prepares the right files: %s", async mode => {
    root = await realpath(await mkdtemp(join(tmpdir(), "retry-task-")));
    const storage = { ...createStorageService(createLocalDiskStorageProvider(join(root, "objects"))), provider: "s3" as const };
    const companyId = randomUUID(), issueId = randomUUID(), sender = randomUUID(), environmentId = randomUUID();
    const recoveryPredecessor = mode === "same recovery snapshot" || mode === "earlier checkout as recovery copy";
    const receiver = recoveryPredecessor || ["reassigned", "automatic handoff", "revoked catalog"].includes(mode) ? randomUUID() : sender;
    const repositoryId = randomUUID(), projectId = randomUUID(), copyId = randomUUID();
    const repoUrl = "https://github.com/paperclip-fixtures/continuation";
    const mentioned = ["formerly mentioned project", "project access revoked during reservation", "denied later Git operation",
      "inventory lookup failure", "later cold restore", "revoked before upload"].includes(mode);
    const relativePath = mentioned ? ".paperclip-repositories/mentioned" : taskRepositoryRelativePath(repoUrl);
    const source = { kind: "empty" as const };
    const scope = { db, storage, companyId, issueId, environmentId, source, projectId: null, projectWorkspaceId: null };
    await db.insert(companies).values({ id: companyId, name: "Retry workspace", issuePrefix: `W${companyId.slice(0, 6)}` });
    await db.insert(authUsers).values({ id: "board", name: "Task owner", email: "board@example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: "board",
      status: "active", membershipRole: "member" });
    for (const id of new Set([sender, receiver])) await db.insert(agents).values({ id, companyId, name: id, adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: environmentId, driver: "sandbox" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Continue the task", status: "in_progress", assigneeAgentId: sender });
    if (["public repository", "catalog re-add after revocation"].includes(mode)) {
      // Visibility without a catalog grant: an anonymous public checkout.
      const [app] = await db.insert(toolApplications).values({ companyId, name: "Public inventory", type: "rest_api" }).returning();
      const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: app!.id, name: "Inventory",
        uid: randomUUID(), transport: "rest_api", enabled: true, status: "active" }).returning();
      await db.insert(connectionGrants).values({ companyId, connectionId: connection!.id, kind: "organization",
        providerTenant: { github: { userId: "1", login: "fixture", installationCount: 1, repositoryCount: 1,
          repositorySelection: "selected", installationIds: ["1"], installationOwnerLogins: ["paperclip-fixtures"],
          lastAccessRefreshAt: new Date().toISOString(), repositories: [{ id: "1", installationId: "1",
            fullName: "paperclip-fixtures/continuation", private: false }] } } });
    }
    const sandbox = async (runId: string, beforeUpload?: () => Promise<void>) => {
      const remoteCwd = join(root, runId);
      await mkdir(remoteCwd);
      const [lease] = await db.insert(environmentLeases).values({ companyId, environmentId, issueId, heartbeatRunId: runId,
        provider: "daytona", providerLeaseId: randomUUID(), status: "active" }).returning();
      let transfers = 0;
      const runner: CommandManagedRuntimeRunner = { syncIn: async ops => { transfers += ops.length; return transfer(ops); },
        syncOut: transfer, execute: async input => {
        const startedAt = new Date().toISOString();
        const result = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd,
          env: { ...process.env, ...input.env }, timeout: input.timeoutMs }).then(
          ({ stdout, stderr }) => ({ stdout, stderr, exitCode: 0 }),
          (error: { code?: number; stdout: string; stderr: string }) => {
            if (typeof error.code !== "number") throw error;
            return { stdout: error.stdout, stderr: error.stderr, exitCode: error.code };
          });
        if (beforeUpload) {
          await beforeUpload();
          beforeUpload = undefined;
        }
        return { ...result, startedAt, pid: process.pid, timedOut: false, signal: null };
      } };
      const target = { kind: "remote", transport: "sandbox", remoteCwd, runner, leaseId: lease!.id,
        sandboxId: lease!.providerLeaseId, timeoutMs: 30_000 } as AdapterSandboxExecutionTarget;
      return { target, lease: lease! as EnvironmentLease, transfers: () => transfers };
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
      const repositories: NonNullable<RemoteWorkspaceSource["repositories"]> = [];
      if (mentioned || ["revoked catalog", "public repository", "catalog re-add after revocation", "unknown inventory",
        "stale inventory", "mismatched receipt", "earlier checkout as recovery copy"].includes(mode)) {
        const directory = join(prepared.remoteRoot, relativePath);
        await mkdir(directory, { recursive: true });
        await exec("git", ["init", "--template=", "--initial-branch=main", directory]);
        await exec("sh", ["-c", `git fast-import --quiet <<'END'
commit refs/heads/main
committer Test <fixture@example.invalid> 1234567890 +0000
data 4
init
M 100644 inline note
data 5
saved

END
git checkout -f main`], { cwd: directory });
        const pinnedCommit = (await exec("git", ["-C", directory, "rev-parse", "HEAD"])).stdout.trim();
        await writeFile(join(directory, "note"), "staged change");
        await exec("git", ["-C", directory, "add", "note"]);
        await writeFile(join(directory, "note"), "unsent edit");
        if (mentioned) await db.insert(projects).values({ id: projectId, companyId, name: "Earlier reference" });
        else if (mode !== "unknown inventory") await db.insert(executionWorkspaceRepositories).values({ id: repositoryId, companyId,
          executionWorkspaceId: workspace.id, requestedByIssueId: issueId, repositoryIdentity: repoUrl, repoUrl, relativePath,
          requestKey: "task-repository", requestKeys: ["task-repository"], pinnedCommit, state: "ready",
          catalogRepositoryId: mode === "revoked catalog" || mode === "earlier checkout as recovery copy" ? "not-granted-to-receiver" : null });
        if (mode !== "unknown inventory") repositories.push({ id: repositoryId, relativePath, repoUrl, ref: "HEAD", pinnedCommit,
          ...(mentioned ? { projectId, projectWorkspaceId: repositoryId } : {}) });
        if (mode === "revoked catalog") {
          // A second, allowed project must not be restored on its own.
          await db.insert(projects).values({ id: projectId, companyId, name: "Allowed project" });
          const other = ".paperclip-repositories/allowed";
          await cp(directory, join(prepared.remoteRoot, other), { recursive: true });
          repositories.push({ id: randomUUID(), projectId, relativePath: other, repoUrl: `${repoUrl}-allowed`, ref: "HEAD", pinnedCommit });
        }
      }
      if (mode === "untracked repository entry" || mode === "nested recovered repository") {
        const container = mode === "untracked repository entry" ? prepared.remoteRoot :
          join(prepared.remoteRoot, ".paperclip-recovered", copyId, "files");
        const folder = join(container, ".paperclip-repositories");
        await mkdir(folder, { recursive: true });
        await writeFile(join(folder, "unverified"), "not a recorded checkout");
      }
      if (mode === "retired recovery directory") {
        const path = `.paperclip-recovered/${copyId}`, provenance = JSON.stringify({ operationId: copyId, sourceRunId: runId });
        await mkdir(join(prepared.remoteRoot, path, "files"), { recursive: true });
        await writeFile(join(prepared.remoteRoot, path, "provenance.json"), provenance);
        await writeFile(join(prepared.remoteRoot, path, "files", "note"), "already used");
        await db.update(executionWorkspaces).set({ metadata: { ...prepared.workspace.metadata,
          remoteWorkspaceRecoveredFiles: [{ operationId: copyId, sourceRunId: runId, path, provenance, retired: true }] } })
          .where(eq(executionWorkspaces.id, workspace.id));
      }
      const save = (boundary = "final") => saveRemoteWorkspace({ db, storage, runId, workspace: prepared.workspace,
        lease: prepared.lease, target: first.target, boundary, repositories, assertOwned: async () => undefined });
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
          metadata: { recoveryActionId: actionId, snapshotId: snapshot.snapshotId, storage: "remote_workspace",
            leaseId: prepared.lease.id, providerLeaseId: prepared.lease.providerLeaseId, epoch: prepared.reference.epoch,
            generation: snapshot.generation, sha256: snapshot.sha256 } },
        { companyId, issueId, heartbeatRunId: runId, phase: "workspace_finalize", status: "succeeded",
          metadata: { owningService: "workspace_recovery", preservationOperationIds: [operationId] } }]);
        expect(await getExecutionBlocker(db, companyId, issueId)).toBeNull();
      }
    }
    if (mode === "earlier checkout as recovery copy") {
      // The selected root is clean, but a different, older receipt is eligible
      // as a sidecar. Its checkout does not belong to the authorized inventory.
      const otherId = randomUUID();
      await db.update(issues).set({ executionWorkspaceId: null }).where(eq(issues.id, issueId));
      await db.insert(heartbeatRuns).values({ id: otherId, companyId, agentId: receiver, nativeIssueId: issueId, status: "running" });
      const other = await reserveRemoteWorkspace({ ...scope, runId: otherId, agentId: receiver, existingWorkspaceId: null });
      const allocation = await sandbox(otherId);
      const prepared = await prepareRemoteWorkspace({ db, storage, runId: otherId, workspace: other, ...allocation });
      await saveRemoteWorkspace({ db, storage, runId: otherId, workspace: prepared.workspace, lease: prepared.lease,
        target: allocation.target, assertOwned: async () => undefined });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, otherId));
    }
    if (mode === "shared with another task") {
      await db.insert(issues).values({ companyId, title: "Another task", executionWorkspaceId: saved!.workspaceId });
    }
    // The most recent attempt was stopped at dispatch: it has neither a workspace reference nor a lease.
    const refusedId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: refusedId, companyId, agentId: receiver, status: "cancelled", runtimeMode: "legacy",
      errorCode: "execution_reconciliation_required", finishedAt: new Date(), contextSnapshot: { issueId },
      ...(recoveryPredecessor ? { retryOfRunId: runId } : {}) });
    async function reserveAttempt(previousRunId: string) {
      const nextId = randomUUID();
      const retry = mode === "automatic handoff" ? null : await requestTaskRetry({ db, companyId, issueId, actorId: "board",
        actorSource: "local_implicit", observedRunId: previousRunId, idempotencyKey: randomUUID() });
      if (retry) expect(retry.accepted).toBe(true);
      // The run is still marked legacy until the runtime selector promotes it.
      const [next] = await db.insert(heartbeatRuns).values({ id: nextId, companyId, agentId: receiver, issueId,
        runtimeMode: "legacy", status: "running", responsibleUserId: "board", contextSnapshot: { issueId, ...(retry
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
    const input = { db, storage, workspace, runId: nextId, ...await sandbox(nextId, mode === "revoked before upload" ? async () => {
      // The destination command has run, but syncIn has not begun yet.
      await db.update(projects).set({ visibility: "private", privacyOwnerUserId: "another-person" }).where(eq(projects.id, projectId));
    } : undefined), provisionCommand: "printf 'from source' > source.txt" };
    if (mode === "revoked before upload") {
      await expect(prepareRemoteWorkspace(input)).rejects.toMatchObject({ code: "workspace_validation_failed" });
      expect(input.transfers()).toBe(0);
      return;
    }
    if (mode === "save withdrawn after reservation") {
      await db.update(executionWorkspaceSnapshots).set({ status: "superseded" })
        .where(eq(executionWorkspaceSnapshots.id, saved!.snapshotId));
      await expect(prepareRemoteWorkspace(input)).rejects.toThrow("remote_workspace_snapshot_missing");
      const [unprepared] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id));
      expect(readRemoteWorkspaceAuthority(unprepared!.metadata)).toMatchObject({ snapshotId: null, location: null });
      return;
    }
    if (mode === "stale inventory") {
      const [prior] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, saved!.workspaceId));
      await db.update(executionWorkspaces).set({ metadata: { ...prior!.metadata,
        remoteWorkspaceSnapshotRepositories: { snapshotId: randomUUID(), repositories: [] } } })
        .where(eq(executionWorkspaces.id, saved!.workspaceId));
    }
    if (mode === "mismatched receipt") await db.update(executionWorkspaceRepositories).set({ requestedRef: "other" })
      .where(eq(executionWorkspaceRepositories.id, repositoryId));
    if (mode === "project access revoked during reservation") {
      await db.update(projects).set({ visibility: "private", privacyOwnerUserId: "someone-else" }).where(eq(projects.id, projectId));
    }
    if (["untracked repository entry", "nested recovered repository", "earlier checkout as recovery copy"].includes(mode)) {
      await expect(prepareRemoteWorkspace(input)).rejects.toMatchObject({ code: "workspace_validation_failed" });
      expect(input.transfers()).toBe(0);
      return;
    }
    if (["revoked catalog", "project access revoked during reservation", "unknown inventory", "stale inventory", "mismatched receipt"].includes(mode)) {
      const prepared = await prepareRemoteWorkspace(input).catch((error: unknown) => {
        expect(error).toMatchObject({ code: "workspace_validation_failed", message: expect.stringMatching(/kept.*access.*Retry/i) });
        expect(String(error)).not.toContain(repoUrl);
        return null;
      });
      if (prepared) {
        await executionWorkspaceRepositoryService(db).prepareForAdmission({ companyId, issueId,
          workspaceId: workspace.id, cwd: prepared.remoteRoot, agentId: receiver, runId: nextId, responsibleUserId: "board",
          remoteTarget: input.target, remoteLease: prepared.lease });
        const read = await exec(process.execPath, ["-e", "process.stdout.write(require('node:fs').readFileSync(process.argv[1]))",
          join(relativePath, "note")], { cwd: prepared.remoteRoot });
        throw new Error(`Denied checkout reached receiver after admission: ${read.stdout === "unsent edit"}`);
      }
      expect(input.transfers()).toBe(0);
      expect(await readdir(input.target.remoteCwd)).toEqual([]);
      if (mode === "project access revoked during reservation") {
        await db.update(heartbeatRuns).set({ status: "failed", errorCode: "workspace_validation_failed", finishedAt: new Date() })
          .where(eq(heartbeatRuns.id, nextId));
        await db.update(projects).set({ visibility: "open", privacyOwnerUserId: null }).where(eq(projects.id, projectId));
        const later = await reserveAttempt(nextId);
        const restored = await prepareRemoteWorkspace({ db, storage, runId: later.nextId, workspace: later.workspace,
          ...await sandbox(later.nextId) });
        expect(await readFile(join(restored.remoteRoot, relativePath, "note"), "utf8")).toBe("unsent edit");
      }
      return;
    }
    const result = await prepareRemoteWorkspace(input);
    const current = readRemoteWorkspaceAuthority(result.workspace.metadata)!;
    if (mode === "denied later Git operation" || mode === "inventory lookup failure") {
      await initializeRunIdentity(db, { companyId, issueId, runId: nextId, responsibleUserId: "board", cause: "assignment" });
      const operation = { companyId, runId: nextId, agentId: receiver, repository: "paperclip-fixtures/continuation" };
      // No credential is configured. An allowed operation reaches the ordinary unconfigured result.
      expect((await resolveGitHubOperationCredentials(db, operation)).status).toBe("absent");
      if (mode === "denied later Git operation") {
        await db.update(projects).set({ visibility: "private", privacyOwnerUserId: "someone-else" }).where(eq(projects.id, projectId));
      } else {
        await db.update(executionWorkspaces).set({ metadata: { ...result.workspace.metadata,
          remoteWorkspaceSnapshotRepositories: null } }).where(eq(executionWorkspaces.id, workspace.id));
      }
      await expect(resolveGitHubOperationCredentials(db, operation)).rejects.toThrow(/access.*Retry/i);
      await expect(resolveGitHubWorkspacePrepareCredentials(db, { ...operation, remoteUrl: repoUrl })).rejects.toThrow(/access.*Retry/i);
    }
    if (mode === "later cold restore") {
      await saveRemoteWorkspace({ db, storage, workspace: result.workspace, runId: nextId, target: input.target,
        lease: result.lease, assertOwned: async () => undefined });
      await db.update(projects).set({ visibility: "private", privacyOwnerUserId: "someone-else" }).where(eq(projects.id, projectId));
      const laterId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: laterId, companyId, agentId: receiver, issueId, responsibleUserId: "board", status: "running" });
      const bound = await reserveRemoteWorkspace({ ...scope, runId: laterId, agentId: receiver, existingWorkspaceId: workspace.id });
      const later = await sandbox(laterId);
      await expect(prepareRemoteWorkspace({ db, storage, workspace: bound, runId: laterId, ...later }))
        .rejects.toThrow(/access.*Retry/i);
      expect(later.transfers()).toBe(0);
    }
    if (mode === "catalog re-add after revocation") {
      const service = executionWorkspaceRepositoryService(db);
      const [row] = await service.list(companyId, workspace.id);
      expect(row).toMatchObject({ relativePath, state: "ready" });
      await db.update(executionWorkspaceRepositories).set({ catalogRepositoryId: "no-longer-visible" })
        .where(eq(executionWorkspaceRepositories.id, row!.id));
      await expect(service.request({ companyId, issueId, actor: { type: "board", source: "session", userId: "board", companyId },
        request: { requestKey: "new-request", repository: { kind: "url", url: repoUrl } } })).rejects.toThrow(/access.*Retry/i);
    }
    if (mode === "formerly mentioned project") {
      await initializeRunIdentity(db, { companyId, issueId, runId: nextId, responsibleUserId: "board", cause: "assignment" });
      await db.update(heartbeatRuns).set({ status: "succeeded", nativeIssueId: issueId, finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, nextId));
      const completion = { companyId, issueId, runId: nextId, repository: "paperclip-fixtures/continuation" };
      expect((await resolveGitHubCompletionCredentials(db, completion)).status).toBe("absent");
      await db.update(projects).set({ visibility: "private", privacyOwnerUserId: "someone-else" }).where(eq(projects.id, projectId));
      await expect(resolveGitHubCompletionCredentials(db, completion)).rejects.toThrow(/access.*Retry/i);
      await expect(resolveRemoteWorkspaceSource(db, { ...scope, agentId: receiver, runId: nextId,
        existingWorkspace: toExecutionWorkspace(result.workspace), responsibleUserId: "board" })).rejects.toThrow(/accessible|access/i);
    }
    if (mode === "public repository") {
      const admitted = await executionWorkspaceRepositoryService(db).prepareForAdmission({ companyId, issueId,
        workspaceId: workspace.id, cwd: result.remoteRoot, agentId: receiver, runId: nextId, responsibleUserId: "board",
        remoteTarget: input.target, remoteLease: result.lease });
      expect(admitted.map(row => row.relativePath)).toEqual([relativePath]);
      expect(admitted[0]!.id).not.toBe(repositoryId);
      const directory = join(result.remoteRoot, relativePath);
      expect((await exec("git", ["-C", directory, "show", "HEAD:note"])).stdout).toBe("saved");
      expect((await exec("git", ["-C", directory, "show", ":note"])).stdout).toBe("staged change");
      expect(await readFile(join(directory, "note"), "utf8")).toBe("unsent edit");
    }
    if (mode === "same recovery snapshot") {
      expect(result.workspace.metadata?.remoteWorkspaceRecoveredFiles ?? []).toEqual([]);
      await expect(stat(join(result.remoteRoot, ".paperclip-recovered"))).rejects.toMatchObject({ code: "ENOENT" });
    }
    if (mode === "retired recovery directory") {
      await expect(stat(join(result.remoteRoot, ".paperclip-recovered", copyId))).rejects.toMatchObject({ code: "ENOENT" });
      expect(result.workspace.metadata?.remoteWorkspaceRecoveredFiles).toMatchObject([{ operationId: copyId, retired: true }]);
    }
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
