import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import {
  activityLog, agents, agentTaskSessions, agentWakeupRequests, applyPendingMigrations, closeRegisteredClients, companies, createDb,
  environmentLeases, environments, executionWorkspaceRepositories, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRunEvents,
  heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, projects, projectWorkspaces, workspaceOperations,
} from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { EnvironmentLease } from "@paperclipai/shared";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import type { StorageService } from "../storage/types.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace } from "./remote-workspaces.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../__tests__/helpers/recovery-postgres.js";

const exec = promisify(execFile);
const databaseUrl = process.env.PAPERCLIP_TEST_DATABASE_URL;
const suite = databaseUrl || recoveryPostgresSupport.supported ? describe : describe.skip;

suite("remote workspace project repository clones", () => {
  let db: ReturnType<typeof createDb>, root: string, storage: StorageService;
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | undefined;
  let ids: { company: string; agent: string; issue: string; run: string; environment: string; lease: string };

  beforeAll(async () => {
    if (!databaseUrl) temporary = await startRecoveryPostgres("remote-workspace-repositories-");
    const connectionString = databaseUrl ?? temporary!.connectionString;
    await applyPendingMigrations(connectionString);
    db = createDb(connectionString);
  }, 120_000);

  afterAll(async () => {
    try { if (temporary) await closeRegisteredClients(temporary.connectionString); }
    finally { await temporary?.cleanup(); }
  });

  beforeEach(async () => {
    vi.stubEnv("DATABASE_URL", databaseUrl ?? temporary?.connectionString ?? "");
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pc-remote-workspace-repositories-")));
    storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, "objects"))), provider: "s3" };
    ids = Object.fromEntries(["company", "agent", "issue", "run", "environment", "lease"].map(key => [key, randomUUID()])) as typeof ids;
    await db.insert(companies).values({ id: ids.company, name: "Disposable project repository proof", issuePrefix: "RPR" });
    await db.insert(agents).values({ id: ids.agent, companyId: ids.company, name: "Native worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: ids.environment, name: `Independent filesystem execution ${ids.environment}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Use a remote workspace", status: "in_progress", assigneeAgentId: ids.agent });
    await db.insert(heartbeatRuns).values({ id: ids.run, companyId: ids.company, agentId: ids.agent, nativeIssueId: ids.issue,
      runtimeMode: "native", status: "running" });
    await db.insert(environmentLeases).values({ id: ids.lease, companyId: ids.company, environmentId: ids.environment,
      heartbeatRunId: ids.run, issueId: ids.issue, provider: "daytona", providerLeaseId: `allocation-${ids.lease}`, status: "active" });
  });

  afterEach(async () => {
    const snapshots = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, ids.company));
    for (const row of snapshots) for (const key of new Set([row.objectKey, ...(Array.isArray(row.metadata?.uploads)
      ? (row.metadata.uploads as { objectKey: string }[]).map(item => item.objectKey) : [])].filter((value): value is string => !!value))) {
      await storage.deleteObject(ids.company, key);
    }
    await db.delete(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, ids.company));
    await db.delete(executionWorkspaceRepositories).where(eq(executionWorkspaceRepositories.companyId, ids.company));
    await db.delete(workspaceOperations).where(eq(workspaceOperations.companyId, ids.company));
    await db.delete(activityLog).where(eq(activityLog.companyId, ids.company));
    await db.delete(environmentLeases).where(eq(environmentLeases.companyId, ids.company));
    await db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.companyId, ids.company));
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, ids.company));
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.companyId, ids.company));
    await db.delete(agentTaskSessions).where(eq(agentTaskSessions.companyId, ids.company));
    await db.delete(heartbeatRuns).where(eq(heartbeatRuns.companyId, ids.company));
    await db.delete(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, ids.company));
    await db.update(issues).set({ executionWorkspaceId: null }).where(eq(issues.companyId, ids.company));
    await db.delete(executionWorkspaces).where(eq(executionWorkspaces.companyId, ids.company));
    await db.delete(issues).where(eq(issues.companyId, ids.company));
    await db.delete(projectWorkspaces).where(eq(projectWorkspaces.companyId, ids.company));
    await db.delete(projects).where(eq(projects.companyId, ids.company));
    await db.delete(agents).where(eq(agents.companyId, ids.company));
    await db.delete(companies).where(eq(companies.id, ids.company));
    await db.delete(environments).where(eq(environments.id, ids.environment));
    await fs.rm(root, { recursive: true, force: true });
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

  async function target(name: string, gitBin?: string): Promise<Extract<AdapterExecutionTarget, { transport: "sandbox" }>> {
    const remoteCwd = path.join(root, name);
    await fs.mkdir(remoteCwd);
    const runner: CommandManagedRuntimeRunner = {
      execute: async input => {
        try {
          const result = await exec(input.command, input.args ?? [], {
            cwd: input.cwd ?? remoteCwd,
            env: { ...process.env, ...input.env, ...(gitBin ? { PATH: `${gitBin}${path.delimiter}${process.env.PATH ?? ""}` } : {}) },
            timeout: input.timeoutMs, maxBuffer: 4 * 1024 * 1024,
          });
          return { exitCode: 0, stdout: result.stdout, stderr: result.stderr, timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
        } catch (error) {
          const failed = error as { code?: number; stdout?: string; stderr?: string };
          return { exitCode: typeof failed.code === "number" ? failed.code : 1, stdout: failed.stdout ?? "", stderr: failed.stderr ?? "",
            timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
        }
      },
      syncIn: async operations => transfer(operations), syncOut: async operations => transfer(operations),
    };
    return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: "daytona", leaseId: ids.lease,
      sandboxId: `allocation-${ids.lease}`, timeoutMs: 300_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
  }

  async function git(cwd: string, ...args: string[]) {
    return exec("git", ["-C", cwd, "-c", "user.name=Repository fixture", "-c", "user.email=repositories@example.invalid", ...args]);
  }

  async function origin(name: string) {
    const directory = path.join(root, "origins", name);
    await fs.mkdir(directory, { recursive: true });
    await git(directory, "init", "--initial-branch=main");
    await fs.writeFile(path.join(directory, "state.txt"), `${name} v1\n`);
    await git(directory, "add", ".");
    await git(directory, "commit", "-m", "First state");
    const pinnedCommit = (await git(directory, "rev-parse", "HEAD")).stdout.trim();
    await fs.writeFile(path.join(directory, "state.txt"), `${name} v2\n`);
    await git(directory, "add", ".");
    await git(directory, "commit", "-m", "Later state");
    return { repoUrl: directory, pinnedCommit, relativePath: `.paperclip-repositories/${name}` };
  }

  async function slowGitStub() {
    const bin = path.join(root, "slow-git-bin");
    await fs.mkdir(bin, { recursive: true });
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh
for arg in "$@"; do
  if [ "$arg" = "clone" ]; then
    case "$*" in
      *--mirror*|*missing-origin*) ;;
      *) sleep 1 ;;
    esac
    break
  fi
done
exec /usr/bin/git "$@"
`, { mode: 0o700 });
    return bin;
  }

  const reserve = (source: Parameters<typeof reserveRemoteWorkspace>[0]["source"]) => reserveRemoteWorkspace({ db, storage,
    companyId: ids.company, issueId: ids.issue, runId: ids.run, agentId: ids.agent, environmentId: ids.environment,
    projectId: null, projectWorkspaceId: null, existingWorkspaceId: null, source });

  const lease = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, ids.lease)))[0]! as EnvironmentLease;
  const workspace = async (id: string) => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, id)))[0]!;

  async function preparingPaths(directory: string): Promise<string[]> {
    const found: string[] = [];
    const walk = async (current: string) => {
      for (const entry of await fs.readdir(current, { withFileTypes: true })) {
        const full = path.join(current, entry.name);
        if (entry.name.includes(".preparing-")) found.push(full);
        if (entry.isDirectory() && entry.name !== ".git") await walk(full);
      }
    };
    await walk(directory).catch((error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; });
    return found;
  }

  async function pathsNamed(directory: string, name: string): Promise<string[]> {
    const found: string[] = [];
    const walk = async (current: string) => {
      for (const entry of await fs.readdir(current, { withFileTypes: true })) {
        const full = path.join(current, entry.name);
        if (entry.name === name) found.push(full);
        if (entry.isDirectory() && entry.name !== ".git") await walk(full);
      }
    };
    await walk(directory).catch((error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; });
    return found;
  }

  it("prepares four project repositories together rather than one after another", async () => {
    const origins = await Promise.all(["project-repo-0", "project-repo-1", "project-repo-2", "project-repo-3"].map(origin));
    const repositories = origins.map(item => ({ id: randomUUID(), relativePath: item.relativePath, repoUrl: item.repoUrl,
      ref: item.pinnedCommit, pinnedCommit: item.pinnedCommit }));
    const reserved = await reserve({ kind: "empty", repositories });
    const remote = await target("four-repositories", await slowGitStub());
    const started = performance.now();
    const prepared = await prepareRemoteWorkspace({ db, storage, workspace: reserved, runId: ids.run, lease: await lease(), target: remote });
    const elapsedMs = performance.now() - started;
    expect(elapsedMs).toBeLessThan(2500);
    for (const [index, repository] of repositories.entries()) {
      const checkout = path.join(prepared.remoteRoot, repository.relativePath);
      expect(await fs.readFile(path.join(checkout, "state.txt"), "utf8")).toBe(`project-repo-${index} v1\n`);
      expect((await git(checkout, "rev-parse", "HEAD")).stdout.trim()).toBe(repository.pinnedCommit);
    }
    const saved = await workspace(reserved.id);
    expect(readRemoteWorkspaceAuthority(saved.metadata)?.source.repositories?.map(repository => repository.id))
      .toEqual(repositories.map(repository => repository.id));
    const recorded = saved.metadata?.remoteWorkspaceSnapshotRepositories as { repositories: Array<{ id: string }> };
    expect(recorded.repositories.map(repository => repository.id)).toEqual(repositories.map(repository => repository.id));
  }, 60_000);

  it("prepares a single project repository unchanged", async () => {
    const item = await origin("single-repo");
    const repository = { id: randomUUID(), relativePath: item.relativePath, repoUrl: item.repoUrl,
      ref: item.pinnedCommit, pinnedCommit: item.pinnedCommit };
    const reserved = await reserve({ kind: "empty", repositories: [repository] });
    const remote = await target("one-repository", await slowGitStub());
    const prepared = await prepareRemoteWorkspace({ db, storage, workspace: reserved, runId: ids.run, lease: await lease(), target: remote });
    const checkout = path.join(prepared.remoteRoot, repository.relativePath);
    expect(await fs.readFile(path.join(checkout, "state.txt"), "utf8")).toBe("single-repo v1\n");
    expect((await git(checkout, "rev-parse", "HEAD")).stdout.trim()).toBe(repository.pinnedCommit);
    const recorded = (await workspace(reserved.id)).metadata?.remoteWorkspaceSnapshotRepositories as { repositories: Array<{ id: string }> };
    expect(recorded.repositories.map(item => item.id)).toEqual([repository.id]);
  }, 60_000);

  it("names the first failing repository and leaves no half-made folder behind", async () => {
    const first = await origin("repo-ok-a");
    const second = await origin("repo-ok-b");
    const third = await origin("repo-ok-c");
    const repositories = [
      { id: randomUUID(), relativePath: first.relativePath, repoUrl: first.repoUrl, ref: first.pinnedCommit, pinnedCommit: first.pinnedCommit },
      { id: randomUUID(), relativePath: ".paperclip-repositories/broken-origin", repoUrl: path.join(root, "origins", "missing-origin-one"), ref: "HEAD" },
      { id: randomUUID(), relativePath: second.relativePath, repoUrl: second.repoUrl, ref: second.pinnedCommit, pinnedCommit: second.pinnedCommit },
      { id: randomUUID(), relativePath: ".paperclip-repositories/another-broken-origin", repoUrl: path.join(root, "origins", "missing-origin-two"), ref: "HEAD" },
      { id: randomUUID(), relativePath: third.relativePath, repoUrl: third.repoUrl, ref: third.pinnedCommit, pinnedCommit: third.pinnedCommit },
    ];
    const reserved = await reserve({ kind: "empty", repositories });
    const remote = await target("failing-repository", await slowGitStub());
    const failure = await prepareRemoteWorkspace({ db, storage, workspace: reserved, runId: ids.run, lease: await lease(), target: remote })
      .then(() => null, (error: unknown) => error as Error);
    expect(failure).toBeInstanceOf(Error);
    expect(failure!.message).toMatch(/remote_workspace_repository_failed/);
    expect(failure!.message).toContain(`id=${repositories[1]!.id}`);
    expect(failure!.message).not.toContain(repositories[3]!.id);
    for (const repository of repositories) {
      expect(failure!.message).not.toContain(repository.relativePath);
      expect(failure!.message).not.toContain(path.basename(repository.relativePath));
      expect(failure!.message).not.toContain(repository.repoUrl);
    }
    expect(failure!.message).not.toMatch(/https?:\/\/|fatal:|does not appear to be a git repository/i);
    expect(await preparingPaths(remote.remoteCwd)).toEqual([]);
    expect(await pathsNamed(remote.remoteCwd, "broken-origin")).toEqual([]);
    expect(await pathsNamed(remote.remoteCwd, "another-broken-origin")).toEqual([]);
  }, 60_000);
});
