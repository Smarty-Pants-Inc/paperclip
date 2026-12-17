// test-budget:allow-standalone-db: fork-only caught RED for workspace clone modes; the owning remote-workspace suites are upstream files that fork cases may not extend
// Fork: a workspace repository can be cloned shallow (--depth=1 --no-single-branch) or treeless (--filter=tree:0)
// instead of the blobless full-depth clone. Real git: a real `git daemon` serves the origin over git:// (a network
// remote, as Cloud sources are), the real preparation scripts clone it into a workspace, the real snapshot archive
// saves it, it is restored into a fresh folder, and that restored copy still fetches what it promises. The sandbox
// transport is a local stand-in (commands run here; files are copied), as in remote-workspace-transport.test.ts.
import { execFile, spawn, type ChildProcess } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { agents, companies, createDb, heartbeatRuns, issues, projects, projectWorkspaces } from "@paperclipai/db";
import type { RemoteWorkspaceCloneMode } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { resolveRemoteWorkspaceSource } from "./heartbeat/remote-workspace-source.js";
import {
  captureRemoteWorkspaceArchive, prepareRemoteRepository, prepareRemoteWorkspaceDirectory, restoreRemoteWorkspaceDirectory,
  type RemoteWorkspaceTarget,
} from "./remote-workspace-transport.js";

const exec = promisify(execFile);
const gitEnv = { PATH: process.env.PATH, GIT_CONFIG_GLOBAL: "/dev/null", GIT_CONFIG_NOSYSTEM: "1", GIT_TERMINAL_PROMPT: "0" };
const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-C", cwd, "-c", "user.name=Synthetic fixture",
  "-c", "user.email=fixture@example.invalid", "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", ...args],
  { env: gitEnv, maxBuffer: 16 * 1024 * 1024 })).stdout.trim();

describe.skipIf(process.platform === "win32")("workspace repository clone modes (fork)", () => {
  let scratch: string, origin: string, url: string, daemon: ChildProcess | null = null, firstCommit: string;

  beforeAll(async () => {
    scratch = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "paperclip-clone-mode-")));
    const served = path.join(scratch, "served");
    origin = path.join(served, "origin.git");
    const work = path.join(scratch, "work");
    await fs.mkdir(served);
    await git(scratch, "init", "-q", "--initial-branch=main", work);
    for (const version of [1, 2, 3]) {
      await fs.mkdir(path.join(work, "src"), { recursive: true });
      await fs.writeFile(path.join(work, "src", "source.txt"), `synthetic source version ${version}\n`);
      await git(work, "add", ".");
      await git(work, "commit", "-qm", `Synthetic source version ${version}`);
      if (version === 1) firstCommit = await git(work, "rev-parse", "HEAD");
    }
    await git(work, "branch", "feature/other");
    await git(scratch, "clone", "-q", "--bare", work, origin);
    for (const [key, value] of [["uploadpack.allowFilter", "true"], ["uploadpack.allowAnySHA1InWant", "true"]]) {
      await git(origin, "config", key!, value!);
    }
    const port = await new Promise<number>((resolve, reject) => {
      const probe = net.createServer().once("error", reject).listen(0, "127.0.0.1", () => {
        const address = probe.address() as net.AddressInfo;
        probe.close(() => resolve(address.port));
      });
    });
    daemon = spawn("git", ["daemon", "--reuseaddr", "--export-all", "--listen=127.0.0.1", `--port=${port}`, `--base-path=${served}`, served],
      { env: gitEnv, stdio: "ignore" });
    url = `git://127.0.0.1:${port}/origin.git`;
    const deadline = Date.now() + 10_000;
    for (;;) {
      try { await exec("git", ["ls-remote", url], { env: gitEnv }); break; } catch (error) {
        if (Date.now() > deadline) throw error;
        await new Promise(resolve => setTimeout(resolve, 100));
      }
    }
  }, 60_000);

  afterAll(async () => {
    if (daemon && daemon.exitCode === null) {
      const exited = new Promise(resolve => daemon!.once("exit", resolve));
      daemon.kill("SIGTERM");
      await exited;
    }
    await fs.rm(scratch, { recursive: true, force: true });
  });

  function target(remoteCwd: string): RemoteWorkspaceTarget {
    const execute: CommandManagedRuntimeRunner["execute"] = async input => {
      try {
        const result = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd, timeout: input.timeoutMs,
          maxBuffer: 16 * 1024 * 1024, env: { PATH: process.env.PATH, ...input.env } });
        return { stdout: result.stdout, stderr: result.stderr, exitCode: 0, timedOut: false, signal: null, pid: process.pid,
          startedAt: new Date().toISOString() };
      } catch (error) {
        const failure = error as { code?: number; stdout?: string; stderr?: string; signal?: string };
        return { exitCode: typeof failure.code === "number" ? failure.code : 1, stdout: failure.stdout ?? "", stderr: failure.stderr ?? "",
          timedOut: false, signal: failure.signal ?? null, pid: process.pid, startedAt: new Date().toISOString() };
      }
    };
    const transfer: NonNullable<CommandManagedRuntimeRunner["syncOut"]> = async operations => {
      const results = [];
      for (const operation of operations) {
        let bytesTransferred = 0;
        for (const file of operation.files) {
          await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
          await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
          if (file.kind === "file") bytesTransferred += (await fs.stat(file.targetPath)).size;
        }
        results.push({ operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred });
      }
      return { operations: results };
    };
    return { kind: "remote", transport: "sandbox", remoteCwd, runner: { execute, syncOut: transfer, syncIn: transfer } } as RemoteWorkspaceTarget;
  }

  /** The workspace's main source and one more repository, cloned in `mode`, saved, and restored into a fresh folder. */
  async function roundTrip(mode: RemoteWorkspaceCloneMode | undefined) {
    const label = mode ?? "default";
    const root = path.join(scratch, `workspace-${label}`), repository = path.join(root, ".paperclip-repositories", "second");
    await fs.mkdir(path.dirname(root), { recursive: true });
    await prepareRemoteWorkspaceDirectory({ target: target(path.dirname(root)), remoteCwd: root,
      preparationIdentity: createHash("sha256").update(`clone-mode-${label}`).digest("hex"),
      source: { kind: "git", repoUrl: url, ref: "main", ...(mode ? { cloneMode: mode } : {}) }, resolveGitAuth: async () => null });
    await prepareRemoteRepository({ target: target(root), remoteCwd: repository, repoUrl: url, ref: "feature/other",
      pinnedCommit: firstCommit, ...(mode ? { cloneMode: mode } : {}), resolveGitAuth: async () => null });
    const cloned = { root: await state(root), repository: await state(repository) };
    const captured = await captureRemoteWorkspaceArchive({ target: target(root), remoteCwd: root, operationId: randomUUID() });
    const restored = path.join(scratch, `restored-${label}`);
    try {
      await restoreRemoteWorkspaceDirectory({ target: target(path.dirname(restored)), remoteCwd: restored, archivePath: captured.archivePath,
        manifestDigest: captured.manifestDigest, restorationIdentity: createHash("sha256").update(`restore-${label}`).digest("hex") });
    } finally { await captured.cleanup(); }
    return { cloned, restored, restoredRepository: path.join(restored, ".paperclip-repositories", "second") };
  }

  async function state(repo: string) {
    const config = async (key: string) => git(repo, "config", "--get", key).catch(() => null);
    return {
      shallow: await git(repo, "rev-parse", "--is-shallow-repository"),
      commits: Number(await git(repo, "rev-list", "--count", "HEAD")),
      filter: await config("remote.origin.partialclonefilter"),
      promisor: await config("remote.origin.promisor"),
      head: await git(repo, "rev-parse", "HEAD"),
    };
  }

  /** The restored copy is a working repository: it reads HEAD, its files, and fetches a new commit from origin. */
  async function fetchesAfterRestore(repo: string) {
    expect(await git(repo, "log", "-1", "--format=%s")).toMatch(/^Synthetic source version [13]$/);
    expect(await git(repo, "show", "HEAD:src/source.txt")).toMatch(/^synthetic source version [13]$/);
    await git(repo, "fetch", "-q", "origin");
    expect(await git(repo, "log", "-1", "--format=%s", "origin/main")).toMatch(/^Synthetic source version \d$/);
    expect(await git(repo, "status", "--porcelain")).toBe("");
  }

  it("keeps the blobless full-depth clone when no mode is set", async () => {
    const { cloned, restored, restoredRepository } = await roundTrip(undefined);
    expect(cloned.root).toMatchObject({ shallow: "false", commits: 3, filter: "blob:none", promisor: "true" });
    expect(cloned.repository).toMatchObject({ shallow: "false", filter: "blob:none" });
    await fetchesAfterRestore(restored);
    await fetchesAfterRestore(restoredRepository);
  }, 120_000);

  it("clones a shallow source at depth 1, saves it and fetches after a restore on a fresh folder", async () => {
    const { cloned, restored, restoredRepository } = await roundTrip("shallow");
    expect(cloned.root).toMatchObject({ shallow: "true", commits: 1, filter: null });
    // The repository's ref is another branch's tip, and its pinned commit lies below it: both were fetched at depth 1.
    expect(cloned.repository).toMatchObject({ shallow: "true", commits: 1, filter: null });
    expect(await git(path.join(scratch, "workspace-shallow", ".paperclip-repositories", "second"), "cat-file", "-t", firstCommit)).toBe("commit");
    expect((await state(restored)).shallow).toBe("true");
    await fetchesAfterRestore(restored);
    await fetchesAfterRestore(restoredRepository);
  }, 120_000);

  it("clones a treeless source, saves it with its promisor filter and fetches trees on demand after a restore", async () => {
    const { cloned, restored, restoredRepository } = await roundTrip("treeless");
    expect(cloned.root).toMatchObject({ shallow: "false", commits: 3, filter: "tree:0", promisor: "true" });
    expect(cloned.repository).toMatchObject({ shallow: "false", filter: "tree:0", promisor: "true" });
    expect(await state(restored)).toMatchObject({ filter: "tree:0", promisor: "true" });
    // An older commit's tree was never downloaded; the restored copy fetches it from its promisor remote.
    expect(await git(restored, "show", "HEAD~2:src/source.txt")).toBe("synthetic source version 1");
    await fetchesAfterRestore(restored);
    await fetchesAfterRestore(restoredRepository);
  }, 120_000);
});

describe("a project folder's configured clone mode reaches the workspace source record (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("clone-mode-source-");
    db = createDb(temporary.connectionString);
  }, 180_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  }, 60_000);

  it("records each folder's mode in the resolved source, and leaves an unset or unknown mode out", async () => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Clone modes", issuePrefix: "CLM" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Native worker", adapterType: "paperclip_runner" });
    const [project] = await db.insert(projects).values({ companyId, name: "Chat" }).returning();
    const folders = await db.insert(projectWorkspaces).values([
      { companyId, projectId: project!.id, name: "Main", repoUrl: "git://git.example.invalid/main", sourceType: "git_repo",
        metadata: { remoteCloneMode: "shallow" } },
      { companyId, projectId: project!.id, name: "Docs", repoUrl: "git://git.example.invalid/docs", sourceType: "git_repo",
        metadata: { remoteCloneMode: "treeless" }, createdAt: new Date(Date.now() + 1_000) },
      { companyId, projectId: project!.id, name: "Tools", repoUrl: "git://git.example.invalid/tools", sourceType: "git_repo",
        metadata: { remoteCloneMode: "full-history" }, createdAt: new Date(Date.now() + 2_000) },
      { companyId, projectId: project!.id, name: "Web", repoUrl: "git://git.example.invalid/web", sourceType: "git_repo",
        createdAt: new Date(Date.now() + 3_000) },
    ]).returning();
    await db.insert(issues).values({ id: issueId, companyId, title: "Answer in chat", status: "in_progress", assigneeAgentId: agentId,
      projectId: project!.id, projectWorkspaceId: folders[0]!.id });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    const resolved = await resolveRemoteWorkspaceSource(db, { companyId, issueId, agentId, runId, responsibleUserId: null,
      projectId: project!.id, projectWorkspaceId: folders[0]!.id });
    if (resolved.authority !== "remote" || resolved.source.kind !== "git") throw new Error("expected a remote git source");
    expect(resolved.source.cloneMode).toBe("shallow");
    expect(Object.fromEntries((resolved.source.repositories ?? []).map(repository => [repository.repoUrl, repository.cloneMode ?? "unset"])))
      .toEqual({ "git://git.example.invalid/docs": "treeless", "git://git.example.invalid/tools": "unset", "git://git.example.invalid/web": "unset" });
    for (const repository of resolved.source.repositories ?? []) if (!repository.cloneMode) expect(repository).not.toHaveProperty("cloneMode");
  }, 120_000);
});
