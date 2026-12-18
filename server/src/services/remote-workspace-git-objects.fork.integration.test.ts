// test-budget:allow-standalone-db: fork-only encrypted snapshot and retention lifecycle; upstream workspace suites stay unchanged.
import { execFile, spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { buffer } from "node:stream/consumers";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, companies, createDb, environmentLeases, environments, executionWorkspaceSnapshots, executionWorkspaces,
  heartbeatRuns, issues } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { managedProjectCheckoutName } from "./managed-project-checkout-name.js";
import { captureRemoteWorkspaceDirectory, restoreRemoteWorkspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { configureWorkspaceSnapshotArchiveCacheForTests, getWorkspaceSnapshot, openWorkspaceSnapshotRanges } from "./remote-workspace-snapshot-storage.js";
import { createSavedWorkspaceLoader, prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace,
  saveRemoteWorkspace } from "./remote-workspaces.js";

const exec = promisify(execFile);
const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-C", cwd, ...args], {
  env: { PATH: process.env.PATH, HOME: cwd, GIT_CONFIG_NOSYSTEM: "1", GIT_TERMINAL_PROMPT: "0", GIT_OPTIONAL_LOCKS: "0",
    GIT_AUTHOR_NAME: "Fixture", GIT_AUTHOR_EMAIL: "test@example.invalid", GIT_COMMITTER_NAME: "Fixture", GIT_COMMITTER_EMAIL: "test@example.invalid" },
})).stdout;

// Run the actual sandbox archive helper and copy its files across distinct directories, as in the workspace lifecycle suite.
function target(remoteCwd: string, lease: EnvironmentLease) {
  const transfer: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => {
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
  const runner: CommandManagedRuntimeRunner = { syncIn: transfer, syncOut: transfer, execute: async input => {
    const result = { pid: process.pid, startedAt: new Date().toISOString(), timedOut: false, signal: null };
    try {
      const { stdout, stderr } = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd,
        env: { PATH: process.env.PATH, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env }, timeout: input.timeoutMs, maxBuffer: 4 * 1024 * 1024 });
      return { ...result, exitCode: 0, stdout, stderr };
    } catch (error) {
      const { code, stdout, stderr } = error as { code?: number; stdout?: string; stderr?: string };
      return { ...result, exitCode: typeof code === "number" ? code : 1, stdout: stdout ?? "", stderr: stderr ?? "" };
    }
  } };
  return { kind: "remote", transport: "sandbox", runner, remoteCwd, leaseId: lease.id, provider: lease.provider,
    sandboxId: lease.providerLeaseId, timeoutMs: 120_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
}

// A real, loopback-only network remote. No service outside this test has the source or any of the writer's commits.
async function source(root: string) {
  const repo = path.join(root, "project");
  await fs.mkdir(repo);
  await git(repo, "init", "--initial-branch=main");
  await fs.writeFile(path.join(repo, "packed.bin"), randomBytes(1024 * 1024));
  await fs.writeFile(path.join(repo, "note"), "original\n");
  await git(repo, "add", "."); await git(repo, "commit", "-m", "base");
  const listener = net.createServer();
  listener.listen(0, "127.0.0.1"); await once(listener, "listening");
  const port = (listener.address() as net.AddressInfo).port;
  listener.close(); await once(listener, "close");
  const daemon = spawn("git", ["-c", "uploadpack.allowFilter=true", "daemon", "--export-all", `--base-path=${root}`,
    "--listen=127.0.0.1", `--port=${port}`, "--verbose", repo], { stdio: ["ignore", "ignore", "pipe"] });
  try {
    await new Promise<void>((resolve, reject) => {
      daemon.once("error", reject); daemon.once("exit", code => reject(new Error(`Git fixture exited: ${code}`)));
      daemon.stderr.on("data", bytes => { if (String(bytes).includes("Ready to rumble")) resolve(); });
    });
    return { repo, repoUrl: `git://127.0.0.1:${port}/project`, daemon };
  } catch (error) { daemon.kill(); throw error; }
}

const digest = (value: Buffer) => createHash("sha256").update(value).digest("hex");
type File = { path: string; size: number; sha256: string };
type Manifest = { entries: File[]; gitObjectBase?: { snapshotId: string; manifestDigest: string; files: File[] } };
const manifest = (bytes: Buffer): Manifest => JSON.parse(bytes.subarray(10, 10 + bytes.readUInt32BE(6)).toString());
const packs = (m: Manifest) => m.entries.filter(e => e.path.endsWith(".pack"));

// Each arm owns its database rows, Git process, object store, sandbox and replacement. Never point at an external database.
describe("registered project repository saves (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string, origin: Awaited<ReturnType<typeof source>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("git-object-snapshots-");
    db = createDb(temporary.connectionString);
    vi.stubEnv("DATABASE_URL", temporary.connectionString);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
  }, 120_000);
  afterAll(async () => { vi.unstubAllEnvs(); await db?.$client.end(); await temporary?.cleanup(); });
  beforeEach(async () => {
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "project-save-")));
    origin = await source(root);
  });
  afterEach(async () => {
    if (origin?.daemon.exitCode === null && origin.daemon.signalCode === null) {
      const stopped = once(origin.daemon, "exit"); origin.daemon.kill(); await stopped;
    }
    await fs.rm(root, { recursive: true, force: true });
  });

  async function fixture() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID();
    const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, "objects"))), provider: "s3" as const };
    await configureWorkspaceSnapshotArchiveCacheForTests(storage, { maxBytes: 0 });
    await db.insert(companies).values({ id: companyId, name: "Remote saves", issuePrefix: `G${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Edit", status: "in_progress", assigneeAgentId: agentId });
    const id = randomUUID(), repoUrl = origin.repoUrl;
    const relativePath = `.paperclip-repositories/${managedProjectCheckoutName({ id, repoUrl, repoRef: "main" })}`;
    const descriptor = { id, relativePath, repoUrl, ref: "main", projectWorkspaceId: id };
    const prepare = async (existingWorkspaceId: string | null) => {
      const runId = randomUUID(), remoteCwd = path.join(root, existingWorkspaceId ? "replacement" : "first");
      await fs.mkdir(remoteCwd);
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
      const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: runId, issueId,
        provider: "daytona", providerLeaseId: `fixture-${runId}`, status: "active" }).returning();
      const lease = row! as EnvironmentLease, box = target(remoteCwd, lease);
      const workspace = await reserveRemoteWorkspace({ db, storage, companyId, issueId, runId, agentId, environmentId,
        projectId: null, projectWorkspaceId: null, existingWorkspaceId, source: { kind: "empty", repositories: [descriptor] } });
      const prepared = await prepareRemoteWorkspace({ db, storage, workspace, runId, lease, target: box });
      return { ...prepared, runId, box, repo: path.join(prepared.remoteRoot, relativePath) };
    };
    const first = await prepare(null), workspaceId = first.workspace.id;
    const baseId = readRemoteWorkspaceAuthority(first.workspace.metadata)!.snapshotId!;
    const scope = (snapshotId: string) => ({ companyId, workspaceId, snapshotId });
    const snapshot = async (snapshotId: string) => (await db.select().from(executionWorkspaceSnapshots)
      .where(eq(executionWorkspaceSnapshots.id, snapshotId)))[0]!;
    const inspect = async (snapshotId: string) => {
      const reference = (await getWorkspaceSnapshot(db, scope(snapshotId)))!;
      const ranges = await openWorkspaceSnapshotRanges({ storage, reference });
      try {
        const bytes = await buffer(await ranges.read(0, ranges.plaintextBytes));
        expect(digest(bytes)).toBe(ranges.plaintextSha256);
        return { ...manifest(bytes), bytes: bytes.length, digest: reference.manifestDigest };
      } finally { ranges.close(); }
    };
    const save = async (boundary = "final") => {
      const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
      return saveRemoteWorkspace({ db, storage, workspace: workspace!, runId: first.runId, lease: first.lease,
        target: first.box, boundary, assertOwned: async () => {} });
    };
    const replace = async () => {
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first.runId));
      await fs.rename(origin.repo, path.join(root, "offline"));
      await fs.rename(first.box.remoteCwd, path.join(root, "old-box"));
      return prepare(workspaceId);
    };
    return { ...first, companyId, workspaceId, storage, relativePath, baseId, scope, save, replace, snapshot, inspect };
  }

  async function edit(repo: string) {
    await fs.writeFile(path.join(repo, "note"), "local commit\n");
    await git(repo, "commit", "-am", "unpushed");
    await fs.appendFile(path.join(repo, "note"), "uncommitted\n");
    return git(repo, "rev-parse", "HEAD");
  }

  it("references exact base pack bytes once, keeps new objects, and skips an identical re-save", async () => {
    const f = await fixture();
    const base = await f.inspect(f.baseId);
    const pack = packs(base).find(entry => entry.size >= 1024 * 1024)!;
    expect(pack).toBeDefined();
    await edit(f.repo);
    const saved = await f.save("checkpoint"), delta = await f.inspect(saved.snapshotId);
    const again = await f.save();
    expect(again).toMatchObject({ unchanged: true, snapshotId: saved.snapshotId });
    expect(delta.entries.some(e => /\.git\/objects\/[a-f0-9]{2}\/[a-f0-9]+$/.test(e.path))).toBe(true);
    expect.soft(delta.bytes, `base ${base.bytes}, next ${delta.bytes}, Git pack ${pack.size}`).toBeLessThan(base.bytes - pack.size + 32_768);
    expect.soft(packs(delta).map(e => e.path)).not.toContain(pack.path);
    expect(delta.gitObjectBase).toMatchObject({ snapshotId: f.baseId, manifestDigest: base.digest,
      files: expect.arrayContaining([expect.objectContaining({ path: pack.path, size: pack.size, sha256: pack.sha256 })]) });
  }, 90_000);

  it("restores the unpushed commit, dirty file and exact full-save Git bytes without the origin or original box", async () => {
    const f = await fixture(), head = await edit(f.repo), status = await git(f.repo, "status", "--porcelain");
    const archivePath = path.join(root, "full.pcws"), targetDir = path.join(root, "control");
    const full = await captureRemoteWorkspaceDirectory({ cwd: f.remoteRoot, archivePath });
    await restoreRemoteWorkspaceArchive({ archivePath, targetDir, expectedManifestDigest: full.manifestDigest });
    const saved = await f.save(), restored = await f.replace();
    const hashes = async (repo: string) => {
      const dir = path.join(repo, ".git"), files = await fs.readdir(dir, { recursive: true, withFileTypes: true });
      return Promise.all(files.filter(file => file.isFile()).map(file => path.join(file.parentPath, file.name)).sort()
        .map(async file => [path.relative(dir, file), digest(await fs.readFile(file))]));
    };
    expect(await hashes(restored.repo)).toEqual(await hashes(path.join(targetDir, f.relativePath)));
    expect(await git(restored.repo, "rev-parse", "HEAD")).toBe(head);
    expect(await git(restored.repo, "log", "--format=%s", "origin/main..HEAD")).toBe("unpushed\n");
    expect(await fs.readFile(path.join(restored.repo, "note"), "utf8")).toBe("local commit\nuncommitted\n");
    expect(await git(restored.repo, "status", "--porcelain")).toBe(status);
    expect((await f.inspect(saved.snapshotId)).gitObjectBase?.snapshotId).toBe(f.baseId);
  }, 90_000);

  it("pins the same full generation for both a superseded and committed delta in retention's dry run", async () => {
    const f = await fixture();
    await edit(f.repo);
    const one = await f.save("one");
    await fs.appendFile(path.join(f.repo, "note"), "second edit\n");
    const two = await f.save();
    for (const id of [one.snapshotId, two.snapshotId]) {
      expect.soft((await f.snapshot(id)).metadata?.gitObjectBaseId).toBe(f.baseId);
      expect.soft((await f.inspect(id)).gitObjectBase?.snapshotId).toBe(f.baseId);
    }
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    const otherCompanies = (await db.select({ id: companies.id }).from(companies)).map(row => row.id).filter(id => id !== f.companyId);
    const retention = remoteWorkspaceSnapshotRetentionService(db, { storage: f.storage, mode: "dry-run", excludedCompanyIds: otherCompanies,
      now: () => new Date(Date.now() + 9 * 86_400_000) });
    expect(await retention.tick()).toMatchObject({ pinned: 1, failed: 0, deleted: 0 });
  }, 90_000);

  it.each(["missing", "corrupt"] as const)("never publishes a partial replacement when the base is %s", async fault => {
    const f = await fixture(); await edit(f.repo);
    const saved = await f.save(), base = await f.snapshot(f.baseId);
    const file = path.join(root, "objects", base.objectKey!);
    if (fault === "missing") await fs.rename(file, `${file}.held`);
    else {
      const bytes = await fs.readFile(file); bytes[Math.floor(bytes.length / 2)]! ^= 1; await fs.writeFile(file, bytes);
    }
    await expect.soft(createSavedWorkspaceLoader(db, f.storage)(f.scope(saved.snapshotId)).then(async result => result.cleanup()))
      .rejects.toThrow("remote_workspace_snapshot_git_base_invalid");
    await expect.soft(f.replace().then(() => "published")).rejects.toMatchObject({ name: "RemoteWorkspaceRestoreError",
      cause: expect.objectContaining({ message: "remote_workspace_snapshot_git_base_invalid" }) });
    const files = await fs.readdir(path.join(root, "replacement"), { recursive: true });
    expect(files.some(file => file.endsWith("/note") || file.endsWith("workspace-restored.json"))).toBe(false);
  }, 90_000);

  it.each(["repack", "large delta", "old base", "missing base"] as const)("renews a full base after %s and uses it directly", async reason => {
    const f = await fixture();
    await edit(f.repo);
    if (reason === "repack") await git(f.repo, "repack", "-ad");
    if (reason === "large delta") {
      await fs.writeFile(path.join(f.repo, "more.bin"), randomBytes(768 * 1024));
      await git(f.repo, "add", "more.bin"); await git(f.repo, "commit", "-m", "new objects");
    }
    if (reason === "old base") await db.update(executionWorkspaceSnapshots).set({ createdAt: new Date(Date.now() - 8 * 86_400_000) })
      .where(eq(executionWorkspaceSnapshots.id, f.baseId));
    if (reason === "missing base") {
      const file = path.join(root, "objects", (await f.snapshot(f.baseId)).objectKey!);
      await fs.rename(file, `${file}.held`);
    }
    const fresh = await f.save("renew");
    const full = await f.inspect(fresh.snapshotId);
    expect(full.gitObjectBase).toBeUndefined();
    expect(packs(full).length).toBeGreaterThan(0);
    await fs.appendFile(path.join(f.repo, "note"), "another turn\n");
    const next = await f.save();
    expect((await f.inspect(next.snapshotId)).gitObjectBase?.snapshotId).toBe(fresh.snapshotId);
  }, 90_000);

  it("two simultaneous saves of the same boundary publish one restorable delta against the full base", async () => {
    const f = await fixture(), head = await edit(f.repo);
    const [left, right] = await Promise.all([f.save(), f.save()]);
    expect(left.snapshotId).toBe(right.snapshotId);
    for (const saved of [left, right]) {
      const files = await createSavedWorkspaceLoader(db, f.storage)(f.scope(saved.snapshotId));
      try { expect(await git(path.join(files.root, f.relativePath), "rev-parse", "HEAD")).toBe(head); }
      finally { await files.cleanup(); }
    }
    expect((await f.inspect(left.snapshotId)).gitObjectBase?.snapshotId).toBe(f.baseId);
  }, 90_000);

  it("keeps the first full archive readable with no base and the source offline", async () => {
    const f = await fixture();
    const full = await f.inspect(f.baseId);
    expect(full.gitObjectBase).toBeUndefined();
    expect(packs(full).length).toBeGreaterThan(0);
    await fs.rename(origin.repo, path.join(root, "offline"));
    const files = await createSavedWorkspaceLoader(db, f.storage)(f.scope(f.baseId));
    try {
      const restored = path.join(files.root, f.relativePath);
      expect(await git(restored, "rev-parse", "HEAD")).toBe(await git(f.repo, "rev-parse", "HEAD"));
      expect(digest(await fs.readFile(path.join(restored, "packed.bin")))).toBe(digest(await fs.readFile(path.join(f.repo, "packed.bin"))));
    } finally { await files.cleanup(); }
  }, 90_000);

  it.each(["shallow", "gitlink"] as const)("keeps unsupported %s repositories self-contained", async kind => {
    const f = await fixture();
    if (kind === "shallow") await git(f.repo, "fetch", "--depth=1", "origin", "main");
    else {
      const oid = (await git(f.repo, "rev-parse", "HEAD")).trim();
      await git(f.repo, "update-index", "--add", "--cacheinfo", `160000,${oid},submodule`);
      await git(f.repo, "commit", "-m", "gitlink");
    }
    await fs.appendFile(path.join(f.repo, "note"), "edited\n");
    const full = await f.inspect((await f.save()).snapshotId);
    expect(full.gitObjectBase).toBeUndefined();
    expect(packs(full).length).toBeGreaterThan(0);
  }, 90_000);

  it("keeps a linked worktree's unpushed detached HEAD and the main checkout's stash tip offline", async () => {
    const f = await fixture(), linked = path.join(f.remoteRoot, "other");
    await git(f.repo, "worktree", "add", "--detach", linked);
    const head = await edit(linked);
    await fs.writeFile(path.join(f.repo, "note"), "stashed\n");
    await git(f.repo, "stash", "push", "-m", "local");
    const saved = await f.save(), restored = await f.replace();
    expect((await f.inspect(saved.snapshotId)).gitObjectBase).toBeUndefined();
    expect(await git(path.join(restored.remoteRoot, "other"), "rev-parse", "HEAD")).toBe(head);
    expect(await git(restored.repo, "show", "refs/stash:note")).toBe("stashed\n");
  }, 90_000);

  it("never drops a staged-only blob or detached commit when the remote ref moves", async () => {
    const f = await fixture();
    await git(f.repo, "switch", "--detach");
    const head = await edit(f.repo);
    await fs.writeFile(path.join(f.repo, "note"), "staged only\n");
    await git(f.repo, "add", "note");
    await fs.writeFile(path.join(f.repo, "note"), "unstaged\n");
    await git(origin.repo, "switch", "--orphan", "unrelated");
    await git(origin.repo, "commit", "--allow-empty", "-m", "unrelated");
    await git(origin.repo, "branch", "-f", "main", "HEAD");
    const saved = await f.save(), restored = await f.replace();
    expect((await f.inspect(saved.snapshotId)).gitObjectBase).toBeUndefined();
    expect(await git(restored.repo, "rev-parse", "HEAD")).toBe(head);
    expect(await git(restored.repo, "show", ":note")).toBe("staged only\n");
    expect(await fs.readFile(path.join(restored.repo, "note"), "utf8")).toBe("unstaged\n");
    expect(await git(restored.repo, "status", "--porcelain")).toBe("MM note\n");
  }, 90_000);
});
