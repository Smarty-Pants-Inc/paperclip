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
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, companies, createDb, environmentLeases, environments, executionWorkspaceSnapshots, executionWorkspaces,
  heartbeatRuns, issueRecoveryActions, issues, workspaceOperations } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { managedProjectCheckoutName } from "./managed-project-checkout-name.js";
import { passiveRemoteWorkspace } from "./remote-workspace-idle-proof.js";
import { inspectImportedWorkspaceSourcePaths, prepareNestedWorkspaceImports } from "./remote-workspace-migration-tree.js";
import { attachPreservedRemoteWorkspaceSnapshots } from "./remote-workspace-recovery-attachments.js";
import { createSavedWorkspaceArchiveOpener } from "./saved-workspace-archive.js";
import { captureRemoteWorkspaceDirectory, restoreRemoteWorkspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { configureWorkspaceSnapshotArchiveCacheForTests, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive,
  openWorkspaceSnapshotRanges, uploadWorkspaceSnapshot } from "./remote-workspace-snapshot-storage.js";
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
const writes = "PAPERCLIP_REMOTE_WORKSPACE_GIT_OBJECT_DELTAS";
type Manifest = { schema: string; entries: File[]; gitObjectBase?: { snapshotId: string; manifestDigest: string; files: File[] } };
const manifest = (bytes: Buffer): Manifest => JSON.parse(bytes.subarray(10, 10 + bytes.readUInt32BE(6)).toString());
const packs = (m: Manifest) => m.entries.filter(e => e.path.endsWith(".pack"));

// Each arm owns its database rows, Git process, object store, sandbox and replacement. Never point at an external database.
describe("registered project repository saves (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string, origin: Awaited<ReturnType<typeof source>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("git-object-snapshots-", { localOnly: true });
    db = createDb(temporary.connectionString);
    vi.stubEnv("DATABASE_URL", temporary.connectionString);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
  }, 120_000);
  afterAll(async () => { vi.unstubAllEnvs(); await db?.$client.end(); await temporary?.cleanup(); });
  beforeEach(async () => {
    vi.stubEnv(writes, "on");
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "project-save-")));
    origin = await source(root);
  });
  afterEach(async () => {
    if (origin?.daemon.exitCode === null && origin.daemon.signalCode === null) {
      const stopped = once(origin.daemon, "exit"); origin.daemon.kill(); await stopped;
    }
    await fs.rm(root, { recursive: true, force: true });
  });

  async function fixture(layout: "nested" | "root" | "both" | "local" = "nested") {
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
        projectId: null, projectWorkspaceId: null, existingWorkspaceId,
        source: layout === "nested" ? { kind: "empty", repositories: [descriptor] }
          : { kind: "git", repoUrl: layout === "local" ? origin.repo : repoUrl, ref: "main",
            repositories: layout === "both" ? [descriptor] : [] } });
      const prepared = await prepareRemoteWorkspace({ db, storage, workspace, runId, lease, target: box });
      return { ...prepared, runId, box, repo: path.join(prepared.remoteRoot, relativePath) };
    };
    const first = await prepare(null), workspaceId = first.workspace.id;
    const baseId = readRemoteWorkspaceAuthority(first.workspace.metadata)!.snapshotId!;
    const scope = (snapshotId: string) => ({ companyId, workspaceId, snapshotId });
    const snapshot = async (snapshotId: string) => (await db.select().from(executionWorkspaceSnapshots)
      .where(eq(executionWorkspaceSnapshots.id, snapshotId)))[0]!;
    const timing = async (snapshotId: string) => {
      const row = await snapshot(snapshotId);
      const [operation] = await db.select().from(workspaceOperations).where(eq(workspaceOperations.id, row.sourceOperationId!));
      return operation?.metadata?.saveTiming;
    };
    const inspect = async (snapshotId: string) => {
      const reference = (await getWorkspaceSnapshot(db, scope(snapshotId)))!;
      const ranges = await openWorkspaceSnapshotRanges({ storage, reference });
      try {
        const bytes = await buffer(await ranges.read(0, ranges.plaintextBytes));
        expect(digest(bytes)).toBe(ranges.plaintextSha256);
        return { ...manifest(bytes), bytes: bytes.length, sha256: ranges.plaintextSha256, digest: reference.manifestDigest };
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
    return { ...first, companyId, workspaceId, agentId, issueId, storage, relativePath, baseId, scope, save, replace, snapshot, inspect, timing };
  }

  async function edit(repo: string) {
    await fs.writeFile(path.join(repo, "note"), "local commit\n");
    await git(repo, "commit", "-am", "unpushed");
    await fs.appendFile(path.join(repo, "note"), "uncommitted\n");
    return git(repo, "rev-parse", "HEAD");
  }

  it.each([undefined, "off"])("keeps full, byte-identical v1 writes with the rollout setting %s, readable on both sides", async setting => {
    vi.stubEnv(writes, setting);
    const f = await fixture(), head = await edit(f.repo);
    const control = await captureRemoteWorkspaceDirectory({ cwd: f.remoteRoot, archivePath: path.join(root, "legacy.pcws") });
    const saved = await f.save(), full = await f.inspect(saved.snapshotId);
    expect(full).toMatchObject({ schema: "paperclip.remote-workspace-archive.v1", sha256: control.sha256, bytes: control.byteSize });
    expect(full.gitObjectBase).toBeUndefined();
    vi.stubEnv(writes, "on");
    const restored = await f.replace();
    expect(await git(restored.repo, "rev-parse", "HEAD")).toBe(head);
    const original = await f.inspect(f.baseId);
    expect(original.schema).toBe("paperclip.remote-workspace-archive.v1");
  }, 90_000);

  it("requires a v2 reader for a delta; disabling writes can restore it and the next save is full v1", async () => {
    const f = await fixture(), head = await edit(f.repo);
    const saved = await f.save("checkpoint"), delta = await f.inspect(saved.snapshotId);
    // The v1 reader rejects any other schema before extraction. Never disguise a partial body as v1.
    expect(delta.schema).toBe("paperclip.remote-workspace-archive.v2");
    expect.soft((await f.snapshot(saved.snapshotId)).format).toBe(delta.schema);
    expect(delta.gitObjectBase?.snapshotId).toBe(f.baseId);
    vi.stubEnv(writes, "off");
    const restored = await createSavedWorkspaceLoader(db, f.storage)(f.scope(saved.snapshotId));
    try { expect(await git(path.join(restored.root, f.relativePath), "rev-parse", "HEAD")).toBe(head); }
    finally { await restored.cleanup(); }
    const final = await f.save(), full = await f.inspect(final.snapshotId);
    expect(full.schema).toBe("paperclip.remote-workspace-archive.v1");
    expect((await f.snapshot(final.snapshotId)).format).toBe(full.schema);
    expect(full.gitObjectBase).toBeUndefined();
    expect(packs(full).length).toBeGreaterThan(0);
    expect(await git((await f.replace()).repo, "rev-parse", "HEAD")).toBe(head);
  }, 90_000);

  it("counts a clean v2 workspace as passive only with its own live full base", async () => {
    const f = await fixture(); await edit(f.repo);
    const saved = await f.save();
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(metadata, '{remoteWorkspace,location}', 'null')` })
      .where(eq(executionWorkspaces.id, f.workspaceId));
    await db.update(executionWorkspaceSnapshots).set({ deleteAfter: null }).where(eq(executionWorkspaceSnapshots.id, saved.snapshotId));
    const passive = async () => (await db.execute(sql`SELECT (${sql.raw(passiveRemoteWorkspace("w"))}) AS ok
      FROM execution_workspaces w WHERE w.id = ${f.workspaceId}`))[0]!.ok;
    expect(await passive()).toBe(true);
    await db.update(executionWorkspaceSnapshots).set({ status: "delete_requested" }).where(eq(executionWorkspaceSnapshots.id, f.baseId));
    expect(await passive()).toBe(false);
  }, 90_000);

  it("does not create a delta for an untouched full generation", async () => {
    const f = await fixture();
    expect(await f.save()).toMatchObject({ unchanged: true, snapshotId: f.baseId });
  }, 90_000);

  it.each(["root", "both"] as const)("reuses the registered root pack and restores unpushed work offline (%s)", async layout => {
    const f = await fixture(layout), base = await f.inspect(f.baseId);
    const roots = layout === "both" ? ["", `${f.relativePath}/`] : [""];
    const heads = new Map<string, string>();
    for (const prefix of roots) heads.set(prefix, await edit(path.join(f.remoteRoot, prefix)));
    const saved = await f.save(), delta = await f.inspect(saved.snapshotId);
    for (const prefix of roots) {
      const pack = packs(base).find(entry => entry.path.startsWith(`${prefix}.git/objects/pack/`) && entry.size >= 1024 * 1024)!;
      expect(pack).toBeDefined();
      expect.soft(packs(delta).map(file => file.path)).not.toContain(pack.path);
      expect.soft(delta.gitObjectBase?.files ?? []).toContainEqual(pack);
    }
    console.info("Registered Git roots (bytes)", { layout, base: base.bytes, delta: delta.bytes });
    expect.soft(delta.bytes).toBeLessThan(base.bytes - roots.length * 1024 * 1024 + 65_536);
    const reads: number[] = [], get = f.storage.getObject;
    f.storage.getObject = async (...args) => {
      const result = await get(...args);
      reads.push(result.contentLength!);
      return result;
    };
    const restored = await f.replace();
    console.info("Offline restore GETs (bytes)", { layout, reads });
    expect.soft(reads).toEqual([(await f.snapshot(saved.snapshotId)).byteSize, (await f.snapshot(f.baseId)).byteSize]);
    const ops = await db.select().from(workspaceOperations).where(eq(workspaceOperations.heartbeatRunId, restored.runId));
    expect(ops.find(op => op.phase === "remote_workspace_restore")?.metadata?.restoreTiming)
      .toMatchObject({ bytes: reads.reduce((sum, bytes) => sum + bytes, 0) });
    for (const [prefix, head] of heads) {
      const repo = path.join(restored.remoteRoot, prefix);
      expect(await git(repo, "rev-parse", "HEAD")).toBe(head);
      expect(await fs.readFile(path.join(repo, "note"), "utf8")).toBe("local commit\nuncommitted\n");
    }
  }, 90_000);

  it("reserves the full base decryption space before Files opens a shrunken workspace", async () => {
    const f = await fixture();
    await fs.rename(path.join(f.repo, "packed.bin"), path.join(root, "outside"));
    const saved = await f.save(), row = await f.snapshot(saved.snapshotId), base = await f.snapshot(f.baseId);
    const restored = row.byteSize! + Number(row.metadata!.gitObjectBytes);
    const maxScratchBytes = 3 * restored + 100 * 16 * 1024;
    expect(row.byteSize! + 2 * base.byteSize!).toBeGreaterThan(3 * restored);
    const load = createSavedWorkspaceLoader(db, f.storage, { limits: { maxScratchBytes, maxEntries: 100 } });
    await expect(load(f.scope(saved.snapshotId)).then(result => result.cleanup())).rejects.toThrow("capacity is unavailable");
    const files = await createSavedWorkspaceLoader(db, f.storage)(f.scope(saved.snapshotId));
    try { expect(await fs.readFile(path.join(files.root, f.relativePath, "note"), "utf8")).toBe("original\n"); }
    finally { await files.cleanup(); }
  }, 90_000);

  it("keeps a local root clone self-contained on a changed save", async () => {
    await git(origin.repo, "repack", "-ad");
    const f = await fixture("local"), head = await edit(f.remoteRoot);
    const full = await f.inspect((await f.save()).snapshotId);
    expect(full.schema).toBe("paperclip.remote-workspace-archive.v1");
    expect(full.gitObjectBase).toBeUndefined();
    expect(packs(full).some(file => file.path.startsWith(".git/objects/pack/") && file.size >= 1024 * 1024)).toBe(true);
    expect(await git((await f.replace()).remoteRoot, "rev-parse", "HEAD")).toBe(head);
  }, 90_000);

  it("carries an unrecognized root origin in full without losing a registered nested repository's savings", async () => {
    const f = await fixture("both");
    await git(f.remoteRoot, "remote", "set-url", "origin", `${origin.repoUrl}-other`);
    await fs.appendFile(path.join(f.remoteRoot, "note"), "changed\n");
    const delta = await f.inspect((await f.save()).snapshotId);
    expect(packs(delta).some(entry => entry.path.startsWith(".git/objects/pack/"))).toBe(true);
    expect(delta.gitObjectBase?.files.every(entry => entry.path.startsWith(`${f.relativePath}/.git/objects/`))).toBe(true);
  }, 90_000);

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
    console.info("Offline Git save sizes (bytes)", { base: base.bytes, delta: delta.bytes, pack: pack.size });
    expect.soft(delta.bytes, `base ${base.bytes}, next ${delta.bytes}, Git pack ${pack.size}`).toBeLessThan(base.bytes - pack.size + 32_768);
    expect.soft(packs(delta).map(e => e.path)).not.toContain(pack.path);
    const objectBytes = (files: File[]) => files.filter(file => file.path.includes("/.git/objects/")).reduce((sum, file) => sum + (file.size ?? 0), 0);
    expect(await f.timing(saved.snapshotId)).toMatchObject({ gitObjects: { outcome: "reused",
      referencedBytes: objectBytes(delta.gitObjectBase!.files), carriedBytes: objectBytes(delta.entries) } });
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

  it("opens the carried file and recovers the saved unpushed history into a different workspace, offline", async () => {
    const f = await fixture(), head = await edit(f.repo), saved = await f.save();
    expect((await f.snapshot(saved.snapshotId)).metadata?.gitObjectBaseId).toBe(f.baseId);
    await fs.rename(origin.repo, path.join(root, "offline"));
    const archive = await createSavedWorkspaceArchiveOpener(db, f.storage)(f.scope(saved.snapshotId));
    try {
      const note = archive.entry(`${f.relativePath}/note`)!;
      expect((await buffer(await archive.read(note, 0, note.size))).toString()).toBe("local commit\nuncommitted\n");
    } finally { archive.close(); }

    const { companyId, issueId, agentId } = f, runId = randomUUID(), operationId = randomUUID(), recoveryActionId = randomUUID();
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    await db.insert(issueRecoveryActions).values({ id: recoveryActionId, companyId, sourceIssueId: issueId, kind: "workspace_recovery",
      status: "resolved", cause: "native_workspace_sync_out_retry_exhausted", fingerprint: recoveryActionId, nextAction: "none",
      evidence: { workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: f.runId, status: "recovered",
        stage: "saving_receipts", attempt: 1, requestIds: [] } } });
    await db.insert(workspaceOperations).values({ id: operationId, companyId, issueId, heartbeatRunId: f.runId,
      executionWorkspaceId: f.workspaceId, phase: "workspace_recovery", status: "succeeded", finishedAt: new Date(),
      metadata: { ...saved, recoveryActionId, storage: "remote_workspace", leaseId: f.lease.id,
        providerLeaseId: f.lease.providerLeaseId, epoch: f.reference.epoch } });
    const recover = async (cwd: string) => {
      await fs.mkdir(cwd);
      return attachPreservedRemoteWorkspaceSnapshots({ db, companyId, issueId, runId, workspaceId: randomUUID(),
        sourceRunIds: [f.runId], cwd, storage: f.storage });
    };
    const destination = path.join(root, "next");
    expect(await recover(destination)).toMatchObject([{ operationId }]);
    const recovered = path.join(destination, ".paperclip-recovered", operationId, "files", f.relativePath);
    expect(await git(recovered, "rev-parse", "HEAD")).toBe(head);
    expect(await fs.readFile(path.join(recovered, "note"), "utf8")).toBe("local commit\nuncommitted\n");
    const file = path.join(root, "objects", (await f.snapshot(f.baseId)).objectKey!);
    await fs.rename(file, `${file}.held`);
    const missing = path.join(root, "missing");
    await expect(recover(missing)).rejects.toThrow("remote_workspace_snapshot_git_base_invalid");
    expect(await fs.readdir(path.join(missing, ".paperclip-recovered"))).toEqual([]);
  }, 90_000);

  it("never treats a tagged ordinary save as a nested migration, alongside a real worktree import", async () => {
    const f = await fixture(); await edit(f.repo);
    const saved = await f.save(), delta = await f.snapshot(saved.snapshotId), base = await f.snapshot(f.baseId);
    expect(delta.metadata?.importedWorkspaceChildren).toEqual([{ kind: "git_object_base", workspaceId: f.workspaceId, snapshotId: f.baseId }]);
    const parent = { ...f.workspace, id: randomUUID(), cwd: path.join(root, "parent") };
    const worktrees = path.join(parent.cwd, ".paperclip", "worktrees");
    await fs.mkdir(worktrees, { recursive: true });
    // Give both operations real eligible paths and matching digests. Only the phase distinguishes them.
    for (const [row, name, phase] of [[base, "import", "remote_workspace_migration"], [delta, "save", "remote_workspace_snapshot"]] as const) {
      const cwd = path.join(worktrees, name);
      await git(f.repo, "worktree", "add", "--detach", cwd);
      await db.update(workspaceOperations).set({ cwd, phase, metadata: { snapshotId: row.id, manifestDigest: row.manifestDigest } })
        .where(eq(workspaceOperations.id, row.sourceOperationId!));
    }
    expect(await inspectImportedWorkspaceSourcePaths(db, parent)).toMatchObject([{ snapshotId: base.id }]);
    expect(await prepareNestedWorkspaceImports({ db, storage: f.storage, workspace: parent, scratch: root }))
      .toMatchObject([{ snapshotId: base.id, relativePath: ".paperclip/worktrees/import" }]);
  }, 90_000);

  it("does not propagate the legacy tag on renewal and releases the old base after the last retained delta", async () => {
    const f = await fixture(); await edit(f.repo);
    const old = await f.save("old");
    await git(f.repo, "repack", "-ad");
    const renewed = await f.save("renew"), fresh = await f.snapshot(renewed.snapshotId);
    expect(fresh.metadata?.gitObjectBaseId).toBeUndefined();
    expect(fresh.metadata?.importedWorkspaceChildren).toBeUndefined();
    await fs.appendFile(path.join(f.repo, "note"), "next\n");
    const latest = await f.save();
    const tag = (snapshotId: string) => [{ kind: "git_object_base", workspaceId: f.workspaceId, snapshotId }];
    expect((await f.snapshot(latest.snapshotId)).metadata?.importedWorkspaceChildren).toEqual(tag(fresh.id));
    expect(await f.snapshot(old.snapshotId)).toMatchObject({ status: "superseded", metadata: { importedWorkspaceChildren: tag(f.baseId) } });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    const excludedCompanyIds = (await db.select({ id: companies.id }).from(companies)).map(row => row.id).filter(id => id !== f.companyId);
    const retention = remoteWorkspaceSnapshotRetentionService(db, { storage: f.storage, mode: "dry-run", excludedCompanyIds,
      now: () => new Date(Date.now() + 9 * 86_400_000) });
    // The workspace and both bases are pinned, never twice for the same generation.
    expect(await retention.tick()).toMatchObject({ checked: 4, pinned: 3, deleted: 0, failed: 0 });
    await db.update(executionWorkspaceSnapshots).set({ status: "deleted" }).where(eq(executionWorkspaceSnapshots.id, old.snapshotId));
    expect(await retention.tick()).toMatchObject({ checked: 3, pinned: 2, deleted: 0, failed: 0 });
  }, 90_000);

  it("keeps at most two distinct bases, falls back to full, then reuses a slot after actual retention", async () => {
    const f = await fixture(); await edit(f.repo);
    const change = async (boundary: string, setting = "on") => {
      vi.stubEnv(writes, setting);
      await fs.appendFile(path.join(f.repo, "note"), `${boundary}\n`);
      return f.snapshot((await f.save(boundary)).snapshotId);
    };
    const d1 = await change("delta-one");
    expect(d1.metadata?.gitObjectBaseId).toBe(f.baseId);
    // Only this fixture's temporary disk and disposable database. Advance the worker clock,
    // not snapshot statuses. Pin the first base so its original deadline is remembered.
    const excludedCompanyIds = (await db.select({ id: companies.id }).from(companies)).map(row => row.id).filter(id => id !== f.companyId);
    let at = (await f.snapshot(f.baseId)).deleteAfter!;
    const worker = remoteWorkspaceSnapshotRetentionService(db, { storage: f.storage, mode: "on", excludedCompanyIds, now: () => at });
    expect(await worker.tick()).toMatchObject({ pinned: 2, deleted: 0, failed: 0 });
    const b2 = await change("full-two", "off");
    for (const boundary of ["delta-two", "same-base-again"]) {
      expect((await change(boundary)).metadata?.gitObjectBaseId).toBe(b2.id);
    }
    const b3 = await change("full-three", "off");
    const fallback = await change("over-budget");
    expect(fallback.format).toBe("paperclip.remote-workspace-archive.v1");
    expect(fallback.metadata?.gitObjectBaseId).toBeUndefined();
    expect(fallback.metadata?.importedWorkspaceChildren).toBeUndefined();
    expect(await f.timing(fallback.id)).toMatchObject({ gitObjects: { outcome: "renewed", reason: "budget" } });
    expect((await f.inspect(fallback.id)).gitObjectBase).toBeUndefined();
    expect((await f.snapshot(b3.id)).status).toBe("superseded");
    // Release D1 alone. The next sweep reclaims B1 immediately, not after a second grace.
    at = (await f.snapshot(d1.id)).deleteAfter!;
    expect(await worker.tick()).toMatchObject({ deleted: 1, failed: 0, truncated: true });
    expect((await f.snapshot(d1.id)).status).toBe("deleted");
    expect((await f.snapshot(f.baseId)).status).toBe("superseded");
    expect(await worker.tick()).toMatchObject({ deleted: 1, failed: 0 });
    expect((await f.snapshot(f.baseId)).status).toBe("deleted");
    expect((await f.snapshot(b2.id)).status).toBe("superseded");
    const next = await change("back-in-budget");
    expect(next.metadata?.gitObjectBaseId).toBe(fallback.id);
    const loaded = await createSavedWorkspaceLoader(db, f.storage)(f.scope(next.id));
    try { expect(await fs.readFile(path.join(loaded.root, f.relativePath, "note"), "utf8")).toContain("over-budget\nback-in-budget\n"); }
    finally { await loaded.cleanup(); }
  }, 90_000);

  it("honours the dedicated dependency without any compatibility tag", async () => {
    const f = await fixture(); await edit(f.repo);
    const saved = await f.save(), row = await f.snapshot(saved.snapshotId);
    const { importedWorkspaceChildren, ...metadata } = row.metadata!;
    expect(importedWorkspaceChildren).toHaveLength(1);
    expect(metadata.gitObjectBaseId).toBe(f.baseId);
    await db.update(executionWorkspaceSnapshots).set({ metadata, deleteAfter: null }).where(eq(executionWorkspaceSnapshots.id, row.id));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    const excludedCompanyIds = (await db.select({ id: companies.id }).from(companies)).map(row => row.id).filter(id => id !== f.companyId);
    const retention = remoteWorkspaceSnapshotRetentionService(db, { storage: f.storage, mode: "dry-run", excludedCompanyIds,
      now: () => new Date(Date.now() + 9 * 86_400_000) });
    expect(await retention.tick()).toMatchObject({ checked: 1, pinned: 1, deleted: 0, failed: 0 });
  }, 90_000);

  it("pins the same full generation for both a superseded and committed delta in retention's dry run", async () => {
    const f = await fixture();
    await edit(f.repo);
    const one = await f.save("one");
    await fs.appendFile(path.join(f.repo, "note"), "second edit\n");
    const two = await f.save();
    for (const id of [one.snapshotId, two.snapshotId]) {
      expect.soft((await f.snapshot(id)).metadata?.gitObjectBaseId).toBe(f.baseId);
      expect.soft((await f.snapshot(id)).metadata?.importedWorkspaceChildren).toEqual([
        { kind: "git_object_base", workspaceId: f.workspaceId, snapshotId: f.baseId },
      ]);
      expect.soft((await f.inspect(id)).gitObjectBase?.snapshotId).toBe(f.baseId);
    }
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    const otherCompanies = (await db.select({ id: companies.id }).from(companies)).map(row => row.id).filter(id => id !== f.companyId);
    const retention = remoteWorkspaceSnapshotRetentionService(db, { storage: f.storage, mode: "dry-run", excludedCompanyIds: otherCompanies,
      now: () => new Date(Date.now() + 9 * 86_400_000) });
    // Both the current workspace pointer and the full base are pinned. Isolate the base as the only
    // due candidate to check its identity, then take away the committed child's pin in this fixture.
    expect(await retention.tick()).toMatchObject({ checked: 3, pinned: 2, failed: 0, deleted: 0 });
    await db.update(executionWorkspaceSnapshots).set({ deleteAfter: null }).where(eq(executionWorkspaceSnapshots.id, two.snapshotId));
    await db.update(executionWorkspaceSnapshots).set({ deleteAfter: new Date(Date.now() + 12 * 86_400_000) })
      .where(eq(executionWorkspaceSnapshots.id, one.snapshotId));
    await db.update(executionWorkspaceSnapshots).set({ status: "deleted" }).where(eq(executionWorkspaceSnapshots.id, two.snapshotId));
    expect(await retention.tick()).toMatchObject({ checked: 1, pinned: 1, failed: 0, deleted: 0 });
    await db.update(executionWorkspaceSnapshots).set({ status: "deleted" }).where(eq(executionWorkspaceSnapshots.id, one.snapshotId));
    expect(await retention.tick()).toMatchObject({ checked: 1, pinned: 0, failed: 0, deleted: 0 });
  }, 90_000);

  it.each(["missing", "corrupt", "bad tag", "wrong manifest digest", "damaged unborrowed file", "sealed wrong entry"] as const)("never publishes a partial replacement when the base is %s", async fault => {
    const f = await fixture(); await edit(f.repo);
    const saved = await f.save(), base = await f.snapshot(f.baseId);
    const file = path.join(root, "objects", base.objectKey!);
    if (fault === "missing") await fs.rename(file, `${file}.held`);
    else if (fault === "sealed wrong entry") {
      // A valid storage envelope is not proof of agreement with every entry in the PCWS manifest.
      const archivePath = path.join(root, "inconsistent.pcws"), scope = f.scope(base.id);
      const reference = (await getWorkspaceSnapshot(db, scope))!;
      await loadWorkspaceSnapshotArchive({ storage: f.storage, reference, targetPath: archivePath });
      const bytes = await fs.readFile(archivePath);
      expect(manifest(bytes).entries.at(-1)?.path).toMatch(/packed\.bin$/);
      bytes[bytes.length - 1]! ^= 1;
      await fs.writeFile(archivePath, bytes);
      await db.update(executionWorkspaceSnapshots).set({ status: "pending", objectKey: null, key: null,
        sha256: null, byteSize: null, manifestDigest: null, metadata: {} }).where(eq(executionWorkspaceSnapshots.id, base.id));
      await uploadWorkspaceSnapshot({ db, storage: f.storage, ...scope, archivePath, manifestDigest: reference.manifestDigest });
      await db.update(executionWorkspaceSnapshots).set({ status: "superseded" }).where(eq(executionWorkspaceSnapshots.id, base.id));
    } else if (fault === "wrong manifest digest") {
      await db.update(executionWorkspaceSnapshots).set({ manifestDigest: "0".repeat(64) }).where(eq(executionWorkspaceSnapshots.id, base.id));
    } else {
      const bytes = await fs.readFile(file);
      // The 16-byte tag follows the final, non-Git working file. Neither is in the borrowed ranges.
      if (fault === "damaged unborrowed file") expect((await f.inspect(f.baseId)).entries.at(-1)?.path).toMatch(/packed\.bin$/);
      bytes[fault === "bad tag" ? bytes.length - 1 : fault === "damaged unborrowed file" ? bytes.length - 17 : Math.floor(bytes.length / 2)]! ^= 1;
      await fs.writeFile(file, bytes);
    }
    await expect.soft(createSavedWorkspaceLoader(db, f.storage)(f.scope(saved.snapshotId)).then(async result => result.cleanup()))
      .rejects.toThrow("remote_workspace_snapshot_git_base_invalid");
    await expect.soft(f.replace().then(() => "published")).rejects.toMatchObject({ name: "RemoteWorkspaceRestoreError", retryable: false,
      cause: expect.objectContaining({ message: "remote_workspace_snapshot_git_base_invalid" }) });
    const files = await fs.readdir(path.join(root, "replacement"), { recursive: true });
    expect(files.some(file => file.endsWith("/note") || file.endsWith("workspace-restored.json"))).toBe(false);
  }, 90_000);

  it("declines an over-budget base before requesting it or creating a pin", async () => {
    const f = await fixture(); await edit(f.repo);
    // Exercise admission from the ledger without creating a multi-GiB test archive.
    const base = await f.snapshot(f.baseId);
    await db.update(executionWorkspaceSnapshots).set({ byteSize: 2_684_354_561 }).where(eq(executionWorkspaceSnapshots.id, f.baseId));
    const head = f.storage.headObject, probed: string[] = [];
    f.storage.headObject = (...args) => { probed.push(args[1]); return head(...args); };
    const saved = await f.save();
    expect.soft(probed).not.toContain(base.objectKey);
    expect((await f.snapshot(saved.snapshotId)).metadata?.gitObjectBaseId).toBeUndefined();
    expect(await f.timing(saved.snapshotId)).toMatchObject({ gitObjects: { outcome: "renewed", reason: "budget" } });
  }, 90_000);

  it("renews rather than reuse a cached delta whose base is no longer available", async () => {
    const f = await fixture(); await edit(f.repo);
    const delta = await f.save("checkpoint");
    const file = path.join(root, "objects", (await f.snapshot(f.baseId)).objectKey!);
    await fs.rename(file, `${file}.held`);
    const saved = await f.save();
    expect(saved.snapshotId).not.toBe(delta.snapshotId);
    expect((await f.inspect(saved.snapshotId)).gitObjectBase).toBeUndefined();
    expect(await f.timing(saved.snapshotId)).toMatchObject({ gitObjects: { outcome: "renewed", reason: "unavailable" } });
  }, 90_000);

  it.each(["repack", "large delta", "old base", "missing base", "corrupt base"] as const)("renews a full base after %s and uses it directly", async reason => {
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
    if (reason === "corrupt base") {
      const file = path.join(root, "objects", (await f.snapshot(f.baseId)).objectKey!);
      const bytes = await fs.readFile(file); bytes[Math.floor(bytes.length / 2)]! ^= 1; await fs.writeFile(file, bytes);
    }
    const fresh = await f.save("renew");
    const full = await f.inspect(fresh.snapshotId);
    expect(full.gitObjectBase).toBeUndefined();
    expect(packs(full).length).toBeGreaterThan(0);
    const renewal = { "repack": "repack", "large delta": "threshold", "old base": "age", "missing base": "unavailable", "corrupt base": "unavailable" };
    expect(await f.timing(fresh.snapshotId)).toMatchObject({ gitObjects: { outcome: "renewed", reason: renewal[reason], referencedBytes: 0 } });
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
