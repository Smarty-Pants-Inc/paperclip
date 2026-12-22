// test-budget:allow-standalone-db: saves, restores and saved-file reads need the real snapshot ledger and object store.
import { execFile } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { deflateRawSync } from "node:zlib";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeRegisteredClients, companies, createDb, environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots,
  heartbeatRuns, issues, workspaceOperations } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageService } from "../storage/types.js";
import { readCustomerSuccessResource } from "./customer-success-inspection.js";
import { createRemoteWorkspaceFiles } from "./remote-workspace-files.js";
import { passiveRemoteWorkspace } from "./remote-workspace-idle-proof.js";
import { restoreRemoteWorkspaceArchive, workspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { beginWorkspaceSnapshot, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive, uploadWorkspaceSnapshot } from "./remote-workspace-snapshot-storage.js";
import { createSavedWorkspaceLoader, prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";
import { createSavedWorkspaceArchiveOpener } from "./saved-workspace-archive.js";
import { workspaceFileResourceService } from "./workspace-file-resources.js";

const exec = promisify(execFile);
const PLAIN = "paperclip.remote-workspace-archive.v1", COMPRESSED = "paperclip.remote-workspace-archive.v2";
// Reading a repository's state here must not write its index: a later save compares the whole list.
const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-c", "diff.autoRefreshIndex=false", "-C", cwd, ...args], { maxBuffer: 64 * 1024 * 1024, env: {
  PATH: process.env.PATH, HOME: cwd, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull, GIT_OPTIONAL_LOCKS: "0", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture",
  GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid" } })).stdout;

/** Every path below a folder with its type, mode, link target and content, without Paperclip's own runtime folder. */
async function tree(root: string, relative = ""): Promise<string[]> {
  const rows: string[] = [];
  for (const name of (await fs.readdir(path.join(root, relative))).sort()) {
    const next = relative ? `${relative}/${name}` : name, file = path.join(root, next), stat = await fs.lstat(file);
    if (next === ".paperclip-runtime") continue;
    const mode = (stat.mode & 0o777).toString(8);
    if (stat.isDirectory()) rows.push(`${next} directory ${mode}`, ...await tree(root, next));
    else if (stat.isSymbolicLink()) rows.push(`${next} link ${await fs.readlink(file)}`);
    else rows.push(`${next} file ${mode} ${createHash("sha256").update(await fs.readFile(file)).digest("hex")}`);
  }
  return rows;
}

const gitState = async (repository: string) => Promise.all([["for-each-ref"], ["status", "--porcelain=v2", "--branch"], ["show", "refs/stash"],
  ["log", "--all", "--format=%H %s"], ["diff"], ["diff", "--cached"], ["ls-files", "--stage"],
  ["cat-file", "--batch-all-objects", "--batch-check=%(objectname) %(objecttype)"]].map(args => git(repository, ...args)));

/** The parts of a compressed archive, by its documented layout, so that a test can hand the server a bad one. */
function openCompressed(bytes: Buffer) {
  expect(bytes.subarray(0, 6).toString()).toBe("PCWS2\n");
  const listEnd = 10 + bytes.readUInt32BE(6);
  const files = (JSON.parse(bytes.subarray(10, listEnd).toString()) as { entries: Array<{ path: string; type: string; size: number }> }).entries
    .filter(entry => entry.type === "file");
  const rows = bytes.subarray(listEnd, listEnd + 8 + 7 * files.length);
  let offset = listEnd + rows.length;
  const stored = files.map((file, index) => {
    const deflated = rows[8 + 7 * index] === 1, length = rows.readUIntBE(9 + 7 * index, 6);
    const body = bytes.subarray(offset, offset += length);
    return { ...file, deflated, body };
  });
  expect(offset).toBe(bytes.length);
  return { stored, withBody(name: string, change: (body: Buffer) => Buffer) {
    const table = Buffer.from(rows);
    const bodies = stored.map((file, index) => {
      if (file.path !== name) return file.body;
      expect(file.deflated).toBe(true);
      const body = change(Buffer.from(file.body));
      table.writeUIntBE(body.length, 9 + 7 * index, 6);
      return body;
    });
    return Buffer.concat([bytes.subarray(0, listEnd), table, ...bodies]);
  } };
}

describe.skipIf(process.platform === "win32")("saves whose ordinary files are compressed one by one", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, directory: string, storage: StorageService;
  let ids: { company: string; agent: string; issue: string; environment: string };
  /** Whether sandboxes save in the compressed format. Nothing in the product can ask them to yet. */
  let compressing = false;
  /** What a faulty sandbox does to its compressed archive before it reports it, with a receipt that matches. */
  let damaging: ((archive: Buffer) => Buffer) | null = null;
  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "compressed-save-")));
    database = await startEmbeddedPostgresTestDatabase("compressed-save-");
    db = createDb(database.connectionString);
    vi.stubEnv("DATABASE_URL", database.connectionString);
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
  }, 120_000);
  afterAll(async () => {
    if (database) await closeRegisteredClients(database.connectionString);
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await fs.rm(directory, { recursive: true, force: true });
  });
  beforeEach(async () => {
    ids = { company: randomUUID(), agent: randomUUID(), issue: randomUUID(), environment: randomUUID() };
    storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(directory, ids.company))), provider: "s3" };
    compressing = false; damaging = null;
    await db.insert(companies).values({ id: ids.company, name: "TEST compressed saves", issuePrefix: `C${ids.company.slice(0, 7)}` });
    await db.insert(agents).values({ id: ids.agent, companyId: ids.company, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: ids.environment, name: `sandbox-${ids.environment}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Saved work", status: "in_progress", assigneeAgentId: ids.agent });
  });

  /**
   * A sandbox stand-in: the shipped scripts run as real processes in a folder of their own. When it compresses, it
   * replaces the archive that the shipped capture left with the compressed capture of the same folder.
   */
  function sandbox(lease: EnvironmentLease, remoteCwd: string): AdapterExecutionTarget {
    const transfer: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => ({ operations: await Promise.all(operations.map(async operation => {
      let bytesTransferred = 0;
      for (const file of operation.files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
        if (file.kind === "file") bytesTransferred += (await fs.stat(file.targetPath)).size;
      }
      return { operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred };
    })) });
    const runner: CommandManagedRuntimeRunner = { syncIn: transfer, syncOut: transfer, execute: async input => {
      const receipt = { pid: process.pid, startedAt: new Date().toISOString(), signal: null, timedOut: false };
      try {
        const { stdout, stderr } = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd, timeout: input.timeoutMs,
          env: { PATH: process.env.PATH, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env }, maxBuffer: 4 * 1024 * 1024 });
        const [, , helper, root, staging] = input.args ?? [], captured = stdout.includes('"layout":"captured"');
        if (!compressing || !captured || !helper?.endsWith("archive.cjs")) return { ...receipt, stdout, stderr, exitCode: 0 };
        const archivePath = path.join(staging!, "captured", "workspace.pcws");
        await fs.rm(archivePath);
        const compressed = await workspaceArchive({ kind: "capture", cwd: root!, archivePath, compressFiles: true });
        if (damaging) {
          const bytes = damaging(await fs.readFile(archivePath));
          await fs.writeFile(archivePath, bytes);
          Object.assign(compressed, { byteSize: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex") });
        }
        await fs.writeFile(path.join(staging!, "captured", "receipt.json"), JSON.stringify(compressed));
        return { ...receipt, stdout: JSON.stringify({ ...JSON.parse(stdout), ...compressed }), stderr, exitCode: 0 };
      } catch (error) {
        const { code, stdout, stderr } = error as { code?: number; stdout?: string; stderr?: string };
        return { ...receipt, exitCode: typeof code === "number" ? code : 1, stdout: stdout ?? "", stderr: stderr ?? "" };
      }
    } };
    return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: lease.provider, leaseId: lease.id,
      sandboxId: lease.providerLeaseId!, timeoutMs: 120_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
  }

  /** The next run on the workspace, in a new sandbox. */
  async function nextRun(existingWorkspaceId: string | null = null) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: ids.company, agentId: ids.agent, nativeIssueId: ids.issue, runtimeMode: "native", status: "running" });
    const [row] = await db.insert(environmentLeases).values({ companyId: ids.company, environmentId: ids.environment, heartbeatRunId: runId,
      issueId: ids.issue, provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const remoteCwd = await fs.mkdtemp(path.join(directory, "sandbox-"));
    const lease = row as EnvironmentLease, target = sandbox(lease, remoteCwd);
    const workspace = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId, agentId: ids.agent,
      environmentId: ids.environment, projectId: null, projectWorkspaceId: null, existingWorkspaceId, source: { kind: "empty" } });
    return { runId, remoteCwd, workspaceId: workspace.id, prepare: async () => {
      const prepared = await prepareRemoteWorkspace({ db, storage, workspace, runId, lease, target });
      const save = async (options: { assertOwned?: () => Promise<void>; store?: StorageService; boundary?: string } = {}) => {
        const saved = await saveRemoteWorkspace({ db, storage: options.store ?? storage, workspace: prepared.workspace, runId, lease: prepared.lease,
          target, assertOwned: options.assertOwned ?? (async () => undefined), ...(options.boundary ? { boundary: options.boundary } : {}) });
        if (options.boundary) return snapshot(saved.snapshotId);
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        // The sandbox is gone: from here on every reader has only the save.
        await setAuthority(workspace.id, { location: null });
        await fs.rm(remoteCwd, { recursive: true, force: true });
        return snapshot(saved.snapshotId);
      };
      return { root: prepared.remoteRoot, save };
    } };
  }
  async function setAuthority(workspaceId: string, change: Record<string, unknown>) {
    const [current] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
    await db.update(executionWorkspaces).set({ metadata: { ...current!.metadata, remoteWorkspace: {
      ...readRemoteWorkspaceAuthority(current!.metadata)!, ...change } } }).where(eq(executionWorkspaces.id, workspaceId));
  }
  const snapshot = async (id: string) => (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, id)))[0]!;

  /** Unpushed, stashed, staged, unstaged and untracked work, beside large, small, empty, linked and read-only files. */
  async function work(root: string) {
    await git(root, "init", "--quiet", "--initial-branch=main");
    await fs.writeFile(path.join(root, "code.txt"), "first\n".repeat(400));
    await fs.mkdir(path.join(root, "docs/empty"), { recursive: true });
    await fs.writeFile(path.join(root, "docs/tool.sh"), "#!/bin/sh\necho saved\n".repeat(50), { mode: 0o755 });
    await git(root, "add", "."); await git(root, "commit", "--quiet", "-m", "First");
    await fs.writeFile(path.join(root, "code.txt"), "second\n".repeat(400));
    await git(root, "commit", "--quiet", "-am", "Never pushed");
    await git(root, "gc", "--quiet");
    await fs.writeFile(path.join(root, "code.txt"), "stashed\n"); await git(root, "stash");
    await fs.writeFile(path.join(root, "code.txt"), "staged\n".repeat(400)); await git(root, "add", "code.txt");
    await fs.writeFile(path.join(root, "code.txt"), "unstaged\n".repeat(400));
    await fs.writeFile(path.join(root, "notes.txt"), "untracked line\n".repeat(2000));
    await fs.writeFile(path.join(root, "large.log"), Array.from({ length: 90_000 }, (_, line) => `line ${line} of a large log\n`).join(""));
    await fs.writeFile(path.join(root, "large.bin"), randomBytes(2_500_000));
    await fs.writeFile(path.join(root, "grows.bin"), Buffer.concat([Buffer.alloc(600), randomBytes(4_000_000)]));
    await fs.writeFile(path.join(root, "one.byte"), "x"); await fs.writeFile(path.join(root, "empty.txt"), "");
    await fs.writeFile(path.join(root, "docs/locked.txt"), "read only\n".repeat(100), { mode: 0o444 });
    await fs.symlink("../code.txt", path.join(root, "docs/link"));
  }

  const files = () => workspaceFileResourceService(db, undefined, { remoteFiles: createRemoteWorkspaceFiles(db, {
    loadSavedWorkspace: createSavedWorkspaceLoader(db, storage), openSavedWorkspaceArchive: createSavedWorkspaceArchiveOpener(db, storage) }) });
  const download = async (file: string) => {
    const resolved = await files().prepareDownload(ids.issue, { workspace: "execution", path: file });
    if (!("stream" in resolved)) throw new Error("expected a saved file");
    const chunks: Buffer[] = [];
    try { for await (const chunk of resolved.stream) chunks.push(Buffer.from(chunk)); } finally { await resolved.cleanup(); }
    return Buffer.concat(chunks);
  };

  /** What a person sees in Files, and what an inspection reads, without the save's own id and time. */
  async function answers() {
    const inspect = (operation: string, rest: Record<string, unknown>) =>
      readCustomerSuccessResource(db, storage, { companyId: ids.company, resourceId: ids.issue, operation, context: { workspace: "execution" }, ...rest } as never);
    const seen = [
      await files().list(ids.issue, { workspace: "execution", mode: "all" }), await files().list(ids.issue, { workspace: "execution", mode: "all", path: "docs" }),
      await files().list(ids.issue, { workspace: "execution", mode: "changed" }),
      await files().readContent(ids.issue, { workspace: "execution", path: "code.txt" }), await files().readContent(ids.issue, { workspace: "execution", path: "empty.txt" }),
      ...await Promise.all(["large.log", "large.bin", "grows.bin", "docs/tool.sh", "one.byte"].map(async file => createHash("sha256").update(await download(file)).digest("hex"))),
      await inspect("files.list", { limit: 50 }), await inspect("files.read", { path: "notes.txt" }),
      await inspect("files.download", { path: "large.log", range: { start: 1_500_000, end: 1_500_099 } }),
    ];
    return JSON.parse(JSON.stringify(seen, (key, value) => ["savedAt", "modifiedAt", "snapshotId"].includes(key) ? undefined : value)) as unknown[];
  }

  /** One pass of the cleanup of replaced saves, which an operator has to switch on. */
  const cleanUp = (at = new Date()) => remoteWorkspaceSnapshotRetentionService(db, { storage, mode: "on", now: () => at }).tick();
  const afterGrace = () => new Date(Date.now() + 8 * 86400_000);
  const isStored = async (saved: { objectKey: string | null }) => (await storage.headObject(ids.company, saved.objectKey!)).exists;
  /** An older save that the cleanup did not give up, and that nothing but the cleanup's own check protects. */
  const expectKept = async (id: string, what: string) => {
    const kept = await snapshot(id);
    expect(kept, what).toMatchObject({ status: "committed", deleteAfter: null });
    expect(kept.metadata?.retentionPin, what).toBeUndefined();
    expect(await isStored(kept), what).toBe(true);
  };

  const load = async (workspaceId: string, snapshotId: string) => {
    const archivePath = path.join(directory, `${randomUUID()}.pcws`);
    await loadWorkspaceSnapshotArchive({ storage, targetPath: archivePath,
      reference: (await getWorkspaceSnapshot(db, { companyId: ids.company, workspaceId, snapshotId }))! });
    return archivePath;
  };

  it("restores the same folder from a compressed and an ordinary save, and every reader gives the same answer", async () => {
    const first = await nextRun(), { root, save } = await first.prepare();
    await work(root);
    const written = (await tree(root)).filter(row => !row.startsWith(".git/")), state = await gitState(root);
    const ordinary = await save({ boundary: "ordinary" });
    // Without its record of the unchanged tree, the sandbox captures the same folder again.
    await fs.rm(path.join(root, ".paperclip-runtime", "workspace-capture-cache"), { recursive: true, force: true });
    compressing = true;
    const compressed = await save();
    expect(ordinary).toMatchObject({ format: PLAIN, manifestDigest: expect.stringMatching(/^[a-f0-9]{64}$/) });
    expect(compressed).toMatchObject({ format: COMPRESSED, status: "committed", manifestDigest: ordinary.manifestDigest });
    // The large log alone shrinks by more than this; the random files do not.
    expect(compressed.byteSize!).toBeLessThan(ordinary.byteSize! - 1_500_000);

    // Every byte, mode and link, Git's own files included.
    const restored = await Promise.all([ordinary, compressed].map(async saved => {
      const targetDir = path.join(directory, randomUUID());
      await restoreRemoteWorkspaceArchive({ archivePath: await load(first.workspaceId, saved.id), targetDir, expectedManifestDigest: saved.manifestDigest! });
      return tree(targetDir);
    }));
    expect(restored[1]).toEqual(restored[0]);
    expect(restored[1]!.filter(row => !row.startsWith(".git/"))).toEqual(written);

    // Ordinary files are compressed; Git's packs, and files whose start does not shrink, are not.
    const { stored } = openCompressed(await fs.readFile(await load(first.workspaceId, compressed.id)));
    expect(Object.fromEntries(stored.map(file => [file.path, file.deflated]))).toMatchObject({ "large.log": true, "code.txt": true, ".git/index": true,
      "large.bin": false, "one.byte": false, "empty.txt": false });
    expect(stored.filter(file => file.path.startsWith(".git/objects/") && file.deflated)).toEqual([]);
    // Only a large file's start decides: this one shrinks there, and is a little longer in the archive than on disk.
    const grown = stored.find(file => file.path === "grows.bin")!;
    expect(grown.deflated).toBe(true);
    expect(grown.body.length).toBeGreaterThan(grown.size);
    expect(grown.body.length).toBeLessThan(grown.size * 1.001);

    // Once the retention worker has seen it, an idle workspace with this save lets the server sleep.
    await cleanUp();
    expect(await db.execute(sql.raw(`SELECT (${passiveRemoteWorkspace("w")}) AS passive FROM execution_workspaces w WHERE w.id = '${first.workspaceId}'`)))
      .toEqual([{ passive: true }]);
    const fromCompressed = await answers();

    // The next run gets the folder in a new sandbox, and saves it in today's format with the very same list.
    compressing = false;
    const second = await (await nextRun(first.workspaceId)).prepare();
    expect(await tree(second.root)).toEqual(restored[0]);
    expect(await gitState(second.root)).toEqual(state);
    expect(await second.save()).toMatchObject({ format: PLAIN, status: "committed", manifestDigest: ordinary.manifestDigest });
    expect(await answers()).toEqual(fromCompressed);
  }, 120_000);

  it.each([["shorter", false], ["longer", true]] as const)("gives both formats the same Files limits when the compressed save is the %s one", async (_, grows) => {
    const first = await nextRun(), { root, save } = await first.prepare();
    if (grows) await fs.writeFile(path.join(root, "grows.bin"), Buffer.concat([Buffer.alloc(600), randomBytes(4_000_000)]));
    else await work(root);
    const ordinary = await save({ boundary: "ordinary" }), size = ordinary.byteSize!, scratch = 3 * size + 1000 * 16 * 1024;
    const opens = (snapshotId: string, limits: { maxArchiveBytes?: number; maxScratchBytes?: number }) => createSavedWorkspaceLoader(db, storage,
      { limits: { maxEntries: 1000, ...limits } })({ companyId: ids.company, workspaceId: first.workspaceId, snapshotId })
      .then(async loaded => { await loaded.cleanup(); return "opens"; }, (error: { details?: { code?: string } }) => error.details?.code);
    // Each limit exactly at the ordinary save's size, and one byte below it.
    const atTheLimits = async (snapshotId: string) => [await opens(snapshotId, { maxArchiveBytes: size }), await opens(snapshotId, { maxArchiveBytes: size - 1 }),
      await opens(snapshotId, { maxScratchBytes: scratch }), await opens(snapshotId, { maxScratchBytes: scratch - 1 })];
    expect(await atTheLimits(ordinary.id)).toEqual(["opens", "too_large", "opens", "workspace_unavailable"]);
    await fs.rm(path.join(root, ".paperclip-runtime", "workspace-capture-cache"), { recursive: true, force: true });
    compressing = true;
    const compressed = await save();
    expect(compressed.format).toBe(COMPRESSED);
    expect(compressed.byteSize! > size).toBe(grows);
    expect(await atTheLimits(compressed.id)).toEqual(["opens", "too_large", "opens", "workspace_unavailable"]);
  }, 120_000);

  it("lets the cleanup of replaced saves count a compressed save as a replacement, and as a replaced one", async () => {
    const saveNext = async (workspaceId: string | null, note: string, compressed: boolean) => {
      const run = await nextRun(workspaceId), { root, save } = await run.prepare();
      await fs.writeFile(path.join(root, "notes.txt"), note.repeat(2000));
      compressing = compressed;
      return { workspaceId: run.workspaceId, saved: await save() };
    };
    const status = async (id: string) => (await snapshot(id)).status;
    const { workspaceId, saved: ordinary } = await saveNext(null, "first\n", false);
    const { saved: compressed } = await saveNext(workspaceId, "second\n", true);
    expect([ordinary.format, compressed.format]).toEqual([PLAIN, COMPRESSED]);

    // A replacement in a format that this build cannot read proves nothing: the older save stays.
    await db.update(executionWorkspaceSnapshots).set({ format: "paperclip.remote-workspace-archive.v3" }).where(eq(executionWorkspaceSnapshots.id, compressed.id));
    await cleanUp(afterGrace());
    await expectKept(ordinary.id, "an unknown format");
    await db.update(executionWorkspaceSnapshots).set({ format: COMPRESSED }).where(eq(executionWorkspaceSnapshots.id, compressed.id));

    // The compressed one can be read, so the older one gets its grace again, and then goes.
    await cleanUp();
    expect(await status(ordinary.id)).toBe("superseded");
    await cleanUp(afterGrace());
    expect([await status(ordinary.id), await isStored(ordinary)]).toEqual(["deleted", false]);
    expect([await status(compressed.id), await isStored(compressed)]).toEqual(["committed", true]);
    expect((await download("notes.txt")).toString()).toBe("second\n".repeat(2000));

    // Replaced by a save in today's format, the compressed one goes in the same way.
    const { saved: latest } = await saveNext(workspaceId, "third\n", false);
    await cleanUp(afterGrace());
    expect([await status(compressed.id), await isStored(compressed)]).toEqual(["deleted", false]);
    expect([await status(latest.id), await isStored(latest)]).toEqual(["committed", true]);
    expect((await download("notes.txt")).toString()).toBe("third\n".repeat(2000));
  }, 120_000);

  it("keeps the older save when the sandbox replaced it with a compressed one that cannot be restored", async () => {
    const first = await nextRun(), { root, save } = await first.prepare();
    await fs.writeFile(path.join(root, "notes.txt"), "first\n".repeat(2000));
    const older = await save();
    const second = await (await nextRun(first.workspaceId)).prepare();
    await fs.writeFile(path.join(second.root, "notes.txt"), "second\n".repeat(2000));
    compressing = true;
    damaging = archive => openCompressed(archive).withBody("notes.txt", body => { body[body.length >> 1]! ^= 0xff; return body; });
    // The object itself is sound: the save is published, and only its one file cannot be opened.
    expect(await second.save()).toMatchObject({ status: "committed", format: COMPRESSED });
    await expect(download("notes.txt")).rejects.toMatchObject({ status: 422, details: { code: "file_changed" } });
    expect((await snapshot(older.id)).status).toBe("superseded");
    for (const at of [new Date(), afterGrace(), afterGrace()]) await cleanUp(at);
    await expectKept(older.id, "a damaged replacement");
    const targetDir = path.join(directory, randomUUID());
    await restoreRemoteWorkspaceArchive({ archivePath: await load(first.workspaceId, older.id), targetDir, expectedManifestDigest: older.manifestDigest! });
    expect(await fs.readFile(path.join(targetDir, "notes.txt"), "utf8")).toBe("first\n".repeat(2000));
  }, 120_000);

  it("finishes a compressed save whose upload was stored before the server stopped", async () => {
    compressing = true;
    const first = await nextRun(), { root, save } = await first.prepare();
    await work(root);
    let checks = 0, uploads = 0;
    const store: StorageService = { ...storage, putFile: async file => { uploads++; return storage.putFile(file); } };
    await expect(save({ store, assertOwned: async () => { if (++checks === 3) throw new Error("server stopped"); } })).rejects.toThrow("server stopped");
    expect(uploads).toBe(1);
    expect(await save({ store })).toMatchObject({ status: "committed", format: COMPRESSED });
    expect(uploads).toBe(1);
    expect((await download("large.log")).toString()).toContain("line 89999 of a large log\n");
  }, 120_000);

  it("refuses a bad file by name, hands nothing over, and still opens the others", async () => {
    compressing = true;
    const first = await nextRun(), { root, save } = await first.prepare();
    await work(root);
    const good = await save(), scope = { companyId: ids.company, workspaceId: first.workspaceId };
    const bytes = await fs.readFile(await load(first.workspaceId, good.id)), archive = openCompressed(bytes), either = "file_hash_mismatch|file_size_exceeded";
    const damage = (body: Buffer) => { body[body.length >> 1]! ^= 0xff; return body; };
    const append = (body: Buffer) => Buffer.concat([body, Buffer.from("hidden")]);
    const cases: Array<[string, string | null, (body: Buffer) => Buffer, string]> = [
      ["a damaged small file", "notes.txt", damage, either],
      ["a damaged large file", "large.log", damage, either],
      ["a cut file", "large.log", body => body.subarray(0, body.length - 100), "file_hash_mismatch"],
      ["bytes behind a small file's compressed data", "notes.txt", append, "file_hash_mismatch"],
      ["bytes behind a large file's compressed data", "large.log", append, "file_hash_mismatch"],
      ["a small file that expands past its listed size", "notes.txt", () => deflateRawSync("untracked line\n".repeat(2001)), "file_size_exceeded"],
      ["a large file that expands past its listed size", "large.log", () => deflateRawSync("0".repeat(40_000_000)), "file_size_exceeded"],
      ["an archive that claims far less than it holds", null, whole => {
        const claimed = Buffer.from(whole); claimed.writeBigUInt64BE(1n, 10 + whole.readUInt32BE(6)); return claimed; }, "size_mismatch"],
      ["a format that this build does not know", null, whole => Buffer.concat([Buffer.from("PCWS3\n"), whole.subarray(6)]), "invalid_header"],
    ];
    // The store and the encryption are sound: the sandbox itself sent a bad archive.
    let generation = good.generation;
    const replaceGood = async (replacement: Buffer, manifestDigest = good.manifestDigest!, format?: string) => {
      const archivePath = path.join(directory, `${randomUUID()}.pcws`);
      await fs.writeFile(archivePath, replacement);
      const [operation] = await db.insert(workspaceOperations).values({ companyId: ids.company, executionWorkspaceId: first.workspaceId, heartbeatRunId: first.runId,
        issueId: ids.issue, phase: "remote_workspace_snapshot", status: "succeeded", finishedAt: new Date() }).returning();
      const reserved = await beginWorkspaceSnapshot(db, { ...scope, operationId: operation!.id, runId: first.runId, parentSnapshotId: good.id,
        generation: ++generation, epoch: good.epoch });
      await uploadWorkspaceSnapshot({ db, storage, ...scope, snapshotId: reserved.id, archivePath, manifestDigest });
      await db.update(executionWorkspaceSnapshots).set({ status: "committed", ...(format ? { format } : {}) }).where(eq(executionWorkspaceSnapshots.id, reserved.id));
      await setAuthority(first.workspaceId, { snapshotId: reserved.id, writerRunId: null, dirty: false, location: null });
      return { archivePath, reserved };
    };
    for (const [what, name, change, reasons] of cases) {
      // A build that writes another format names it on the row, as this one does.
      const { archivePath, reserved } = await replaceGood(name === null ? change(bytes) : archive.withBody(name, change), good.manifestDigest!,
        reasons === "invalid_header" ? "paperclip.remote-workspace-archive.v3" : undefined);
      if (name === null) await expect(answers(), what).rejects.toMatchObject({ status: 422, details: { code: "workspace_unavailable" } });
      else await expect(download(name), what).rejects.toMatchObject({ status: 422, details: { code: "file_changed" } });
      if (name === "notes.txt") await expect(files().readContent(ids.issue, { workspace: "execution", path: name }), what)
        .rejects.toMatchObject({ status: 422, details: { code: "file_changed" } });
      if (name !== null) expect((await download("code.txt")).toString(), what).toBe("unstaged\n".repeat(400));
      const temporary = await fs.mkdtemp(path.join(directory, "tmp-"));
      vi.stubEnv("TMPDIR", temporary);
      try {
        await expect(createSavedWorkspaceLoader(db, storage)({ ...scope, snapshotId: reserved.id }), what).rejects.toThrow(
          new RegExp(`^remote_workspace_archive_(?:${reasons})$`));
        expect((await fs.readdir(temporary)).filter(entry => !entry.startsWith("pc-workspace-snapshot-cache-")), what).toEqual([]);
      } finally { vi.stubEnv("TMPDIR", undefined); }
      // Refused before anything is written: a folder that takes no new entry gives the same answer, not its own.
      const locked = await fs.mkdtemp(path.join(directory, "locked-"));
      await fs.chmod(locked, 0o555);
      await expect(restoreRemoteWorkspaceArchive({ archivePath, targetDir: path.join(locked, "files"), expectedManifestDigest: good.manifestDigest! }), what)
        .rejects.toThrow(new RegExp(`^remote_workspace_archive_(?:${reasons})$`));
      await fs.chmod(locked, 0o755);
      const next = await nextRun(first.workspaceId);
      await expect(next.prepare(), what).rejects.toThrow(new RegExp(`stage=extract .*archive=(?:${reasons})(?: |$)`));
      expect(await fs.readdir(path.join(next.remoteCwd, ".paperclip-workspaces")), what).toEqual([".paperclip-runtime"]);
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, next.runId));
      // It does not stand in for the save before it either.
      await cleanUp(afterGrace());
      await expectKept(good.id, what);
    }

    // The same for a sound archive with a list that a restore refuses.
    const listEnd = 10 + bytes.readUInt32BE(6);
    for (const [reason, name, change] of [["unsafe_symlink", "docs/link", { target: "../../outside" }], ["invalid_mode", "code.txt", { mode: 0o4755 }]] as const) {
      const list = JSON.parse(bytes.subarray(10, listEnd).toString()) as { entries: Array<{ path: string }> };
      Object.assign(list.entries.find(entry => entry.path === name)!, change);
      const altered = Buffer.from(JSON.stringify(list)), head = Buffer.from(bytes.subarray(0, 10));
      head.writeUInt32BE(altered.length, 6);
      const digest = createHash("sha256").update(altered).digest("hex");
      const { archivePath } = await replaceGood(Buffer.concat([head, altered, bytes.subarray(listEnd)]), digest);
      await expect(restoreRemoteWorkspaceArchive({ archivePath, targetDir: path.join(directory, randomUUID()), expectedManifestDigest: digest }), reason)
        .rejects.toThrow(`remote_workspace_archive_${reason}`);
      await cleanUp(afterGrace());
      await expectKept(good.id, reason);
    }

    // Only a replacement that can be restored releases it.
    await replaceGood(bytes);
    await cleanUp();
    await cleanUp(afterGrace());
    expect([(await snapshot(good.id)).status, await isStored(good)]).toEqual(["deleted", false]);
  }, 180_000);
});
