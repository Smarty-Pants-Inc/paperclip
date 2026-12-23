// test-budget:allow-standalone-db: saves, restores and saved-file reads need the real snapshot ledger and object store.
import { execFile } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { channel } from "node:diagnostics_channel";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { deflateRawSync } from "node:zlib";
import { eq, sql } from "drizzle-orm";
import { afterAll, aroundEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, authUsers, closeRegisteredClients, companies, companyMemberships, createDb, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issues, workspaceOperations } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { loadConfig } from "../config.js";
import { createMaintenanceS3Boundary } from "../__tests__/helpers/maintenance/s3-boundary.js";
import { withMaintenanceProvider } from "../__tests__/helpers/maintenance/server-harness.js";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageService } from "../storage/types.js";
import { readCustomerSuccessResource } from "./customer-success-inspection.js";
import { createRemoteWorkspaceFiles } from "./remote-workspace-files.js";
import { passiveRemoteWorkspace } from "./remote-workspace-idle-proof.js";
import { restoreRemoteWorkspaceArchive, workspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { beginWorkspaceSnapshot, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive,
  retireWorkspaceSnapshot, uploadWorkspaceSnapshot } from "./remote-workspace-snapshot-storage.js";
import { createSavedWorkspaceLoader, prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";
import { inspectWorkspaceArchiveFile } from "./remote-workspace-archive-io.js";
import { createSavedWorkspaceArchiveOpener } from "./saved-workspace-archive.js";
import { postgresErrorCode } from "./transient-lock-contention.js";
import { workspaceFileResourceService } from "./workspace-file-resources.js";

const exec = promisify(execFile);
const PLAIN = "paperclip.remote-workspace-archive.v1", COMPRESSED = "paperclip.remote-workspace-archive.v2";
const SWITCH = "PAPERCLIP_REMOTE_WORKSPACE_SNAPSHOT_COMPRESSION";
/** The server's own setting. Every test says what it needs, whatever the process was started with. */
const compression = (value: "on" | "off" | undefined) => { vi.stubEnv(SWITCH, value); };
const DISK_FULL = "remote_workspace_sandbox_disk_full: the sandbox disk is full; free space in the sandbox before saving the workspace";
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

/** The compressed archive with one file listed at another size, so that it expands to `expanded` bytes. No stored file changes. */
function listedAs(archive: Buffer, name: string, expanded: number) {
  const end = 10 + archive.readUInt32BE(6), head = Buffer.from(archive.subarray(0, 10)), behind = Buffer.from(archive.subarray(end));
  const list = JSON.parse(archive.subarray(10, end).toString()) as { entries: Array<{ path: string; size: number }> };
  const file = list.entries.find(entry => entry.path === name)!, others = Number(behind.readBigUInt64BE()) - file.size;
  // The list's own length counts, and changes with the number of digits in the size.
  for (let pass = 0; pass < 3; pass++) file.size = expanded - 10 - Buffer.byteLength(JSON.stringify(list)) - others;
  const written = Buffer.from(JSON.stringify(list));
  head.writeUInt32BE(written.length, 6);
  behind.writeBigUInt64BE(BigInt(others + file.size));
  return Buffer.concat([head, written, behind]);
}

describe.skipIf(process.platform === "win32")("saves whose ordinary files are compressed one by one", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, directory: string, storage: StorageService;
  let ids: { company: string; agent: string; issue: string; environment: string };
  /** Alter an archive on its way into a sandbox. The save in the store stays as it is. */
  let arriving: ((archive: Buffer) => Buffer) | null = null;
  /** What the server told each capture: its time budget, and the largest and smallest size that it may compress. */
  let captures: string[][] = [];
  /** Other sizes for the sandbox to read in place of the server's largest and smallest, so that small folders can do. */
  let compressUpTo: number | null = null, compressFrom: number | null = 0;
  /** Compress a checkpoint too, which no server asks for: a run can still follow a bad one with a good save. */
  let compressCheckpoint = false;
  /** The sandbox's disk takes nothing more: its archive helper answers as the shipped scripts do then. */
  let diskFull = false;
  /** Alter an archive before the sandbox reports it, with a matching receipt. */
  let damaging: ((archive: Buffer) => Buffer) | null = null;
  const excludedCompanyIds: string[] = [];
  let beforeGet: ((key: string) => Promise<void>) | undefined;
  /** What the store answers to a deletion instead of doing it: 403 without the permission, 503 in an outage. */
  let refuseDelete: 403 | 503 | undefined;
  let s3: ReturnType<typeof createMaintenanceS3Boundary>;
  aroundEach(async run => {
    beforeGet = undefined; refuseDelete = undefined;
    s3 = createMaintenanceS3Boundary({ workspaceSnapshots: true, beforeGet: async key => beforeGet?.(key), refuseDelete: () => refuseDelete });
    await withMaintenanceProvider(s3.server, async endpoint => {
      storage = createStorageService(createS3StorageProvider({ bucket: "maintenance-test", region: "us-east-1", endpoint, forcePathStyle: true }));
      await run();
      expect(s3.snapshot().errors).toEqual([]);
    });
  });
  beforeAll(async () => {
    vi.stubEnv("AWS_ACCESS_KEY_ID", "owned-fixture");
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", "owned-fixture");
    vi.stubEnv("AWS_SESSION_TOKEN", undefined);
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
    if (directory) await exec("chmod", ["-R", "u+w", directory]);
    if (directory) await fs.rm(directory, { recursive: true, force: true });
  });
  beforeEach(async () => {
    if (ids) excludedCompanyIds.push(ids.company); // Other tests used separate buckets.
    ids = { company: randomUUID(), agent: randomUUID(), issue: randomUUID(), environment: randomUUID() };
    compression(undefined); captures = []; compressUpTo = null; compressFrom = 0; compressCheckpoint = false; diskFull = false; damaging = null;
    await db.insert(companies).values({ id: ids.company, name: "TEST compressed saves", issuePrefix: `C${ids.company.slice(0, 7)}` });
    await db.insert(agents).values({ id: ids.agent, companyId: ids.company, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: ids.environment, name: `sandbox-${ids.environment}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Saved work", status: "in_progress", assigneeAgentId: ids.agent });
    arriving = null;
  });

  /**
   * A sandbox stand-in: the shipped scripts run as real processes in a folder of their own, and write every archive
   * themselves. Only for a damaged archive does it replace the one that the shipped capture left.
   */
  function sandbox(lease: EnvironmentLease, remoteCwd: string): AdapterExecutionTarget {
    const transfer: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => ({ operations: await Promise.all(operations.map(async operation => {
      let bytesTransferred = 0;
      for (const file of operation.files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory", verbatimSymlinks: true,
          filter: source => !(file.exclude ?? []).some(excluded => {
            const relative = path.relative(file.sourcePath, source).split(path.sep).join("/");
            return relative === excluded || relative.startsWith(`${excluded}/`);
          }) });
        if (arriving && file.targetPath.endsWith(".pcws")) await fs.writeFile(file.targetPath, arriving(await fs.readFile(file.targetPath)));
        if (file.kind === "file") bytesTransferred += (await fs.stat(file.targetPath)).size;
      }
      return { operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred };
    })) });
    const runner: CommandManagedRuntimeRunner = { syncIn: transfer, syncOut: transfer, execute: async input => {
      const receipt = { pid: process.pid, startedAt: new Date().toISOString(), signal: null, timedOut: false };
      let args = input.args ?? [];
      if (diskFull && args.some(arg => arg.endsWith("/archive.cjs"))) return { ...receipt, exitCode: 1, stdout: "", stderr: DISK_FULL };
      if (args[2]?.endsWith("/archive.cjs") && args[4]?.includes("/workspace-snapshots/")) {
        captures.push(args.slice(5));
        if (args[6] || compressCheckpoint) args = [...args.slice(0, 6), String(compressUpTo ?? args[6] ?? 32 * 1024 ** 3), String(compressFrom ?? args[7])];
      }
      try {
        const { stdout, stderr } = await exec(input.command, args, { cwd: input.cwd ?? remoteCwd, timeout: input.timeoutMs,
          env: { PATH: process.env.PATH, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env }, maxBuffer: 4 * 1024 * 1024 });
        const [, , helper, , staging] = args, captured = stdout.includes('"layout":"captured"');
        if (!damaging || !captured || !helper?.endsWith("archive.cjs")) return { ...receipt, stdout, stderr, exitCode: 0 };
        const archivePath = path.join(staging!, "captured", "workspace.pcws");
        const bytes = damaging(await fs.readFile(archivePath));
        await fs.rm(archivePath);
        await fs.writeFile(archivePath, bytes);
        const changed = { ...JSON.parse(stdout), byteSize: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex"),
          manifestDigest: createHash("sha256").update(bytes.subarray(10, 10 + bytes.readUInt32BE(6))).digest("hex") };
        await fs.writeFile(path.join(staging!, "captured", "receipt.json"), JSON.stringify(changed));
        return { ...receipt, stdout: JSON.stringify(changed), stderr, exitCode: 0 };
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
      const save = async (options: { assertOwned?: () => Promise<void>; boundary?: string } = {}) => {
        const saved = await saveRemoteWorkspace({ db, storage, workspace: prepared.workspace, runId, lease: prepared.lease,
          target, assertOwned: options.assertOwned ?? (async () => undefined), ...(options.boundary ? { boundary: options.boundary } : {}) });
        if (options.boundary) return snapshot(saved.snapshotId);
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        // The sandbox is gone: from here on every reader has only the save.
        await setAuthority(workspace.id, { location: null });
        await exec("chmod", ["-R", "u+w", remoteCwd]);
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
  const cleanUp = (at = new Date(), store = storage) =>
    remoteWorkspaceSnapshotRetentionService(db, { storage: store, mode: "on", excludedCompanyIds, now: () => at }).tick();

  const load = async (workspaceId: string, snapshotId: string) => {
    const archivePath = path.join(directory, `${randomUUID()}.pcws`);
    await loadWorkspaceSnapshotArchive({ storage, targetPath: archivePath, bypassCache: true,
      reference: (await getWorkspaceSnapshot(db, { companyId: ids.company, workspaceId, snapshotId }))! });
    return archivePath;
  };

  it("restores the same folder from a compressed and an ordinary save, and every reader gives the same answer", async () => {
    const first = await nextRun(), { root, save } = await first.prepare();
    await work(root);
    const written = (await tree(root)).filter(row => !row.startsWith(".git/")), state = await gitState(root);
    compression("on");
    // Not the save at the end of the run, so the first format although the switch is on.
    const ordinary = await save({ boundary: "ordinary" });
    // Without its record of the unchanged tree, the sandbox captures the same folder again.
    await fs.rm(path.join(root, ".paperclip-runtime", "workspace-capture-cache"), { recursive: true, force: true });
    const compressed = await save();
    // Only the save at the end of the run was told that it may compress, up to 32 GiB and from 64 MiB.
    expect(captures.map(told => told.slice(1))).toEqual([[], [], [String(32 * 1024 ** 3), String(64 * 1024 ** 2)]]);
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
    compression("off");
    const second = await (await nextRun(first.workspaceId)).prepare();
    expect(await tree(second.root)).toEqual(restored[0]);
    expect(await gitState(second.root)).toEqual(state);
    expect(await second.save()).toMatchObject({ format: PLAIN, status: "committed", manifestDigest: ordinary.manifestDigest });
    expect(await answers()).toEqual(fromCompressed);
  }, 120_000);

  it.each(["off", undefined] as const)("writes the first format, byte for byte, when the switch is %s", async value => {
    compression(value);
    const first = await nextRun(), { root, save } = await first.prepare();
    await work(root);
    // The capture that no option reaches, of the same folder.
    const archivePath = path.join(directory, `${randomUUID()}.pcws`);
    await workspaceArchive({ kind: "capture", cwd: root, archivePath });
    const saved = await save();
    expect(saved).toMatchObject({ format: PLAIN, status: "committed" });
    expect((await fs.readFile(await load(first.workspaceId, saved.id))).equals(await fs.readFile(archivePath))).toBe(true);
    // No capture was told anything beside its time budget.
    expect(captures.map(told => told.length)).toEqual([1, 1]);
  }, 120_000);

  it("keeps the first save of a workspace, before its first turn, in the first format", async () => {
    compression("on");
    const first = await nextRun(), { root, save } = await first.prepare();
    await fs.writeFile(path.join(root, "notes.txt"), "written in the first turn\n".repeat(2000));
    await save();
    const saves = await db.select({ format: executionWorkspaceSnapshots.format, operation: workspaceOperations.metadata })
      .from(executionWorkspaceSnapshots)
      .innerJoin(workspaceOperations, eq(workspaceOperations.id, executionWorkspaceSnapshots.sourceOperationId))
      .where(eq(executionWorkspaceSnapshots.executionWorkspaceId, first.workspaceId)).orderBy(executionWorkspaceSnapshots.generation);
    expect(saves.map(row => [row.operation?.boundary, row.format])).toEqual([["initial", PLAIN], ["final", COMPRESSED]]);
  }, 120_000);

  it.each([["compressed", "on", "off", COMPRESSED], ["first-format", "off", "on", PLAIN]] as const)(
    "takes the %s archive that an earlier try of the same save left in the sandbox as it is", async (_, earlier, later, format) => {
      compression(earlier);
      const first = await nextRun(), { root, save } = await first.prepare();
      await work(root);
      const uploads = () => s3.snapshot().requests.filter(request => request.method === "PUT").length;
      const initial = uploads();
      // Stopped after the capture, before anything is sent.
      let checks = 0;
      await expect(save({ assertOwned: async () => { if (++checks === 2) throw new Error("server stopped"); } })).rejects.toThrow("server stopped");
      expect(uploads()).toBe(initial);
      const left = await fs.readdir(path.join(root, ".paperclip-runtime", "workspace-snapshots"), { recursive: true });
      expect(left.filter(name => name.endsWith("captured/workspace.pcws"))).toHaveLength(1);
      compression(later);
      const saved = await save();
      expect(saved).toMatchObject({ format, status: "committed" });
      expect((await inspectWorkspaceArchiveFile(await load(first.workspaceId, saved.id))).format).toBe(format);
      expect((await download("code.txt")).toString()).toBe("unstaged\n".repeat(400));
    }, 120_000);

  it("saves the server's own copy in the first format when the sandbox's disk is full", async () => {
    compression("on");
    const first = await nextRun(), { root, save } = await first.prepare();
    await work(root);
    const before = await save({ boundary: "ordinary" });
    await fs.writeFile(path.join(root, "notes.txt"), "written before the disk was full\n".repeat(2000));
    diskFull = true;
    const saved = await save();
    expect(saved).toMatchObject({ format: PLAIN, status: "committed", parentSnapshotId: before.id });
    expect((await download("notes.txt")).toString()).toBe("written before the disk was full\n".repeat(2000));
  }, 120_000);

  // 32 GiB of files would take hours. The limit travels to the sandbox in the capture's command, so the stand-in
  // reads a smaller one there: the size of this very folder, and one byte less.
  it("saves a folder past the largest size or below the smallest in the first format, counting its size as the upload does", async () => {
    const expanded = async (workspaceId: string, id: string) => (await inspectWorkspaceArchiveFile(await load(workspaceId, id))).expandedBytes;
    const { workspaceId, saved: measured } = await saveNext(null, "first!\n", true);
    const size = await expanded(workspaceId, measured.id);
    // Each note is as long as the last, so the folder keeps the size.
    compressUpTo = size;
    const { saved: atTheLimit } = await saveNext(workspaceId, "second\n", true);
    expect(atTheLimit.format).toBe(COMPRESSED);
    expect(await expanded(workspaceId, atTheLimit.id)).toBe(size);
    compressUpTo = size - 1;
    const { saved: past } = await saveNext(workspaceId, "third!\n", true);
    expect(past).toMatchObject({ format: PLAIN, status: "committed", byteSize: expect.any(Number), parentSnapshotId: atTheLimit.id });
    expect((await inspectWorkspaceArchiveFile(await load(workspaceId, past.id))).byteSize).toBe(size);
    expect((await download("notes.txt")).toString()).toBe("third!\n".repeat(2000));
    compressUpTo = null; compressFrom = size;
    expect((await saveNext(workspaceId, "fourth\n", true)).saved.format).toBe(COMPRESSED);
    compressFrom = size + 1;
    expect((await saveNext(workspaceId, "fifth!\n", true)).saved.format).toBe(PLAIN);
    // What the server itself sends is the limit of the upload.
    expect(captures.filter(told => told.length > 1).map(told => told[1])).toEqual(Array(5).fill(String(32 * 1024 ** 3)));
  }, 120_000);

  it("saves a folder of 64 MiB and more compressed, and a smaller one in the first format, with the sizes that ship", async () => {
    compressFrom = null;
    const { workspaceId, saved: small } = await saveNext(null, "small\n", true);
    expect(small.format).toBe(PLAIN);
    const run = await nextRun(workspaceId), { root, save } = await run.prepare();
    await fs.writeFile(path.join(root, "large.log"), Buffer.alloc(64 * 1024 ** 2, "a line of a large log\n"));
    const large = await save();
    expect(large).toMatchObject({ format: COMPRESSED, status: "committed", parentSnapshotId: small.id });
    expect((await inspectWorkspaceArchiveFile(await load(workspaceId, large.id))).expandedBytes).toBeGreaterThan(64 * 1024 ** 2);
    const next = await (await nextRun(workspaceId)).prepare();
    expect((await fs.readFile(path.join(next.root, "large.log"))).equals(Buffer.alloc(64 * 1024 ** 2, "a line of a large log\n"))).toBe(true);
  }, 120_000);

  it("does not start with any other value of the switch", () => {
    // The start of every server and controller reads this configuration first.
    for (const invalid of ["", "  ", "yes", "ON"]) {
      vi.stubEnv(SWITCH, invalid);
      expect(() => loadConfig(null)).toThrow(`${SWITCH} must be on or off`);
    }
    for (const valid of ["on", " off ", undefined]) {
      vi.stubEnv(SWITCH, valid);
      expect(() => loadConfig(null)).not.toThrow();
    }
  });

  it("restores files around the size limits, read-only folders and links the same from both formats", async () => {
    const mebibyte = 1024 * 1024, first = await nextRun(), { root, save } = await first.prepare();
    // In the archive's order: a file one byte too large to share a read, eight that share one of exactly 8 MiB, and more.
    await fs.writeFile(path.join(root, "above.bin"), randomBytes(mebibyte + 1));
    await fs.mkdir(path.join(root, "full"));
    for (let index = 0; index < 8; index++) await fs.writeFile(path.join(root, "full", String(index)), randomBytes(mebibyte));
    await fs.writeFile(path.join(root, "nothing"), "");
    await fs.mkdir(path.join(root, "sealed/inner"), { recursive: true });
    await fs.writeFile(path.join(root, "sealed/inner/note.txt"), "read only\n".repeat(100), { mode: 0o444 });
    await fs.writeFile(path.join(root, "sealed/nothing"), "", { mode: 0o400 });
    await fs.symlink("../full/7", path.join(root, "sealed/link"));
    await fs.symlink("sealed/inner", path.join(root, "to-folder"));
    await fs.writeFile(path.join(root, "text-above.log"), "x".repeat(mebibyte + 1));
    await fs.writeFile(path.join(root, "text-exact.log"), "x".repeat(mebibyte), { mode: 0o750 });
    await fs.chmod(path.join(root, "sealed/inner"), 0o555); await fs.chmod(path.join(root, "sealed"), 0o500);
    const written = await tree(root);
    const restored = async (saved: { id: string; manifestDigest: string | null }) => {
      const targetDir = path.join(directory, randomUUID());
      await restoreRemoteWorkspaceArchive({ archivePath: await load(first.workspaceId, saved.id), targetDir, expectedManifestDigest: saved.manifestDigest! });
      return tree(targetDir);
    };

    compression("on");
    const compressed = await save();
    expect(compressed.format).toBe(COMPRESSED);
    const { stored } = openCompressed(await fs.readFile(await load(first.workspaceId, compressed.id)));
    expect(Object.fromEntries(stored.map(file => [file.path, file.deflated]))).toMatchObject({ "above.bin": false, "full/0": false, "full/7": false,
      nothing: false, "sealed/inner/note.txt": true, "text-above.log": true, "text-exact.log": true });
    expect(await restored(compressed)).toEqual(written);

    // Each new sandbox restores the save before it: first the compressed one, then the ordinary one.
    compression("off");
    const second = await (await nextRun(first.workspaceId)).prepare();
    expect(await tree(second.root)).toEqual(written);
    const ordinary = await second.save();
    expect(ordinary).toMatchObject({ format: PLAIN, manifestDigest: compressed.manifestDigest });
    expect(await restored(ordinary)).toEqual(written);
    const third = await (await nextRun(first.workspaceId)).prepare();
    expect(await tree(third.root)).toEqual(written);
  }, 120_000);

  it.each([["small", "code.txt"], ["large", "large.log"]])("refuses a %s file damaged on its way to a new sandbox, leaves nothing there, and restores the save in the next one", async (_, name) => {
    compression("on");
    const first = await nextRun(), { root, save } = await first.prepare();
    await work(root);
    const saved = await save(), targetDir = path.join(directory, randomUUID());
    await restoreRemoteWorkspaceArchive({ archivePath: await load(first.workspaceId, saved.id), targetDir, expectedManifestDigest: saved.manifestDigest! });

    // The files behind the damaged one in the archive are already written when the restore gets to it.
    arriving = archive => openCompressed(archive).withBody(name, body => { body[body.length >> 1]! ^= 0xff; return body; });
    const refused = await nextRun(first.workspaceId);
    await expect(refused.prepare()).rejects.toThrow(/stage=extract .*archive=(?:file_hash_mismatch|file_size_exceeded)(?: |$)/);
    expect(await fs.readdir(path.join(refused.remoteCwd, ".paperclip-workspaces"))).toEqual([".paperclip-runtime"]);
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, refused.runId));
    await setAuthority(first.workspaceId, { writerRunId: null, dirty: false, location: null });

    arriving = null;
    const next = await (await nextRun(first.workspaceId)).prepare();
    expect(await tree(next.root)).toEqual(await tree(targetDir));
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
    compression("on");
    const compressed = await save();
    expect(compressed.format).toBe(COMPRESSED);
    expect(compressed.byteSize! > size).toBe(grows);
    expect(await atTheLimits(compressed.id)).toEqual(["opens", "too_large", "opens", "workspace_unavailable"]);
  }, 120_000);

  const saveNext = async (workspaceId: string | null, note: string, compressed: boolean) => {
    const run = await nextRun(workspaceId), { root, save } = await run.prepare();
    await fs.writeFile(path.join(root, "notes.txt"), note.repeat(2000));
    compression(compressed ? "on" : "off");
    return { workspaceId: run.workspaceId, saved: await save() };
  };
  const cleanUpWhenDue = async (id: string) => {
    const due = await snapshot(id);
    expect(due).toMatchObject({ status: "superseded", deleteAfter: expect.any(Date) });
    await cleanUp(due.deleteAfter!);
  };
  const isStored = async (saved: { objectKey: string | null }) => (await storage.headObject(ids.company, saved.objectKey!)).exists;
  const state = async (saved: Awaited<ReturnType<typeof snapshot>>) => [(await snapshot(saved.id)).status, await isStored(saved)];
  const canReplace = async (id: string) => {
    try {
      const rows = await db.transaction(tx => tx.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots)
        .where(eq(executionWorkspaceSnapshots.id, id)).for("update", { noWait: true }));
      expect(rows).toHaveLength(1);
      return true;
    } catch (error) {
      if (postgresErrorCode(error) !== "55P03") throw error;
      return false;
    }
  };
  // Read the actual object even if a previous preparation populated the archive cache.
  const expectFirstNote = async (workspaceId: string, id: string) => {
    const older = await snapshot(id);
    expect(await isStored(older)).toBe(true);
    const targetDir = path.join(directory, randomUUID());
    await restoreRemoteWorkspaceArchive({ archivePath: await load(workspaceId, id), targetDir, expectedManifestDigest: older.manifestDigest! });
    expect(await fs.readFile(path.join(targetDir, "notes.txt"), "utf8")).toBe("first\n".repeat(2000));
  };
  const expectKept = async (id: string) => {
    const kept = await snapshot(id);
    expect(kept).toMatchObject({ status: "committed", deleteAfter: null });
    expect(kept.metadata?.retentionPin).toBeUndefined();
    expect(await isStored(kept)).toBe(true);
  };

  /** The cleanup runs with a temporary folder of its own, and must leave nothing in it. */
  const cleanUpInOwnFolder = async (work: () => Promise<unknown>) => {
    const temporary = await fs.mkdtemp(path.join(directory, "cleanup-"));
    vi.stubEnv("TMPDIR", temporary);
    try { await work(); expect(await fs.readdir(temporary)).toEqual([]); } finally { vi.stubEnv("TMPDIR", undefined); }
  };

  it("deletes a replaced save once the compressed save that replaced it restores, and a compressed save like any other", async () => {
    const { workspaceId, saved: ordinary } = await saveNext(null, "first\n", false);
    // A read-only folder, as Go's module cache has them, is restored with its mode and must still be removable.
    const run = await nextRun(workspaceId), { root, save } = await run.prepare();
    await fs.mkdir(path.join(root, "cache/module"), { recursive: true });
    await fs.writeFile(path.join(root, "cache/module/code.txt"), "read only\n".repeat(100), { mode: 0o444 });
    await fs.chmod(path.join(root, "cache/module"), 0o555);
    await fs.writeFile(path.join(root, "notes.txt"), "second\n".repeat(2000));
    compression("on");
    const compressed = await save();
    expect(ordinary.format).toBe(PLAIN);
    expect(compressed).toMatchObject({ format: COMPRESSED, parentSnapshotId: ordinary.id });
    // Whether the workspace's next save could replace the compressed one at each moment that the cleanup reads it: yes
    // while it is restored, no while its bytes are checked again. Two saves are due, this one and the workspace's first,
    // empty one. Each is checked when it is claimed and when it is deleted, and one restore serves both.
    const replaceable: boolean[] = [];
    beforeGet = async key => { if (key === compressed.objectKey) replaceable.push(await canReplace(compressed.id)); };
    await cleanUpInOwnFolder(() => cleanUpWhenDue(ordinary.id));
    beforeGet = undefined;
    expect(replaceable).toEqual([true, false, false, false, false]);
    expect([await state(ordinary), await state(compressed)]).toEqual([["deleted", false], ["committed", true]]);
    expect((await download("notes.txt")).toString()).toBe("second\n".repeat(2000));

    // Replaced by another compressed save, and that one by an ordinary save.
    let replaced = compressed;
    for (const [note, format] of [["third\n", COMPRESSED], ["fourth\n", PLAIN]] as const) {
      const { saved: latest } = await saveNext(workspaceId, note, format === COMPRESSED);
      expect(latest).toMatchObject({ format, parentSnapshotId: replaced.id });
      await cleanUpInOwnFolder(() => cleanUpWhenDue(replaced.id));
      expect([await state(replaced), await state(latest)]).toEqual([["deleted", false], ["committed", true]]);
      replaced = latest;
    }
    expect((await download("notes.txt")).toString()).toBe("fourth\n".repeat(2000));
  }, 120_000);

  it("keeps the last readable save when the captured path fits but cold extraction has too long a prefix", async () => {
    const { workspaceId, saved: older } = await saveNext(null, "first\n", false);
    const { root, save } = await (await nextRun(workspaceId)).prepare();
    // Leave room for the captured name but not .restoring-XXXXXX/.workspace-restore-XXXXXX.
    // No individual component is too long. A restore with a short staging path succeeds.
    const length = (process.platform === "darwin" ? 1024 : 4096) - 16;
    let parent = root;
    while (length - Buffer.byteLength(parent) > 240) parent = path.join(parent, "d".repeat(199));
    await fs.mkdir(parent, { recursive: true });
    await fs.writeFile(path.join(parent, "x".repeat(length - Buffer.byteLength(parent) - 1)), "deep\n".repeat(2000));
    compression("on");
    const replacement = await save();
    expect(replacement).toMatchObject({ format: COMPRESSED, parentSnapshotId: older.id });
    await restoreRemoteWorkspaceArchive({ archivePath: await load(workspaceId, replacement.id),
      targetDir: path.join(directory, "short"), expectedManifestDigest: replacement.manifestDigest! });
    const cold = await nextRun(workspaceId);
    await expect(cold.prepare()).rejects.toThrow(/stage=extract .*code=ENAMETOOLONG/);
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, cold.runId));
    await cleanUpInOwnFolder(() => cleanUpWhenDue(older.id));
    await expectKept(older.id);
    await expectFirstNote(workspaceId, older.id);
  }, 120_000);

  /** The requests about these saves that reach the store during `work`, such as "HEAD older". The test's own uploads don't count. */
  const asked = async (saves: Record<string, { id: string }>, work: () => Promise<unknown>) => {
    const from = s3.snapshot().requests.length;
    await work();
    return s3.snapshot().requests.slice(from).filter(request => request.method !== "PUT").flatMap(({ method, path }) =>
      Object.keys(saves).filter(name => path.includes(saves[name]!.id)).map(name => `${path.includes("prefix=") ? "LIST" : method} ${name}`));
  };
  // The minutes at which the cleanup may try again after each refusal: 15 minutes, 1, 4, 16 and 64 hours apart.
  const TRIES = [0, 15, 75, 315, 1275, 5115];
  const eachTry = (...requests: string[]) => Object.fromEntries(TRIES.map(minutes => [minutes, requests]));
  /** Scan at each of those minutes, a minute before each, and over months. Returns what each scan asked, if anything. */
  const scan = async (from: number, saves: Record<string, { id: string }>, tick: (at: Date) => Promise<unknown> = cleanUp) => {
    const requests: Record<number, string[]> = {};
    for (const minutes of [...TRIES.flatMap(minute => minute ? [minute - 1, minute] : [0]), ...[7, 30, 90, 180].map(days => days * 1440)]) {
      const seen = await asked(saves, () => tick(new Date(from + minutes * 60_000)));
      if (seen.length) requests[minutes] = seen;
    }
    return requests;
  };
  const later = (from: number) => from + 181 * 86400_000;
  const retire = async (workspaceId: string, snapshotId: string) => {
    const actorId = randomUUID();
    await db.insert(authUsers).values({ id: actorId, name: "Owner", email: `${actorId}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ principalType: "user", principalId: actorId, companyId: ids.company, membershipRole: "owner" });
    await retireWorkspaceSnapshot(db, { companyId: ids.company, workspaceId, snapshotId, actorId });
  };
  /** A save that is due and the one that replaced it, alone in their workspace. */
  const replaced = async (compressed: { older: boolean; latest: boolean }) => {
    const { workspaceId, saved: older } = await saveNext(null, "first\n", compressed.older);
    await cleanUpWhenDue(older.parentSnapshotId!);
    const { saved: latest } = await saveNext(workspaceId, "second\n", compressed.latest);
    await cleanUp();
    return { workspaceId, older, latest, due: (await snapshot(older.id)).deleteAfter!.getTime() };
  };

  it("deletes a compressed save that its owner retires, without a replacement that restores", async () => {
    const { workspaceId, saved: retired } = await saveNext(null, "first\n", true);
    const { saved: latest } = await saveNext(workspaceId, "second\n", false);
    expect(retired.format).toBe(COMPRESSED);
    await storage.deleteObject(ids.company, latest.objectKey!);
    await cleanUpWhenDue(retired.id);
    await expectKept(retired.id);

    await retire(workspaceId, retired.id);
    await cleanUp();
    expect(await state(retired)).toEqual(["superseded", true]);
    await cleanUpWhenDue(retired.id);
    expect(await state(retired)).toEqual(["deleted", false]);
  }, 120_000);

  // Pause the restore's HTTP response until the next save has actually committed. Its own
  // preparation and upload also read the store, so observe only the cleanup's requests.
  it.each([
    ["uses the newest save when a publication overtakes the restore", 1, "due"],
    ["defers the deletion when two publications overtake successive restores", 2, "due"],
    ["gives a committed save its seven days after two publications overtook successive restores", 2, "committed"],
    ["keeps the later deadline of a superseded save after two publications overtook successive restores", 2, "held"],
  ] as const)("%s", async (_, publications, standing) => {
    const { workspaceId, saved: older } = await saveNext(null, "first\n", false);
    await cleanUpWhenDue(older.parentSnapshotId!);
    const chain = [(await saveNext(workspaceId, "second\n", true)).saved];
    // Clear the current save's upload deadline before the race. Otherwise the page can
    // include that row too, and revisit it after publication has superseded it.
    await cleanUp();
    // The earlier refusal must be at least 15 minutes behind the race, not in its future.
    if (standing === "committed") await db.update(executionWorkspaceSnapshots)
      .set({ deleteAfter: new Date(Date.now() - 15 * 60_000) }).where(eq(executionWorkspaceSnapshots.id, older.id));
    const due = (await snapshot(older.id)).deleteAfter!;
    // An earlier pass leaves a save that is not due in one of two ways. Without a scratch folder no replacement restores,
    // and the older save returns to committed. If a run still needs the save, the pass notes its deadline and holds it.
    if (standing === "committed") {
      vi.stubEnv("TMPDIR", path.join(directory, "missing"));
      try { await cleanUp(due); } finally { vi.stubEnv("TMPDIR", undefined); }
      await expectKept(older.id);
    }
    if (standing === "held") {
      const setRun = (status: string) => db.update(heartbeatRuns).set({ status }).where(eq(heartbeatRuns.id, older.sourceRunId!));
      await setRun("scheduled_retry");
      await cleanUp(due);
      await setRun("succeeded");
    }
    const before = await snapshot(older.id);
    expect(before).toMatchObject(standing === "due" ? { status: "superseded", deleteAfter: due }
      : standing === "committed" ? { status: "committed", deleteAfter: null }
        : { status: "superseded", deleteAfter: null, metadata: { retentionDueAt: due.toISOString() } });
    const reads: Array<[number, boolean]> = [];
    const observe = async (key: string) => {
      const index = chain.findIndex(save => save.objectKey === key);
      if (index < 0) return;
      const replaceable = await canReplace(chain[index]!.id);
      reads.push([index, replaceable]);
      if (chain.length > publications) return;
      expect(replaceable).toBe(true);
      beforeGet = undefined;
      const { saved } = await saveNext(workspaceId, `new ${chain.length}\n`, true);
      expect(saved).toMatchObject({ format: COMPRESSED, status: "committed", parentSnapshotId: chain.at(-1)!.id });
      chain.push(saved);
      beforeGet = observe;
    };
    beforeGet = observe;
    let now = standing === "due" ? due : new Date();
    const service = remoteWorkspaceSnapshotRetentionService(db, { mode: "on", storage, excludedCompanyIds, now: () => now });
    const result = await service.tick();
    beforeGet = undefined;
    expect(chain).toHaveLength(publications + 1);
    if (publications === 1) {
      expect(result).toMatchObject({ checked: 1, deleted: 1, failed: 0 });
      expect(await state(older)).toEqual(["deleted", false]);
    } else {
      expect(result).toMatchObject({ checked: 1, deleted: 0, failed: 1, truncated: false });
      // Only a save that was due gets the retry time. Any other keeps what it had.
      expect(await snapshot(older.id)).toEqual({ ...before, lastError: "snapshot_cleanup_failed",
        deleteAfter: standing === "due" ? new Date(due.getTime() + 15 * 60_000) : null });
      await expectFirstNote(workspaceId, older.id);
    }
    expect(reads).toEqual(publications === 1
      ? [[0, true], [1, true], [1, false], [1, false]]
      : [[0, true], [1, true]]);
    for (const save of chain.slice(0, -1)) expect(await state(save)).toEqual(["superseded", true]);
    expect(await state(chain.at(-1)!)).toEqual(["committed", true]);
    expect((await download("notes.txt")).toString()).toBe(`new ${publications}\n`.repeat(2000));
    if (standing === "due") return;

    // The failure asks for no pass of its own. The next one finds a replacement that restores, but the save is not due yet.
    now = new Date(now.getTime() + 15 * 60_000);
    expect(await service.nextDeadlineAt()).toBeGreaterThan(now.getTime());
    await service.tick();
    expect(await snapshot(older.id)).toMatchObject({ status: "superseded", lastError: null,
      deleteAfter: standing === "held" ? due : new Date(now.getTime() + 7 * 86400_000) });
    await expectFirstNote(workspaceId, older.id);
    await cleanUpWhenDue(older.id);
    expect(await state(older)).toEqual(["deleted", false]);
  }, 120_000);

  it.each(["superseded", "delete_requested"])("keeps the %s save if the replacement disappears on the locked read after restore", async status => {
    const { workspaceId, saved: older } = await saveNext(null, "first\n", false);
    await cleanUpWhenDue(older.parentSnapshotId!);
    const { saved: replacement } = await saveNext(workspaceId, "second\n", true);
    const replaceable: boolean[] = [];
    beforeGet = async key => {
      if (key !== replacement.objectKey) return;
      replaceable.push(await canReplace(replacement.id));
      if (!replaceable.at(-1) && (await snapshot(older.id)).status === status) await storage.deleteObject(ids.company, key);
    };
    await cleanUpInOwnFolder(() => cleanUpWhenDue(older.id));
    expect(replaceable).toEqual(status === "superseded" ? [true, false] : [true, false, false]);
    expect(await isStored(replacement)).toBe(false);
    await expectKept(older.id);
    await expectFirstNote(workspaceId, older.id);
  }, 120_000);

  // Each list and each file is one that the restore refuses. Some pass every check that does not restore.
  it.each([
    ["a damaged file", COMPRESSED, /remote_workspace_archive_file_(hash_mismatch|size_exceeded)/],
    ["a line break behind the list", COMPRESSED, /remote_workspace_archive_manifest_mismatch/],
    ["a name that is too long for the disk", COMPRESSED, /ENAMETOOLONG/],
    ["a line break behind the list", PLAIN, /remote_workspace_archive_manifest_mismatch/],
  ] as const)("keeps the last readable save when its replacement has %s (%s)", async (fault, format, refusal) => {
    const { workspaceId, saved: older } = await saveNext(null, "first\n", format === PLAIN);
    await cleanUpWhenDue(older.parentSnapshotId!);
    expect(older.format).toBe(format === PLAIN ? COMPRESSED : PLAIN);
    damaging = archive => {
      if (fault === "a damaged file") return openCompressed(archive).withBody("notes.txt", body => { body[body.length >> 1]! ^= 0xff; return body; });
      const end = 10 + archive.readUInt32BE(6), head = Buffer.from(archive.subarray(0, 10)), behind = Buffer.from(archive.subarray(end));
      const list = JSON.parse(archive.subarray(10, end).toString()) as { entries: Array<{ path: string; size: number }> };
      const notes = list.entries.find(entry => entry.path === "notes.txt")!;
      if (fault === "a name that is too long for the disk") notes.path = "n".repeat(300);
      // The restore hashes the list as it writes it itself, so a line break behind it gives another digest.
      const written = Buffer.from(JSON.stringify(list) + (fault === "a line break behind the list" ? "\n" : ""));
      head.writeUInt32BE(written.length, 6);
      return Buffer.concat([head, written, behind]);
    };
    const { saved: replacement } = await saveNext(workspaceId, "second\n", format === COMPRESSED);
    expect(replacement).toMatchObject({ status: "committed", format, parentSnapshotId: older.id });
    await expect(restoreRemoteWorkspaceArchive({ archivePath: await load(workspaceId, replacement.id), targetDir: path.join(directory, randomUUID()),
      expectedManifestDigest: replacement.manifestDigest! })).rejects.toThrow(refusal);
    // Explicit scans, not timed wakes. The second refusal holds for an hour, past the local cache.
    let reads = 0, now = (await snapshot(older.id)).deleteAfter!;
    beforeGet = async key => { if (key === replacement.objectKey) reads++; };
    const service = remoteWorkspaceSnapshotRetentionService(db, { mode: "on", storage, excludedCompanyIds, now: () => now });
    for (const [minutes, expected] of [[0, 1], [14, 1], [1, 2], [15, 2], [44, 2], [1, 3]] as const) {
      now = new Date(now.getTime() + minutes * 60_000);
      await cleanUpInOwnFolder(() => service.tick());
      await expectKept(older.id);
      expect(reads).toBe(expected);
    }
    await expectFirstNote(workspaceId, older.id);
  }, 120_000);

  // Keep the sandbox: even if a checkpoint is bad, it can still publish a good final save.
  async function damagedCheckpoint() {
    const { workspaceId, saved: older } = await saveNext(null, "first\n", false);
    await cleanUpWhenDue(older.parentSnapshotId!);
    const { root, save } = await (await nextRun(workspaceId)).prepare();
    await fs.writeFile(path.join(root, "notes.txt"), "second\n".repeat(2000));
    compression("on");
    compressCheckpoint = true;
    damaging = archive => openCompressed(archive).withBody("notes.txt", () => deflateRawSync("broken\n".repeat(2000)));
    const bad = await save({ boundary: "checkpoint" });
    compressCheckpoint = false; damaging = null;
    expect(bad.format).toBe(COMPRESSED);
    await cleanUp();
    const due = (await snapshot(older.id)).deleteAfter!.getTime();
    return { workspaceId, older, bad, root, save, due };
  }

  it("stops after six refused restores across workers, then asks for neither save, warns once and releases both under a good descendant", async () => {
    const { workspaceId, older, bad, root, save, due } = await damagedCheckpoint();
    const before = await snapshot(bad.id);
    const warnings: unknown[] = [];
    // Observe Pino's serialized lines, without replacing the logger or its destination.
    const logs = channel("tracing:pino_asJson:end");
    const collect = (event: unknown) => {
      const line = JSON.parse((event as { result: string }).result);
      if (line.snapshotId === bad.id && line.code === "snapshot_restore_exhausted") warnings.push(line);
    };
    logs.subscribe(collect);
    try {
      // No scan in between, and none after the sixth refusal, asks for either save.
      expect(await scan(due, { older, bad }, async at => { await cleanUp(at); expect(await snapshot(older.id)).toMatchObject({ status: "committed", deleteAfter: null }); }))
        .toEqual(eachTry("HEAD older", "HEAD bad", "GET bad"));
    } finally { logs.unsubscribe(collect); }
    expect(warnings).toEqual([expect.objectContaining({ level: 40, errorCode: "remote_workspace_archive_file_hash_mismatch" })]);
    const after = await snapshot(bad.id);
    expect(after).toEqual({ ...before, metadata: expect.objectContaining(before.metadata!) });
    await expectFirstNote(workspaceId, older.id);

    await fs.writeFile(path.join(root, "notes.txt"), "third\n".repeat(2000));
    const latest = await save();
    expect(latest).toMatchObject({ format: COMPRESSED, parentSnapshotId: bad.id });
    await cleanUp(new Date(later(due)));
    await cleanUpWhenDue(older.id);
    expect([await state(older), await state(bad), await state(latest)]).toEqual([["deleted", false], ["deleted", false], ["committed", true]]);
    expect((await download("notes.txt")).toString()).toBe("third\n".repeat(2000));
  }, 120_000);

  it("uses the recovered scratch folder only when another restore is due and checks the bytes under lock", async () => {
    const { workspaceId, saved: older } = await saveNext(null, "first\n", false);
    await cleanUpWhenDue(older.parentSnapshotId!);
    const { saved: replacement } = await saveNext(workspaceId, "second\n", true);
    await cleanUp();
    const before = await snapshot(replacement.id);
    const due = (await snapshot(older.id)).deleteAfter!.getTime();
    vi.stubEnv("TMPDIR", path.join(directory, "missing"));
    try {
      await cleanUp(new Date(due));
      await cleanUp(new Date(due + 15 * 60_000));
    } finally { vi.stubEnv("TMPDIR", undefined); }
    await expectKept(older.id);
    const reads: boolean[] = [];
    beforeGet = async key => { if (key === replacement.objectKey) reads.push(await canReplace(replacement.id)); };
    await cleanUp(new Date(due + 74 * 60_000));
    expect(reads).toEqual([]);
    await expectKept(older.id);
    await cleanUp(new Date(due + 75 * 60_000));
    expect(reads).toEqual([true, false]);
    await cleanUpWhenDue(older.id);
    expect(reads).toEqual([true, false, true, false, false]);
    expect(await state(older)).toEqual(["deleted", false]);
    // The deletion ends the count of the earlier refusals.
    expect(await snapshot(replacement.id)).toEqual(before);
  }, 120_000);

  it("does not charge a store outage or a stopped worker against the six refusals", async () => {
    const { older, bad, due } = await damagedCheckpoint();
    await cleanUp(new Date(due));
    const retry = new Date(due + 15 * 60_000);
    let disconnected = 0;
    beforeGet = async key => {
      if (key === bad.objectKey) { disconnected++; s3.server.closeAllConnections(); }
    };
    await cleanUp(retry);
    expect(disconnected).toBeGreaterThan(0);
    await expectKept(older.id);
    const stop = new AbortController();
    beforeGet = async key => { if (key === bad.objectKey) stop.abort(); };
    const worker = remoteWorkspaceSnapshotRetentionService(db, { storage, mode: "on", excludedCompanyIds, now: () => retry });
    await expect(worker.tick(stop.signal)).rejects.toMatchObject({ name: "AbortError" });

    // A fresh worker can try immediately. All five retries remain, and no more.
    const reads: number[] = [];
    for (const minutes of [15, 75, 315, 1275, 5115, 90 * 1440]) {
      beforeGet = async key => { if (key === bad.objectKey) reads.push(minutes); };
      await cleanUp(new Date(due + minutes * 60_000));
      await expectKept(older.id);
    }
    expect(reads).toEqual([15, 75, 315, 1275, 5115]);
  }, 120_000);

  it.each([["a compressed save behind an ordinary one", true], ["an ordinary save behind a compressed one", false]])("asks only six times for the missing file of %s", async (_, compressed) => {
    const { workspaceId, older, latest, due } = await replaced({ older: compressed, latest: !compressed });
    await storage.deleteObject(ids.company, older.objectKey!);
    expect(await scan(due, { older, latest })).toEqual(eachTry("HEAD older"));
    expect(await snapshot(older.id)).toMatchObject({ status: "committed", deleteAfter: null, lastError: null });
    expect((await download("notes.txt")).toString()).toBe("second\n".repeat(2000));
    if (!compressed) return;
    // The owner's decision gives it six new tries, and no more.
    await retire(workspaceId, older.id);
    expect(await scan(later(due), { older, latest })).toEqual(eachTry("HEAD older"));
    expect((await snapshot(older.id)).status).toBe("committed");
  }, 120_000);

  it("does not download a replacement again that was damaged between its restore and the check under lock", async () => {
    const { workspaceId, older, latest, due } = await replaced({ older: false, latest: true });
    beforeGet = async key => {
      if (key !== latest.objectKey || await canReplace(latest.id)) return;
      await storage.putFile({ companyId: ids.company, namespace: "workspace-snapshots", objectKey: key, originalFilename: null,
        contentType: "application/octet-stream", body: randomBytes(latest.byteSize!) });
    };
    // One worker, which keeps the answer of a restore for 15 minutes.
    let now = new Date(due);
    const worker = remoteWorkspaceSnapshotRetentionService(db, { mode: "on", storage, excludedCompanyIds, now: () => now });
    const refused = ["HEAD older", "HEAD latest", "GET latest"];
    expect(await scan(due, { older, latest }, at => { now = at; return worker.tick(); })).toEqual({ ...eachTry(...refused), 0: [...refused, ...refused] });
    await expectKept(older.id);
    await expectFirstNote(workspaceId, older.id);
  }, 120_000);

  it("asks for nothing while a run that can be recovered still needs the replaced save", async () => {
    const { older, latest, due } = await replaced({ older: false, latest: true });
    // The run that wrote the newer save is a retry of the one that wrote the older save, and the task is open.
    await db.update(heartbeatRuns).set({ retryOfRunId: older.sourceRunId }).where(eq(heartbeatRuns.id, latest.sourceRunId!));
    expect(await scan(due, { older, latest })).toEqual({});
    expect(await snapshot(older.id)).toMatchObject({ status: "superseded", deleteAfter: null,
      metadata: { retentionPin: { kind: "run", runId: older.sourceRunId }, retentionDueAt: new Date(due).toISOString() } });
    await db.update(issues).set({ status: "done" }).where(eq(issues.id, ids.issue));
    await cleanUp(new Date(later(due)));
    expect([await state(older), await state(latest)]).toEqual([["deleted", false], ["committed", true]]);
  }, 120_000);

  it("stops after six refused deletions, keeps the save, and deletes it once its owner retires it", async () => {
    const { workspaceId, older, latest, due } = await replaced({ older: true, latest: false });
    // An outage is no refusal: a deletion that fails in one is tried again every 15 minutes, and none of the six is used up.
    refuseDelete = 503;
    for (let minutes = 0; minutes < 7 * 15; minutes += 15) {
      await cleanUp(new Date(due + minutes * 60_000));
      expect(await snapshot(older.id)).toMatchObject({ status: "delete_requested", deleteAfter: new Date(due + (minutes + 15) * 60_000) });
    }
    refuseDelete = 403;
    const checked = ["HEAD older", "HEAD latest", "GET latest"];
    expect(await scan(due + 7 * 15 * 60_000, { older, latest }))
      .toEqual(eachTry(...checked, ...checked, ...checked, "LIST older", "LIST older", "DELETE older"));
    await expectKept(older.id);
    await expectFirstNote(workspaceId, older.id);

    refuseDelete = undefined;
    await retire(workspaceId, older.id);
    await cleanUp(new Date(later(due)));
    await cleanUpWhenDue(older.id);
    expect([await state(older), await state(latest)]).toEqual([["deleted", false], ["committed", true]]);
  }, 120_000);

  it("does not charge a store outage against the save that should go, or against its replacement under lock", async () => {
    const { older, latest, due } = await replaced({ older: true, latest: true });
    const unreachable = createStorageService(createS3StorageProvider({ bucket: "maintenance-test", region: "us-east-1", endpoint: "http://127.0.0.1:1", forcePathStyle: true }));
    for (let scans = 0; scans < 7; scans++) await cleanUp(new Date(due), unreachable);
    await expectKept(older.id);
    for (let scans = 0; scans < 7; scans++) {
      beforeGet = async key => { if (key === latest.objectKey && !await canReplace(latest.id)) s3.server.closeAllConnections(); };
      await cleanUp(new Date(due));
      await expectKept(older.id);
    }
    // With the store back, the next worker does not have to wait for anything.
    beforeGet = undefined;
    await cleanUp(new Date(due));
    expect(await state(older)).toEqual(["superseded", true]);
    await cleanUpWhenDue(older.id);
    expect([await state(older), await state(latest)]).toEqual([["deleted", false], ["committed", true]]);
  }, 120_000);

  it("counts both first refusals in flight but does not give two workers the last restore", async () => {
    const { older, bad, due } = await damagedCheckpoint();
    const reads: number[] = [];
    // At the first GET there is no refusal yet. Let another worker finish before its response arrives.
    // The second refusal means a full hour's wait. Race again at the very last GET.
    for (const minutes of [0, 15, 60, 300, 1260, 5100, 90 * 1440]) {
      const at = new Date(due + minutes * 60_000);
      beforeGet = async key => {
        if (key !== bad.objectKey) return;
        reads.push(minutes);
        if (reads.length === 1 || reads.length === 6) {
          expect(await canReplace(bad.id)).toBe(true);
          await cleanUp(at);
        }
      };
      await cleanUp(at);
    }
    expect(reads).toEqual([0, 0, 60, 300, 1260, 5100]);
    await expectKept(older.id);
  }, 120_000);

  it("refuses a compressed save that expands past 32 GiB at the upload, stores nothing, and stores one of exactly 32 GiB", async () => {
    const limit = 32 * 1024 ** 3;
    const { workspaceId, saved: older } = await saveNext(null, "first\n", false);
    const run = await nextRun(workspaceId), { root, save } = await run.prepare();
    await fs.writeFile(path.join(root, "notes.txt"), "second\n".repeat(2000));
    compression("on");
    damaging = archive => listedAs(archive, "notes.txt", limit + 1);
    const uploads = () => s3.snapshot().requests.filter(request => request.method === "PUT").length;
    const initial = uploads();
    await expect(save()).rejects.toThrow(/^remote_workspace_snapshot_expanded_too_large$/);
    expect(uploads()).toBe(initial);
    const [refused] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.parentSnapshotId, older.id));
    expect(refused).toMatchObject({ status: "pending", objectKey: null, key: null });
    expect(refused!.metadata?.uploads).toBeUndefined();
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
    expect(readRemoteWorkspaceAuthority(workspace!.metadata)!.snapshotId).toBe(older.id);
    await expectFirstNote(workspaceId, older.id);

    // The limit itself is allowed.
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.runId));
    await setAuthority(workspaceId, { writerRunId: null, dirty: false, location: null });
    damaging = archive => listedAs(archive, "notes.txt", limit);
    const { saved } = await saveNext(workspaceId, "third\n", true);
    expect(saved).toMatchObject({ status: "committed", format: COMPRESSED, parentSnapshotId: older.id });
    expect((await inspectWorkspaceArchiveFile(await load(workspaceId, saved.id))).expandedBytes).toBe(limit);
  }, 120_000);

  it.each([["small", "first\n"], ["large", "first line of a large file\n".repeat(40)]])("refuses a %s compressed file that is shorter than its listed size", async (_, note) => {
    const { workspaceId, saved } = await saveNext(null, note, true);
    const whole = await fs.readFile(await load(workspaceId, saved.id)), end = 10 + whole.readUInt32BE(6);
    const archive = listedAs(whole, "notes.txt", end + Number(whole.readBigUInt64BE(end)) + 1);
    const archivePath = path.join(directory, `${randomUUID()}.pcws`), targetDir = path.join(directory, randomUUID());
    await fs.writeFile(archivePath, archive);
    await expect(restoreRemoteWorkspaceArchive({ archivePath, targetDir,
      expectedManifestDigest: createHash("sha256").update(archive.subarray(10, 10 + archive.readUInt32BE(6))).digest("hex") }))
      .rejects.toThrow(/^remote_workspace_archive_file_hash_mismatch$/);
    await expect(fs.lstat(targetDir)).rejects.toMatchObject({ code: "ENOENT" });
  }, 120_000);

  it("refuses to restore a compressed save that would leave less than 5% of the disk free, and writes nothing", async () => {
    const { workspaceId, saved } = await saveNext(null, "first\n", true);
    // Halfway between the two margins on this disk: more than 256 MiB would stay free, and less than 5% of the disk.
    const disk = await fs.statfs(directory), free = disk.bavail * disk.bsize;
    const share = disk.blocks * disk.bsize / 20, floor = 256 * 1024 * 1024;
    expect(share, "5% of the test's disk is more than 256 MiB").toBeGreaterThan(floor);
    expect(free, "more than 5% of the test's disk is free").toBeGreaterThan(share);
    // The restore gets the archive directly: on a large disk, this size is past what an upload stores.
    const archive = listedAs(await fs.readFile(await load(workspaceId, saved.id)), "notes.txt", Math.floor(free - (share + floor) / 2));
    const archivePath = path.join(directory, `${randomUUID()}.pcws`);
    await fs.writeFile(archivePath, archive);
    // A folder that takes no new entry gives the same answer, not its own: nothing is written before the refusal.
    const locked = await fs.mkdtemp(path.join(directory, "locked-"));
    await fs.chmod(locked, 0o555);
    await expect(restoreRemoteWorkspaceArchive({ archivePath, targetDir: path.join(locked, "files"),
      expectedManifestDigest: createHash("sha256").update(archive.subarray(10, 10 + archive.readUInt32BE(6))).digest("hex") }))
      .rejects.toThrow(/^remote_workspace_archive_no_room_to_expand$/);
    await fs.chmod(locked, 0o755);
    expect(await fs.readdir(locked)).toEqual([]);
  }, 120_000);

  it("finishes a compressed save whose upload was stored before the server stopped", async () => {
    compression("on");
    const first = await nextRun(), { root, save } = await first.prepare();
    await work(root);
    let checks = 0;
    const uploads = () => s3.snapshot().requests.filter(request => request.method === "PUT").length;
    const initial = uploads();
    await expect(save({ assertOwned: async () => { if (++checks === 3) throw new Error("server stopped"); } })).rejects.toThrow("server stopped");
    expect(uploads()).toBe(initial + 1);
    expect(await save()).toMatchObject({ status: "committed", format: COMPRESSED });
    expect(uploads()).toBe(initial + 1);
    expect((await download("large.log")).toString()).toContain("line 89999 of a large log\n");
  }, 120_000);

  it("refuses a bad file by name, hands nothing over, and still opens the others", async () => {
    compression("on");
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
    for (const [index, [what, name, change, reasons]] of cases.entries()) {
      // The store and the encryption are sound: the sandbox itself sent a bad file.
      const archivePath = path.join(directory, `${randomUUID()}.pcws`);
      await fs.writeFile(archivePath, name === null ? change(bytes) : archive.withBody(name, change));
      const [operation] = await db.insert(workspaceOperations).values({ companyId: ids.company, executionWorkspaceId: first.workspaceId, heartbeatRunId: first.runId,
        issueId: ids.issue, phase: "remote_workspace_snapshot", status: "succeeded", finishedAt: new Date() }).returning();
      const reserved = await beginWorkspaceSnapshot(db, { ...scope, operationId: operation!.id, runId: first.runId, parentSnapshotId: good.id,
        generation: good.generation + 1 + index, epoch: good.epoch });
      await uploadWorkspaceSnapshot({ db, storage, ...scope, snapshotId: reserved.id, archivePath, manifestDigest: good.manifestDigest! });
      await db.update(executionWorkspaceSnapshots).set({ status: "committed" }).where(eq(executionWorkspaceSnapshots.id, reserved.id));
      await setAuthority(first.workspaceId, { snapshotId: reserved.id, writerRunId: null, dirty: false, location: null });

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
    }
  }, 180_000);
});
