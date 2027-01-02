// test-budget:allow-standalone-db: a save's record of its Git checks lives in the real snapshot ledger, across restores.
import { execFile } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { deflateSync } from "node:zlib";
import { and, desc, eq, sql } from "drizzle-orm";
import { afterAll, aroundEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeRegisteredClients, companies, createDb, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots, heartbeatRuns, issues, workspaceOperations } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createMaintenanceS3Boundary } from "../__tests__/helpers/maintenance/s3-boundary.js";
import { withMaintenanceProvider } from "../__tests__/helpers/maintenance/server-harness.js";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageService } from "../storage/types.js";
import { remoteWorkspaceArchiveScript, workspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";

const exec = promisify(execFile);
const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-C", cwd, ...args], { maxBuffer: 64 * 1024 * 1024, env: {
  PATH: process.env.PATH, HOME: cwd, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull, GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture",
  GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid" } })).stdout.trim();
const EVERYTHING = { repositories: 1, histories: 1, packs: 1 }, NOTHING = { repositories: 1, histories: 0, packs: 0 };

describe.skipIf(process.platform === "win32")("the Git checks of a save", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, directory: string, storage: StorageService;
  let ids: { company: string; agent: string; issue: string; environment: string };
  /** What every sandbox of the test finds first in its PATH, and what happens to an archive after its capture's checks. */
  let bin: string, afterCapture: ((archivePath: string) => Promise<Record<string, unknown>>) | null;

  aroundEach(async run => {
    const s3 = createMaintenanceS3Boundary({ workspaceSnapshots: true });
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
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "git-check-")));
    database = await startEmbeddedPostgresTestDatabase("git-check-");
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
    bin = await fs.mkdtemp(path.join(directory, "bin-")); afterCapture = null;
    await db.insert(companies).values({ id: ids.company, name: "TEST Git checks", issuePrefix: `G${ids.company.slice(0, 7)}` });
    await db.insert(agents).values({ id: ids.agent, companyId: ids.company, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: ids.environment, name: `sandbox-${ids.environment}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Saved work", status: "in_progress", assigneeAgentId: ids.agent });
  });

  /** A sandbox stand-in: the shipped scripts run as real processes in a folder of their own. */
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
        const { stdout, stderr } = await exec(input.command === "node" ? process.execPath : input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd,
          timeout: input.timeoutMs, env: { PATH: `${bin}:${process.env.PATH}`, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env }, maxBuffer: 4 * 1024 * 1024 });
        if (!afterCapture || !stdout.includes('"layout":"captured"')) return { ...receipt, stdout, stderr, exitCode: 0 };
        const changed = { ...JSON.parse(stdout), ...await afterCapture(path.join(input.args![4]!, "captured", "workspace.pcws")) };
        return { ...receipt, stdout: JSON.stringify(changed), stderr, exitCode: 0 };
      } catch (error) {
        const { code, stdout, stderr } = error as { code?: number; stdout?: string; stderr?: string };
        return { ...receipt, exitCode: typeof code === "number" ? code : 1, stdout: stdout ?? "", stderr: stderr ?? "" };
      }
    } };
    return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: lease.provider, leaseId: lease.id,
      sandboxId: lease.providerLeaseId!, timeoutMs: 120_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
  }

  const snapshot = async (id: string) => (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, id)))[0]!;
  const setRecord = async (snapshotId: string, record: Record<string, unknown> | null) => {
    const { gitCheck: _, ...metadata } = (await snapshot(snapshotId)).metadata ?? {};
    await db.update(executionWorkspaceSnapshots).set({ metadata: record ? { ...metadata, gitCheck: record } : metadata }).where(eq(executionWorkspaceSnapshots.id, snapshotId));
  };
  const record = async (snapshotId: string) => (await snapshot(snapshotId)).metadata?.gitCheck as { schema: string; states: string[]; packs: string[]; snapshotId: string };

  /** The next run on the workspace, in a new sandbox that got the folder back from the save. */
  async function nextRun(existingWorkspaceId: string | null = null) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: ids.company, agentId: ids.agent, nativeIssueId: ids.issue, runtimeMode: "native", status: "running" });
    const [row] = await db.insert(environmentLeases).values({ companyId: ids.company, environmentId: ids.environment, heartbeatRunId: runId,
      issueId: ids.issue, provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const remoteCwd = await fs.mkdtemp(path.join(directory, "sandbox-"));
    const lease = row as EnvironmentLease, target = sandbox(lease, remoteCwd);
    const workspace = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId, agentId: ids.agent,
      environmentId: ids.environment, projectId: null, projectWorkspaceId: null, existingWorkspaceId, source: { kind: "empty" } });
    const prepared = await prepareRemoteWorkspace({ db, storage, workspace, runId, lease, target });
    /** Saves the folder and tells how much of Git's checks ran. A boundary keeps the sandbox alive for the next save. */
    const save = async (options: { boundary?: string; assertOwned?: () => Promise<void> } = {}) => {
      const saved = await saveRemoteWorkspace({ db, storage, workspace: prepared.workspace, runId, lease: prepared.lease, target,
        assertOwned: options.assertOwned ?? (async () => undefined), ...(options.boundary ? { boundary: options.boundary } : {}) });
      const [operation] = await db.select().from(workspaceOperations).where(and(eq(workspaceOperations.heartbeatRunId, runId),
        eq(workspaceOperations.phase, "remote_workspace_snapshot"), sql`${workspaceOperations.metadata}->>'boundary' = ${options.boundary ?? "final"}`));
      if (!options.boundary) {
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        const [current] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id));
        await db.update(executionWorkspaces).set({ metadata: { ...current!.metadata, remoteWorkspace: {
          ...readRemoteWorkspaceAuthority(current!.metadata)!, location: null } } }).where(eq(executionWorkspaces.id, workspace.id));
        await fs.rm(remoteCwd, { recursive: true, force: true });
      }
      return { ...saved, checks: (operation!.metadata!.saveTiming as { gitCheckRuns?: unknown }).gitCheckRuns };
    };
    return { root: prepared.remoteRoot, workspaceId: workspace.id, save };
  }

  const commit = async (repository: string, text: string) => {
    await fs.writeFile(path.join(repository, "work.txt"), `${text}\n`.repeat(200));
    await git(repository, "add", "."); await git(repository, "commit", "--quiet", "-m", text);
  };
  /** Git may compare whole seconds only, so the file gets a time that is years away. */
  async function statusRewritesIndex(root: string, file: string) {
    await fs.utimes(path.join(root, file), 1_000_000_000, 1_000_000_000);
    await git(root, "status");
  }
  /** One pack, two loose commits after it, a branch and a tag. */
  async function repository(root: string) {
    await git(root, "init", "--quiet", "--initial-branch=main");
    for (const text of ["first", "second", "third"]) await commit(root, text);
    await git(root, "branch", "feature/one", "HEAD~1"); await git(root, "tag", "--annotate", "-m", "Released", "v1", "HEAD~2");
    await git(root, "-c", "pack.writeReverseIndex=true", "gc", "--quiet");
    await commit(root, "loose"); await commit(root, "newest");
  }
  const only = async (folder: string, ending: string) => path.join(folder, (await fs.readdir(folder)).find(name => name.endsWith(ending))!);
  const loosePath = (root: string, object: string) => path.join(root, ".git/objects", object.slice(0, 2), object.slice(2));
  /** The last bytes of an old file in the pack: no history check and no command reads them, only the pack check does. */
  async function oldFileInPack(root: string) {
    const pack = await only(path.join(root, ".git/objects/pack"), ".pack"), old = await git(root, "rev-parse", "HEAD~4:work.txt");
    const [, , , size, offset] = (await git(root, "verify-pack", "-v", pack)).split("\n").find(line => line.startsWith(old))!.split(/ +/u);
    return { pack, at: Number(offset) + Number(size) - 2 };
  }
  /** Changes one byte, and puts the file's old times back. */
  async function damage(file: string, at: (size: number) => number = size => size >> 1) {
    const { atime, mtime, mode } = await fs.stat(file), bytes = await fs.readFile(file);
    bytes[at(bytes.length)]! ^= 0xff;
    await fs.chmod(file, 0o600); await fs.writeFile(file, bytes); await fs.chmod(file, mode & 0o777); await fs.utimes(file, atime, mtime);
  }

  it("run again only for what changed since the parent save, across new sandboxes", async () => {
    const first = await nextRun();
    await repository(first.root);
    await fs.mkdir(path.join(first.root, "library")); await repository(path.join(first.root, "library"));
    const saved = await first.save();
    expect(saved.checks).toEqual({ repositories: 2, histories: 2, packs: 2 });
    expect(await record(saved.snapshotId)).toMatchObject({ schema: "paperclip.workspace-git-check.v1", snapshotId: saved.snapshotId,
      states: [expect.any(String), expect.any(String)], packs: [expect.any(String), expect.any(String)] });

    // A rebuilt sandbox: other times and file numbers. `git status` writes them into the index, and a file changes.
    const second = await nextRun(first.workspaceId), index = path.join(second.root, ".git/index"), before = await fs.readFile(index);
    await statusRewritesIndex(second.root, "work.txt");
    expect((await fs.readFile(index)).equals(before)).toBe(false);
    await fs.writeFile(path.join(second.root, "notes.txt"), "not in Git\n");
    const changedFile = await second.save();
    expect(changedFile.checks).toEqual({ repositories: 2, histories: 0, packs: 0 });
    expect((await record(changedFile.snapshotId)).states).toEqual((await record(saved.snapshotId)).states);

    // A new commit is connected; the known packs aren't hashed again. The other repository is left alone.
    const third = await nextRun(first.workspaceId);
    await commit(third.root, "new work");
    expect((await third.save({ boundary: "commit" })).checks).toEqual({ repositories: 2, histories: 1, packs: 0 });
    // Between two saves of the same sandbox: a new pack is hashed, and later nothing is left to do.
    await git(third.root, "repack", "--quiet", "-ad");
    expect((await third.save({ boundary: "repack" })).checks).toEqual({ repositories: 2, histories: 1, packs: 1 });
    await fs.appendFile(path.join(third.root, "notes.txt"), "more\n");
    expect((await third.save()).checks).toEqual({ repositories: 2, histories: 0, packs: 0 });

    const last = await nextRun(first.workspaceId);
    await git(last.root, "fsck", "--full", "--strict");
    expect(await git(last.root, "log", "--format=%s")).toBe("new work\nnewest\nloose\nthird\nsecond\nfirst");
    expect(await git(last.root, "status", "--porcelain")).toBe("M notes.txt");
  }, 120_000);

  it("are recorded once for a quiet workspace whose save has no record, and for no capture that wasn't published", async () => {
    const first = await nextRun();
    await repository(first.root);
    const saved = await first.save();
    await setRecord(saved.snapshotId, null);
    const { updatedAt } = await snapshot(saved.snapshotId);

    // Checked in full and unchanged: the parent save holds these very bytes, so it gets the record.
    const quiet = await nextRun(first.workspaceId);
    expect(await quiet.save()).toMatchObject({ snapshotId: saved.snapshotId, unchanged: true, checks: EVERYTHING });
    expect(await record(saved.snapshotId)).toMatchObject({ snapshotId: saved.snapshotId, states: [expect.any(String)] });
    expect((await snapshot(saved.snapshotId)).updatedAt).toEqual(updatedAt);
    const rebuilt = await nextRun(first.workspaceId);
    expect(await rebuilt.save({ boundary: "rebuilt" })).toMatchObject({ snapshotId: saved.snapshotId, unchanged: true, checks: NOTHING });

    // A capture that lost its run before publication leaves no record, on its own row or the parent's.
    const parent = await record(saved.snapshotId);
    await commit(rebuilt.root, "unpublished");
    let asked = 0;
    await expect(rebuilt.save({ boundary: "lost", assertOwned: async () => { if (++asked > 2) throw new Error("run_ended"); } })).rejects.toThrow("run_ended");
    const [lost] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.executionWorkspaceId, first.workspaceId))
      .orderBy(desc(executionWorkspaceSnapshots.generation)).limit(1);
    expect(lost!.parentSnapshotId).toBe(saved.snapshotId);
    expect(lost!.status).not.toBe("committed");
    expect(lost!.metadata ?? {}).not.toHaveProperty("gitCheck");
    expect(await record(saved.snapshotId)).toEqual(parent);

    // The import of a local folder reads it once and checks nothing, so it has nothing to record.
    const imported = path.join(directory, randomUUID());
    await fs.mkdir(imported); await repository(imported);
    const archive = (options: object) => workspaceArchive({ kind: "capture", cwd: imported, archivePath: path.join(directory, `${randomUUID()}.pcws`), ...options });
    expect(await archive({ singlePass: true })).not.toHaveProperty("gitCheck");
    expect(await archive({})).toHaveProperty("gitCheck");
  }, 120_000);

  it("all run for a record that doesn't fit: another check, workspace or Git, or a shortened list", async () => {
    const first = await nextRun();
    await repository(first.root);
    const saved = await first.save(), fits = await record(saved.snapshotId), next = await nextRun(first.workspaceId);
    const other = "0".repeat(64);
    let round = 0;
    const checks = async (changed: Record<string, unknown>) => {
      await fs.writeFile(path.join(next.root, "notes.txt"), `round ${++round}\n`);
      const [current] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, first.workspaceId));
      const parent = readRemoteWorkspaceAuthority(current!.metadata)!.snapshotId!;
      await setRecord(parent, { ...fits, snapshotId: parent, ...changed });
      return (await next.save({ boundary: `round-${round}` })).checks;
    };
    expect(await checks({})).toEqual(NOTHING);
    expect(await checks({ schema: "paperclip.workspace-git-check.v0" })).toEqual(EVERYTHING);
    expect(await checks({ snapshotId: saved.snapshotId })).toEqual(EVERYTHING); // The record of another save, or of another workspace's.
    expect(await checks({ states: [], packs: [other] })).toEqual(EVERYTHING);
    expect(await checks({ states: [other] })).toEqual({ repositories: 1, histories: 1, packs: 0 });
    expect(await checks({ states: [...fits.states, "not a digest"] })).toEqual(EVERYTHING);
    expect(await checks({ packs: Array.from({ length: 151 }, () => fits.packs[0]) })).toEqual(EVERYTHING);
    // A digest names content for one purpose: a known pack is no known repository.
    expect(await checks({ states: fits.packs, packs: fits.packs })).toEqual({ repositories: 1, histories: 1, packs: 0 });
    // The next sandbox image has another Git.
    const realGit = (await exec("which", ["git"])).stdout.trim();
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh\nfor arg in "$@"; do [ "$arg" = version ] && { echo "git version 99.0.0"; exit 0; }; done\nexec "${realGit}" "$@"\n`, { mode: 0o755 });
    expect(await checks({})).toEqual(EVERYTHING);
  }, 120_000);

  const damages: Array<[string, (root: string) => Promise<void>]> = [
    ["a damaged pack", async root => damage(await only(path.join(root, ".git/objects/pack"), ".pack"))],
    ["a damaged pack index", async root => damage(await only(path.join(root, ".git/objects/pack"), ".idx"))],
    ["a damaged checksum of a pack index, which the history check doesn't read", async root =>
      damage(await only(path.join(root, ".git/objects/pack"), ".idx"), size => size - 10)],
    ["a damaged reverse index", async root => damage(await only(path.join(root, ".git/objects/pack"), ".rev"))],
    ["a damaged loose object", async root => damage(loosePath(root, await git(root, "rev-parse", "HEAD:work.txt")))],
    ["a loose object with other, valid content", async root => {
      const file = loosePath(root, await git(root, "rev-parse", "HEAD:work.txt"));
      const { atime, mtime } = await fs.stat(file);
      await fs.rm(file); await fs.writeFile(file, deflateSync("blob 5\0other"), { mode: 0o444 }); await fs.utimes(file, atime, mtime);
    }],
    ["a loose commit with bytes behind its end, which only the history check reads", async root => {
      const file = loosePath(root, await git(root, "rev-parse", "HEAD~1")), { atime, mtime } = await fs.stat(file);
      await fs.chmod(file, 0o600); await fs.appendFile(file, "garbage"); await fs.utimes(file, atime, mtime);
    }],
    ["a missing object", async root => fs.rm(loosePath(root, await git(root, "rev-parse", "HEAD:work.txt")))],
    ["a missing object of an old commit", async root => {
      const file = await only(path.join(root, ".git/objects/pack"), ".pack");
      await fs.rm(file); await fs.rm(file.replace(/\.pack$/u, ".idx"));
    }],
    ["a ref to nothing", async root => {
      await fs.mkdir(path.join(root, ".git/refs/heads"), { recursive: true });
      await fs.writeFile(path.join(root, ".git/refs/heads/lost"), `${"1".repeat(40)}\n`);
    }],
    ["an index whose cached tree doesn't exist", async root => {
      // Every entry stays as it was, so `git ls-files --stage` answers the same.
      const file = path.join(root, ".git/index"), { atime, mtime } = await fs.stat(file), entries = await git(root, "ls-files", "--stage");
      const bytes = (await fs.readFile(file)).subarray(0, -20), tree = Buffer.from(await git(root, "rev-parse", "HEAD^{tree}"), "hex");
      expect(bytes.includes(tree)).toBe(true);
      bytes.fill(0x11, bytes.lastIndexOf(tree), bytes.lastIndexOf(tree) + 20);
      await fs.writeFile(file, Buffer.concat([bytes, createHash("sha1").update(bytes).digest()])); await fs.utimes(file, atime, mtime);
      expect(await git(root, "ls-files", "--stage")).toBe(entries);
    }],
    ["an index with a damaged time", async root => damage(path.join(root, ".git/index"), () => 13)],
  ];

  it("refuse every kind of damage with its old file times, in a restored folder and between two saves of the same one", async () => {
    const first = await nextRun();
    await repository(first.root);
    await first.save();
    const restored = await nextRun(first.workspaceId), gitDirectory = path.join(restored.root, ".git"), keep = path.join(directory, randomUUID());
    const current = async () => readRemoteWorkspaceAuthority((await db.select().from(executionWorkspaces)
      .where(eq(executionWorkspaces.id, first.workspaceId)))[0]!.metadata)!.snapshotId;
    const publishes = async (boundary: string) => {
      const before = await current(), outcome = await restored.save({ boundary }).then(result => result.checks, (error: Error) => error.message);
      return { outcome, published: await current() !== before };
    };
    await fs.cp(gitDirectory, keep, { recursive: true, preserveTimestamps: true });
    // First the parent save is the one that this sandbox was restored from, then one that it made itself.
    for (const parent of ["restored", "saved here"]) {
      const outcomes: Record<string, unknown> = {};
      for (const [name, breakIt] of damages) {
        await breakIt(restored.root);
        outcomes[name] = await publishes(`${parent}: ${name}`);
        await fs.rm(gitDirectory, { recursive: true });
        await fs.cp(keep, gitDirectory, { recursive: true, preserveTimestamps: true });
      }
      const refused = { outcome: expect.stringMatching(/^remote_workspace_/), published: false };
      expect(outcomes, parent).toEqual(Object.fromEntries(damages.map(([name]) => [name, refused])));
      // The intact folder is saved from the same sandbox, and nothing is checked again.
      await fs.writeFile(path.join(restored.root, "notes.txt"), `${parent}\n`);
      expect(await publishes(`${parent}: intact`)).toEqual({ outcome: NOTHING, published: true });
    }
  }, 120_000);

  it("refuse a folder whose saved archive was damaged after its checks", async () => {
    const first = await nextRun();
    await repository(first.root);
    const { pack, at } = await oldFileInPack(first.root);
    // The archive gets other bytes than the ones that were checked, with a matching list, and keeps the good record.
    afterCapture = async archivePath => {
      await damage(pack, () => at);
      await fs.rm(archivePath);
      return await workspaceArchive({ kind: "capture", cwd: first.root, archivePath, singlePass: true });
    };
    const saved = await first.save();
    afterCapture = null;
    expect(await record(saved.snapshotId)).toMatchObject({ states: [expect.any(String)], packs: [expect.any(String)] });

    const next = await nextRun(first.workspaceId);
    await fs.writeFile(path.join(next.root, "notes.txt"), "more work\n");
    await expect(next.save({ boundary: "damaged" })).rejects.toThrow(/^remote_workspace_/);
  }, 120_000);

  it("run beside the writing of the archive, which doesn't outlive a check that fails late", async () => {
    const root = path.join(directory, randomUUID()), scratch = path.join(directory, randomUUID()), helper = path.join(directory, `${randomUUID()}.cjs`);
    await fs.mkdir(root); await fs.mkdir(scratch); await repository(root);
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
    // A history check that ends only once the archive has bytes, and then with the given exit code. It gives up after a minute.
    const realGit = (await exec("which", ["git"])).stdout.trim();
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh
for arg in "$@"; do
  if [ "$arg" = fsck ]; then
    tries=0
    while [ ! -s "$ARCHIVE" ]; do tries=$((tries + 1)); [ "$tries" -gt 600 ] && exit 99; sleep 0.1; done
    [ "$CHECK_EXIT" = 0 ] || exit "$CHECK_EXIT"
  fi
done
exec "${realGit}" "$@"
`, { mode: 0o755 });
    const capture = async (checkExit: number) => {
      const archive = path.join(directory, `${randomUUID()}.pcws`);
      const outcome = await exec(process.execPath, [helper, "capture", root, archive], { env: { PATH: `${bin}:${process.env.PATH}`, HOME: root, TMPDIR: scratch,
        ARCHIVE: archive, CHECK_EXIT: String(checkExit) } }).then(({ stdout }) => JSON.parse(stdout).gitCheckRuns, (error: { stderr: string }) => error.stderr);
      return { outcome, archived: await fs.access(archive).then(() => true, () => false), scratch: await fs.readdir(scratch) };
    };
    expect(await capture(0)).toEqual({ outcome: EVERYTHING, archived: true, scratch: [] });
    expect(await capture(3)).toEqual({ outcome: "remote_workspace_archive_git_repository_unreadable: repo=.", archived: false, scratch: [] });
  }, 120_000);

  it("hold only for the bytes that the archive got, whenever the capture's copy changes", async () => {
    const root = path.join(directory, randomUUID()), scratch = path.join(directory, randomUUID()), helper = path.join(directory, `${randomUUID()}.cjs`);
    await fs.mkdir(root); await fs.mkdir(scratch); await repository(root);
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
    const { at } = await oldFileInPack(root);
    // Real Git, and beside it something that writes to the copy: right before the capture first reads it, until the archive
    // has it; the same, and once more after the pack check; or after the capture has recognized the copy as known.
    const realGit = (await exec("which", ["git"])).stdout.trim();
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh
copy=$(echo "$TMPDIR"/pc-workspace-capture-*/tree); pack=$(echo "$copy"/.git/objects/pack/*.pack)
write() { [ -w "$STATE/good" ]; closed=$?; chmod u+w "$pack"; cat "$1" > "$pack"; touch -r "$STATE/good" "$pack"; [ "$closed" = 0 ] || chmod u-w "$pack"; }
damage() { cp -p "$pack" "$STATE/good"; cp "$pack" "$STATE/bad"; chmod u+w "$STATE/bad"
  printf '\\377\\377' | dd of="$STATE/bad" bs=1 seek="$AT" conv=notrunc 2>/dev/null; write "$STATE/bad"; echo done > "$STATE/done"; }
until_there() { tries=0; while [ ! -s "$1" ]; do tries=$((tries + 1)); [ "$tries" -gt 600 ] && exit 99; sleep 0.1; done; }
case "$WHEN:$*" in
  "until archived:"*" version"|"twice:"*" version") damage ;;
  "until archived:"*" index-pack "*) until_there "$ARCHIVE"; write "$STATE/good" ;;
  "twice:"*" index-pack "*) until_there "$ARCHIVE"; write "$STATE/good"; "${realGit}" "$@"; code=$?; write "$STATE/bad"; exit "$code" ;;
  "once known:"*"-C $copy rev-parse"*"--git-path objects") damage ;;
esac
exec "${realGit}" "$@"
`, { mode: 0o755 });
    // The archive reads the copy beside all this, so it waits until the damage is written.
    const wait = path.join(directory, `${randomUUID()}.cjs`);
    await fs.writeFile(wait, `const fs = require("node:fs"), files = require("node:fs/promises"), open = files.open;
files.open = async (file, ...rest) => {
  for (let tries = 0; process.env.WHEN !== "never" && file === process.env.ARCHIVE && !fs.existsSync(process.env.STATE + "/done") && tries < 600; tries++) {
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  return open(file, ...rest);
};
require("node:module").syncBuiltinESMExports();
`);
    const capture = async (when: string, checked?: unknown) => {
      const archive = path.join(directory, `${randomUUID()}.pcws`), state = await fs.mkdtemp(path.join(directory, "state-"));
      const outcome = await exec(process.execPath, ["--require", wait, helper, "capture", root, archive, ...(checked ? ["0", "0", JSON.stringify(checked)] : [])], {
        env: { PATH: `${bin}:${process.env.PATH}`, HOME: root, TMPDIR: scratch, ARCHIVE: archive, STATE: state, WHEN: when, AT: String(at) },
      }).then(({ stdout }) => JSON.parse(stdout), (error: { stderr: string }) => error.stderr);
      return { outcome, archived: await fs.access(archive).then(() => true, () => false), scratch: await fs.readdir(scratch),
        wrote: await fs.access(path.join(state, "bad")).then(() => true, () => false) };
    };
    const { outcome: { gitCheck } } = await capture("never");
    expect(await capture("never", gitCheck)).toMatchObject({ outcome: { gitCheckRuns: NOTHING }, archived: true, wrote: false });
    const refused = { outcome: "remote_workspace_archive_changed: check=git_copy key=sha256", archived: false, scratch: [], wrote: true };
    expect(await capture("until archived")).toEqual(refused);
    expect(await capture("once known", gitCheck)).toEqual(refused);
    // The same bytes before and after the check don't tell which ones Git read. So nothing is called checked, and the next
    // save checks everything.
    const twice = await capture("twice");
    expect(twice).toMatchObject({ outcome: { gitCheckRuns: EVERYTHING }, archived: true, scratch: [], wrote: true });
    expect(twice.outcome).not.toHaveProperty("gitCheck");
  }, 120_000);

  it("save a healthy repository to which Git itself writes while it checks, each time and without a record", async () => {
    const first = await nextRun(), plain = path.join(first.root, "plain"), forms = ["sparse", "sparse with a staged file", "sparse and packed", "split"];
    await fs.mkdir(plain); await repository(plain);
    const answers = async (root: string) => Promise.all([["status", "--porcelain=v2"], ["ls-files", "--stage"], ["ls-files", "--stage", "--sparse"],
      ["config", "--get-regexp", "sparse"], ["show-ref", "--dereference"], ["log", "--stat", "--format=%H"]].map(command => git(root, ...command).catch((error: { code: number }) => `exit ${error.code}`)));
    const before: Record<string, string[]> = {};
    for (const form of forms) {
      const root = path.join(first.root, form);
      await fs.mkdir(root); await repository(root);
      for (const file of ["kept/a", "left/b", "left/deep/c"]) { await fs.mkdir(path.dirname(path.join(root, file)), { recursive: true }); await fs.writeFile(path.join(root, file), file); }
      await git(root, "add", "."); await git(root, "commit", "--quiet", "-m", "Folders");
      if (form.endsWith("packed")) await git(root, "gc", "--quiet");
      if (form !== "split") await git(root, "sparse-checkout", "set", "--cone", "--sparse-index", "kept");
      if (form.endsWith("staged file")) { await fs.writeFile(path.join(root, "kept/a"), "staged"); await git(root, "add", "kept/a"); }
      if (form === "split") await git(root, "update-index", "--split-index");
      before[form] = await answers(root);
      if (form !== "split") expect(before[form][2]).toMatch(/^040000 /mu);
    }
    const saved = await first.save(), all = { repositories: 1 + forms.length, histories: 1 + forms.length, packs: 1 + forms.length };
    expect(saved.checks).toEqual(all);
    const known = await record(saved.snapshotId);
    expect(known.states).toHaveLength(1);

    const second = await nextRun(first.workspaceId);
    for (const form of forms) expect(await answers(path.join(second.root, form)), form).toEqual(before[form]);
    for (const round of ["one", "two"]) {
      await fs.writeFile(path.join(second.root, "notes.txt"), `${round}\n`);
      const next = await second.save({ boundary: round });
      expect(next.checks).toMatchObject({ repositories: all.repositories, histories: forms.length });
      expect((await record(next.snapshotId)).states).toEqual(known.states);
    }
    for (const form of forms) await git(path.join(second.root, form), "fsck", "--full");
  }, 120_000);

  it("save the folder list that Git makes again from a sparse index, and refuse one that nobody can make", async () => {
    const root = path.join(directory, randomUUID()), helper = path.join(directory, `${randomUUID()}.cjs`);
    await fs.mkdir(root); await repository(root);
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
    for (const file of ["kept/a", "left/b"]) { await fs.mkdir(path.join(root, path.dirname(file))); await fs.writeFile(path.join(root, file), file); }
    await git(root, "add", "."); await git(root, "commit", "--quiet", "-m", "Folders");
    await git(root, "sparse-checkout", "set", "--cone", "--sparse-index", "kept");
    // The save program alone, as after a crash: the server's own look at the folder before a save has Git make the list, too.
    const lose = async (folder: string) => { const object = await git(root, "rev-parse", `HEAD:${folder}`); await fs.rm(loosePath(root, object)); return object; };
    const archive = path.join(directory, `${randomUUID()}.pcws`), restored = path.join(directory, randomUUID()), kept = await lose("kept");
    const { manifestDigest } = JSON.parse((await exec(process.execPath, [helper, "capture", root, archive])).stdout) as { manifestDigest: string };
    await expect(git(root, "cat-file", "-e", kept)).rejects.toThrow();
    await exec(process.execPath, [helper, "restore", archive, restored, manifestDigest]);
    expect(await git(restored, "cat-file", "-t", kept)).toBe("tree");
    expect(await git(restored, "show", "--stat", "--format=%s")).toContain("kept/a");

    // The index only says that the other folder is left out. What is in it, only the lost list said.
    await lose("left");
    await expect(exec(process.execPath, [helper, "capture", root, `${archive}.left`])).rejects.toMatchObject({ stderr: expect.stringMatching(/^remote_workspace_archive_git_[a-z_]+: repo=\.$/u) });
  }, 120_000);

  it("save a healthy repository with a sparse index that was fetched without its folder lists and then took newer work", async () => {
    const [source, root, restored] = Array.from({ length: 3 }, () => path.join(directory, randomUUID())) as [string, string, string];
    const helper = path.join(directory, `${randomUUID()}.cjs`), archive = path.join(directory, `${randomUUID()}.pcws`), address = "https://github.com/example/example.git";
    await fs.mkdir(source); await repository(source);
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
    const folders = async (text: string) => {
      for (const folder of ["kept", "left"]) { await fs.mkdir(path.join(source, folder), { recursive: true }); await fs.writeFile(path.join(source, folder, text), `${text} ${folder}`); }
      await git(source, "add", "."); await git(source, "commit", "--quiet", "-m", text);
    };
    await folders("old"); await git(source, "config", "uploadpack.allowFilter", "true"); await git(source, "config", "uploadpack.allowAnySHA1InWant", "true");
    await git(directory, "clone", "--quiet", "--filter=tree:1", "--sparse", `file://${source}`, root);
    await git(root, "sparse-checkout", "set", "--cone", "--sparse-index", "kept");
    await folders("new"); await git(root, "pull", "--quiet", "--ff-only");
    await git(root, "remote", "set-url", "origin", address);
    const answers = async (repo: string) => Promise.all([["status", "--porcelain=v2"], ["ls-files", "--stage", "--sparse"], ["log", "--format=%H %T"]]
      .map(command => git(repo, "-c", `url.file://${source}.insteadOf=${address}`, ...command)));

    // The save program alone, twice: Git makes a folder list from what was fetched, reports it as missing and then finds it.
    const { manifestDigest } = JSON.parse((await exec(process.execPath, [helper, "capture", root, archive])).stdout) as { manifestDigest: string };
    await exec(process.execPath, [helper, "restore", archive, restored, manifestDigest]);
    expect(await answers(restored)).toEqual(await answers(root));
    await exec(process.execPath, [helper, "capture", restored, `${archive}.again`]);
  }, 120_000);

  /** A clone that was fetched only in part, with a sparse index, a commit of its own and a file outside the chosen folders. */
  async function sparseClone(root: string, ...how: string[]) {
    const source = path.join(directory, randomUUID());
    await fs.mkdir(source); await repository(source);
    for (const file of ["kept/a", "left/b", "left/deep/c"]) { await fs.mkdir(path.dirname(path.join(source, file)), { recursive: true }); await fs.writeFile(path.join(source, file), file); }
    await git(source, "add", "."); await git(source, "commit", "--quiet", "-m", "Folders"); await git(source, "config", "uploadpack.allowFilter", "true");
    await git(directory, "clone", "--quiet", "--sparse", ...how, `file://${source}`, root);
    await git(root, "sparse-checkout", "set", "--cone", "--sparse-index", "kept");
    await fs.writeFile(path.join(root, "kept/own"), "own work"); await git(root, "add", "kept/own"); await git(root, "commit", "--quiet", "-m", "Own work");
    // A filtered clone fetches the old content of this file before the source is out of reach. No `git status` runs here that
    // could write the index: one that lists the file costs Git no folder list any more.
    await git(root, "show", "HEAD:left/b"); await fs.mkdir(path.join(root, "left")); await fs.writeFile(path.join(root, "left/b"), "left/b");
    await git(root, "remote", "set-url", "origin", "https://github.com/example/example.git");
  }

  it("save a clone that was fetched only in part, although Git gives its packs a new time at every look", async () => {
    const first = await nextRun(), ways = { shallow: "--depth=1", filtered: "--filter=blob:none" };
    const answers = async (root: string) => Promise.all([["status", "--porcelain=v2"], ["ls-files", "--stage"], ["ls-files", "--stage", "--sparse"],
      ["show-ref", "--dereference"], ["log", "--format=%H"]].map(command => git(root, "--no-optional-locks", ...command)));
    const before: Record<string, string[]> = {};
    for (const [name, how] of Object.entries(ways)) {
      const root = path.join(first.root, name);
      await sparseClone(root, how);
      const folder = path.join(root, ".git/objects/pack"), packs = (await fs.readdir(folder)).filter(file => file.endsWith(".pack")).map(file => path.join(folder, file));
      for (const pack of packs) await fs.utimes(pack, 1_000_000_000, 1_000_000_000);
      before[name] = await answers(root);
      expect(Math.max(...await Promise.all(packs.map(async pack => (await fs.stat(pack)).mtimeMs))), name).toBeGreaterThan(1_000_000_000_000);
    }
    await first.save();
    const second = await nextRun(first.workspaceId);
    for (const name of Object.keys(ways)) expect(await answers(path.join(second.root, name)), name).toEqual(before[name]);
    await fs.writeFile(path.join(second.root, "notes.txt"), "more\n");
    await second.save({ boundary: "again" });
  }, 120_000);

  it("don't hide a change that somebody makes to the objects of such a clone during the save", async () => {
    const root = path.join(directory, randomUUID()), helper = path.join(directory, `${randomUUID()}.cjs`), realGit = (await exec("which", ["git"])).stdout.trim();
    await sparseClone(root, "--depth=1");
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
    // The capture asks for the status three times: before the copy, after it, and once the archive is written.
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh
case "$*" in *"-C $ROOT status "*) echo asked >> "$STATE/asked"; [ "$(wc -l < "$STATE/asked")" != "$AT" ] || sh -c "$CHANGE" >/dev/null || exit 99 ;; esac
exec "${realGit}" "$@"
`, { mode: 0o755 });
    const object = loosePath(root, await git(root, "rev-parse", "HEAD:kept/own")), good = await fs.readFile(object);
    const capture = async (at: number, change: string) => {
      const state = await fs.mkdtemp(path.join(directory, "state-")), archive = path.join(state, "archive.pcws");
      return exec(process.execPath, [helper, "capture", root, archive], { env: { PATH: `${bin}:${process.env.PATH}`, HOME: root, TMPDIR: state,
        ROOT: root, STATE: state, AT: String(at), CHANGE: change, OBJECT: object } }).then(() => "saved", (error: { stderr: string }) => error.stderr);
    };
    const touched = "touch -d 2001-01-01 \"$OBJECT\"", moved = "cp -p \"$OBJECT\" \"$STATE/same\" && mv -f \"$STATE/same\" \"$OBJECT\"", added = `echo $AT | "${realGit}" -C "$ROOT" hash-object -w --stdin`;
    // Other bytes in the same file, with the same size and the old time.
    const overwritten = `cp -p "$OBJECT" "$STATE/old"; chmod u+w "$OBJECT"; printf '\\377' | dd of="$OBJECT" bs=1 seek=${good.length - 1} conv=notrunc 2>/dev/null; chmod u-w "$OBJECT"; touch -r "$STATE/old" "$OBJECT"`;
    for (const [at, check] of [[2, "git_copy"], [3, "git_recheck"]] as const) {
      const refused = `remote_workspace_archive_changed: check=${check} key=signature`;
      expect(await capture(at, touched), check).toBe("saved");
      // The same bytes in another file, as after a restored sandbox got its real disk.
      const number = (await fs.stat(object)).ino;
      expect(await capture(at, moved), check).toBe("saved");
      expect((await fs.stat(object)).ino).not.toBe(number);
      expect(await capture(at, added), check).toBe(refused);
      expect(await capture(at, overwritten), check).toBe(refused);
      expect((await fs.readFile(object)).equals(good)).toBe(false);
      await fs.chmod(object, 0o600); await fs.writeFile(object, good); await fs.chmod(object, 0o444);
    }
  }, 120_000);

  it("save a repository although another program writes its index anew during the save, but not if somebody stages a file", async () => {
    const source = path.join(directory, randomUUID()), helper = path.join(directory, `${randomUUID()}.cjs`), realGit = (await exec("which", ["git"])).stdout.trim();
    await fs.mkdir(source); await repository(source); await git(source, "config", "uploadpack.allowFilter", "true");
    await fs.writeFile(path.join(source, "looked-at"), "the same"); await git(source, "add", "."); await git(source, "commit", "--quiet", "-m", "One more");
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
    // As above: the second status comes after the copy, the third once the archive is written. The common folder is the last thing
    // that the capture asks for before it copies the index.
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh
case "$*" in *"-C $ROOT rev-parse "*"--git-common-dir") sh -c "$EARLY" >/dev/null || exit 99 ;; *"-C $ROOT status "*) echo asked >> "$STATE/asked"; [ "$(wc -l < "$STATE/asked")" != "$AT" ] || sh -c "$CHANGE" >/dev/null || exit 99 ;; esac
exec "${realGit}" "$@"
`, { mode: 0o755 });
    for (const how of ["--no-tags", "--filter=blob:none"]) {
      const root = path.join(directory, randomUUID()), index = path.join(root, ".git/index");
      await git(directory, "clone", "--quiet", how, `file://${source}`, root); await git(root, "remote", "set-url", "origin", "https://github.com/example/example.git");
      const capture = async (at: number, change: string, early = "true") => {
        const state = await fs.mkdtemp(path.join(directory, "state-"));
        // The index doesn't know this time yet. Whoever asks for the status without giving up the lock writes it down.
        await fs.utimes(path.join(root, "looked-at"), 1_000_000_000 + at, 1_000_000_000 + at);
        const before = await fs.readFile(index);
        const outcome = await exec(process.execPath, [helper, "capture", root, path.join(state, "archive.pcws")], { env: { PATH: `${bin}:${process.env.PATH}`, HOME: root, TMPDIR: state,
          ROOT: root, STATE: state, AT: String(at), CHANGE: change, EARLY: early } }).then(() => "saved", (error: { stderr: string }) => error.stderr);
        return { outcome, written: !(await fs.readFile(index)).equals(before) };
      };
      for (const [at, check] of [[2, "git_copy"], [3, "git_recheck"]] as const) {
        expect(await capture(at, `GIT_OPTIONAL_LOCKS=1 "${realGit}" -C "$ROOT" status`), `${how} ${check}`).toEqual({ outcome: "saved", written: true });
        expect(await capture(at, `echo $AT | "${realGit}" -C "$ROOT" update-index --add --cacheinfo "100644,$("${realGit}" -C "$ROOT" hash-object -w --stdin),staged-$AT"`), `${how} ${check}`)
          .toEqual({ outcome: `remote_workspace_archive_changed: check=${check} key=signature`, written: true });
        expect(await capture(at, `"${realGit}" -C "$ROOT" update-index --assume-unchanged looked-at`), `${how} ${check}`)
          .toEqual({ outcome: `remote_workspace_archive_changed: check=${check} key=signature`, written: true });
        await git(root, "update-index", "--no-assume-unchanged", "looked-at"); await git(root, "reset", "--quiet");
      }
      // Staged just before the index is copied, and taken back before the next look: the save would hold what was never to stay.
      expect(await capture(2, `"${realGit}" -C "$ROOT" reset --quiet`, `"${realGit}" -C "$ROOT" rm --quiet --cached looked-at`), how)
        .toEqual({ outcome: "remote_workspace_archive_changed: check=git_copy key=signature", written: true });
    }
  }, 120_000);

  it("save a repository that borrows objects with what only its index names, after Git has packed it", async () => {
    const first = await nextRun(), source = path.join(directory, randomUUID()), forms = ["a staged file", "a folder's staged removal", "a split index"];
    await fs.mkdir(source); await repository(source);
    for (const file of ["kept/a", "left/b", "left/deep/c"]) { await fs.mkdir(path.dirname(path.join(source, file)), { recursive: true }); await fs.writeFile(path.join(source, file), file); }
    await git(source, "add", "."); await git(source, "commit", "--quiet", "-m", "Folders");
    const answers = async (root: string) => Promise.all([["status", "--porcelain=v2"], ["ls-files", "--stage"], ["ls-files", "--stage", "--sparse"],
      ["diff", "--cached"], ["write-tree"], ["log", "--format=%H"]].map(command => git(root, ...command)));
    const before: Record<string, string[]> = {};
    for (const form of forms) {
      const root = path.join(first.root, form);
      await git(directory, "clone", "--quiet", "--shared", source, root);
      if (form === "a folder's staged removal") {
        // The index names the new list of `left`, which only Git's own store in this clone has.
        await git(root, "sparse-checkout", "set", "--cone", "--sparse-index", "kept");
        await git(root, "rm", "--quiet", "-r", "--cached", "--sparse", "left/deep"); await git(root, "sparse-checkout", "reapply");
      } else { await fs.writeFile(path.join(root, "kept/new"), "staged"); await git(root, "add", "kept/new"); }
      if (form === "a split index") await git(root, "update-index", "--split-index");
      await git(root, "gc", "--quiet");
      before[form] = await answers(root);
    }
    await first.save();
    await fs.rm(source, { recursive: true });
    const second = await nextRun(first.workspaceId);
    for (const form of forms) {
      const root = path.join(second.root, form);
      expect(await answers(root), form).toEqual(before[form]);
      await git(root, "commit", "--quiet", "-m", "Next"); await git(root, "fsck", "--full");
    }
    await second.save();

    // A staged file that got lost still refuses a save by its own name. The import of a local folder checks nothing and takes it.
    const lost = path.join(directory, randomUUID()), other = path.join(directory, randomUUID());
    await fs.mkdir(other); await repository(other); await git(directory, "clone", "--quiet", "--shared", other, lost);
    await fs.writeFile(path.join(lost, "new"), "staged"); await git(lost, "add", "new"); await fs.rm(loosePath(lost, await git(lost, "rev-parse", ":new")));
    const capture = (options: object) => workspaceArchive({ kind: "capture", cwd: lost, archivePath: path.join(directory, `${randomUUID()}.pcws`), ...options });
    await expect(capture({})).rejects.toThrow(/^remote_workspace_archive_git_object_missing: repo=\.$/u);
    expect(await capture({ singlePass: true })).toMatchObject({ entries: expect.any(Number) });
  }, 120_000);

  it("name the damaged repository, although the capture was reading another one when they failed", async () => {
    const root = path.join(directory, randomUUID()), scratch = path.join(directory, randomUUID()), helper = path.join(directory, `${randomUUID()}.cjs`);
    const first = path.join(root, "first"), second = path.join(root, "second"), failed = path.join(directory, randomUUID());
    await fs.mkdir(first, { recursive: true }); await fs.mkdir(second); await fs.mkdir(scratch); await repository(first); await repository(second);
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
    await fs.rm(loosePath(first, await git(first, "rev-parse", "HEAD:work.txt")));
    // The second one has a merge that only waits for its commit, which a save keeps.
    await git(second, "checkout", "--quiet", "-b", "other"); await fs.writeFile(path.join(second, "other.txt"), "other\n");
    await git(second, "add", "other.txt"); await git(second, "commit", "--quiet", "-m", "Other"); await git(second, "checkout", "--quiet", "main");
    await git(second, "merge", "--quiet", "--no-commit", "--no-ff", "other");
    // The capture looks at that merge while the check of the first repository fails.
    const realGit = (await exec("which", ["git"])).stdout.trim();
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh
until_there() { tries=0; while [ ! -s "$1" ]; do tries=$((tries + 1)); [ "$tries" -gt 600 ] && exit 99; sleep 0.1; done; }
case "$*" in
  *paperclip-save*" fsck "*) until_there "$FAILED.reading"; "${realGit}" "$@"; code=$?; echo "$code" > "$FAILED"; exit "$code" ;;
  *"/second rev-parse --verify "*) [ ! -s "$ARCHIVE" ] || { echo reading > "$FAILED.reading"; until_there "$FAILED"; sleep 1; } ;;
esac
exec "${realGit}" "$@"
`, { mode: 0o755 });
    const archive = path.join(directory, `${randomUUID()}.pcws`);
    await expect(exec(process.execPath, [helper, "capture", root, archive], { env: { PATH: `${bin}:${process.env.PATH}`, HOME: root, TMPDIR: scratch,
      ARCHIVE: archive, FAILED: failed } }))
      .rejects.toMatchObject({ stderr: "remote_workspace_archive_git_object_missing: repo=first" });
    expect(await fs.readFile(failed, "utf8")).toBe("2\n");
    expect(await fs.readdir(scratch)).toEqual([]);
    await expect(fs.access(archive)).rejects.toMatchObject({ code: "ENOENT" });
  }, 120_000);

  it("name the damaged repository, although the capture was looking at a healthy one's entry when they failed", async () => {
    const root = path.join(directory, randomUUID()), scratch = path.join(directory, randomUUID()), helper = path.join(directory, `${randomUUID()}.cjs`);
    const first = path.join(root, "first"), second = path.join(root, "second"), failed = path.join(directory, randomUUID());
    await fs.mkdir(first, { recursive: true }); await fs.mkdir(second); await fs.mkdir(scratch); await repository(first); await repository(second);
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
    // Only the pack check reads this checksum.
    await damage(await only(path.join(first, ".git/objects/pack"), ".idx"), size => size - 10);
    const realGit = (await exec("which", ["git"])).stdout.trim(), archive = path.join(directory, `${randomUUID()}.pcws`), slow = path.join(directory, `${randomUUID()}.cjs`);
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh
case "$*" in
  *"/tree/first index-pack "*) tries=0; while [ ! -s "$FAILED.reading" ]; do tries=$((tries + 1)); [ "$tries" -gt 600 ] && exit 99; sleep 0.1; done
    "${realGit}" "$@"; code=$?; echo "$code" >> "$FAILED"; exit "$code" ;;
esac
exec "${realGit}" "$@"
`, { mode: 0o755 });
    // The second look at the folder, once the archive is written, waits before the healthy repository until that check has failed.
    await fs.writeFile(slow, `const fs = require("node:fs"), files = require("node:fs/promises"), lstat = files.lstat;
files.lstat = async (file, ...rest) => {
  if (file === ${JSON.stringify(path.join(second, ".git"))} && fs.statSync(process.env.ARCHIVE, { throwIfNoEntry: false })?.size) {
    fs.writeFileSync(process.env.FAILED + ".reading", "reading\\n");
    for (let tries = 0; !fs.existsSync(process.env.FAILED) && tries < 600; tries++) await new Promise(resolve => setTimeout(resolve, 100));
    await new Promise(resolve => setTimeout(resolve, 1000));
  }
  return lstat(file, ...rest);
};
require("node:module").syncBuiltinESMExports();
`);
    await expect(exec(process.execPath, ["--require", slow, helper, "capture", root, archive], { env: { PATH: `${bin}:${process.env.PATH}`, HOME: root, TMPDIR: scratch,
      ARCHIVE: archive, FAILED: failed } })).rejects.toMatchObject({ stderr: "remote_workspace_archive_git_repository_unreadable: repo=first" });
    // Git failed on it, and once more when it was asked again.
    expect((await fs.readFile(failed, "utf8")).trim().split("\n")).toHaveLength(2);
    expect(await fs.readdir(scratch)).toEqual([]);
    await expect(fs.access(archive)).rejects.toMatchObject({ code: "ENOENT" });
  }, 120_000);

  it("know an index in every form that Git writes, and check one split over two files each time", async () => {
    const helper = path.join(directory, `${randomUUID()}.cjs`);
    await fs.writeFile(helper, remoteWorkspaceArchiveScript());
    const capture = async (root: string, checked?: { states: string[]; packs: string[] }) => {
      const archivePath = path.join(directory, `${randomUUID()}.pcws`);
      const { stdout } = await exec(process.execPath, [helper, "capture", root, archivePath, ...(checked ? ["0", "0", JSON.stringify(checked)] : [])]);
      return JSON.parse(stdout) as { gitCheckRuns: unknown; gitCheck: { states: string[]; packs: string[] } };
    };
    const forms: Array<[string, (root: string) => Promise<unknown>, typeof NOTHING]> = [
      ["version 2", async root => expect(((await fs.readFile(path.join(root, ".git/index"))).readUInt32BE(4))).toBe(2), NOTHING],
      ["version 3", async root => {
        await fs.writeFile(path.join(root, "planned.txt"), "planned\n"); await git(root, "add", "--intent-to-add", "planned.txt");
        expect(((await fs.readFile(path.join(root, ".git/index"))).readUInt32BE(4))).toBe(3);
      }, NOTHING],
      ["version 4", async root => git(root, "update-index", "--index-version", "4"), NOTHING],
      ["untracked files", async root => git(root, "update-index", "--force-untracked-cache"), NOTHING],
      ["offsets for several threads", async root => {
        await git(root, "config", "index.threads", "2"); await git(root, "update-index", "--force-write-index");
        const index = await fs.readFile(path.join(root, ".git/index"));
        expect([index.includes("IEOT"), index.includes("EOIE")]).toEqual([true, true]);
      }, NOTHING],
      ["version 4 with offsets", async root => {
        await git(root, "config", "index.threads", "2"); await git(root, "update-index", "--index-version", "4");
        expect((await fs.readFile(path.join(root, ".git/index"))).includes("IEOT")).toBe(true);
      }, NOTHING],
      ["split", async root => git(root, "update-index", "--split-index"), { repositories: 1, histories: 1, packs: 0 }],
    ];
    for (const [name, change, expected] of forms) {
      const root = path.join(directory, randomUUID());
      await fs.mkdir(root); await repository(root);
      for (const file of ["a", "folder/b", "folder/long name with ünicode.txt"]) {
        await fs.mkdir(path.dirname(path.join(root, file)), { recursive: true }); await fs.writeFile(path.join(root, file), `${file}\n`);
      }
      await git(root, "add", "."); await git(root, "commit", "--quiet", "-m", "More files");
      await change(root);
      const checked = (await capture(root)).gitCheck, index = await fs.readFile(path.join(root, ".git/index"));
      await statusRewritesIndex(root, "folder/b");
      expect((await fs.readFile(path.join(root, ".git/index"))).equals(index), name).toBe(false);
      expect((await capture(root, checked)).gitCheckRuns, name).toEqual(expected);
      // Any other change of the index counts, although no object, ref or time is new.
      await git(root, "rm", "--quiet", "--cached", "a");
      expect((await capture(root, checked)).gitCheckRuns, name).toEqual({ repositories: 1, histories: 1, packs: 0 });
    }

    // An index that Git never writes: by the length in its flags, the first name runs on to the second entry that Git reads.
    // Whoever ends the name at its first zero byte finds another second entry, so this one is known to nobody.
    const root = path.join(directory, randomUUID());
    await fs.mkdir(root); await repository(root);
    const blob = Buffer.from(await git(root, "rev-parse", "HEAD:work.txt"), "hex");
    const entry = (length: number, name: string) => {
      const head = Buffer.alloc(62); head.writeUInt32BE(0o100644, 24); blob.copy(head, 40); head.writeUInt16BE(length, 60);
      return Buffer.concat([head, Buffer.from(name), Buffer.alloc(8 - (62 + name.length) % 8)]);
    };
    const start = Buffer.alloc(12), seen = entry(1, "b"), hidden = entry(2, "zz"), extension = Buffer.alloc(8);
    start.write("DIRC"); start.writeUInt32BE(2, 4); start.writeUInt32BE(2, 8);
    extension.write("UNTR"); extension.writeUInt32BE(hidden.length, 4);
    const body = Buffer.concat([start, entry(2 + seen.length, "a"), seen, extension, hidden]);
    await fs.writeFile(path.join(root, ".git/index"), Buffer.concat([body, createHash("sha1").update(body).digest()]));
    expect(await git(root, "ls-files", "--stage")).toMatch(/\tzz$/u);
    expect(await capture(root)).toMatchObject({ gitCheckRuns: EVERYTHING, gitCheck: { states: [], packs: [expect.any(String)] } });
  }, 120_000);
});
