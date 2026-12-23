// test-budget:allow-standalone-db: a save and its restore need the real snapshot ledger and object store.
import { execFile, spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { constants } from "node:fs";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeRegisteredClients, companies, createDb, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots, heartbeatRuns, issues } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageService } from "../storage/types.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";

const exec = promisify(execFile);
const REMOTE = "https://git.example.invalid/team/";

describe.skipIf(process.platform === "win32")("saving a repository in which a fetch was cut off", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, directory: string, storage: StorageService;
  let ids: { company: string; agent: string; issue: string; environment: string };
  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "unfinished-pack-")));
    database = await startEmbeddedPostgresTestDatabase("unfinished-pack-");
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
    await db.insert(companies).values({ id: ids.company, name: "TEST unfinished pack", issuePrefix: `U${ids.company.slice(0, 7)}` });
    await db.insert(agents).values({ id: ids.agent, companyId: ids.company, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: ids.environment, name: `sandbox-${ids.environment}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Saved work", status: "in_progress", assigneeAgentId: ids.agent });
  });

  /** The person's own Git. Only here does the repository's https address lead to the folder that stands for the remote. */
  const gitEnv = () => ({ PATH: process.env.PATH, HOME: directory, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull, GIT_OPTIONAL_LOCKS: "0",
    GIT_TERMINAL_PROMPT: "0", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture", GIT_AUTHOR_EMAIL: "fixture@example.invalid",
    GIT_COMMITTER_EMAIL: "fixture@example.invalid", GIT_CONFIG_COUNT: "2", GIT_CONFIG_KEY_0: `url.file://${directory}/remotes/.insteadOf`,
    GIT_CONFIG_VALUE_0: REMOTE, GIT_CONFIG_KEY_1: "fetch.unpackLimit", GIT_CONFIG_VALUE_1: "1" });
  const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-C", cwd, ...args], { env: gitEnv(), maxBuffer: 64 * 1024 * 1024 })).stdout.trim();

  /** Every path below a folder with its type, mode and content, without Paperclip's own runtime folder. */
  async function tree(root: string, relative = ""): Promise<string[]> {
    const rows: string[] = [];
    for (const name of (await fs.readdir(path.join(root, relative))).sort()) {
      const next = relative ? `${relative}/${name}` : name, file = path.join(root, next), stat = await fs.lstat(file);
      if (next === ".paperclip-runtime") continue;
      if (stat.isDirectory()) rows.push(`${next}/ ${(stat.mode & 0o777).toString(8)}`, ...await tree(root, next));
      else rows.push(`${next} ${(stat.mode & 0o777).toString(8)} ${stat.mtimeMs} ${createHash("sha256").update(await fs.readFile(file)).digest("hex")}`);
    }
    return rows;
  }
  const packs = (root: string) => path.join(root, ".git/objects/pack");
  const packNames = async (root: string) => (await fs.readdir(packs(root))).sort();
  const digest = async (file: string) => createHash("sha256").update(await fs.readFile(file)).digest("hex");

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
        const { stdout, stderr } = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd, timeout: input.timeoutMs,
          env: { PATH: process.env.PATH, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env }, maxBuffer: 4 * 1024 * 1024 });
        return { ...receipt, stdout, stderr, exitCode: 0 };
      } catch (error) {
        const { code, stdout, stderr } = error as { code?: number; stdout?: string; stderr?: string };
        return { ...receipt, exitCode: typeof code === "number" ? code : 1, stdout: stdout ?? "", stderr: stderr ?? "" };
      }
    } };
    return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: lease.provider, leaseId: lease.id,
      sandboxId: lease.providerLeaseId!, timeoutMs: 120_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
  }

  /** The next run of the task, in a new sandbox. After its save that sandbox is gone. */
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
    return { root: prepared.remoteRoot, workspaceId: workspace.id, save: async (look?: () => Promise<void>) => {
      const saved = await saveRemoteWorkspace({ db, storage, workspace: prepared.workspace, runId, lease: prepared.lease, target, assertOwned: async () => undefined });
      await look?.();
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const [current] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id));
      await db.update(executionWorkspaces).set({ metadata: { ...current!.metadata, remoteWorkspace: {
        ...readRemoteWorkspaceAuthority(current!.metadata)!, location: null } } }).where(eq(executionWorkspaces.id, workspace.id));
      await fs.rm(remoteCwd, { recursive: true, force: true });
      return (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, saved.snapshotId)))[0]!;
    } };
  }

  /** A remote with one commit, the task's clone of it with work of its own, and then a second commit in the remote. */
  async function clonedTask(cloneArgs: string[] = []) {
    const name = `${randomUUID()}.git`, remote = path.join(directory, "remotes", name);
    await fs.mkdir(remote, { recursive: true });
    await git(remote, "init", "--quiet", "--initial-branch=main");
    await git(remote, "config", "uploadpack.allowFilter", "true");
    await fs.writeFile(path.join(remote, "code.txt"), "first\n"); await git(remote, "add", "."); await git(remote, "commit", "--quiet", "-m", "First");
    await fs.writeFile(path.join(remote, "code.txt"), "second\n"); await git(remote, "commit", "--quiet", "-am", "Second");
    const run = await nextRun();
    await git(run.root, "clone", "--quiet", ...cloneArgs, `${REMOTE}${name}`, "repository");
    const repository = path.join(run.root, "repository");
    await fs.writeFile(path.join(repository, "own.txt"), "never pushed\n"); await git(repository, "add", "own.txt");
    await git(repository, "commit", "--quiet", "-m", "Own work"); await fs.writeFile(path.join(repository, "draft.txt"), "not committed\n");
    // Whatever only looks at this repository must not start its upkeep.
    await git(repository, "config", "gc.auto", "1"); await git(repository, "config", "gc.autoDetach", "false");
    for (let file = 0; file < 40; file++) await fs.writeFile(path.join(remote, `new-${file}.txt`), `new ${file}\n`);
    await git(remote, "add", "."); await git(remote, "commit", "--quiet", "-m", "Third");
    return { run, repository, remote };
  }

  /**
   * A real `git fetch`, killed at one exact step. Git gives a received pack its names one after the other: .pack, .rev,
   * and the .idx last. A named pipe in the place of the next name holds Git right there, where it compares the two
   * files; the kill takes every process of the fetch, and then the pipe is taken away.
   */
  async function fetchCutOffBefore(extension: "pack" | "idx", repository: string) {
    const twin = await fs.mkdtemp(path.join(directory, "twin-"));
    await fs.cp(repository, twin, { recursive: true });
    const before = await packNames(repository);
    await git(twin, "fetch", "--quiet", "origin");
    const received = (await packNames(twin)).filter(name => name.endsWith(".idx") && !before.includes(name));
    expect(received).toHaveLength(1);
    const pipe = path.join(packs(repository), received[0]!.replace(/idx$/u, extension));
    await exec("mkfifo", [pipe]);
    const fetching = spawn("git", ["-C", repository, "fetch", "--quiet", "origin"], { env: gitEnv(), detached: true, stdio: ["ignore", "ignore", "pipe"] });
    let said = ""; fetching.stderr.on("data", chunk => { said += String(chunk); });
    const ended = new Promise<string>(resolve => fetching.once("close", (code, signal) => resolve(signal ?? `exit ${code}`)));
    // Opening the pipe for writing succeeds only once Git has opened it for reading.
    const held = fs.open(pipe, constants.O_WRONLY);
    if (await Promise.race([held.then(() => true), ended.then(() => false)])) {
      process.kill(-fetching.pid!, "SIGKILL");
      expect(await ended).toBe("SIGKILL");
    } else {
      await (await fs.open(pipe, constants.O_RDONLY | constants.O_NONBLOCK)).close();
      throw new Error(`The fetch ended before it was cut off: ${said}`);
    }
    await (await held).close(); await fs.rm(pipe);
    const left = (await packNames(repository)).filter(name => !before.includes(name));
    const pack = received[0]!.replace(/\.idx$/u, "");
    return { pack, finished: left.filter(name => name.startsWith(pack)).map(name => name.slice(pack.length)), temporary: left.filter(name => name.startsWith("tmp_")) };
  }

  it.each([
    ["an ordinary clone", [], [".keep", ".pack", ".rev"]],
    ["a shallow clone", ["--depth=1"], [".keep", ".pack", ".rev"]],
    ["a partial clone", ["--filter=blob:none"], [".keep", ".pack", ".promisor", ".rev"]],
  ])("saves and restores %s with the pack that has no index, and the fetch works again", async (_, cloneArgs, left) => {
    const { run, repository, remote } = await clonedTask(cloneArgs);
    const cut = await fetchCutOffBefore("idx", repository);
    expect(cut.finished).toEqual(left);
    // Git itself doesn't mind.
    await git(repository, "fsck"); await git(repository, "status");
    const before = await tree(run.root), pack = `${cut.pack}.pack`, bytes = await digest(path.join(packs(repository), pack));
    // Compared while the sandbox still stands; it's gone when save returns.
    const saved = await run.save(async () => expect(await tree(run.root)).toEqual(before));
    expect(saved).toMatchObject({ status: "committed", manifestDigest: expect.stringMatching(/^[a-f0-9]{64}$/u) });

    const next = await nextRun(run.workspaceId), restored = path.join(next.root, "repository");
    expect(next.root).not.toBe(run.root);
    expect(await git(restored, "log", "-1", "--format=%s")).toBe("Own work");
    expect(await fs.readFile(path.join(restored, "draft.txt"), "utf8")).toBe("not committed\n");
    // Nothing of the unfinished fetch is dropped or changed.
    expect((await packNames(restored)).filter(name => name.startsWith(cut.pack))).toEqual(left.map(extension => cut.pack + extension));
    expect(await digest(path.join(packs(restored), pack))).toBe(bytes);
    await git(restored, "fsck");
    await git(restored, "fetch", "--quiet", "origin");
    expect(await git(restored, "rev-parse", "origin/main")).toBe(await git(remote, "rev-parse", "main"));
    expect(await git(restored, "show", "origin/main:new-7.txt")).toBe("new 7");
    expect(await packNames(restored)).toContain(`${cut.pack}.idx`);
    await git(restored, "fsck");
    expect(await next.save()).toMatchObject({ status: "committed" });
  }, 120_000);

  it("saves and restores a repository whose fetch was cut off before the pack had its name", async () => {
    const { run, repository, remote } = await clonedTask();
    const cut = await fetchCutOffBefore("pack", repository);
    expect(cut.finished).toEqual([".keep"]);
    expect(cut.temporary.map(name => name.replace(/_[^_]+$/u, ""))).toEqual(["tmp_idx", "tmp_pack", "tmp_rev"]);
    expect(await run.save()).toMatchObject({ status: "committed" });
    const restored = path.join((await nextRun(run.workspaceId)).root, "repository");
    await git(restored, "fsck");
    await git(restored, "fetch", "--quiet", "origin");
    expect(await git(restored, "rev-parse", "origin/main")).toBe(await git(remote, "rev-parse", "main"));
  }, 120_000);

  // Another agent program leaves an empty folder of this name wherever it guards a path, also among Git's objects,
  // and beside it an empty file that would name another object store.
  const LEFT = ".claude-sandbox-noreplace";
  it.each([["an ordinary clone", []], ["a shallow clone", ["--depth=1"]], ["a partial clone", ["--filter=blob:none"]]])(
    "saves and restores %s in which an agent program left its empty folder and file", async (_, cloneArgs) => {
    const { run, repository, remote } = await clonedTask(cloneArgs);
    for (const place of ["", "objects", "objects/pack", "objects/info", "refs", "info"]) await fs.mkdir(path.join(repository, ".git", place, LEFT), { recursive: true });
    await fs.writeFile(path.join(repository, ".git/objects/info/alternates"), "");
    const before = await tree(run.root);
    await run.save(async () => expect(await tree(run.root)).toEqual(before));
    const restored = path.join((await nextRun(run.workspaceId)).root, "repository");
    expect(await git(restored, "log", "-1", "--format=%s")).toBe("Own work");
    expect(await fs.readFile(path.join(restored, "draft.txt"), "utf8")).toBe("not committed\n");
    await git(restored, "fsck"); await git(restored, "fetch", "--quiet", "origin");
    expect(await git(restored, "rev-parse", "origin/main")).toBe(await git(remote, "rev-parse", "main"));
  }, 120_000);

  it.each([
    ["that folder with something in it", async (objects: string) => { await fs.mkdir(path.join(objects, LEFT)); await fs.writeFile(path.join(objects, LEFT, "note"), "kept\n"); }],
    ["an empty folder of another name", async (objects: string) => { await fs.mkdir(path.join(objects, "another")); }],
    ["a link of that name", async (objects: string) => { await fs.symlink(directory, path.join(objects, LEFT)); }],
    ["a named object store", async (objects: string) => { await fs.mkdir(path.join(objects, "info"), { recursive: true }); await fs.writeFile(path.join(objects, "info/alternates"), `${directory}\n`); }],
  ])("still refuses a shallow clone with %s among its objects", async (_, leave) => {
    const { run, repository } = await clonedTask(["--depth=1"]);
    await leave(path.join(repository, ".git/objects"));
    await expect(run.save()).rejects.toThrow(/remote_workspace/u);
  }, 120_000);

  it("still refuses a damaged pack that has its index", async () => {
    const { run, repository } = await clonedTask();
    const [pack] = (await packNames(repository)).filter(name => name.endsWith(".pack"));
    const file = path.join(packs(repository), pack!), bytes = await fs.readFile(file);
    // The last byte belongs to the pack's own checksum: every object can still be read.
    bytes[bytes.length - 1]! ^= 1;
    await fs.chmod(file, 0o600); await fs.writeFile(file, bytes);
    await expect(run.save()).rejects.toThrow(/exit=\d+ program=git/u);
  }, 120_000);

  it("still refuses a repository that needs the pack without an index", async () => {
    const { run, repository } = await clonedTask();
    const [index] = (await packNames(repository)).filter(name => name.endsWith(".idx"));
    await fs.rm(path.join(packs(repository), index!));
    await expect(run.save()).rejects.toThrow(/remote_workspace/u);
  }, 120_000);
});
