// test-budget:allow-standalone-db: a save and its restore need the real snapshot ledger and object store.
import { execFile } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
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
import { readWorkspaceFailureCause } from "./native-runtime/native-run-finalizer.js";
import { workspaceSaveRestCause } from "./native-runtime/native-workspace-failure.js";
import { remoteWorkspaceCheckScript } from "./remote-workspace-snapshot-archive.js";
import { remoteWorkspaceFailureCause } from "./remote-workspace-transport.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";

const exec = promisify(execFile);
const REMOTE = "https://git.example.invalid/team/";

/**
 * A repository that was fetched only in part, lying in a task's folder. It misses objects that it never had. The save took
 * them for lost ones and refused the whole folder. Real Git, scripts, ledger and object store; only the sandbox is a stand-in.
 */
describe.skipIf(process.platform === "win32")("saving a task's folder with a repository that was fetched only in part", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>, directory: string, storage: StorageService;
  let ids: { company: string; agent: string; issue: string; environment: string };
  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "half-fetched-")));
    database = await startEmbeddedPostgresTestDatabase("half-fetched-");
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
    await db.insert(companies).values({ id: ids.company, name: "TEST half fetched", issuePrefix: `H${ids.company.slice(0, 7)}` });
    await db.insert(agents).values({ id: ids.agent, companyId: ids.company, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: ids.environment, name: `sandbox-${ids.environment}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: ids.issue, companyId: ids.company, title: "Saved work", status: "in_progress", assigneeAgentId: ids.agent });
  });

  /** The person's own Git. Only here does a repository's https address lead to the folder that stands for the remote. */
  const gitEnv = () => ({ PATH: process.env.PATH, HOME: directory, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull, GIT_OPTIONAL_LOCKS: "0",
    GIT_TERMINAL_PROMPT: "0", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture", GIT_AUTHOR_EMAIL: "fixture@example.invalid",
    GIT_COMMITTER_EMAIL: "fixture@example.invalid", GIT_CONFIG_COUNT: "1", GIT_CONFIG_KEY_0: `url.file://${directory}/remotes/.insteadOf`,
    GIT_CONFIG_VALUE_0: REMOTE });
  const git = async (cwd: string, ...args: string[]) => (await exec("git", ["-C", cwd, ...args], { env: gitEnv(), maxBuffer: 64 * 1024 * 1024 })).stdout.trim();
  /** What Git answers from this folder alone, or its exit. */
  const offline = (cwd: string, ...args: string[]) => exec("git", ["-C", cwd, ...args], { env: { ...gitEnv(), GIT_NO_LAZY_FETCH: "1" } })
    .then(result => result.stdout.trim(), (error: { code: number }) => `exit ${error.code}`);

  /** A sandbox stand-in: the shipped scripts run as real processes in a folder of their own. */
  function sandbox(lease: EnvironmentLease, remoteCwd: string, programs: string): AdapterExecutionTarget {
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
          env: { PATH: programs, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env }, maxBuffer: 4 * 1024 * 1024 });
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
  async function nextRun(existingWorkspaceId: string | null = null, programs = process.env.PATH!) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: ids.company, agentId: ids.agent, nativeIssueId: ids.issue, runtimeMode: "native", status: "running" });
    const [row] = await db.insert(environmentLeases).values({ companyId: ids.company, environmentId: ids.environment, heartbeatRunId: runId,
      issueId: ids.issue, provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const remoteCwd = await fs.mkdtemp(path.join(directory, "sandbox-"));
    const lease = row as EnvironmentLease, target = sandbox(lease, remoteCwd, programs);
    const workspace = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: ids.issue, runId, agentId: ids.agent,
      environmentId: ids.environment, projectId: null, projectWorkspaceId: null, existingWorkspaceId, source: { kind: "empty" } });
    const prepared = await prepareRemoteWorkspace({ db, storage, workspace, runId, lease, target });
    return { root: prepared.remoteRoot, workspaceId: workspace.id, save: async () => {
      const saved = await saveRemoteWorkspace({ db, storage, workspace: prepared.workspace, runId, lease: prepared.lease, target, assertOwned: async () => undefined });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const [current] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id));
      await db.update(executionWorkspaces).set({ metadata: { ...current!.metadata, remoteWorkspace: {
        ...readRemoteWorkspaceAuthority(current!.metadata)!, location: null } } }).where(eq(executionWorkspaces.id, workspace.id));
      await fs.rm(remoteCwd, { recursive: true, force: true });
      return (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, saved.snapshotId)))[0]!;
    } };
  }

  async function source() {
    const name = `${randomUUID()}.git`, remote = path.join(directory, "remotes", name);
    await fs.mkdir(path.join(remote, "deep", "er"), { recursive: true });
    await git(remote, "init", "--quiet", "--initial-branch=main");
    await git(remote, "config", "uploadpack.allowFilter", "true");
    for (const version of ["first", "second", "third"]) {
      await fs.writeFile(path.join(remote, "code.txt"), `${version}\n`.repeat(40));
      await fs.writeFile(path.join(remote, "deep", "er", "file.txt"), `${version} deep\n`);
      await git(remote, "add", "."); await git(remote, "commit", "--quiet", "-m", version);
    }
    return { remote, url: `${REMOTE}${name}` };
  }
  type Make = (repository: string) => Promise<void>;
  const cloned = (args: string[], ...then: Make[]): Make => async repository => {
    await git(directory, "clone", "--quiet", ...args, (await source()).url, repository);
    for (const step of then) await step(repository);
  };
  const ownWork: Make = async repository => {
    await fs.writeFile(path.join(repository, "own.txt"), "never pushed\n"); await git(repository, "add", "own.txt");
    await git(repository, "commit", "--quiet", "-m", "Own work"); await fs.writeFile(path.join(repository, "draft.txt"), "not committed\n");
  };
  const sourceRemoved: Make = async repository => { await git(repository, "remote", "remove", "origin"); };
  /** The object is gone from this folder. It was made here, so no source has it either. */
  const ownObjectLost: Make = async repository => {
    const object = await git(repository, "rev-parse", "HEAD:own.txt");
    await fs.rm(path.join(repository, ".git/objects", object.slice(0, 2), object.slice(2)));
  };
  /** The newest commit of another branch is gone from this folder. It was made here, too. */
  const otherBranchLost: Make = async repository => {
    await git(repository, "switch", "--quiet", "-c", "side"); await ownWork(repository);
    const tip = await git(repository, "rev-parse", "side"); await git(repository, "switch", "--quiet", "main");
    await fs.rm(path.join(repository, ".git/objects", tip.slice(0, 2), tip.slice(2)));
  };
  /** One changed byte in the middle of every pack. */
  const packDamaged: Make = async repository => {
    const packs = path.join(repository, ".git/objects/pack");
    for (const name of (await fs.readdir(packs)).filter(name => name.endsWith(".pack"))) {
      const file = path.join(packs, name), bytes = await fs.readFile(file);
      bytes[Math.floor(bytes.length / 2)]! ^= 1; await fs.chmod(file, 0o600); await fs.writeFile(file, bytes);
    }
  };
  const BLOBLESS = ["--filter=blob:none"], TREELESS = ["--filter=tree:0", "--no-checkout"];
  const fromFolder: Make = async repository => {
    const { remote } = await source();
    await git(directory, "clone", "--quiet", ...BLOBLESS, `file://${remote}`, repository);
    await ownWork(repository); await fs.rm(remote, { recursive: true });
  };
  const fetchedByAddress: Make = async repository => {
    await fs.mkdir(repository, { recursive: true }); await git(repository, "init", "--quiet");
    await git(repository, "fetch", "--quiet", ...BLOBLESS, (await source()).url, "main:kept");
  };

  /** What a person and Git see of a repository: its files, and all that Git tells without asking the source. */
  async function seen(repository: string) {
    const files: string[] = [];
    const walk = async (relative: string): Promise<void> => {
      for (const name of (await fs.readdir(path.join(repository, relative))).sort()) {
        const next = path.join(relative, name), stat = await fs.lstat(path.join(repository, next));
        if (name === ".git" || name === ".paperclip-runtime") continue;
        if (stat.isDirectory()) await walk(next); else files.push(`${next} ${stat.mode & 0o777} ${await fs.readFile(path.join(repository, next), "utf8")}`);
      }
    };
    await walk("");
    const objects = await offline(repository, "rev-list", "--objects", "--all", "--missing=print");
    return { files, refs: await offline(repository, "for-each-ref", "--format=%(objectname) %(refname)"), head: await offline(repository, "rev-parse", "HEAD"),
      index: await offline(repository, "ls-files", "--stage"), log: await offline(repository, "log", "--all", "--format=%H %s"),
      missing: objects.split("\n").filter(line => line.startsWith("?")).sort() };
  }
  const check = async (root: string) => JSON.parse((await exec(process.execPath, ["-e", remoteWorkspaceCheckScript(), root], { env: gitEnv() })).stdout) as
    { ok: boolean; refusal?: string | null; repository?: string | null };

  it.each<[string, Make, boolean]>([
    ["a complete clone", cloned([], ownWork), false],
    ["a partial clone with its source", cloned(BLOBLESS, ownWork), true],
    ["a partial clone without its source", cloned(BLOBLESS, ownWork, sourceRemoved), true],
    ["a partial clone of a folder that is gone", fromFolder, true],
    ["a partial clone whose mark was removed", cloned(BLOBLESS, ownWork, async repository => { await git(repository, "config", "--unset", "remote.origin.promisor"); }), true],
    ["a clone without folder lists, with its source", cloned(TREELESS), true],
    ["a clone without folder lists and without its source", cloned(TREELESS, sourceRemoved), true],
    ["a clone with one level of folder lists and without its source", cloned(["--filter=tree:2", "--no-checkout"], sourceRemoved), true],
    ["a clone with two filters", cloned(["--filter=blob:none", "--filter=tree:1", "--no-checkout"]), true],
    ["a partial clone of one branch without its source", cloned([...BLOBLESS, "--single-branch"], ownWork, sourceRemoved), true],
    ["a filtered fetch from an address without a named source", fetchedByAddress, true],
  ])("saves and restores %s", async (_, make, inPart) => {
    const run = await nextRun(), repository = path.join(run.root, "work", "repository");
    await fs.mkdir(path.dirname(repository)); await fs.writeFile(path.join(run.root, "notes.txt"), "the rest of the folder\n");
    await make(repository);
    const before = await seen(repository);
    expect(before.missing.length > 0).toBe(inPart);
    expect(await check(run.root)).toEqual({ ok: true });
    expect(await run.save()).toMatchObject({ status: "committed" });

    const next = await nextRun(run.workspaceId), restored = path.join(next.root, "work", "repository");
    expect(await fs.readFile(path.join(next.root, "notes.txt"), "utf8")).toBe("the rest of the folder\n");
    expect(await seen(restored)).toEqual(before);
    // The restored folder can be worked in and saved again.
    await fs.writeFile(path.join(next.root, "notes.txt"), "more\n");
    expect(await next.save()).toMatchObject({ status: "committed" });
  }, 120_000);

  it("fetches what is missing again after the restore when the address is all that names the source", async () => {
    const run = await nextRun();
    await fetchedByAddress(path.join(run.root, "repository"));
    await run.save();
    const restored = path.join((await nextRun(run.workspaceId)).root, "repository");
    expect(await offline(restored, "show", "kept~1:code.txt")).toMatch(/^exit /u);
    expect(await git(restored, "show", "kept~1:code.txt")).toBe("second\n".repeat(40).trim());
  }, 120_000);

  it("saves and restores a folder with a complete repository, two that were fetched in part, and one that borrows from them", async () => {
    const run = await nextRun(), names = ["borrows", "complete", "part/one", "part/two"];
    await cloned([], ownWork)(path.join(run.root, "complete"));
    await cloned(BLOBLESS, ownWork, sourceRemoved)(path.join(run.root, "part/one"));
    await fromFolder(path.join(run.root, "part/two"));
    await git(run.root, "clone", "--quiet", "--shared", "--no-checkout", path.join(run.root, "part/one"), "borrows");
    const all = async (root: string) => Object.fromEntries(await Promise.all(names.map(async name => [name, await seen(path.join(root, name))])));
    const before = await all(run.root);
    await run.save();
    expect(await all((await nextRun(run.workspaceId)).root)).toEqual(before);
  }, 120_000);

  it.each(["--single-branch", "--depth=1"])("passes the check at a turn's finish on a complete %s clone whose source was removed", async args => {
    // Git leaves the name of the source's main branch behind. It names no object, so none is missing.
    const run = await nextRun();
    await cloned([args], ownWork, sourceRemoved)(path.join(run.root, "repository"));
    expect(await check(run.root)).toEqual({ ok: true });
    expect(await run.save()).toMatchObject({ status: "committed" });
  }, 120_000);

  it.each<[string, Make, string]>([
    ["a complete clone that lost an object", cloned([], ownWork, ownObjectLost), "git_object_missing"],
    ["a partial clone without its source that lost an object of its own", cloned(BLOBLESS, ownWork, sourceRemoved, ownObjectLost), "git_object_missing"],
    // Which of the two words it is depends on Git's version.
    ["a complete clone that lost another branch's commit", cloned([], otherBranchLost), "git_(?:repository_unreadable|object_missing)"],
    ["a clone of only the newest commit that lost another branch's commit", cloned(["--depth=1"], otherBranchLost), "git_object_missing"],
    ["a partial clone with its source that lost another branch's commit", cloned(BLOBLESS, otherBranchLost), "git_object_missing"],
    ["a partial clone without its source that lost another branch's commit", cloned(BLOBLESS, otherBranchLost, sourceRemoved), "git_(?:repository_unreadable|object_missing)"],
    ["a clone with a damaged pack", cloned([], packDamaged), "git_repository_unreadable"],
    ["a clone whose pack has a wrong checksum", cloned([], async repository => {
      const packs = path.join(repository, ".git/objects/pack"), name = (await fs.readdir(packs)).find(name => name.endsWith(".pack"))!;
      const file = path.join(packs, name), bytes = await fs.readFile(file);
      bytes[bytes.length - 1]! ^= 1; await fs.chmod(file, 0o600); await fs.writeFile(file, bytes); }), "git_(?:repository_unreadable|object_missing)"],
    ["a partial clone without its source and with a damaged pack", cloned(BLOBLESS, sourceRemoved, packDamaged), "git_(?:repository_unreadable|object_missing)"],
    ["a clone with an unreadable index", cloned([], async repository => { await fs.writeFile(path.join(repository, ".git/index"), "no index"); }), "git_repository_unreadable"],
    ["a clone with an unreadable index and installed packages", cloned([], async repository => {
      await fs.writeFile(path.join(repository, ".git/index"), "no index"); await fs.writeFile(path.join(repository, "package.json"), "{}");
      await fs.mkdir(path.join(repository, "node_modules")); }), "git_repository_unreadable"],
    ["a clone without its HEAD", cloned([], async repository => { await fs.rm(path.join(repository, ".git/HEAD")); }), "invalid_git_repository"],
  ])("still refuses %s, names its folder, and leaves nothing to try again", async (_, make, reason) => {
    const run = await nextRun();
    // The healthy neighbour, fetched only in part, is not the one that is named.
    await cloned(BLOBLESS, sourceRemoved)(path.join(run.root, "a-neighbour"));
    await fs.mkdir(path.join(run.root, "work")); await make(path.join(run.root, "work", "repository"));
    const failure = await run.save().then(() => null, (error: unknown) => error), cause = remoteWorkspaceFailureCause(failure);
    expect(cause).toMatch(new RegExp(`^remote_workspace_archive_${reason}: repo=work/repository$`, "u"));
    // The run's record keeps the folder's name, and what reads it back rests at once instead of trying again.
    expect(readWorkspaceFailureCause(cause)).toBe(cause);
    expect(workspaceSaveRestCause(cause)).toMatch(/^git_(?:object_missing|repository_unreadable)$/u);
  }, 120_000);

  it("names a refused repository by its place when its path is not shown", async () => {
    const run = await nextRun();
    await cloned([])(path.join(run.root, "a-neighbour"));
    await cloned([], ownWork, ownObjectLost)(path.join(run.root, "my repository"));
    await expect(run.save()).rejects.toThrow(/^remote_workspace_archive_git_object_missing: repo=#2 of 2$/u);
  }, 120_000);

  it.each([
    ["Git itself does not start", "echo 'fatal: a library is missing' >&2; exit 128"],
    ["Git says something else the second time", "echo \"fatal: busy $$\" >&2; exit 128"],
    ["the sandbox has no memory left", "echo 'fatal: Out of memory, malloc failed' >&2; exit 128"],
  ])("does not blame the repository when %s", async (_, script) => {
    const bin = await fs.mkdtemp(path.join(directory, "bin-")), real = (await exec("sh", ["-c", "command -v git"])).stdout.trim();
    const only = script.includes("library") ? "true" : `case " $* " in *" for-each-ref "*) true;; *) false;; esac`;
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh\nif ${only}; then ${script}; fi\nexec '${real}' "$@"\n`, { mode: 0o755 });
    const run = await nextRun(null, `${bin}${path.delimiter}${process.env.PATH}`);
    await cloned([], ownWork)(path.join(run.root, "repository"));
    const cause = remoteWorkspaceFailureCause(await run.save().then(() => null, (error: unknown) => error));
    expect(cause).toMatch(/exit=128 program=git/u);
    expect(workspaceSaveRestCause(cause)).toBeNull();
  }, 120_000);

  it.each(["repo=/home/user/private", "repo=work/..", "repo=../private", "repo=my private folder", "repo=work token=PRIVATE", "work/repository"])(
    "keeps nothing of a refusal that the save cannot have written: %s", async forged => {
    // The text comes from the sandbox, where an agent works. Only the save's own form may reach the run and the page.
    const bin = await fs.mkdtemp(path.join(directory, "bin-"));
    await fs.writeFile(path.join(bin, "node"), `#!/bin/sh\n[ -e '${bin}/forged' ] && case "$*" in *"canonical=path.join(directory,'captured')"*)
      echo 'remote_workspace_archive_git_repository_unreadable: ${forged}' >&2; exit 1;; esac\nexec '${process.execPath}' "$@"\n`, { mode: 0o755 });
    const run = await nextRun(null, `${bin}${path.delimiter}${process.env.PATH}`);
    await fs.writeFile(path.join(run.root, "notes.txt"), "the rest of the folder\n"); await fs.writeFile(path.join(bin, "forged"), "");
    expect(remoteWorkspaceFailureCause(await run.save().then(() => null, (error: unknown) => error)))
      .toBe("remote_workspace_operation_failed: operation=capture exit=1");
  }, 120_000);

  it("saves and restores it from a sandbox whose disk is full", async () => {
    // The sandbox's storage guard lets Git read and refuses what would write. The save then copies the folder out first.
    const bin = await fs.mkdtemp(path.join(directory, "bin-")), real = (await exec("sh", ["-c", "command -v git"])).stdout.trim();
    await fs.writeFile(path.join(bin, "git"), `#!/bin/sh\ncase " $* " in *" clone "*|*" init "*)
      echo 'paperclip_git_storage_limit: The sandbox has too little free disk space or too few free inodes; Git did not start.' >&2; exit 75;; esac\nexec '${real}' "$@"\n`, { mode: 0o755 });
    const run = await nextRun(null, `${bin}${path.delimiter}${process.env.PATH}`), repository = path.join(run.root, "repository");
    await cloned(BLOBLESS, ownWork, sourceRemoved)(repository);
    const before = await seen(repository);
    await run.save();
    expect(await seen(path.join((await nextRun(run.workspaceId)).root, "repository"))).toEqual(before);
  }, 120_000);
});
