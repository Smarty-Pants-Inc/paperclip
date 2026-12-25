import { execFile, spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeCheckpointDb, companies, createDb, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import type { EnvironmentLease, RemoteWorkspaceSource } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { managedProjectCheckoutName } from "./managed-project-checkout-name.js";
import { initialRecipe } from "./remote-workspace-initial-recipe.js";
import { joinInitialSave } from "./remote-workspace-initial-save.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace } from "./remote-workspaces.js";

// The check that runs in the sandbox before the first turn of a new task: each cloned commit must be on the remote.
// An accepted check leaves an initial recipe. A refused check leaves none, and the full save runs instead.

const exec = promisify(execFile);
const REAL_GIT = "/usr/bin/git";

// A real Git executable. It records each question of the check and then runs the system Git, so exit
// statuses and output are Git's own. For one case it holds the first question in one checkout until
// the checks of other checkouts are complete. The check's Git timeout is the hang guard.
const GIT_WRAPPER = `#!/usr/bin/env node
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");
const args = process.argv.slice(2), cwd = process.cwd(), dir = __dirname;
const first = args[0] === "--no-optional-locks" && args[1] === "rev-parse" && args.at(-1) === "HEAD^{commit}";
const last = args[0] === "--no-optional-locks" && args[1] === "status";
const record = event => fs.appendFileSync(path.join(dir, "calls.log"), JSON.stringify({ event, cwd, args }) + "\\n");
const run = () => {
  if (args[0] === "--no-optional-locks") record("start");
  const result = spawnSync("${REAL_GIT}", args, { stdio: "inherit", env: process.env });
  if (args[0] === "--no-optional-locks") record("end");
  if (last) fs.writeFileSync(path.join(dir, "done-" + path.basename(cwd)), "");
  process.exitCode = result.status ?? 1;
};
let hold = null;
try { hold = JSON.parse(fs.readFileSync(path.join(dir, "hold.json"), "utf8")); } catch {}
if (first && hold && path.basename(cwd) === hold.held) {
  record("held");
  let watcher, released = false;
  const check = () => {
    if (released || !hold.until.every(name => fs.existsSync(path.join(dir, "done-" + name)))) return;
    released = true;
    watcher.close();
    run();
  };
  watcher = fs.watch(dir, check);
  check();
} else run();
`;

type Call = { event: "start" | "end" | "held"; cwd: string; args: string[] };

const git = async (cwd: string, ...args: string[]) => (await exec(REAL_GIT, args, { cwd, env: {
  PATH: process.env.PATH, HOME: cwd, GIT_TERMINAL_PROMPT: "0", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture",
  GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid",
} })).stdout.trim();

// Each origin has: main; a "feature" branch ahead of main; a commit that only tags reach. One of those
// tags has the name of a remote-tracking ref that the origin does not have.
async function origins(directory: string) {
  const names = ["one", "two", "three", "four", "five", "six"];
  const commits: Array<{ main: string; feature: string; tagged: string }> = [];
  for (const name of names) {
    const repo = path.join(directory, name);
    await fs.mkdir(repo);
    await git(repo, "init", "--initial-branch=main");
    const commit = async (text: string) => {
      await fs.writeFile(path.join(repo, "note"), `${name} ${text}`);
      await git(repo, "add", "note");
      await git(repo, "commit", "-m", text);
      return git(repo, "rev-parse", "HEAD");
    };
    const main = await commit("main");
    await git(repo, "checkout", "-b", "feature");
    const feature = await commit("feature");
    await git(repo, "checkout", "--detach", "main");
    const tagged = await commit("tagged");
    await git(repo, "tag", "only-tagged", tagged);
    await git(repo, "tag", "refs/remotes/origin/task-branch", tagged);
    await git(repo, "checkout", "main");
    commits.push({ main, feature, tagged });
  }
  const listener = net.createServer();
  listener.listen(0, "127.0.0.1");
  await once(listener, "listening");
  const port = (listener.address() as net.AddressInfo).port;
  listener.close();
  await once(listener, "close");
  const paths = names.map(name => path.join(directory, name));
  const daemon = spawn(REAL_GIT, ["-c", "uploadpack.allowFilter=true", "daemon", "--export-all",
    `--base-path=${directory}`, "--listen=127.0.0.1", `--port=${port}`, "--verbose", ...paths], { stdio: ["ignore", "ignore", "pipe"] });
  try {
    await new Promise<void>((resolve, reject) => {
      daemon.once("error", reject);
      daemon.once("exit", code => reject(new Error(`Fixture Git daemon exited: ${code}`)));
      daemon.stderr.on("data", chunk => { if (String(chunk).includes("Ready to rumble")) resolve(); });
    });
  } catch (error) {
    daemon.kill();
    throw error;
  }
  return { daemon, commits, urls: names.map(name => `git://127.0.0.1:${port}/${name}`) };
}

function sandbox(remoteCwd: string, lease: EnvironmentLease, binDir: string) {
  const transfer: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => {
    const results = [];
    for (const { operationId, files } of operations) {
      let bytesTransferred = 0;
      for (const file of files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        await fs.cp(file.sourcePath, file.targetPath, { recursive: true });
        if (file.kind === "file") bytesTransferred += (await fs.stat(file.targetPath)).size;
      }
      results.push({ operationId, filesTransferred: files.length, bytesTransferred });
    }
    return { operations: results };
  };
  const runner: CommandManagedRuntimeRunner = { syncIn: transfer, syncOut: transfer, execute: async input => {
    const receipt = { pid: process.pid, startedAt: new Date().toISOString(), signal: null, timedOut: false };
    try {
      const { stdout, stderr } = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd,
        env: { PATH: `${binDir}:${process.env.PATH}`, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env },
        timeout: input.timeoutMs });
      return { ...receipt, stdout, stderr, exitCode: 0 };
    } catch (error) {
      const { code, stdout, stderr } = error as { code?: number; stdout?: string; stderr?: string };
      return { ...receipt, exitCode: typeof code === "number" ? code : 1, stdout: stdout ?? "", stderr: stderr ?? "" };
    }
  } };
  return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: lease.provider, leaseId: lease.id,
    sandboxId: lease.providerLeaseId!, timeoutMs: 120_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
}

describe("remote check of a new task's repositories", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let directory: string;
  let binDir: string;
  let source: Awaited<ReturnType<typeof origins>>;
  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "initial-check-")));
    database = await startEmbeddedPostgresTestDatabase("initial-check-");
    db = createDb(database.connectionString);
    vi.stubEnv("DATABASE_URL", database.connectionString);
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    source = await origins(await fs.mkdtemp(path.join(directory, "origins-")));
  }, 120_000);
  beforeEach(async () => {
    binDir = await fs.mkdtemp(path.join(directory, "bin-"));
    await fs.writeFile(path.join(binDir, "git"), GIT_WRAPPER, { mode: 0o755 });
  });
  afterAll(async () => {
    if (source?.daemon.exitCode === null && source.daemon.signalCode === null) {
      const stopped = once(source.daemon, "exit");
      source.daemon.kill();
      await stopped;
    }
    if (db) await closeCheckpointDb(db, 1);
    await db?.$client.end();
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await fs.rm(directory, { recursive: true, force: true });
  });

  function checkouts(refs: Array<string | null>) {
    return refs.map((ref, index) => {
      const id = randomUUID(), repoUrl = source.urls[index]!;
      return { id, projectWorkspaceId: id, repoUrl, ref,
        relativePath: `.paperclip-repositories/${managedProjectCheckoutName({ id, repoUrl, repoRef: ref })}` };
    });
  }

  async function prepare(workspaceSource: RemoteWorkspaceSource, hold?: { held: string; until: string[] }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID(), runId = randomUUID();
    const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(directory, companyId))), provider: "s3" as const };
    await db.insert(companies).values({ id: companyId, name: "TEST workspaces", issuePrefix: `C${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Fresh checkout", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const lease = row! as EnvironmentLease;
    const target = sandbox(await fs.mkdtemp(path.join(directory, "worker-")), lease, binDir);
    const workspace = await reserveRemoteWorkspace({ db, storage, companyId, issueId, agentId, runId, environmentId,
      projectId: null, projectWorkspaceId: null, existingWorkspaceId: null, source: workspaceSource });
    if (hold) await fs.writeFile(path.join(binDir, "hold.json"), JSON.stringify(hold));
    const ready = await prepareRemoteWorkspace({ db, storage, runId, target, workspace, lease, deferInitialSave: true });
    const recipe = initialRecipe(ready.workspace);
    if (recipe) await joinInitialSave({ workspace: ready.workspace, runId }, readRemoteWorkspaceAuthority(ready.workspace.metadata)!);
    const calls = (await fs.readFile(path.join(binDir, "calls.log"), "utf8")).split("\n").filter(Boolean)
      .map(line => JSON.parse(line) as Call);
    // The checkouts where the check asked every remote branch.
    const walked = calls.filter(call => call.event === "start" && call.args.includes("--contains=HEAD"))
      .map(call => path.basename(call.cwd));
    return { recipe, calls, walked };
  }

  const additional = (repositories: ReturnType<typeof checkouts>) => ({ kind: "empty" as const, repositories });

  it("accepts a commit on the cloned branch without the walk over all branches", async () => {
    const repositories = checkouts([null]);
    const { recipe, walked } = await prepare(additional(repositories));
    expect(recipe?.repositories).toMatchObject([{ branch: "main", commit: source.commits[0]!.main }]);
    expect(walked).toEqual([]);
  }, 120_000);

  it("accepts a detached HEAD in the default branch without the walk over all branches", async () => {
    const repositories = checkouts([source.commits[0]!.main]);
    const { recipe, walked } = await prepare(additional(repositories));
    expect(recipe?.repositories).toMatchObject([{ branch: null, commit: source.commits[0]!.main }]);
    expect(walked).toEqual([]);
  }, 120_000);

  it("accepts a commit that is only on the configured branch without the walk over all branches", async () => {
    // The main repository is on a new local task branch. The further one has a detached HEAD.
    const repositories = checkouts(["feature", "refs/heads/feature"]).slice(1);
    const { recipe, walked } = await prepare({ kind: "git", repoUrl: source.urls[0]!, ref: "feature",
      branchMode: "create", branchName: "new-task", repositories });
    expect(recipe?.repositories).toMatchObject([
      { path: ".", branch: "new-task", commit: source.commits[0]!.feature },
      { branch: null, commit: source.commits[1]!.feature },
    ]);
    expect(walked).toEqual([]);
  }, 120_000);

  it("accepts a configured branch written as a remote-tracking ref without the walk", async () => {
    const repositories = checkouts(["origin/feature", "remotes/origin/feature", "refs/remotes/origin/feature"]);
    const { recipe, walked } = await prepare(additional(repositories));
    expect(recipe?.repositories).toMatchObject(repositories.map((_, index) => (
      { branch: null, commit: source.commits[index]!.feature })));
    expect(walked).toEqual([]);
  }, 120_000);

  it("accepts a commit that is only on another remote branch, by the walk", async () => {
    const repositories = checkouts([source.commits[0]!.feature]);
    const { recipe, walked } = await prepare(additional(repositories));
    expect(recipe?.repositories).toMatchObject([{ branch: null, commit: source.commits[0]!.feature }]);
    expect(walked).toEqual([path.basename(repositories[0]!.relativePath)]);
  }, 120_000);

  it("refuses a commit that is on no remote branch", async () => {
    const repositories = checkouts(["only-tagged"]);
    const { recipe, walked } = await prepare(additional(repositories));
    expect(recipe).toBeNull();
    expect(walked).toEqual([path.basename(repositories[0]!.relativePath)]);
  }, 120_000);

  it("refuses when a tag has the name of the missing remote branch", async () => {
    const { recipe, walked } = await prepare({ kind: "git", repoUrl: source.urls[0]!, ref: "only-tagged",
      branchMode: "create", branchName: "task-branch" });
    expect(recipe).toBeNull();
    expect(walked).toHaveLength(1);
  }, 120_000);

  it("refuses the whole check for two good repositories and one bad one", async () => {
    const repositories = checkouts([null, "only-tagged", null]);
    const { recipe, walked } = await prepare(additional(repositories));
    expect(recipe).toBeNull();
    expect(walked).toContain(path.basename(repositories[1]!.relativePath));
  }, 120_000);

  it("checks at most four side by side and keeps the input order when the first is the slowest", async () => {
    const repositories = checkouts([null, null, null, null, null, null]);
    const names = repositories.map(repo => path.basename(repo.relativePath));
    const { recipe, calls } = await prepare(additional(repositories), { held: names[0]!, until: names.slice(1) });
    expect(recipe?.repositories.map(repo => [repo.repositoryId, repo.commit]))
      .toEqual(repositories.map((repo, index) => [repo.id, source.commits[index]!.main]));
    const open = new Set<string>();
    let most = 0;
    const finished: string[] = [];
    for (const call of calls) {
      const name = path.basename(call.cwd);
      if (call.event === "held") open.add(name);
      else if (call.args[1] === "rev-parse" && call.event === "start") open.add(name);
      else if (call.args[1] === "status" && call.event === "end") {
        open.delete(name);
        finished.push(name);
      }
      most = Math.max(most, open.size);
    }
    expect(finished.at(-1)).toBe(names[0]);
    expect(most).toBeGreaterThan(1);
    expect(most).toBeLessThanOrEqual(4);
  }, 120_000);
});
