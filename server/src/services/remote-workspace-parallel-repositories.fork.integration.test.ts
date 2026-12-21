import { execFile, spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeCheckpointDb, companies, createDb, environmentLeases, environments, heartbeatRuns, issues } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { managedProjectCheckoutName } from "./managed-project-checkout-name.js";
import { initialRecipe } from "./remote-workspace-initial-recipe.js";
import { joinInitialSave } from "./remote-workspace-initial-save.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace } from "./remote-workspaces.js";

const exec = promisify(execFile);
const REAL_GIT = "/usr/bin/git";
const CLONE_DELAY_MS = 1_000;

// A real Git executable that delays only the additional checkout clone after
// recording its start, then delegates to the system Git. The server sees the
// real Git protocol, exit statuses, and error text; only wall time is shaped.
const GIT_WRAPPER = `#!/usr/bin/env node
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");
const args = process.argv.slice(2);
let clone = false, url = "", target = "";
for (let i = 0; i < args.length; i += 1) {
  if (args[i] !== "clone") continue;
  clone = true;
  for (const arg of args.slice(i + 1)) {
    if (arg === "--" || arg.startsWith("-")) continue;
    if (!url) url = arg; else target = arg;
  }
  break;
}
if (clone && target.includes(path.sep + ".paperclip-repositories" + path.sep) && process.env.PARALLEL_FIXTURE_DIR) {
  const dir = process.env.PARALLEL_FIXTURE_DIR;
  const name = decodeURIComponent(url.split("/").filter(Boolean).pop() || "repo");
  let delay = Number(process.env.PARALLEL_CLONE_DELAY_MS || 1000);
  try {
    const overrides = JSON.parse(process.env.PARALLEL_CLONE_DELAYS || "{}");
    if (Number.isFinite(Number(overrides[name]))) delay = Number(overrides[name]);
  } catch {}
  fs.mkdirSync(path.join(dir, "active"), { recursive: true });
  const active = path.join(dir, "active", String(process.pid));
  fs.appendFileSync(path.join(dir, "events.log"), JSON.stringify({
    event: "start", pid: process.pid, name, target: path.basename(target), at: Date.now(),
  }) + "\\n");
  fs.writeFileSync(active, String(process.pid));
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, delay);
  fs.rmSync(active, { force: true });
  fs.appendFileSync(path.join(dir, "events.log"), JSON.stringify({
    event: "end", pid: process.pid, name, target: path.basename(target), at: Date.now(),
  }) + "\\n");
}
const result = spawnSync(process.env.PARALLEL_REAL_GIT || "${REAL_GIT}", args, { stdio: "inherit", env: process.env });
process.exit(result.status ?? 1);
`;

const git = async (cwd: string, ...args: string[]) => (await exec(REAL_GIT, args, { cwd, env: {
  PATH: process.env.PATH, HOME: cwd, GIT_TERMINAL_PROMPT: "0", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture",
  GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid",
} })).stdout.trim();

const REPO_NAMES = ["one", "two", "three", "four", "five", "six"] as const;

async function origins(directory: string) {
  const paths = REPO_NAMES.map(name => path.join(directory, name));
  for (const repo of paths) {
    await fs.mkdir(repo);
    await git(repo, "init", "--initial-branch=main");
    await fs.writeFile(path.join(repo, "note"), path.basename(repo));
    await git(repo, "add", "note");
    await git(repo, "commit", "-m", "fixture");
  }
  const heads: Record<string, string> = {};
  for (let index = 0; index < REPO_NAMES.length; index += 1) {
    heads[REPO_NAMES[index]!] = await git(paths[index]!, "rev-parse", "HEAD");
  }
  const listener = net.createServer();
  listener.listen(0, "127.0.0.1");
  await once(listener, "listening");
  const port = (listener.address() as net.AddressInfo).port;
  listener.close();
  await once(listener, "close");
  const daemon = spawn(REAL_GIT, ["-c", "uploadpack.allowFilter=true", "daemon", "--export-all",
    `--base-path=${directory}`, "--listen=127.0.0.1", `--port=${port}`, "--verbose", ...paths], { stdio: ["ignore", "ignore", "pipe"] });
  try {
    await new Promise<void>((resolve, reject) => {
      daemon.once("error", reject);
      daemon.once("exit", code => reject(new Error(`Fixture Git daemon exited: ${code}`)));
      daemon.stderr.on("data", chunk => { if (String(chunk).includes("Ready to rumble")) resolve(); });
    });
    return { daemon, paths, heads, port, urls: REPO_NAMES.map(name => `git://127.0.0.1:${port}/${name}`) };
  } catch (error) {
    daemon.kill();
    throw error;
  }
}

function sandbox(remoteCwd: string, lease: EnvironmentLease, fixtureDir: string, binDir: string, delays: Record<string, number>) {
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
        env: { PATH: `${binDir}:${process.env.PATH}`, HOME: remoteCwd, TMPDIR: os.tmpdir(),
          PARALLEL_FIXTURE_DIR: fixtureDir, PARALLEL_REAL_GIT: REAL_GIT,
          PARALLEL_CLONE_DELAY_MS: String(CLONE_DELAY_MS), PARALLEL_CLONE_DELAYS: JSON.stringify(delays), ...input.env },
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

async function readEvents(fixtureDir: string) {
  const text = await fs.readFile(path.join(fixtureDir, "events.log"), "utf8").catch(() => "");
  return text.split("\n").filter(Boolean).map(line => JSON.parse(line) as {
    event: "start" | "end"; pid: number; name: string; target: string; at: number;
  });
}

function maxConcurrent(events: Awaited<ReturnType<typeof readEvents>>) {
  const ordered = [...events].sort((a, b) => a.at - b.at || (a.event === b.event ? 0 : a.event === "end" ? -1 : 1));
  let active = 0, max = 0;
  for (const event of ordered) {
    active += event.event === "start" ? 1 : -1;
    max = Math.max(max, active);
  }
  return max;
}

describe("parallel remote workspace repository preparation", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let directory: string;
  let binDir: string;
  let source: Awaited<ReturnType<typeof origins>>;
  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "parallel-repositories-")));
    binDir = path.join(directory, "bin");
    await fs.mkdir(binDir);
    await fs.writeFile(path.join(binDir, "git"), GIT_WRAPPER, { mode: 0o755 });
    database = await startEmbeddedPostgresTestDatabase("parallel-repositories-");
    db = createDb(database.connectionString);
    vi.stubEnv("DATABASE_URL", database.connectionString);
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
  }, 120_000);
  beforeEach(async () => { source = await origins(await fs.mkdtemp(path.join(directory, "origins-"))); });
  afterEach(async () => {
    if (source?.daemon.exitCode === null && source.daemon.signalCode === null) {
      const stopped = once(source.daemon, "exit");
      source.daemon.kill();
      await stopped;
    }
  });
  afterAll(async () => {
    if (db) await closeCheckpointDb(db, 1);
    await db?.$client.end();
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await fs.rm(directory, { recursive: true, force: true });
  });

  async function fresh(input: { urls: string[]; refs?: Array<string | null>; delays?: Record<string, number> }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID(), runId = randomUUID();
    const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(directory, companyId))), provider: "s3" as const };
    await db.insert(companies).values({ id: companyId, name: "TEST workspaces", issuePrefix: `P${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Fresh checkout", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const lease = row! as EnvironmentLease;
    const fixtureDir = await fs.realpath(await fs.mkdtemp(path.join(directory, "fixture-")));
    await fs.mkdir(path.join(fixtureDir, "active"), { recursive: true });
    const target = sandbox(await fs.mkdtemp(path.join(directory, "worker-")), lease, fixtureDir, binDir, input.delays ?? {});
    const repositories = input.urls.map((repoUrl, index) => {
      const id = randomUUID();
      const ref = input.refs?.[index] ?? null;
      return { id, projectWorkspaceId: id,
        relativePath: `.paperclip-repositories/${managedProjectCheckoutName({ id, repoUrl, repoRef: ref })}`,
        repoUrl, ref };
    });
    const workspace = await reserveRemoteWorkspace({ db, storage, companyId, issueId, agentId, runId, environmentId,
      projectId: null, projectWorkspaceId: null, existingWorkspaceId: null,
      source: { kind: "empty" as const, repositories } });
    const workspaceInput = { db, storage, runId, target, workspace, lease, deferInitialSave: true };
    return { input: workspaceInput, target, fixtureDir, repositories, companyId, issueId, agentId, environmentId };
  }

  async function settleInitialStaging(ready: Awaited<ReturnType<typeof prepareRemoteWorkspace>>, runId: string) {
    await joinInitialSave({ workspace: ready.workspace, runId }, readRemoteWorkspaceAuthority(ready.workspace.metadata)!);
  }

  it("clones four repositories concurrently and keeps their pins in source order", async () => {
    const fixture = await fresh({ urls: source.urls.slice(0, 4) });
    const started = performance.now();
    const ready = await prepareRemoteWorkspace(fixture.input);
    const elapsedMs = performance.now() - started;
    await settleInitialStaging(ready, fixture.input.runId);
    const events = await readEvents(fixture.fixtureDir);
    expect(events.filter(event => event.event === "start")).toHaveLength(4);
    // Sequential clones take the sum (4 s+); concurrent preparation takes one delay.
    expect(elapsedMs).toBeLessThan(3_000);
    expect(maxConcurrent(events)).toBe(4);
    const recipe = initialRecipe(ready.workspace)!;
    expect(recipe.repositories).toEqual(fixture.repositories.map((repo, index) => ({
      path: repo.relativePath, repositoryId: repo.id, repoUrl: repo.repoUrl,
      branch: "main", commit: source.heads[REPO_NAMES[index]!], clean: true,
    })));
  }, 120_000);

  it("keeps preparation of one repository unchanged", async () => {
    const fixture = await fresh({ urls: [source.urls[0]!] });
    const ready = await prepareRemoteWorkspace(fixture.input);
    await settleInitialStaging(ready, fixture.input.runId);
    const events = await readEvents(fixture.fixtureDir);
    expect(events.filter(event => event.event === "start")).toHaveLength(1);
    expect(maxConcurrent(events)).toBe(1);
    const repo = fixture.repositories[0]!;
    expect(initialRecipe(ready.workspace)!.repositories).toEqual([{
      path: repo.relativePath, repositoryId: repo.id, repoUrl: repo.repoUrl,
      branch: "main", commit: source.heads.one, clean: true,
    }]);
    expect(await git(path.join(ready.remoteRoot, repo.relativePath), "rev-parse", "HEAD")).toBe(source.heads.one);
  }, 120_000);

  it("bounds concurrent clones to four when more repositories are configured", async () => {
    const fixture = await fresh({ urls: source.urls });
    const started = performance.now();
    const ready = await prepareRemoteWorkspace(fixture.input);
    const elapsedMs = performance.now() - started;
    await settleInitialStaging(ready, fixture.input.runId);
    const events = await readEvents(fixture.fixtureDir);
    expect(events.filter(event => event.event === "start")).toHaveLength(6);
    expect(elapsedMs).toBeLessThan(5_000);
    expect(maxConcurrent(events)).toBe(4);
    expect(initialRecipe(ready.workspace)!.repositories.map(repo => repo.commit))
      .toEqual(REPO_NAMES.map(name => source.heads[name]));
  }, 120_000);

  it("reports the first repository failure with today's error text after other clones settle", async () => {
    const fixture = await fresh({
      urls: [source.urls[0]!, "git://127.0.0.1:1/absent", source.urls[2]!, source.urls[3]!],
      refs: ["missing-ref", null, null, null],
      delays: { one: 1_000, absent: 200, three: 1_000, four: 1_000 },
    });
    let failure: unknown;
    try { await prepareRemoteWorkspace(fixture.input); } catch (error) { failure = error; }
    expect(failure).toBeInstanceOf(Error);
    expect((failure as Error).message).toBe(
      "remote_workspace_operation_failed: operation=repository exit=1; " +
      "remote_workspace_repository_failed: stage=checkout_ref git=ref_not_found exit=128 program=git");
    // Every started clone settled before the rejection returned.
    expect(await fs.readdir(path.join(fixture.fixtureDir, "active"))).toEqual([]);
    const events = await readEvents(fixture.fixtureDir);
    expect(events.filter(event => event.event === "start")).toHaveLength(4);
    expect(events.filter(event => event.event === "end")).toHaveLength(4);
    const roots = await fs.readdir(path.join(fixture.target.remoteCwd, ".paperclip-workspaces"));
    for (const root of roots) {
      const repositoriesDir = path.join(fixture.target.remoteCwd, ".paperclip-workspaces", root, ".paperclip-repositories");
      const entries = await fs.readdir(repositoriesDir).catch(() => []);
      expect(entries.filter(entry => entry.includes(".preparing-"))).toEqual([]);
    }
  }, 120_000);
});
