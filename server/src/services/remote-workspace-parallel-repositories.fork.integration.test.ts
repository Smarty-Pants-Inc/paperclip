import { execFile, spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { symbols } from "pino";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeCheckpointDb, companies, createDb, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { logger } from "../middleware/logger.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { managedProjectCheckoutName } from "./managed-project-checkout-name.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "./remote-workspace-epoch-abandonment.js";
import { initialRecipe } from "./remote-workspace-initial-recipe.js";
import { joinInitialSave } from "./remote-workspace-initial-save.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace } from "./remote-workspaces.js";

const exec = promisify(execFile);
const REAL_GIT = "/usr/bin/git";
// A hang guard far above the normal event-driven run; never a performance bound.
const EVENT_HANG_GUARD_MS = 60_000;

// A real Git executable whose primary and additional clones wait at an event gate
// the test controls, then delegates to the system Git. It records "start"
// before waiting and records "end" only after the real Git process exits. The
// server still sees the real Git protocol, exit statuses, and error text.
const GIT_WRAPPER = `#!/usr/bin/env node
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const net = require("node:net");
const path = require("node:path");
const args = process.argv.slice(2);
const realGit = process.env.PARALLEL_REAL_GIT || "${REAL_GIT}";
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
const gated = clone
  && process.env.PARALLEL_FIXTURE_DIR && process.env.PARALLEL_GATE_SOCKET;
if (!gated) {
  const result = spawnSync(realGit, args, { stdio: "inherit", env: process.env });
  process.exit(result.status ?? 1);
}
const dir = process.env.PARALLEL_FIXTURE_DIR;
const name = decodeURIComponent(url.split("/").filter(Boolean).pop() || "repo");
const activeDir = path.join(dir, "active");
fs.mkdirSync(activeDir, { recursive: true });
const active = path.join(activeDir, String(process.pid));
fs.writeFileSync(active, String(process.pid));
const record = extra => ({ pid: process.pid, name, target: path.basename(target), at: Date.now(), ...extra });
const start = record({ event: "start" });
fs.appendFileSync(path.join(dir, "events.log"), JSON.stringify(start) + "\\n");
(async () => {
  const socket = net.connect(process.env.PARALLEL_GATE_SOCKET);
  socket.setEncoding("utf8");
  let buffer = "";
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("parallel_gate_release_timeout")), 110000);
    socket.on("connect", () => {
      socket.write(JSON.stringify(start) + "\\n");
    });
    socket.on("data", chunk => {
      buffer += chunk;
      if (!buffer.includes("release\\n")) return;
      clearTimeout(timer);
      resolve();
    });
    socket.on("error", error => {
      clearTimeout(timer);
      reject(error);
    });
  });
  const result = spawnSync(realGit, args, { stdio: "inherit", env: process.env });
  fs.rmSync(active, { force: true });
  const end = record({ event: "end", exitCode: result.status, signal: result.signal });
  fs.appendFileSync(path.join(dir, "events.log"), JSON.stringify(end) + "\\n");
  await new Promise(resolve => socket.end(JSON.stringify(end) + "\\n", resolve));
  process.exitCode = result.status ?? 1;
})().catch(error => {
  fs.rmSync(active, { force: true });
  process.stderr.write(String(error && error.stack || error) + "\\n");
  process.exitCode = 1;
});
`;

type CloneEvent = {
  event: "start" | "end";
  pid: number;
  name: string;
  target: string;
  at: number;
  exitCode?: number | null;
  signal?: string | null;
};

// One Unix-socket gate per test fixture. Each fake Git announces its start and
// blocks until this server writes "release"; after the real Git process exits
// it announces its end. Tests wait on these events with one hang-guard deadline.
class CloneGate {
  readonly events: CloneEvent[] = [];
  readonly probes: string[] = [];
  holdProbe?: (root: string) => boolean;
  private failures = 0;
  private opened = false;
  private readonly sockets = new Map<number, net.Socket>();
  private readonly waiters = new Set<() => void>();
  private constructor(private readonly server: net.Server, readonly socketPath: string) {}

  static async listen(socketPath: string) {
    const gate = new CloneGate(net.createServer(), socketPath);
    gate.server.on("connection", socket => gate.accept(socket));
    await new Promise<void>((resolve, reject) => {
      gate.server.once("error", reject);
      gate.server.listen(socketPath, () => {
        gate.server.off("error", reject);
        resolve();
      });
    });
    return gate;
  }

  private accept(socket: net.Socket) {
    socket.setEncoding("utf8");
    let buffer = "";
    socket.on("data", chunk => {
      buffer += chunk;
      for (;;) {
        const newline = buffer.indexOf("\n");
        if (newline < 0) break;
        const line = buffer.slice(0, newline);
        buffer = buffer.slice(newline + 1);
        if (!line) continue;
        const event = JSON.parse(line) as CloneEvent;
        this.events.push(event);
        if (event.event === "start") {
          this.sockets.set(event.pid, socket);
          if (this.opened) this.release(event);
        } else if (this.sockets.get(event.pid) === socket) this.sockets.delete(event.pid);
        this.notify();
      }
    });
    socket.on("error", () => undefined);
  }

  private notify() {
    for (const check of [...this.waiters]) check();
  }

  starts() {
    return this.events.filter(event => event.event === "start");
  }

  ends() {
    return this.events.filter(event => event.event === "end");
  }

  activeCount() {
    return this.starts().length - this.ends().length;
  }

  private waitFor<T>(description: string, predicate: () => T | null): Promise<T> {
    const immediate = predicate();
    if (immediate !== null) return Promise.resolve(immediate);
    return new Promise<T>((resolve, reject) => {
      let check = () => undefined;
      const timer = setTimeout(() => {
        this.waiters.delete(check);
        reject(new Error(`Timed out waiting for ${description}; events=${JSON.stringify(this.events)}`));
      }, EVENT_HANG_GUARD_MS);
      check = () => {
        const value = predicate();
        if (value === null) return;
        clearTimeout(timer);
        this.waiters.delete(check);
        resolve(value);
      };
      this.waiters.add(check);
    });
  }

  waitForStarts(count: number) {
    return this.waitFor(`at least ${count} clone starts`,
      () => this.starts().length >= count ? [...this.starts()] : null);
  }

  waitForEnd(pid: number) {
    return this.waitFor(`clone ${pid} end`, () => this.ends().find(event => event.pid === pid) ?? null);
  }

  release(starter: CloneEvent) {
    const socket = this.sockets.get(starter.pid);
    if (!socket) throw new Error(`clone ${starter.name} (${starter.pid}) is not waiting at the gate`);
    socket.write("release\n");
  }

  open() {
    this.opened = true;
    for (const socket of this.sockets.values()) socket.write("release\n");
  }

  async probed(root: string) {
    this.probes.push(root);
    this.notify();
    if (this.holdProbe?.(root)) await this.waitForFailure(1);
  }

  waitForHeldProbe() {
    return this.waitFor("held clone probe", () => this.probes.find(root => this.holdProbe?.(root)) ?? null);
  }

  commandFailed() {
    // Let the caller consume the real command rejection before releasing a paused probe.
    setImmediate(() => { this.failures++; this.notify(); });
  }

  waitForFailure(count: number) {
    return this.waitFor(`command failure ${count}`, () => this.failures >= count ? true : null);
  }

  async close() {
    for (const socket of this.sockets.values()) socket.destroy();
    this.sockets.clear();
    await new Promise<void>(resolve => this.server.close(() => resolve()));
  }
}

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

function sandbox(remoteCwd: string, lease: EnvironmentLease, fixtureDir: string, binDir: string, gateSocketPath: string, observer?: CloneGate) {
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
          PARALLEL_FIXTURE_DIR: fixtureDir, PARALLEL_GATE_SOCKET: gateSocketPath,
          PARALLEL_REAL_GIT: REAL_GIT, ...input.env },
        timeout: input.timeoutMs });
      if (stdout === '{"cloneRequired":true}') await observer?.probed(input.args![2]!);
      return { ...receipt, stdout, stderr, exitCode: 0 };
    } catch (error) {
      observer?.commandFailed();
      const { code, stdout, stderr } = error as { code?: number; stdout?: string; stderr?: string };
      return { ...receipt, exitCode: typeof code === "number" ? code : 1, stdout: stdout ?? "", stderr: stderr ?? "" };
    }
  } };
  return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: lease.provider, leaseId: lease.id,
    sandboxId: lease.providerLeaseId!, timeoutMs: 120_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
}

async function readEvents(fixtureDir: string) {
  const text = await fs.readFile(path.join(fixtureDir, "events.log"), "utf8").catch(() => "");
  return text.split("\n").filter(Boolean).map(line => JSON.parse(line) as CloneEvent);
}

function maxConcurrent(events: CloneEvent[]) {
  let active = 0, max = 0;
  for (const event of events) {
    active += event.event === "start" ? 1 : -1;
    max = Math.max(max, active);
  }
  return max;
}

function atLeastTwoStartsBeforeAnyEnd(events: CloneEvent[]) {
  let starts = 0;
  for (const event of events) {
    if (event.event === "end") return false;
    starts += 1;
    if (starts >= 2) return true;
  }
  return false;
}

describe("parallel remote workspace repository preparation", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let directory: string;
  let binDir: string;
  let source: Awaited<ReturnType<typeof origins>>;
  let gates: CloneGate[] = [];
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
    await Promise.all(gates.map(gate => gate.close()));
    gates = [];
  });
  afterAll(async () => {
    if (db) await closeCheckpointDb(db, 1);
    await db?.$client.end();
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await fs.rm(directory, { recursive: true, force: true });
  });

  async function fresh(input: { urls: string[]; refs?: Array<string | null>; primary?: string; primaryRef?: string }) {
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
    const gate = await CloneGate.listen(path.join(fixtureDir, "gate.sock"));
    gates.push(gate);
    const target = sandbox(await fs.mkdtemp(path.join(directory, "worker-")), lease, fixtureDir, binDir, gate.socketPath, gate);
    const repositories = input.urls.map((repoUrl, index) => {
      const id = randomUUID();
      const ref = input.refs?.[index] ?? null;
      return { id, projectWorkspaceId: id,
        relativePath: `.paperclip-repositories/${managedProjectCheckoutName({ id, repoUrl, repoRef: ref })}`,
        repoUrl, ref };
    });
    const workspace = await reserveRemoteWorkspace({ db, storage, companyId, issueId, agentId, runId, environmentId,
      projectId: null, projectWorkspaceId: null, existingWorkspaceId: null,
      source: input.primary ? { kind: "git" as const, repoUrl: input.primary, ref: input.primaryRef ?? null, repositories }
        : { kind: "empty" as const, repositories } });
    const workspaceInput = { db, storage, runId, target, workspace, lease, deferInitialSave: true };
    const workspaceParent = path.join(target.remoteCwd, ".paperclip-workspaces");
    return { input: workspaceInput, target, fixtureDir, gate, repositories, companyId, issueId, agentId, environmentId, storage, workspaceParent };
  }

  async function settleInitialStaging(ready: Awaited<ReturnType<typeof prepareRemoteWorkspace>>, runId: string) {
    await joinInitialSave({ workspace: ready.workspace, runId }, readRemoteWorkspaceAuthority(ready.workspace.metadata)!);
  }

  async function outcome(fixture: Awaited<ReturnType<typeof fresh>>, assertOwned?: () => Promise<void>) {
    return prepareRemoteWorkspace({ ...fixture.input, assertOwned }).then(async ready => {
      await settleInitialStaging(ready, fixture.input.runId);
      return null;
    }, (error: unknown) => error);
  }

  async function expectStagingGone(fixture: Awaited<ReturnType<typeof fresh>>) {
    const siblings = await fs.readdir(fixture.workspaceParent);
    expect(siblings.filter(name => name.includes(".staging-"))).toEqual([]);
  }

  const missingRef = "remote_workspace_operation_failed: operation=repository exit=1; " +
    "remote_workspace_repository_failed: stage=checkout_ref git=ref_not_found exit=128 program=git";

  it("puts no staged clone into place once ownership is lost after its clone ended", async () => {
    const fixture = await fresh({ primary: source.urls[0], urls: [source.urls[1]!] });
    const { gate } = fixture;
    const lost = new Error("ownership lost between clone and install");
    const result = outcome(fixture, async () => {
      if (gate.ends().some(event => event.name === "two")) throw lost;
    });
    const starts = await gate.waitForStarts(2);
    const other = starts.find(event => event.name === "two")!;
    gate.release(other);
    expect((await gate.waitForEnd(other.pid)).exitCode).toBe(0);
    gate.open();
    expect(await result).toBe(lost);
    await expectStagingGone(fixture);
    const roots = await fs.readdir(fixture.workspaceParent);
    expect(roots).toHaveLength(1);
    const final = path.join(fixture.workspaceParent, roots[0]!, fixture.repositories[0]!.relativePath);
    await expect(fs.lstat(final)).rejects.toHaveProperty("code", "ENOENT");
  }, 120_000);

  it("starts no early clone that is still being probed when the primary fails", async () => {
    const fixture = await fresh({ primary: source.urls[0], primaryRef: "missing", urls: [source.urls[1]!] });
    const { gate } = fixture;
    gate.holdProbe = root => root.includes(".staging-");
    const result = outcome(fixture);
    await gate.waitForHeldProbe();
    gate.open();
    expect(await result).toHaveProperty("message", "remote_workspace_operation_failed: operation=prepare exit=1; " +
      "remote_workspace_prepare_failed: stage=checkout_ref git=ref_not_found exit=128 program=git");
    expect(gate.starts().map(event => event.name)).toEqual(["one"]);
    await expectStagingGone(fixture);
  }, 120_000);

  it("checks ownership after the early probe and before starting Git", async () => {
    const fixture = await fresh({ primary: source.urls[0], urls: [source.urls[1]!] });
    const lost = new Error("owner_lost");
    fixture.gate.open();
    const error = await outcome(fixture, async () => {
      if (fixture.gate.probes.some(root => root.includes(".staging-"))) throw lost;
    });
    expect(error).toBe(lost);
    expect(fixture.gate.starts().map(event => event.name)).toEqual(["one"]);
    await expectStagingGone(fixture);
  }, 120_000);

  it("starts the task and logs only the error's name when the provider refuses to remove the staging folder", async () => {
    const fixture = await fresh({ primary: source.urls[0], urls: [source.urls[1]!] });
    const setting = `made-up-setting-${randomUUID()}`, runner = fixture.target.runner!, execute = runner.execute;
    // A provider's own error can repeat its settings.
    runner.execute = async input => {
      if (input.args?.some(arg => arg.includes("remote_workspace_repository_staging_cleanup_failed"))) {
        throw Object.assign(new Error(`refused for ${setting}`), { name: "ProviderError", config: { note: setting } });
      }
      return execute(input);
    };
    const logged: string[] = [];
    const log = (logger as unknown as Record<symbol, { write(line: string): unknown }>)[symbols.streamSym]!, write = log.write;
    log.write = function (line) { logged.push(line); return write.call(this, line); };
    try {
      fixture.gate.open();
      expect(await outcome(fixture)).toBeNull();
    } finally { log.write = write; }
    const lines = logged.filter(line => line.includes("Repository staging folder could not be removed"));
    expect(lines).toHaveLength(1);
    expect(JSON.parse(lines[0]!)).toMatchObject({ reason: "ProviderError", runId: fixture.input.runId });
    expect(logged.filter(line => line.includes(setting))).toEqual([]);
  }, 120_000);

  it("overlaps the primary with three clones and publishes all six clean at their configured commits", async () => {
    // Only main has this blob. Inspect missing objects without asking the promisor to fetch them.
    const blobs: string[] = [];
    for (const repo of source.paths.slice(0, 2)) {
      await git(repo, "branch", "selected");
      await fs.writeFile(path.join(repo, "default-only"), "not selected");
      await git(repo, "add", "default-only");
      await git(repo, "commit", "-m", "default only");
      blobs.push(await git(repo, "rev-parse", "HEAD:default-only"));
    }
    const fixture = await fresh({ primary: source.urls[0], primaryRef: "selected", urls: source.urls.slice(1), refs: ["selected"] });
    const preparation = prepareRemoteWorkspace(fixture.input);
    const first = await fixture.gate.waitForStarts(4);
    fixture.gate.open();
    const ready = await preparation;
    await settleInitialStaging(ready, fixture.input.runId);
    const events = await readEvents(fixture.fixtureDir);
    expect(first.map(event => event.name).sort()).toEqual(["four", "one", "three", "two"]);
    expect(maxConcurrent(events)).toBe(4);
    expect(events.filter(event => event.event === "start")).toHaveLength(6);
    await expectStagingGone(fixture);
    const roots = [ready.remoteRoot, ...fixture.repositories.map(repo => path.join(ready.remoteRoot, repo.relativePath))];
    for (const [index, root] of roots.entries()) {
      expect(await git(root, "rev-parse", "--show-toplevel")).toBe(root);
      expect(await git(root, "rev-parse", "HEAD")).toBe(source.heads[REPO_NAMES[index]!]);
      expect(await git(root, "status", "--porcelain")).toBe("");
      if (index < blobs.length) {
        const objects = await git(root, "rev-list", "--objects", "--missing=print", "origin/main");
        expect(objects.split("\n"), REPO_NAMES[index]).toContain(`?${blobs[index]}`);
      }
    }
  }, 120_000);

  it("rejects a staged clone whose place is tracked by the primary at the same URL", async () => {
    const fixture = await fresh({ primary: source.urls[0], urls: [source.urls[0]!] });
    const root = source.paths[0]!, place = fixture.repositories[0]!.relativePath;
    await fs.mkdir(path.join(root, place), { recursive: true });
    await fs.writeFile(path.join(root, place, "tracked"), "belongs to the primary");
    await git(root, "add", "-f", place);
    await git(root, "commit", "-m", "occupied");
    fixture.gate.open();
    const error = await outcome(fixture);
    expect(error, "the staged destination was already occupied").toBeInstanceOf(Error);
    expect(error).toHaveProperty("message", "remote_workspace_operation_failed: operation=repository exit=1; " +
      "remote_workspace_repository_failed: stage=inspect reason=repository_place_taken");
    expect(fixture.gate.starts()).toHaveLength(2);
    await expectStagingGone(fixture);
  }, 120_000);

  it("waits for started clones and reports the primary failure ahead of another failure", async () => {
    const fixture = await fresh({ primary: source.urls[0], primaryRef: "missing", urls: source.urls.slice(1, 3), refs: ["missing"] });
    const { gate } = fixture;
    const result = outcome(fixture).then(error => ({ error, active: gate.activeCount() }));
    const starts = await gate.waitForStarts(3);
    gate.release(starts.find(event => event.name === "two")!);
    await gate.waitForFailure(1);
    gate.release(starts.find(event => event.name === "one")!);
    await gate.waitForFailure(2);
    gate.open();
    const { error, active } = await result;
    await gate.waitForEnd(starts.find(event => event.name === "three")!.pid);
    expect(active).toBe(0);
    expect(error).toHaveProperty("message", "remote_workspace_operation_failed: operation=prepare exit=1; " +
      "remote_workspace_prepare_failed: stage=checkout_ref git=ref_not_found exit=128 program=git");
    await expectStagingGone(fixture);
  }, 120_000);

  it("stops the first early clone after its probe without hiding or retrying the second failure", async () => {
    const fixture = await fresh({ primary: source.urls[0], urls: source.urls.slice(1, 3), refs: [null, "missing"] });
    const { gate } = fixture;
    gate.holdProbe = root => root.includes(".staging-") && root.endsWith("/0");
    const result = outcome(fixture);
    const starts = await gate.waitForStarts(2);
    await gate.waitForHeldProbe();
    gate.release(starts.find(event => event.name === "three")!);
    await gate.waitForFailure(1);
    gate.open();
    expect(await result).toHaveProperty("message", missingRef);
    expect(gate.starts().map(event => event.name).sort()).toEqual(["one", "three"]);
    await expectStagingGone(fixture);
  }, 120_000);

  it("stops a later clone between probe and launch when its next sibling fails", async () => {
    const fixture = await fresh({ primary: source.urls[0], urls: source.urls.slice(1), refs: [null, null, null, null, "missing"] });
    const { gate } = fixture;
    gate.holdProbe = root => root.endsWith(fixture.repositories[3]!.relativePath);
    const result = outcome(fixture);
    const starts = await gate.waitForStarts(4);
    // Finish the primary first. The initial three are still at the gate, so five and six must start later.
    gate.release(starts.find(event => event.name === "one")!);
    await gate.waitForHeldProbe();
    gate.open();
    expect(await result).toHaveProperty("message", missingRef);
    expect(gate.starts().map(event => event.name).sort()).toEqual(["four", "one", "six", "three", "two"]);
    await expectStagingGone(fixture);
  }, 120_000);

  it("keeps the first real error in list order and starts no queued clone after failure", async () => {
    const fixture = await fresh({ primary: source.urls[0], urls: [source.urls[1]!, "git://127.0.0.1:1/absent", ...source.urls.slice(3)],
      refs: ["missing"] });
    const { gate } = fixture;
    const result = outcome(fixture);
    const starts = await gate.waitForStarts(4);
    gate.release(starts.find(event => event.name === "absent")!);
    await gate.waitForFailure(1);
    gate.open();
    expect(await result).toHaveProperty("message", missingRef);
    expect(gate.starts().map(event => event.name).sort()).toEqual(["absent", "four", "one", "two"]);
    await expectStagingGone(fixture);
  }, 120_000);

  it("clones four repositories concurrently and keeps their pins in source order", async () => {
    const fixture = await fresh({ urls: source.urls.slice(0, 4) });
    const preparation = prepareRemoteWorkspace(fixture.input);
    const started = await fixture.gate.waitForStarts(4);
    expect(started).toHaveLength(4);
    expect(fixture.gate.ends()).toHaveLength(0);
    expect(fixture.gate.activeCount()).toBe(4);
    for (const starter of started) {
      fixture.gate.release(starter);
      await fixture.gate.waitForEnd(starter.pid);
    }
    const ready = await preparation;
    await settleInitialStaging(ready, fixture.input.runId);
    const events = await readEvents(fixture.fixtureDir);
    expect(events.filter(event => event.event === "start")).toHaveLength(4);
    expect(events.filter(event => event.event === "end")).toHaveLength(4);
    expect(atLeastTwoStartsBeforeAnyEnd(events)).toBe(true);
    expect(maxConcurrent(events)).toBe(4);
    const recipe = initialRecipe(ready.workspace)!;
    expect(recipe.repositories).toEqual(fixture.repositories.map((repo, index) => ({
      path: repo.relativePath, repositoryId: repo.id, repoUrl: repo.repoUrl,
      branch: "main", commit: source.heads[REPO_NAMES[index]!], clean: true,
    })));
  }, 120_000);

  it("keeps preparation of one repository unchanged", async () => {
    const fixture = await fresh({ urls: [source.urls[0]!] });
    const preparation = prepareRemoteWorkspace(fixture.input);
    const started = await fixture.gate.waitForStarts(1);
    expect(started).toHaveLength(1);
    fixture.gate.release(started[0]!);
    await fixture.gate.waitForEnd(started[0]!.pid);
    const ready = await preparation;
    await settleInitialStaging(ready, fixture.input.runId);
    const events = await readEvents(fixture.fixtureDir);
    expect(events.filter(event => event.event === "start")).toHaveLength(1);
    expect(events.filter(event => event.event === "end")).toHaveLength(1);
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
    const preparation = prepareRemoteWorkspace(fixture.input);
    let started = await fixture.gate.waitForStarts(4);
    expect(started).toHaveLength(4);
    expect(fixture.gate.ends()).toHaveLength(0);
    expect(fixture.gate.activeCount()).toBe(4);
    const released = new Set<number>();
    const releaseOne = async (starter: CloneEvent) => {
      fixture.gate.release(starter);
      released.add(starter.pid);
      await fixture.gate.waitForEnd(starter.pid);
    };
    const eventIndex = (event: CloneEvent) => fixture.gate.events.indexOf(
      fixture.gate.events.find(candidate => candidate.event === event.event && candidate.pid === event.pid)!);
    await releaseOne(started[0]!);
    started = await fixture.gate.waitForStarts(5);
    expect(started).toHaveLength(5);
    expect(eventIndex(started[4]!)).toBeGreaterThan(eventIndex(fixture.gate.ends().find(event => event.pid === started[0]!.pid)!));
    await releaseOne(started[1]!);
    started = await fixture.gate.waitForStarts(6);
    expect(started).toHaveLength(6);
    expect(eventIndex(started[5]!)).toBeGreaterThan(eventIndex(fixture.gate.ends().find(event => event.pid === started[1]!.pid)!));
    for (const starter of started.slice(2)) {
      if (!released.has(starter.pid)) await releaseOne(starter);
    }
    const ready = await preparation;
    await settleInitialStaging(ready, fixture.input.runId);
    const events = await readEvents(fixture.fixtureDir);
    expect(events.filter(event => event.event === "start")).toHaveLength(6);
    expect(events.filter(event => event.event === "end")).toHaveLength(6);
    expect(atLeastTwoStartsBeforeAnyEnd(events)).toBe(true);
    expect(maxConcurrent(events)).toBe(4);
    expect(initialRecipe(ready.workspace)!.repositories.map(repo => repo.commit))
      .toEqual(REPO_NAMES.map(name => source.heads[name]));
  }, 120_000);

  it("reports the first repository failure with today's error text after other clones settle", async () => {
    const fixture = await fresh({
      urls: [source.urls[0]!, "git://127.0.0.1:1/absent", source.urls[2]!, source.urls[3]!],
      refs: ["missing-ref", null, null, null],
    });
    const outcome = prepareRemoteWorkspace(fixture.input).then(
      () => ({ failed: false as const }),
      error => ({ failed: true as const, error }),
    );
    const started = await fixture.gate.waitForStarts(4);
    expect(started).toHaveLength(4);
    expect(fixture.gate.ends()).toHaveLength(0);
    expect(fixture.gate.activeCount()).toBe(4);
    for (const name of ["absent", "one", "three", "four"]) {
      const starter = started.find(event => event.name === name);
      expect(starter, `start event for ${name}`).toBeDefined();
      fixture.gate.release(starter!);
      await fixture.gate.waitForEnd(starter!.pid);
    }
    const result = await outcome;
    expect(result.failed).toBe(true);
    const failure = result.failed ? result.error : null;
    expect(failure).toBeInstanceOf(Error);
    expect((failure as Error).message).toBe(
      "remote_workspace_operation_failed: operation=repository exit=1; " +
      "remote_workspace_repository_failed: stage=checkout_ref git=ref_not_found exit=128 program=git");
    // Every started clone settled before the rejection returned.
    expect(await fs.readdir(path.join(fixture.fixtureDir, "active"))).toEqual([]);
    const events = await readEvents(fixture.fixtureDir);
    expect(events.filter(event => event.event === "start")).toHaveLength(4);
    expect(events.filter(event => event.event === "end")).toHaveLength(4);
    expect(maxConcurrent(events)).toBe(4);
    const roots = await fs.readdir(path.join(fixture.target.remoteCwd, ".paperclip-workspaces"));
    for (const root of roots) {
      const repositoriesDir = path.join(fixture.target.remoteCwd, ".paperclip-workspaces", root, ".paperclip-repositories");
      const entries = await fs.readdir(repositoriesDir).catch(() => []);
      expect(entries.filter(entry => entry.includes(".preparing-"))).toEqual([]);
    }
  }, 120_000);

  it("prepares recovery repositories one at a time in source order", async () => {
    const fixture = await fresh({ urls: source.urls.slice(0, 3) });
    const first = prepareRemoteWorkspace(fixture.input);
    const firstStarted = await fixture.gate.waitForStarts(3);
    expect(firstStarted).toHaveLength(3);
    for (const starter of firstStarted) {
      fixture.gate.release(starter);
      await fixture.gate.waitForEnd(starter.pid);
    }
    const initial = await first;
    await settleInitialStaging(initial, fixture.input.runId);
    const readWorkspace = async () => (await db.select().from(executionWorkspaces)
      .where(eq(executionWorkspaces.id, fixture.input.workspace.id)))[0]!;
    const abandonedWorkspace = await readWorkspace();
    const authority = readRemoteWorkspaceAuthority(abandonedWorkspace.metadata)!;
    expect(authority.snapshotId).toBeNull();
    expect(authority.location).toBeTruthy();
    expect(initialRecipe(abandonedWorkspace)?.sealedAt).toEqual(expect.any(String));
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, fixture.input.runId));
    await db.transaction(async tx => {
      await abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId: fixture.companyId, workspaceId: fixture.input.workspace.id,
        runId: fixture.input.runId, epoch: authority.epoch, snapshotId: null, location: authority.location! });
    });
    await fs.writeFile(path.join(fixture.fixtureDir, "events.log"), "");
    fixture.gate.events.length = 0;

    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: fixture.companyId, agentId: fixture.agentId,
      nativeIssueId: fixture.issueId, runtimeMode: "native", status: "running" });
    const [leaseRow] = await db.insert(environmentLeases).values({ companyId: fixture.companyId,
      environmentId: fixture.environmentId, heartbeatRunId: runId, issueId: fixture.issueId,
      provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const lease = leaseRow! as EnvironmentLease;
    const target = sandbox(await fs.mkdtemp(path.join(directory, "recovery-")), lease,
      fixture.fixtureDir, binDir, fixture.gate.socketPath);
    const workspace = await reserveRemoteWorkspace({ db, storage: fixture.storage, companyId: fixture.companyId,
      issueId: fixture.issueId, agentId: fixture.agentId, runId, environmentId: fixture.environmentId,
      projectId: null, projectWorkspaceId: null, existingWorkspaceId: fixture.input.workspace.id, source: authority.source });
    const preparation = prepareRemoteWorkspace({ db, storage: fixture.storage, runId, target, workspace, lease });
    const expectedOrder = ["one", "two", "three"];
    for (let index = 0; index < expectedOrder.length; index += 1) {
      const starts = await fixture.gate.waitForStarts(index + 1);
      const starter = starts[index]!;
      expect(starter.name).toBe(expectedOrder[index]);
      fixture.gate.release(starter);
      await fixture.gate.waitForEnd(starter.pid);
    }
    const ready = await preparation;
    const events = await readEvents(fixture.fixtureDir);
    expect(events.filter(event => event.event === "start").map(event => event.name)).toEqual(expectedOrder);
    expect(events.filter(event => event.event === "end")).toHaveLength(3);
    expect(maxConcurrent(events)).toBe(1);
    expect(initialRecipe(ready.workspace)!.repositories.map(repo => repo.commit))
      .toEqual(expectedOrder.map(name => source.heads[name]));
  }, 120_000);
});
