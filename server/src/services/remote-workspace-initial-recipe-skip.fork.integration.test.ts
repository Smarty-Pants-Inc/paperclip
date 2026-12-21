// test-budget:allow-standalone-db: fork-only real git + snapshot ledger proof that an unchanged seed plus pinned clones records the recipe instead of archiving and uploading.
import { execFile, spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeCheckpointDb, companies, createDb, environmentLeases, environments, executionWorkspaceSnapshots,
  executionWorkspaces, heartbeatRuns, issues, workspaceOperations } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { managedProjectCheckoutName } from "./managed-project-checkout-name.js";
import { initialSaveDispatch } from "./remote-workspace-initial-save.js";
import { initialRecipe } from "./remote-workspace-initial-recipe.js";
import { createSavedWorkspaceLoader, prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";
import { createRemoteWorkspaceFiles } from "./remote-workspace-files.js";

const exec = promisify(execFile);
const git = async (cwd: string, ...args: string[]) => (await exec("git", args, { cwd, env: {
  PATH: process.env.PATH, HOME: cwd, GIT_TERMINAL_PROMPT: "0", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture",
  GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid",
} })).stdout.trim();

async function origins(directory: string) {
  const paths = ["main", "one"].map(name => path.join(directory, name));
  for (const repo of paths) {
    await fs.mkdir(repo);
    await git(repo, "init", "--initial-branch=main");
    await fs.writeFile(path.join(repo, "note"), path.basename(repo));
    await git(repo, "add", "note");
    await git(repo, "commit", "-m", "fixture");
  }
  const listener = net.createServer();
  listener.listen(0, "127.0.0.1");
  await once(listener, "listening");
  const port = (listener.address() as net.AddressInfo).port;
  listener.close();
  await once(listener, "close");
  const daemon = spawn("git", ["-c", "uploadpack.allowFilter=true", "daemon", "--export-all",
    `--base-path=${directory}`, "--listen=127.0.0.1", `--port=${port}`, "--verbose", ...paths], { stdio: ["ignore", "ignore", "pipe"] });
  try {
    await new Promise<void>((resolve, reject) => {
      daemon.once("error", reject);
      daemon.once("exit", code => reject(new Error(`Fixture Git daemon exited: ${code}`)));
      daemon.stderr.on("data", chunk => { if (String(chunk).includes("Ready to rumble")) resolve(); });
    });
    return { daemon, paths, urls: paths.map(repo => `git://127.0.0.1:${port}/${path.basename(repo)}`) };
  } catch (error) { daemon.kill(); throw error; }
}

function sandbox(remoteCwd: string, lease: EnvironmentLease): AdapterExecutionTarget {
  const transfer: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => {
    const results = [];
    for (const { operationId, files } of operations) {
      let bytesTransferred = 0;
      for (const file of files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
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
        env: { PATH: process.env.PATH, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env }, timeout: input.timeoutMs });
      return { ...receipt, stdout, stderr, exitCode: 0 };
    } catch (error) {
      const { code, stdout, stderr } = error as { code?: number; stdout?: string; stderr?: string };
      return { ...receipt, exitCode: typeof code === "number" ? code : 1, stdout: stdout ?? "", stderr: stderr ?? "" };
    }
  } };
  return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: lease.provider, leaseId: lease.id,
    sandboxId: lease.providerLeaseId!, timeoutMs: 120_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
}

async function countFiles(root: string): Promise<number> {
  let total = 0;
  for (const entry of await fs.readdir(root, { withFileTypes: true }).catch(() => [])) {
    total += entry.isDirectory() ? await countFiles(path.join(root, entry.name)) : 1;
  }
  return total;
}

describe("fresh workspace restore from its sealed recipe", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let directory: string;
  let source: Awaited<ReturnType<typeof origins>>;
  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "initial-recipe-skip-")));
    database = await startEmbeddedPostgresTestDatabase("initial-recipe-skip-");
    db = createDb(database.connectionString);
    vi.stubEnv("DATABASE_URL", database.connectionString);
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
  }, 180_000);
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

  async function fresh() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID(), runId = randomUUID();
    const storageRoot = path.join(directory, "objects", companyId);
    const store = createStorageService(createLocalDiskStorageProvider(storageRoot));
    const storage = { ...store, provider: "s3" as const };
    await db.insert(companies).values({ id: companyId, name: "TEST recipe workspaces", issuePrefix: `F${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Fresh checkout", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const lease = row! as EnvironmentLease;
    const target = sandbox(await fs.mkdtemp(path.join(directory, "worker-")), lease);
    const urls = source.urls;
    const repositories = urls.slice(1).map(repoUrl => {
      const id = randomUUID();
      const relativePath = `.paperclip-repositories/${managedProjectCheckoutName({ id, repoUrl, repoRef: "main" })}`;
      return { id, projectWorkspaceId: id, relativePath, repoUrl, ref: "main" };
    });
    const binding = { companyId, issueId, agentId, runId, environmentId };
    const workspace = await reserveRemoteWorkspace({ db, storage, ...binding, existingWorkspaceId: null,
      projectId: null, projectWorkspaceId: null,
      source: { kind: "git" as const, repoUrl: urls[0]!, ref: "main", repositories } });
    const read = async () => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id)))[0]!;
    return { input: { db, storage, runId, target, workspace, lease, deferInitialSave: true },
      read, storageRoot, binding, lease, companyId, issueId, agentId, environmentId };
  }

  async function readyToRun() {
    const fixture = await fresh();
    const ready = await prepareRemoteWorkspace(fixture.input);
    expect(initialRecipe(ready.workspace)).toMatchObject({ sealedAt: expect.any(String), operationId: expect.any(String) });
    expect(await initialSaveDispatch(db, ready.workspace, fixture.input.runId, "native", async () => {
      throw new Error("unexpected pre-turn save");
    })).toBe("overlap");
    return { ...fixture, ready };
  }

  it("records the sealed recipe as the restore point without archiving or uploading", async () => {
    const { input, read, ready, storageRoot, companyId } = await readyToRun();
    expect(await countFiles(storageRoot)).toBe(0);
    const saved = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    const workspace = await read();
    const recipe = initialRecipe(workspace)!;
    expect(recipe.publication).toMatchObject({ snapshotId: saved.snapshotId, state: "first_boundary", restorePoint: "recipe" });
    expect(recipe.publication?.restorePoint).toBe("recipe");
    expect(readRemoteWorkspaceAuthority(workspace.metadata)).toMatchObject({ snapshotId: saved.snapshotId, dirty: false, writerRunId: null });
    const [snapshot] = await db.select().from(executionWorkspaceSnapshots).where(and(
      eq(executionWorkspaceSnapshots.companyId, companyId), eq(executionWorkspaceSnapshots.id, saved.snapshotId)));
    expect(snapshot).toMatchObject({ status: "committed", objectKey: null, byteSize: null, key: null });
    expect(snapshot?.metadata).toMatchObject({ recipeRestorePoint: { schema: "paperclip.remote-workspace-recipe-restore-point.v1",
      recipeEpoch: recipe.epoch, recipeRunId: input.runId } });
    const operations = await db.select().from(workspaceOperations).where(and(
      eq(workspaceOperations.companyId, companyId), eq(workspaceOperations.executionWorkspaceId, workspace.id)));
    expect(operations.filter(op => op.phase === "remote_workspace_snapshot")).toHaveLength(1);
    expect(operations.find(op => op.id === recipe.operationId)?.metadata).toMatchObject({ recipeRestorePoint: expect.any(Object) });
    // The archive and upload path would have written an object to the controller bucket.
    expect(await countFiles(storageRoot)).toBe(0);
  }, 180_000);

  it("still runs the full save after one extra file is written outside the clones", async () => {
    const { input, read, ready, storageRoot, companyId } = await readyToRun();
    await fs.writeFile(path.join(ready.remoteRoot, "extra.txt"), "written by the turn");
    const saved = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    const workspace = await read();
    const recipe = initialRecipe(workspace)!;
    expect(recipe.publication).toEqual({ snapshotId: saved.snapshotId, state: "first_boundary" });
    const [snapshot] = await db.select().from(executionWorkspaceSnapshots).where(and(
      eq(executionWorkspaceSnapshots.companyId, companyId), eq(executionWorkspaceSnapshots.id, saved.snapshotId)));
    expect(snapshot).toMatchObject({ status: "committed" });
    expect(snapshot?.objectKey).toEqual(expect.any(String));
    expect(snapshot?.byteSize).toBeGreaterThan(0);
    expect(await countFiles(storageRoot)).toBeGreaterThan(0);
  }, 180_000);

  it("still runs the full save after a checkout moves off its pin", async () => {
    const { input, read, ready, storageRoot, companyId } = await readyToRun();
    await git(path.join(ready.remoteRoot, ".paperclip-repositories", (await fs.readdir(path.join(ready.remoteRoot, ".paperclip-repositories")))[0]!),
      "commit", "--allow-empty", "-m", "moved off pin");
    const saved = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    const workspace = await read();
    expect(initialRecipe(workspace)!.publication).toEqual({ snapshotId: saved.snapshotId, state: "first_boundary" });
    const [snapshot] = await db.select().from(executionWorkspaceSnapshots).where(and(
      eq(executionWorkspaceSnapshots.companyId, companyId), eq(executionWorkspaceSnapshots.id, saved.snapshotId)));
    expect(snapshot?.objectKey).toEqual(expect.any(String));
    expect(await countFiles(storageRoot)).toBeGreaterThan(0);
  }, 180_000);

  it("opens a recipe-only restore point through the saved-workspace loader and Files", async () => {
    const { input, read, ready, storageRoot, companyId } = await readyToRun();
    const saved = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    expect(await countFiles(storageRoot)).toBe(0);
    const workspace = await read();
    const recipe = initialRecipe(workspace)!;
    expect(recipe.publication).toMatchObject({ snapshotId: saved.snapshotId, restorePoint: "recipe" });
    const nested = recipe.repositories.find(pin => pin.path !== ".")!;
    const loadSavedWorkspace = createSavedWorkspaceLoader(db, input.storage);
    const loaded = await loadSavedWorkspace({ companyId, workspaceId: input.workspace.id, snapshotId: saved.snapshotId });
    try {
      expect(await fs.readFile(path.join(loaded.root, "note"), "utf8")).toBe("main");
      expect(await fs.readFile(path.join(loaded.root, nested.path, "note"), "utf8")).toBe("one");
    } finally { await loaded.cleanup(); }
    const files = await createRemoteWorkspaceFiles(db, { loadSavedWorkspace }).open({ companyId, workspaceId: input.workspace.id });
    expect(files?.source.kind).toBe("saved");
    try {
      expect(await files!.read("note", { maxBytes: 1024 })).toEqual(Buffer.from("main"));
      expect(await files!.read(`${nested.path}/note`, { maxBytes: 1024 })).toEqual(Buffer.from("one"));
      const listed = await files!.list({ mode: "all", limit: 100, offset: 0, maxScannedEntries: 500, maxDepth: 5 });
      expect(listed.entries.map(entry => entry.relativePath)).toEqual(expect.arrayContaining(["note", ".paperclip-repositories"]));
      const nestedFiles = await files!.list({ relativePath: nested.path, mode: "all", limit: 100, offset: 0, maxScannedEntries: 500, maxDepth: 5 });
      expect(nestedFiles.entries.map(entry => entry.relativePath)).toEqual(expect.arrayContaining([`${nested.path}/note`]));
    } finally { await files!.close(); }
  }, 180_000);

  it("restores a new run from the recipe by re-cloning every pin", async () => {
    const { input, read, ready, storageRoot, binding, lease } = await readyToRun();
    const first = initialRecipe(ready.workspace)!;
    const saved = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    expect(await countFiles(storageRoot)).toBe(0);
    const savedWorkspace = await read();
    expect(initialRecipe(savedWorkspace)!.publication).toMatchObject({ snapshotId: saved.snapshotId, restorePoint: "recipe" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, input.runId));
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, lease.id));
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: binding.companyId, agentId: binding.agentId,
      nativeIssueId: binding.issueId, runtimeMode: "native", status: "running" });
    const [row] = await db.insert(environmentLeases).values({ companyId: binding.companyId, environmentId: binding.environmentId,
      heartbeatRunId: runId, issueId: binding.issueId, provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const nextLease = row! as EnvironmentLease;
    const nextTarget = sandbox(await fs.mkdtemp(path.join(directory, "replacement-")), nextLease);
    const workspace = await reserveRemoteWorkspace({ db, storage: input.storage, ...binding, runId,
      projectId: null, projectWorkspaceId: null, existingWorkspaceId: savedWorkspace.id,
      source: readRemoteWorkspaceAuthority(savedWorkspace.metadata)!.source });
    const second = await prepareRemoteWorkspace({ db, storage: input.storage, runId, workspace, target: nextTarget,
      lease: nextLease, deferInitialSave: true });
    const restored = initialRecipe(second.workspace)!;
    expect(restored).toMatchObject({ runId, sealedAt: expect.any(String) });
    expect(restored.publication).toBeUndefined();
    expect(restored.epoch).toBeGreaterThan(first.epoch);
    expect(restored.repositories).toEqual(first.repositories);
    for (const pin of first.repositories) {
      const cwd = path.join(second.remoteRoot, pin.path);
      expect(await git(cwd, "rev-parse", "HEAD")).toBe(pin.commit);
      expect((await git(cwd, "branch", "--show-current")) || null).toBe(pin.branch);
      expect(await git(cwd, "status", "--porcelain")).toBe("");
    }
    expect(await countFiles(storageRoot)).toBe(0);
  }, 180_000);
});
