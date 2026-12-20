// test-budget:allow-standalone-db: fork-only caught RED for skipping the save of an unchanged pinned repository; real PostgreSQL and a local git fixture.
import { execFile, spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeCheckpointDb, companies, createDb, environmentLeases, environments, executionWorkspaces,
  heartbeatRuns, issues } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { managedProjectCheckoutName } from "./managed-project-checkout-name.js";
import { initialRecipe } from "./remote-workspace-initial-recipe.js";
import { getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } from "./remote-workspace-snapshot-storage.js";
import { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";

const exec = promisify(execFile);
const git = async (cwd: string, ...args: string[]) => (await exec("git", args, { cwd, env: {
  PATH: process.env.PATH, HOME: cwd, GIT_TERMINAL_PROMPT: "0", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture",
  GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid",
} })).stdout.trim();

// One real local repository served over loopback Git. No outside network is used.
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

// Execute the shipped archive helper and Git commands in a private directory.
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

type ManifestEntry = { type: string; path: string; repoUrl?: string; commit?: string; size?: number; sha256?: string };
type WorkspaceArchiveManifest = { schema: string; entries: ManifestEntry[]; excluded: string[] };

describe("save of a pristine pinned repository", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let directory: string;
  let source: Awaited<ReturnType<typeof origins>>;
  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pristine-pinned-save-")));
    database = await startEmbeddedPostgresTestDatabase("pristine-pinned-save-");
    db = createDb(database.connectionString);
    vi.stubEnv("DATABASE_URL", database.connectionString);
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

  async function fresh(nested = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID(), runId = randomUUID();
    const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(directory, companyId))), provider: "s3" as const };
    await db.insert(companies).values({ id: companyId, name: "TEST pristine workspaces", issuePrefix: `P${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Pristine pinned checkout", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const lease = row! as EnvironmentLease;
    const target = sandbox(await fs.mkdtemp(path.join(directory, "worker-")), lease);
    const nestedRepository = nested ? (() => {
      const id = randomUUID(), repoUrl = source.urls[1]!;
      return [{ id, projectWorkspaceId: id, repoUrl, ref: "main",
        relativePath: `.paperclip-repositories/${managedProjectCheckoutName({ id, repoUrl, repoRef: "main" })}` }];
    })() : undefined;
    const workspace = await reserveRemoteWorkspace({ db, storage, companyId, issueId, agentId, runId, environmentId,
      existingWorkspaceId: null, projectId: null, projectWorkspaceId: null,
      source: { kind: "git", repoUrl: source.urls[0]!, ref: "main", branchMode: "create", branchName: "task-branch",
        ...(nestedRepository ? { repositories: nestedRepository } : {}) } });
    const read = async () => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id)))[0]!;
    const input = { db, storage, runId, issueId, lease, target, workspace, deferInitialSave: true };
    return { input, read, companyId };
  }

  async function readManifest(input: Awaited<ReturnType<typeof fresh>>["input"], snapshotId: string) {
    const reference = await getWorkspaceSnapshot(db, { companyId: input.workspace.companyId, workspaceId: input.workspace.id, snapshotId });
    expect(reference).not.toBeNull();
    const archivePath = path.join(directory, `archive-${snapshotId}.pcws`);
    await loadWorkspaceSnapshotArchive({ storage: input.storage, reference: reference!, targetPath: archivePath });
    const bytes = await fs.readFile(archivePath);
    expect(bytes.subarray(0, 6).toString()).toBe("PCWS1\n");
    const manifestBytes = bytes.readUInt32BE(6);
    return JSON.parse(bytes.subarray(10, 10 + manifestBytes).toString("utf8")) as WorkspaceArchiveManifest;
  }

  it("reclones unchanged pinned repositories instead of uploading their files", async () => {
    const { input, read } = await fresh(true);
    const ready = await prepareRemoteWorkspace(input);
    const pins = initialRecipe(ready.workspace)!.repositories;
    expect(pins).toHaveLength(2);
    expect(pins[0]).toMatchObject({ path: ".", branch: "task-branch" });
    expect(pins[1]!.path).toMatch(/^\.paperclip-repositories\//);
    for (const pin of pins) {
      const repo = path.join(ready.remoteRoot, pin.path);
      expect(await git(repo, "rev-parse", "HEAD")).toBe(pin.commit);
      expect(await git(repo, "status", "--porcelain=v1", "--untracked-files=normal")).toBe("");
    }

    // The run changes nothing in either cloned repository. Its save must not carry
    // their files or Git state; it records only how to clone each again at its pin.
    const saved = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    const manifest = await readManifest(input, saved.snapshotId);
    const expected = pins.map(pin => ({ type: "reclone", path: pin.path, repoUrl: pin.repoUrl, commit: pin.commit }));
    const reclones = manifest.entries.filter(entry => entry.type === "reclone");
    expect(reclones).toEqual(expect.arrayContaining(expected));
    expect(reclones).toHaveLength(expected.length);
    expect(manifest.entries).toHaveLength(expected.length);
  }, 120_000);

  it("still saves a repository whole when one file changed", async () => {
    const { input, read } = await fresh();
    const ready = await prepareRemoteWorkspace(input);
    const changed = "changed by the run\n";
    await fs.writeFile(path.join(ready.remoteRoot, "note"), changed);

    const saved = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    const manifest = await readManifest(input, saved.snapshotId);
    expect(manifest.entries.find(entry => entry.path === "note")).toMatchObject({ type: "file",
      size: Buffer.byteLength(changed), sha256: createHash("sha256").update(changed).digest("hex") });
    expect(manifest.entries.find(entry => entry.path === ".git/HEAD")).toMatchObject({ type: "file" });
    expect(manifest.entries.some(entry => entry.type === "reclone")).toBe(false);
  }, 120_000);
});
