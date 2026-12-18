// test-budget:allow-standalone-db: the first-save handoff must be observed in the real snapshot ledger while the upload is pending.
import { execFile, spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, companies, createDb, environmentLeases, environments, executionWorkspaceSnapshots,
  executionWorkspaces, heartbeatRuns, issues, workspaceOperations } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { managedProjectCheckoutName } from "./managed-project-checkout-name.js";
import { nativeWorkspaceExportPendingForLease } from "./native-runtime/native-workspace-finalization-state.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";

const exec = promisify(execFile);
const git = async (cwd: string, ...args: string[]) => (await exec("git", args, { cwd, env: {
  PATH: process.env.PATH, HOME: cwd, GIT_TERMINAL_PROMPT: "0", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture",
  GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid",
} })).stdout.trim();

async function origins(directory: string) {
  const paths = ["main", "one", "two"].map(name => path.join(directory, name));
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

// Execute the shipped archive helper, Git and provisioning commands in a private directory.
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

describe("first save of a new repository workspace", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let directory: string;
  let source: Awaited<ReturnType<typeof origins>>;
  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "initial-save-")));
    database = await startEmbeddedPostgresTestDatabase("initial-save-");
    db = createDb(database.connectionString);
    vi.stubEnv("DATABASE_URL", database.connectionString);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    source = await origins(directory);
  }, 120_000);
  afterAll(async () => {
    if (source?.daemon.exitCode === null && source.daemon.signalCode === null) {
      const stopped = once(source.daemon, "exit");
      source.daemon.kill();
      await stopped;
    }
    await db?.$client.end();
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await fs.rm(directory, { recursive: true, force: true });
  });

  async function fresh(network: boolean) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID(), runId = randomUUID();
    const store = createStorageService(createLocalDiskStorageProvider(path.join(directory, companyId)));
    const uploading = Promise.withResolvers<void>();
    const release = Promise.withResolvers<void>();
    const storage = { ...store, provider: "s3" as const, putFile: async (file: Parameters<typeof store.putFile>[0]) => {
      uploading.resolve();
      await release.promise;
      return store.putFile(file);
    } };
    await db.insert(companies).values({ id: companyId, name: "TEST workspaces", issuePrefix: `F${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Fresh checkout", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const lease = row! as EnvironmentLease;
    const target = sandbox(await fs.mkdtemp(path.join(directory, "worker-")), lease);
    const urls = network ? source.urls : source.paths;
    const repositories = urls.slice(1).map(repoUrl => {
      const id = randomUUID();
      const relativePath = `.paperclip-repositories/${managedProjectCheckoutName({ id, repoUrl, repoRef: "main" })}`;
      return { id, projectWorkspaceId: id, relativePath, repoUrl, ref: "main" };
    });
    const workspace = await reserveRemoteWorkspace({ db, storage, companyId, issueId, agentId, environmentId, runId,
      projectId: null, projectWorkspaceId: null, existingWorkspaceId: null,
      source: { kind: "git", repoUrl: urls[0]!, ref: "main", repositories } });
    const read = async () => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id)))[0]!;
    const input = { db, storage, runId, target, workspace, lease };
    return { input, read, uploading, release, repositories };
  }

  it.each([true, false])("hands off before upload only with reproducible network sources (network: %s)", async network => {
    const { input, read, uploading, release, repositories } = await fresh(network);
    const preparation = prepareRemoteWorkspace(input);
    // Observe which side reached the handoff first, without a clock threshold or delaying the provider.
    const first = await Promise.race([preparation.then(() => "ready"), uploading.promise.then(() => "upload")]);
    const pending = await nativeWorkspaceExportPendingForLease(db, input.lease).finally(() => release.resolve());
    const ready = await preparation;
    const state = readRemoteWorkspaceAuthority(ready.workspace.metadata)!;
    for (const repo of [ready.remoteRoot, ...repositories.map(r => path.join(ready.remoteRoot, r.relativePath))]) {
      expect(await fs.readFile(path.join(repo, "note"), "utf8")).toMatch(/^(main|one|two)$/);
    }
    await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {}, boundary: "final" });
    const [initial] = await db.select().from(executionWorkspaceSnapshots)
      .where(eq(executionWorkspaceSnapshots.executionWorkspaceId, input.workspace.id)).orderBy(executionWorkspaceSnapshots.generation);
    const [operation] = await db.select().from(workspaceOperations).where(eq(workspaceOperations.id, initial!.sourceOperationId));
    expect(initial).toMatchObject({ generation: 1, parentSnapshotId: null });
    expect(operation).toMatchObject({ status: "succeeded", metadata: { boundary: "initial", saveTiming: { outcome: "succeeded" } } });
    expect(operation!.metadata?.saveTiming).not.toHaveProperty("initialSeed");
    expect(pending).toBe(true);
    expect({ first, alreadySaved: state.snapshotId !== null }).toEqual(network
      ? { first: "ready", alreadySaved: false } : { first: "upload", alreadySaved: true });
  }, 120_000);
});
