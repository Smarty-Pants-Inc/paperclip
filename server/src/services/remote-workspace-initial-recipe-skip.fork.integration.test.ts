// Fork: exercise the fork's recipe-only restore point, private GitHub access and Files scratch bounds.
// test-budget:allow-standalone-db: fork-only real git + snapshot ledger proof that an unchanged seed plus pinned clones records the recipe instead of archiving and uploading.
import { execFile, spawn } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import https from "node:https";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeCheckpointDb, companies, companyMemberships, connectionGrants, createDb, environmentLeases, environments,
  executionWorkspaceSnapshots, executionWorkspaces, heartbeatRuns, issues, toolApplications, toolConnectionInstalls,
  toolConnections, workspaceOperations } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { managedProjectCheckoutName } from "./managed-project-checkout-name.js";
import { initialSaveDispatch } from "./remote-workspace-initial-save.js";
import { writeConnectionCredential } from "./connection-credentials.js";
import { INITIAL_RECIPE, initialRecipe, RECIPE_RESTORE_POINT_SCHEMA } from "./remote-workspace-initial-recipe.js";
import { createSavedWorkspaceLoader, prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";
import { createRemoteWorkspaceFiles } from "./remote-workspace-files.js";

const exec = promisify(execFile);
const git = async (cwd: string, ...args: string[]) => (await exec("git", args, { cwd, env: {
  PATH: process.env.PATH, HOME: cwd, GIT_TERMINAL_PROMPT: "0", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture",
  GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid",
} })).stdout.trim();

type OriginFixture = {
  daemon?: ReturnType<typeof spawn>;
  server?: https.Server;
  paths: string[];
  urls: string[];
  certPath?: string;
  stats: { requests: number; bytesWritten: number };
  setThrottle: (bytesPerSecond: number) => void;
};

async function stopOrigins(origins: OriginFixture) {
  if (origins.daemon && origins.daemon.exitCode === null && origins.daemon.signalCode === null) {
    const stopped = once(origins.daemon, "exit");
    origins.daemon.kill();
    await stopped;
  }
  if (origins.server) {
    const server = origins.server;
    origins.server = undefined;
    await new Promise<void>(resolve => server.close(() => resolve()));
  }
}

async function certificate(directory: string) {
  const keyPath = path.join(directory, "key.pem"), certPath = path.join(directory, "cert.pem");
  await fs.mkdir(directory, { recursive: true });
  await exec("openssl", ["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", keyPath, "-out", certPath,
    "-days", "2", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1,DNS:localhost",
    "-addext", "basicConstraints=critical,CA:TRUE"], { cwd: directory, env: { PATH: process.env.PATH, HOME: directory }, timeout: 30_000 });
  return { key: await fs.readFile(keyPath, "utf8"), cert: await fs.readFile(certPath, "utf8"), certPath };
}

/** Real git smart HTTP behind a local https server, so only https recipe pins have a reachable origin. */
async function httpsOrigins(directory: string, options: { bigMain?: number } = {}): Promise<OriginFixture> {
  const reposRoot = path.join(directory, "repos");
  await fs.mkdir(reposRoot, { recursive: true });
  const paths = ["main", "one"].map(name => path.join(reposRoot, name));
  for (const [index, repo] of paths.entries()) {
    await fs.mkdir(repo);
    await git(repo, "init", "--initial-branch=main");
    await fs.writeFile(path.join(repo, "note"), path.basename(repo));
    if (index === 0 && options.bigMain) await fs.writeFile(path.join(repo, "large.bin"), randomBytes(options.bigMain));
    await git(repo, "add", ".");
    await git(repo, "commit", "-m", "fixture");
  }
  const tls = await certificate(path.join(directory, "tls"));
  const stats = { requests: 0, bytesWritten: 0 };
  let throttle = 0;
  const server = https.createServer({ key: tls.key, cert: tls.cert }, (req, res) => {
    stats.requests++;
    const socket = req.socket;
    const recordWritten = () => { stats.bytesWritten = Math.max(stats.bytesWritten, socket.bytesWritten); };
    const incoming = new URL(req.url ?? "/", "https://127.0.0.1");
    const child = spawn("git", ["http-backend"], { env: {
      PATH: process.env.PATH, HOME: directory, GIT_PROJECT_ROOT: reposRoot, GIT_HTTP_EXPORT_ALL: "1",
      PATH_INFO: decodeURIComponent(incoming.pathname), REQUEST_METHOD: req.method ?? "GET",
      QUERY_STRING: incoming.search.replace(/^\?/, ""), CONTENT_TYPE: req.headers["content-type"] ?? "",
      CONTENT_LENGTH: req.headers["content-length"] ?? "", REMOTE_ADDR: "127.0.0.1", REMOTE_USER: "fixture",
      ...(req.headers["git-protocol"] ? { HTTP_GIT_PROTOCOL: String(req.headers["git-protocol"]) } : {}),
    }, stdio: ["pipe", "pipe", "pipe"] });
    const chunks: Buffer[] = [], errors: Buffer[] = [];
    let clientGone = false;
    child.stdout.on("data", chunk => chunks.push(chunk));
    child.stderr.on("data", chunk => errors.push(chunk));
    child.on("close", async code => {
      if (clientGone) return;
      if (code !== 0) { res.writeHead(500); res.end(Buffer.concat(errors)); return; }
      const output = Buffer.concat(chunks), split = output.indexOf("\r\n\r\n");
      if (split < 0) { res.writeHead(500); res.end(); return; }
      let status = 200; const headers: Record<string, string> = {};
      for (const line of output.subarray(0, split).toString("utf8").split("\r\n")) {
        const index = line.indexOf(":");
        if (index < 0) continue;
        const name = line.slice(0, index).trim(), value = line.slice(index + 1).trim();
        if (name.toLowerCase() === "status") status = Number.parseInt(value, 10) || 200;
        else if (!/^(transfer-encoding|connection|content-length)$/i.test(name)) headers[name] = value;
      }
      const body = output.subarray(split + 4);
      res.writeHead(status, headers);
      const limit = throttle;
      if (!limit || body.length < 64 * 1024) { res.end(body); recordWritten(); return; }
      const step = 32 * 1024;
      for (let offset = 0; offset < body.length; offset += step) {
        if (clientGone || res.destroyed || res.socket?.destroyed) return;
        const slice = body.subarray(offset, offset + step);
        res.write(slice);
        recordWritten();
        await new Promise(resolve => setTimeout(resolve, Math.max(1, Math.floor((slice.length / limit) * 1000))));
      }
      res.end();
      recordWritten();
    });
    req.on("aborted", () => { clientGone = true; child.kill("SIGKILL"); });
    res.on("close", () => { clientGone = true; if (!res.writableEnded) child.kill("SIGKILL"); });
    req.pipe(child.stdin);
  });
  await new Promise<void>((resolve, reject) => { server.once("error", reject); server.listen(0, "127.0.0.1", () => resolve()); });
  const port = (server.address() as net.AddressInfo).port;
  return { server, paths, urls: paths.map(repo => `https://127.0.0.1:${port}/${path.basename(repo)}`),
    certPath: tls.certPath, stats, setThrottle: (bytesPerSecond: number) => { throttle = bytesPerSecond; } };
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
        env: { PATH: process.env.PATH, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...(process.env.GIT_SSL_CAINFO ? { GIT_SSL_CAINFO: process.env.GIT_SSL_CAINFO } : {}), ...input.env }, timeout: input.timeoutMs });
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
  let source: OriginFixture;
  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "initial-recipe-skip-")));
    database = await startEmbeddedPostgresTestDatabase("initial-recipe-skip-");
    db = createDb(database.connectionString);
    vi.stubEnv("DATABASE_URL", database.connectionString);
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
  }, 180_000);
  beforeEach(async () => {
    source = await httpsOrigins(await fs.mkdtemp(path.join(directory, "origins-")));
    if (source.certPath) vi.stubEnv("GIT_SSL_CAINFO", source.certPath);
  });
  afterEach(async () => { if (source) await stopOrigins(source); });
  afterAll(async () => {
    if (db) await closeCheckpointDb(db, 1);
    await db?.$client.end();
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await fs.rm(directory, { recursive: true, force: true });
  });

  async function fresh(urls = source.urls) {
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

  async function rewriteRecipeRepos(input: { workspaceId: string; companyId: string; snapshotId: string },
    rewrite: (repoUrl: string, index: number) => string) {
    const [workspace] = await db.select().from(executionWorkspaces).where(and(
      eq(executionWorkspaces.companyId, input.companyId), eq(executionWorkspaces.id, input.workspaceId))).limit(1);
    const recipe = initialRecipe(workspace!)!;
    const repositories = recipe.repositories.map((pin, index) => ({ ...pin, repoUrl: rewrite(pin.repoUrl, index) }));
    await db.update(executionWorkspaces).set({ metadata: { ...workspace!.metadata, [INITIAL_RECIPE]: { ...recipe, repositories } } })
      .where(eq(executionWorkspaces.id, input.workspaceId));
    const digest = createHash("sha256").update(JSON.stringify({ schema: RECIPE_RESTORE_POINT_SCHEMA,
      repositories, provisions: recipe.provisions, seedId: recipe.seedId })).digest("hex");
    await db.update(executionWorkspaceSnapshots).set({ sha256: digest, manifestDigest: digest }).where(and(
      eq(executionWorkspaceSnapshots.companyId, input.companyId), eq(executionWorkspaceSnapshots.id, input.snapshotId)));
  }

  async function addManagedGitHubGrant(fixture: Awaited<ReturnType<typeof fresh>>, tokenValue: string) {
    const responsibleUserId = randomUUID();
    await db.update(heartbeatRuns).set({ responsibleUserId }).where(eq(heartbeatRuns.id, fixture.input.runId));
    await db.insert(companyMemberships).values({ companyId: fixture.companyId, principalType: "user",
      principalId: responsibleUserId, status: "active", membershipRole: "member" });
    const applicationId = randomUUID(), connectionId = randomUUID(), grantId = randomUUID();
    await db.insert(toolApplications).values({ id: applicationId, companyId: fixture.companyId,
      name: `github-oauth-${applicationId}`, type: "mcp_http" });
    const stored = await writeConnectionCredential(db, { companyId: fixture.companyId,
      connectionName: `github-oauth-${connectionId}`, configPath: "oauth.access_token", label: "GitHub OAuth token",
      value: tokenValue, ownerUserId: responsibleUserId });
    await db.insert(toolConnections).values({ id: connectionId, companyId: fixture.companyId, applicationId,
      name: `github-oauth-${connectionId}`, uid: `github-oauth-${connectionId}`, transport: "mcp_remote",
      authKind: "oauth", status: "active", enabled: true, credentialPolicy: "per_user",
      config: { sourceTemplateKey: "github" } });
    await db.insert(toolConnectionInstalls).values({ companyId: fixture.companyId, connectionId,
      targetType: "company", targetId: fixture.companyId });
    await db.insert(connectionGrants).values({ id: grantId, companyId: fixture.companyId, connectionId, kind: "user",
      subjectUserId: responsibleUserId, status: "active", credentialSecretRefs: [{ configPath: "oauth.access_token",
        secretId: stored.secret.id, versionSelector: "latest" }], providerTenant: {
        github: { userId: `gh-${responsibleUserId}`, login: "owner-login", installationCount: 1, repositoryCount: 2,
          repositorySelection: "selected", installationIds: ["1"], installationOwnerLogins: ["owner-login"] },
        oauth: { accessTokenExpiresAt: "2099-01-01T00:00:00.000Z", refreshedAt: "2099-01-01T00:00:00.000Z" } } });
    return { grantId, connectionId, responsibleUserId };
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

  it("refuses a recipe larger than the Files scratch limit with too_large and removes its scratch", async () => {
    await stopOrigins(source);
    source = await httpsOrigins(await fs.mkdtemp(path.join(directory, "origins-big-")), { bigMain: 4 * 1024 * 1024 });
    vi.stubEnv("GIT_SSL_CAINFO", source.certPath!);
    const { input, read, storageRoot, companyId } = await readyToRun();
    const saved = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    expect(await countFiles(storageRoot)).toBe(0);
    const scratchRoot = await fs.mkdtemp(path.join(directory, "files-scratch-"));
    const previousTmp = process.env.TMPDIR;
    vi.stubEnv("TMPDIR", scratchRoot);
    source.setThrottle(512 * 1024);
    source.stats.bytesWritten = 0;
    try {
      const loader = createSavedWorkspaceLoader(db, input.storage, { limits: { maxArchiveBytes: 256 * 1024, maxScratchBytes: 8 * 1024 * 1024 } });
      const failure = await loader({ companyId, workspaceId: input.workspace.id, snapshotId: saved.snapshotId }).then(() => null, error => error);
      expect(failure).toMatchObject({ status: 422, details: { code: "too_large" } });
      expect(await fs.readdir(scratchRoot)).toEqual([]);
      expect(source.stats.bytesWritten).toBeGreaterThan(0);
    } finally {
      if (previousTmp === undefined) delete process.env.TMPDIR; else vi.stubEnv("TMPDIR", previousTmp);
    }
  }, 180_000);

  it("refuses http and git recipe pins without making a network connection", async () => {
    const { input, read, companyId } = await readyToRun();
    const saved = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    let connections = 0;
    const listener = net.createServer(socket => { connections++; socket.destroy(); });
    listener.listen(0, "127.0.0.1");
    await once(listener, "listening");
    const port = (listener.address() as net.AddressInfo).port;
    const loader = createSavedWorkspaceLoader(db, input.storage);
    try {
      for (const scheme of ["http", "git"]) {
        await rewriteRecipeRepos({ workspaceId: input.workspace.id, companyId, snapshotId: saved.snapshotId },
          (_url, index) => `${scheme}://127.0.0.1:${port}/${index === 0 ? "main" : "one"}`);
        connections = 0;
        const scratchRoot = await fs.mkdtemp(path.join(directory, `pin-${scheme}-`));
        const previousTmp = process.env.TMPDIR;
        vi.stubEnv("TMPDIR", scratchRoot);
        try {
          const failure = await loader({ companyId, workspaceId: input.workspace.id, snapshotId: saved.snapshotId })
            .then(() => null, error => error);
          expect(failure).toBeInstanceOf(Error);
          expect(connections).toBe(0);
          expect(await fs.readdir(scratchRoot)).toEqual([]);
        } finally {
          if (previousTmp === undefined) delete process.env.TMPDIR; else vi.stubEnv("TMPDIR", previousTmp);
        }
      }
    } finally {
      await new Promise<void>(resolve => listener.close(() => resolve()));
    }
  }, 180_000);

  it("opens a private GitHub recipe with a live managed grant and names the repository when access is missing", async () => {
    const fixture = await readyToRun();
    const { input, read, storageRoot, companyId } = fixture;
    const saved = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    expect(await countFiles(storageRoot)).toBe(0);
    const recipe = initialRecipe(await read())!;
    const token = `gh-private-${randomUUID()}`;
    const githubUrls = recipe.repositories.map((_pin, index) => `https://github.com/acme/${index === 0 ? "private-repo" : "private-one"}`);
    await rewriteRecipeRepos({ workspaceId: input.workspace.id, companyId, snapshotId: saved.snapshotId },
      (_url, index) => githubUrls[index]!);
    const repositoryMapping = Object.fromEntries(recipe.repositories.map((_pin, index) => [
      index === 0 ? "acme/private-repo" : "acme/private-one", source.paths[index]!]));
    const realGitBin = await fs.access("/usr/bin/git").then(() => "/usr/bin/git",
      async () => (await exec("sh", ["-c", "command -v git"], { env: { PATH: process.env.PATH } })).stdout.trim());
    const shimDirectory = await fs.mkdtemp(path.join(directory, "git-shim-"));
    const logFile = path.join(shimDirectory, "git.log");
    const shim = String.raw`#!/usr/bin/env node
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const path = require("node:path");
const realGit = ${JSON.stringify(realGitBin)};
const expectedToken = ${JSON.stringify(token)};
const mapping = ${JSON.stringify(repositoryMapping)};
const logFile = ${JSON.stringify(logFile)};
const args = process.argv.slice(2);
const cwd = process.cwd();
const log = entry => fs.appendFileSync(logFile, JSON.stringify(entry) + "\n");
let repoDir = cwd;
for (let i = 0; i < args.length; i++) if (args[i] === "-C" && args[i + 1]) repoDir = path.resolve(cwd, args[i + 1]);
const configCount = Number(process.env.GIT_CONFIG_COUNT ?? 0);
let header = "";
for (let i = 0; i < configCount; i++) {
  const key = process.env["GIT_CONFIG_KEY_" + i] ?? "";
  const value = process.env["GIT_CONFIG_VALUE_" + i] ?? "";
  if (/^http\..*\.extraheader$/i.test(key) || /^http\.extraheader$/i.test(key)) header = value;
}
const authorized = header === "Authorization: Basic " + Buffer.from("x-access-token:" + expectedToken).toString("base64");
const githubKey = value => {
  const match = /^https:\/\/(?:www\.)?github\.com\/([^\/?#]+)\/([^\/?#]+?)(?:\.git)?\/?$/i.exec(value);
  return match ? (match[1] + "/" + match[2]).toLowerCase() : null;
};
const originUrl = dir => {
  const result = spawnSync(realGit, ["-C", dir, "config", "--get", "remote.origin.url"], { encoding: "utf8" });
  return (result.stdout || "").trim();
};
if (args.includes("fetch") && args.includes("origin")) {
  const url = originUrl(repoDir);
  const key = githubKey(url);
  if (key) {
    const local = mapping[key] ?? null;
    const commit = args[args.length - 1];
    log({ command: "fetch", args, url, authorized, local, tokenInArgv: args.some(part => part.includes(expectedToken)) || url.includes(expectedToken) });
    if (!local || !authorized) { process.stderr.write("fatal: Authentication failed for '" + url + "'\n"); process.exit(128); }
    const forward = ["-C", repoDir, "fetch", "--quiet", "--depth", "1", "--no-tags", local, commit];
    const result = spawnSync(realGit, forward, { stdio: "inherit", env: { ...process.env, GIT_ALLOW_PROTOCOL: "file", GIT_CONFIG_COUNT: "0" } });
    process.exit(result.status ?? 1);
  }
}
if (args.includes("clone")) {
  const url = args.find(part => /^https:\/\/(?:www\.)?github\.com\//i.test(part));
  if (url) {
    log({ command: "clone", args, url, authorized, tokenInArgv: args.some(part => part.includes(expectedToken)) || url.includes(expectedToken) });
    process.stderr.write("fatal: Authentication failed for '" + url + "'\n");
    process.exit(128);
  }
}
const result = spawnSync(realGit, args, { stdio: "inherit" });
process.exit(result.status ?? 1);
`;
    await fs.writeFile(path.join(shimDirectory, "git"), shim, { mode: 0o755 });
    const previousPath = process.env.PATH ?? "";
    vi.stubEnv("PATH", `${shimDirectory}:${previousPath}`);
    try {
      const loadSavedWorkspace = createSavedWorkspaceLoader(db, input.storage);
      const noGrant = await createRemoteWorkspaceFiles(db, { loadSavedWorkspace })
        .open({ companyId, workspaceId: input.workspace.id }).then(() => null, error => error);
      expect(noGrant).toMatchObject({ status: 422 });
      expect(noGrant.message).toContain("acme/private-repo");
      expect(noGrant.message).toContain("needs GitHub access");
      expect(noGrant.message).not.toContain("remote_workspace_snapshot_unavailable");
      await fs.writeFile(logFile, "");
      await addManagedGitHubGrant(fixture, token);
      const files = await createRemoteWorkspaceFiles(db, { loadSavedWorkspace }).open({ companyId, workspaceId: input.workspace.id });
      expect(files?.source.kind).toBe("saved");
      try {
        expect(await files!.read("note", { maxBytes: 1024 })).toEqual(Buffer.from("main"));
        const nested = recipe.repositories.find(pin => pin.path !== ".")!;
        expect(await files!.read(`${nested.path}/note`, { maxBytes: 1024 })).toEqual(Buffer.from("one"));
        const listed = await files!.list({ mode: "all", limit: 100, offset: 0, maxScannedEntries: 500, maxDepth: 5 });
        expect(listed.entries.map(entry => entry.relativePath)).toEqual(expect.arrayContaining(["note", ".paperclip-repositories"]));
        const nestedFiles = await files!.list({ relativePath: nested.path, mode: "all", limit: 100, offset: 0, maxScannedEntries: 500, maxDepth: 5 });
        expect(nestedFiles.entries.map(entry => entry.relativePath)).toEqual(expect.arrayContaining([`${nested.path}/note`]));
      } finally { await files!.close(); }
      const entries = (await fs.readFile(logFile, "utf8")).trim().split("\n").filter(Boolean).map(line => JSON.parse(line));
      const fetches = entries.filter(entry => entry.command === "fetch");
      expect(fetches.length).toBeGreaterThanOrEqual(2);
      expect(fetches.map(entry => entry.url).sort()).toEqual([...githubUrls].sort());
      expect(fetches.every(entry => entry.authorized && !entry.tokenInArgv)).toBe(true);
    } finally {
      vi.stubEnv("PATH", previousPath);
    }
  }, 180_000);
});
