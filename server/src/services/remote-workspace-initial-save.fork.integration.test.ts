// test-budget:allow-standalone-db: the first-save handoff must be observed in the real snapshot ledger while the upload is pending.
import { execFile, fork, spawn } from "node:child_process";
import { createRequire } from "node:module";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import { createServer } from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { and, eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, onTestFinished, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, agentTaskSessions, agentWakeupRequests, authUsers, closeCheckpointDb, companies, companyMemberships, createDb, environmentLeases,
  environments, executionWorkspaceSnapshots, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issueRecoveryActions, issues, nativeRunFinalizations,
  projects, projectWorkspaces, runIdentityContexts, workspaceOperations } from "@paperclipai/db";
import { buildProjectMentionHref, type Environment, type EnvironmentLease } from "@paperclipai/shared";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { admitOnlyLiveRunCalls, withLiveRunCallAdmission } from "../http/live-run-call-admission.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { managedProjectCheckoutName } from "./managed-project-checkout-name.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { toExecutionWorkspace } from "./execution-workspaces.js";
import { heartbeatService } from "./heartbeat.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { dispatchInitialSaveWithEvent } from "./heartbeat/runtime-execution.js";
import { createPluginWorkerManager } from "./plugin-worker-manager.js";
import { assignedWorkSweep } from "./recovery/assigned-work-sweep.js";
import { deliverReconciledExecutions } from "./execution-recovery-resolution.js";
import { readFreshWorkspaceReadiness, verifyRetryWorkspace } from "./fresh-workspace-continuation.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { requestTaskRetry } from "./task-retry.js";
import { resolveRemoteWorkspaceSource } from "./heartbeat/remote-workspace-source.js";
import { loadNativeRunnerCheckpoint, registerNativeRunnerCheckpoint } from "./native-runtime/native-runner-checkpoint.js";
import { nativeWorkspaceExportPendingForLease, nativeWorkspaceExportPendingForResource } from "./native-runtime/native-workspace-finalization-state.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "./remote-workspace-epoch-abandonment.js";
import { initialSaveDispatch, joinInitialSave } from "./remote-workspace-initial-save.js";
import { initialRecipe, newInitialRecipe, pinnedInitialSource } from "./remote-workspace-initial-recipe.js";
import { reusableSandboxReplacementPlan } from "./reusable-sandbox-resume-replacement.js";
import { createSavedWorkspaceLoader, prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";

const exec = promisify(execFile);
function gate() {
  let resolve!: () => void;
  const promise = new Promise<void>(open => { resolve = open; });
  return { promise, resolve };
}
const git = async (cwd: string, ...args: string[]) => (await exec("git", args, { cwd, env: {
  PATH: process.env.PATH, HOME: cwd, GIT_TERMINAL_PROMPT: "0", GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture",
  GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid",
} })).stdout.trim();

async function origins(directory: string) {
  const paths = ["main", "one", "two", "later"].map(name => path.join(directory, name));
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

  async function identitySnapshot(companyId: string, issueId: string) {
    const [issue] = await db.select({ responsible: issues.responsibleUserId, origin: issues.originIdentityContextId,
      continuation: issues.continuationIdentityContextId, assignee: issues.assigneeAgentId,
      generation: issues.conversationSessionGeneration, execution: issues.executionRunId,
    }).from(issues).where(eq(issues.id, issueId));
    return { issue,
      sessions: await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.companyId, companyId)),
      identities: await db.select().from(runIdentityContexts).where(eq(runIdentityContexts.companyId, companyId)),
      runs: await db.select({ id: heartbeatRuns.id, session: heartbeatRuns.nativeSessionId, owner: heartbeatRuns.responsibleUserId,
        identity: heartbeatRuns.activeIdentityContextId, before: heartbeatRuns.sessionIdBefore, after: heartbeatRuns.sessionIdAfter,
      }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)).orderBy(heartbeatRuns.id),
      wakes: await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)) };
  }

  async function seedContinuation(input: { companyId: string; issueId: string; agentId: string }, runId: string) {
    const { companyId, issueId, agentId } = input;
    const responsibleUserId = `test-owner-${randomUUID()}`, id = randomUUID(), nativeSessionId = randomUUID();
    await db.insert(runIdentityContexts).values({ id, companyId, runId, revision: 1, responsibleUserId,
      cause: "assignment", correlationId: randomUUID(), acceptedAt: new Date() });
    await db.update(issues).set({ responsibleUserId, originIdentityContextId: id, continuationIdentityContextId: id,
      executionRunId: runId }).where(eq(issues.id, issueId));
    await db.update(heartbeatRuns).set({ responsibleUserId, activeIdentityContextId: id, nativeSessionId,
      sessionIdBefore: "existing-provider-session", sessionIdAfter: "existing-provider-session" }).where(eq(heartbeatRuns.id, runId));
    await db.insert(agentTaskSessions).values({ companyId, agentId, taskKey: issueId, lastRunId: runId,
      adapterType: "paperclip_runner", sessionParamsJson: { sessionId: "existing-provider-session", nativeSessionId } });
    const before = await identitySnapshot(companyId, issueId);
    expect(before.issue).toMatchObject({ responsible: responsibleUserId, continuation: id });
    expect(before.sessions).toHaveLength(1);
    expect(before.wakes).toHaveLength(0);
    return before;
  }

  async function fresh(network: boolean, configuredProject = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID(), runId = randomUUID();
    const store = createStorageService(createLocalDiskStorageProvider(path.join(directory, companyId)));
    const uploading = gate();
    const release = gate();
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
    const urls = (network ? source.urls : source.paths).slice(0, 3);
    const repositories = urls.slice(1).map(repoUrl => {
      const id = randomUUID();
      const relativePath = `.paperclip-repositories/${managedProjectCheckoutName({ id, repoUrl, repoRef: "main" })}`;
      return { id, projectWorkspaceId: id, relativePath, repoUrl, ref: "main" };
    });
    const binding = { companyId, issueId, agentId, runId };
    const configured = async () => {
      const projectId = randomUUID();
      await db.insert(projects).values({ id: projectId, companyId, name: "Three checkouts" });
      const [primary] = await db.insert(projectWorkspaces).values(urls.map((repoUrl, index) => ({
        companyId, projectId, repoUrl, name: `Repository ${index}`, sourceType: "git_repo" as const, isPrimary: index === 0,
      }))).returning();
      const projectWorkspaceId = primary!.id;
      await db.update(issues).set({ projectId, projectWorkspaceId }).where(eq(issues.id, issueId));
      // Resolve the task's configured project directly, without an explicit selection override.
      const resolved = await resolveRemoteWorkspaceSource(db, { ...binding, projectId, projectWorkspaceId,
        responsibleUserId: null, branchName: "task-branch", branchMode: "create" });
      if (resolved.authority !== "remote") throw new Error("Expected a remote project checkout");
      return resolved;
    };
    const configuredSource = configuredProject ? await configured() : {
      projectId: null, projectWorkspaceId: null, source: { kind: "git" as const, repoUrl: urls[0]!, ref: "main", repositories } };
    const workspace = await reserveRemoteWorkspace({ db, storage, ...binding, environmentId, existingWorkspaceId: null,
      projectId: configuredSource.projectId, projectWorkspaceId: configuredSource.projectWorkspaceId, source: configuredSource.source });
    const read = async () => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id)))[0]!;
    const input = { db, storage, runId, target, workspace, lease, deferInitialSave: true };
    return { input, read, uploading, release, repositories, companyId, issueId, agentId, environmentId };
  }

  // Pins govern setup, not work after dispatch. The turn's commits exist only on the worker.
  async function saveTurnCommits(root: string, input: Parameters<typeof saveRemoteWorkspace>[0]) {
    const authority = readRemoteWorkspaceAuthority(input.workspace.metadata)!;
    const commits = [];
    for (const relative of [".", ...authority.source.repositories!.map(repo => repo.relativePath)]) {
      const cwd = path.join(root, relative);
      const parent = await git(cwd, "rev-parse", "HEAD");
      await git(cwd, "switch", "-c", "turn-work");
      await fs.writeFile(path.join(cwd, "note"), input.runId);
      await git(cwd, "commit", "-m", "turn edit", "--", "note");
      commits.push({ relative, parent, head: await git(cwd, "rev-parse", "HEAD") });
    }
    const saved = await saveRemoteWorkspace(input);
    expect(saved.snapshotId).not.toBe(authority.snapshotId);
    const archive = await createSavedWorkspaceLoader(db, input.storage)({ companyId: input.workspace.companyId,
      workspaceId: input.workspace.id, snapshotId: saved.snapshotId });
    try {
      for (const { relative, parent, head } of commits) {
        const cwd = path.join(archive.root, relative);
        expect(await git(cwd, "branch", "--show-current")).toBe("turn-work");
        expect(await git(cwd, "rev-parse", "HEAD")).toBe(head);
        expect(await git(cwd, "rev-parse", "HEAD^")).toBe(parent);
        expect(await git(cwd, "show", "HEAD:note")).toBe(input.runId);
      }
    } finally { await archive.cleanup(); }
    return saved;
  }

  it("elects an isolated git_worktree from a configured project and publishes the turn's own commits", async () => {
    const { input, read, release } = await fresh(true, true);
    expect(input.workspace).toMatchObject({ mode: "isolated_workspace", strategyType: "git_worktree",
      projectId: expect.any(String), projectWorkspaceId: expect.any(String) });
    release.resolve();
    const ready = await prepareRemoteWorkspace(input);
    const receipt = initialRecipe(ready.workspace)!;
    expect(receipt).toMatchObject({ sealedAt: expect.any(String), operationId: expect.any(String) });
    expect(receipt.repositories).toHaveLength(3);
    expect(receipt.repositories[0]).toMatchObject({ path: ".", branch: "task-branch", repositoryId: input.workspace.projectWorkspaceId });
    expect(receipt.repositories.slice(1).every(r => r.path.startsWith(".paperclip-repositories/"))).toBe(true);
    expect(ready.reference).toMatchObject({ state: "prepared", snapshotId: null });
    expect(await initialSaveDispatch(db, ready.workspace, input.runId, "native", async () => {
      throw new Error("unexpected pre-turn save");
    })).toBe("overlap");
    const saved = await saveTurnCommits(ready.remoteRoot, { ...input, workspace: await read(), assertOwned: async () => {} });
    expect(initialRecipe(await read())?.publication).toEqual({ snapshotId: saved.snapshotId, state: "first_boundary" });
  }, 120_000);

  it("stores only a credential-free source identity and still matches the same repository on recovery", async () => {
    const { input, read, issueId, environmentId } = await fresh(true);
    const token = randomUUID();
    const repoUrl = `https://x-access-token:${token}@example.invalid/org/project.git?auth=${token}#${token}`;
    const commit = await git(source.paths[0]!, "rev-parse", "HEAD");
    const repositoryId = randomUUID();
    const authority = readRemoteWorkspaceAuthority(input.workspace.metadata)!;
    const recipe = newInitialRecipe(input.workspace, issueId, { ...authority, location: { environmentId, leaseId: input.lease.id,
      providerLeaseId: input.lease.providerLeaseId!, remoteCwd: "/workspaces/fixture" } },
    [{ repositoryId, path: ".", repoUrl, commit, branch: "main", clean: true }], []);
    expect(JSON.stringify(recipe).includes(token)).toBe(false);
    await db.update(executionWorkspaces).set({ metadata: { ...input.workspace.metadata,
      remoteWorkspaceInitialRecipe: { ...recipe, sealedAt: new Date().toISOString() } } }).where(eq(executionWorkspaces.id, input.workspace.id));
    const stored = initialRecipe(await read())!;
    expect(stored.repositories[0]!.repoUrl).toBe("https://example.invalid/org/project");
    const original = { kind: "git" as const, repoUrl, ref: "main" };
    expect(pinnedInitialSource(stored, original, [], repositoryId)).toHaveProperty("ref", commit);
    expect(pinnedInitialSource(stored, { ...original, repoUrl: "https://example.invalid/org/project/" }, [], repositoryId))
      .toHaveProperty("ref", commit);
    expect(() => pinnedInitialSource(stored, original, [], randomUUID())).toThrow("remote_workspace_initial_source_unavailable");
  });

  it.each(["native", "legacy"] as const)("uses the resolved runtime at dispatch: %s", async mode => {
    const { input, read, uploading, release } = await fresh(true);
    // This is how new tasks reach preparation: the default mode is not the selected runtime.
    await db.update(heartbeatRuns).set({ runtimeMode: "legacy", runtimeModeResolvedAt: null }).where(eq(heartbeatRuns.id, input.runId));
    const ready = await prepareRemoteWorkspace(input);
    const dispatch = initialSaveDispatch(db, ready.workspace, input.runId, mode, async () => {
      await saveRemoteWorkspace({ ...input, workspace: ready.workspace, boundary: "initial", assertOwned: async () => {} });
    });
    try {
      if (mode === "native") {
        expect(await dispatch).toBe("overlap");
        // Only inventory may run beside this edit. The first body walk must see it.
        await fs.writeFile(path.join(ready.remoteRoot, "first-turn"), "changed");
      } else {
        await Promise.race([uploading.promise, dispatch]);
      }
      expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBeNull();
    } finally { release.resolve(); }
    if (mode === "legacy") {
      expect(await dispatch).toBe("joined");
      expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toEqual(expect.any(String));
    }
    const final = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    const workspace = await read();
    expect(workspace.metadata?.remoteWorkspaceInitialRecipe).toMatchObject({ runId: input.runId, clearedAt: expect.any(String),
      publication: { state: mode === "native" ? "first_boundary" : "pre_turn" } });
    expect(readRemoteWorkspaceAuthority(workspace.metadata)).toMatchObject({ snapshotId: final.snapshotId, dirty: false });
  }, 120_000);

  it.each(["warm", "replacement"] as const)("keeps the first edit offline and out of the session directory: %s", async mode => {
    const { input, companyId, agentId, issueId, environmentId, repositories, read, release } = await fresh(true);
    const ready = await prepareRemoteWorkspace(input);
    const receipt = initialRecipe(ready.workspace)!;
    expect(await initialSaveDispatch(db, ready.workspace, input.runId, "native", async () => {
      throw new Error("unexpected pre-turn save");
    })).toBe("overlap");
    const nested = repositories[0]!.relativePath;
    // The external spool is outside the task root. Only the root runtime path is reserved;
    // a user's directory with the same basename lower in the tree must survive.
    const session = "a".repeat(64);
    const spool = path.join(directory, ".paperclip-pi-spool", session);
    const runtime = path.join(ready.remoteRoot, ".paperclip-runtime", "paperclip-runner", "sessions", session,
      "runner", "pi-sessions", session);
    for (const folder of [spool, runtime]) {
      await fs.mkdir(folder, { recursive: true });
      await fs.writeFile(path.join(folder, "not-a-session.txt"), "runtime fixture");
    }
    await fs.mkdir(path.join(ready.remoteRoot, "notes", ".paperclip-pi-spool"), { recursive: true });
    for (const file of ["notes/.paperclip-pi-spool/ready", `${nested}/first-edit`]) {
      await fs.writeFile(path.join(ready.remoteRoot, file), "first turn");
    }
    release.resolve();
    const final = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    const snapshot = await createSavedWorkspaceLoader(db, input.storage)({ companyId, workspaceId: input.workspace.id, snapshotId: final.snapshotId });
    try {
      const top = await fs.readdir(snapshot.root);
      expect(top).not.toContain(".paperclip-runtime");
      expect(top).not.toContain(".paperclip-pi-spool");
      expect(await fs.readFile(path.join(snapshot.root, "notes/.paperclip-pi-spool/ready"), "utf8")).toBe("first turn");
      expect(await fs.readFile(path.join(snapshot.root, nested, "first-edit"), "utf8")).toBe("first turn");
    } finally { await snapshot.cleanup(); }
    const stopped = once(source.daemon, "exit");
    source.daemon.kill();
    await stopped;
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, input.runId));
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "boat", providerLeaseId: mode === "warm" ? input.lease.providerLeaseId : `test-${runId}`, status: "active" }).returning();
    const lease = row! as EnvironmentLease;
    const target = sandbox(mode === "warm" ? ready.remoteRoot : await fs.mkdtemp(path.join(directory, "replacement-")), lease);
    const workspace = await reserveRemoteWorkspace({ db, storage: input.storage, companyId, issueId, agentId, environmentId, runId,
      projectId: null, projectWorkspaceId: null, existingWorkspaceId: input.workspace.id,
      source: readRemoteWorkspaceAuthority(input.workspace.metadata)!.source });
    const second = await prepareRemoteWorkspace({ db, storage: input.storage, runId, workspace, target, lease, deferInitialSave: true });
    expect(second.remoteRoot === ready.remoteRoot).toBe(mode === "warm");
    expect(await fs.readFile(path.join(second.remoteRoot, nested, "first-edit"), "utf8")).toBe("first turn");
    expect(initialRecipe(second.workspace)).toMatchObject({ operationId: receipt.operationId,
      publication: { state: "first_boundary", snapshotId: final.snapshotId } });
    expect(await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id))).toHaveLength(1);
  }, 120_000);

  it("does not strand a running operation if the controller dies before recording inventory", async () => {
    const { input, read, release, companyId } = await fresh(true);
    const home = await fs.mkdtemp(path.join(directory, "stage-crash-"));
    const worker = fork(new URL("../__tests__/helpers/initial-workspace-handoff.fork.test-worker.ts", import.meta.url), [], {
      execArgv: ["--import", createRequire(import.meta.url).resolve("tsx")],
      env: { NODE_ENV: "test", TSX_DISABLE_CACHE: "1", PATH: process.env.PATH, TMPDIR: os.tmpdir(), HOME: home, PAPERCLIP_HOME: home,
        PAPERCLIP_SECRETS_MASTER_KEY: process.env.PAPERCLIP_SECRETS_MASTER_KEY },
      stdio: ["ignore", "ignore", "ignore", "ipc"],
    });
    const exit = once(worker, "exit");
    try {
      const message = once(worker, "message");
      worker.send({ connectionString: database.connectionString, home, workspace: input.workspace, lease: input.lease, runId: input.runId });
      expect((await Promise.race([message, exit]))[0]).toBe("inventory");
      expect(initialRecipe(await read())?.sealedAt).toEqual(expect.any(String));
    } finally {
      if (worker.exitCode === null && worker.signalCode === null) worker.kill("SIGKILL");
      await exit;
    }
    // Same exclusion as inspectFallback: any running operation prevents recovery.
    const blocking = await db.select({ phase: workspaceOperations.phase }).from(workspaceOperations).where(and(
      eq(workspaceOperations.companyId, companyId), eq(workspaceOperations.executionWorkspaceId, input.workspace.id),
      eq(workspaceOperations.status, "running")));
    expect(blocking).toEqual([]);
    const [reservation] = await db.select().from(workspaceOperations).where(eq(workspaceOperations.executionWorkspaceId, input.workspace.id));
    expect(reservation).toMatchObject({ phase: "remote_workspace_initial_reservation", status: "succeeded",
      metadata: { inventory: { state: "abandoned", reason: "reply_unconfirmed" } } });
    expect(await nativeWorkspaceExportPendingForLease(db, input.lease)).toBe(true);
    release.resolve();
    const workspace = await read();
    const authority = readRemoteWorkspaceAuthority(workspace.metadata)!;
    const target = sandbox(authority.location!.remoteCwd, input.lease);
    const saved = await saveRemoteWorkspace({ ...input, workspace, target, assertOwned: async () => {} });
    expect(saved.generation).toBe(1);
    expect(await nativeWorkspaceExportPendingForLease(db, input.lease)).toBe(false);
  }, 120_000);

  it("recovers an expired unused reservation without reopening it or losing the held files", async () => {
    const { input, read, release } = await fresh(true);
    const ready = await prepareRemoteWorkspace(input);
    await joinInitialSave({ ...input, workspace: ready.workspace }, readRemoteWorkspaceAuthority(ready.workspace.metadata)!);
    // Simulate the ledger after retention of an old empty candidate. No object was uploaded or removed.
    const [prior] = await db.update(executionWorkspaceSnapshots).set({ status: "deleted" }).where(and(
      eq(executionWorkspaceSnapshots.executionWorkspaceId, input.workspace.id), eq(executionWorkspaceSnapshots.status, "pending"))).returning();
    expect(prior).toMatchObject({ objectKey: null, generation: 1 });
    expect(await nativeWorkspaceExportPendingForLease(db, input.lease)).toBe(true);
    release.resolve();
    const saved = await saveRemoteWorkspace({ ...input, workspace: ready.workspace, assertOwned: async () => {} });
    expect(saved.generation).toBe(2);
    expect(initialRecipe(await read())?.publication).toEqual({ snapshotId: saved.snapshotId, state: "first_boundary" });
    expect(await nativeWorkspaceExportPendingForLease(db, input.lease)).toBe(false);
  }, 120_000);

  it("writes and reads the native control checkpoint while the workspace's first put is outstanding", async () => {
    const { input, companyId, issueId, read, uploading, release } = await fresh(true);
    const { runId } = input;
    const bootId = randomUUID();
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", attempt: 0,
      controllerBootId: bootId, controllerPid: process.pid, controllerProcessStartedAt: new Date(),
      controllerGeneration: 1, leaseOwner: randomUUID(), leaseExpiresAt: new Date(Date.now() + 120_000) });
    const core = new DurablePrpControlPlane({ stateDirectory: path.join(directory, runId, "control-plane"),
      expectedRunnerVersion: "0.3.0", expectedRunnerDigest: `sha256:${"a".repeat(64)}`,
      identity: { runId, runnerInstanceId: randomUUID(), environmentLeaseId: input.lease.id,
        normalizedSessionId: randomUUID(), turnId: randomUUID(), itemId: randomUUID() } });
    const ready = await prepareRemoteWorkspace(input);
    const boundary = saveRemoteWorkspace({ ...input, workspace: ready.workspace, assertOwned: async () => {} });
    try {
      await Promise.race([uploading.promise, boundary]);
      core.queueCommand("session.snapshot", {});
      const binding = { companyId, issueId, runId };
      await registerNativeRunnerCheckpoint({ db, binding, bootId, authority: core });
      await core.flushCheckpoint();
      expect((await loadNativeRunnerCheckpoint(db, binding))?.runId).toBe(runId);
      expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBeNull();
      expect(initialRecipe(ready.workspace)?.sealedAt).toEqual(expect.any(String));
    } finally {
      release.resolve();
      await boundary;
      await core.stop();
    }
  }, 120_000);

  it("keeps the exact box out of release, destroy, reuse and replacement until the first upload is verified", async () => {
    const { input, companyId, environmentId, read, uploading, release } = await fresh(true);
    const runtime = environmentRuntimeService(db);
    const [environment] = await db.select().from(environments).where(eq(environments.id, environmentId));
    const ready = await prepareRemoteWorkspace(input);
    const next = randomUUID();
    const boundary = saveRemoteWorkspace({ ...input, workspace: ready.workspace, assertOwned: async () => {} });
    try {
      await Promise.race([uploading.promise, boundary]);
      expect(await nativeWorkspaceExportPendingForResource(db, input.lease, next)).toBe(true);
      expect(await runtime.releaseRunLeases(input.runId, "released")).toEqual([]);
      expect(await runtime.destroyRunLease({ environment: environment as Environment, lease: input.lease })).toBeNull();
      expect(await reusableSandboxReplacementPlan({ db, companyId, lease: { ...input.lease, status: "retained",
        executionWorkspaceId: input.workspace.id }, heartbeatRunId: input.runId, executionWorkspaceId: input.workspace.id,
        adapterType: "paperclip_runner", cause: new Error("cannot resume"), providerCannotStart: true })).toBeNull();
      expect((await read()).metadata).toHaveProperty("remoteWorkspaceInitialRecipe");
    } finally {
      release.resolve();
      await boundary;
    }
    expect(await nativeWorkspaceExportPendingForLease(db, input.lease)).toBe(false);
    expect(await nativeWorkspaceExportPendingForResource(db, input.lease, next)).toBe(false);
  }, 120_000);

  it.each(["succeeds", "fails"])("waits for the actual save after setup fails: save %s", async outcome => {
    const { input, issueId, read, release } = await fresh(true);
    release.resolve();
    // A file in place of the staging directory prevents the real archive helper from installing.
    const obstacle = ".paperclip-runtime/workspace-snapshots";
    const ready = await prepareRemoteWorkspace({ ...input, provisionCommand: `touch ${obstacle}` });
    await joinInitialSave({ ...input, workspace: ready.workspace }, readRemoteWorkspaceAuthority(ready.workspace.metadata)!);
    const [operation] = await db.select().from(workspaceOperations)
      .where(eq(workspaceOperations.id, initialRecipe(ready.workspace)!.operationId!));
    expect(operation?.metadata?.inventory).toMatchObject({ state: "failed", reason: "setup_failed" });
    const comments = () => db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    expect.soft(await comments()).toHaveLength(0);

    if (outcome === "succeeds") await fs.unlink(path.join(ready.remoteRoot, obstacle));
    const save = saveRemoteWorkspace({ ...input, workspace: ready.workspace, assertOwned: async () => {} });
    if (outcome === "succeeds") {
      const saved = await save;
      expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBe(saved.snapshotId);
      expect(await comments()).toHaveLength(0);
    } else {
      await expect(save).rejects.toThrow("remote_workspace_capture_failed");
      expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBeNull();
      expect(await comments()).toMatchObject([{ authorType: "system", body: expect.stringContaining("The first workspace backup failed") }]);
    }
  }, 120_000);

  it("records an already published first save in the run events without saving again", async () => {
    const { input, companyId, agentId, read, release } = await fresh(true);
    release.resolve();
    const ready = await prepareRemoteWorkspace(input);
    await saveRemoteWorkspace({ ...input, workspace: ready.workspace, boundary: "initial", assertOwned: async () => {} });
    const { runId } = input;
    await dispatchInitialSaveWithEvent(async event => {
      await appendHeartbeatRunEvent(db, { companyId, agentId, runId, ...event });
    }, db, await read(), runId, "legacy", async () => { throw new Error("unexpected second save"); });
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
    expect(events).toMatchObject([{ eventType: "workspace.initial_save", payload: { decision: "published", joined: false } }]);
  }, 120_000);

  it("warns once without waking or reassigning across two failed first saves and a successful repair", async () => {
    const fixture = await fresh(true);
    const { input, read, uploading, release, companyId, issueId } = fixture;
    const before = await seedContinuation(fixture, input.runId);
    const put = input.storage.putFile;
    input.storage.putFile = async () => { uploading.resolve(); await release.promise; throw new Error("fixture_upload_refused"); };
    const ready = await prepareRemoteWorkspace(input);
    const boundary = saveRemoteWorkspace({ ...input, workspace: ready.workspace, assertOwned: async () => {} });
    await Promise.race([uploading.promise, boundary]);
    release.resolve();
    await expect(boundary).rejects.toThrow("fixture_upload_refused");
    expect((await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))).map(n => n.authorType)).toEqual(["system"]);
    expect(await identitySnapshot(companyId, issueId)).toEqual(before);
    expect(await nativeWorkspaceExportPendingForLease(db, input.lease)).toBe(true);
    expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBeNull();
    await expect(saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} }))
      .rejects.toThrow("fixture_upload_refused");
    expect(await nativeWorkspaceExportPendingForLease(db, input.lease)).toBe(true);
    input.storage.putFile = put;
    const saved = await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {} });
    expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBe(saved.snapshotId);
    expect(await nativeWorkspaceExportPendingForLease(db, input.lease)).toBe(false);
    expect(await identitySnapshot(companyId, issueId)).toEqual(before);
    const notes = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    expect(notes).toHaveLength(1);
    expect(notes[0]).toMatchObject({ authorType: "system",
      clientRequestId: `initial-save-failed:${input.workspace.id}:${ready.reference.epoch}` });
  }, 120_000);

  it("takes a blocking snapshot if provisioning advances a checkout before the original seal", async () => {
    const { input, read, uploading, release } = await fresh(true, true);
    const repo = source.paths[0]!;
    const original = await git(repo, "rev-parse", "HEAD");
    let advanced = false;
    const preparation = prepareRemoteWorkspace({ ...input,
      provisionCommand: "git fetch origin main && git merge --ff-only FETCH_HEAD",
      assertOwned: async () => {
        if (advanced || !readRemoteWorkspaceAuthority((await read()).metadata)?.location) return;
        // Advance the real origin only after the workspace and its clean checkouts were published.
        advanced = true;
        await fs.writeFile(path.join(repo, "note"), "new main");
        await git(repo, "commit", "-am", "advance at provision");
      } });
    const first = await Promise.race([preparation.then(() => "ready"), uploading.promise.then(() => "upload")]);
    release.resolve();
    const ready = await preparation;
    const moved = await git(repo, "rev-parse", "HEAD");
    expect(moved).not.toBe(original);
    expect(await git(ready.remoteRoot, "rev-parse", "HEAD")).toBe(moved);
    expect(first).toBe("upload");
    expect(initialRecipe(ready.workspace)?.sealedAt).toBeFalsy();
    const saved = await createSavedWorkspaceLoader(db, input.storage)({ companyId: input.workspace.companyId,
      workspaceId: input.workspace.id, snapshotId: ready.reference.snapshotId! });
    try { expect(await git(saved.root, "rev-parse", "HEAD")).toBe(moved); } finally { await saved.cleanup(); }
  }, 120_000);

  it.each(["detached", "missing", "configured branches", "provision fast-forward", "nested branch switch",
    "authorized addition", "authorized tag", "deleted addition", "deleted addition without runtime", "addition moves pin",
    "addition offline", "addition missing ref", "addition worker stopped", "addition provider draining", "addition provider disk full",
    "addition upload blocked", "addition upload blocked moves pin",
    "retry missing", "swept missing", "swept located"] as const)(
    "recovers the exact source after loss or refuses visibly: %s", async scenario => {
    const configured = scenario !== "detached" && scenario !== "missing";
    const { input, companyId, issueId, agentId, environmentId, read, uploading, release } = await fresh(true, configured);
    const ownership = await seedContinuation({ companyId, issueId, agentId }, input.runId);
    const nested = readRemoteWorkspaceAuthority(input.workspace.metadata)!.source.repositories![0]!.relativePath;
    const missingBranch = scenario === "deleted addition" || scenario === "deleted addition without runtime";
    const providerFailure = scenario === "addition worker stopped" || scenario === "addition provider draining"
      || scenario === "addition provider disk full";
    const recordFailure = scenario === "addition offline" || scenario === "addition missing ref" || providerFailure;
    const blockedUpload = scenario === "addition upload blocked" || scenario === "addition upload blocked moves pin";
    const adding = scenario === "authorized addition" || scenario === "authorized tag" || missingBranch || blockedUpload
      || scenario === "addition moves pin" || recordFailure;
    const provisionCommand = scenario === "provision fast-forward" || scenario === "swept located" ? "git merge --ff-only origin/main"
      : scenario === "nested branch switch" ? `cd '${nested}' && (git diff --quiet HEAD origin/main || git switch -c moved)`
      : adding ? 'for dir in . .paperclip-repositories/*; do printf provisioned >> "$dir/prepared.txt"; done'
      : "printf provisioned > prepared.txt";
    const runtimeProvisionCommand = scenario === "addition moves pin" || scenario === "addition upload blocked moves pin"
      ? "printf setup >> setup.txt && git merge --ff-only origin/main"
      : scenario === "authorized addition" || scenario === "deleted addition" || blockedUpload
        ? 'for dir in . .paperclip-repositories/*; do printf setup >> "$dir/setup.txt"; done' : undefined;
    const ready = await prepareRemoteWorkspace({ ...input, provisionCommand, runtimeProvisionCommand });
    const repositories = readRemoteWorkspaceAuthority(ready.workspace.metadata)!.source.repositories!;
    const checkouts = (root: string) => [root, ...repositories.map(repo => path.join(root, repo.relativePath))];
    const heads = (root: string) => Promise.all(checkouts(root).map(repo => git(repo, "rev-parse", "HEAD")));
    const branches = (root: string) => Promise.all(checkouts(root).map(repo => git(repo, "rev-parse", "--abbrev-ref", "HEAD")));
    // Ordinary fresh setup sees every configured checkout, not just the primary.
    if (adding) for (const dir of checkouts(ready.remoteRoot)) {
      expect(await fs.readFile(path.join(dir, "prepared.txt"), "utf8")).toBe("provisioned");
    }
    const before = await heads(ready.remoteRoot), originalBranches = await branches(ready.remoteRoot);
    if (configured) expect(originalBranches).toEqual(["task-branch", "main", "main"]);
    const boundary = saveRemoteWorkspace({ ...input, workspace: ready.workspace, assertOwned: async () => {} });
    // The old upload may complete after the epoch has changed. It must not be published over the replacement.
    try {
      await Promise.race([uploading.promise, boundary]);
      const authority = readRemoteWorkspaceAuthority((await read()).metadata)!;
      expect(authority.snapshotId).toBeNull();
      const receipt = initialRecipe(await read())!;
      expect(receipt.repositories.map(repo => repo.commit)).toEqual(before);
      expect(receipt.repositories.map(repo => repo.repositoryId)).toEqual([input.workspace.projectWorkspaceId, ...repositories.map(r => r.id)]);
      expect(receipt.provisions).toEqual([provisionCommand, runtimeProvisionCommand].filter(Boolean).map((_, index) =>
        ({ index, digest: expect.stringMatching(/^[a-f0-9]{64}$/), exitCode: 0 })));
      expect(receipt).toMatchObject({ seedId: null, sealedAt: expect.any(String) });
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, input.runId));
      const abandon = (rollback = false) => db.transaction(async tx => {
        await abandonUnverifiedRemoteWorkspaceEpoch(tx, { companyId, workspaceId: input.workspace.id,
          runId: input.runId, epoch: authority.epoch, snapshotId: null, location: authority.location! });
        if (rollback) throw new Error("fixture rollback");
      });
      await expect(abandon(true)).rejects.toThrow("fixture rollback");
      expect(await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))).toHaveLength(0);
      await abandon();
      await expect(abandon()).rejects.toThrow("remote_workspace_authority_changed");
      expect(await identitySnapshot(companyId, issueId)).toEqual(ownership);
    } finally {
      release.resolve();
      await expect(boundary).rejects.toThrow("remote_workspace_publication_fenced");
      expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBeNull();
    }
    for (const repo of source.paths) {
      if (scenario.endsWith("missing")) {
        // Fresh unrelated history at the same URL. The listener remains live and can still clone main.
        await fs.rename(repo, `${repo}-old`);
        await fs.mkdir(repo);
        await git(repo, "init", "--initial-branch=main");
      }
      await fs.writeFile(path.join(repo, "note"), randomUUID());
      await git(repo, "add", "note");
      await git(repo, "commit", "-m", "new head");
    }
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    const [row] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: runId, issueId,
      provider: "boat", providerLeaseId: `test-${runId}`, status: "active" }).returning();
    const lease = row! as EnvironmentLease;
    const target = sandbox(await fs.mkdtemp(path.join(directory, "replacement-")), lease);
    const binding = { companyId, issueId, agentId, projectId: input.workspace.projectId,
      projectWorkspaceId: input.workspace.projectWorkspaceId };
    let requested = readRemoteWorkspaceAuthority(input.workspace.metadata)!.source;
    if (adding) {
      if (scenario === "addition offline") {
        // Only the newly authorized checkout is unreachable. Use a closed loopback port.
        const listener = net.createServer().listen(0, "127.0.0.1");
        await once(listener, "listening");
        source.urls[3] = `git://127.0.0.1:${(listener.address() as net.AddressInfo).port}/private-checkout`;
        listener.close();
        await once(listener, "close");
      }
      if (missingBranch) await git(source.paths[3]!, "branch", "requested");
      if (scenario === "authorized tag") {
        // A newly requested tag can be outside the origin's branches. It is not an original pin.
        await git(source.paths[3]!, "tag", "release");
        await git(source.paths[3]!, "reset", "--hard", "HEAD^");
      }
      const [project] = await db.insert(projects).values({ companyId, name: "Later" }).returning();
      await db.insert(projectWorkspaces).values({ companyId, projectId: project!.id, name: "Later",
        sourceType: "git_repo", repoUrl: source.urls[3]!, defaultRef: scenario === "authorized tag" ? "release"
          : missingBranch ? "requested" : scenario === "addition missing ref" ? "private-missing-ref" : "main" });
      await db.insert(issueComments).values({ companyId, issueId, authorUserId: "board",
        body: `Also use [@Later](${buildProjectMentionHref(project!.id)}).` });
      const resolved = await resolveRemoteWorkspaceSource(db, { ...binding, runId, responsibleUserId: null,
        existingWorkspace: toExecutionWorkspace(await read()) });
      if (resolved.authority !== "remote") throw new Error("Expected retained remote task copies");
      requested = resolved.source;
      expect(requested.repositories?.map(r => r.repoUrl)).toEqual([...repositories.map(r => r.repoUrl), source.urls[3]]);
      const recipe = initialRecipe(await read())!;
      // An addition cannot stand in for a missing or repointed original, even at the old count.
      const [original, ...rest] = requested.repositories!;
      for (const invalid of [rest, [{ ...original!, repoUrl: source.urls[3]! }, ...rest],
        [{ ...original!, id: randomUUID() }, ...rest], [{ ...original!, relativePath: rest[1]!.relativePath }, ...rest]]) {
        expect(() => pinnedInitialSource(recipe, { ...requested, repositories: invalid }, [provisionCommand, runtimeProvisionCommand],
          input.workspace.projectWorkspaceId)).toThrow("remote_workspace_initial_source_unavailable");
      }
    }
    const workspace = await reserveRemoteWorkspace({ db, storage: input.storage, ...binding, environmentId, runId,
      existingWorkspaceId: input.workspace.id, source: requested });
    const beforeRestore = await identitySnapshot(companyId, issueId);
    const recover = () => prepareRemoteWorkspace({ db, storage: input.storage, workspace, runId, lease, target, provisionCommand, runtimeProvisionCommand });
    if (recordFailure) {
      // Let a real local heartbeat execute the recovery during workspace realization.
      // Its setup catch owns the terminal run, event, and bounded retry writes.
      const userId = randomUUID();
      await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
      await db.update(companies).set({ defaultResponsibleUserId: userId }).where(eq(companies.id, companyId));
      const [env] = await db.select().from(environments).where(eq(environments.driver, "local"));
      const [agent] = await db.insert(agents).values({ companyId, name: "Local preparation", status: "idle", defaultEnvironmentId: env!.id,
        adapterType: "process", adapterConfig: { command: "false", cwd: directory } }).returning();
      const [task] = await db.insert(issues).values({ companyId, assigneeAgentId: agent!.id, responsibleUserId: userId,
        title: "Check the additional checkout", status: "in_progress" }).returning();
      if (providerFailure) {
        // The SDK worker probes the new checkout successfully. Before it can
        // clone, stop the worker, drain its host or refuse a write on the worker.
        const server = createServer();
        server.on("request", withLiveRunCallAdmission(server, (_req, res) => res.end()));
        server.listen(0, "127.0.0.1");
        await once(server, "listening");
        onTestFinished(() => server[Symbol.asyncDispose]());
        const admissionPort = (server.address() as net.AddressInfo).port;
        const manager = createPluginWorkerManager(), pluginId = randomUUID();
        onTestFinished(() => manager.stopAll());
        const entry = "directory-lease.fork.mjs";
        const worker = await manager.startWorker(pluginId, {
          entrypointPath: path.join(import.meta.dirname, "../__tests__/fixtures", entry),
          manifest: { id: `test.${pluginId}`, version: "1.0.0", apiVersion: 1, displayName: "Directory lease",
            author: "Paperclip", description: "Directory lease", categories: ["automation"], capabilities: ["environment.drivers.register"],
            entrypoints: { worker: entry } },
          config: {}, execArgv: ["--import", import.meta.resolve("tsx")], hostHandlers: {},
          instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" }, apiVersion: 1,
        });
        const [environment] = await db.select().from(environments).where(eq(environments.id, environmentId));
        const provider = environmentRuntimeService(db, { pluginWorkerManager: manager });
        const runner = (target as Extract<AdapterExecutionTarget, { transport: "sandbox" }>).runner!;
        const execute = runner.execute;
        const addition = requested.repositories!.at(-1)!;
        let diskFull = false;
        runner.execute = async command => {
          if (!command.args?.some(arg => arg.endsWith(`/${addition.relativePath}`))) return execute(command);
          const result = await provider.execute({ ...command, environment: environment! as Environment, lease: { ...lease,
            metadata: { sandboxProviderPlugin: true, pluginId, provider: "directory-lease", admissionPort, diskFull, remoteCwd: command.cwd } } });
          expect(JSON.parse(result.stdout)).toMatchObject({ cloneRequired: true });
          if (scenario === "addition worker stopped") await worker.stop();
          else if (scenario === "addition provider draining") admitOnlyLiveRunCalls(server);
          else diskFull = true;
          return { ...result, signal: result.signal ?? null, pid: null, startedAt: null };
        };
      }
      const local = environmentRuntimeService(db).getDriver("local")!;
      const runtime = environmentRuntimeService(db, { drivers: [{ ...local, async realizeWorkspace(request) {
        await recover();
        return local.realizeWorkspace!(request);
      } }] });
      const heartbeat = heartbeatService(db, { environmentRuntime: runtime });
      const wake = await heartbeat.wakeup(agent!.id, { source: "on_demand", triggerDetail: "manual", reason: "manual",
        payload: { issueId: task!.id }, contextSnapshot: { issueId: task!.id, taskId: task!.id } });
      await heartbeat.drainActiveRunExecutions();
      const [failed] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, wake!.id));
      const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, wake!.id));
      expect(failed?.error).toContain("Additional repository pending");
      expect(events.filter(event => event.eventType === "error").map(event => event.message)).toContain(failed!.error);
      const persisted = JSON.stringify([failed!.error, failed!.resultJson, events]);
      expect(persisted).not.toContain(path.basename(requested.repositories!.at(-1)!.relativePath));
      expect(persisted).not.toMatch(/private-checkout|private-missing-ref|\.paperclip-repositories|git:\/\/|fatal:|Connection refused|pathspec/i);
      const code = scenario === "addition worker stopped" ? "plugin_worker_unavailable"
        : scenario === "addition provider disk full" ? "sandbox_disk_full"
        : scenario === "addition provider draining" ? "environment_provider_unavailable"
        : scenario === "addition offline" ? "provider_transport_failed" : "setup_failed";
      expect.soft(failed?.errorCode).toBe(code);
      if (scenario === "addition provider draining") {
        expect.soft(failed?.resultJson?.providerFailure).toMatchObject({ httpStatus: 503, retryability: "transient" });
        expect(persisted).not.toContain("Request failed with status code");
      }
      if (scenario === "addition provider disk full") expect(persisted).not.toMatch(/ENOSPC|no space left on device|\/dev\/full/i);
      const retries = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, wake!.id));
      const manual = code === "setup_failed" || code === "sandbox_disk_full";
      expect(retries.map(row => row.status)).toEqual(manual ? [] : ["scheduled_retry"]);
      return;
    }
    if (scenario === "addition moves pin") {
      await expect(recover()).rejects.toThrow("remote_workspace_initial_source_unavailable");
      const originalOnly = await read();
      const authority = readRemoteWorkspaceAuthority(originalOnly.metadata)!;
      const checkpoint = authority.snapshotId;
      expect(checkpoint).toEqual(expect.any(String));
      // A resumed preparation sees the completed journal entries. It must still
      // refuse the moved checkout without repeating either setup command.
      await expect(prepareRemoteWorkspace({ db, storage: input.storage, workspace: originalOnly, runId, lease, target,
        provisionCommand, runtimeProvisionCommand })).rejects.toThrow("remote_workspace_initial_source_unavailable");
      const root = authority.location!.remoteCwd;
      expect(await fs.readFile(path.join(root, "prepared.txt"), "utf8")).toBe("provisioned");
      expect(await fs.readFile(path.join(root, "setup.txt"), "utf8")).toBe("setup");
      await expect(saveRemoteWorkspace({ db, storage: input.storage, workspace: originalOnly, runId, target, lease,
        assertOwned: async () => {} })).rejects.toThrow("remote_workspace_initial_source_unavailable");
      expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBe(checkpoint);
      const notes = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
      expect(notes.filter(n => n.authorType === "system" && n.body.includes("provisioning moved"))).toHaveLength(1);
      return;
    }
    if (missingBranch || blockedUpload) {
      const extra = requested.repositories!.at(-1)!;
      if (blockedUpload) {
        // Block the real object write after project setup, before the originals
        // have any committed parent. Only the recovery save can publish them.
        const root = path.join(directory, companyId);
        await fs.rename(root, `${root}-store`);
        await fs.writeFile(root, "not a directory");
        try { await expect(recover()).rejects.toMatchObject({ code: "ENOTDIR" }); }
        finally {
          await fs.rename(root, `${root}-blocker`);
          await fs.rename(`${root}-store`, root);
        }
        const failed = await read();
        expect(readRemoteWorkspaceAuthority(failed.metadata)?.snapshotId).toBeNull();
        // The fallback in workspace-recovery has no preparation flags.
        await saveRemoteWorkspace({ db, storage: input.storage, workspace: failed, runId, target, lease, assertOwned: async () => {} });
      } else {
        await git(source.paths[3]!, "branch", "-d", "requested");
        const outcome = await recover().then(() => "ready", (error: Error) => error.message);
        expect.soft(outcome).toContain("Additional repository pending");
        expect.soft(outcome).not.toContain(path.basename(extra.relativePath));
      }
      const preserved = await read();
      const state = readRemoteWorkspaceAuthority(preserved.metadata)!;
      expect(state.snapshotId).toEqual(expect.any(String));
      expect(state.source.repositories).toContainEqual(extra);
      expect(preserved.metadata?.remoteWorkspaceSnapshotRepositories).toMatchObject({
        snapshotId: state.snapshotId, repositories });
      const saved = await createSavedWorkspaceLoader(db, input.storage)({ companyId, workspaceId: workspace.id, snapshotId: state.snapshotId! });
      try {
        expect(await heads(saved.root)).toEqual(before);
        expect(await branches(saved.root)).toEqual(originalBranches);
        await expect(fs.stat(path.join(saved.root, extra.relativePath))).rejects.toMatchObject({ code: "ENOENT" });
        expect(await fs.readFile(path.join(saved.root, "prepared.txt"), "utf8")).toBe("provisioned");
        await expect(fs.stat(path.join(saved.root, "setup.txt"))).rejects.toMatchObject({ code: "ENOENT" });
      } finally { await saved.cleanup(); }
      const notes = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
      expect(notes.filter(n => n.authorType === "system" && n.body.includes("pending"))).toHaveLength(missingBranch ? 1 : 0);
      expect(await identitySnapshot(companyId, issueId)).toEqual(beforeRestore);
      // End the failed attempt without a turn, then use a different worker.
      const settled = blockedUpload ? state : await saveRemoteWorkspace({ db, storage: input.storage, workspace: preserved,
        runId, target, lease, assertOwned: async () => {} });
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
        executionWorkspaceId: workspace.id, metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease,
          { providerLeaseId: lease.providerLeaseId!, state: "stopped" }) } }).where(eq(environmentLeases.id, lease.id));
      if (missingBranch) await git(source.paths[3]!, "branch", "requested");
      const retry = randomUUID();
      const request = await requestTaskRetry({ db, companyId, issueId, actorId: "board", observedRunId: runId,
        idempotencyKey: randomUUID() });
      expect(request.accepted).toBe(true);
      const [retryRun] = await db.insert(heartbeatRuns).values({ id: retry, companyId, agentId, nativeIssueId: issueId,
        runtimeMode: "native", status: "running", contextSnapshot: { issueId, previousRunId: runId, taskRetryRequestId: request.requestId } }).returning();
      await db.update(agentWakeupRequests).set({ status: "coalesced", runId: retry }).where(eq(agentWakeupRequests.id, request.requestId!));
      expect(await readFreshWorkspaceReadiness(db, retryRun!)).toMatchObject({ mode: "reuse_issue_workspace", workspaceId: workspace.id });
      const [retryLease] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: retry,
        issueId, provider: "boat", providerLeaseId: `test-${retry}`, status: "active" }).returning();
      const reserved = await reserveRemoteWorkspace({ db, storage: input.storage, ...binding, environmentId, runId: retry,
        existingWorkspaceId: workspace.id, source: requested });
      expect(readRemoteWorkspaceAuthority(reserved.metadata)?.snapshotId).toBe(settled.snapshotId);
      const nextLease = retryLease! as EnvironmentLease;
      const retryTarget = sandbox(await fs.mkdtemp(path.join(directory, "retry-")), nextLease);
      const preparing = prepareRemoteWorkspace({ db, storage: input.storage, workspace: reserved, runId: retry, lease: nextLease,
        target: retryTarget, provisionCommand, runtimeProvisionCommand });
      if (scenario === "addition upload blocked moves pin") {
        await expect(preparing.then(() => "ready")).rejects.toThrow("remote_workspace_initial_source_unavailable");
        expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBe(settled.snapshotId);
        return;
      }
      const next = await preparing;
      expect(await heads(next.remoteRoot)).toEqual(before);
      expect(await fs.readFile(path.join(next.remoteRoot, "prepared.txt"), "utf8")).toBe("provisioned");
      if (runtimeProvisionCommand) for (const dir of [...checkouts(next.remoteRoot), path.join(next.remoteRoot, extra.relativePath)]) {
        expect(await fs.readFile(path.join(dir, "setup.txt"), "utf8")).toBe("setup");
      }
      const addedHead = await git(source.paths[3]!, "rev-parse", missingBranch ? "requested" : "main");
      expect(await git(path.join(next.remoteRoot, extra.relativePath), "rev-parse", "HEAD")).toBe(addedHead);
      // The next writer must publish the completed checkout, not just prepare it on disk.
      expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBe(next.reference.snapshotId);
      const retried = await createSavedWorkspaceLoader(db, input.storage)({ companyId, workspaceId: workspace.id,
        snapshotId: next.reference.snapshotId! });
      try {
        expect(next.reference.snapshotId).not.toBe(settled.snapshotId);
        expect(await heads(retried.root)).toEqual(before);
        expect(await git(path.join(retried.root, extra.relativePath), "rev-parse", "HEAD")).toBe(addedHead);
        if (runtimeProvisionCommand) for (const dir of [...checkouts(retried.root), path.join(retried.root, extra.relativePath)]) {
          expect(await fs.readFile(path.join(dir, "setup.txt"), "utf8")).toBe("setup");
        }
      } finally { await retried.cleanup(); }
      expect(await initialSaveDispatch(db, next.workspace, retry, "native", async () => {
        throw new Error("the replacement already saved its originals");
      })).toBeNull();
      // Once the new writer has published setup, the turn may change its own branches and save.
      await saveTurnCommits(next.remoteRoot, { db, storage: input.storage, workspace: next.workspace, runId: retry,
        lease: nextLease, target: retryTarget, assertOwned: async () => {} });
      return;
    }
    const restore = recover();
    const succeeds = scenario === "detached" || scenario === "configured branches" || adding;
    if (succeeds) {
      const { remoteRoot, reference, workspace: restored } = await restore;
      // The replacement's blocking copy must already be committed before dispatch.
      expect(reference.snapshotId).toEqual(expect.any(String));
      expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBe(reference.snapshotId);
      expect.soft(await heads(remoteRoot)).toEqual(before);
      expect.soft(await branches(remoteRoot)).toEqual(originalBranches);
      expect(await fs.readFile(path.join(remoteRoot, "prepared.txt"), "utf8")).toBe("provisioned");
      const saved = await createSavedWorkspaceLoader(db, input.storage)({ companyId, workspaceId: workspace.id, snapshotId: reference.snapshotId! });
      try {
        expect(await heads(saved.root)).toEqual(before);
        expect(await branches(saved.root)).toEqual(originalBranches);
        if (adding) {
          const added = requested.repositories!.at(-1)!;
          const head = await git(source.paths[3]!, "rev-parse", added.ref!);
          for (const root of [remoteRoot, saved.root]) {
            const addition = path.join(root, added.relativePath);
            expect(await git(addition, "rev-parse", "HEAD")).toBe(head);
            // Project setup belongs to the originals' checkpoint. A snapshot retry won't run it again.
            for (const checkout of checkouts(root)) {
              expect(await fs.readFile(path.join(checkout, "prepared.txt"), "utf8")).toBe("provisioned");
            }
            await expect(fs.stat(path.join(addition, "prepared.txt"))).rejects.toMatchObject({ code: "ENOENT" });
            if (runtimeProvisionCommand) {
              for (const checkout of [...checkouts(root), addition]) {
                expect(await fs.readFile(path.join(checkout, "setup.txt"), "utf8")).toBe("setup");
              }
            }
          }
        }
      } finally { await saved.cleanup(); }
      expect(await initialSaveDispatch(db, restored, runId, "native", async () => {
        throw new Error("replacement already has its initial save");
      })).toBeNull();
      const next = await saveTurnCommits(remoteRoot, { db, storage: input.storage, workspace: restored, runId, lease, target,
        assertOwned: async () => {} });
      expect(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBe(next.snapshotId);
    } else {
      const refusal = await restore.then(() => "unexpectedly published another source", (error: Error) => error.message);
      expect.soft(refusal).toMatch(/remote_workspace_initial_source_unavailable/);
      expect.soft(readRemoteWorkspaceAuthority((await read()).metadata)?.snapshotId).toBeNull();
      if (scenario.endsWith("missing")) {
        await expect(recover()).rejects.toThrow("remote_workspace_initial_source_unavailable");
      } else {
        await expect(saveRemoteWorkspace({ db, storage: input.storage, workspace: await read(), runId, lease, target,
          assertOwned: async () => {} })).rejects.toThrow("remote_workspace_initial_source_unavailable");
      }
      expect(await identitySnapshot(companyId, issueId)).toEqual(beforeRestore);
    }
    const retained = initialRecipe(await read())!;
    expect(retained.runId).toBe(input.runId);
    expect(retained.clearedAt).toBeUndefined();
    const notes = await db.select().from(issueComments).where(eq(issueComments.issueId, issueId));
    expect(notes.filter(note => note.authorType === "system" && note.body.includes("edits were not saved"))).toHaveLength(1);
    const stopped = notes.filter(note => note.authorType === "system" && note.body.includes("Recovery stopped"));
    if (succeeds) {
      expect(stopped).toHaveLength(0);
    } else {
      expect(stopped).toHaveLength(1);
      const body = stopped[0]!.body;
      const index = scenario === "nested branch switch" ? 1 : 0;
      expect(body).toContain(before[index]!.slice(0, 12));
      expect(body).not.toContain(before[index]!);
      expect(body).toContain(index ? "additional checkout 1" : "primary checkout");
      expect(body).toMatch(scenario.endsWith("missing") ? /unavailable/ : /provisioning moved/);
      expect(body).toContain("current source");
      // A moved checkout is moved again by the same recorded provisioning, so the notice offers no retry.
      if (!scenario.endsWith("missing")) {
        expect(body).not.toMatch(/Rerun without|and retry/);
        expect(body).toContain("a retry stops the same way");
      }
      expect(body).not.toMatch(/:\/\/|@/);
    }
    if (scenario === "retry missing" || scenario === "swept missing" || scenario === "swept located") {
      const prior = readRemoteWorkspaceAuthority((await read()).metadata)!;
      if (scenario === "swept located") {
        // Failure after the prepared transaction must retain its real location and dirty writer fence.
        expect(prior).toMatchObject({ dirty: true, location: { leaseId: lease.id } });
        const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
        await expect(reserveRemoteWorkspace({ db, storage: input.storage, ...binding, environmentId, runId,
          existingWorkspaceId: null, source: requested, fresh: { attemptId: randomUUID(), previousWorkspaceId: workspace.id,
            expectedBindingRevision: task!.workspaceBindingRevision } })).rejects.toThrow(/Finish recovery.*new isolated workspace/);
      } else expect(prior).toMatchObject({ dirty: false, location: null });
      const [failed] = await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), startedAt: new Date(),
        executionStage: "preparing", errorCode: "setup_failed", nativePhase: "terminal_failure",
        resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
        contextSnapshot: { issueId, previousRunId: input.runId, wakeReason: "issue_continuation_needed" } })
        .where(eq(heartbeatRuns.id, runId)).returning();
      if (scenario === "swept located") expect(failed!.runnerProfileJson?.remoteWorkspace).toMatchObject({ state: "prepared" });
      else expect(failed!.runnerProfileJson?.remoteWorkspace).toBeUndefined();
      const [retry] = await (async () => {
        if (scenario === "swept missing" || scenario === "swept located") {
          const userId = ownership.issue!.responsible!;
          await db.insert(authUsers).values({ id: userId, name: "Board", email: `${userId}@example.test`,
            emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
          await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user",
            status: "active", membershipRole: "member" });
          // The provider has not confirmed cleanup. The automatic sweep must not detach the recipe.
          await db.update(environmentLeases).set({ status: "pending_cleanup", cleanupStatus: "failed",
            executionWorkspaceId: workspace.id }).where(eq(environmentLeases.id, lease.id));
          await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
          await db.update(agents).set({ status: "idle", runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(eq(agents.id, agentId));
          const heartbeat = heartbeatService(db);
          const sweep = assignedWorkSweep(db, { enqueueWakeup: heartbeat.wakeup, now: () => new Date(Date.now() + 20 * 60_000) });
          expect(await sweep.checkIssue({ companyId, issueId })).toMatchObject({ outcome: "repaired" });
          const fenced = await read();
          expect(readRemoteWorkspaceAuthority(fenced.metadata)).toMatchObject({ epoch: prior.epoch + 1,
            writerRunId: null, location: null, dirty: false, snapshotId: null });
          const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
          expect(action?.evidence).toMatchObject({ freshContinuation: { trigger: "assigned_work", isolation: "remote_epoch",
            sourceRunId: runId, workspace: { workspaceId: workspace.id, abandonedEpoch: prior.epoch } },
            executionReconciliation: { providerStopProof: "isolated" } });
          expect(initialRecipe(fenced)).toEqual(retained);
          if (scenario === "swept located") {
            expect(fenced.metadata?.remoteWorkspaceAbandonedEpochs).toEqual(expect.arrayContaining([
              expect.objectContaining({ epoch: prior.epoch, runId, location: prior.location }),
            ]));
            return [];
          }
          expect(fenced.metadata?.remoteWorkspaceAbandonedEpochs).toHaveLength(1);
          // Hold the agent's one slot so delivery through the real wake path cannot dispatch a model.
          const [other] = await db.insert(issues).values({ companyId, title: "Other work", status: "in_progress", assigneeAgentId: agentId }).returning();
          await db.insert(heartbeatRuns).values({ companyId, agentId, issueId: other!.id, status: "running", contextSnapshot: { issueId: other!.id } });
          await deliverReconciledExecutions(db, heartbeat.wakeup);
          return db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.retryOfRunId, runId)).returning();
        }
        await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
          executionWorkspaceId: workspace.id, metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease,
            { providerLeaseId: lease.providerLeaseId!, state: "stopped" }) } }).where(eq(environmentLeases.id, lease.id));
        const receipt = await requestTaskRetry({ db, companyId, issueId, actorId: "board", observedRunId: runId,
          idempotencyKey: randomUUID() });
        expect(receipt.accepted).toBe(true);
        const rows = await db.insert(heartbeatRuns).values({ id: randomUUID(), companyId, agentId,
          nativeIssueId: issueId, runtimeMode: "native", status: "running",
          contextSnapshot: { issueId, previousRunId: runId, taskRetryRequestId: receipt.requestId } }).returning();
        await db.update(agentWakeupRequests).set({ status: "coalesced", runId: rows[0]!.id })
          .where(eq(agentWakeupRequests.id, receipt.requestId!));
        return rows;
      })();
      if (scenario === "swept located") return;
      expect(retry).toBeDefined();
      const readiness = await readFreshWorkspaceReadiness(db, retry!);
      if (scenario === "retry missing") expect(readiness).not.toBeNull();
      const selected = readiness && await verifyRetryWorkspace(db, undefined, retry!, issueId, null, readiness);
      const fresh = selected?.mode === "fresh_isolated_workspace";
      const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
      const resolved = await resolveRemoteWorkspaceSource(db, { ...binding, runId: retry!.id, responsibleUserId: retry!.responsibleUserId,
        existingWorkspace: fresh || !task?.executionWorkspaceId ? null : toExecutionWorkspace(await read()), branchMode: "create", branchName: "task-branch" });
      if (resolved.authority !== "remote") throw new Error("Expected remote retry");
      const [retryLease] = await db.insert(environmentLeases).values({ companyId, environmentId, heartbeatRunId: retry!.id,
        issueId, provider: "boat", providerLeaseId: `test-${retry!.id}`, status: "active" }).returning();
      const nextLease = retryLease! as EnvironmentLease;
      const nextTarget = sandbox(await fs.mkdtemp(path.join(directory, "retry-")), nextLease);
      const retryPrepare = async () => {
        const reserved = await reserveRemoteWorkspace({ db, storage: input.storage, ...binding, environmentId, runId: retry!.id,
          existingWorkspaceId: fresh ? null : task!.executionWorkspaceId, source: resolved.source,
          ...(fresh ? { fresh: { attemptId: selected.retryIntentId, previousWorkspaceId: task!.executionWorkspaceId,
            expectedBindingRevision: task!.workspaceBindingRevision }, recoverySourceRunIds: [runId] } : {}) });
        return prepareRemoteWorkspace({ db, storage: input.storage, workspace: reserved, runId: retry!.id,
          lease: nextLease, target: nextTarget, provisionCommand });
      };
      const outcome = await retryPrepare().then(async value => ({ heads: await heads(value.remoteRoot), original: before,
        published: value.reference.snapshotId, strategy: selected?.mode, binding: task!.executionWorkspaceId }), (error: Error) => error.message);
      expect(outcome).toEqual("remote_workspace_initial_source_unavailable");
      expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]?.executionWorkspaceId).toBe(workspace.id);
      // Once the same origins contain the original objects again, Retry must actually recover them.
      for (const repo of source.paths) {
        await fs.rename(repo, `${repo}-unrelated`);
        await fs.rename(`${repo}-old`, repo);
        await fs.writeFile(path.join(repo, "note"), randomUUID());
        await git(repo, "commit", "-am", "advance without discarding the recorded object");
      }
      const recovered = await retryPrepare();
      expect(recovered.reference.snapshotId).toEqual(expect.any(String));
      expect(await heads(recovered.remoteRoot)).toEqual(before);
      expect(await branches(recovered.remoteRoot)).toEqual(originalBranches);
    }
  }, 120_000);

  it.each([true, false])("hands off before upload only with reproducible network sources (network: %s)", async network => {
    const { input, read, uploading, release, repositories } = await fresh(network);
    const preparation = prepareRemoteWorkspace(input);
    // Observe which side reached the handoff first, without a clock threshold or delaying the provider.
    const first = await Promise.race([preparation.then(() => "ready"), uploading.promise.then(() => "upload")]);
    const pending = await nativeWorkspaceExportPendingForLease(db, input.lease).finally(() => release.resolve());
    const ready = await preparation;
    const state = readRemoteWorkspaceAuthority(ready.workspace.metadata)!;
    if (network) {
      await joinInitialSave({ ...input, workspace: ready.workspace }, state);
      const [candidate] = await db.select().from(executionWorkspaceSnapshots)
        .where(eq(executionWorkspaceSnapshots.executionWorkspaceId, input.workspace.id));
      expect(candidate).toMatchObject({ generation: 1, status: "pending", objectKey: null });
      const [stage] = await db.select().from(workspaceOperations).where(eq(workspaceOperations.id, candidate!.sourceOperationId));
      expect(stage).toMatchObject({ phase: "remote_workspace_initial_reservation", status: "succeeded",
        metadata: { inventory: { state: "succeeded", treeBytes: expect.any(Number) } } });
    }
    for (const repo of [ready.remoteRoot, ...repositories.map(r => path.join(ready.remoteRoot, r.relativePath))]) {
      expect(await fs.readFile(path.join(repo, "note"), "utf8")).toMatch(/^(main|one|two)$/);
    }
    await saveRemoteWorkspace({ ...input, workspace: await read(), assertOwned: async () => {}, boundary: "final" });
    const [initial] = await db.select().from(executionWorkspaceSnapshots)
      .where(eq(executionWorkspaceSnapshots.executionWorkspaceId, input.workspace.id)).orderBy(executionWorkspaceSnapshots.generation);
    const [operation] = await db.select().from(workspaceOperations).where(eq(workspaceOperations.id, initial!.sourceOperationId));
    expect(initial).toMatchObject({ generation: 1, parentSnapshotId: null });
    expect(operation).toMatchObject({ status: "succeeded", metadata: { boundary: network ? "final" : "initial", saveTiming: { outcome: "succeeded" } } });
    expect(operation!.metadata?.saveTiming).not.toHaveProperty("initialSeed");
    expect(pending).toBe(true);
    expect({ first, alreadySaved: state.snapshotId !== null }).toEqual(network
      ? { first: "ready", alreadySaved: false } : { first: "upload", alreadySaved: true });
  }, 120_000);
});
