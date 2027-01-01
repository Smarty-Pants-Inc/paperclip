// test-budget:allow-standalone-db: which start of a new folder may run before its first save is decided from committed rows of several tables.
import { execFile, spawn } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { once } from "node:events";
import fs from "node:fs/promises";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { activityLog, agents, closeCheckpointDb, companies, createDb, environmentLeases, environments, executionWorkspaceRepositories,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issues, workspaceOperations } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { executionWorkspaceService, mergeExecutionWorkspaceConfig } from "./execution-workspaces.js";
import { instanceSettingsService } from "./instance-settings.js";
import { issueService } from "./issues.js";
import { remoteTerminationReceipt } from "./remote-execution-termination.js";
import { initialSaveDispatch } from "./remote-workspace-initial-save.js";
import { initialRecipe } from "./remote-workspace-initial-recipe.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";

const exec = promisify(execFile);

/** The provider's sandbox: the shipped commands, Git and the archive helper really run, in a private directory. */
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

describe("a new task whose first starts get no sandbox", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let directory: string, repoUrl: string, daemon: ReturnType<typeof spawn>;

  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "refused-start-")));
    database = await startEmbeddedPostgresTestDatabase("refused-start-");
    db = createDb(database.connectionString);
    vi.stubEnv("DATABASE_URL", database.connectionString);
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    // Only a network origin can be fetched again on another machine, so only that may start before its first save.
    const origin = path.join(directory, "origins", "main");
    await fs.mkdir(origin, { recursive: true });
    const git = (...args: string[]) => exec("git", args, { cwd: origin, env: { PATH: process.env.PATH, HOME: origin,
      GIT_AUTHOR_NAME: "Fixture", GIT_COMMITTER_NAME: "Fixture", GIT_AUTHOR_EMAIL: "fixture@example.invalid", GIT_COMMITTER_EMAIL: "fixture@example.invalid" } });
    await git("init", "--initial-branch=main");
    await fs.writeFile(path.join(origin, "note"), "main");
    await git("add", "note");
    await git("commit", "-m", "fixture");
    const listener = net.createServer().listen(0, "127.0.0.1");
    await once(listener, "listening");
    const { port } = listener.address() as net.AddressInfo;
    listener.close();
    await once(listener, "close");
    daemon = spawn("git", ["-c", "uploadpack.allowFilter=true", "daemon", "--export-all", `--base-path=${path.dirname(origin)}`,
      "--listen=127.0.0.1", `--port=${port}`, "--verbose", origin], { stdio: ["ignore", "ignore", "pipe"] });
    await new Promise<void>((resolve, reject) => {
      daemon.once("error", reject);
      daemon.once("exit", code => reject(new Error(`Fixture Git daemon exited: ${code}`)));
      daemon.stderr!.on("data", chunk => { if (String(chunk).includes("Ready to rumble")) resolve(); });
    });
    repoUrl = `git://127.0.0.1:${port}/main`;
  }, 120_000);
  afterAll(async () => {
    if (daemon?.exitCode === null && daemon.signalCode === null) {
      const stopped = once(daemon, "exit");
      daemon.kill();
      await stopped;
    }
    if (db) await closeCheckpointDb(db, 1);
    await db?.$client.end();
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await fs.rm(directory, { recursive: true, force: true });
  });

  /** A task, and starts of it as the product makes them: a running run reserves the folder before it asks for a sandbox. */
  async function newTask() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID();
    const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(directory, companyId))), provider: "s3" as const };
    await db.insert(companies).values({ id: companyId, name: "TEST refused starts", issuePrefix: `R${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "TEST worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`, driver: "sandbox", config: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Fresh checkout", status: "in_progress", assigneeAgentId: agentId });
    const source = { kind: "git" as const, repoUrl, ref: "main" };
    const start = async (options: Partial<Parameters<typeof reserveRemoteWorkspace>[0]> = {}) => {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId: options.issueId ?? issueId,
        nativeIssueId: options.issueId ?? issueId, runtimeMode: "native", status: "running" });
      const workspace = await reserveRemoteWorkspace({ db, storage, companyId, issueId, agentId, runId, environmentId,
        projectId: null, projectWorkspaceId: null, existingWorkspaceId: null, source, ...options });
      return { runId, workspace, authority: readRemoteWorkspaceAuthority(workspace.metadata)! };
    };
    const end = (runId: string) => db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(),
      errorCode: "environment_provider_unavailable" }).where(eq(heartbeatRuns.id, runId));
    const lease = async (runId: string, values: Partial<typeof environmentLeases.$inferInsert> = {}) => (await db.insert(environmentLeases)
      .values({ companyId, environmentId, heartbeatRunId: runId, issueId, provider: "boat", providerLeaseId: `test-${randomUUID()}`,
        status: "active", ...values }).returning())[0]! as EnvironmentLease;
    const read = async (id: string) => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, id)))[0]!;
    /** The first start is refused: it ends and leaves no lease row. */
    const refused = async () => {
      const first = await start();
      await end(first.runId);
      return first;
    };
    return { companyId, agentId, issueId, environmentId, storage, start, end, lease, read, refused };
  }

  it("keeps the folder's first epoch over two refusals, so the third start's turn doesn't wait for the first save", async () => {
    const task = await newTask();
    const first = await task.refused(), second = await task.start();
    await task.end(second.runId);
    const third = await task.start();
    expect([second.workspace.id, third.workspace.id]).toEqual([first.workspace.id, first.workspace.id]);
    expect(third.authority).toMatchObject({ epoch: 1, writerRunId: third.runId, dirty: false, location: null, snapshotId: null });
    const lease = await task.lease(third.runId);
    const input = { db, storage: task.storage, runId: third.runId, workspace: third.workspace, lease, deferInitialSave: true,
      target: sandbox(await fs.mkdtemp(path.join(directory, "worker-")), lease) };
    const ready = await prepareRemoteWorkspace(input);
    expect(initialRecipe(ready.workspace)).toMatchObject({ epoch: 1, runId: third.runId, sealedAt: expect.any(String) });
    expect(await initialSaveDispatch(db, ready.workspace, third.runId, "native", async () => {
      throw new Error("unexpected save before the turn");
    })).toBe("overlap");
    await fs.writeFile(path.join(ready.remoteRoot, "first-turn"), "work");
    const saved = await saveRemoteWorkspace({ ...input, workspace: await task.read(third.workspace.id), assertOwned: async () => {} });
    expect(saved.generation).toBe(1);
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, third.runId));
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, lease.id));
    // A folder with work is not a first one any more.
    expect((await task.start()).authority).toMatchObject({ epoch: 2, snapshotId: saved.snapshotId });
  }, 120_000);

  it("refuses the late answer of a refused start, although the next one holds the folder at the same epoch", async () => {
    const task = await newTask();
    const first = await task.refused(), second = await task.start();
    expect(second.authority).toMatchObject({ epoch: 1, writerRunId: second.runId });
    // The provider answers the first start after all, and its server still prepares the folder with what it read before.
    await db.update(heartbeatRuns).set({ status: "running", finishedAt: null }).where(eq(heartbeatRuns.id, first.runId));
    const lease = await task.lease(first.runId);
    await expect(prepareRemoteWorkspace({ db, storage: task.storage, runId: first.runId, workspace: first.workspace, lease, deferInitialSave: true,
      target: sandbox(await fs.mkdtemp(path.join(directory, "late-")), lease) })).rejects.toThrow("remote_workspace_authority_changed");
    const workspace = await task.read(first.workspace.id);
    expect(workspace).toMatchObject({ providerRef: null, cwd: `/workspaces/${workspace.id}` });
    expect(readRemoteWorkspaceAuthority(workspace.metadata)).toEqual(second.authority);
  }, 120_000);

  it("starts early although somebody saves the folder's settings from a page that was read before the checkout", async () => {
    const task = await newTask();
    await task.refused();
    const { runId, workspace } = await task.start(), lease = await task.lease(runId), folders = executionWorkspaceService(db);
    // What the settings route does: it reads the folder, merges the new setting into what it read, and writes that.
    const page = (await folders.getById(workspace.id))!;
    let saves = 0;
    const ready = await prepareRemoteWorkspace({ db, storage: task.storage, runId, workspace, lease, deferInitialSave: true,
      target: sandbox(await fs.mkdtemp(path.join(directory, "settings-")), lease),
      assertOwned: async () => {
        const recipe = initialRecipe(await task.read(workspace.id));
        if (!recipe || recipe.sealedAt || saves) return;
        saves += 1;
        await folders.update(workspace.id, { metadata: mergeExecutionWorkspaceConfig(page.metadata, { teardownCommand: "echo done" }) });
      } });
    expect(saves).toBe(1);
    expect(initialRecipe(ready.workspace)).toMatchObject({ epoch: 1, runId, sealedAt: expect.any(String) });
    expect(await initialSaveDispatch(db, ready.workspace, runId, "native", async () => {
      throw new Error("unexpected save before the turn");
    })).toBe("overlap");
    expect((await folders.getById(workspace.id))!.config).toMatchObject({ teardownCommand: "echo done" });
  }, 120_000);

  it.each<[string, (input: { companyId: string; otherTaskId: string; otherEnvironmentId: string }) => Promise<unknown>, Record<string, unknown>]>([
    ["another task's workspace settings are saved", ({ otherTaskId }) => issueService(db).update(otherTaskId, { executionWorkspaceSettings: {
      mode: "isolated_workspace", workspaceStrategy: { type: "git_worktree", teardownCommand: "echo done" } } }), { teardownCommand: "echo done" }],
    ["the environment chosen for the folder is deleted", ({ companyId, otherEnvironmentId }) =>
      executionWorkspaceService(db).clearEnvironmentSelection(companyId, otherEnvironmentId), { environmentId: null, cleanupCommand: "echo kept" }],
  ])("starts early although %s while the checkout is being sealed", async (_name, save, setting) => {
    await instanceSettingsService(db).updateExperimental({ enableIsolatedWorkspaces: true });
    const task = await newTask(), folders = executionWorkspaceService(db), otherEnvironmentId = randomUUID();
    const { workspace: unused } = await task.refused();
    // A task that never runs may use the same folder. Its settings can be saved at any time, because only its own runs forbid that.
    const other = await issueService(db).create(task.companyId, { title: "Another task", status: "backlog", priority: "medium",
      executionWorkspaceId: unused.id, executionWorkspacePreference: "reuse_existing", executionWorkspaceSettings: { mode: "isolated_workspace" } });
    expect(other.executionWorkspaceId).toBe(unused.id);
    await folders.update(unused.id, { metadata: mergeExecutionWorkspaceConfig((await folders.getById(unused.id))!.metadata,
      { environmentId: otherEnvironmentId, cleanupCommand: "echo kept" }) });
    const { runId, workspace, authority } = await task.start(), lease = await task.lease(runId);
    expect(authority.epoch).toBe(1);
    const waiting = (count: number) => vi.waitFor(async () => expect((await db.execute(sql`select 1 from pg_stat_activity
      where datname = current_database() and wait_event_type = 'Lock'`)).length).toBe(count), { timeout: 20_000, interval: 10 });
    // The seal stands first in line for the folder and the other write behind it, so that one began before the seal was there.
    let line: Promise<unknown> | undefined, saving: Promise<unknown> | undefined;
    const ready = await prepareRemoteWorkspace({ db, storage: task.storage, runId, workspace, lease, deferInitialSave: true,
      target: sandbox(await fs.mkdtemp(path.join(directory, "sealing-")), lease),
      assertOwned: async () => {
        const recipe = initialRecipe(await task.read(workspace.id));
        if (!recipe || recipe.sealedAt || line) return;
        await new Promise<void>((resolve, reject) => {
          line = db.transaction(async tx => {
            await tx.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id)).for("update");
            resolve();
            await waiting(1);
            saving = save({ companyId: task.companyId, otherTaskId: other.id, otherEnvironmentId });
            await waiting(2);
          });
          line.catch(reject);
        });
      } });
    await line;
    await saving;
    expect(saving).toBeDefined();
    expect(await initialSaveDispatch(db, ready.workspace, runId, "native", async () => {
      throw new Error("unexpected save before the turn");
    })).toBe("overlap");
    expect(initialRecipe(await task.read(workspace.id))).toMatchObject({ epoch: 1, runId, sealedAt: expect.any(String) });
    expect((await folders.getById(workspace.id))!.config).toMatchObject(setting);
  }, 120_000);

  it("starts early although the task is being edited, with its unchanged workspace settings sent along, when the checkout is sealed", async () => {
    await instanceSettingsService(db).updateExperimental({ enableIsolatedWorkspaces: true });
    const task = await newTask(), settings = { mode: "isolated_workspace" as const };
    await db.update(issues).set({ executionWorkspaceSettings: settings }).where(eq(issues.id, task.issueId));
    await task.refused();
    const { runId, workspace } = await task.start(), lease = await task.lease(runId);
    let editing: Promise<unknown> | undefined;
    const ready = await prepareRemoteWorkspace({ db, storage: task.storage, runId, workspace, lease, deferInitialSave: true,
      target: sandbox(await fs.mkdtemp(path.join(directory, "editing-")), lease),
      assertOwned: async () => {
        const recipe = initialRecipe(await task.read(workspace.id));
        if (!recipe || recipe.sealedAt || editing) return;
        await new Promise<void>((resolve, reject) => {
          editing = db.transaction(async tx => {
            // An edit holds its task before it writes the settings into the folder. If the seal held the folder and waited for
            // the task, each would wait for the other. The longer timeout makes the seal the one that PostgreSQL then ends.
            await tx.execute(sql`set local deadlock_timeout = '10s'`);
            await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, task.issueId)).for("update");
            resolve();
            await vi.waitFor(async () => expect((await db.execute(sql`select 1 from pg_stat_activity
              where datname = current_database() and wait_event_type = 'Lock'`)).length).toBe(1), { timeout: 20_000, interval: 10 });
            await issueService(tx as unknown as typeof db).update(task.issueId, { priority: "high", executionWorkspaceSettings: settings });
          });
          editing.catch(reject);
        });
      } });
    await editing;
    expect(editing).toBeDefined();
    expect(await initialSaveDispatch(db, ready.workspace, runId, "native", async () => {
      throw new Error("unexpected save before the turn");
    })).toBe("overlap");
    expect(initialRecipe(await task.read(workspace.id))).toMatchObject({ epoch: 1, runId, sealedAt: expect.any(String) });
    expect((await db.select({ priority: issues.priority }).from(issues).where(eq(issues.id, task.issueId)))[0]).toEqual({ priority: "high" });
  }, 120_000);

  it("keeps the receipts for files that ended runs left in their sandboxes when the folder's settings are saved from an older page", async () => {
    const task = await newTask(), { workspace } = await task.refused(), folders = executionWorkspaceService(db);
    const page = (await folders.getById(workspace.id))!, receipts = [{ epoch: 1, runId: randomUUID() }];
    await db.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, remoteWorkspaceAbandonedEpochs: receipts } })
      .where(eq(executionWorkspaces.id, workspace.id));
    await folders.update(workspace.id, { metadata: mergeExecutionWorkspaceConfig(page.metadata, { teardownCommand: "echo done" }) });
    expect((await folders.getById(workspace.id))!).toMatchObject({ metadata: { remoteWorkspaceAbandonedEpochs: receipts }, config: { teardownCommand: "echo done" } });
  });

  it("counts a row for the provider's stopped sandbox, which names the refused run only in its metadata, for nothing", async () => {
    const task = await newTask(), first = await task.refused();
    await task.lease(first.runId, { heartbeatRunId: null, issueId: null, status: "pending_cleanup",
      failureReason: "interrupted_sandbox_creation", metadata: { failedCreateCleanup: { runId: first.runId } } });
    expect((await task.start()).authority.epoch).toBe(1);
  });

  it("counts the settings check of an ordinary start, which says nothing about files, for nothing", async () => {
    const task = await newTask(), first = await task.refused();
    await db.insert(workspaceOperations).values({ companyId: task.companyId, executionWorkspaceId: first.workspace.id,
      heartbeatRunId: first.runId, phase: "workspace_config_freshness", status: "succeeded" });
    expect((await task.start()).authority.epoch).toBe(1);
  });

  type Case = { task: Awaited<ReturnType<typeof newTask>>; first: Awaited<ReturnType<Awaited<ReturnType<typeof newTask>>["start"]>> };
  const folder = ({ first }: Case, values: Partial<typeof executionWorkspaces.$inferInsert>) =>
    db.update(executionWorkspaces).set(values).where(eq(executionWorkspaces.id, first.workspace.id));
  const record = (input: Case, values: Partial<Case["first"]["authority"]>, beside: Record<string, unknown> = {}) =>
    folder(input, { metadata: { ...input.first.workspace.metadata, ...beside, remoteWorkspace: { ...input.first.authority, ...values } } });
  const otherTask = async ({ task }: Case) => (await db.insert(issues).values({ companyId: task.companyId, title: "Another task",
    status: "in_progress", assigneeAgentId: task.agentId }).returning())[0]!.id;
  const ended = { status: "expired", releasedAt: new Date() } as const;
  it.each<[string, (input: Case) => Promise<unknown>]>([
    ["an ended sandbox lease names the folder", ({ task, first }) =>
      task.lease(first.runId, { heartbeatRunId: null, executionWorkspaceId: first.workspace.id, ...ended })],
    ["an ended sandbox lease names only the run that made the folder", async ({ task, first }) => {
      await task.refused();
      await task.lease(first.runId, ended);
    }],
    ["a stopped sandbox's lease names only the last run that held it", async ({ task }) => {
      const id = randomUUID(), { runId } = await task.refused();
      await task.lease(runId, { id, providerLeaseId: id, ...ended, cleanupStatus: "success",
        metadata: { remoteExecutionTermination: remoteTerminationReceipt({ id, companyId: task.companyId, heartbeatRunId: runId, provider: "boat",
          providerLeaseId: id }, { providerLeaseId: id, state: "stopped" }) } });
    }],
    ["a save of it was begun", ({ task, first }) => db.insert(executionWorkspaceSnapshots).values({ companyId: task.companyId,
      executionWorkspaceId: first.workspace.id, sourceOperationId: randomUUID(), generation: 1, epoch: 1 })],
    ["an operation ran for it", ({ task, first }) => db.insert(workspaceOperations).values({ companyId: task.companyId,
      executionWorkspaceId: first.workspace.id, heartbeatRunId: first.runId, phase: "remote_workspace_snapshot", status: "failed" })],
    ["a repository was added to it", ({ task, first }) => db.insert(executionWorkspaceRepositories).values({ companyId: task.companyId,
      executionWorkspaceId: first.workspace.id, requestedByIssueId: task.issueId, repositoryIdentity: "https://github.com/example/added",
      repoUrl: "https://github.com/example/added", relativePath: ".paperclip-repositories/added", requestKey: randomUUID() })],
    ["it has a place in a sandbox", input => record(input, { location: { environmentId: input.task.environmentId, leaseId: randomUUID(),
      providerLeaseId: "test-place", remoteCwd: "/test-place" } })],
    ["it names a save", input => record(input, { snapshotId: randomUUID() })],
    ["it names no writer", input => record(input, { writerRunId: null })],
    ["it is at a later epoch", input => record(input, { epoch: 2 })],
    ["an epoch of it was abandoned", input => record(input, {}, { remoteWorkspaceAbandonedEpochs: [{ epoch: 1 }] })],
    ["it was imported", input => record(input, {}, { nativeWorkspaceMigration: { state: "completed" } })],
    ["its files are known to be gone", input => record(input, {}, { workspaceFilesUnavailable: { reason: "test" } })],
    ["it names a provider's sandbox", input => folder(input, { providerRef: "test-place" })],
    ["it was opened somewhere", input => folder(input, { cwd: "/test-place" })],
    ["it is a shared folder", input => folder(input, { mode: "shared_workspace" })],
    ["it is not in use", input => folder(input, { status: "idle" })],
    ["it was made for another task", async input => folder(input, { sourceIssueId: await otherTask(input) })],
    ["a run of another task made it", async input => {
      const { task, first } = input, runId = randomUUID(), issueId = await otherTask(input);
      await db.insert(heartbeatRuns).values({ id: runId, companyId: task.companyId, agentId: task.agentId, issueId, nativeIssueId: issueId, status: "failed" });
      await db.update(activityLog).set({ runId }).where(eq(activityLog.entityId, first.workspace.id));
    }],
    ["nothing shows which run made it", ({ first }) => db.delete(activityLog).where(eq(activityLog.entityId, first.workspace.id))],
    ["its history doesn't say that it was made", ({ first }) => db.update(activityLog).set({ action: "workspace.remote_epoch_abandoned" })
      .where(eq(activityLog.entityId, first.workspace.id))],
    ["its history names an abandoned epoch", ({ task, first }) => db.insert(activityLog).values({ companyId: task.companyId, actorType: "system",
      actorId: "test", action: "workspace.remote_epoch_abandoned", entityType: "execution_workspace", entityId: first.workspace.id, runId: first.runId })],
  ])("raises the epoch as before when %s", async (_name, change) => {
    const task = await newTask(), first = await task.refused();
    await change({ task, first });
    const before = readRemoteWorkspaceAuthority((await task.read(first.workspace.id)).metadata)!;
    const next = await task.start();
    expect(next.workspace.id).toBe(first.workspace.id);
    expect(next.authority).toMatchObject({ epoch: before.epoch + 1, writerRunId: next.runId });
  });

  it("raises the epoch for a start that recovers another one's work", async () => {
    const task = await newTask(), first = await task.refused();
    expect((await task.start({ recoverySourceRunIds: [first.runId] })).authority.epoch).toBe(2);
  });

  it("raises the epoch for a start that was asked for a fresh folder", async () => {
    const task = await newTask(), { workspace } = await task.refused();
    const [issue] = await db.select().from(issues).where(eq(issues.id, task.issueId));
    const next = await task.start({ fresh: { attemptId: workspace.id, previousWorkspaceId: workspace.id, expectedBindingRevision: issue!.workspaceBindingRevision } });
    expect(next).toMatchObject({ workspace: { id: workspace.id }, authority: { epoch: 2 } });
  });

  it("raises the epoch when the task isn't bound to the folder yet, only sent to it", async () => {
    const task = await newTask(), { workspace } = await task.refused();
    await db.update(issues).set({ executionWorkspaceId: null }).where(eq(issues.id, task.issueId));
    const next = await task.start({ existingWorkspaceId: workspace.id });
    expect(next).toMatchObject({ workspace: { id: workspace.id }, authority: { epoch: 2 } });
  });

  it("raises the epoch for a start that leaves the task's own folder alone, such as a detached review", async () => {
    const task = await newTask(), first = await task.refused();
    const review = await task.start({ bindIssueWorkspace: false, existingWorkspaceId: first.workspace.id });
    expect(review.workspace.id).toBe(first.workspace.id);
    expect(review.authority.epoch).toBe(2);
  });
});
