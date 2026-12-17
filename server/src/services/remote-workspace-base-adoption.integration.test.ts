// Fork-only REDs: a new task's workspace starts from its project workspace's base instead of capturing the prepared folder.
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { and, eq } from "drizzle-orm";
import { agents, applyPendingMigrations, closeRegisteredClients, companies, createDb, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issues, projects, projectWorkspaces, workspaceOperations } from "@paperclipai/db";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { readRemoteWorkspaceAuthority, type EnvironmentLease } from "@paperclipai/shared";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import type { StorageService } from "../storage/types.js";
import { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";
import { remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { projectService } from "./projects.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../__tests__/helpers/recovery-postgres.js";

const exec = promisify(execFile);
const suite = recoveryPostgresSupport.supported ? describe : describe.skip;
// The prepared folder a project's provision command makes (dependencies, built tools): the part worth not capturing again.
const PROVISION = "mkdir -p deps && printf 'installed dependency\\n' > deps/lib.txt && printf 'built\\n' > built.txt";

suite("a new task's workspace and its project workspace's base, with real Postgres and filesystem execution", () => {
  let db: ReturnType<typeof createDb>, temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let root: string, storage: StorageService;
  let ids: { company: string; agent: string; environment: string; project: string; source: string; other: string };
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("remote-workspace-base-adoption-");
    await applyPendingMigrations(temporary.connectionString); db = createDb(temporary.connectionString);
  }, 120_000);
  afterAll(async () => {
    try { await closeRegisteredClients(temporary.connectionString); } finally { await temporary?.cleanup(); }
  });
  beforeEach(async () => {
    vi.stubEnv("DATABASE_URL", temporary.connectionString); vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pc-remote-workspace-base-")));
    storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, "objects"))), provider: "s3" };
    ids = Object.fromEntries(["company", "agent", "environment", "project", "source", "other"].map(key => [key, randomUUID()])) as typeof ids;
    await db.insert(companies).values({ id: ids.company, name: "Workspace base proof", issuePrefix: `WB${ids.company.slice(0, 4).toUpperCase()}` });
    await db.insert(agents).values({ id: ids.agent, companyId: ids.company, name: "Native worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: ids.environment, name: `Base proof ${ids.environment}`, driver: "sandbox", config: {} });
    await db.insert(projects).values({ id: ids.project, companyId: ids.company, name: "Main" });
    await db.insert(projectWorkspaces).values([
      { id: ids.source, companyId: ids.company, projectId: ids.project, name: "Main", repoUrl: "https://example.invalid/main.git", sourceType: "git_repo" },
      { id: ids.other, companyId: ids.company, projectId: ids.project, name: "Other", repoUrl: "https://example.invalid/other.git", sourceType: "git_repo" },
    ]);
  });
  afterEach(async () => { await fs.rm(root, { recursive: true, force: true }); vi.unstubAllEnvs(); });

  /** A sandbox whose commands run here, in its own folder, as the lifecycle suite's sandbox does. */
  async function target(name: string, leaseId: string): Promise<Extract<AdapterExecutionTarget, { transport: "sandbox" }>> {
    const remoteCwd = path.join(root, name); await fs.mkdir(remoteCwd);
    const transfer = async (operations: Parameters<NonNullable<CommandManagedRuntimeRunner["syncIn"]>>[0]) => ({ operations: await Promise.all(
      operations.map(async operation => {
        let bytes = 0;
        for (const file of operation.files) {
          await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
          await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
          if (file.kind === "file") bytes += (await fs.stat(file.targetPath)).size;
        }
        return { operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: bytes };
      })) });
    const runner: CommandManagedRuntimeRunner = {
      execute: async input => {
        try {
          const result = await exec(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd, env: { ...process.env, ...input.env },
            timeout: input.timeoutMs, maxBuffer: 4 * 1024 * 1024 });
          return { exitCode: 0, stdout: result.stdout, stderr: result.stderr, timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
        } catch (error) {
          const failed = error as { code?: number; stdout?: string; stderr?: string };
          return { exitCode: typeof failed.code === "number" ? failed.code : 1, stdout: failed.stdout ?? "", stderr: failed.stderr ?? "",
            timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
        }
      },
      syncIn: transfer, syncOut: transfer,
    };
    return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: "daytona", leaseId, sandboxId: `allocation-${leaseId}`,
      timeoutMs: 300_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
  }

  /** A task's run, prepared the way the run orchestrator prepares it, from a project workspace with its commands. */
  async function task(name: string, options: { projectWorkspaceId?: string; provision?: string; runtimeProvision?: string } = {}) {
    const run = randomUUID(), issue = randomUUID(), leaseId = randomUUID(), projectWorkspaceId = options.projectWorkspaceId ?? ids.source;
    const provision = options.provision ?? PROVISION;
    await db.insert(issues).values({ id: issue, companyId: ids.company, title: name, status: "in_progress", assigneeAgentId: ids.agent });
    await db.insert(heartbeatRuns).values({ id: run, companyId: ids.company, agentId: ids.agent, nativeIssueId: issue, runtimeMode: "native", status: "running" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId: ids.company, environmentId: ids.environment, heartbeatRunId: run,
      issueId: issue, provider: "daytona", providerLeaseId: `allocation-${leaseId}`, status: "active" });
    const reserved = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: issue, runId: run, agentId: ids.agent,
      environmentId: ids.environment, projectId: ids.project, projectWorkspaceId, existingWorkspaceId: null, source: { kind: "empty" } });
    // The workspace's own commands, as the realization records them (metadata.config).
    await db.update(executionWorkspaces).set({ metadata: { ...reserved.metadata, config: { provisionCommand: provision,
      ...(options.runtimeProvision ? { runtimeProvisionCommand: options.runtimeProvision } : {}) } } })
      .where(eq(executionWorkspaces.id, reserved.id));
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, reserved.id));
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
    const sandbox = await target(name, leaseId);
    const prepared = await prepareRemoteWorkspace({ db, storage, workspace: workspace!, runId: run, lease: lease as EnvironmentLease,
      target: sandbox, provisionCommand: provision, runtimeProvisionCommand: options.runtimeProvision ?? null });
    const saves = await db.select().from(workspaceOperations).where(and(eq(workspaceOperations.executionWorkspaceId, reserved.id),
      eq(workspaceOperations.phase, "remote_workspace_snapshot")));
    const authority = readRemoteWorkspaceAuthority(prepared.workspace.metadata)!;
    const [first] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, authority.snapshotId!));
    return { run, workspaceId: reserved.id, prepared, sandbox, lease: lease as EnvironmentLease, captures: saves.length, first: first! };
  }

  /** The base: a workspace prepared from the source the ordinary way, named on the project workspace through its update path. */
  async function base() {
    const prepared = await task("base");
    await projectService(db).updateWorkspace(ids.project, ids.source, { metadata: { remoteWorkspaceBaseSnapshotId: prepared.first.id } });
    return prepared;
  }

  it("RED: a new task whose source and commands equal the base's starts from the base, and nothing is captured", async () => {
    const made = await base();
    expect(made.captures).toBe(1);
    const next = await task("next");
    const files = { built: await fs.readFile(path.join(next.prepared.remoteRoot, "built.txt"), "utf8").catch(() => null),
      dependency: await fs.readFile(path.join(next.prepared.remoteRoot, "deps", "lib.txt"), "utf8").catch(() => null) };
    const observed = { captures: next.captures, generation: next.first.generation, manifestDigest: next.first.manifestDigest,
      adoptedFrom: next.first.metadata?.adoptedFrom ?? null, reference: next.prepared.reference.state, files };
    process.stdout.write(`BASE_ADOPTION ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ captures: 0, generation: 1, manifestDigest: made.first.manifestDigest, adoptedFrom: made.first.id,
      reference: "prepared", files: { built: "built\n", dependency: "installed dependency\n" } });
  }, 120_000);

  it.each([
    ["a runtime provision command", { runtimeProvision: "printf 'runtime\\n' > runtime.txt" }],
    ["a different provision command", { provision: `${PROVISION} && printf 'more\\n' > more.txt` }],
  ] as const)("guard: a new task with %s is prepared and captured as before", async (_name, options) => {
    await base();
    const next = await task("next", options);
    expect({ captures: next.captures, adopted: next.first.metadata?.adoptedFrom ?? null }).toEqual({ captures: 1, adopted: null });
  }, 120_000);

  it("guard: a pointer written past the update path to another workspace's unmarked version is not adopted", async () => {
    const other = await task("other", { projectWorkspaceId: ids.other });
    await db.update(projectWorkspaces).set({ metadata: { remoteWorkspaceBaseSnapshotId: other.first.id } }).where(eq(projectWorkspaces.id, ids.source));
    const next = await task("next");
    const sealedRows = (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, ids.company)))
      .filter(row => row.metadata?.sealedAs !== undefined);
    expect({ captures: next.captures, sealedRows: sealedRows.length }).toEqual({ captures: 1, sealedRows: 0 });
  }, 120_000);

  it("RED: the update path refuses a base that is not a version of a workspace prepared from that project workspace", async () => {
    const other = await task("other", { projectWorkspaceId: ids.other });
    const refused = await projectService(db).updateWorkspace(ids.project, ids.source,
      { metadata: { remoteWorkspaceBaseSnapshotId: other.first.id } }).then(() => "accepted", (error: { status?: number }) => error.status);
    expect(refused).toBe(422);
  }, 120_000);

  it("RED: the base's object stays while any version names it, and goes once none does", async () => {
    const made = await base();
    const next = await task("next");
    expect(next.first.metadata?.adoptedFrom).toBe(made.first.id);
    const exists = async () => (await storage.headObject(ids.company, made.first.objectKey!)).exists;
    const retention = () => remoteWorkspaceSnapshotRetentionService(db, { storage, now: () => new Date(Date.now() + 8 * 86_400_000) }).tick();
    // The task saves new work: its adopted first version is superseded, and retention removes that version's record.
    await fs.writeFile(path.join(next.prepared.remoteRoot, "work.txt"), "the task's work\n");
    const [nextWorkspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, next.workspaceId));
    await saveRemoteWorkspace({ db, storage, workspace: nextWorkspace!, runId: next.run, lease: next.lease, target: next.sandbox,
      assertOwned: async () => undefined, boundary: "final" });
    await retention();
    const adoptedRow = (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, next.first.id)))[0]!;
    const whileBaseLives = { adopted: adoptedRow.status, object: await exists() };
    // The base workspace saves too: no version left names the base's object, and it goes.
    await fs.writeFile(path.join(made.prepared.remoteRoot, "refresh.txt"), "a refreshed base\n");
    const [baseWorkspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, made.workspaceId));
    await saveRemoteWorkspace({ db, storage, workspace: baseWorkspace!, runId: made.run, lease: made.lease, target: made.sandbox,
      assertOwned: async () => undefined, boundary: "final" });
    await retention();
    const observed = { whileBaseLives, afterBoth: { object: await exists() } };
    process.stdout.write(`BASE_RETENTION ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ whileBaseLives: { adopted: "deleted", object: true }, afterBoth: { object: false } });
  }, 120_000);
});
