// Fork-only REDs: a new task's workspace starts from its project workspace's base instead of capturing the prepared folder.
import { execFile } from "node:child_process";
import { generateKeyPairSync, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import { agents, applyPendingMigrations, closeRegisteredClients, companies, createDb, environmentLeases, environments,
  executionWorkspaceRepositories, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issues, projects, projectWorkspaces,
  connectionGrants, issueRecoveryActions, secretAccessEvents, toolApplications, toolConnectionInstalls, toolConnections, workspaceOperations } from "@paperclipai/db";
import { secretService } from "./secrets.js";
import { resolveManagedGitHubCredential, resolveManagedGitHubIdentitySelection } from "./git-credentials.js";
import { acquireRunOwnGitHubGrants, runOwnGitHubGrantsCover } from "./remote-workspace-base-grant.js";
import { initializeRunIdentity } from "./run-identity.js";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { readRemoteWorkspaceAuthority, type EnvironmentLease, type RemoteWorkspaceSource } from "@paperclipai/shared";
import { createStorageService } from "../storage/service.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import type { StorageService } from "../storage/types.js";
import { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace, unsettledBaseRepositories } from "./remote-workspaces.js";
import { remoteWorkspaceSnapshotRetentionService } from "./remote-workspace-snapshot-retention.js";
import { retiredRecoveryAttachments } from "./remote-workspace-recovery-attachments.js";
import { clearRemoteWorkspaceLocationForReleasedLease } from "./remote-workspace-snapshot-retention.js";
import { proveRemoteWorkspaceUnchanged } from "./remote-workspace-unchanged-proof.js";
import { FAILED_BEFORE_PROVIDER_TURN_KEY, FAILED_BEFORE_PROVIDER_TURN_SCHEMA, NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE,
  STARTUP_REFUSED_SESSION_CAUSE } from "./native-runtime/failed-before-provider-turn.js";
import { projectService } from "./projects.js";
import { executionWorkspaceService } from "./execution-workspaces.js";
import type { AuthorizationActor } from "./authorization.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "../__tests__/helpers/recovery-postgres.js";

const exec = promisify(execFile);
const BOARD = { type: "board", source: "local_implicit", userId: "local-board" } as const;
const suite = recoveryPostgresSupport.supported ? describe : describe.skip;
// The prepared folder a project's provision command makes (dependencies, built tools): the part worth not capturing again.
// Its dependencies go where installers put them (node_modules beside package.json), which a saved archive leaves out.
const PROVISION = "mkdir -p deps && printf 'installed dependency\\n' > deps/lib.txt && printf 'built\\n' > built.txt"
  + " && printf '{}' > package.json && mkdir -p node_modules/dep && printf 'module\\n' > node_modules/dep/index.js";

suite("a new task's workspace and its project workspace's base, with real Postgres and filesystem execution", () => {
  let db: ReturnType<typeof createDb>, temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let root: string, storage: StorageService;
  let ids: { company: string; agent: string; environment: string; project: string; source: string; other: string; agent2: string; environment2: string };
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
    ids = Object.fromEntries(["company", "agent", "environment", "project", "source", "other", "agent2", "environment2"]
      .map(key => [key, randomUUID()])) as typeof ids;
    await db.insert(companies).values({ id: ids.company, name: "Workspace base proof", issuePrefix: `WB${ids.company.slice(0, 4).toUpperCase()}` });
    await db.insert(agents).values([{ id: ids.agent, companyId: ids.company, name: "Native worker", adapterType: "paperclip_runner" },
      { id: ids.agent2, companyId: ids.company, name: "Other worker", adapterType: "paperclip_runner" }]);
    await db.insert(environments).values([{ id: ids.environment, name: `Base proof ${ids.environment}`, driver: "sandbox", config: {} },
      { id: ids.environment2, name: `Base proof ${ids.environment2}`, driver: "sandbox", config: {} }]);
    await db.insert(projects).values({ id: ids.project, companyId: ids.company, name: "Main" });
    await db.insert(projectWorkspaces).values([
      { id: ids.source, companyId: ids.company, projectId: ids.project, name: "Main", repoUrl: "https://example.invalid/main.git", sourceType: "git_repo" },
      { id: ids.other, companyId: ids.company, projectId: ids.project, name: "Other", repoUrl: "https://example.invalid/other.git", sourceType: "git_repo" },
    ]);
  });
  afterEach(async () => { await fs.rm(root, { recursive: true, force: true }); vi.unstubAllEnvs(); });

  /** A sandbox whose commands run here, in its own folder, as the lifecycle suite's sandbox does. */
  /** A command the sandbox answers itself (a repository host reached over the network, say), or undefined to run it here. */
  let intercept: ((input: Parameters<CommandManagedRuntimeRunner["execute"]>[0]) => { exitCode: number; stdout: string; stderr: string } | undefined) | undefined;
  afterEach(() => { intercept = undefined; });

  async function target(name: string, leaseId: string): Promise<Extract<AdapterExecutionTarget, { transport: "sandbox" }>> {
    // The same name is the same sandbox: an allocation a later run resumes.
    const remoteCwd = path.join(root, name); await fs.mkdir(remoteCwd, { recursive: true });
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
        const intercepted = intercept?.(input);
        if (intercepted) return { ...intercepted, timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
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
  async function task(name: string, options: { projectWorkspaceId?: string; provision?: string; runtimeProvision?: string;
    agentId?: string; environmentId?: string; privateTask?: boolean; failFirstRestore?: boolean; source?: RemoteWorkspaceSource; basePreparation?: boolean; identity?: boolean } = {}) {
    const run = randomUUID(), issue = randomUUID(), leaseId = randomUUID(), projectWorkspaceId = options.projectWorkspaceId ?? ids.source;
    const provision = options.provision === undefined ? PROVISION : options.provision || null, agentId = options.agentId ?? ids.agent;
    await db.insert(issues).values({ id: issue, companyId: ids.company, title: name, status: "in_progress", assigneeAgentId: agentId,
      ...(options.privateTask ? { visibility: "private" } : {}) });
    await db.insert(heartbeatRuns).values({ id: run, companyId: ids.company, agentId, nativeIssueId: issue, runtimeMode: "native", status: "running",
      // A base preparation's run carries the mark its admission sets (heartbeat/workspace-base-preparation.ts).
      ...(options.basePreparation ? { contextSnapshot: { issueId: issue, workspaceBasePreparation: true } } : {}) });
    // The run's captured identity context, as dispatch initializes it for a run of a person's company.
    if (options.identity) await initializeRunIdentity(db, { companyId: ids.company, runId: run, responsibleUserId: null, issueId: issue, cause: "queued" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId: ids.company, environmentId: options.environmentId ?? ids.environment, heartbeatRunId: run,
      issueId: issue, provider: "daytona", providerLeaseId: `allocation-${leaseId}`, status: "active" });
    const reserved = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: issue, runId: run, agentId,
      environmentId: options.environmentId ?? ids.environment, projectId: ids.project, projectWorkspaceId, existingWorkspaceId: null,
      source: options.source ?? { kind: "empty" } });
    // The workspace's own commands, as the realization records them (metadata.config).
    await db.update(executionWorkspaces).set({ metadata: { ...reserved.metadata, config: { provisionCommand: provision,
      ...(options.runtimeProvision ? { runtimeProvisionCommand: options.runtimeProvision } : {}) } } })
      .where(eq(executionWorkspaces.id, reserved.id));
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, reserved.id));
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
    const sandbox = await target(name, leaseId);
    const prepare = (from: StorageService, current: typeof workspace) => prepareRemoteWorkspace({ db, storage: from, workspace: current!,
      runId: run, lease: lease as EnvironmentLease, target: sandbox, provisionCommand: provision, runtimeProvisionCommand: options.runtimeProvision ?? null });
    // A transient storage fault: the first read of a saved object fails; the run's preparation is then tried again.
    let failing = options.failFirstRestore === true;
    const flaky: StorageService = { ...storage, getObject: async (...args: Parameters<StorageService["getObject"]>) => {
      if (failing) { failing = false; throw new Error("transient storage read failure"); }
      return storage.getObject(...args);
    } };
    const prepared = await prepare(flaky, workspace).catch(async error => {
      if (!options.failFirstRestore || failing) throw error;
      const [again] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, reserved.id));
      return prepare(storage, again);
    });
    const saves = await db.select().from(workspaceOperations).where(and(eq(workspaceOperations.executionWorkspaceId, reserved.id),
      eq(workspaceOperations.phase, "remote_workspace_snapshot")));
    const authority = readRemoteWorkspaceAuthority(prepared.workspace.metadata)!;
    const [first] = await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, authority.snapshotId!));
    return { run, workspaceId: reserved.id, prepared, sandbox, lease: lease as EnvironmentLease, captures: saves.length, first: first! };
  }

  /** A run that ends where it is: its writer released with nothing new to save (an unchanged final save), the run over. */
  async function end(prepared: Awaited<ReturnType<typeof task>>) {
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, prepared.workspaceId));
    await saveRemoteWorkspace({ db, storage, workspace: workspace!, runId: prepared.run, lease: prepared.lease, target: prepared.sandbox,
      assertOwned: async () => undefined, boundary: "final" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, prepared.run));
  }

  /** The base: a clean preparation (prepared, its first save taken, no agent turn, ended), named through the update path. */
  async function base(options: Parameters<typeof task>[1] = {}) {
    const prepared = await task("base", options);
    await end(prepared);
    await projectService(db).updateWorkspace(ids.project, ids.source, { metadata: { remoteWorkspaceBaseSnapshotId: prepared.first.id } }, { actor: BOARD });
    return prepared;
  }
  const mark = (snapshotId: string, actor: AuthorizationActor = BOARD) => projectService(db).updateWorkspace(ids.project, ids.source,
    { metadata: { remoteWorkspaceBaseSnapshotId: snapshotId } }, { actor }).then(() => "accepted", (error: { status?: number }) => error.status);

  it("RED: a new task whose source and commands equal the base's starts from the base, and nothing is captured", async () => {
    const made = await base();
    expect(made.captures).toBe(1);
    const next = await task("next");
    const files = { built: await fs.readFile(path.join(next.prepared.remoteRoot, "built.txt"), "utf8").catch(() => null),
      dependency: await fs.readFile(path.join(next.prepared.remoteRoot, "deps", "lib.txt"), "utf8").catch(() => null),
      // Not in the saved archive: the provision command ran again for the adopted workspace.
      installed: await fs.readFile(path.join(next.prepared.remoteRoot, "node_modules", "dep", "index.js"), "utf8").catch(() => null) };
    const observed = { captures: next.captures, generation: next.first.generation, manifestDigest: next.first.manifestDigest,
      adoptedFrom: next.first.metadata?.adoptedFrom ?? null, reference: next.prepared.reference.state, files };
    process.stdout.write(`BASE_ADOPTION ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ captures: 0, generation: 1, manifestDigest: made.first.manifestDigest, adoptedFrom: made.first.id,
      reference: "prepared", files: { built: "built\n", dependency: "installed dependency\n", installed: "module\n" } });
  }, 120_000);

  it("RED: a base whose workspace ever recorded a recovered copy's source is never a base, even with no copy records left", async () => {
    // A base named and adoptable; then its workspace records a copy source, as an import writes it before copying.
    const made = await base();
    await db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata} || ${JSON.stringify({
      remoteWorkspaceRecoverySourceWorkspaces: [randomUUID()] })}::jsonb` }).where(eq(executionWorkspaces.id, made.workspaceId));
    const next = await task("next");
    await db.update(projectWorkspaces).set({ metadata: {} }).where(eq(projectWorkspaces.id, ids.source));
    const observed = { adopted: next.first.metadata?.adoptedFrom ?? null, mark: await mark(made.first.id) };
    process.stdout.write(`BASE_COPY_SOURCE_KEY ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ adopted: null, mark: 422 });
  }, 120_000);

  it.each([
    ["guard: a new task with a runtime provision command", { runtimeProvision: "printf 'runtime\\n' > runtime.txt" }],
    ["guard: a new task with a different provision command than the base ran", { provision: `${PROVISION} && printf 'more\\n' > more.txt` }],
    ["RED: a new task in another environment than the base's", { environmentId: "environment2" }],
  ] as const)("%s is prepared and captured as before", async (_name, options) => {
    await base();
    const next = await task("next", { ...options, ...("environmentId" in options ? { environmentId: ids.environment2 } : {}) });
    expect({ captures: next.captures, adopted: next.first.metadata?.adoptedFrom ?? null }).toEqual({ captures: 1, adopted: null });
  }, 120_000);

  it("RED: a saved version an agent's run wrote is never a base: a final save, or the first version once a later one exists", async () => {
    const worked = await task("worked");
    await fs.writeFile(path.join(worked.prepared.remoteRoot, "agent-work.txt"), "the agent's own work\n");
    await end(worked);
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, worked.workspaceId));
    const final = readRemoteWorkspaceAuthority(workspace!.metadata)!.snapshotId!;
    expect({ final: await mark(final), first: await mark(worked.first.id) }).toEqual({ final: 422, first: 422 });
  }, 120_000);

  it("RED: a preparation whose workspace holds a task repository is never a base", async () => {
    const prepared = await task("with a task repository");
    await end(prepared);
    await db.insert(executionWorkspaceRepositories).values({ companyId: ids.company, executionWorkspaceId: prepared.workspaceId,
      repositoryIdentity: "example.invalid/private", repoUrl: "https://example.invalid/private.git", relativePath: ".paperclip-repositories/private",
      requestKey: randomUUID() });
    expect(await mark(prepared.first.id)).toBe(422);
  }, 120_000);

  it("RED: a base prepared for a private task another agent cannot read is not adopted by that agent's task", async () => {
    await base({ agentId: ids.agent2, privateTask: true });
    const next = await task("next");
    expect({ captures: next.captures, adopted: next.first.metadata?.adoptedFrom ?? null }).toEqual({ captures: 1, adopted: null });
  }, 120_000);

  it("RED: only a caller who may read the base's workspace and its task names it as a base", async () => {
    const prepared = await task("a private base", { agentId: ids.agent2, privateTask: true });
    await end(prepared);
    const agent = { type: "agent", source: "agent_jwt", companyId: ids.company, agentId: ids.agent } as const;
    expect({ agent: await mark(prepared.first.id, agent), nobody: await projectService(db).updateWorkspace(ids.project, ids.source,
      { metadata: { remoteWorkspaceBaseSnapshotId: prepared.first.id } }).then(() => "accepted", (error: { status?: number }) => error.status),
    board: await mark(prepared.first.id) }).toEqual({ agent: 403, nobody: 403, board: "accepted" });
  }, 120_000);

  it("RED: an adopted workspace whose first restore fails runs the provision command when its preparation is tried again", async () => {
    await base();
    const next = await task("next", { failFirstRestore: true });
    const installed = await fs.readFile(path.join(next.prepared.remoteRoot, "node_modules", "dep", "index.js"), "utf8").catch(() => null);
    const [kept] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, next.workspaceId));
    expect({ adopted: next.first.metadata?.adoptedFrom !== undefined, installed, pending: kept!.metadata?.remoteWorkspaceBaseProvisionPending ?? null })
      .toEqual({ adopted: true, installed: "module\n", pending: null });
  }, 120_000);

  it("RED: a base whose workspace lost its saved-repository receipt is not adopted", async () => {
    const made = await base();
    await db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata} - 'remoteWorkspaceSnapshotRepositories'` })
      .where(eq(executionWorkspaces.id, made.workspaceId));
    const next = await task("next");
    expect({ captures: next.captures, adopted: next.first.metadata?.adoptedFrom ?? null }).toEqual({ captures: 1, adopted: null });
  }, 120_000);

  it("RED: with adoption switched off, a new task is prepared and captured as before", async () => {
    await base();
    vi.stubEnv("PAPERCLIP_REMOTE_WORKSPACE_BASE_ADOPTION", "off");
    const next = await task("next");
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

  /** A Git repository the sandbox reaches by path, as a host reaches a repository URL: removing it is a refused read. */
  async function repository(name = "repository") {
    const work = path.join(root, `${name}-work`), bare = path.join(root, `${name}.git`);
    await fs.mkdir(work);
    const git = (...args: string[]) => exec("git", args, { cwd: work, env: { ...process.env, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid",
      GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" } });
    await git("init", "-q", "-b", "main"); await fs.writeFile(path.join(work, "README.md"), "private source\n");
    await git("add", "."); await git("commit", "-q", "-m", "first");
    await exec("git", ["clone", "-q", "--bare", work, bare]);
    return { source: { kind: "git", repoUrl: bare, ref: null } as RemoteWorkspaceSource,
      revoke: () => fs.rename(bare, `${bare}.revoked`) };
  }

  it("guard: a run with no Git grant of its own is not given a Git base, even one any sandbox may read: it clones as before", async () => {
    const repo = await repository();
    await base({ source: repo.source });
    const next = await task("next", { source: repo.source });
    expect({ captures: next.captures, adopted: next.first.metadata?.adoptedFrom ?? null }).toEqual({ captures: 1, adopted: null });
  }, 120_000);

  it("RED: a base whose workspace was reserved again with another source (an edited repository URL) is not marked with it", async () => {
    // The base: a clean preparation of repository A (a private clone, reached by path), not yet named.
    const a = await repository(), b = await repository("other-repository");
    const made = await task("base", { source: a.source });
    await end(made);
    // The project workspace's repository URL is edited (the same project workspace). A later run reserving the base's
    // workspace writes the project's new source into its authority, its saved files unchanged (reserveRemoteWorkspace:
    // { ...authority, source }); that run then ends with the same version, as an unchanged writer is released.
    await projectService(db).updateWorkspace(ids.project, ids.source, { repoUrl: (b.source as { repoUrl: string }).repoUrl }, { actor: BOARD });
    await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,source}', ${JSON.stringify(b.source)}::jsonb)` })
      .where(eq(executionWorkspaces.id, made.workspaceId));
    const outcome = await mark(made.first.id);
    process.stdout.write(`BASE_SOURCE_EDIT ${JSON.stringify({ mark: outcome })}\n`);
    // A's files under B's name: never a base (for B, or anyone).
    expect(outcome).toBe(422);
  }, 120_000);

  it("RED: a run with no grant of its own never reaches a base's private repository through the server's credential", async () => {
    // The server holds a GitHub token of its own (ambient access); the run has no managed identity or grant.
    vi.stubEnv("GITHUB_TOKEN", "server-ambient-token-value");
    const source: RemoteWorkspaceSource = { kind: "git", repoUrl: "https://github.com/example-org/private-source.git", ref: null };
    // The base: a clean preparation, named.
    const made = await task("base");
    await end(made);
    // The base's own source need not be the task's: the grant is decided before any base is matched.
    expect(await mark(made.first.id)).toBe("accepted");
    // The repository host, reached from the sandbox: it lets any request carrying the server's token read the repository.
    const hostReads: Array<{ serverToken: boolean }> = [];
    intercept = input => {
      const args = (input.args ?? []).join(" ");
      if (!args.includes("github.com/example-org/private-source")) return undefined;
      const serverToken = Object.values(input.env ?? {}).some(value => String(value).includes("server-ambient-token-value"));
      hostReads.push({ serverToken });
      if (args.includes("ls-remote") && serverToken) return { exitCode: 0, stdout: JSON.stringify({ readable: true }), stderr: "" };
      return { exitCode: 1, stdout: "", stderr: "remote_workspace_prepare_failed: stage=clone" };
    };
    const outcome = await task("next", { source }).then(next => ({ adopted: next.first.metadata?.adoptedFrom ?? null }), () => ({ adopted: null }));
    const adoptedRows = (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, ids.company)))
      .filter(row => row.metadata?.adoptedFrom !== undefined);
    const observed = { outcome, adoptedRows: adoptedRows.length, adoptionReadWithServerToken: hostReads.some(read => read.serverToken) && adoptedRows.length > 0 };
    process.stdout.write(`BASE_SERVER_TOKEN ${JSON.stringify({ ...observed, hostReads })}\n`);
    expect(observed).toEqual({ outcome: { adopted: null }, adoptedRows: 0, adoptionReadWithServerToken: false });
  }, 120_000);

  it("RED: a run whose managed GitHub identity is configured but unavailable (no grant of its own) never adopts, and asks the host nothing", async () => {
    // The company installed a GitHub connection, but no grant of it matches this run's agent or person.
    const [application] = await db.insert(toolApplications).values({ companyId: ids.company, name: "GitHub", type: "rest_api",
      applicationKey: `github-${ids.company}` }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId: ids.company, applicationId: application!.id, name: "GitHub",
      uid: `github-${ids.company}`, transport: "rest_api", status: "active", enabled: true, config: { sourceTemplateKey: "github" } }).returning();
    await db.insert(toolConnectionInstalls).values({ companyId: ids.company, connectionId: connection!.id, targetType: "company", targetId: ids.company });
    const source: RemoteWorkspaceSource = { kind: "git", repoUrl: "https://github.com/example-org/public-source.git", ref: null };
    const made = await task("base");
    await end(made);
    // The base's own source need not be the task's: the grant is decided before any base is matched.
    expect(await mark(made.first.id)).toBe("accepted");
    // The repository host, reached from the sandbox: the repository is public, so any request may list its refs.
    const hostReads: string[] = [];
    intercept = input => {
      const args = (input.args ?? []).join(" ");
      if (!args.includes("github.com/example-org/public-source")) return undefined;
      hostReads.push(args.includes("ls-remote") ? "ls-remote" : "other");
      if (args.includes("ls-remote")) return { exitCode: 0, stdout: JSON.stringify({ readable: true }), stderr: "" };
      return { exitCode: 1, stdout: "", stderr: "remote_workspace_prepare_failed: stage=clone" };
    };
    const outcome = await task("next", { source, identity: true }).then(next => ({ adopted: next.first.metadata?.adoptedFrom ?? null }), () => ({ adopted: null }));
    const adoptedRows = (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, ids.company)))
      .filter(row => row.metadata?.adoptedFrom !== undefined);
    process.stdout.write(`BASE_UNAVAILABLE_GRANT ${JSON.stringify({ outcome, adoptedRows: adoptedRows.length, hostReads })}\n`);
    expect({ outcome, adoptedRows: adoptedRows.length, adoptionHostReads: hostReads.filter(read => read === "ls-remote").length })
      .toEqual({ outcome: { adopted: null }, adoptedRows: 0, adoptionHostReads: 0 });
  }, 120_000);

  /** A GitHub connection the company installed, and this agent's own (dedicated) grant of it: an identity token, held in a
   * company secret, with no list of the repositories it covers. Acquiring it reads only the secret. */
  async function dedicatedIdentityGrant(agentId: string) {
    const [application] = await db.insert(toolApplications).values({ companyId: ids.company, name: "GitHub identity", type: "rest_api",
      applicationKey: `github-identity-${agentId}` }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId: ids.company, applicationId: application!.id, name: "GitHub",
      uid: `github-identity-${agentId}`, transport: "rest_api", status: "active", enabled: true, config: { sourceTemplateKey: "github" } }).returning();
    await db.insert(toolConnectionInstalls).values({ companyId: ids.company, connectionId: connection!.id, targetType: "company", targetId: ids.company });
    const secret = await secretService(db).create(ids.company, { name: `github-identity-${agentId}`, provider: "local_encrypted",
      value: "agent-identity-token-value" });
    const [grant] = await db.insert(connectionGrants).values({ companyId: ids.company, connectionId: connection!.id, kind: "agent",
      subjectAgentId: agentId, status: "active", credentialSecretRefs: [{ secretId: secret.id, configPath: "oauth.access_token" }],
      providerTenant: { github: { userId: "1001", login: "agent-identity", installationCount: 1, repositoryCount: 1, repositorySelection: "selected",
        installationIds: ["1"], installationOwnerLogins: ["example-org-a"] },
        oauth: { accessTokenExpiresAt: new Date(Date.now() + 30 * 86_400_000).toISOString(), refreshedAt: new Date().toISOString() } } }).returning();
    return grant!;
  }

  it("RED: a grant whose reach over the base's repository is not known (an identity token, no saved list) never adopts it, and the host is not asked", async () => {
    await dedicatedIdentityGrant(ids.agent);
    // Repository B: public, and not one the grant was made for.
    const source: RemoteWorkspaceSource = { kind: "git", repoUrl: "https://github.com/example-org-b/public-source.git", ref: null };
    const made = await task("base");
    await end(made);
    // The base's own source need not be the task's: the grant is decided before any base is matched.
    expect(await mark(made.first.id)).toBe("accepted");
    // The repository host, reached from the sandbox: the repository is public, so any request may list its refs.
    const hostReads: string[] = [];
    intercept = input => {
      const args = (input.args ?? []).join(" ");
      if (!args.includes("github.com/example-org-b/public-source")) return undefined;
      hostReads.push(args.includes("ls-remote") ? "ls-remote" : "other");
      if (args.includes("ls-remote")) return { exitCode: 0, stdout: JSON.stringify({ readable: true }), stderr: "" };
      return { exitCode: 1, stdout: "", stderr: "remote_workspace_prepare_failed: stage=clone" };
    };
    const outcome = await task("next", { source }).then(next => ({ adopted: next.first.metadata?.adoptedFrom ?? null }), () => ({ adopted: null }));
    const adoptedRows = (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, ids.company)))
      .filter(row => row.metadata?.adoptedFrom !== undefined);
    process.stdout.write(`BASE_GRANT_SCOPE ${JSON.stringify({ outcome, adoptedRows: adoptedRows.length, hostReads })}\n`);
    expect({ outcome, adoptedRows: adoptedRows.length, adoptionHostReads: hostReads.filter(read => read === "ls-remote").length })
      .toEqual({ outcome: { adopted: null }, adoptedRows: 0, adoptionHostReads: 0 });
  }, 120_000);

  /** A GitHub App connection the company installed and shared (its organization grant, held as the App's private key in a
   * company secret), whose saved repositories are `repositories`. A new connection: nothing about it is cached. */
  async function sharedAppGrant(status: "active" | "revoked", repositories: string) {
    const key = randomUUID();
    const [application] = await db.insert(toolApplications).values({ companyId: ids.company, name: "GitHub App", type: "rest_api",
      applicationKey: `github-app-${key}` }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId: ids.company, applicationId: application!.id, name: "GitHub App",
      uid: `github-app-${key}`, transport: "rest_api", status: "active", enabled: true, credentialPolicy: "shared",
      config: { sourceTemplateKey: "github", connectionMethodKey: "app-installation",
        methodConfig: { appId: "1234", installationId: "5678", repositories } } }).returning();
    await db.insert(toolConnectionInstalls).values({ companyId: ids.company, connectionId: connection!.id, targetType: "company", targetId: ids.company });
    const { privateKey } = generateKeyPairSync("rsa", { modulusLength: 2048, privateKeyEncoding: { type: "pkcs8", format: "pem" },
      publicKeyEncoding: { type: "spki", format: "pem" } });
    const secret = await secretService(db).create(ids.company, { name: `github-app-key-${key}`, provider: "local_encrypted", value: privateKey });
    await db.insert(connectionGrants).values({ companyId: ids.company, connectionId: connection!.id, kind: "organization", status,
      credentialSecretRefs: [{ secretId: secret.id, configPath: "credentials.privateKey", versionSelector: "latest" }] });
    // Every read of the App's key: the read that signs a request to GitHub (an installation lookup or a token).
    return { keyReads: async () => (await db.select().from(secretAccessEvents).where(eq(secretAccessEvents.secretId, secret.id))).length };
  }

  /** A task whose source is `source` tries to adopt (the base's own source need not match: the grant is decided first). */
  async function adoptionAttempt(source: RemoteWorkspaceSource) {
    const made = await task("base");
    await end(made);
    expect(await mark(made.first.id)).toBe("accepted");
    intercept = input => (input.args ?? []).join(" ").includes("github.com/")
      ? { exitCode: 1, stdout: "", stderr: "remote_workspace_prepare_failed: stage=clone" } : undefined;
    return task("next", { source }).then(next => ({ adopted: next.first.metadata?.adoptedFrom ?? null }), () => ({ adopted: null }));
  }

  it("RED: a revoked shared App grant is never used for a base: its key is not read and GitHub is not asked", async () => {
    const app = await sharedAppGrant("revoked", "example-org/private-base");
    const outcome = await adoptionAttempt({ kind: "git", repoUrl: "https://github.com/example-org/private-base.git", ref: null });
    const observed = { outcome, keyReads: await app.keyReads() };
    process.stdout.write(`BASE_REVOKED_APP ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ outcome: { adopted: null }, keyReads: 0 });
  }, 120_000);

  it("RED: a grant covering only some of a source's repositories acquires nothing: no key is read for the covered one", async () => {
    const app = await sharedAppGrant("active", "example-org/private-base");
    const outcome = await adoptionAttempt({ kind: "git", repoUrl: "https://github.com/example-org/private-base.git", ref: null,
      repositories: [{ id: "other", relativePath: "other", repoUrl: "https://github.com/example-org/not-covered.git", ref: null }] });
    const observed = { outcome, keyReads: await app.keyReads() };
    process.stdout.write(`BASE_PARTIAL_APP ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ outcome: { adopted: null }, keyReads: 0 });
  }, 120_000);

  /** A GitHub connection installed for the company: an App installation saving `repositories`, or an identity (OAuth). */
  async function githubConnection(kind: "app" | "identity", repositories = "") {
    const key = randomUUID();
    const [application] = await db.insert(toolApplications).values({ companyId: ids.company, name: `GitHub ${key}`, type: "rest_api",
      applicationKey: `github-${kind}-${key}` }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId: ids.company, applicationId: application!.id, name: "GitHub",
      uid: `github-${kind}-${key}`, transport: "rest_api", status: "active", enabled: true, credentialPolicy: "per_agent",
      config: kind === "app" ? { sourceTemplateKey: "github", connectionMethodKey: "app-installation",
        methodConfig: { appId: "1234", installationId: "5678", repositories } } : { sourceTemplateKey: "github" } }).returning();
    await db.insert(toolConnectionInstalls).values({ companyId: ids.company, connectionId: connection!.id, targetType: "company", targetId: ids.company });
    const secret = await secretService(db).create(ids.company, { name: `github-${kind}-${key}`, provider: "local_encrypted", value: `credential-${key}` });
    return { connection: connection!, ref: { secretId: secret.id, configPath: kind === "app" ? "credentials.privateKey" : "oauth.access_token" } };
  }

  it("RED: a dedicated App identity that a manager revoked is refused; the member's own identity is never chosen instead", async () => {
    const member = `member-${randomUUID()}`;
    const dedicated = await githubConnection("app", "example-org/private-base");
    await db.insert(connectionGrants).values({ companyId: ids.company, connectionId: dedicated.connection.id, kind: "agent",
      subjectAgentId: ids.agent, status: "revoked", credentialSecretRefs: [dedicated.ref] });
    const personal = await githubConnection("identity");
    await db.insert(connectionGrants).values({ companyId: ids.company, connectionId: personal.connection.id, kind: "user",
      subjectUserId: member, status: "active", credentialSecretRefs: [personal.ref] });
    const selection = await resolveManagedGitHubIdentitySelection(db, ids.company, { agentId: ids.agent, responsibleUserId: member,
      allowStandingDelegation: false, repository: "example-org/private-base" });
    const observed = { chosen: selection.grant?.kind ?? null, refused: Boolean(selection.error) };
    process.stdout.write(`BASE_DEDICATED_REVOKED ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ chosen: null, refused: true });
  }, 120_000);

  it("guard: a revoked dedicated App identity is refused by the whole credential resolution before its key is read", async () => {
    const dedicated = await githubConnection("app", "example-org/private-base");
    await db.insert(connectionGrants).values({ companyId: ids.company, connectionId: dedicated.connection.id, kind: "agent",
      subjectAgentId: ids.agent, status: "revoked", credentialSecretRefs: [dedicated.ref] });
    const resolved = await resolveManagedGitHubCredential(db, secretService(db), ids.company, { agentId: ids.agent,
      allowStandingDelegation: false, repository: "example-org/private-base" });
    const observed = { credential: Boolean(resolved.credential), refused: Boolean(resolved.error),
      keyReads: (await db.select().from(secretAccessEvents).where(eq(secretAccessEvents.secretId, dedicated.ref.secretId))).length };
    process.stdout.write(`BASE_DEDICATED_REVOKED_FULL ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ credential: false, refused: true, keyReads: 0 });
  }, 120_000);

  it("RED: a base's grant check refuses a dedicated App identity that does not list the repository; a listed personal App is never chosen instead", async () => {
    const member = `member-${randomUUID()}`;
    const dedicated = await githubConnection("app", "example-org/other");
    await db.insert(connectionGrants).values({ companyId: ids.company, connectionId: dedicated.connection.id, kind: "agent",
      subjectAgentId: ids.agent, status: "active", credentialSecretRefs: [dedicated.ref] });
    const personal = await githubConnection("app", "example-org/private-base");
    await db.insert(connectionGrants).values({ companyId: ids.company, connectionId: personal.connection.id, kind: "user",
      subjectUserId: member, status: "active", credentialSecretRefs: [personal.ref] });
    const selection = await resolveManagedGitHubIdentitySelection(db, ids.company, { agentId: ids.agent, responsibleUserId: member,
      allowStandingDelegation: false, repository: "example-org/private-base", recordsOnly: true, activeListedOnly: true });
    const observed = { chosen: selection.grant?.kind ?? null, refused: Boolean(selection.error) };
    process.stdout.write(`BASE_DEDICATED_UNLISTED ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ chosen: null, refused: true });
  }, 120_000);

  it("RED: a board base preparation that would reuse a saved workspace is refused before anything is restored or cloned", async () => {
    const used = await task("used");
    await end(used);
    const [owner] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, used.workspaceId));
    const run = randomUUID();
    await db.insert(heartbeatRuns).values({ id: run, companyId: ids.company, agentId: ids.agent, nativeIssueId: owner!.sourceIssueId!, runtimeMode: "native",
      status: "running", contextSnapshot: { issueId: owner!.sourceIssueId!, workspaceBasePreparation: true } });
    const outcome = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: owner!.sourceIssueId!, runId: run, agentId: ids.agent,
      environmentId: ids.environment, projectId: ids.project, projectWorkspaceId: ids.source, existingWorkspaceId: used.workspaceId,
      source: { kind: "git", repoUrl: "https://github.com/example-org/private-base.git", ref: null } })
      .then(() => "reserved", (error: { details?: { code?: string } }) => error.details?.code ?? "failed");
    process.stdout.write(`BASE_PREPARATION_REUSED ${JSON.stringify({ outcome })}\n`);
    expect(outcome).toBe("workspace_base_preparation_reused");
  }, 120_000);

  it("RED: a board base preparation of a GitHub repository spelled over SSH is held to the same coverage: no grant, no clone", async () => {
    // The server holds a GitHub token of its own; the run has no managed identity.
    vi.stubEnv("GITHUB_TOKEN", "server-ambient-token-value");
    const hostCommands: string[] = [];
    intercept = input => {
      const args = (input.args ?? []).join(" ");
      if (args.includes('"probeOnly":true') || !/github\.com/i.test(args)) return undefined;
      hostCommands.push(Object.values(input.env ?? {}).some(value => String(value).includes("server-ambient-token-value")) ? "server token" : "host");
      return { exitCode: 1, stdout: "", stderr: "remote_workspace_prepare_failed: stage=clone" };
    };
    const outcome = await task("base", { basePreparation: true, source: { kind: "git", repoUrl: "git@github.com:example-org/private-base.git", ref: null } })
      .then(() => "prepared", (error: { details?: { code?: string } }) => error.details?.code ?? "failed");
    const observed = { outcome, hostCommands };
    process.stdout.write(`BASE_PREPARATION_SSH ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ outcome: "remote_workspace_base_grant_required", hostCommands: [] });
  }, 120_000);

  it("guard: a board base preparation's clone takes its credential only from its checked grant, never the server's token", async () => {
    vi.stubEnv("GITHUB_TOKEN", "server-ambient-token-value");
    const app = await sharedAppGrant("active", "example-org/private-base");
    const hostCommands: Array<{ serverToken: boolean }> = [];
    intercept = input => {
      const args = (input.args ?? []).join(" ");
      if (args.includes('"probeOnly":true') || !args.includes("github.com/")) return undefined;
      hostCommands.push({ serverToken: Object.values(input.env ?? {}).some(value => String(value).includes("server-ambient-token-value")) });
      return { exitCode: 1, stdout: "", stderr: "remote_workspace_prepare_failed: stage=clone" };
    };
    // Covered from records; here GitHub refuses (or cannot be reached for) the test App's token, so no credential.
    const outcome = await task("base", { basePreparation: true, source: { kind: "git", repoUrl: "https://github.com/example-org/private-base.git", ref: null } })
      .then(() => "prepared", (error: { details?: { code?: string } }) => error.details?.code ?? "failed");
    const observed = { outcome, serverTokenUsed: hostCommands.some(command => command.serverToken), keyRead: await app.keyReads() > 0 };
    process.stdout.write(`BASE_PREPARATION_CHECKED_AUTH ${JSON.stringify({ ...observed, hostCommands })}\n`);
    expect(observed).toEqual({ outcome: "remote_workspace_base_grant_required", serverTokenUsed: false, keyRead: true });
  }, 120_000);

  it("RED: a task's ordinary clone never selects a revoked shared App grant: its key is not read", async () => {
    const app = await sharedAppGrant("revoked", "example-org/private-base");
    // No base: the task's preparation probes its folder (run in the sandbox as is), finds a clone required, and asks for
    // the clone's credential (the ordinary clone path); a request reaching GitHub would be answered here (refused).
    const commands = { probes: 0, hostRequests: 0 };
    intercept = input => {
      const args = (input.args ?? []).join(" ");
      if (args.includes('"probeOnly":true')) { commands.probes += 1; return undefined; }
      if (!args.includes("github.com/")) return undefined;
      commands.hostRequests += 1;
      return { exitCode: 1, stdout: "", stderr: "remote_workspace_prepare_failed: stage=clone" };
    };
    const outcome = await task("next", { source: { kind: "git", repoUrl: "https://github.com/example-org/private-base.git", ref: null } })
      .then(() => "prepared", () => "refused");
    const observed = { outcome, probed: commands.probes > 0, keyReads: await app.keyReads() };
    process.stdout.write(`BASE_CLONE_REVOKED_APP ${JSON.stringify({ ...observed, hostRequests: commands.hostRequests })}\n`);
    // The clone was required (the probe ran and found no folder); its credential never came from the revoked grant.
    expect(observed).toEqual({ outcome: "refused", probed: true, keyReads: 0 });
  }, 120_000);

  it("guard: a board base preparation whose grant covers only some of its GitHub repositories is refused before any key is read", async () => {
    const app = await sharedAppGrant("active", "example-org/private-base");
    const hostCommands: string[] = [];
    intercept = input => {
      if (!(input.args ?? []).join(" ").includes("github.com/")) return undefined;
      hostCommands.push("host");
      return { exitCode: 1, stdout: "", stderr: "remote_workspace_prepare_failed: stage=clone" };
    };
    const outcome = await task("base", { basePreparation: true, source: { kind: "git", repoUrl: "https://github.com/example-org/private-base.git", ref: null,
      repositories: [{ id: "other", relativePath: "other", repoUrl: "https://github.com/example-org/not-covered.git", ref: null }] } })
      .then(() => "prepared", (error: { details?: { code?: string } }) => error.details?.code ?? "failed");
    const observed = { outcome, hostCommands: hostCommands.length, keyReads: await app.keyReads() };
    process.stdout.write(`BASE_PREPARATION_PREFLIGHT ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ outcome: "remote_workspace_base_grant_required", hostCommands: 0, keyReads: 0 });
  }, 120_000);

  it("RED: a grant revoked between its check and its acquisition is not selected again: its key is not read", async () => {
    const app = await sharedAppGrant("active", "example-org/private-base");
    const repoUrl = "https://github.com/example-org/private-base.git";
    const run = randomUUID(), issue = randomUUID();
    await db.insert(issues).values({ id: issue, companyId: ids.company, title: "next", status: "in_progress", assigneeAgentId: ids.agent });
    await db.insert(heartbeatRuns).values({ id: run, companyId: ids.company, agentId: ids.agent, nativeIssueId: issue, runtimeMode: "native", status: "running" });
    // Stage 1: every repository is checked from records (no read).
    const checked = await runOwnGitHubGrantsCover(db, { companyId: ids.company, runId: run, repoUrls: [repoUrl] });
    expect({ checked: checked?.length ?? 0, keyReads: await app.keyReads() }).toEqual({ checked: 1, keyReads: 0 });
    // The grant is revoked now (its secret references stay).
    await db.update(connectionGrants).set({ status: "revoked" }).where(eq(connectionGrants.id, checked![0]!.checked.grantId));
    // Stage 2: the acquisition selects the checked grant again, pinned, exactly as the base grant's acquisition asks.
    const pinned = await resolveManagedGitHubCredential(db, secretService(db), ids.company, { agentId: ids.agent, heartbeatRunId: run,
      repository: checked![0]!.checked.repository, allowStandingDelegation: false, issueId: issue, responsibleUserId: null,
      explicitGrantId: checked![0]!.checked.grantId, activeListedOnly: true } as Parameters<typeof resolveManagedGitHubCredential>[3]).catch(() => null);
    const observed = { credential: Boolean(pinned?.credential), keyReads: await app.keyReads() };
    process.stdout.write(`BASE_REVOKED_RACE ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ credential: false, keyReads: 0 });
    // And the base grant's own acquisition of the checked set gives nothing.
    if (typeof acquireRunOwnGitHubGrants === "function") {
      expect(await acquireRunOwnGitHubGrants(db, { companyId: ids.company, runId: run, checked: checked! })).toBeNull();
      expect(await app.keyReads()).toBe(0);
    }
  }, 120_000);

  it("RED: a shared App whose saved list is narrowed between the check and the acquisition: its key is never read", async () => {
    const app = await sharedAppGrant("active", "example-org/private-base");
    const repoUrl = "https://github.com/example-org/private-base.git";
    const run = randomUUID(), issue = randomUUID();
    await db.insert(issues).values({ id: issue, companyId: ids.company, title: "next", status: "in_progress", assigneeAgentId: ids.agent });
    await db.insert(heartbeatRuns).values({ id: run, companyId: ids.company, agentId: ids.agent, nativeIssueId: issue, runtimeMode: "native", status: "running" });
    const checked = await runOwnGitHubGrantsCover(db, { companyId: ids.company, runId: run, repoUrls: [repoUrl] });
    expect(checked?.length ?? 0).toBe(1);
    // A manager narrows the App's saved repositories: the checked repository is no longer one of them.
    const [grant] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, checked![0]!.checked.grantId));
    const [connection] = await db.select().from(toolConnections).where(eq(toolConnections.id, grant!.connectionId));
    await db.update(toolConnections).set({ config: { ...connection!.config, methodConfig: {
      ...(connection!.config.methodConfig as Record<string, unknown>), repositories: "example-org/other" } } })
      .where(eq(toolConnections.id, connection!.id));
    const acquired = await acquireRunOwnGitHubGrants(db, { companyId: ids.company, runId: run, checked: checked! });
    const observed = { acquired: acquired !== null, keyReads: await app.keyReads() };
    process.stdout.write(`BASE_DELISTED_RACE ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ acquired: false, keyReads: 0 });
  }, 120_000);

  it("guard: a grant covering every repository of the source is the one whose key is read (the witness sees a read)", async () => {
    const app = await sharedAppGrant("active", "example-org/private-base");
    const outcome = await adoptionAttempt({ kind: "git", repoUrl: "https://github.com/example-org/private-base.git", ref: null });
    const observed = { outcome, keyRead: await app.keyReads() > 0 };
    process.stdout.write(`BASE_COVERED_APP ${JSON.stringify(observed)}\n`);
    // Here GitHub refuses the test App's request (or cannot be reached): no token, so nothing is adopted.
    expect(observed).toEqual({ outcome: { adopted: null }, keyRead: true });
  }, 120_000);

  it("RED: an unfinished adoption is never delivered to another run without its own grant for the base's repositories", async () => {
    // The base: a real clone of a private repository (reached by path), prepared and named.
    const repo = await repository();
    const made = await base({ source: repo.source });
    // A first run's adoption committed (the adopted version and its pending marker), as adoption writes it before the first
    // restore, and that restore then failed; the run ended.
    const first = randomUUID(), issueId = randomUUID(), leaseId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId: ids.company, title: "next", status: "in_progress", assigneeAgentId: ids.agent });
    await db.insert(heartbeatRuns).values({ id: first, companyId: ids.company, agentId: ids.agent, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    const reserved = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId, runId: first, agentId: ids.agent,
      environmentId: ids.environment, projectId: ids.project, projectWorkspaceId: ids.source, existingWorkspaceId: null, source: repo.source });
    await db.update(executionWorkspaces).set({ metadata: { ...reserved.metadata, config: { provisionCommand: PROVISION } } }).where(eq(executionWorkspaces.id, reserved.id));
    const authority = readRemoteWorkspaceAuthority(reserved.metadata)!;
    const [operation] = await db.insert(workspaceOperations).values({ companyId: ids.company, executionWorkspaceId: reserved.id,
      heartbeatRunId: first, issueId, phase: "remote_workspace_base_adoption", status: "succeeded", finishedAt: new Date(),
      metadata: { epoch: authority.epoch, generation: 1, baseSnapshotId: made.first.id } }).returning();
    const [adopted] = await db.insert(executionWorkspaceSnapshots).values({ companyId: ids.company, executionWorkspaceId: reserved.id,
      sourceOperationId: operation!.id, sourceRunId: first, parentSnapshotId: null, generation: 1, epoch: authority.epoch, status: "committed",
      format: made.first.format, objectKey: made.first.objectKey, sha256: made.first.sha256, byteSize: made.first.byteSize, key: made.first.key,
      manifestDigest: made.first.manifestDigest, deleteAfter: null,
      metadata: { adoptedFrom: made.first.id, sealedAs: { workspaceId: made.workspaceId, id: made.first.id, generation: made.first.generation } } }).returning();
    await db.update(executionWorkspaces).set({ metadata: { ...reserved.metadata, config: { provisionCommand: PROVISION },
      remoteWorkspace: { ...authority, snapshotId: adopted!.id, writerRunId: null }, remoteWorkspaceBaseProvisionPending: adopted!.id } })
      .where(eq(executionWorkspaces.id, reserved.id));
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), errorCode: "remote_workspace_restore_failed" }).where(eq(heartbeatRuns.id, first));
    // The task's next run: another run, with no grant of its own for that repository.
    const next = randomUUID();
    await db.insert(heartbeatRuns).values({ id: next, companyId: ids.company, agentId: ids.agent, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId: ids.company, environmentId: ids.environment, heartbeatRunId: next,
      issueId, provider: "daytona", providerLeaseId: `allocation-${leaseId}`, status: "active" });
    const taken = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId, runId: next, agentId: ids.agent,
      environmentId: ids.environment, projectId: ids.project, projectWorkspaceId: ids.source, existingWorkspaceId: reserved.id, source: repo.source });
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
    const sandbox = await target("successor", leaseId);
    const outcome = await prepareRemoteWorkspace({ db, storage, workspace: taken, runId: next, lease: lease as EnvironmentLease, target: sandbox,
      provisionCommand: PROVISION }).then(prepared => ({ prepared: true, root: prepared.remoteRoot }),
      (error: { details?: { code?: string } }) => ({ prepared: false, code: error.details?.code ?? null }));
    const delivered = "root" in outcome ? await fs.readFile(path.join(outcome.root as string, "README.md"), "utf8").catch(() => null) : null;
    const [kept] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, reserved.id));
    process.stdout.write(`BASE_PENDING_SUCCESSOR ${JSON.stringify({ outcome, delivered })}\n`);
    expect({ outcome, delivered, kept: readRemoteWorkspaceAuthority(kept!.metadata)?.snapshotId, pending: kept!.metadata?.remoteWorkspaceBaseProvisionPending })
      .toEqual({ outcome: { prepared: false, code: "remote_workspace_base_grant_required" }, delivered: null, kept: adopted!.id, pending: adopted!.id });
  }, 120_000);

  /**
   * An unfinished adoption that a recovery save moved past: a first run adopted the base (its adopted version S1 and the
   * pending marker, as adoption writes them before the first restore); its provision then failed after changing a captured
   * file, so the marker stayed, and saved-work recovery published S2 (clean, released, S1 superseded) and recorded the
   * recovery's receipt on the run. The state is written as those steps write it; S2 names the same stored archive.
   */
  async function unfinishedAdoptionAfterRecoverySave(name = "repository") {
    const repo = await repository(name);
    const made = await base({ source: repo.source });
    const first = randomUUID(), issueId = randomUUID(), firstLease = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId: ids.company, title: "next", status: "in_progress", assigneeAgentId: ids.agent });
    await db.insert(heartbeatRuns).values({ id: first, companyId: ids.company, agentId: ids.agent, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
    const reserved = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId, runId: first, agentId: ids.agent,
      environmentId: ids.environment, projectId: ids.project, projectWorkspaceId: ids.source, existingWorkspaceId: null, source: repo.source });
    const authority = readRemoteWorkspaceAuthority(reserved.metadata)!;
    const archive = { format: made.first.format, objectKey: made.first.objectKey, sha256: made.first.sha256, byteSize: made.first.byteSize,
      key: made.first.key, manifestDigest: made.first.manifestDigest };
    const [adoption] = await db.insert(workspaceOperations).values({ companyId: ids.company, executionWorkspaceId: reserved.id,
      heartbeatRunId: first, issueId, phase: "remote_workspace_base_adoption", status: "succeeded", finishedAt: new Date(),
      metadata: { epoch: authority.epoch, generation: 1, baseSnapshotId: made.first.id } }).returning();
    const [s1] = await db.insert(executionWorkspaceSnapshots).values({ companyId: ids.company, executionWorkspaceId: reserved.id,
      sourceOperationId: adoption!.id, sourceRunId: first, parentSnapshotId: null, generation: 1, epoch: authority.epoch, status: "superseded",
      ...archive, deleteAfter: null,
      metadata: { adoptedFrom: made.first.id, sealedAs: { workspaceId: made.workspaceId, id: made.first.id, generation: made.first.generation } } }).returning();
    const [action] = await db.insert(issueRecoveryActions).values({ companyId: ids.company, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${first}`, status: "resolved", outcome: "restored",
      ownerType: "system", nextAction: "Recovered", resolvedAt: new Date(),
      evidence: { runId: first, workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: first, status: "recovered",
        stage: "saving_receipts", attempt: 1, requestIds: [] } } }).returning();
    const [recovery] = await db.insert(workspaceOperations).values({ companyId: ids.company, executionWorkspaceId: reserved.id,
      heartbeatRunId: first, issueId, phase: "workspace_recovery", status: "succeeded", finishedAt: new Date(), metadata: {} }).returning();
    const [s2] = await db.insert(executionWorkspaceSnapshots).values({ companyId: ids.company, executionWorkspaceId: reserved.id,
      sourceOperationId: recovery!.id, sourceRunId: first, parentSnapshotId: s1!.id, generation: 2, epoch: authority.epoch, status: "committed",
      ...archive, deleteAfter: null,
      // The saved archive is the stored base object, sealed under the base's identity, as the adopted version names it.
      metadata: { sealedAs: { workspaceId: made.workspaceId, id: made.first.id, generation: made.first.generation } } }).returning();
    await db.update(workspaceOperations).set({ metadata: { recoveryActionId: action!.id, snapshotId: s2!.id, storage: "remote_workspace",
      leaseId: firstLease, providerLeaseId: `allocation-${firstLease}`, epoch: authority.epoch, sha256: s2!.sha256, generation: 2 } })
      .where(eq(workspaceOperations.id, recovery!.id));
    const remoteCwd = path.join(root, "first", ".paperclip-workspaces", `${reserved.id}-${authority.epoch}`);
    await db.update(executionWorkspaces).set({ metadata: { ...reserved.metadata, config: { provisionCommand: PROVISION },
      remoteWorkspace: { ...authority, snapshotId: s2!.id, writerRunId: null, dirty: false, location: null },
      remoteWorkspaceBaseProvisionPending: s1!.id } }).where(eq(executionWorkspaces.id, reserved.id));
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), errorCode: "remote_workspace_provision_failed",
      runnerProfileJson: { remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: reserved.id, leaseId: firstLease,
        providerLeaseId: `allocation-${firstLease}`, remoteCwd, epoch: authority.epoch, state: "saved", snapshotId: s2!.id } } })
      .where(eq(heartbeatRuns.id, first));
    return { repo, first, issueId, workspaceId: reserved.id, s1: s1!.id, s2: s2!.id };
  }

  /** A run of the task, prepared the way the run orchestrator prepares it, in the sandbox `name` (an allocation of its own,
   * or `resume`'s, which it takes over as that allocation's next lease). */
  async function runOn(state: Awaited<ReturnType<typeof unfinishedAdoptionAfterRecoverySave>>, name: string,
    workspace: { existingWorkspaceId: string | null; recoverySourceRunIds?: string[]; fresh?: true }, resume?: { providerLeaseId: string },
    retryOf?: string) {
    const run = randomUUID(), leaseId = randomUUID();
    // A fresh workspace (the task's Retry in a new isolated workspace) replaces the task's bound one, as the Retry asks.
    const [bound] = await db.select().from(issues).where(eq(issues.id, state.issueId));
    const fresh = workspace.fresh ? { attemptId: randomUUID(), previousWorkspaceId: bound!.executionWorkspaceId,
      expectedBindingRevision: bound!.workspaceBindingRevision } : undefined;
    await db.insert(heartbeatRuns).values({ id: run, companyId: ids.company, agentId: ids.agent, nativeIssueId: state.issueId, runtimeMode: "native", status: "running",
      // A task Retry of an earlier run: its recovery follows that run (recovery-run-ancestry.ts).
      ...(retryOf ? { retryOfRunId: retryOf, contextSnapshot: { issueId: state.issueId, taskRetryRequestId: randomUUID() } } : {}) });
    await db.insert(environmentLeases).values({ id: leaseId, companyId: ids.company, environmentId: ids.environment, heartbeatRunId: run,
      issueId: state.issueId, provider: "daytona", providerLeaseId: resume?.providerLeaseId ?? `allocation-${leaseId}`, status: "active" });
    const taken = await reserveRemoteWorkspace({ db, storage, companyId: ids.company, issueId: state.issueId, runId: run, agentId: ids.agent,
      environmentId: ids.environment, projectId: ids.project, projectWorkspaceId: ids.source, source: state.repo.source,
      existingWorkspaceId: workspace.existingWorkspaceId, recoverySourceRunIds: workspace.recoverySourceRunIds, fresh });
    if (workspace.fresh) expect(taken.id).not.toBe(state.workspaceId);
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, leaseId));
    const sandbox = await target(name, leaseId);
    const outcome = await prepareRemoteWorkspace({ db, storage, workspace: taken, runId: run, lease: lease as EnvironmentLease, target: sandbox,
      provisionCommand: PROVISION }).then(prepared => ({ prepared: true as const, root: prepared.remoteRoot }),
      (error: { details?: { code?: string }; message?: string }) => ({ prepared: false as const, code: error.details?.code ?? error.message ?? null }));
    const files = (await exec("find", [sandbox.remoteCwd, "-name", "README.md"]).catch(() => ({ stdout: "" }))).stdout.trim().split("\n").filter(Boolean);
    const readable = await Promise.all(files.map(async file => ({ file, text: await fs.readFile(file, "utf8").catch(() => "") })));
    const delivered = readable.filter(entry => entry.text.includes("private source"));
    return { run, lease: lease as EnvironmentLease, sandbox, workspaceId: taken.id, root: outcome.prepared ? outcome.root : null,
      outcome: outcome.prepared ? { prepared: true } : outcome,
      delivered: delivered.length,
      // The base's files as a recovered copy (a fresh workspace's own clone of a repository this run may read is not one).
      copied: delivered.filter(entry => entry.file.includes(`${path.sep}.paperclip-recovered${path.sep}`)).length };
  }

  /** Another run of the task, with no grant of its own, prepared the way the run orchestrator prepares it. */
  async function anotherRun(state: Awaited<ReturnType<typeof unfinishedAdoptionAfterRecoverySave>>, name: string,
    workspace: { existingWorkspaceId: string | null; recoverySourceRunIds?: string[]; fresh?: true }) {
    const { outcome, delivered, copied } = await runOn(state, name, workspace);
    return workspace.fresh ? { outcome, copied } : { outcome, delivered };
  }

  /**
   * A fresh workspace B holding a recovered copy of the unfinished adoption's workspace S: a permitted Retry (a run that
   * holds its own grant) recovered the first run's work into B, saved, and failed. The permitted run's grant is stood in
   * for by S's record being absent while it is prepared (the check a granted run passes; nothing else differs), and put
   * back at once; everything else is the product's own: the import, B's records, its save.
   */
  async function retainedCopyOfUnfinishedAdoption() {
    const state = await unfinishedAdoptionAfterRecoverySave();
    const [s] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, state.workspaceId));
    await db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata} - 'remoteWorkspaceBaseProvisionPending'` })
      .where(eq(executionWorkspaces.id, state.workspaceId));
    const permitted = await runOn(state, "permitted", { existingWorkspaceId: null, recoverySourceRunIds: [state.first], fresh: true });
    await db.update(executionWorkspaces).set({ metadata: s!.metadata }).where(eq(executionWorkspaces.id, state.workspaceId));
    expect(permitted.outcome).toEqual({ prepared: true });
    const [b] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, permitted.workspaceId));
    await saveRemoteWorkspace({ db, storage, workspace: b!, runId: permitted.run, lease: permitted.lease, target: permitted.sandbox,
      assertOwned: async () => undefined, boundary: "final" });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), errorCode: "adapter_failed" }).where(eq(heartbeatRuns.id, permitted.run));
    await db.update(environmentLeases).set({ status: "released", heartbeatRunId: null }).where(eq(environmentLeases.id, permitted.lease.id));
    const [saved] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, permitted.workspaceId));
    const copies = (saved!.metadata?.remoteWorkspaceRecoveredFiles as unknown[] | undefined) ?? [];
    expect(copies.length).toBe(1);
    return { state, permitted, workspaceId: permitted.workspaceId };
  }

  it("guard: two workspaces holding copies of each other (a cycle) require both sources' grants, and refuse a run with neither", async () => {
    const s = await unfinishedAdoptionAfterRecoverySave("repository-s");
    const b = await unfinishedAdoptionAfterRecoverySave("repository-b");
    // Each took a recovered copy of the other (as recordRecoverySourceWorkspace records it before copying).
    for (const [from, to] of [[s.workspaceId, b.workspaceId], [b.workspaceId, s.workspaceId]] as const) {
      await db.update(executionWorkspaces).set({ metadata: sql`${executionWorkspaces.metadata} || ${JSON.stringify({ remoteWorkspaceRecoverySourceWorkspaces: [to] })}::jsonb` })
        .where(eq(executionWorkspaces.id, from));
    }
    const required = async (id: string) => {
      const [row] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, id));
      return ((await unsettledBaseRepositories(db, row!, readRemoteWorkspaceAuthority(row!.metadata)!.source)) ?? []).sort();
    };
    const both = [(s.repo.source as { repoUrl: string }).repoUrl, (b.repo.source as { repoUrl: string }).repoUrl].sort();
    const next = await anotherRun(s, "cycle", { existingWorkspaceId: s.workspaceId });
    const observed = { fromS: await required(s.workspaceId), fromB: await required(b.workspaceId), next: next.outcome };
    process.stdout.write(`BASE_CYCLE ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ fromS: both, fromB: both, next: { prepared: false, code: "remote_workspace_base_grant_required" } });
  }, 180_000);

  it("RED: a recovered copy whose records were dropped and replaced still requires its source's grant", async () => {
    const state = await unfinishedAdoptionAfterRecoverySave();
    const [s] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, state.workspaceId));
    const withoutRecord = sql`${executionWorkspaces.metadata} - 'remoteWorkspaceBaseProvisionPending'`;
    // A permitted task Retry of the first run (its grant stood in for by S's record being absent while it is prepared)
    // recovers the first run's work into a new isolated workspace B. Its turn moves the recovered folder, saves, and fails.
    await db.update(executionWorkspaces).set({ metadata: withoutRecord }).where(eq(executionWorkspaces.id, state.workspaceId));
    const retry = await runOn(state, "moved", { existingWorkspaceId: null, fresh: true }, undefined, state.first);
    expect(retry.outcome).toEqual({ prepared: true });
    const [imported] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, retry.workspaceId));
    expect(((imported!.metadata?.remoteWorkspaceRecoveredFiles as unknown[] | undefined) ?? []).length).toBe(1);
    await fs.rename(path.join(retry.root!, ".paperclip-recovered"), path.join(retry.root!, "kept-notes"));
    const [b] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, retry.workspaceId));
    await saveRemoteWorkspace({ db, storage, workspace: b!, runId: retry.run, lease: retry.lease, target: retry.sandbox,
      assertOwned: async () => undefined, boundary: "final" });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), errorCode: "adapter_failed" }).where(eq(heartbeatRuns.id, retry.run));
    await db.update(environmentLeases).set({ status: "released", heartbeatRunId: null }).where(eq(environmentLeases.id, retry.lease.id));
    // The next permitted run on the same allocation finds the copy gone from its place: its record is dropped.
    const again = await runOn(state, "moved", { existingWorkspaceId: retry.workspaceId }, { providerLeaseId: retry.lease.providerLeaseId! });
    expect(again.outcome).toEqual({ prepared: true });
    const [held] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, retry.workspaceId));
    await saveRemoteWorkspace({ db, storage, workspace: held!, runId: again.run, lease: again.lease, target: again.sandbox,
      assertOwned: async () => undefined, boundary: "final" });
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), errorCode: "adapter_failed" }).where(eq(heartbeatRuns.id, again.run));
    await db.update(environmentLeases).set({ status: "released", heartbeatRunId: null }).where(eq(environmentLeases.id, again.lease.id));
    await db.update(executionWorkspaces).set({ metadata: s!.metadata }).where(eq(executionWorkspaces.id, state.workspaceId));
    // A runtime manager replaces B's metadata with what it knows (the update path of PATCH /execution-workspaces/:id).
    const [current] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, retry.workspaceId));
    const { remoteWorkspaceRecoverySourceWorkspaces: _dropped, ...replacement } = (current!.metadata ?? {}) as Record<string, unknown>;
    await executionWorkspaceService(db).update(retry.workspaceId, { metadata: replacement });
    // The next run, with no grant of its own, on the same allocation: S's base files sit in its folder (moved, kept).
    const next = await runOn(state, "moved", { existingWorkspaceId: retry.workspaceId }, { providerLeaseId: retry.lease.providerLeaseId! });
    const [after] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, retry.workspaceId));
    const observed = { recordsLeft: ((current!.metadata?.remoteWorkspaceRecoveredFiles as unknown[] | undefined) ?? []).length,
      outcome: next.outcome, sourceKept: after!.metadata?.remoteWorkspaceRecoverySourceWorkspaces ?? null };
    process.stdout.write(`BASE_LINEAGE_REPLACED ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ recordsLeft: 0, outcome: { prepared: false, code: "remote_workspace_base_grant_required" },
      sourceKept: [state.workspaceId] });
  }, 180_000);

  it("RED: a retained recovered copy of an unfinished adoption is not reused warm by a later run without its own grant", async () => {
    const { state, permitted, workspaceId } = await retainedCopyOfUnfinishedAdoption();
    // The same allocation resumes for the next run, which holds no grant of its own.
    const next = await runOn(state, "permitted", { existingWorkspaceId: workspaceId }, { providerLeaseId: permitted.lease.providerLeaseId! });
    const [after] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
    const shown = ((after!.metadata?.remoteWorkspaceRecoveredFiles as Array<{ presentedToRunId?: string }> | undefined) ?? [])
      .filter(item => item.presentedToRunId === next.run).length;
    process.stdout.write(`BASE_RETAINED_COPY_WARM ${JSON.stringify({ outcome: next.outcome, shown })}\n`);
    expect({ outcome: next.outcome, shown }).toEqual({ outcome: { prepared: false, code: "remote_workspace_base_grant_required" }, shown: 0 });
    // The copy's source stays recorded on the workspace through its save, whatever becomes of the copy's own record.
    expect(after!.metadata?.remoteWorkspaceRecoverySourceWorkspaces).toEqual([state.workspaceId]);
  }, 180_000);

  it("RED: a retained recovered copy of an unfinished adoption is not restored for a later run without its own grant", async () => {
    const { state, workspaceId } = await retainedCopyOfUnfinishedAdoption();
    // Another allocation: the workspace's save, recovered copy included, is restored there.
    const next = await runOn(state, "cold", { existingWorkspaceId: workspaceId });
    process.stdout.write(`BASE_RETAINED_COPY_COLD ${JSON.stringify(next.outcome)} copied=${next.copied}\n`);
    expect({ outcome: next.outcome, copied: next.copied })
      .toEqual({ outcome: { prepared: false, code: "remote_workspace_base_grant_required" }, copied: 0 });
  }, 180_000);

  it("RED: after a failed provision and a recovery save, another run without its own grant is denied the unfinished adoption", async () => {
    const state = await unfinishedAdoptionAfterRecoverySave();
    const observed = await anotherRun(state, "successor", { existingWorkspaceId: state.workspaceId });
    const [kept] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, state.workspaceId));
    process.stdout.write(`BASE_AFTER_RECOVERY_SAVE ${JSON.stringify(observed)}\n`);
    expect({ ...observed, kept: readRemoteWorkspaceAuthority(kept!.metadata)?.snapshotId, pending: kept!.metadata?.remoteWorkspaceBaseProvisionPending })
      .toEqual({ outcome: { prepared: false, code: "remote_workspace_base_grant_required" }, delivered: 0, kept: state.s2, pending: state.s1 });
  }, 120_000);

  it("RED: a fresh workspace's recovered copy of an unfinished adoption is denied to a run without its own grant", async () => {
    const state = await unfinishedAdoptionAfterRecoverySave();
    const observed = await anotherRun(state, "fresh", { existingWorkspaceId: null, recoverySourceRunIds: [state.first], fresh: true });
    process.stdout.write(`BASE_RECOVERY_COPY ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ outcome: { prepared: false, code: "remote_workspace_base_grant_required" }, copied: 0 });
  }, 120_000);

  it("RED: a run that may no longer read the base's private repository is not given its checked-out tree", async () => {
    const repo = await repository();
    await base({ source: repo.source });
    // The repository host now refuses this run's read (its access was revoked): a fresh clone of it would fail.
    await repo.revoke();
    const outcome = await task("next", { source: repo.source }).then(next => ({ prepared: true, adopted: next.first.metadata?.adoptedFrom ?? null }),
      () => ({ prepared: false, adopted: null }));
    const adoptedRows = (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.companyId, ids.company)))
      .filter(row => row.metadata?.adoptedFrom !== undefined);
    process.stdout.write(`BASE_PRIVATE_GIT ${JSON.stringify({ outcome, adoptedRows: adoptedRows.length })}\n`);
    expect({ outcome, adoptedRows: adoptedRows.length }).toEqual({ outcome: { prepared: false, adopted: null }, adoptedRows: 0 });
  }, 120_000);

  it.each([
    ["RED: recovered files shown only to a base preparation, which had no turn, are not retired", { workspaceBasePreparation: { unchanged: true } }, []],
    ["guard: recovered files shown to a run that had its turn and succeeded are retired", {}, ["shown"]],
  ] as const)("%s", async (_name, resultJson, expected) => {
    const shownTo = randomUUID(), operationId = randomUUID(), sourceRunId = randomUUID(), next = randomUUID();
    await db.insert(heartbeatRuns).values({ id: shownTo, companyId: ids.company, agentId: ids.agent, runtimeMode: "native",
      status: "succeeded", finishedAt: new Date(), resultJson });
    const workspace = { companyId: ids.company, metadata: { remoteWorkspaceRecoveredFiles: [{ operationId, sourceRunId,
      path: `.paperclip-recovered/${operationId}`, provenance: "{}", presentedToRunId: shownTo }] } };
    const retired = await retiredRecoveryAttachments(db, workspace, next);
    expect([...retired].map(id => id === operationId ? "shown" : id)).toEqual(expected);
  }, 60_000);

  /** The run's sandbox is released as by default: destroyed, with its provider's receipt, which clears the workspace's location. */
  async function destroy(prepared: Awaited<ReturnType<typeof task>>) {
    const [lease] = await db.update(environmentLeases).set({ status: "expired", releasedAt: new Date(), cleanupStatus: "success", metadata: { remoteExecutionTermination: {
      schema: "paperclip.remote-termination.v1", companyId: ids.company, runId: prepared.run, leaseId: prepared.lease.id, provider: "daytona",
      providerLeaseId: prepared.lease.providerLeaseId, state: "destroyed", confirmedAt: new Date().toISOString() } } })
      .where(eq(environmentLeases.id, prepared.lease.id)).returning();
    await db.transaction(tx => clearRemoteWorkspaceLocationForReleasedLease({ db: tx, lease: lease as EnvironmentLease }));
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, prepared.workspaceId));
    return readRemoteWorkspaceAuthority(workspace!.metadata)!.location;
  }

  it.each([["named before", true], ["named after", false]] as const)(
    "RED: a base whose sandbox was destroyed on release (as by default), %s the release, is adopted in its environment", async (_name, before) => {
      const prepared = await task("base");
      await end(prepared);
      if (before) expect(await mark(prepared.first.id)).toBe("accepted");
      expect(await destroy(prepared), "the release cleared the location").toBeNull();
      if (!before) expect(await mark(prepared.first.id)).toBe("accepted");
      const next = await task("next");
      expect({ captures: next.captures, adopted: next.first.metadata?.adoptedFrom ?? null }).toEqual({ captures: 0, adopted: prepared.first.id });
    }, 120_000);

  it("RED: a base preparation that refreshes the base does not start from the old base: it prepares and captures its own", async () => {
    const made = await base();
    const refresh = await task("refresh", { basePreparation: true });
    expect({ captures: refresh.captures, adopted: refresh.first.metadata?.adoptedFrom ?? null, generation: refresh.first.generation,
      sameObject: refresh.first.objectKey === made.first.objectKey }).toEqual({ captures: 1, adopted: null, generation: 1, sameObject: false });
  }, 120_000);

  it("RED: a base whose save left out one of its source's repositories is not adopted, so that repository is acquired", async () => {
    const work = path.join(root, "aux-work"), bare = path.join(root, "aux.git");
    await fs.mkdir(work);
    const env = { ...process.env, GIT_AUTHOR_NAME: "t", GIT_AUTHOR_EMAIL: "t@example.invalid", GIT_COMMITTER_NAME: "t", GIT_COMMITTER_EMAIL: "t@example.invalid" };
    await exec("git", ["init", "-q", "-b", "main"], { cwd: work }); await fs.writeFile(path.join(work, "aux.txt"), "auxiliary\n");
    await exec("git", ["add", "."], { cwd: work, env }); await exec("git", ["commit", "-q", "-m", "first"], { cwd: work, env });
    await exec("git", ["clone", "-q", "--bare", work, bare]);
    const source: RemoteWorkspaceSource = { kind: "empty", repositories: [{ id: "aux", relativePath: ".paperclip-repositories/aux", repoUrl: bare, ref: null }] };
    // The base's provision command pruned the auxiliary checkout, so its save's receipt names no repository.
    const made = await task("base", { source, provision: `${PROVISION} && rm -rf .paperclip-repositories/aux` });
    await end(made);
    const [baseWorkspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, made.workspaceId));
    expect((baseWorkspace!.metadata?.remoteWorkspaceSnapshotRepositories as { repositories?: unknown[] } | undefined)?.repositories).toEqual([]);
    const marked = await mark(made.first.id);
    const outcome = await task("next", { source, provision: `${PROVISION} && rm -rf .paperclip-repositories/aux` })
      .then(next => ({ prepared: true, adopted: next.first.metadata?.adoptedFrom ?? null }), (error: Error) => ({ prepared: false, error: error.message }));
    expect({ marked, outcome }).toEqual({ marked: 422, outcome: { prepared: true, adopted: null } });
  }, 120_000);

  it("RED: a project workspace's pointer that is no version id is ignored, and a new project workspace names no base", async () => {
    await db.update(projectWorkspaces).set({ metadata: { remoteWorkspaceBaseSnapshotId: "" } }).where(eq(projectWorkspaces.id, ids.source));
    const outcome = await task("next").then(next => ({ prepared: true, captures: next.captures }), (error: Error) => ({ prepared: false, error: error.message }));
    const created = await projectService(db).createWorkspace(ids.project, { name: "Created", repoUrl: "https://example.invalid/created.git",
      metadata: { remoteWorkspaceBaseSnapshotId: "placeholder", kept: true } });
    expect({ outcome, created: created?.metadata ?? null }).toEqual({ outcome: { prepared: true, captures: 1 }, created: { kept: true } });
  }, 120_000);

  it("RED: an adopted workspace whose provider refused its session before any turn is proven unchanged, so Retry is offered", async () => {
    await base({ provision: "" });
    const next = await task("next", { provision: "" });
    expect(next.first.metadata?.adoptedFrom).toBeDefined();
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), runnerProfileJson: sql`coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb)
      || ${JSON.stringify({ [FAILED_BEFORE_PROVIDER_TURN_KEY]: { schema: FAILED_BEFORE_PROVIDER_TURN_SCHEMA, cause: NATIVE_FAILED_BEFORE_PROVIDER_TURN_CODE,
        technicalCause: STARTUP_REFUSED_SESSION_CAUSE, proof: { source: "runner_ledger", noProviderTurn: true, provenAt: new Date().toISOString() } } })}::jsonb` })
      .where(eq(heartbeatRuns.id, next.run));
    const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, next.workspaceId));
    const proof = await proveRemoteWorkspaceUnchanged(db, { workspace: workspace!, authority: readRemoteWorkspaceAuthority(workspace!.metadata)!,
      callerOwnsWriter: true, isSavedRepository: () => true });
    expect(proof.proven ? "proven" : proof.reason).toBe("proven");
  }, 120_000);

  it("RED: the update path refuses a base that is not a version of a workspace prepared from that project workspace", async () => {
    const other = await task("other", { projectWorkspaceId: ids.other });
    expect(await mark(other.first.id)).toBe(422);
  }, 120_000);

  it("RED: the base's object stays while any version names it, and goes once none does", async () => {
    const made = await base();
    const next = await task("next");
    expect(next.first.metadata?.adoptedFrom).toBe(made.first.id);
    const exists = async () => (await storage.headObject(ids.company, made.first.objectKey!)).exists;
    // One pass of retention over every due version: a tick handles a batch and says when it left more (truncated), as
    // this file's other tests leave versions of their own in the same database.
    const retention = async () => {
      const service = remoteWorkspaceSnapshotRetentionService(db, { storage, now: () => new Date(Date.now() + 8 * 86_400_000) });
      for (let pass = 0; pass < 100 && (await service.tick()).truncated; pass += 1) { /* next batch */ }
    };
    // The task saves new work: its adopted first version is superseded, and retention removes that version's record.
    await fs.writeFile(path.join(next.prepared.remoteRoot, "work.txt"), "the task's work\n");
    const [nextWorkspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, next.workspaceId));
    await saveRemoteWorkspace({ db, storage, workspace: nextWorkspace!, runId: next.run, lease: next.lease, target: next.sandbox,
      assertOwned: async () => undefined, boundary: "final" });
    await retention();
    const adoptedRow = (await db.select().from(executionWorkspaceSnapshots).where(eq(executionWorkspaceSnapshots.id, next.first.id)))[0]!;
    const whileBaseLives = { adopted: adoptedRow.status, object: await exists() };
    // The base is refreshed: its version is superseded as a later save supersedes it (status and grace deadline), and no
    // version left names its object, so it goes.
    await db.update(executionWorkspaceSnapshots).set({ status: "superseded", deleteAfter: new Date() })
      .where(eq(executionWorkspaceSnapshots.id, made.first.id));
    await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,snapshotId}', 'null'::jsonb)` })
      .where(eq(executionWorkspaces.id, made.workspaceId));
    await retention();
    const observed = { whileBaseLives, afterBoth: { object: await exists() } };
    process.stdout.write(`BASE_RETENTION ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual({ whileBaseLives: { adopted: "deleted", object: true }, afterBoth: { object: false } });
  }, 120_000);
});
