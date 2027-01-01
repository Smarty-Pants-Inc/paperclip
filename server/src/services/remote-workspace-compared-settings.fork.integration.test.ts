// test-budget:allow-standalone-db: reservations, saves and restores need the real snapshot ledger and object store.
import { execFile } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeRegisteredClients, companies, createDb, environmentLeases, environments, executionWorkspaces, heartbeatRuns, issues } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageService } from "../storage/types.js";
import { createRemoteAttachmentStager } from "./native-runtime/remote-attachment-staging.js";
import { recordWorkspaceConfigFreshnessOperation } from "./heartbeat/workspaces.js";
import { prepareRemoteWorkspace, readRemoteWorkspaceAuthority, reserveRemoteWorkspace, saveRemoteWorkspace } from "./remote-workspaces.js";
import { workspaceOperationService } from "./workspace-operations.js";

const exec = promisify(execFile);

// A start whose settings had changed compares them and writes that down before it gets the task's files. If it ends before it works,
// the next start needs the folder. Real Postgres, a real folder and a real save; the start's own steps are the ones its preparation takes.
describe("a start that compared its settings and ended before it worked", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: ReturnType<typeof createDb>, root = "", storage: StorageService;
  const companyId = randomUUID(), agentId = randomUUID(), environmentId = randomUUID();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("compared-settings-");
    db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Accounts", issuePrefix: "CMP" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(environments).values({ id: environmentId, name: "Sandboxes", driver: "sandbox", config: {} });
  }, 120_000);
  afterAll(async () => { if (database) await closeRegisteredClients(database.connectionString); await database?.cleanup(); });
  beforeEach(async () => {
    vi.stubEnv("DATABASE_URL", database!.connectionString); vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "compared-settings-")));
    storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(root, "objects"))), provider: "s3" };
  });
  afterEach(async () => { vi.unstubAllEnvs(); await fs.rm(root, { recursive: true, force: true }); });

  /** A sandbox: a folder of its own in which commands really run. */
  async function sandbox(lease: EnvironmentLease) {
    const remoteCwd = path.join(root, lease.id);
    await fs.mkdir(remoteCwd);
    const copy: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => ({ operations: await Promise.all(operations.map(async operation => {
      for (const file of operation.files) {
        await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
        await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
      }
      return { operationId: operation.operationId, filesTransferred: operation.files.length, bytesTransferred: 0 };
    })) });
    const runner: CommandManagedRuntimeRunner = { syncIn: copy, syncOut: copy, execute: async input => {
      const ended = { timedOut: false, signal: null, pid: process.pid, startedAt: new Date().toISOString() };
      try {
        const running = exec(input.command, input.args ?? [], { cwd: input.cwd ?? remoteCwd, env: { ...process.env, ...input.env },
          timeout: input.timeoutMs, maxBuffer: 4 * 1024 * 1024 });
        running.child.stdin?.end(input.stdin ?? "");
        const { stdout, stderr } = await running;
        return { ...ended, exitCode: 0, stdout, stderr };
      } catch (error) {
        const failed = error as { code?: number; stdout?: string; stderr?: string };
        return { ...ended, exitCode: typeof failed.code === "number" ? failed.code : 1, stdout: failed.stdout ?? "", stderr: failed.stderr ?? "" };
      }
    } };
    return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: "daytona", leaseId: lease.id, sandboxId: lease.providerLeaseId,
      timeoutMs: 60_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
  }

  async function task() {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", assigneeAgentId: agentId });
    const start = async (run: Partial<typeof heartbeatRuns.$inferInsert>, existingWorkspaceId: string | null) => {
      const runId = randomUUID(), leaseId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, invocationSource: "assignment", status: "running",
        contextSnapshot: { issueId }, ...run });
      const workspace = await reserveRemoteWorkspace({ db, storage, companyId, issueId, runId, agentId, environmentId, projectId: null,
        projectWorkspaceId: null, existingWorkspaceId, source: { kind: "empty" } });
      /** In a sandbox of its own, or in one that an earlier start left behind. */
      const prepare = async (kept?: { lease: EnvironmentLease; target: Awaited<ReturnType<typeof sandbox>> }) => {
        const [lease] = await db.insert(environmentLeases).values({ id: leaseId, companyId, environmentId, heartbeatRunId: runId, issueId,
          provider: "daytona", providerLeaseId: kept?.lease.providerLeaseId ?? `sandbox-${leaseId}`, status: "active" }).returning();
        const target = kept ? { ...kept.target, leaseId } : await sandbox(lease as EnvironmentLease);
        const prepared = await prepareRemoteWorkspace({ db, storage, workspace, runId, lease: lease as EnvironmentLease, target });
        return { ...prepared, target };
      };
      return { runId, workspace, prepare };
    };
    const first = await start({ runtimeMode: "native", runtimeModeResolvedAt: new Date(), nativeIssueId: issueId }, null);
    const prepared = await first.prepare();
    await fs.writeFile(path.join(prepared.remoteRoot, "march.txt"), "checked\n");
    const saved = await saveRemoteWorkspace({ db, storage, workspace: prepared.workspace, runId: first.runId, lease: prepared.lease, target: prepared.target,
      assertOwned: async () => undefined });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, first.runId));
    return { issueId, snapshotId: saved.snapshotId, workspaceId: first.workspace.id, start: (run: Partial<typeof heartbeatRuns.$inferInsert>) => start(run, first.workspace.id) };
  }

  const compare = (issueId: string, workspaceId: string, runId: string) => recordWorkspaceConfigFreshnessOperation({
    recorder: workspaceOperationService(db).createRecorder({ companyId, heartbeatRunId: runId, executionWorkspaceId: workspaceId, issueId }), runId,
    decision: { action: "replace", reasons: ["execution workspace configuration changed: environment"], changedCategories: ["environment"],
      storedFingerprintPresent: true } as Parameters<typeof recordWorkspaceConfigFreshnessOperation>[0]["decision"],
    hasExistingWorkspace: true, reuseRequested: true, workspaceReused: true, configSnapshotRefreshed: false, previousWorkspaceId: workspaceId, activeWorkspaceId: workspaceId });
  const authority = async (id: string) => readRemoteWorkspaceAuthority((await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, id)))[0]!.metadata);

  /** Saves a run's folder, ends the run, and lists the files that the next start gets in a sandbox of its own. */
  async function savedFiles(t: Awaited<ReturnType<typeof task>>, runId: string, at: Awaited<ReturnType<Awaited<ReturnType<typeof t.start>>["prepare"]>>,
    look?: (root: string) => Promise<void>) {
    await saveRemoteWorkspace({ db, storage, workspace: at.workspace, runId, lease: at.lease, target: at.target, assertOwned: async () => undefined });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    const { remoteRoot } = await (await t.start({ runtimeMode: "native", runtimeModeResolvedAt: new Date(), nativeIssueId: t.issueId })).prepare();
    await look?.(remoteRoot);
    return (await fs.readdir(remoteRoot, { recursive: true, withFileTypes: true })).filter(entry => entry.isFile())
      .map(entry => path.relative(remoteRoot, path.join(entry.parentPath, entry.name)))
      .filter(file => !/^(?:\.git|\.paperclip-runtime)\/|^\.gitignore$/.test(file)).sort();
  }

  it.each<[string, (issueId: string) => Partial<typeof heartbeatRuns.$inferInsert>]>([
    ["of a Runner", issueId => ({ runtimeMode: "native", runtimeModeResolvedAt: new Date(), nativeIssueId: issueId })],
    ["whose runtime was not chosen yet", () => ({ runtimeMode: "legacy", executionStage: "preparing" })],
  ])("gives the folder to the next start as it was saved: one %s", async (_start, run) => {
    const t = await task(), start = await t.start(run(t.issueId));
    await compare(t.issueId, t.workspaceId, start.runId);
    await start.prepare();
    await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(), executionStage: null }).where(eq(heartbeatRuns.id, start.runId));

    const next = await t.start({ runtimeMode: "native", nativeIssueId: t.issueId });
    expect(await authority(t.workspaceId)).toMatchObject({ epoch: 3, writerRunId: next.runId, snapshotId: t.snapshotId, dirty: false });
    expect(await fs.readFile(path.join((await next.prepare()).remoteRoot, "march.txt"), "utf8")).toBe("checked\n");
  }, 60_000);

  it("keeps the folder of a direct adapter that wrote into it before its launch was recorded", async () => {
    const t = await task(), start = await t.start({ runtimeMode: "legacy", runtimeModeResolvedAt: new Date() });
    await compare(t.issueId, t.workspaceId, start.runId);
    // As Grok's own staging does it (remote-project-assets.ts): the agent's skills go into the task's folder, then the launch is recorded.
    // The server dies in between.
    const { remoteRoot } = await start.prepare(), skill = path.join(remoteRoot, ".claude", "skills", "ledger");
    await fs.mkdir(skill, { recursive: true });
    await fs.writeFile(path.join(skill, "SKILL.md"), "the skill as it was then\n");
    await db.update(heartbeatRuns).set({ status: "failed", errorCode: "process_lost", finishedAt: new Date() }).where(eq(heartbeatRuns.id, start.runId));

    await expect(t.start({ runtimeMode: "native", nativeIssueId: t.issueId })).rejects.toThrow("unfinished writer or save");
    expect(await authority(t.workspaceId)).toMatchObject({ epoch: 2, writerRunId: start.runId, dirty: true });
  }, 60_000);

  // Without a download address the server itself puts a message's attachment into the sandbox, before the launch is recorded.
  // A server that dies then never takes it away again. The next start may have the folder, but the file must not become part of it.
  const sent = Buffer.from("a person's own page, for this one message"), native = { runtimeMode: "native", runtimeModeResolvedAt: new Date() } as const;
  /** Where servers before this change put it: into the task's own files. */
  const olderServer = async (root: string) => {
    const at = path.join(".paperclip-inbound", `remote-${randomUUID()}`, "content.pdf");
    await fs.mkdir(path.dirname(path.join(root, at)), { recursive: true, mode: 0o700 });
    await fs.writeFile(path.join(root, at), sent, { mode: 0o600 });
    return at;
  };
  const thisServer = async (root: string, runner: CommandManagedRuntimeRunner) =>
    (await createRemoteAttachmentStager(root, runner)({ body: sent, contentType: "application/pdf" })).workspaceRelativePath;

  it.each([["this server", thisServer], ["a server from before the update", olderServer]])(
    "never saves an attachment that %s left behind when it died before the launch", async (_server, stage) => {
      const t = await task(), start = await t.start({ ...native, nativeIssueId: t.issueId });
      await compare(t.issueId, t.workspaceId, start.runId);
      const kept = await start.prepare(), left = await stage(kept.remoteRoot, kept.target.runner!);
      expect(await fs.readFile(path.join(kept.remoteRoot, left)), "the agent could read it").toEqual(sent);
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "process_lost", finishedAt: new Date() }).where(eq(heartbeatRuns.id, start.runId));
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, kept.lease.id));

      const next = await t.start({ ...native, nativeIssueId: t.issueId }), again = await next.prepare(kept);
      expect(again.remoteRoot, "the same folder, not a restored one").toBe(kept.remoteRoot);
      await fs.writeFile(path.join(again.remoteRoot, "april.txt"), "checked\n");
      // What the agent itself put beside the attachment is its work.
      const note = path.join(".paperclip-inbound", "notes.txt");
      await fs.mkdir(path.dirname(path.join(again.remoteRoot, note)), { recursive: true });
      await fs.writeFile(path.join(again.remoteRoot, note), "page 2 is April\n");
      const files = await savedFiles(t, next.runId, again);
      expect(files).toEqual([note, "april.txt", "march.txt"].sort());
    }, 60_000);

  it("keeps an older attachment that somebody has committed", async () => {
    const t = await task(), start = await t.start({ ...native, nativeIssueId: t.issueId }), prepared = await start.prepare();
    const git = async (root: string, ...args: string[]) => (await exec("git", ["-C", root, "-c", "user.name=Worker", "-c", "user.email=worker@example.com", ...args])).stdout;
    const left = await olderServer(prepared.remoteRoot), other = await olderServer(prepared.remoteRoot);
    await git(prepared.remoteRoot, "init", "--quiet");
    await git(prepared.remoteRoot, "add", "march.txt", left);
    await git(prepared.remoteRoot, "commit", "--quiet", "-m", "March with its page");
    const files = await savedFiles(t, start.runId, prepared, async root =>
      expect(await git(root, "status", "--porcelain", "--untracked-files=no"), "nothing looks deleted").toBe(""));
    expect(files).toContain(left);
    expect(files).not.toContain(other);
  }, 60_000);
});
