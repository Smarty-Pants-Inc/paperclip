import { execFile } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { desc, eq, max } from "drizzle-orm";
import { afterAll, aroundEach, beforeAll, expect, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeCheckpointDb, companies, createDb, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots as snapshots, heartbeatRuns, issues, startEmbeddedPostgresTestDatabase, workspaceOperations, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type EnvironmentLease } from "@paperclipai/shared";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { currentControllerProcessStamp, type ControllerProcess } from "../../services/controller-process-identity.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { environmentService } from "../../services/environments.js";
import { workspaceArchive } from "../../services/remote-workspace-snapshot-archive.js";
import { REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS } from "../../services/remote-workspace-snapshot-retention.js";
import { beginWorkspaceSnapshot, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive, uploadWorkspaceSnapshot } from "../../services/remote-workspace-snapshot-storage.js";
import { persistRunReference, remoteWorkspaceRunReference } from "../../services/remote-workspace-unchanged-release.js";
import { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace } from "../../services/remote-workspaces.js";
import { createMaintenanceS3Boundary } from "./maintenance/s3-boundary.js";
import { withMaintenanceProvider } from "./maintenance/server-harness.js";

const exec = promisify(execFile);

type Captured = Awaited<ReturnType<typeof workspaceArchive>>;
type SaveOptions = {
  /** The agent is root in its box: what its box hands over instead of the archive that the shipped capture made. */
  handsOver?: (archivePath: string) => Promise<Captured>;
};

/** Where a box keeps the list of its last whole save. The folder's runtime directory is never part of a save. */
export const baseListPath = (folder: string) => path.join(folder, ".paperclip-runtime", "workspace-save-base", "list.json");

/** Captures a folder as a later build will: without the files that the base has. The list of the base comes from the base itself. */
export async function captureAgainstBase(input: { db: Db; storage: StorageService; base: typeof snapshots.$inferSelect; folder: string;
  archivePath: string; snapshotId: string; keptList?: boolean }) {
  const { base, folder } = input, listPath = baseListPath(folder), scratch = await fs.mkdtemp(path.join(os.tmpdir(), "base-list-"));
  try {
    if (!input.keptList) {
      const whole = path.join(scratch, "base.pcws");
      await loadWorkspaceSnapshotArchive({ storage: input.storage, bypassCache: true, targetPath: whole, reference: (await getWorkspaceSnapshot(input.db,
        { companyId: base.companyId, workspaceId: base.executionWorkspaceId, snapshotId: base.id }))! });
      const { entries } = JSON.parse((await listBytes(whole)).toString()) as { entries: Array<{ path: string; type: string; size: number; sha256: string }> };
      await fs.mkdir(path.dirname(listPath), { recursive: true });
      await fs.writeFile(listPath, JSON.stringify({ schema: "paperclip.remote-workspace-base-list.v1", snapshotId: base.id, manifestDigest: base.manifestDigest,
        files: entries.filter(entry => entry.type === "file").map(entry => [entry.path, entry.size, entry.sha256]) }));
    }
    const captured = await workspaceArchive({ kind: "capture", cwd: folder, archivePath: input.archivePath,
      keepList: { snapshotId: input.snapshotId, listPath }, base: { snapshotId: base.id, manifestDigest: base.manifestDigest!, listPath } });
    if (!captured.schema.endsWith(".v3")) throw new Error("This folder has no list of the base, so the capture is whole");
    return captured;
  } finally { await fs.rm(scratch, { recursive: true, force: true }); }
}

/** What a row says about its upload before one is published. */
export const UNPUBLISHED = { status: "pending", format: "paperclip.remote-workspace-archive.v1", objectKey: null, sha256: null, byteSize: null, key: null,
  manifestDigest: null } as const;

/** An archive's list as it is stored. The digest of these bytes is the save's. */
async function listBytes(archivePath: string) {
  const archive = await fs.open(archivePath, "r");
  try {
    const head = Buffer.alloc(10); await archive.read(head, 0, 10, 0);
    const list = Buffer.alloc(head.readUInt32BE(6)); await archive.read(list, 0, list.length, 10);
    return list;
  } finally { await archive.close(); }
}

/**
 * Saves a folder as a later build will: without what the workspace's last whole save has. Nothing in the product makes such
 * a save, so this does the later build's part. It reserves the save, names its base, captures the folder against the base,
 * and commits the row. The archive's format, the checks of what is received and the upload are the product's own, and the
 * database's rules apply to the row.
 *
 * It needs no test around it: only a database, a store, the server's key in the environment, and a workspace with a finished
 * save. A script can restore that save into a folder, change the folder and pass it here.
 */
export async function saveAgainstBase(input: {
  db: Db; storage: StorageService; companyId: string; workspaceId: string; folder: string;
  /** The run that saves, if one does. */
  runId?: string;
  /** Changes the archive before the server gets it. */
  change?: (archivePath: string) => Promise<void>;
  /** Stop before the end: with the save only reserved, with its upload in the store before the row says so ("sent"), or after
   * that. The operation has failed, or still runs under an owner that is given here. It is the run's final save, or a checkpoint. */
  leave?: { at: "reserved" | "sent" | "uploaded"; owner?: ControllerProcess; boundary?: string };
}): Promise<string> {
  const { db, storage, companyId, workspaceId, runId, leave } = input;
  const row = async (id: string) => (await db.select().from(snapshots).where(eq(snapshots.id, id)))[0]!;
  const [workspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId));
  const authority = readRemoteWorkspaceAuthority(workspace!.metadata)!, parent = await row(authority.snapshotId!);
  const base = parent.baseSnapshotId ? await row(parent.baseSnapshotId) : parent;
  const [last] = await db.select({ generation: max(snapshots.generation) }).from(snapshots).where(eq(snapshots.executionWorkspaceId, workspaceId));
  const generation = last!.generation! + 1, invocationId = randomUUID(), at = new Date();
  const [operation] = await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId, heartbeatRunId: runId,
    issueId: workspace!.sourceIssueId, phase: "remote_workspace_snapshot", status: "running", metadata: { boundary: leave?.boundary ?? "final", epoch: authority.epoch,
      parentSnapshotId: parent.id, generation, exportCleanup: { ...authority.location, state: "pending" },
      saveWork: { schema: "paperclip.remote-workspace-save-work.v1", activeIds: [invocationId], unknown: false, quiescedAt: null,
        owners: { [invocationId]: leave?.owner ?? currentControllerProcessStamp() } } } }).returning();
  const settle = (status: string, metadata: Record<string, unknown>) => db.update(workspaceOperations).set({ status, finishedAt: at, updatedAt: at,
    metadata: { ...operation!.metadata, ...metadata, saveWork: { ...operation!.metadata!.saveWork as object, activeIds: [], owners: {}, quiescedAt: at.toISOString() } },
  }).where(eq(workspaceOperations.id, operation!.id));
  const fail = () => settle("failed", { lastFailure: { code: "remote_workspace_save_failed", at: at.toISOString() } });
  const { id: snapshotId } = await beginWorkspaceSnapshot(db, { companyId, workspaceId, operationId: operation!.id, runId, parentSnapshotId: parent.id,
    generation, epoch: authority.epoch });
  const scratch = await fs.mkdtemp(path.join(os.tmpdir(), "save-against-base-")), archivePath = path.join(scratch, "workspace.pcws");
  try {
    await db.update(snapshots).set({ baseSnapshotId: base.id }).where(eq(snapshots.id, snapshotId));
    if (leave?.at !== "reserved") {
      await captureAgainstBase({ db, storage, base, folder: input.folder, archivePath, snapshotId, keptList: parent.id !== base.id });
      await input.change?.(archivePath);
      const manifestDigest = createHash("sha256").update(await listBytes(archivePath)).digest("hex");
      await uploadWorkspaceSnapshot({ db, storage, snapshotId, companyId, workspaceId, archivePath, manifestDigest });
      // The row as it was just before the last step of the upload: the attempt is listed, and nothing is published.
      if (leave?.at === "sent") await db.update(snapshots).set(UNPUBLISHED).where(eq(snapshots.id, snapshotId));
    }
    if (leave) { if (!leave.owner) await fail(); return snapshotId; }
    const saved = await row(snapshotId), next = { ...authority, snapshotId, dirty: false, writerRunId: null };
    await db.transaction(async tx => {
      await tx.update(snapshots).set({ status: "committed", updatedAt: at }).where(eq(snapshots.id, snapshotId));
      await tx.update(snapshots).set({ status: "superseded", deleteAfter: new Date(at.getTime() + REMOTE_WORKSPACE_SNAPSHOT_GRACE_MS), updatedAt: at })
        .where(eq(snapshots.id, parent.id));
      await tx.update(executionWorkspaces).set({ updatedAt: at, metadata: { ...workspace!.metadata, remoteWorkspace: next, remoteWorkspaceSnapshotRepositories: {
        ...workspace!.metadata!.remoteWorkspaceSnapshotRepositories as object, snapshotId } } }).where(eq(executionWorkspaces.id, workspaceId));
      if (runId) await persistRunReference(tx, companyId, runId, remoteWorkspaceRunReference(workspaceId, next, "saved"));
    });
    await settle("succeeded", { snapshotId, sha256: saved.sha256 });
    return snapshotId;
  } catch (error) { await fail(); throw error; } finally { await fs.rm(scratch, { recursive: true, force: true }); }
}

/** A database, a store behind HTTP, and tasks whose agents work in their own boxes. Call it inside `describe`. */
export function sandboxedTasks(prefix: string) {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let directory: string, endpoint: string;
  let storage: StorageService, s3: ReturnType<typeof createMaintenanceS3Boundary>;
  /** Told of each object just before the store reads it. If it throws, the store answers with an error. */
  const store: { beforeGet?: (key: string) => Promise<void> } = {};
  const REFUSED = "refused by the test";
  /** A server's own access to the store. Each one keeps its own checked copies. */
  const server = () => createStorageService(createS3StorageProvider({ bucket: "maintenance-test", region: "us-east-1", endpoint, forcePathStyle: true }));
  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), prefix)));
    vi.stubEnv("AWS_ACCESS_KEY_ID", "owned-fixture");
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", "owned-fixture");
    vi.stubEnv("AWS_SESSION_TOKEN", undefined);
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    database = await startEmbeddedPostgresTestDatabase(prefix, { localOnly: true });
    vi.stubEnv("DATABASE_URL", database.connectionString);
    db = createDb(database.connectionString);
  }, 120_000);
  afterAll(async () => {
    if (db) await closeCheckpointDb(db, 1);
    await db?.$client.end();
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await fs.rm(directory, { recursive: true, force: true });
  });
  aroundEach(async run => {
    store.beforeGet = undefined;
    s3 = createMaintenanceS3Boundary({ workspaceSnapshots: true, beforeGet: async key => store.beforeGet?.(key) });
    await withMaintenanceProvider(s3.server, async origin => {
      endpoint = origin;
      storage = server();
      await run();
      expect(s3.snapshot().errors.filter(error => !error.endsWith(REFUSED))).toEqual([]);
    });
  });

  const save = async (id: string) => (await db.select().from(snapshots).where(eq(snapshots.id, id)))[0]!;

  /** A box is a private folder. The shipped scripts run in it as real processes, with the real Git. */
  function box(remoteCwd: string, lease: EnvironmentLease, { handsOver }: SaveOptions = {}): AdapterExecutionTarget {
    const transfer: NonNullable<CommandManagedRuntimeRunner["syncIn"]> = async operations => ({ operations: await Promise.all(
      operations.map(async ({ operationId, files }) => {
        let bytesTransferred = 0;
        for (const file of files) {
          await fs.mkdir(path.dirname(file.targetPath), { recursive: true });
          await fs.cp(file.sourcePath, file.targetPath, { recursive: file.kind === "directory" });
          if (file.kind === "file") bytesTransferred += (await fs.stat(file.targetPath)).size;
        }
        return { operationId, filesTransferred: files.length, bytesTransferred };
      })) });
    const runner: CommandManagedRuntimeRunner = { syncIn: transfer, syncOut: transfer, execute: async input => {
      const args = input.args ?? [];
      // Many providers send a command as one shell string, and Linux takes no longer one.
      if (Buffer.byteLength([input.command, ...args].join(" ")) > 131_071) throw new Error("E2BIG");
      const receipt = { pid: process.pid, startedAt: new Date().toISOString(), signal: null, timedOut: false };
      try {
        const { stdout, stderr } = await exec(input.command, args, { cwd: input.cwd ?? remoteCwd,
          env: { PATH: process.env.PATH, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env }, timeout: input.timeoutMs });
        // The receipt names the folder that the archive lies in.
        const layout = handsOver && /"layout":"(captured(?:-\d+)?)"/.exec(stdout)?.[1];
        if (!layout) return { ...receipt, stdout, stderr, exitCode: 0 };
        const published = path.join(args[4]!, layout), archivePath = path.join(published, "workspace.pcws");
        await fs.rm(archivePath);
        const captured = await handsOver(archivePath);
        await fs.writeFile(path.join(published, "receipt.json"), JSON.stringify(captured));
        return { ...receipt, stdout: JSON.stringify({ ...JSON.parse(stdout), ...captured }), stderr, exitCode: 0 };
      } catch (error) {
        const { code, stdout, stderr } = error as { code?: number; stdout?: string; stderr?: string };
        return { ...receipt, exitCode: typeof code === "number" ? code : 1, stdout: stdout ?? "", stderr: stderr ?? String(error) };
      }
    } };
    return { kind: "remote", transport: "sandbox", remoteCwd, runner, provider: lease.provider, leaseId: lease.id,
      sandboxId: lease.providerLeaseId!, timeoutMs: 120_000 } as Extract<AdapterExecutionTarget, { transport: "sandbox" }>;
  }

  /** One task whose agent works in its own box, saves, and ends. */
  async function task() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "TEST saves", issuePrefix: `S${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "TEST worker", adapterType: "paperclip_runner" });
    const config = { provider: "fake", image: "test", reuseLease: true };
    await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`, driver: "sandbox", config });
    await db.insert(issues).values({ id: issueId, companyId, title: "Work", status: "in_progress", assigneeAgentId: agentId });
    const folders = new Map<string, string>();
    let workspaceId: string | null = null;
    const start = async (providerLeaseId = `sandbox://fake/${randomUUID()}`) => {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running",
        controllerProcess: currentControllerProcessStamp() });
      const reused = folders.has(providerLeaseId), folder = folders.get(providerLeaseId) ?? await fs.mkdtemp(path.join(directory, "box-"));
      folders.set(providerLeaseId, folder);
      const leases = environmentService(db), [previous] = !reused ? [] : await db.select().from(environmentLeases)
        .where(eq(environmentLeases.providerLeaseId, providerLeaseId)).orderBy(desc(environmentLeases.createdAt)).limit(1);
      // The server's own way to hand a box on: the earlier run released it, and its row expires with the new one.
      if (previous?.status === "active") await leases.releaseLease(previous.id, "released", { cleanupStatus: "success" });
      const row = await leases.acquireLease({ companyId, environmentId, heartbeatRunId: runId, issueId, provider: "fake", providerLeaseId,
        leasePolicy: "reuse_by_environment", metadata: { driver: "sandbox", ...config, agentId },
        ...(previous ? { replacesReusableLeaseId: previous.id, executionWorkspaceId: previous.executionWorkspaceId } : {}) });
      const workspace = await reserveRemoteWorkspace({ db, storage, companyId, issueId, runId, agentId, environmentId,
        projectId: null, projectWorkspaceId: null, existingWorkspaceId: null, source: { kind: "empty" } });
      workspaceId = workspace.id;
      const ready = await prepareRemoteWorkspace({ db, storage, workspace, runId, lease: row! as EnvironmentLease,
        target: box(folder, row! as EnvironmentLease) });
      const end = () => db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      return { runId, providerLeaseId, root: ready.remoteRoot,
        save: async (options: SaveOptions = {}) => {
          const saved = await saveRemoteWorkspace({ db, storage, workspace: ready.workspace, runId, lease: ready.lease,
            target: box(folder, ready.lease, options), assertOwned: async () => undefined });
          await end();
          return saved;
        },
        /** The later build's save of this run. The run ends with it, unless it is left unfinished. */
        saveAgainstBase: async (options: Pick<Parameters<typeof saveAgainstBase>[0], "change" | "leave"> = {}) => {
          const id = await saveAgainstBase({ db, storage, companyId, workspaceId: workspace.id, folder: ready.remoteRoot, runId, ...options });
          if (!options.leave) await end();
          return id;
        } };
    };
    const runtime = environmentRuntimeService(db);
    return { companyId, issueId, start, runtime, workspace: async () =>
      (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId!)))[0]! };
  }

  /** The stored object of a save, over the store's own requests. */
  const object = async (id: string) => {
    const { companyId, objectKey } = await save(id), key = objectKey!;
    return {
      exists: async () => (await storage.headObject(companyId, key)).exists,
      read: async () => { const parts: Buffer[] = []; for await (const part of (await storage.getObject(companyId, key)).stream) parts.push(Buffer.from(part)); return Buffer.concat(parts); },
      write: async (body: Buffer) => { await storage.putFile({ companyId, namespace: "workspace-snapshots", objectKey: key, originalFilename: null,
        contentType: "application/octet-stream", body }); },
      remove: () => storage.deleteObject(companyId, key),
    };
  };
  return { get db() { return db; }, get storage() { return storage; }, get directory() { return directory; }, get endpoint() { return endpoint; }, server, store,
    /** A server that has just started holds no checked copies, so it reads everything from the store. */
    restart: () => { storage = server(); },
    task, save, object,
    refuse: (): never => { throw new Error(REFUSED); },
    requests: (...methods: string[]) => s3.snapshot().requests.filter(request => !methods.length || methods.includes(request.method)).length };
}
