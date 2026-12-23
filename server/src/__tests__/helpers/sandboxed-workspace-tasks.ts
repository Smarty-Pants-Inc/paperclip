import { execFile } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { and, desc, eq } from "drizzle-orm";
import { afterAll, aroundEach, beforeAll, expect, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeCheckpointDb, companies, createDb, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots as snapshots, heartbeatRuns, issues, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { createS3StorageProvider } from "../../storage/s3-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { environmentRuntimeService } from "../../services/environment-runtime.js";
import { environmentService } from "../../services/environments.js";
import { workspaceArchive } from "../../services/remote-workspace-snapshot-archive.js";
import { prepareRemoteWorkspace, reserveRemoteWorkspace, saveRemoteWorkspace } from "../../services/remote-workspaces.js";
import { createMaintenanceS3Boundary } from "./maintenance/s3-boundary.js";
import { withMaintenanceProvider } from "./maintenance/server-harness.js";

const exec = promisify(execFile);

/** What the box and its row do for a save that may leave out what the workspace's last whole save has. */
export type LeaveOut = {
  /** Compress the files that the save carries. */
  compress?: boolean;
  /** Name the base in the save's row, as the build that makes such saves will. Default: yes. */
  named?: boolean;
  /** The agent is root in its box: it can change what the box made before the server gets it. Only for an archive that needs a base. */
  change?: (archivePath: string) => Promise<void>;
};
type SaveOptions = { assertOwned?: () => Promise<void>; leaveOut?: LeaveOut };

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
  const listPath = (root: string) => path.join(root, ".paperclip-runtime", "workspace-save-base", "list.json");

  /**
   * A box is a private folder. The shipped scripts run in it as real processes, with the real Git. No product code can
   * leave anything out of a save. For a save that does, this box replaces the archive that the shipped capture left with
   * its own capture of the same folder, and names the base in the save's row, where the database's rules apply.
   */
  function box(remoteCwd: string, lease: EnvironmentLease, runId: string, leaveOut?: LeaveOut): AdapterExecutionTarget {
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
    const capture = async (options: LeaveOut, root: string, published: string, stdout: string) => {
      const [row] = await db.select().from(snapshots).where(and(eq(snapshots.sourceRunId, runId), eq(snapshots.status, "pending")));
      const parent = row!.parentSnapshotId ? await save(row!.parentSnapshotId) : null;
      const base = parent?.baseSnapshotId ? await save(parent.baseSnapshotId) : parent;
      if (base && !row!.baseSnapshotId && options.named !== false) await db.update(snapshots).set({ baseSnapshotId: base.id,
        metadata: { ...row!.metadata, importedWorkspaceChildren: [{ kind: "snapshot_base", workspaceId: base.executionWorkspaceId, snapshotId: base.id }] },
      }).where(eq(snapshots.id, row!.id));
      const archivePath = path.join(published, "workspace.pcws");
      await fs.rm(archivePath);
      const captured = await workspaceArchive({ kind: "capture", cwd: root, archivePath, compressFiles: options.compress,
        keepList: { snapshotId: row!.id, listPath: listPath(root) },
        ...(base ? { base: { snapshotId: base.id, manifestDigest: base.manifestDigest!, listPath: listPath(root) } } : {}) });
      if (options.change && captured.schema.endsWith(".v3")) {
        await options.change(archivePath);
        const bytes = await fs.readFile(archivePath);
        Object.assign(captured, { byteSize: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex"),
          manifestDigest: createHash("sha256").update(bytes.subarray(10, 10 + bytes.readUInt32BE(6))).digest("hex") });
      }
      await fs.writeFile(path.join(published, "receipt.json"), JSON.stringify(captured));
      return JSON.stringify({ ...JSON.parse(stdout), ...captured });
    };
    const runner: CommandManagedRuntimeRunner = { syncIn: transfer, syncOut: transfer, execute: async input => {
      const args = input.args ?? [];
      // Many providers send a command as one shell string, and Linux takes no longer one.
      if (Buffer.byteLength([input.command, ...args].join(" ")) > 131_071) throw new Error("E2BIG");
      const receipt = { pid: process.pid, startedAt: new Date().toISOString(), signal: null, timedOut: false };
      const [, , helper, root, staging] = args, captures = helper?.endsWith("archive.cjs") && staging === path.dirname(helper);
      const published = captures ? path.join(staging!, "captured") : null;
      try {
        // A build that leaves something out keeps that capture apart, so another try of the save never takes it for a whole one.
        if (published && (await fs.readFile(path.join(published, "receipt.json"), "utf8").catch(() => "")).includes("archive.v3")) await fs.rm(published, { recursive: true });
        const { stdout, stderr } = await exec(input.command, args, { cwd: input.cwd ?? remoteCwd,
          env: { PATH: process.env.PATH, HOME: remoteCwd, TMPDIR: os.tmpdir(), ...input.env }, timeout: input.timeoutMs });
        const answer = leaveOut && published && stdout.includes('"layout":"captured"') ? await capture(leaveOut, root!, published, stdout) : stdout;
        return { ...receipt, stdout: answer, stderr, exitCode: 0 };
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
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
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
        target: box(folder, row! as EnvironmentLease, runId) });
      return { runId, providerLeaseId, root: ready.remoteRoot, save: async (options: SaveOptions = {}) => {
        const saved = await saveRemoteWorkspace({ db, storage, workspace: ready.workspace, runId, lease: ready.lease,
          target: box(folder, ready.lease, runId, options.leaveOut), assertOwned: options.assertOwned ?? (async () => undefined) });
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        return saved;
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
  return { get db() { return db; }, get storage() { return storage; }, get directory() { return directory; }, server, store,
    /** A server that has just started holds no checked copies, so it reads everything from the store. */
    restart: () => { storage = server(); },
    task, save, object, listPath,
    refuse: (): never => { throw new Error(REFUSED); },
    requests: (...methods: string[]) => s3.snapshot().requests.filter(request => !methods.length || methods.includes(request.method)).length };
}
