// test-budget:allow-standalone-db: cleanup scans every company, and the real ledger, triggers and object store must hold together.
import { execFile } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { promisify } from "node:util";
import { desc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeCheckpointDb, companies, createDb, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots as snapshots, heartbeatRunEvents, heartbeatRuns, issues, nativeRunFinalizations, nativeRunnerCheckpoints,
  startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type EnvironmentLease } from "@paperclipai/shared";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageService } from "../storage/types.js";
import { nextRetainedOrphanDueAt, settleRetainedOrphanSandbox } from "./environment-retained-orphan-settlement.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { environmentService } from "./environments.js";
import { executionWorkspaceService } from "./execution-workspaces.js";
import { heartbeatService } from "./heartbeat.js";
import { preserveNativeFailedWorkspace } from "./native-runtime/native-failed-workspace-recovery.js";
import { PROCESS_START_REQUESTED } from "./native-process-start-events.js";
import { createOwnershipReportState, runOwnershipReconciliationPass, settleOwnableKind } from "./recovery/ownership-invariant-report.js";
import { OWNABLE_KINDS } from "./recovery/ownership-registry.js";
import { readSavedCopyHold } from "./remote-workspace-saved-copy-hold.js";
import { savedWorkspaceCopy } from "./remote-workspace-saved-copy.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "./reusable-sandbox-kept-marker.js";
import { prepareSandboxStopAndRetain } from "./sandbox-stop-and-retain.js";
import { beginWorkspaceSnapshot, reserveWorkspaceSnapshotBase, uploadWorkspaceSnapshot } from "./remote-workspace-snapshot-storage.js";
import { createSavedWorkspaceLoader, prepareRemoteWorkspace, reserveRemoteWorkspace,
  saveRemoteWorkspace } from "./remote-workspaces.js";

const exec = promisify(execFile);
const DAY = 86_400_000;

/** A box that is a private folder: the shipped helpers really run in it. */
function box(remoteCwd: string, lease: EnvironmentLease): AdapterExecutionTarget {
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

describe("a workspace's save, before its box is given up", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let directory: string, objects: string;
  let storage: StorageService;
  beforeAll(async () => {
    directory = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "saved-copy-")));
    objects = path.join(directory, "objects");
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", randomBytes(32).toString("hex"));
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "local_disk");
    vi.stubEnv("PAPERCLIP_STORAGE_LOCAL_DIR", objects);
    database = await startEmbeddedPostgresTestDatabase("saved-copy-", { localOnly: true });
    vi.stubEnv("DATABASE_URL", database.connectionString);
    db = createDb(database.connectionString);
    // Remote workspaces need a shared store. This is the folder the server itself is configured with.
    storage = { ...createStorageService(createLocalDiskStorageProvider(objects)), provider: "s3" };
  }, 120_000);
  afterAll(async () => {
    if (db) await closeCheckpointDb(db, 1);
    await db?.$client.end();
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await fs.rm(directory, { recursive: true, force: true });
  });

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
        target: box(folder, row! as EnvironmentLease) });
      return { runId, providerLeaseId, leaseId: ready.lease.id, root: ready.remoteRoot, save: async () => {
        const saved = await saveRemoteWorkspace({ db, storage, workspace: ready.workspace, runId, lease: ready.lease,
          target: box(folder, ready.lease), assertOwned: async () => undefined });
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
        return saved;
      } };
    };
    const runtime = environmentRuntimeService(db);
    /** What the server does first for a new run: take the workspace over. */
    const reserve = async (store: StorageService) => {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "running" });
      return reserveRemoteWorkspace({ db, storage: store, companyId, issueId, runId, agentId, environmentId,
        projectId: null, projectWorkspaceId: null, existingWorkspaceId: null, source: { kind: "empty" } });
    };
    return { companyId, issueId, start, reserve, runtime, workspace: async () =>
      (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspaceId!)))[0]!,
    finish: async () => {
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, issueId));
      return runtime.destroyReusableSandboxLeases({ companyId, issueId, failureReason: "issue_done" });
    } };
  }
  const lease = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!;
  const save = async (id: string) => (await db.select().from(snapshots).where(eq(snapshots.id, id)))[0]!;
  const objectPath = async (id: string) => path.join(objects, (await save(id)).objectKey!);
  const sweep = () => heartbeatService(db).sweepPendingCleanupLeases();
  /** The store answers neither yes nor no for this save until the returned function is called. */
  async function outage(snapshotId: string) {
    const file = await objectPath(snapshotId);
    await fs.rename(file, `${file}.away`);
    await fs.symlink(file, file);
    return async () => { await fs.rm(file); await fs.rename(`${file}.away`, file); };
  }
  /** What the operator's ownership report says about one kind of record in these companies' data. */
  async function reported(kindId: string, now: Date) {
    const kind = OWNABLE_KINDS.find(entry => entry.id === kindId)!;
    const report = await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), kinds: [kind], now, record: false });
    return { listed: (await kind.listInProgress!(db, 100, 0)).records.map(record => record.recordId),
      overdue: report.violations.filter(violation => violation.kind === kindId && violation.reason === "queue_overdue").map(violation => violation.recordId) };
  }
  it("destroys a finished task's box only while its save can be read back", async () => {
    const kept = await task(), run = await kept.start();
    await fs.writeFile(path.join(run.root, "work"), "only here and in the save");
    const { snapshotId } = await run.save();
    await fs.rm(await objectPath(snapshotId));
    await kept.finish();
    await sweep();
    const held = await lease(run.leaseId), hold = readSavedCopyHold(held.metadata)!;
    expect(held).toMatchObject({ status: "released", cleanupStatus: "success",
      metadata: { savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
    // The operator sees it at once, and hears of it when nobody has decided by its date.
    expect(await reported("environment_saved_copy_hold", new Date())).toEqual({ listed: [run.leaseId], overdue: [] });
    expect(await reported("environment_saved_copy_hold", new Date(Date.parse(hold.decideBy) + 1))).toEqual({ listed: [run.leaseId], overdue: [run.leaseId] });
    // A second finish neither destroys it nor stops it once more.
    await kept.finish();
    await sweep();
    expect(await lease(run.leaseId)).toEqual(held);

    // The next run in that box saves everything again, although nothing changed. Then the box may go.
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, kept.issueId));
    const again = await kept.start(run.providerLeaseId);
    expect(await fs.readFile(path.join(again.root, "work"), "utf8")).toBe("only here and in the save");
    const resaved = await again.save();
    expect(resaved.snapshotId).not.toBe(snapshotId);
    const restored = await createSavedWorkspaceLoader(db, storage)({ companyId: kept.companyId,
      workspaceId: (await kept.workspace()).id, snapshotId: resaved.snapshotId });
    expect(await fs.readFile(path.join(restored.root, "work"), "utf8")).toBe("only here and in the save");
    await restored.cleanup();
    await kept.finish();
    expect(await lease(again.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
    expect((await reported("environment_saved_copy_hold", new Date())).listed).toEqual([]);
  }, 120_000);

  it("asks for a lost save once a day, and destroys the kept box when the save is back", async () => {
    const kept = await task(), run = await kept.start();
    const file = await objectPath((await run.save()).snapshotId);
    await fs.rename(file, `${file}.away`);
    await kept.finish();
    await sweep();
    const settle = () => settleOwnableKind(db, "environment_retained_orphan_sandbox");
    const first = readSavedCopyHold((await lease(run.leaseId)).metadata)!;
    expect(Date.parse(first.nextCheckAt) - Date.parse(first.since)).toBe(DAY);
    // Not due: the box waits, although the save is back.
    await fs.rename(`${file}.away`, file);
    await settle();
    expect((await lease(run.leaseId)).status).toBe("released");
    const due = () => db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{savedCopyHold,nextCheckAt}',
      ${JSON.stringify(new Date(Date.now() - 1000).toISOString())}::jsonb)` }).where(eq(environmentLeases.id, run.leaseId));
    // Due, and still gone: the next day is recorded, the date to decide by stays.
    await fs.rename(file, `${file}.away`);
    await due();
    await settle();
    const second = readSavedCopyHold((await lease(run.leaseId)).metadata)!;
    expect(second).toMatchObject({ state: "gone", since: first.since, decideBy: first.decideBy });
    expect(Date.parse(second.nextCheckAt)).toBeGreaterThan(Date.now() + DAY / 2);
    expect(await nextRetainedOrphanDueAt(db, new Date())).toEqual(new Date(second.nextCheckAt));
    // Due, and back: the ordinary cleanup destroys the box.
    await fs.rename(`${file}.away`, file);
    await due();
    await settle();
    expect(await lease(run.leaseId)).toMatchObject({ status: "pending_cleanup" });
    await sweep();
    expect(await lease(run.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
  }, 120_000);

  it("keeps the box when the save is lost again just before the destroy, and still destroys it later", async () => {
    const kept = await task(), run = await kept.start();
    const file = await objectPath((await run.save()).snapshotId), lose = () => fs.rename(file, `${file}.away`), find = () => fs.rename(`${file}.away`, file);
    const settle = () => settleOwnableKind(db, "environment_retained_orphan_sandbox");
    const due = () => db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{savedCopyHold,nextCheckAt}',
      ${JSON.stringify(new Date(Date.now() - 1000).toISOString())}::jsonb)` }).where(eq(environmentLeases.id, run.leaseId));
    await lose(); await kept.finish(); await sweep();
    const stopped = (await lease(run.leaseId)).metadata!.remoteExecutionTermination;
    await find(); await due(); await settle();
    expect(await lease(run.leaseId)).toMatchObject({ status: "pending_cleanup", metadata: { workspaceRecoveryCleanup: { stopReceipt: stopped } } });
    await lose(); await sweep();
    const held = await lease(run.leaseId);
    expect(held).toMatchObject({ status: "released", cleanupStatus: "success", metadata: { remoteExecutionTermination: stopped, savedCopyHold: { state: "gone" } } });
    expect(held.metadata).not.toHaveProperty("workspaceRecoveryCleanup");
    expect((await reported("environment_saved_copy_hold", new Date())).listed).toEqual([run.leaseId]);
    await find(); await due(); await settle(); await sweep();
    expect(await lease(run.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
  }, 120_000);

  it("leaves a box alone that a person's hold protects, whatever the store says", async () => {
    const kept = await task(), run = await kept.start();
    const { snapshotId } = await run.save();
    await fs.rm(await objectPath(snapshotId));
    const marker = { [REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY]: { runId: run.runId, replacementLeaseId: randomUUID(), recordedAt: new Date().toISOString() } };
    await db.update(environmentLeases).set({ status: "retained", metadata: sql`${environmentLeases.metadata} || ${JSON.stringify(marker)}::jsonb` })
      .where(eq(environmentLeases.id, run.leaseId));
    const before = await lease(run.leaseId);
    const [environment] = await db.select().from(environments).where(eq(environments.id, before.environmentId!));
    expect(await kept.runtime.getDriver("sandbox")!.destroyRunLease!({ environment: environment as never, lease: before as EnvironmentLease })).toBeNull();
    expect(await lease(run.leaseId)).toEqual(before);
  }, 120_000);

  it("keeps a finished task's box through a store outage, then destroys it", async () => {
    const kept = await task(), run = await kept.start();
    const { snapshotId } = await run.save();
    const restore = await outage(snapshotId);
    await kept.finish();
    expect(await lease(run.leaseId)).toMatchObject({ status: "pending_cleanup" });
    await sweep();
    const waiting = await lease(run.leaseId);
    expect(waiting).toMatchObject({ status: "pending_cleanup" });
    expect(waiting.metadata).not.toHaveProperty("sandboxStopAndRetain");
    expect(waiting.metadata).not.toHaveProperty("savedCopyHold");
    await restore();
    await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb` })
      .where(eq(environmentLeases.id, run.leaseId));
    await sweep();
    expect(await lease(run.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
  }, 120_000);

  it("refuses to close a workspace, or to release its abandoned box, while its save is gone", async () => {
    const kept = await task(), run = await kept.start();
    const { snapshotId } = await run.save();
    const readiness = async () => (await executionWorkspaceService(db).getCloseReadiness((await kept.workspace()).id))!;
    expect((await readiness()).warnings).toEqual([]);
    // The task moved on, its box is stopped, and nothing else refers to it.
    const elsewhere = randomUUID();
    await db.insert(executionWorkspaces).values({ id: elsewhere, companyId: kept.companyId, mode: "isolated_workspace",
      strategyType: "project_primary", name: "Another workspace", status: "active", providerType: "cloud_sandbox" });
    await db.update(issues).set({ executionWorkspaceId: elsewhere }).where(eq(issues.id, kept.issueId));
    await db.update(environmentLeases).set({ executionWorkspaceId: (await kept.workspace()).id }).where(eq(environmentLeases.id, run.leaseId));
    await prepareSandboxStopAndRetain(db, await lease(run.leaseId));
    await sweep();
    const settle = () => settleRetainedOrphanSandbox(db, { recordId: run.leaseId, runId: run.runId, companyId: kept.companyId } as never,
      { now: new Date(), proof: { verdict: "gone", reason: "test" } as never });
    const file = await objectPath(snapshotId);
    await fs.rename(file, `${file}.away`);
    expect((await readiness()).warnings).toEqual(["The saved workspace is unavailable. Its remote files were retained."]);
    expect(await settle()).toEqual({ settled: false, reason: "remote_workspace_saved_copy_unavailable", watch: false });
    expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "gone" } } });
    await fs.rename(`${file}.away`, file);
    expect(await settle()).toMatchObject({ settled: true });
    expect(await lease(run.leaseId)).toMatchObject({ status: "pending_cleanup" });
  }, 120_000);

  it("lets the next run start within seconds when the store is silent", async () => {
    const kept = await task(), first = await kept.start();
    await fs.writeFile(path.join(first.root, "work"), "saved");
    const { snapshotId } = await first.save();
    // This run restored the save and ended before anything could run in its box.
    const ended = await kept.start();
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, ended.runId));
    expect(readRemoteWorkspaceAuthority((await kept.workspace()).metadata)).toMatchObject({ dirty: true, writerRunId: ended.runId });
    // An S3 store that takes every connection and never answers.
    let calls = 0;
    const silent = createServer(() => { calls++; });
    vi.stubEnv("AWS_ACCESS_KEY_ID", "test"); vi.stubEnv("AWS_SECRET_ACCESS_KEY", "test");
    await new Promise<void>(resolve => { silent.listen(0, "127.0.0.1", resolve); });
    try {
      const store = createStorageService(createS3StorageProvider({ bucket: "saves", region: "us-east-1", forcePathStyle: true,
        endpoint: `http://127.0.0.1:${(silent.address() as AddressInfo).port}` }));
      // Tasks that end meanwhile fill the queue for the store. A start doesn't stand in it.
      const { id: workspaceId } = await kept.workspace(), stop = new AbortController();
      const ending = Array.from({ length: 6 }, () => savedWorkspaceCopy(db, { companyId: kept.companyId, workspaceId, snapshotId },
        { storage: store, signal: stop.signal }).catch(() => "stopped"));
      while (calls < 4) await new Promise(resolve => setImmediate(resolve));
      const started = performance.now(), workspace = await kept.reserve(store);
      expect(performance.now() - started).toBeLessThan(15_000);
      // Four of the six were asked, and the start.
      expect(calls).toBe(5);
      expect(readRemoteWorkspaceAuthority(workspace.metadata)).toMatchObject({ dirty: false, snapshotId });
      stop.abort();
      await Promise.all(ending);
    } finally {
      silent.closeAllConnections();
      await new Promise(resolve => { silent.close(resolve); });
    }
  }, 120_000);

  it("still hands an unchanged workspace on inside its run owner's own transaction", async () => {
    const kept = await task(), first = await kept.start();
    const { snapshotId } = await first.save();
    // This run restored the save into a new box. Its runner was never reached, so nothing could change the files.
    const run = await kept.start();
    const agentId = (await db.select({ id: heartbeatRuns.agentId }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId)))[0]!.id;
    const owner = { companyId: kept.companyId, runId: run.runId };
    await db.insert(heartbeatRunEvents).values({ ...owner, agentId, seq: 1, eventType: PROCESS_START_REQUESTED, message: "requested" });
    await db.insert(nativeRunnerCheckpoints).values({ ...owner, issueId: kept.issueId, part: "header", material: {} });
    await db.insert(nativeRunFinalizations).values({ ...owner, issueId: kept.issueId, phase: "terminal_failure", attempt: 1,
      recoveryState: "blocked", failureCode: "native_restart_recovery_blocked", failureDetail: {
        runnerIngressFailure: { phase: "private_preview", httpStatus: 502 }, originalFailureCode: "runner_ingress_acquisition_failed",
        recoverable: true, recoveryMode: "bootstrap_retry", providerSessionEstablished: false, providerEventsExist: false, checkpointExists: false } });
    await db.update(environmentLeases).set({ executionWorkspaceId: (await kept.workspace()).id }).where(eq(environmentLeases.id, run.leaseId));
    await db.transaction(async tx => {
      const [ended] = await tx.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), nativePhase: "terminal_failure",
        errorCode: "native_restart_recovery_blocked" }).where(eq(heartbeatRuns.id, run.runId)).returning();
      await preserveNativeFailedWorkspace(tx as never, ended!);
    });
    const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
    expect(ended!.resultJson ?? {}).not.toHaveProperty("workspaceRestoreFailure");
    expect(readRemoteWorkspaceAuthority((await kept.workspace()).metadata)).toMatchObject({ dirty: false, writerRunId: null, snapshotId });
  }, 120_000);

  describe("a save that another save needs", () => {
    /** A committed whole save, and the reservation of the next save of the same workspace. */
    async function pair() {
      const kept = await task(), run = await kept.start();
      const base = (await run.save()).snapshotId;
      const { id: workspaceId } = await kept.workspace();
      const generation = (await save(base)).generation;
      const reserve = async (offset = 1) => (await beginWorkspaceSnapshot(db, { companyId: kept.companyId, workspaceId,
        operationId: randomUUID(), parentSnapshotId: base, generation: generation + 10 + offset, epoch: 1 })).id;
      return { ...kept, base, workspaceId, reserve };
    }
    const name = (dependent: string, base: string | null) => db.update(snapshots).set({ baseSnapshotId: base }).where(eq(snapshots.id, dependent));
    const refused = (constraint: string) => expect.objectContaining({ cause: expect.objectContaining({ message: constraint }) });

    it("stays, in every state of the save that needs it, and keeps its first deadline", async () => {
      const { base, reserve, companyId, workspaceId } = await pair();
      const dependent = await reserve();
      await db.transaction(tx => reserveWorkspaceSnapshotBase(tx as never, { companyId, workspaceId, snapshotId: dependent, baseSnapshotId: base }));
      // Cleanup workers from before the base's own column keep it for this entry.
      expect((await save(dependent)).metadata).toMatchObject({ importedWorkspaceChildren: [{ workspaceId, snapshotId: base }] });
      const due = new Date(Date.now() + DAY);
      // The next whole save replaces both; only the base's own deadline is due.
      const next = await wholeSave(base, companyId, workspaceId);
      await db.update(snapshots).set({ status: "superseded", deleteAfter: due }).where(eq(snapshots.id, base));
      await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,snapshotId}', ${JSON.stringify(next)}::jsonb)` })
        .where(eq(executionWorkspaces.id, workspaceId));
      for (const status of ["pending", "uploaded", "committed", "superseded", "delete_requested"] as const) {
        await db.update(snapshots).set({ status, deleteAfter: new Date(due.getTime() + DAY) }).where(eq(snapshots.id, dependent));
        await cleanUpAll(new Date(due.getTime() + 1));
        expect(await save(base), status).toMatchObject({ status: "superseded", metadata: { retentionDueAt: due.toISOString(),
          retentionPin: { kind: "child", snapshotId: dependent } } });
        for (const claim of ["delete_requested", "deleted"] as const) {
          await expect(db.update(snapshots).set({ status: claim }).where(eq(snapshots.id, base)))
            .rejects.toEqual(refused("remote_workspace_snapshot_base_in_use"));
        }
      }
      await db.update(snapshots).set({ status: "deleted" }).where(eq(snapshots.id, dependent));
      await cleanUpAll(new Date(due.getTime() + 1));
      expect((await save(base)).status).toBe("deleted");
    }, 120_000);

    /** Another committed save of the same workspace, with its own stored object. */
    async function wholeSave(id: string, companyId: string, workspaceId: string, baseSnapshotId?: string) {
      const row = await beginWorkspaceSnapshot(db, { companyId, workspaceId, operationId: randomUUID(), parentSnapshotId: id, generation: 90, epoch: 1 });
      if (baseSnapshotId) await db.transaction(tx => reserveWorkspaceSnapshotBase(tx as never, { companyId, workspaceId, snapshotId: row.id, baseSnapshotId }));
      const archivePath = path.join(directory, randomUUID());
      await fs.writeFile(archivePath, randomBytes(64));
      await uploadWorkspaceSnapshot({ db, storage, companyId, workspaceId, snapshotId: row.id, archivePath, manifestDigest: "a".repeat(64) });
      await db.update(snapshots).set({ status: "committed", deleteAfter: null }).where(eq(snapshots.id, row.id));
      return row.id;
    }

    it("stays with a replaced save that is still inside its own grace, and goes with it", async () => {
      const { base, reserve, companyId, workspaceId } = await pair();
      const hour = 3_600_000, now = Date.now(), grace = 48 * hour;
      const delta = await reserve();
      await db.transaction(tx => reserveWorkspaceSnapshotBase(tx as never, { companyId, workspaceId, snapshotId: delta, baseSnapshotId: base }));
      const next = await wholeSave(base, companyId, workspaceId);
      // The base was replaced three days ago, and its last delta one hour ago. A newer whole save is current.
      await db.update(snapshots).set({ status: "superseded", deleteAfter: new Date(now - 72 * hour + grace) }).where(eq(snapshots.id, base));
      await db.update(snapshots).set({ status: "superseded", deleteAfter: new Date(now - hour + grace) }).where(eq(snapshots.id, delta));
      await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,snapshotId}', ${JSON.stringify(next)}::jsonb)` })
        .where(eq(executionWorkspaces.id, workspaceId));
      const file = await objectPath(base);
      await cleanUpAll(new Date(now));
      expect([(await save(base)).status, (await save(delta)).status]).toEqual(["superseded", "superseded"]);
      expect((await fs.stat(file)).isFile()).toBe(true);
      // The base gets no second grace of its own once nothing needs it.
      await cleanUpAll(new Date(now - hour + grace + 1));
      expect([(await save(base)).status, (await save(delta)).status, (await save(next)).status]).toEqual(["deleted", "deleted", "committed"]);
      await expect(fs.stat(file)).rejects.toMatchObject({ code: "ENOENT" });
    }, 120_000);

    it("is checked with the save that needs it, before a box is given up", async () => {
      const kept = await task(), run = await kept.start();
      await fs.writeFile(path.join(run.root, "work"), "in the box");
      const base = (await run.save()).snapshotId, { id: workspaceId } = await kept.workspace();
      // A committed save that is there itself, but needs that base.
      const current = await wholeSave(base, kept.companyId, workspaceId, base);
      await db.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,snapshotId}', ${JSON.stringify(current)}::jsonb)` })
        .where(eq(executionWorkspaces.id, workspaceId));
      const file = await objectPath(base);
      await fs.rename(file, `${file}.away`);
      await kept.finish();
      await sweep();
      expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
      await fs.rename(`${file}.away`, file);
      await kept.finish();
      expect(await lease(run.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
    }, 120_000);

    it("is a whole, committed save of the same workspace, chosen once", async () => {
      const mine = await pair(), other = await pair();
      const dependent = await mine.reserve();
      await expect(name(dependent, other.base)).rejects.toEqual(refused("remote_workspace_snapshot_base_unavailable"));
      await expect(name(dependent, randomUUID())).rejects.toEqual(refused("remote_workspace_snapshot_base_unavailable"));
      await name(dependent, mine.base);
      const second = await mine.reserve(2);
      await expect(name(second, dependent)).rejects.toEqual(refused("remote_workspace_snapshot_base_unavailable"));
      await db.update(snapshots).set({ status: "committed" }).where(eq(snapshots.id, dependent));
      // A committed save can't drop its base, and a save that needs a base is never one itself.
      await expect(name(dependent, null)).rejects.toEqual(refused("remote_workspace_snapshot_base_fixed"));
      await expect(name(second, dependent)).rejects.toEqual(refused("remote_workspace_snapshot_base_unavailable"));
      // An unfinished one may start over as a whole save. Then it no longer holds the base.
      await name(second, mine.base);
      await name(second, null);
      await db.update(snapshots).set({ status: "deleted" }).where(eq(snapshots.id, dependent));
      await db.update(snapshots).set({ status: "delete_requested" }).where(eq(snapshots.id, mine.base));
      await expect(name(second, mine.base)).rejects.toEqual(refused("remote_workspace_snapshot_base_unavailable"));
    }, 120_000);

    it("is either named or deleted when both happen at once", async () => {
      const waits = async (work: Promise<unknown>) => {
        for (;;) {
          const [row] = await db.execute<{ waiting: boolean }>(sql`select exists (select 1 from pg_stat_activity
            where wait_event_type = 'Lock' and query like '%execution_workspace_snapshots%') as waiting`);
          if (row?.waiting) return;
          if (await Promise.race([work.then(() => true, () => true), new Promise(resolve => setImmediate(() => resolve(false)))])) return;
        }
      };
      const pinFirst = await pair(), dependent = await pinFirst.reserve();
      let deletion!: Promise<unknown>;
      await db.transaction(async tx => {
        await tx.update(snapshots).set({ baseSnapshotId: pinFirst.base }).where(eq(snapshots.id, dependent));
        deletion = db.update(snapshots).set({ status: "delete_requested" }).where(eq(snapshots.id, pinFirst.base)).then(() => "deleted", error => error);
        await waits(deletion);
      });
      expect(await deletion).toEqual(refused("remote_workspace_snapshot_base_in_use"));

      const deleteFirst = await pair(), late = await deleteFirst.reserve();
      let pin!: Promise<unknown>;
      await db.transaction(async tx => {
        await tx.update(snapshots).set({ status: "delete_requested" }).where(eq(snapshots.id, deleteFirst.base));
        pin = name(late, deleteFirst.base).then(() => "named", error => error);
        await waits(pin);
      });
      expect(await pin).toEqual(refused("remote_workspace_snapshot_base_unavailable"));
    }, 120_000);
  });
});
