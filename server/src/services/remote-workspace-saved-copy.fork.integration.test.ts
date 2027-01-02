// test-budget:allow-standalone-db: cleanup scans every company, and the real ledger, triggers and object store must hold together.
import { execFile, fork } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import fs from "node:fs/promises";
import { createServer, type RequestListener } from "node:http";
import { createMaintenanceS3Boundary } from "../__tests__/helpers/maintenance/s3-boundary.js";
import { abandonUnverifiedRemoteWorkspaceEpoch } from "./remote-workspace-epoch-abandonment.js";
import { releaseAbandonedWorkspaceFiles } from "./remote-workspace-abandoned-files-hold.js";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { promisify } from "node:util";
import { desc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, closeCheckpointDb, companies, createDb, environmentLeases, environments, executionWorkspaces,
  executionWorkspaceSnapshots as snapshots, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunnerCheckpoints, plugins,
  startEmbeddedPostgresTestDatabase, workspaceOperations } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type Environment, type EnvironmentLease, type PaperclipPluginManifestV1 } from "@paperclipai/shared";
import type { SavedCopyServerWork } from "../__tests__/fixtures/saved-copy-server.fork.js";
import { committedWorkspaceSave } from "../__tests__/helpers/committed-workspace-save.js";
import { environmentRoutes } from "../routes/environments.js";
import { createPluginWorkerManager } from "./plugin-worker-manager.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createS3StorageProvider } from "../storage/s3-provider.js";
import { createStorageService } from "../storage/service.js";
import type { StorageService } from "../storage/types.js";
import { settleRetainedOrphanSandbox } from "./environment-retained-orphan-settlement.js";
import { environmentRuntimeService } from "./environment-runtime.js";
import { environmentService } from "./environments.js";
import { hasRecoveredCleanupStopReceipt } from "./remote-execution-termination.js";
import { executionWorkspaceService } from "./execution-workspaces.js";
import { heartbeatService } from "./heartbeat.js";
import { preserveNativeFailedWorkspace } from "./native-runtime/native-failed-workspace-recovery.js";
import { PROCESS_START_REQUESTED } from "./native-process-start-events.js";
import { createOwnershipReportState, runOwnershipReconciliationPass, settleOwnableKind } from "./recovery/ownership-invariant-report.js";
import { OWNABLE_KINDS } from "./recovery/ownership-registry.js";
import { readSavedCopyHold } from "./remote-workspace-saved-copy-hold.js";
import { savedWorkspaceCopy } from "./remote-workspace-saved-copy.js";
import { scheduleRecoveredWorkspaceCleanup } from "./workspace-recovery.js";
import { REUSABLE_SANDBOX_KEPT_AFTER_REPLACEMENT_KEY } from "./reusable-sandbox-kept-marker.js";
import { stopWarmSandboxesPastWindow } from "./warm-sandbox-expiry.js";
import { prepareSandboxStopAndRetain } from "./sandbox-stop-and-retain.js";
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
  async function task(plugin?: { manager: ReturnType<typeof createPluginWorkerManager>; pluginId: string; driverKey: string }, sharedEnvironmentId?: string) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), environmentId = sharedEnvironmentId ?? randomUUID();
    await db.insert(companies).values({ id: companyId, name: "TEST saves", issuePrefix: `S${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "TEST worker", adapterType: "paperclip_runner" });
    const config = { provider: plugin?.driverKey ?? "fake", image: "test", reuseLease: true };
    if (!sharedEnvironmentId) await db.insert(environments).values({ id: environmentId, name: `sandbox-${environmentId}`, driver: "sandbox", config });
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
      const row = await leases.acquireLease({ companyId, environmentId, heartbeatRunId: runId, issueId, provider: config.provider, providerLeaseId,
        leasePolicy: "reuse_by_environment", metadata: { driver: "sandbox", ...config, agentId,
          ...(plugin && { pluginId: plugin.pluginId, sandboxProviderPlugin: true, remoteCwd: folder }) },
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
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: plugin?.manager });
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
  /** The time has come that the hold names for the next question. */
  const dueNow = (id: string) => db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{savedCopyHold,nextCheckAt}',
    ${JSON.stringify(new Date(Date.now() - 1000).toISOString())}::jsonb)` }).where(eq(environmentLeases.id, id));

  it("destroys a finished task's box only while its save can be read back", async () => {
    const kept = await task(), run = await kept.start();
    await fs.writeFile(path.join(run.root, "work"), "only here and in the save");
    const { snapshotId } = await run.save();
    await fs.rm(await objectPath(snapshotId));
    await kept.finish();
    await sweep();
    const held = await lease(run.leaseId), stop = held.metadata!.remoteExecutionTermination as { confirmedAt: string };
    expect(held).toMatchObject({ status: "released", cleanupStatus: "success",
      metadata: { savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
    // The operator sees it at once, and hears of it when nobody has decided by its date.
    expect(await reported("environment_saved_copy_hold", new Date())).toEqual({ listed: [run.leaseId], overdue: [] });
    expect(await reported("environment_saved_copy_hold", new Date(Date.parse(stop.confirmedAt) + 6 * DAY + 1))).toEqual({ listed: [run.leaseId], overdue: [run.leaseId] });
    expect((await reported("environment_saved_copy_hold", new Date(Date.parse(stop.confirmedAt) + 6 * DAY - 1))).overdue).toEqual([]);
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
    const pass = await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), record: false, settle: true,
      kinds: OWNABLE_KINDS.filter(kind => kind.id === "environment_retained_orphan_sandbox") });
    expect(pass.nextDueAt?.toISOString()).toBe(first.nextCheckAt);
    // Not due: the box waits, although the save is back.
    await fs.rename(`${file}.away`, file);
    await settle();
    expect((await lease(run.leaseId)).status).toBe("released");
    const due = () => dueNow(run.leaseId);
    // Due, and still gone: the next day is recorded, the date to decide by stays.
    await fs.rename(file, `${file}.away`);
    await due();
    await settle();
    const second = readSavedCopyHold((await lease(run.leaseId)).metadata)!;
    expect(second).toMatchObject({ state: "gone", since: first.since });
    expect(Date.parse(second.nextCheckAt)).toBeGreaterThan(Date.now() + DAY / 2);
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
    const due = () => dueNow(run.leaseId);
    await lose(); await kept.finish(); await sweep();
    const stopped = (await lease(run.leaseId)).metadata!.remoteExecutionTermination as { confirmedAt: string };
    await find(); await due(); await settle();
    expect(await lease(run.leaseId)).toMatchObject({ status: "pending_cleanup", metadata: { workspaceRecoveryCleanup: { stopReceipt: stopped } } });
    // The first sweep turns the destroy into a stop, and the next one has the provider confirm it. Until then the lease
    // still shows the first stop, which a next run relies on.
    await lose(); await sweep();
    expect(hasRecoveredCleanupStopReceipt(await lease(run.leaseId))).toBe(true);
    await sweep();
    const held = await lease(run.leaseId);
    expect(held).toMatchObject({ status: "released", cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" }, savedCopyHold: { state: "gone" } } });
    expect(held.metadata).not.toHaveProperty("workspaceRecoveryCleanup");
    // The time to decide still counts from the first stop.
    expect((await reported("environment_saved_copy_hold", new Date(Date.parse(stopped.confirmedAt) + 6 * DAY + 1)))).toEqual({ listed: [run.leaseId], overdue: [run.leaseId] });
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

  it("stops a finished task's box in a store outage, and destroys it when the store answers", async () => {
    const kept = await task(), run = await kept.start();
    const { snapshotId } = await run.save();
    const restore = await outage(snapshotId);
    await kept.finish();
    const stopping = await lease(run.leaseId);
    expect(stopping).toMatchObject({ status: "pending_cleanup", failureReason: "sandbox_stop_pending", metadata: { savedCopyHold: { state: "unknown" } } });
    // Another finish waits for the time that the hold names, before the stop and after it.
    await kept.finish();
    expect(await lease(run.leaseId)).toEqual(stopping);
    await sweep();
    const stopped = await lease(run.leaseId), hold = readSavedCopyHold(stopped.metadata)!;
    expect(stopped).toMatchObject({ status: "released", cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    expect(Date.parse(hold.nextCheckAt) - Date.parse(hold.since)).toBe(15 * 60_000);
    const confirmed = Date.parse((stopped.metadata?.remoteExecutionTermination as { confirmedAt: string }).confirmedAt);
    expect((await reported("environment_saved_copy_hold", new Date(confirmed + 6 * DAY - 1))).overdue).not.toContain(run.leaseId);
    expect((await reported("environment_saved_copy_hold", new Date(confirmed + 6 * DAY + 1))).overdue).toContain(run.leaseId);
    await kept.finish();
    expect(await lease(run.leaseId)).toEqual(stopped);
    expect((await reported("environment_saved_copy_hold", new Date())).listed).toEqual([run.leaseId]);
    await restore();
    await dueNow(run.leaseId);
    await settleOwnableKind(db, "environment_retained_orphan_sandbox");
    await sweep();
    expect(await lease(run.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
  }, 120_000);

  it.each([false, true])("counts the time to decide from the stop, also when the box had stopped long before its task finished (after a failed destroy: %s)", async failedDestroy => {
    const kept = await task(), run = await kept.start();
    const file = await objectPath((await run.save()).snapshotId), tenDaysAgo = new Date(Date.now() - 10 * DAY).toISOString();
    await kept.runtime.releaseRunLeases(run.runId, "released", undefined, "stop_and_retain");
    expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    await db.update(environmentLeases).set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, '{remoteExecutionTermination,confirmedAt}', ${JSON.stringify(tenDaysAgo)}::jsonb)` })
      .where(eq(environmentLeases.id, run.leaseId));
    await fs.rm(file);
    if (failedDestroy) await environmentService(db).releaseLease(run.leaseId, "pending_cleanup", { failureReason: "lease_fingerprint_mismatch", cleanupStatus: "failed" });
    else await kept.finish();
    // The first sweep turns a waiting destroy into a stop.
    await sweep(); await sweep();
    expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "gone", stoppedAt: tenDaysAgo } } });
    expect((await reported("environment_saved_copy_hold", new Date())).overdue).toContain(run.leaseId);
  }, 120_000);

  it("lets a finished repair queue the box's destroy once a day, not at every look", async () => {
    const kept = await task(), run = await kept.start();
    const { snapshotId } = await run.save(), saved = await save(snapshotId), file = await objectPath(snapshotId);
    await kept.runtime.releaseRunLeases(run.runId, "released", undefined, "stop_and_retain");
    // What the server records when it has saved the files of a failed run whose box was to be destroyed.
    const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId)), workspace = await kept.workspace();
    const remote = ended!.runnerProfileJson!.remoteWorkspace as Record<string, unknown>;
    const [action] = await db.insert(issueRecoveryActions).values({ companyId: kept.companyId, sourceIssueId: kept.issueId, kind: "workspace_restore", ownerType: "board",
      cause: "workspace_restore", fingerprint: randomUUID(), nextAction: "none", evidence: { runId: run.runId, workspaceRecovery: {
        schema: "paperclip.workspace-recovery.v1", runId: run.runId, status: "recovered", stage: "saving_receipts", attempt: 1, requestIds: [] } } }).returning();
    await db.insert(workspaceOperations).values({ companyId: kept.companyId, executionWorkspaceId: workspace.id, heartbeatRunId: run.runId, issueId: kept.issueId,
      phase: "workspace_recovery", status: "succeeded", metadata: { storage: "remote_workspace", recoveryActionId: action!.id, snapshotId, sha256: saved.sha256,
        generation: saved.generation, leaseId: remote.leaseId, providerLeaseId: remote.providerLeaseId, epoch: remote.epoch } });
    const [repaired] = await db.update(heartbeatRuns).set({ status: "failed", runnerProfileJson: { ...ended!.runnerProfileJson, nativeResourceDisposition: "destroy" } })
      .where(eq(heartbeatRuns.id, run.runId)).returning();
    const queue = () => scheduleRecoveredWorkspaceCleanup(db, repaired!);
    await fs.rename(file, `${file}.away`);
    await queue();
    expect(await lease(run.leaseId)).toMatchObject({ status: "pending_cleanup", metadata: { workspaceRecoveryCleanup: { runId: run.runId } } });
    await sweep(); await sweep();
    const held = await lease(run.leaseId);
    expect(held).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
    await queue();
    expect(await lease(run.leaseId)).toEqual(held);
    await fs.rename(`${file}.away`, file);
    await dueNow(run.leaseId);
    await queue(); await sweep();
    expect(await lease(run.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
  }, 120_000);

  it.each(["reuse_by_environment", "retain_on_failure"])("asks again about a kept box of an unfinished task (lease policy %s)", async leasePolicy => {
    const kept = await task(), run = await kept.start();
    const file = await objectPath((await run.save()).snapshotId);
    await fs.rename(file, `${file}.away`);
    // The task goes on, and only this box is given up, as when its settings no longer match.
    await db.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success", leasePolicy }).where(eq(environmentLeases.id, run.leaseId));
    const row = await lease(run.leaseId), [environment] = await db.select().from(environments).where(eq(environments.id, row.environmentId!));
    await kept.runtime.destroyRunLease({ environment: environment as never, lease: row as never, failureReason: "lease_destroyed" });
    await sweep();
    expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
    expect((await reported("environment_saved_copy_hold", new Date())).listed).toContain(run.leaseId);
    await fs.rename(`${file}.away`, file);
    await dueNow(run.leaseId);
    await settleOwnableKind(db, "environment_retained_orphan_sandbox");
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

  it("a close and an unchanged start do not wait for the 200 queued checks", async () => {
    const kept = await task(), first = await kept.start();
    const { snapshotId } = await first.save(), { id: workspaceId } = await kept.workspace();
    const ref = { companyId: kept.companyId, workspaceId, snapshotId };
    const ended = await kept.start();
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, ended.runId));
    const closing = await task(), run = await closing.start();
    await run.save();
    let waiting: Promise<string>[] = [];
    await withBusyChecks(ref, async () => {
      const stop = new AbortController();
      waiting = Array.from({ length: 200 }, () => savedWorkspaceCopy(db, ref, { signal: stop.signal }).catch(() => "cancelled"));
      try {
        expect(await savedWorkspaceCopy(db, ref)).toBe("unknown");
        const ready = await executionWorkspaceService(db).getCloseReadiness((await closing.workspace()).id);
        expect(ready?.warnings).toEqual([]);
        expect(readRemoteWorkspaceAuthority((await kept.reserve(storage)).metadata)).toMatchObject({ dirty: false, snapshotId });
        const usage = await db.execute(sql`select sum(count)::int as count from tool_gateway_rate_limit_counters
          where company_id = ${kept.companyId} and counter_key = 'workspace_save:requests'`);
        expect([...usage]).toEqual([{ count: 4 }]);
      } finally { stop.abort(); }
    }).finally(() => Promise.all(waiting));
  }, 120_000);

  async function silentClose() {
    const kept = await task(), run = await kept.start();
    await run.save();
    let release!: () => void;
    const paused = new Promise<void>(resolve => { release = resolve; });
    const boundary = createMaintenanceS3Boundary({ beforeHead: () => paused });
    const endpoint = boundary.server;
    await listen(endpoint);
    try {
      vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "maintenance-test");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${(endpoint.address() as AddressInfo).port}`);
      const ready = await executionWorkspaceService(db).getCloseReadiness((await kept.workspace()).id);
      expect(ready?.warnings).toContain("The saved workspace could not be checked. Its remote files were retained. Try again later.");
      expect(boundary.snapshot().requests.map(request => request.method)).toEqual(["HEAD"]);
      expect(readRemoteWorkspaceAuthority((await kept.workspace()).metadata)?.location?.leaseId).toBe(run.leaseId);
    } finally {
      vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "local_disk");
      release();
      endpoint.closeAllConnections();
      endpoint.close();
    }
  }

  it("ends a silent close check with a warning while the file is still there", silentClose, 120_000);

  it.each(["moved", "set aside"])("checks the former box even when the workspace has %s its files", async mode => {
    const kept = await task(), first = await kept.start();
    await fs.writeFile(path.join(first.root, "work"), "saved");
    const { snapshotId } = await first.save();
    const prior = mode === "moved" ? first : await kept.start();
    const workspace = await kept.workspace();
    if (mode === "set aside") {
      const authority = readRemoteWorkspaceAuthority(workspace.metadata)!;
      await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, prior.runId));
      await db.transaction(tx => abandonUnverifiedRemoteWorkspaceEpoch(tx, {
        companyId: kept.companyId, workspaceId: workspace.id, runId: prior.runId, epoch: authority.epoch,
        snapshotId, location: authority.location!,
      }));
      await releaseAbandonedWorkspaceFiles(db, { companyId: kept.companyId, workspaceId: workspace.id,
        epoch: authority.epoch, reason: "discarded", actorType: "user", actorId: "board" });
    }
    const next = await kept.start();
    expect(await fs.readFile(path.join(next.root, "work"), "utf8")).toBe("saved");
    const current = await next.save();
    expect(readRemoteWorkspaceAuthority((await kept.workspace()).metadata)?.location?.leaseId).toBe(next.leaseId);
    const file = await objectPath(current.snapshotId);
    await fs.rename(file, `${file}.away`);
    await kept.finish();
    await sweep();
    expect(await lease(prior.leaseId)).toMatchObject({ status: "released", metadata: {
      savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
    await fs.rename(`${file}.away`, file);
    await dueNow(prior.leaseId);
    await settleOwnableKind(db, "environment_retained_orphan_sandbox");
    await sweep();
    expect((await lease(prior.leaseId)).status).toBe("expired");
  }, 120_000);

  it.each(["inside its run owner's own transaction", "while the store does not answer"])("still hands an unchanged workspace on %s", async when => {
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
    const end = async (tx: typeof db) => {
      const [ended] = await tx.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date(), nativePhase: "terminal_failure",
        errorCode: "native_restart_recovery_blocked" }).where(eq(heartbeatRuns.id, run.runId)).returning();
      return ended!;
    };
    if (when.includes("transaction")) await db.transaction(async tx => { await preserveNativeFailedWorkspace(tx as never, await end(tx as never)); });
    else {
      const restore = await outage(snapshotId);
      await preserveNativeFailedWorkspace(db, await end(db));
      await restore();
    }
    const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId));
    expect(ended!.resultJson ?? {}).not.toHaveProperty("workspaceRestoreFailure");
    expect(readRemoteWorkspaceAuthority((await kept.workspace()).metadata)).toMatchObject({ dirty: false, writerRunId: null, snapshotId });
  }, 120_000);

  async function provider(manager: ReturnType<typeof createPluginWorkerManager>, canStop: boolean, driverKey: string = `boxes-${randomUUID()}`) {
    const pluginId = randomUUID();
    const manifest: PaperclipPluginManifestV1 = {
      id: `test.${pluginId}`, apiVersion: 1, version: "1.0.0", displayName: "Local boxes",
      description: "Directory leases", author: "Paperclip", categories: ["automation"],
      capabilities: ["environment.drivers.register"],
      entrypoints: { worker: canStop ? "stopped-box-copyback-provider.fork.mjs" : "directory-lease.fork.mjs" },
      environmentDrivers: [{ driverKey, kind: "sandbox_provider", displayName: "Local boxes", supportsReusableLeases: true,
        configSchema: { type: "object", properties: { reuseLease: { type: "boolean" } } } }],
    };
    await db.insert(plugins).values({ id: pluginId, pluginKey: manifest.id, packageName: driverKey,
      version: manifest.version, apiVersion: 1, categories: manifest.categories, status: "ready", manifestJson: manifest });
    const startWorker = () => manager.startWorker(pluginId, {
      entrypointPath: path.join(import.meta.dirname, "../__tests__/fixtures", manifest.entrypoints.worker!), manifest, config: {},
      execArgv: ["--import", import.meta.resolve("tsx")], instanceInfo: { instanceId: randomUUID(), hostVersion: "1.0.0" },
      apiVersion: 1, hostHandlers: {}, env: { STOPPED_BOX_PROVIDER_STATE_DIR: directory },
    });
    return { manager, pluginId, driverKey, startWorker };
  }

  it.each(["online", "restarting", "can stop", "due during restart", "repaired"] as const)("waits for worker discovery before choosing teardown: %s", async mode => {
    const manager = createPluginWorkerManager();
    const { pluginId, driverKey, startWorker } = await provider(manager, mode !== "online" && mode !== "restarting");
    try {
      if (mode === "online") await startWorker();
      const kept = await task({ manager, pluginId, driverKey }), run = await kept.start(randomUUID());
      const file = await objectPath((await run.save()).snapshotId);
      await fs.rename(file, `${file}.away`);
      if (mode === "online") {
        // The close preflight must not veto an ordinary release-only teardown either.
        const service = executionWorkspaceService(db, { pluginWorkerManager: manager });
        expect((await service.getCloseReadiness((await kept.workspace()).id))!.warnings).toEqual([]);
      }
      const cleanup = () => heartbeatService(db, { pluginWorkerManager: manager, environmentRuntime: kept.runtime }).sweepPendingCleanupLeases();
      await kept.finish();
      if (mode !== "online") {
        const waiting = await lease(run.leaseId);
        expect(waiting.status).toBe("pending_cleanup");
        expect(waiting.metadata).not.toHaveProperty("sandboxStopAndRetain");
        expect(waiting.metadata).not.toHaveProperty("savedCopyHold");
        if (mode === "repaired") await fs.rename(`${file}.away`, file);
        await startWorker();
        await cleanup();
      }
      if (mode === "can stop" || mode === "due during restart") {
        // A finish cannot erase the stop during a restart. After discovery
        // the sweep checks a due hold, but still owes the stop before then.
        const intent = (await lease(run.leaseId)).metadata!.sandboxStopAndRetain;
        expect(intent).toMatchObject({ workspaceSaveUnreadable: true });
        await manager.stopWorker(pluginId);
        await fs.rename(`${file}.away`, file);
        if (mode === "due during restart") await dueNow(run.leaseId);
        await kept.finish();
        expect((await lease(run.leaseId)).metadata!.sandboxStopAndRetain).toEqual(intent);
        await startWorker();
        await cleanup();
        if (mode === "can stop") {
          expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: {
            savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
          await dueNow(run.leaseId);
          await settleOwnableKind(db, "environment_retained_orphan_sandbox");
          await cleanup();
        } else {
          expect(await lease(run.leaseId)).toMatchObject({ status: "expired", metadata: {
            remoteExecutionTermination: { state: "destroyed" } } });
        }
        expect(JSON.parse(await fs.readFile(path.join(directory, `${run.providerLeaseId}.json`), "utf8"))).toMatchObject({ state: "destroyed", destroyCalls: 1 });

        // Close a second, readable workspace through its lifecycle fence and the same live worker.
        const closing = await task({ manager, pluginId, driverKey }), last = await closing.start(randomUUID());
        const saved = await last.save(), { id } = await closing.workspace();
        await db.update(environmentLeases).set({ executionWorkspaceId: id }).where(eq(environmentLeases.id, last.leaseId));
        await db.update(issues).set({ status: "done" }).where(eq(issues.id, closing.issueId));
        const service = executionWorkspaceService(db, { destroyRemoteWorkspaceLease: input => closing.runtime.destroyRemoteWorkspaceLease(input) });
        expect(await service.getCloseReadiness(id)).toMatchObject({ state: "ready", isDestructiveCloseAllowed: true });
        const closed = await service.archiveWorkspaceUnderLifecycleLock({ id, patch: {}, closedAt: new Date() });
        if (closed?.outcome !== "archived") throw new Error("Expected a close receipt");
        await service.fenceClosedWorkspaceDestruction({ workspaceId: id, capturedGeneration: closed.capturedGeneration,
          destroy: () => service.cleanupRemoteStorage(closed.workspace) });
        expect(readRemoteWorkspaceAuthority((await closing.workspace()).metadata)).toMatchObject({ location: null, snapshotId: saved.snapshotId });
        expect((await save(saved.snapshotId)).status).toBe("committed");
        expect((await lease(last.leaseId)).metadata?.remoteExecutionTermination).toMatchObject({ state: "destroyed" });
      } else if (mode === "repaired") {
        expect((await lease(run.leaseId)).metadata?.remoteExecutionTermination).toMatchObject({ state: "destroyed" });
        expect((await lease(run.leaseId)).metadata).not.toHaveProperty("savedCopyHold");
      } else {
        expect((await fs.stat(`${run.root}.retired`)).isDirectory()).toBe(true);
        expect((await lease(run.leaseId)).metadata).not.toHaveProperty("savedCopyHold");
      }
      expect(await lease(run.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
    } finally { await manager.stopAll(); }
  }, 120_000);

  it("rechecks all five current saves after a stop before giving up their shared box", async () => {
    const kept = await task(), run = await kept.start(), { companyId } = kept;
    const file = await objectPath((await run.save()).snapshotId);
    const earlier = new Date(Date.now() - DAY);
    for (let i = 0; i < 4; i++) {
      const workspaceId = randomUUID(), snapshotId = await committedWorkspaceSave(db, { companyId, workspaceId });
      await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, name: "Earlier files", mode: "isolated_workspace",
        strategyType: "project_primary", providerType: "cloud_sandbox", metadata: { remoteWorkspace: {
          schema: "paperclip.remote-workspace.v1", source: { kind: "empty" }, epoch: 1, snapshotId, writerRunId: null, dirty: false, location: null } } });
      await db.insert(environmentLeases).values({ companyId, provider: "fake", providerLeaseId: run.providerLeaseId,
        executionWorkspaceId: workspaceId, status: "expired", acquiredAt: earlier, createdAt: earlier, releasedAt: earlier,
        metadata: { remoteWorkspaceId: workspaceId } });
    }
    await fs.rename(file, `${file}.away`);
    await kept.finish();
    await sweep();
    expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "gone" } } });
    await fs.rename(`${file}.away`, file);
    await dueNow(run.leaseId);
    await settleOwnableKind(db, "environment_retained_orphan_sandbox");
    expect((await lease(run.leaseId)).status).toBe("pending_cleanup");
    await sweep();
    expect((await lease(run.leaseId)).status).toBe("expired");
  }, 120_000);

  it.each([false, true])("checks an undated missing save from discovery, but not for a reservation alone (prepared: %s)", async prepared => {
    const kept = await task(), run = await kept.start(), { companyId } = kept;
    await run.save();
    const workspaceId = randomUUID(), snapshotId = await committedWorkspaceSave(db, { companyId, workspaceId });
    const file = await objectPath(snapshotId), earlier = new Date(Date.now() - DAY);
    await fs.rename(file, `${file}.away`);
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, name: "Previous folder", mode: "isolated_workspace",
      strategyType: "project_primary", providerType: "cloud_sandbox", metadata: { remoteWorkspaceMissingSaves: [
        { schema: "paperclip.remote-workspace-missing-save.v1", snapshotId, foundAt: earlier.toISOString() }] } });
    await db.insert(environmentLeases).values({ companyId, provider: "fake", providerLeaseId: run.providerLeaseId,
      executionWorkspaceId: workspaceId, status: "expired", acquiredAt: earlier, createdAt: earlier, releasedAt: earlier,
      metadata: prepared ? { remoteWorkspaceId: workspaceId } : {} });
    await kept.finish();
    await sweep();
    if (prepared) {
      expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "gone" } } });
      await fs.rename(`${file}.away`, file);
      await dueNow(run.leaseId);
      await settleOwnableKind(db, "environment_retained_orphan_sandbox");
      await sweep();
    }
    expect((await lease(run.leaseId)).status).toBe("expired");
  }, 120_000);

  // Pre-use the hour up to the boundary, rather than send thousands of requests.
  const useAllowance = (companyId: string, key: "requests" | "kib", count: number) => db.execute(sql`
    insert into tool_gateway_rate_limit_counters (company_id, counter_key, window_start_at, window_ms, "limit", count, reset_at)
    select ${companyId}, ${"workspace_save:" + key}, hr, 3600000, ${key === "requests" ? 12000 : 64 * 1024 * 1024}, ${count}, hr + interval '1 hour'
    from (select date_trunc('hour', now(), 'UTC') as hr) w
    on conflict (company_id, counter_key, window_start_at) do update set count = excluded.count`);
  const newHour = (companyId: string) => db.execute(sql`update tool_gateway_rate_limit_counters
    set window_start_at = window_start_at - interval '1 hour', reset_at = reset_at - interval '1 hour' where company_id = ${companyId}`);

  it("shares the last request across connections, stops at the limit and releases in another hour", async () => {
    const kept = await task(), run = await kept.start();
    await run.save();
    const { id } = await kept.workspace(), second = createDb(database.connectionString);
    await useAllowance(kept.companyId, "requests", 11_999);
    try {
      const checks = await Promise.all([db, second].map(conn => executionWorkspaceService(conn).getCloseReadiness(id)));
      expect(checks.map(check => check!.warnings.length).sort()).toEqual([0, 1]);
    } finally { await second.$client.end(); }
    await kept.finish();
    await sweep();
    expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: {
      savedCopyHold: { state: "unknown" }, remoteExecutionTermination: { state: "stopped" } } });
    const other = await task(), independent = await other.start();
    await independent.save();
    await other.finish();
    expect((await lease(independent.leaseId)).status).toBe("expired");
    await newHour(kept.companyId);
    await dueNow(run.leaseId);
    await settleOwnableKind(db, "environment_retained_orphan_sandbox");
    await sweep();
    expect((await lease(run.leaseId)).status).toBe("expired");
  }, 120_000);

  it("reserves a changed tag's full read before fetching it, separately from the HEAD", async () => {
    const kept = await task(), run = await kept.start();
    await fs.writeFile(path.join(run.root, "work"), randomBytes(4096));
    const { snapshotId } = await run.save();
    await db.update(snapshots).set({ metadata: sql`${snapshots.metadata} || '{"storedEtag":"prior-store"}'::jsonb` }).where(eq(snapshots.id, snapshotId));
    await useAllowance(kept.companyId, "kib", 64 * 1024 * 1024 - 1);
    await kept.finish();
    await sweep();
    expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: {
      savedCopyHold: { state: "unknown" }, remoteExecutionTermination: { state: "stopped" } } });
    await newHour(kept.companyId);
    await dueNow(run.leaseId);
    await settleOwnableKind(db, "environment_retained_orphan_sandbox");
    await sweep();
    expect((await lease(run.leaseId)).status).toBe("expired");
    const usage = await db.execute(sql`select counter_key, count from tool_gateway_rate_limit_counters
      where company_id = ${kept.companyId} and reset_at > now() order by counter_key`);
    // Local storage has no replacement tag, so both settlement and final teardown must read the object.
    expect([...usage]).toEqual([{ counter_key: "workspace_save:kib", count: 2 * Math.ceil((await save(snapshotId)).byteSize! / 1024) },
      { counter_key: "workspace_save:requests", count: 4 }]);
  }, 120_000);

  it("lets an unchanged start go on without asking an exhausted store", async () => {
    const kept = await task(), first = await kept.start();
    const { snapshotId } = await first.save();
    const ended = await kept.start();
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, ended.runId));
    await useAllowance(kept.companyId, "requests", 12_000);
    await fs.rm(await objectPath(snapshotId));
    expect(readRemoteWorkspaceAuthority((await kept.reserve(storage)).metadata)).toMatchObject({ dirty: false, snapshotId });
  }, 120_000);

  it.each(["run end", "worker away", "warm expiry", "close", "failed stop", "close after failed stop", "close during failed stop",
    "lost run", "close lost run", "close lost ephemeral", "task moved", "warm close owed", "close warm close owed"] as const)(
    "destroys directly despite a pending stop: %s", async mode => {
      const manager = createPluginWorkerManager(), control = path.join(directory, "control.json");
      const providers = mode.includes("failed stop") ? [true] : [false, true];
      try {
        for (const canStop of providers) {
          const plugin = await provider(manager, canStop);
          await plugin.startWorker();
          const kept = await task(plugin), run = await kept.start(randomUUID());
          await run.save();
          const { id } = await kept.workspace();
          await db.update(environmentLeases).set({ executionWorkspaceId: id }).where(eq(environmentLeases.id, run.leaseId));
          const heartbeat = heartbeatService(db, { pluginWorkerManager: manager, environmentRuntime: kept.runtime });
          if (canStop) await fs.writeFile(control, JSON.stringify({ rejectStops: true }));
          if (mode.includes("lost")) {
            const lost = new Date(Date.now() - DAY);
            await db.update(heartbeatRuns).set({ status: "failed", finishedAt: lost }).where(eq(heartbeatRuns.id, run.runId));
            await db.update(environmentLeases).set({ lastUsedAt: lost, updatedAt: lost,
              ...(mode.includes("ephemeral") && { leasePolicy: "ephemeral" }),
              metadata: sql`${environmentLeases.metadata} - 'environmentLeaseController'` }).where(eq(environmentLeases.id, run.leaseId));
            await heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, leaseId: run.leaseId });
          } else if (mode === "task moved") {
            await kept.runtime.releaseRunLeases(run.runId, "released", undefined, "keep_running");
            const other = randomUUID();
            await db.insert(executionWorkspaces).values({ id: other, companyId: kept.companyId, name: "Next files",
              mode: "isolated_workspace", strategyType: "isolated_workspace", providerType: "cloud_sandbox" });
            await db.update(issues).set({ executionWorkspaceId: other }).where(eq(issues.id, kept.issueId));
            await settleOwnableKind(db, "environment_retained_orphan_sandbox");
          } else if (mode === "run end" || mode === "worker away" || mode.includes("owed")) {
            if (mode.includes("owed")) await db.update(environmentLeases).set({
              metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
                warmCloseOwed: { leaseId: run.leaseId, since: new Date().toISOString(), failedCloses: 0 },
              })}::jsonb` }).where(eq(environmentLeases.id, run.leaseId));
            await kept.runtime.releaseRunLeases(run.runId, "released", undefined, "stop_and_retain");
          } else {
            await kept.runtime.releaseRunLeases(run.runId, "released", undefined, "keep_running");
            await stopWarmSandboxesPastWindow(db, new Date(Date.now() + 30 * DAY));
            await heartbeat.sweepPendingCleanupLeases();
          }
          const pending = await lease(run.leaseId);
          expect(pending.status).toBe("pending_cleanup");
          expect(pending.metadata?.sandboxStopAndRetain).toBeDefined();
          if (mode.startsWith("close")) {
            if (mode === "close after failed stop") await fs.rm(control);
            await db.update(issues).set({ status: "done" }).where(eq(issues.id, kept.issueId));
            const service = executionWorkspaceService(db, { pluginWorkerManager: manager,
              destroyRemoteWorkspaceLease: input => kept.runtime.destroyRemoteWorkspaceLease(input) });
            expect(await service.getCloseReadiness(id)).toMatchObject({ state: "ready" });
            const closed = await service.archiveWorkspaceUnderLifecycleLock({ id, patch: {}, closedAt: new Date() });
            if (closed?.outcome !== "archived") throw new Error("Expected a close receipt");
            await service.fenceClosedWorkspaceDestruction({ workspaceId: id, capturedGeneration: closed.capturedGeneration,
              destroy: () => service.cleanupRemoteStorage(closed.workspace) });
            expect(readRemoteWorkspaceAuthority((await kept.workspace()).metadata)?.location).toBeNull();
          } else {
            if (mode === "worker away") await manager.stopWorker(plugin.pluginId);
            await kept.finish();
            if (mode === "worker away") {
              expect((await lease(run.leaseId)).metadata?.sandboxStopAndRetain).toEqual(pending.metadata?.sandboxStopAndRetain);
              await plugin.startWorker();
              await heartbeat.sweepPendingCleanupLeases();
            }
          }
          expect(await lease(run.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
          if (canStop) {
            const state = JSON.parse(await fs.readFile(path.join(directory, `${run.providerLeaseId}.json`), "utf8"));
            expect(state).toMatchObject({ state: "destroyed", destroyCalls: 1 });
          } else expect((await fs.stat(`${run.root}.retired`)).isDirectory()).toBe(true);
          await fs.rm(control, { force: true });
        }
      } finally {
        await fs.rm(control, { force: true });
        await manager.stopAll();
      }
    }, 120_000);

  it.each(["backup stamp", "failed stop", "unsupported stop", "new stop", "repair", "hold", "export"])(
    "claims the same owed stop through a concurrent lease write: %s", async change => {
      const manager = createPluginWorkerManager(), plugin = await provider(manager, change !== "unsupported stop");
      const control = path.join(directory, "control.json");
      try {
        await plugin.startWorker();
        const kept = await task(plugin), run = await kept.start(randomUUID());
        await run.save();
        await fs.writeFile(control, JSON.stringify({ rejectStops: true }));
        await kept.runtime.releaseRunLeases(run.runId, "released", undefined, "stop_and_retain");
        const pending = await lease(run.leaseId);
        expect(pending.metadata?.sandboxStopAndRetain).toBeDefined();
        // Hold the row until the real finish has read it and is waiting to claim it.
        let finishing!: ReturnType<typeof kept.finish>;
        try {
          await db.transaction(async tx => {
            await tx.update(environmentLeases).set({ updatedAt: new Date(Date.now() - DAY) })
              .where(eq(environmentLeases.id, run.leaseId));
            finishing = kept.finish();
            await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks
              where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length,
              { timeout: 20_000 }).toBeGreaterThan(0);
            if (change === "failed stop" || change === "unsupported stop") {
              const connection = tx as unknown as typeof db;
              await heartbeatService(connection, { pluginWorkerManager: manager,
                environmentRuntime: environmentRuntimeService(connection, { pluginWorkerManager: manager }) })
                .sweepPendingCleanupLeases({ backoffMs: 300_000 });
              const [after] = await tx.select().from(environmentLeases).where(eq(environmentLeases.id, run.leaseId));
              expect(after?.metadata?.pendingCleanupRetryAfterMs).toBeGreaterThan(0);
              expect(after?.metadata?.sandboxStopAndRetain).toEqual(pending.metadata?.sandboxStopAndRetain);
            } else {
              const write = change === "backup stamp" ? { nativeHarnessBackup: { completedAt: new Date().toISOString() } }
                : change === "new stop" ? { sandboxStopAndRetain: { ...pending.metadata!.sandboxStopAndRetain as object, requestId: randomUUID() } }
                : change === "repair" ? { workspaceRestoreRecovery: {} }
                : change === "hold" ? { savedCopyHold: { nextCheckAt: new Date(Date.now() + DAY).toISOString() } }
                : { nativeWorkspaceExportResume: {} };
              await tx.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || ${JSON.stringify(write)}::jsonb` })
                .where(eq(environmentLeases.id, run.leaseId));
            }
          });
        } finally { await finishing; }
        const result = await lease(run.leaseId);
        if (["new stop", "repair", "hold", "export"].includes(change)) {
          expect(result.status).toBe("pending_cleanup");
          expect(result.metadata?.remoteExecutionTermination).toBeUndefined();
        } else {
          expect(result).toMatchObject({ status: "expired", metadata: { remoteExecutionTermination: { state: "destroyed" } } });
          if (change === "backup stamp") expect(result.metadata?.nativeHarnessBackup).toBeDefined();
        }
      } finally { await fs.rm(control, { force: true }); await manager.stopAll(); }
    }, 120_000);

  // The stop was owed first, so this destroy takes its place. Its right to do so was checked before the store was asked.
  it.each(["at its task's end", "when its check is due", "from the lease alone"])(
    "destroys no box that another run took while the store was asked about its save: %s", async how => {
      const manager = createPluginWorkerManager(), plugin = await provider(manager, true), control = path.join(directory, "control.json");
      try {
        await plugin.startWorker();
        const kept = await task(plugin), run = await kept.start(randomUUID()), { snapshotId } = await run.save();
        /** What the provider has written about the box. Nothing, as long as it has neither stopped nor destroyed it. */
        const provided = async () => JSON.parse(await fs.readFile(path.join(directory, `${run.providerLeaseId}.json`), "utf8").catch(() => "null"));
        const cleanup = () => heartbeatService(db, { pluginWorkerManager: manager, environmentRuntime: kept.runtime }).sweepPendingCleanupLeases();
        await fs.writeFile(control, JSON.stringify({ rejectStops: true }));
        await kept.runtime.releaseRunLeases(run.runId, "released", undefined, "stop_and_retain");
        if (how !== "at its task's end") {
          const restore = await outage(snapshotId);
          await kept.finish();
          await restore();
          if (how === "from the lease alone") await db.update(environmentLeases).set({ leasePolicy: "ephemeral" }).where(eq(environmentLeases.id, run.leaseId));
          await dueNow(run.leaseId);
        } else await savedWorkspaceCopy(db, { companyId: kept.companyId, workspaceId: (await kept.workspace()).id, snapshotId });
        const owed = (await lease(run.leaseId)).metadata!.sandboxStopAndRetain;
        expect(owed).toBeDefined();
        const other = { runId: randomUUID(), leaseId: randomUUID() };
        let cleaning!: Promise<unknown>;
        // The question waits at the company's allowance. Meanwhile another run gets the box.
        await db.transaction(async tx => {
          await tx.execute(sql`select 1 from tool_gateway_rate_limit_counters where company_id = ${kept.companyId} for update`);
          cleaning = how === "at its task's end" ? kept.finish() : cleanup();
          await expect.poll(async () => (await tx.execute(sql`select 1 from pg_locks where not granted and pg_backend_pid() = any(pg_blocking_pids(pid))`)).length,
            { timeout: 20_000 }).toBeGreaterThan(0);
          const [{ id: _run, ...ended }] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.runId)) as [typeof heartbeatRuns.$inferSelect];
          await db.insert(heartbeatRuns).values({ ...ended, id: other.runId, status: "running", finishedAt: null });
          const { metadata, ...row } = await lease(run.leaseId);
          await db.insert(environmentLeases).values({ ...row, id: other.leaseId, heartbeatRunId: other.runId, status: "active", cleanupStatus: null,
            failureReason: null, releasedAt: null, metadata: { driver: metadata!.driver, provider: metadata!.provider } });
        });
        await cleaning;
        expect(await provided(), "the other run's box is up").toBeNull();
        expect(await lease(run.leaseId)).toMatchObject({ status: "pending_cleanup", metadata: { sandboxStopAndRetain: owed } });
        // That run is over. Now nobody needs the box.
        await db.update(environmentLeases).set({ status: "expired", cleanupStatus: "success" }).where(eq(environmentLeases.id, other.leaseId));
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, other.runId));
        if (how === "at its task's end") await kept.finish();
        else { await dueNow(run.leaseId); await cleanup(); }
        expect(await lease(run.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
        expect(await provided()).toMatchObject({ state: "destroyed", destroyCalls: 1 });
      } finally { await fs.rm(control, { force: true }); await manager.stopAll(); }
    }, 120_000);

  it("destroys both boxes when the sweep updates the second stop during the first destroy", async () => {
    const manager = createPluginWorkerManager(), plugin = await provider(manager, true);
    const control = path.join(directory, "control.json");
    try {
      await plugin.startWorker();
      const kept = await task(plugin);
      const runs: Awaited<ReturnType<typeof kept.start>>[] = [];
      await fs.writeFile(control, JSON.stringify({ rejectStops: true }));
      for (let i = 0; i < 2; i++) {
        const run = await kept.start(randomUUID());
        await run.save();
        await kept.runtime.releaseRunLeases(run.runId, "released", undefined, "stop_and_retain");
        runs.push(run);
      }
      const gates = runs.map(run => path.join(directory, `${run.providerLeaseId}.hold`));
      for (const gate of gates) await fs.writeFile(gate, "");
      const finishing = kept.finish();
      try {
        let first = -1;
        await expect.poll(async () => {
          for (const [i, run] of runs.entries()) {
            const state = await fs.readFile(path.join(directory, `${run.providerLeaseId}.json`), "utf8").catch(() => "");
            if (state.includes("going down")) first = i;
          }
          return first;
        }, { timeout: 20_000 }).toBeGreaterThanOrEqual(0);
        const second = runs[1 - first]!;
        await heartbeatService(db, { pluginWorkerManager: manager, environmentRuntime: kept.runtime }).sweepPendingCleanupLeases();
        expect((await lease(second.leaseId)).metadata?.pendingCleanupRetryAttempts).toBe(1);
      } finally {
        for (const gate of gates) await fs.rm(gate);
        await finishing;
      }
      for (const run of runs) {
        expect((await lease(run.leaseId)).status).toBe("expired");
        expect(JSON.parse(await fs.readFile(path.join(directory, `${run.providerLeaseId}.json`), "utf8")))
          .toMatchObject({ state: "destroyed", destroyCalls: 1 });
      }
    } finally { await fs.rm(control, { force: true }); await manager.stopAll(); }
  }, 120_000);

  it.each(["stop_and_retain", "keep_running"] as const)("rechecks the save despite permanent stop refusal: %s", async disposition => {
    const manager = createPluginWorkerManager(), plugin = await provider(manager, true);
    const control = path.join(directory, "control.json");
    try {
      await plugin.startWorker();
      const kept = await task(plugin), run = await kept.start(randomUUID());
      const { snapshotId } = await run.save();
      await fs.writeFile(control, JSON.stringify({ rejectStops: true }));
      await kept.runtime.releaseRunLeases(run.runId, "released", undefined, disposition);
      const restore = await outage(snapshotId);
      await kept.finish();
      const pending = await lease(run.leaseId), intent = pending.metadata?.sandboxStopAndRetain;
      expect(intent).toBeDefined();
      const heartbeat = heartbeatService(db, { pluginWorkerManager: manager, environmentRuntime: kept.runtime });
      const retry = async () => {
        await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb`,
          updatedAt: new Date(Date.now() - DAY) }).where(eq(environmentLeases.id, run.leaseId));
        await heartbeat.sweepPendingCleanupLeases({ backoffMs: 300_000 });
        return lease(run.leaseId);
      };
      await retry();
      await dueNow(run.leaseId);
      const unknown = await retry();
      expect(unknown).toMatchObject({ status: "pending_cleanup", metadata: { sandboxStopAndRetain: intent,
        savedCopyHold: { state: "unknown", since: readSavedCopyHold(pending.metadata)!.since } } });
      expect.soft(Date.parse(readSavedCopyHold(unknown.metadata)!.nextCheckAt)).toBeGreaterThan(Date.now());
      // A due check is not a new stop: repeated refusals still escalate.
      for (let i = 0; i < 3; i++) {
        await retry();
        await dueNow(run.leaseId);
        await retry();
      }
      expect((await lease(run.leaseId)).metadata?.pendingCleanupRetryCapWarned).toBe(true);
      await restore();
      expect((await retry()).status).toBe("pending_cleanup");
      await dueNow(run.leaseId);
      expect(await retry()).toMatchObject({ status: "expired", metadata: { remoteExecutionTermination: { state: "destroyed" } } });
      expect(JSON.parse(await fs.readFile(path.join(directory, `${run.providerLeaseId}.json`), "utf8")))
        .toMatchObject({ state: "destroyed", destroyCalls: 1 });
    } finally { await fs.rm(control, { force: true }); await manager.stopAll(); }
  }, 120_000);

  it.each(["gone", "unknown", "gone after restart"] as const)("keeps the exact owed stop when the save is %s", async mode => {
    const state = mode === "unknown" ? mode : "gone";
    const manager = createPluginWorkerManager(), plugin = await provider(manager, true);
    const control = path.join(directory, "control.json");
    try {
      await plugin.startWorker();
      const kept = await task(plugin), run = await kept.start(randomUUID());
      const { snapshotId } = await run.save(), file = await objectPath(snapshotId);
      await fs.writeFile(control, JSON.stringify({ rejectStops: true }));
      await kept.runtime.releaseRunLeases(run.runId, "released", undefined, "stop_and_retain");
      const intent = (await lease(run.leaseId)).metadata?.sandboxStopAndRetain;
      expect(intent).toBeDefined();
      const cleanup = () => heartbeatService(db, { pluginWorkerManager: manager, environmentRuntime: kept.runtime }).sweepPendingCleanupLeases();
      if (mode === "gone after restart") {
        await manager.stopWorker(plugin.pluginId);
        await kept.finish();
        const waiting = await lease(run.leaseId);
        expect(waiting.metadata?.sandboxStopAndRetain).toEqual(intent);
        expect(waiting.metadata).not.toHaveProperty("savedCopyHold");
        await plugin.startWorker();
      }
      if (state === "gone") await fs.rename(file, `${file}.away`);
      const restore = state === "unknown" ? await outage(snapshotId) : () => fs.rename(`${file}.away`, file);
      if (mode === "gone after restart") await cleanup();
      else await kept.finish();
      expect(await lease(run.leaseId)).toMatchObject({ status: "pending_cleanup",
        metadata: { sandboxStopAndRetain: intent, savedCopyHold: { state } } });
      await fs.rm(control);
      await cleanup();
      expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: {
        sandboxStopAndRetainReceipt: { requestId: (intent as { requestId: string }).requestId },
        remoteExecutionTermination: { state: "stopped" }, savedCopyHold: { state } } });
      await restore();
      await dueNow(run.leaseId);
      await settleOwnableKind(db, "environment_retained_orphan_sandbox");
      await cleanup();
      expect((await lease(run.leaseId)).metadata?.remoteExecutionTermination).toMatchObject({ state: "destroyed" });
    } finally { await fs.rm(control, { force: true }); await manager.stopAll(); }
  }, 120_000);

  it.each(["no stop", "can stop", "repair"] as const)("ends an ephemeral lease after reinstalling its provider: %s", async mode => {
    const canStop = mode !== "no stop";
    const manager = createPluginWorkerManager(), plugin = await provider(manager, canStop);
    try {
      await plugin.startWorker();
      const kept = await task(plugin), run = await kept.start(randomUUID());
      const { snapshotId } = await run.save();
      await db.update(environmentLeases).set({ leasePolicy: "ephemeral" }).where(eq(environmentLeases.id, run.leaseId));
      await manager.stopWorker(plugin.pluginId);
      await kept.runtime.releaseRunLeases(run.runId, "released");
      expect((await lease(run.leaseId)).status).toBe("pending_cleanup");
      await db.delete(plugins).where(eq(plugins.id, plugin.pluginId));
      const installed = await provider(manager, canStop, plugin.driverKey);
      await installed.startWorker();
      const cleanup = () => heartbeatService(db, { pluginWorkerManager: manager, environmentRuntime: kept.runtime }).sweepPendingCleanupLeases();
      if (mode === "repair") {
        const restore = await outage(snapshotId);
        await cleanup();
        await cleanup();
        expect(await lease(run.leaseId)).toMatchObject({ status: "released", metadata: { savedCopyHold: { state: "unknown" },
          sandboxStopAndRetainReceipt: { pluginId: installed.pluginId }, remoteExecutionTermination: { state: "stopped" } } });
        await restore();
        await dueNow(run.leaseId);
        await settleOwnableKind(db, "environment_retained_orphan_sandbox");
      }
      await cleanup();
      expect(await lease(run.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
      if (canStop) expect((await lease(run.leaseId)).metadata?.remoteExecutionTermination).toMatchObject({ state: "destroyed" });
      else expect((await fs.stat(`${run.root}.retired`)).isDirectory()).toBe(true);
    } finally { await manager.stopAll(); }
  }, 120_000);

  // The copy of a failed run, kept for its files. Once the check holds it, its lease is not among those that the board names.
  it.each(["goes through", "is refused because another run is at work"])("keeps a stopped box that the board does not name when a delete of its environment %s", async how => {
    const kept = await task(), run = await kept.start(), file = await objectPath((await run.save()).snapshotId), refused = how !== "goes through";
    await fs.rename(file, `${file}.away`);
    await db.update(environmentLeases).set({ leasePolicy: "retain_on_failure" }).where(eq(environmentLeases.id, run.leaseId));
    await environmentService(db).releaseLease(run.leaseId, "pending_cleanup", { failureReason: "workspace_recovered", cleanupStatus: "failed" });
    // The first sweep turns the destroy into a stop, and the next one has the provider confirm it.
    await sweep(); await sweep();
    const held = await lease(run.leaseId), environmentId = held.environmentId!;
    expect(held).toMatchObject({ status: "released", leasePolicy: "ephemeral", metadata: { savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped" } } });
    const other = await task(undefined, environmentId), second = await other.start();
    if (!refused) { await second.save(); await other.runtime.releaseRunLeases(second.runId, "released", undefined, "stop_and_retain"); }

    const app = express(); app.use((req, _res, next) => { Object.assign(req, { actor: { type: "board", userId: "owner", source: "local_implicit" } }); next(); });
    app.use("/api", environmentRoutes(db, { retryPendingEnvironmentCleanup: input =>
      heartbeatService(db, { environmentRuntime: kept.runtime }).sweepPendingCleanupLeases({ environmentRetry: input }) }));
    const told = (await request(app).get(`/api/environments/${environmentId}/delete-blast-radius`)).body;
    expect(told.reusableSandboxLeaseHolders.map((holder: { leaseId: string }) => holder.leaseId)).toEqual([second.leaseId]);
    const answer = await request(app).delete(`/api/environments/${environmentId}?destroyReusableSandboxLeases=true`);
    expect(answer.status).toBe(refused ? 409 : 200);
    if (!refused) expect(answer.body.destroyedReusableSandboxLeaseCount).toBe(1);
    expect((await lease(second.leaseId)).status).toBe(refused ? "active" : "expired");
    expect(await lease(run.leaseId)).toEqual({ ...held, environmentId: refused ? environmentId : null });

    // It is still reported, and it ends once its save is back, also without the environment.
    expect((await reported("environment_saved_copy_hold", new Date())).listed).toContain(run.leaseId);
    await fs.rename(`${file}.away`, file);
    await dueNow(run.leaseId);
    await settleOwnableKind(db, "environment_retained_orphan_sandbox");
    await sweep();
    expect(await lease(run.leaseId)).toMatchObject({ status: "expired", cleanupStatus: "success" });
  }, 120_000);

  it("keeps storage retries for unchanged saves outside the cleanup allowance", async () => {
    const kept = await task(), first = await kept.start();
    await fs.writeFile(path.join(first.root, "work"), "saved");
    const { snapshotId } = await first.save(), row = await save(snapshotId);
    const again = await kept.start(first.providerLeaseId);
    let heads = 0;
    const boundary = createMaintenanceS3Boundary({ beforeHead: async () => ++heads === 1 ? 503 : undefined });
    const local = storage;
    try {
      storage = await listen(boundary.server);
      await storage.putFile({ objectKey: row.objectKey!, companyId: kept.companyId, namespace: "workspace-snapshots",
        originalFilename: null, contentType: "application/octet-stream", body: await fs.readFile(await objectPath(snapshotId)) });
      await useAllowance(kept.companyId, "requests", 0);
      expect((await again.save()).snapshotId).toBe(snapshotId);
      expect(boundary.snapshot().requests.map(request => [request.method, request.status])).toEqual([
        ["PUT", 200], ["HEAD", 503], ["HEAD", 200],
      ]);
      const usage = await db.execute(sql`select sum(count)::int as count from tool_gateway_rate_limit_counters
        where company_id = ${kept.companyId} and counter_key = 'workspace_save:requests'`);
      expect([...usage]).toEqual([{ count: 0 }]);
    } finally {
      storage = local;
      boundary.server.closeAllConnections();
      boundary.server.close();
    }
  }, 120_000);

  async function listen(endpoint: ReturnType<typeof createServer>) {
    vi.stubEnv("AWS_ACCESS_KEY_ID", "test");
    vi.stubEnv("AWS_SECRET_ACCESS_KEY", "test");
    await new Promise<void>(resolve => { endpoint.listen(0, "127.0.0.1", resolve); });
    return createStorageService(createS3StorageProvider({ bucket: "maintenance-test", region: "us-east-1", forcePathStyle: true,
      endpoint: `http://127.0.0.1:${(endpoint.address() as AddressInfo).port}` }));
  }

  // The store refuses a key before its time is over. The answer to a HEAD has no body, so it can't say why.
  it("reads a save again after the store's key was replaced early, and sends no request twice", async () => {
    const kept = await task(), { snapshotId } = await (await kept.start()).save(), row = await save(snapshotId);
    const ref = { companyId: kept.companyId, workspaceId: (await kept.workspace()).id, snapshotId };
    let key = "OLDKEY";
    const asked: string[] = [], boundary = createMaintenanceS3Boundary(), endpoint = boundary.server;
    const keys = createServer((_req, res) => { res.setHeader("content-type", "application/json"); res.end(JSON.stringify({ AccessKeyId: key,
      SecretAccessKey: "test", Token: "test", Expiration: new Date(Date.now() + DAY).toISOString() })); });
    const [answer] = endpoint.listeners("request") as RequestListener[];
    endpoint.removeAllListeners("request").on("request", (req, res) => {
      const used = /Credential=([A-Z]+)\//.exec(String(req.headers.authorization))?.[1];
      asked.push(`${req.method} ${used}`);
      if (used === key) return answer!(req, res);
      res.writeHead(403).end();
    });
    const store = await listen(endpoint);
    try {
      await new Promise<void>(resolve => { keys.listen(0, "127.0.0.1", resolve); });
      for (const [name, value] of Object.entries({ AWS_ACCESS_KEY_ID: undefined, AWS_SECRET_ACCESS_KEY: undefined, AWS_SHARED_CREDENTIALS_FILE: "/none", AWS_CONFIG_FILE: "/none",
        AWS_CONTAINER_CREDENTIALS_FULL_URI: `http://127.0.0.1:${(keys.address() as AddressInfo).port}/` })) vi.stubEnv(name, value);
      await store.putFile({ objectKey: row.objectKey!, companyId: kept.companyId, namespace: "workspace-snapshots", originalFilename: null,
        contentType: "application/octet-stream", body: await fs.readFile(await objectPath(snapshotId)) });
      await useAllowance(kept.companyId, "requests", 0);
      expect(await savedWorkspaceCopy(db, ref, { storage: store })).toBe("there");
      key = "NEWKEY"; asked.length = 0;
      expect([await savedWorkspaceCopy(db, ref, { storage: store }), await savedWorkspaceCopy(db, ref, { storage: store })]).toEqual(["unknown", "there"]);
      expect(asked).toEqual(["HEAD OLDKEY", "HEAD NEWKEY"]);
      expect([...await db.execute(sql`select count from tool_gateway_rate_limit_counters where company_id = ${kept.companyId} and counter_key = 'workspace_save:requests'`)])
        .toEqual([{ count: 3 }]);
    } finally {
      for (const name of ["AWS_SHARED_CREDENTIALS_FILE", "AWS_CONFIG_FILE", "AWS_CONTAINER_CREDENTIALS_FULL_URI"]) vi.stubEnv(name, undefined);
      for (const server of [endpoint, keys]) { server.closeAllConnections(); server.close(); }
    }
  }, 120_000);

  /** Wait for four real requests. The foreground operation must finish before any slot is returned. */
  async function withBusyChecks<T>(ref: { companyId: string; workspaceId: string; snapshotId: string }, work: () => Promise<T>, queued = 0) {
    let calls = 0, ready!: () => void, release!: () => void;
    const full = new Promise<void>(resolve => { ready = resolve; });
    const paused = new Promise<void>(resolve => { release = resolve; });
    const boundary = createMaintenanceS3Boundary({ beforeHead: async () => {
      if (++calls === 4) ready();
      await paused;
    } });
    const endpoint = boundary.server, store = await listen(endpoint), stop = new AbortController();
    const checks = Array.from({ length: 4 + queued }, () => savedWorkspaceCopy(db, ref, { storage: store, signal: stop.signal })
      .catch(() => "cancelled"));
    const firstReturned = Promise.race(checks).then(() => { throw new Error("background check finished first"); });
    try {
      await Promise.race([full, firstReturned]);
      const result = work();
      try { return await Promise.race([result, firstReturned]); }
      finally { stop.abort(); release(); await result; }
    } finally {
      stop.abort();
      release();
      await Promise.all(checks);
      endpoint.closeAllConnections();
      endpoint.close();
    }
  }

  it("reuses the previous save while the background slots are full", async () => {
    const kept = await task(), first = await kept.start();
    const { snapshotId } = await first.save();
    const again = await kept.start(first.providerLeaseId);
    const saved = await withBusyChecks({ companyId: kept.companyId, workspaceId: (await kept.workspace()).id, snapshotId }, again.save);
    expect(saved.snapshotId).toBe(snapshotId);
  }, 120_000);

  it("confirms an already finished save at the request limit", async () => {
    const kept = await task(), first = await kept.start();
    const { snapshotId } = await first.save();
    const again = await kept.start(first.providerLeaseId);
    expect((await again.save()).snapshotId).toBe(snapshotId);
    await useAllowance(kept.companyId, "requests", 12_000);
    expect((await again.save()).snapshotId).toBe(snapshotId);
  }, 120_000);

  it("hands the same files on after an unchanged writer ends and its save disappears", async () => {
    const kept = await task(), first = await kept.start();
    await fs.writeFile(path.join(first.root, "work"), "from the sandbox");
    const { snapshotId } = await first.save();
    const ended = await kept.start(first.providerLeaseId);
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, ended.runId));
    await fs.rm(await objectPath(snapshotId));
    const next = await kept.start(first.providerLeaseId);
    expect(await fs.readFile(path.join(next.root, "work"), "utf8")).toBe("from the sandbox");
    const saved = await next.save();
    expect(saved.snapshotId).not.toBe(snapshotId);
    const restored = await kept.start();
    expect(await fs.readFile(path.join(restored.root, "work"), "utf8")).toBe("from the sandbox");
  }, 120_000);

  it("defers a check while the key file is unreadable instead of reporting a lost save", async () => {
    const kept = await task(), run = await kept.start();
    await run.save();
    const keyFile = path.join(directory, "unreadable.key");
    await fs.symlink(keyFile, keyFile);
    const key = process.env.PAPERCLIP_SECRETS_MASTER_KEY, prior = process.env.PAPERCLIP_SECRETS_MASTER_KEY_FILE;
    try {
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", undefined);
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", keyFile);
      await kept.finish();
    } finally {
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", key);
      vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", prior);
      await fs.rm(keyFile);
    }
    expect((await lease(run.leaseId)).metadata?.savedCopyHold).toMatchObject({ state: "unknown" });
    await sweep();
    await dueNow(run.leaseId);
    await settleOwnableKind(db, "environment_retained_orphan_sandbox");
    await sweep();
    expect((await lease(run.leaseId)).status).toBe("expired");
  }, 120_000);

  async function retainedBox(plugin: Awaited<ReturnType<typeof provider>>, unsaved = false) {
    const { manager } = plugin;
    const adapterType = unsaved ? "paperclip_runner" : "process";
    const { driverKey } = plugin;
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), workspaceId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "TEST replace", issuePrefix: `R${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "TEST worker", adapterType });
    await db.insert(issues).values({ id: issueId, companyId, title: "Work", status: "in_progress", assigneeAgentId: agentId });
    let [environment] = await db.insert(environments).values({ name: issueId, driver: "sandbox", status: "active",
      config: { provider: driverKey, image: "first", reuseLease: true } }).returning();
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "isolated_workspace", name: "Task files", status: "active", providerType: "cloud_sandbox" });
    await db.update(issues).set({ executionWorkspaceId: workspaceId }).where(eq(issues.id, issueId));
    const runtime = environmentRuntimeService(db, { pluginWorkerManager: manager });
    const nextStart = async () => {
      const runId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
        invocationSource: "automation", runtimeMode: "native", status: "running", nativeSessionId: unsaved ? agentId : null, startedAt: new Date(), contextSnapshot: { issueId } });
      return { companyId, agentId, issueId, heartbeatRunId: runId,
        environment: environment as unknown as Environment, adapterType,
        ...(unsaved && { warmRunnerIdleTimeoutMs: 60_000 }),
        persistedExecutionWorkspace: { id: workspaceId, mode: "isolated_workspace" as const } };
    };
    const next = async () => (await runtime.acquireRunLease(await nextStart())).lease;
    const old = await next();
    const snapshotId = await committedWorkspaceSave(db, { companyId, workspaceId, runId: old.heartbeatRunId! });
    await db.update(heartbeatRuns).set({ status: "succeeded", ...(unsaved && { processPid: process.pid }), finishedAt: new Date() }).where(eq(heartbeatRuns.id, old.heartbeatRunId!));
    await db.update(executionWorkspaces).set({ metadata: { remoteWorkspace: { schema: "paperclip.remote-workspace.v1",
      epoch: 1, source: { kind: "empty" }, snapshotId, dirty: false, writerRunId: null,
      location: { environmentId: environment!.id, providerLeaseId: old.providerLeaseId, leaseId: old.id, remoteCwd: "/workspace" } } } })
      .where(eq(executionWorkspaces.id, workspaceId));
    await environmentService(db).releaseLease(old.id, "retained", { cleanupStatus: "success" });
    const changeSettings = async () => {
      [environment] = await db.update(environments).set({ config: { provider: driverKey, image: "next", reuseLease: true } })
        .where(eq(environments.id, environment!.id)).returning();
    };
    const prepared = () => db.update(environmentLeases).set({
      metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({ remoteWorkspaceId: workspaceId })}::jsonb`,
    }).where(eq(environmentLeases.id, old.id));
    return { companyId, workspaceId, issueId, runtime, next, nextStart, old, snapshotId, environment: environment!, changeSettings, prepared };
  }

  it("waits for a turn when six starts replace their sandboxes together", async () => {
    const manager = createPluginWorkerManager(), plugin = await provider(manager, true);
    let release!: () => void, full!: () => void;
    const paused = new Promise<void>(resolve => { release = resolve; });
    const busy = new Promise<void>(resolve => { full = resolve; });
    let replacing = false, heads = 0;
    const boundary = createMaintenanceS3Boundary({ beforeHead: async () => {
      if (!replacing) return;
      if (++heads === 4) full();
      await paused;
    } });
    const endpoint = boundary.server;
    await listen(endpoint);
    try {
      vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_BUCKET", "maintenance-test");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE", "true");
      vi.stubEnv("PAPERCLIP_STORAGE_S3_ENDPOINT", `http://127.0.0.1:${(endpoint.address() as AddressInfo).port}`);
      await plugin.startWorker();
      const boxes = [];
      for (let i = 0; i < 6; i++) {
        const box = await retainedBox(plugin);
        await box.prepared();
        await box.changeSettings();
        boxes.push(box);
      }
      replacing = true;
      const starts = boxes.map(box => box.next());
      try {
        await Promise.race([busy, Promise.race(starts)]);
        expect(heads).toBe(4);
      } finally { release(); await Promise.all(starts); }
      expect(heads).toBe(6);
      for (const box of boxes) expect((await lease(box.old.id)).status).toBe("expired");
    } finally {
      release();
      vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "local_disk");
      endpoint.closeAllConnections();
      endpoint.close();
      await manager.stopAll();
    }
  }, 120_000);

  it("checks both obsolete boxes even when the first destroy spans a full close deadline", async () => {
    const manager = createPluginWorkerManager(), plugin = await provider(manager, true);
    try {
      await plugin.startWorker();
      const box = await retainedBox(plugin);
      await box.prepared();
      const current = await lease(box.old.id);
      const earlierId = randomUUID(), earlierBox = randomUUID(), earlier = new Date(Date.now() - DAY);
      await fs.writeFile(path.join(directory, `${earlierBox}.json`), JSON.stringify({ state: "stopped", destroyCalls: 0 }));
      await db.insert(environmentLeases).values({ ...current, id: earlierId, providerLeaseId: earlierBox,
        acquiredAt: earlier, createdAt: earlier, status: "released", cleanupStatus: "success",
        metadata: { ...current.metadata, remoteExecutionTermination: { state: "stopped", leaseId: earlierId,
          runId: current.heartbeatRunId, providerLeaseId: earlierBox, confirmedAt: earlier.toISOString() } } });
      await box.changeSettings();
      const files = [earlierBox, current.providerLeaseId].map(id => path.join(directory, String(id)));
      for (const file of files) await fs.writeFile(`${file}.hold`, "");
      const starting = box.next();
      try {
        await expect.poll(async () => Promise.all(files.map(async file =>
          JSON.parse(await fs.readFile(`${file}.json`, "utf8")).state)), { timeout: 20_000 }).toContain("going down");
        // Keep the provider busy until a real, independent store request times out.
        await silentClose();
      } finally {
        for (const file of files) await fs.rm(`${file}.hold`);
        await starting;
      }
      for (const id of [earlierId, current.id]) expect((await lease(id)).status).toBe("expired");
    } finally { await manager.stopAll(); }
  }, 120_000);

  it.each(["readable", "unanswered", "unanswered then lost"])("replaces a box with no backup of its last turn and a workspace save check that is %s", async mode => {
    const manager = createPluginWorkerManager(), plugin = await provider(manager, true);
    try {
      await plugin.startWorker();
      const { old, snapshotId, prepared, changeSettings, next, runtime } = await retainedBox(plugin, true);
      await prepared();
      await changeSettings();
      const restore = mode === "readable" ? undefined : await outage(snapshotId);
      const replacement = await next();
      expect(replacement.providerLeaseId).not.toBe(old.providerLeaseId);
      const usage = await db.execute(sql`select sum(count)::int as count from tool_gateway_rate_limit_counters
        where company_id = ${old.companyId} and counter_key = 'workspace_save:requests'`);
      expect.soft([...usage]).toEqual([{ count: restore ? 4 : 1 }]);
      if (!restore) {
        expect(await lease(old.id)).toMatchObject({ status: "expired", metadata: { remoteExecutionTermination: { state: "destroyed" } } });
        return;
      }
      const heartbeat = heartbeatService(db, { pluginWorkerManager: manager, environmentRuntime: runtime });
      await heartbeat.sweepPendingCleanupLeases();
      await heartbeat.sweepPendingCleanupLeases();
      await restore();
      expect(await lease(old.id)).toMatchObject({ status: "released", metadata: { remoteExecutionTermination: { state: "stopped" } } });
      expect((await lease(old.id)).metadata?.savedCopyHold).toMatchObject({ state: "unknown" });
      const lost = mode === "unanswered then lost";
      if (lost) {
        const file = await objectPath(snapshotId);
        await fs.rename(file, `${file}.missing`);
      }
      // A due check must notice a lost save, but neither outcome backs up the session.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, replacement.heartbeatRunId!));
      await dueNow(old.id);
      await settleOwnableKind(db, "environment_retained_orphan_sandbox");
      expect((await lease(old.id)).metadata?.savedCopyHold).toMatchObject({ state: lost ? "gone" : "unknown" });
      expect((await reported("environment_saved_copy_hold", new Date(Date.now() + 8 * DAY))).overdue).toContain(old.id);
    } finally { await manager.stopAll(); }
  }, 120_000);

  it("checks the new save when a sweep waited behind other reads", async () => {
    const manager = createPluginWorkerManager(), plugin = await provider(manager, true);
    const applicationName = randomUUID();
    const workerDb = createDb(database.connectionString, { applicationName });
    try {
      await plugin.startWorker();
      const { companyId, workspaceId, old, snapshotId, next, changeSettings, prepared } = await retainedBox(plugin);
      await prepared();
      await changeSettings();
      const restore = await outage(snapshotId);
      const replacement = await next();
      await restore();
      // The start had no answer and stopped the old box. Its check has come due, and a sweep is to destroy it.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, replacement.heartbeatRunId!));
      await dueNow(old.id);
      await settleOwnableKind(db, "environment_retained_orphan_sandbox");
      expect((await lease(old.id)).status).toBe("pending_cleanup");
      const heartbeat = heartbeatService(workerDb, { pluginWorkerManager: manager,
        environmentRuntime: environmentRuntimeService(workerDb, { pluginWorkerManager: manager }) });
      const { sweeping } = await withBusyChecks({ companyId, workspaceId, snapshotId }, async () => {
        const sweeping = heartbeat.sweepPendingCleanupLeases();
        // Wait for the sweep to read the workspace, not just to claim the lease.
        await expect.poll(async () => (await db.execute(sql`select 1 from pg_stat_activity
          where application_name = ${applicationName} and state = 'idle'
            and query like 'select "id", "metadata" from "execution_workspaces"%'`)).length, { timeout: 30_000 }).toBeGreaterThan(0);
        const id = await committedWorkspaceSave(db, { companyId, workspaceId, generation: 2, runId: replacement.heartbeatRunId! });
        await db.transaction(async tx => {
          await tx.update(snapshots).set({ status: "superseded" }).where(eq(snapshots.id, snapshotId));
          await tx.update(executionWorkspaces).set({ metadata: sql`jsonb_set(${executionWorkspaces.metadata}, '{remoteWorkspace,snapshotId}',
            to_jsonb(${id}::text))` }).where(eq(executionWorkspaces.id, workspaceId));
        });
        return { sweeping };
      });
      await sweeping;
      expect((await lease(old.id)).status).toBe("expired");
    } finally { await manager.stopAll(); await workerDb.$client.end(); }
  }, 120_000);

  it.each(["at the limit", "while checks wait", "after confirmed expiry", "after settings change",
    "with a lost save", "with a missing marker", "with a different marker", "with a future hold"])("replaces a sandbox that cannot resume %s", async mode => {
    const manager = createPluginWorkerManager(), plugin = await provider(manager, true);
    try {
      await plugin.startWorker();
      const { driverKey } = plugin;
      const { companyId, workspaceId, issueId, runtime, next, old, snapshotId, environment, changeSettings, prepared } = await retainedBox(plugin);
      if (mode === "at the limit" || mode === "while checks wait") {
        // Only this allocation is unavailable: the worker cannot write its state on resume.
        const file = path.join(directory, `${old.providerLeaseId}.json`);
        await fs.rename(file, `${file}.away`);
        await fs.mkdir(file);
        if (mode === "at the limit") await useAllowance(companyId, "requests", 12_000);
        const replacement = mode === "at the limit" ? await next() : await withBusyChecks({ companyId, workspaceId, snapshotId }, next);
        expect(replacement.providerLeaseId).not.toBe(old.providerLeaseId);
        expect(replacement.metadata?.sandboxLeaseAcquisition).toMatchObject({ outcome: "replacement" });
        return;
      }
      await prepared();
      const heartbeat = heartbeatService(db, { pluginWorkerManager: manager, environmentRuntime: runtime });
      if (mode === "after confirmed expiry") {
        await manager.call(plugin.pluginId, "environmentDestroyLease", { driverKey, companyId, environmentId: environment!.id,
          issueId, providerLeaseId: old.providerLeaseId, leaseMetadata: old.metadata ?? {}, config: {} });
      } else if (mode.endsWith("marker")) {
        const marker = path.join(directory, `${old.providerLeaseId}.marker`);
        if (mode === "with a missing marker") await fs.rename(marker, `${marker}.away`);
        else await fs.writeFile(marker, randomUUID());
      } else await changeSettings();
      const object = await objectPath(snapshotId);
      if (mode.startsWith("with")) await fs.rename(object, `${object}.away`);
      if (mode === "with a future hold") {
        await runtime.destroyReusableSandboxLeases({ companyId, issueId });
        await heartbeat.sweepPendingCleanupLeases();
        const held = await lease(old.id);
        expect(held.status).toBe("released");
        expect(readSavedCopyHold(held.metadata)?.state).toBe("gone");
        await fs.rename(`${object}.away`, object);
        await next();
        expect((await lease(old.id)).status).toBe("released");
        return;
      }
      // Four active reads and, for configuration drift, eight more in the queue.
      const replacement = await withBusyChecks({ companyId, workspaceId, snapshotId }, next, mode === "after settings change" ? 8 : 0);
      expect(replacement.providerLeaseId).not.toBe(old.providerLeaseId);
      if (mode === "after confirmed expiry" || mode === "after settings change") {
        expect((await lease(old.id)).status).toBe("expired");
        return;
      }
      // A definite loss is settled by the replacing start, not by the next two passes of the cleanup worker.
      if (mode.endsWith("marker")) {
        // Such a reply doesn't prove that the box is gone. The start leaves it to the cleanup, which asks the same question.
        expect((await lease(old.id)).metadata).toMatchObject({ reusableSandboxKeptAfterReplacement: { disposition: "retire" } });
        await heartbeat.sweepPendingCleanupLeases();
        await heartbeat.sweepPendingCleanupLeases();
      }
      const stopped = await lease(old.id);
      expect(stopped).toMatchObject({ status: "released", metadata: {
        savedCopyHold: { state: "gone" }, remoteExecutionTermination: { state: "stopped", providerLeaseId: old.providerLeaseId } } });
      await heartbeat.sweepPendingCleanupLeases({ backoffMs: 300_000 });
      await heartbeat.sweepPendingCleanupLeases();
      expect(await lease(old.id)).toMatchObject({ status: "released", metadata: {
        savedCopyHold: stopped.metadata!.savedCopyHold, remoteExecutionTermination: stopped.metadata!.remoteExecutionTermination } });
    } finally { await manager.stopAll(); }
  }, 120_000);

  /** A server in a process of its own, as a deployment runs one. Its provider is the test's; `answer` can speak in the provider's place. */
  async function ownServer({ manager, pluginId }: Awaited<ReturnType<typeof provider>>) {
    const child = fork(path.join(import.meta.dirname, "../__tests__/fixtures/saved-copy-server.fork.ts"), { stdio: ["ignore", "pipe", "inherit", "ipc"],
      serialization: "advanced", execArgv: ["--import", import.meta.resolve("tsx")], env: { ...process.env, NODE_ENV: "production",
        SAVED_COPY_SERVER_METHODS: JSON.stringify(manager.getWorker(pluginId)!.supportedMethods) } });
    const log: Record<string, unknown>[] = [], waiting = new Map<number, (error?: string) => void>();
    const provided: { answer?: (method: string, params: { providerLeaseId?: string }) => unknown } = {};
    createInterface({ input: child.stdout! }).on("line", line => {
      const entry = line.startsWith("{") ? JSON.parse(line) as Record<string, unknown> : {};
      if (typeof entry.asked === "number") waiting.get(entry.asked)?.(entry.error as string | undefined);
      else log.push(entry);
    });
    let asked = 0;
    const port = await new Promise<number>((resolve, reject) => {
      child.once("exit", code => { const error = `The server stopped (${code})`; reject(new Error(error)); for (const end of waiting.values()) end(error); });
      child.on("message", (message: { port: number } | { call: number; method: string; params: { providerLeaseId?: string } }) => {
        if ("port" in message) return resolve(message.port);
        void (async () => provided.answer?.(message.method, message.params) ?? await manager.call(pluginId, message.method as never, message.params as never))()
          .then(value => ({ value }), error => ({ error: String(error?.message ?? error) }))
          .then(answer => { if (child.connected) child.send({ reply: message.call, ...answer }); });
      });
    });
    /** Done when everything that the work logged has been read as well. */
    const does = (work: SavedCopyServerWork) => new Promise<void>((resolve, reject) => {
      waiting.set(++asked, error => error ? reject(new Error(error)) : resolve());
      child.send({ ask: asked, work });
    });
    return { log, does, provided, stop: () => { child.disconnect(); }, deleteEnvironment: async (id: string) => {
      const { status } = await fetch(`http://127.0.0.1:${port}/api/environments/${id}?destroyReusableSandboxLeases=true`, { method: "DELETE" });
      await does({});
      return status;
    } };
  }

  // Whoever hears the alarm later finds no box behind it. The log has to say why, and that line must not ring the alarm again.
  it.each([
    ["its save is back when the hold is due", "save_readable"], ["its save is back before its stop was confirmed", "save_readable"],
    ["a start with other settings finds its save", "save_readable"], ["the task goes on in it", "sandbox_reused"],
    ["a person deletes its environment", "environment_delete"], ["a person deletes its environment and the first try fails", "environment_delete"],
    ["its provider says that it no longer exists", "sandbox_gone"], ["the same, and then a person deletes its environment", "sandbox_gone"],
  ] as const)("logs once why a box is no longer kept: %s", async (when, reason) => {
    const manager = createPluginWorkerManager(), plugin = await provider(manager, true);
    await plugin.startWorker();
    const server = await ownServer(plugin);
    try {
      const { companyId, workspaceId, issueId, old, snapshotId, environment, prepared, changeSettings, nextStart } = await retainedBox(plugin);
      await prepared();
      const file = await objectPath(snapshotId), said = () => server.log.filter(line => line.leaseId === old.id);
      const ended = () => said().filter(line => line.code === "remote_workspace_saved_copy_hold_ended");
      await fs.rename(file, `${file}.away`);
      const stopWaits = when.endsWith("confirmed") || when.endsWith("fails"), gone = reason === "sandbox_gone";
      server.provided.answer = (method, { providerLeaseId }) => {
        if (method !== "environmentStopLease" || !(stopWaits || gone)) return;
        if (stopWaits) throw new Error("The provider does not confirm it");
        return { providerLeaseId, state: "destroyed" };
      };
      await server.does({ finish: { companyId, issueId, failureReason: "issue_terminal_done" } });
      const hold = readSavedCopyHold((await lease(old.id)).metadata)!;
      expect(ended()).toEqual([]);
      await server.does({ sweep: true });
      expect(await lease(old.id)).toMatchObject(stopWaits ? { status: "pending_cleanup", metadata: { savedCopyHold: { state: "gone" } } }
        : { status: "released", metadata: { remoteExecutionTermination: { state: gone ? "destroyed" : "stopped" } } });
      if (!gone) expect(ended()).toEqual([]);
      server.provided.answer = undefined;

      if (reason === "save_readable") {
        await fs.rename(`${file}.away`, file);
        await dueNow(old.id);
        // Nor does the refused stop wait any longer for its next try.
        await db.update(environmentLeases).set({ metadata: sql`${environmentLeases.metadata} || '{"pendingCleanupRetryAfterMs":0}'::jsonb` }).where(eq(environmentLeases.id, old.id));
      }
      if (when.startsWith("its save is back")) await server.does({ settle: true, sweep: true });
      if (when === "a start with other settings finds its save" || when.endsWith("no longer exists")) {
        await changeSettings();
        await server.does({ start: await nextStart() });
      }
      if (when === "the task goes on in it") {
        server.provided.answer = (method, { providerLeaseId }) => method === "environmentResumeLease" ? { providerLeaseId, metadata: { remoteCwd: "/workspace" } } : undefined;
        await server.does({ start: await nextStart() });
      }
      if (when.endsWith("fails")) {
        server.provided.answer = method => { if (method === "environmentDestroyLease") throw new Error("The provider does not do it"); };
        expect(await server.deleteEnvironment(environment.id)).toBe(409);
        expect((await lease(old.id)).status).toBe("pending_cleanup");
        expect(ended(), "nothing has ended yet").toEqual([]);
        server.provided.answer = undefined;
      }
      if (when.includes("a person deletes")) expect(await server.deleteEnvironment(environment.id)).toBe(200);

      expect((await lease(old.id)).status).toBe("expired");
      await server.does({ finish: { companyId, issueId, failureReason: "issue_terminal_done" }, settle: true, sweep: true });
      expect(ended()).toEqual([expect.objectContaining({ level: 30, reason, companyId, leaseId: old.id, runId: old.heartbeatRunId, workspaceId, since: hold.since, priorState: "gone" })]);
      expect(said().filter(line => line.state === "gone" || Number(line.level) >= 50), "only the hold's beginning rang").toEqual([expect.objectContaining({ code: "remote_workspace_saved_copy_unavailable", state: "gone", leaseId: old.id })]);
    } finally { server.stop(); await manager.stopAll(); }
  }, 120_000);
});
