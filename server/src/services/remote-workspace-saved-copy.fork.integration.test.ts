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
  executionWorkspaceSnapshots as snapshots, heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunnerCheckpoints,
  startEmbeddedPostgresTestDatabase, workspaceOperations } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type EnvironmentLease } from "@paperclipai/shared";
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
    expect(await reported("environment_saved_copy_hold", new Date(Date.parse(stop.confirmedAt) + 7 * DAY + 1))).toEqual({ listed: [run.leaseId], overdue: [run.leaseId] });
    expect((await reported("environment_saved_copy_hold", new Date(Date.parse(stop.confirmedAt) + 7 * DAY - 1))).overdue).toEqual([]);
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
    expect((await reported("environment_saved_copy_hold", new Date(Date.parse(stopped.confirmedAt) + 7 * DAY + 1)))).toEqual({ listed: [run.leaseId], overdue: [run.leaseId] });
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
});
