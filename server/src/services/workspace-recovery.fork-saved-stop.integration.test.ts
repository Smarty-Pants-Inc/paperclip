import { randomUUID } from "node:crypto";
import { copyFile, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { createDb, environmentLeases, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { waitForReal } from "../__tests__/helpers/deferred-execution-receipt-harness.js";
import { getStorageService } from "../storage/index.js";
import { acceptedRemoteExport, action, connectionString, db, run, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { registerWorkspaceRecoveryWork } from "./workspace-recovery-work.js";
import { ENVIRONMENT_CLEANUP_RETRY_MS } from "./environment-cleanup-state.js";
import { classifyEnvironmentCapabilities, environmentRuntimeService } from "./environment-runtime.js";
import { heartbeatService } from "./heartbeat.js";
import { restoreRemoteWorkspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } from "./remote-workspace-snapshot-storage.js";
import { prepareHistoricalSandboxStopVerification, settleStopOnlyCleanup } from "./sandbox-stop-and-retain.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { reconcileRetainedWorkspaces, recoverRetainedWorkspace } from "./workspace-recovery.js";
import { verifiedWorkspaceRepairReceipt, workspaceRecoveryDisplay } from "./workspace-recovery-receipt.js";

const targets = new Map<string, AdapterSandboxExecutionTarget>();

describe("a saved remote workspace waiting only for its stop", () => {
  useWorkspaceRecoveryFixture(targets);
  afterEach(() => { vi.useRealTimers(); });

  async function scene(proveExit = true) {
    const f = await acceptedRemoteExport();
    const now = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now });
    if (proveExit) {
      // The provider's disk has an identity from a different boot. Run the real prover.
      const dir = join(f.remote, ".paperclip-runtime/paperclip-runner/sessions/old/runner");
      await mkdir(dir, { recursive: true });
      await writeFile(join(dir, "runner-process.identity"), `old\n123\n${new Date().toISOString()}\ninstance\nlinux:${randomUUID()}:1\n`);
      await writeFile(join(dir, "runner-state.json"), JSON.stringify({ runId: f.runId, runnerInstanceId: "instance" }));
    }
    const downloads: string[] = [];
    const runtime = (connection: typeof db) => environmentRuntimeService(connection, { drivers: [{
      driver: "sandbox", ...f.runtime, acquireRunLease: vi.fn(), releaseRunLease: vi.fn(),
      resolveCapabilities: async () => classifyEnvironmentCapabilities({ verifiedMethods: ["environmentSyncIn", "environmentSyncOut"] }),
      supportsSync: () => true, syncIn: async () => ({ operations: [] }),
      async syncOut({ operations }) {
        for (const op of operations) for (const file of op.files) {
          downloads.push(op.operationId);
          await copyFile(file.sourcePath, file.targetPath);
        }
        return { operations: [] };
      },
      execute: ({ command, args, cwd, env, stdin, timeoutMs }) =>
        targets.get(f.lease.id)!.runner!.execute({ command, args, cwd, env, stdin, timeoutMs }),
    }] });
    const lease = async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id)))[0]!;
    const state = async () => readSystemRecovery((await action(f.actionId)).evidence)!;
    const finalizer = async () => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId)))[0]!;
    const saves = () => db.select().from(workspaceOperations).where(and(eq(workspaceOperations.heartbeatRunId, f.runId),
      eq(workspaceOperations.phase, "remote_workspace_snapshot"), eq(workspaceOperations.status, "succeeded")));
    const pass = async (connection = db) => {
      await Promise.all(await reconcileRetainedWorkspaces(connection, runtime(connection), async () => {}, true) ?? []);
    };
    const stop = { providerLeaseId: f.providerLeaseId, state: "stopped" };
    f.runtime.retryPendingSandboxTeardown.mockImplementation(async () => {
      if (Date.now() < now + 17_000) throw new Error("Workspace export recovery did not confirm the retained sandbox stopped.");
      return stop;
    });
    const start = (connection = db) => recoverRetainedWorkspace({ ...f.input, db: connection, environmentRuntime: runtime(connection) });
    const confirm = async (connection = db, backoffMs = 0) => {
      expect((await lease()).status).toBe("pending_cleanup");
      await heartbeatService(connection, { environmentRuntime: runtime(connection) }).sweepPendingCleanupLeases({ backoffMs });
      expect((await lease()).status).toBe("released");
    };
    return { ...f, now, downloads, makeRuntime: runtime, leaseRow: lease, state, finalizer, saves, pass, start, confirm };
  }

  it("hands the result back on the receipt at 17 seconds, without another open, transfer or retry", async () => {
    const f = await scene();
    await f.start();
    const booked = await f.state();
    expect.soft(booked).toMatchObject({ state: "awaiting_evidence", attempts: 1, retriesUsed: 0 });
    expect(await f.saves()).toHaveLength(1);
    expect((await f.finalizer()).phase).toBe("terminal_failure");
    expect(await verifiedWorkspaceRepairReceipt(db, await run(f.runId))).toBeNull();
    // The worker has just looked and gone quiet. No direct recovery call after the receipt.
    vi.setSystemTime(f.now + 15_000);
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { errors.push(error); } });
    const worker = registerWorkspaceRecoveryWork(db, coordinator, f.makeRuntime(db), async () => {});
    try {
      await worker.ready;
      vi.setSystemTime(f.now + 17_000);
      await f.confirm();
      // Waiting for the worker's transaction must not advance the receipt clock as expect.poll does.
      await waitForReal(async () => expect((await f.finalizer()).phase).toBe("workspace_finalizing"), { timeout: 4_000 });
      expect(errors).toEqual([]);
    } finally { await coordinator.stop(); await worker.stop(); }
    expect(await f.state()).toMatchObject({ state: "complete", attempts: 1, retriesUsed: 0,
      attemptId: booked.attemptId, preservationOperationIds: booked.preservationOperationIds });
    expect(await verifiedWorkspaceRepairReceipt(db, await run(f.runId))).toBe(booked.preservationOperationIds[0]);
    expect(await f.finalizer()).toMatchObject({ phase: "workspace_finalizing", resultId: f.resultId, nextAttemptAt: new Date(f.now + 17_000) });
    expect(f.runtime.resumeRunLease).toHaveBeenCalledOnce();
    expect(await f.saves()).toHaveLength(1);
    expect(f.downloads).toHaveLength(1);
  }, 30_000);

  it("keeps the stop-only obligation but gives the task back to the board after five minutes", async () => {
    const f = await scene();
    f.runtime.retryPendingSandboxTeardown.mockResolvedValue({ providerLeaseId: f.providerLeaseId, state: "unknown" });
    await f.start();
    expect(f.runtime.retryPendingSandboxTeardown).toHaveBeenCalledOnce();
    const heartbeat = heartbeatService(db, { environmentRuntime: f.makeRuntime(db) });
    vi.setSystemTime(f.now + 4_000);
    await heartbeat.sweepPendingCleanupLeases({ backoffMs: ENVIRONMENT_CLEANUP_RETRY_MS });
    expect(f.runtime.retryPendingSandboxTeardown).toHaveBeenCalledTimes(2);
    vi.setSystemTime(f.now + 300_000);
    await f.pass();
    expect(await f.state()).toMatchObject({ state: "exhausted", attempts: 1, retriesUsed: 0, nextAttemptAt: null });
    const held = await action(f.actionId);
    expect(held.ownerType).toBe("board");
    expect(workspaceRecoveryDisplay(held.evidence, f.runId)).toMatchObject({ status: "blocked", message: expect.stringMatching(/stop.*Retry/i) });
    expect(await f.leaseRow()).toMatchObject({ status: "pending_cleanup", metadata: { sandboxStopAndRetain: { leaseId: f.lease.id } } });
    expect((await f.finalizer()).phase).toBe("terminal_failure");
    expect(f.downloads).toHaveLength(1);
  }, 30_000);

  it("uses a fresh capture after the stop if a writer could still change the files", async () => {
    const f = await scene(false);
    await f.start();
    expect(await f.saves()).toHaveLength(1);
    await writeFile(join(f.remote, "saved.txt"), "last write\n");
    vi.setSystemTime(f.now + 17_000);
    await f.confirm();
    // The repair-only open also has to stop. A second slow stop is not a third capture.
    f.runtime.retryPendingSandboxTeardown.mockRejectedValueOnce(new Error("still stopping"));
    await f.pass();
    expect(await f.saves()).toHaveLength(2);
    expect(await f.state()).toMatchObject({ state: "awaiting_evidence", attempts: 1, retriesUsed: 0 });
    expect((await f.finalizer()).phase).toBe("terminal_failure");
    vi.setSystemTime(f.now + 34_000);
    await f.confirm();
    await f.pass();
    expect(await f.saves()).toHaveLength(2);
    expect(new Set(f.downloads).size).toBe(2);
    expect(await f.state()).toMatchObject({ state: "complete", attempts: 1, retriesUsed: 0 });
    const source = await run(f.runId);
    expect(await verifiedWorkspaceRepairReceipt(db, source)).toBeTruthy();
    const { snapshotId } = source.runnerProfileJson!.remoteWorkspace as { snapshotId: string };
    const reference = (await getWorkspaceSnapshot(db, { ...f, snapshotId }))!;
    const archivePath = join(f.host, "saved.pcws"), targetDir = join(f.host, "read-back");
    await loadWorkspaceSnapshotArchive({ storage: getStorageService(), reference, targetPath: archivePath, bypassCache: true });
    await restoreRemoteWorkspaceArchive({ archivePath, targetDir, expectedManifestDigest: reference.manifestDigest });
    expect(await readFile(join(targetDir, "saved.txt"), "utf8")).toBe("last write\n");
  }, 30_000);

  it("does not accept a different stop request on the same lease", async () => {
    const f = await scene();
    await f.start();
    vi.setSystemTime(f.now + 17_000);
    await f.confirm();
    const other = await prepareHistoricalSandboxStopVerification(db, await f.leaseRow());
    await settleStopOnlyCleanup(db, other!, { attemptId: String(other!.metadata!.pendingCleanupAttemptId),
      receipt: { providerLeaseId: f.providerLeaseId, state: "stopped" } });
    vi.setSystemTime(f.now + 300_000);
    await f.pass();
    expect(await f.state()).toMatchObject({ state: "exhausted", retriesUsed: 0 });
    expect(await verifiedWorkspaceRepairReceipt(db, await run(f.runId))).toBeNull();
    expect((await f.finalizer()).phase).toBe("terminal_failure");
  }, 30_000);

  it("resumes the booked save from a new connection after the saving server is gone", async () => {
    const f = await scene();
    const savingServer = createDb(connectionString);
    let atDispatch: unknown;
    f.runtime.retryPendingSandboxTeardown.mockImplementationOnce(async () => {
      atDispatch = await f.state();
      throw new Error("stop response lost");
    });
    try { await f.start(savingServer); } finally { await savingServer.$client.end(); }
    const booked = await f.state();
    expect(atDispatch).toMatchObject({ state: "awaiting_evidence", attemptId: booked.attemptId,
      preservationOperationIds: [expect.any(String)] });
    const successor = createDb(connectionString);
    try {
      vi.setSystemTime(f.now + 17_000);
      await f.confirm(successor, ENVIRONMENT_CLEANUP_RETRY_MS);
      await f.pass(successor);
      expect(await f.state()).toMatchObject({ state: "complete", attemptId: booked.attemptId, retriesUsed: 0 });
      expect((await f.finalizer()).phase).toBe("workspace_finalizing");
      expect(f.downloads).toHaveLength(1);
      expect(f.runtime.resumeRunLease).toHaveBeenCalledOnce();
    } finally { await successor.$client.end(); }
  }, 30_000);
});
