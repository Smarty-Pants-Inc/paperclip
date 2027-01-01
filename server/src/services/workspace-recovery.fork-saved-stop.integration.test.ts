import { randomUUID } from "node:crypto";
import { copyFile, mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { agents, authUsers, companyMemberships, createDb, environmentLeases, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
  nativeRunResults, workspaceOperations } from "@paperclipai/db";
import { waitForReal } from "../__tests__/helpers/deferred-execution-receipt-harness.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { getStorageService } from "../storage/index.js";
import { acceptedRemoteExport, action, connectionString, db, run, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { registerWorkspaceRecoveryWork } from "./workspace-recovery-work.js";
import { ENVIRONMENT_CLEANUP_RETRY_MS } from "./environment-cleanup-state.js";
import { classifyEnvironmentCapabilities, environmentRuntimeService } from "./environment-runtime.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { heartbeatService } from "./heartbeat.js";
import { issueRecoveryActionService } from "./issue-recovery-actions.js";
import { restoreRemoteWorkspaceArchive } from "./remote-workspace-snapshot-archive.js";
import { getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } from "./remote-workspace-snapshot-storage.js";
import { prepareHistoricalSandboxStopVerification, settleStopOnlyCleanup } from "./sandbox-stop-and-retain.js";
import { recoveryService } from "./recovery/service.js";
import { adoptSystemRecovery } from "./system-recovery.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { taskInterruptionPresentation } from "./task-interruption-presentation.js";
import { requestTaskRetry } from "./task-retry.js";
import { reconcileRetainedWorkspaces, recoverRetainedWorkspace } from "./workspace-recovery.js";
import { verifiedWorkspaceRepairReceipt, workspaceRecoveryDisplay } from "./workspace-recovery-receipt.js";

const targets = new Map<string, AdapterSandboxExecutionTarget>();
/** Runs something around the real booking, at the moment the recovery reaches it. */
const booking = vi.hoisted(() => ({ around: null as null | ((book: (connection: typeof db) => Promise<unknown>) => Promise<unknown>) }));
vi.mock("./workspace-recovery-saved-stop.js", async importOriginal => {
  const real = await importOriginal<typeof import("./workspace-recovery-saved-stop.js")>();
  return { ...real, bookSavedStop: (...[connection, ...rest]: Parameters<typeof real.bookSavedStop>) =>
    booking.around ? booking.around(other => real.bookSavedStop(other, ...rest)) : real.bookSavedStop(connection, ...rest) };
});

describe("a saved remote workspace waiting only for its stop", () => {
  useWorkspaceRecoveryFixture(targets);
  afterEach(() => { vi.useRealTimers(); booking.around = null; });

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

  it("settles the save although the task's next start waits, when the stop answers only later", async () => {
    const f = await scene();
    const [waiting] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: (await run(f.runId)).agentId,
      status: "queued", contextSnapshot: { issueId: f.issueId } }).returning();
    await f.start();
    expect(await f.state()).toMatchObject({ state: "awaiting_evidence", failure: { code: "effect_unresolved" } });
    // The files are saved, but the turn's result isn't handed back yet: the hold still keeps the start.
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ runId: f.runId });
    vi.setSystemTime(f.now + 17_000);
    // The confirmed stop looks through the queue. The start stays behind the hold and says why.
    await f.confirm();
    expect(await run(waiting!.id)).toMatchObject({ startedAt: null, resultJson: { executionWait: { recoveryActionId: f.actionId } },
      error: expect.stringContaining("Waiting for confirmation that the computer stopped") });
    await f.pass();
    expect(await f.state()).toMatchObject({ state: "complete", attempts: 1, retriesUsed: 0 });
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
    expect(f.downloads).toHaveLength(1);
  }, 30_000);

  it.each(["is booked", "is never booked, because another pass resolved the hold"])("keeps the task's next start back after the save, until its stop %s", async then => {
    const f = await scene();
    const [waiting] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: (await run(f.runId)).agentId,
      status: "queued", nativeIssueId: f.issueId, contextSnapshot: { issueId: f.issueId } }).returning();
    await db.update(issues).set({ status: "in_progress", executionRunId: waiting!.id, executionLockedAt: new Date() }).where(eq(issues.id, f.issueId));
    f.runtime.retryPendingSandboxTeardown.mockResolvedValue({ providerLeaseId: f.providerLeaseId, state: "stopped" });
    // The save is committed and the booking, a transaction of its own, is about to begin. Once it has, it holds the task, and a
    // start that is looked at meanwhile is only asked again a moment later.
    let release!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    booking.around = async book => { await released; return book(db); };
    try {
      const saving = f.start();
      await waitForReal(async () => expect((await run(f.runId)).runnerProfileJson).toMatchObject({ remoteWorkspace: { state: "saved" } }), { timeout: 15_000 });
      expect(await f.state()).toMatchObject({ state: "running" });
      expect((await f.state()).savedStop).toBeUndefined();
      expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ runId: f.runId });
      await heartbeatService(db, { environmentRuntime: f.makeRuntime(db) }).resumeQueuedRuns();
      expect(await run(waiting!.id)).toMatchObject({ startedAt: null, resultJson: { executionWait: { recoveryActionId: f.actionId } } });
      const booked = then === "is booked";
      if (!booked) expect(await issueRecoveryActionService(db).resolveActiveForIssue({ companyId: f.companyId, sourceIssueId: f.issueId, actionId: f.actionId,
        status: "resolved", outcome: "restored", resolutionNote: "new_source_execution_path" })).not.toBeNull();
      release();
      await saving;
      if (!booked) {
        // No rescue takes up a resolved hold any more, so nobody would ever let the start go. The files are saved all the same.
        expect(await f.saves()).toHaveLength(1);
        expect(await f.state()).toMatchObject({ state: "running" });
        expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
        return;
      }
    } finally { release(); }
    expect(await f.state()).toMatchObject({ state: "complete", attempts: 1, retriesUsed: 0 });
    // No writer was in the way and no card is left. The result itself isn't applied: a newer start overtakes it (newerResultAttempt).
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
  }, 40_000);

  /** As before the rescue takes the hold over: it is the board's, and the task's next start waits. */
  async function notTakenOver(f: Awaited<ReturnType<typeof scene>>) {
    await db.update(issueRecoveryActions).set({ cause: "native_workspace_sync_out_unrecoverable", ownerType: "board", evidence: { runId: f.runId } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    await db.update(nativeRunFinalizations).set({ failureCode: "native_workspace_sync_out_unrecoverable" }).where(eq(nativeRunFinalizations.runId, f.runId));
    const [waiting] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: (await run(f.runId)).agentId,
      status: "queued", nativeIssueId: f.issueId, contextSnapshot: { issueId: f.issueId } }).returning();
    return waiting!;
  }
  /** The stop is confirmed, and the rescue makes its second copy. */
  async function rescued(f: Awaited<ReturnType<typeof scene>>) {
    vi.setSystemTime(f.now + 17_000);
    await f.confirm();
    await f.pass();
    expect(await f.state()).toMatchObject({ state: "complete" });
    expect(await f.saves()).toHaveLength(2);
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
  }

  it("keeps a hold for the rescue that hasn't taken it over yet when another pass comes first", async () => {
    const f = await scene(false), waiting = await notTakenOver(f);
    await recoveryService(db, { enqueueWakeup: vi.fn() as never }).reconcileActiveRecoveryActions({ companyId: f.companyId });
    expect(await action(f.actionId)).toMatchObject({ status: "active" });
    await adoptSystemRecovery(db, f);
    await f.start();
    await rescued(f);
    expect((await run(waiting.id)).startedAt).toBeNull();
  }, 40_000);

  // None of these says that the files may be lost. The change itself stands.
  it.each(["moves the task back to To do", "saves a plan", "asks the agent in a comment to go on", "hands it to another agent", "takes it over"])("does not lose the way out of the rescue when a person %s before its second copy", async what => {
    const f = await scene(false), blocked = what.startsWith("moves"), other = randomUUID(), person = randomUUID();
    await db.insert(authUsers).values({ id: person, name: "Member", email: `${person}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId: f.companyId, principalType: "user", principalId: person, status: "active", membershipRole: "member" });
    // Nobody begins a turn here: the sandbox is a stand-in.
    await db.insert(agents).values({ id: other, companyId: f.companyId, name: "Other", role: "engineer", status: "paused", adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    await db.update(agents).set({ status: "paused" }).where(eq(agents.companyId, f.companyId));
    await db.update(issues).set({ status: blocked ? "blocked" : "in_progress" }).where(eq(issues.id, f.issueId));
    await f.start();
    expect(await f.state()).toMatchObject({ state: "awaiting_evidence", savedStop: { proof: "needs_recapture" } });
    const app = express().use(express.json(), (req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", userId: "local-board", companyIds: [f.companyId], isInstanceAdmin: true } as never;
      next();
    }).use("/api", issueRoutes(db, getStorageService())).use(errorHandler);
    const answer = blocked ? await request(app).patch(`/api/issues/${f.issueId}`).send({ status: "todo" })
      : what.startsWith("saves") ? await request(app).put(`/api/issues/${f.issueId}/documents/plan`).send({ title: "Plan", format: "markdown", body: "First the rest." })
      : what.startsWith("hands") ? await request(app).patch(`/api/issues/${f.issueId}`).send({ assigneeAgentId: other, status: "todo" })
      : what.startsWith("takes") ? await request(app).patch(`/api/issues/${f.issueId}`).send({ assigneeAgentId: null, assigneeUserId: person, status: "todo" })
      : await request(app).post(`/api/issues/${f.issueId}/comments`).send({ body: "Please go on.", resume: true });
    expect([200, 201], JSON.stringify(answer.body)).toContain(answer.status);
    // Once the rescue is over nobody would close the hold for a person. Another agent's start waits for the files like any other.
    if (what.startsWith("takes")) {
      expect(await action(f.actionId)).toMatchObject({ status: "cancelled" });
      expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
      return;
    }
    expect(await action(f.actionId)).toMatchObject({ status: "active", ownerType: "system" });
    if (blocked || what.startsWith("hands")) expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "todo" });
    await rescued(f);
  }, 40_000);

  it("leaves a hold to the rescue that took it over while another pass was deciding about it", async () => {
    const f = await scene(false), waiting = await notTakenOver(f);
    const holder = createDb(connectionString);
    let release!: () => void, held!: () => void;
    const locked = new Promise<void>(resolve => { held = resolve; });
    const holding = holder.transaction(async tx => {
      await tx.execute(sql`lock table issue_approvals in access exclusive mode`);
      held();
      await new Promise<void>(resolve => { release = resolve; });
    });
    try {
      await locked;
      const deciding = recoveryService(db, { enqueueWakeup: vi.fn() as never }).reconcileActiveRecoveryActions({ companyId: f.companyId });
      // It has read the hold, and waits while it asks what else the task has.
      await waitForReal(async () => expect(await db.execute(sql`select 1 from pg_locks where relation = 'issue_approvals'::regclass and not granted`)).toHaveLength(1), { timeout: 10_000 });
      await adoptSystemRecovery(db, f);
      release();
      await holding;
      await deciding;
    } finally {
      release();
      await holding;
      await holder.$client.end();
    }
    expect(await action(f.actionId)).toMatchObject({ status: "active", ownerType: "system" });
    // The rescue goes on to its end: a second copy after the confirmed stop, and only then the start.
    await f.start();
    expect(await f.state()).toMatchObject({ state: "awaiting_evidence", savedStop: { proof: "needs_recapture" } });
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ runId: f.runId });
    await rescued(f);
    expect((await run(waiting.id)).startedAt).toBeNull();
  }, 40_000);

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

  it("offers Retry after the saved stop passes to the board despite a sibling's pending restore check", async () => {
    const f = await scene();
    // A failed opening, not an accepted result. The restore hold is resolved without replay;
    // the separate crash hold still checks whether the files are ready.
    const crash = "native_provider_process_crashed";
    const restore = { workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: f.source.resultJson!.workspaceRestoreRecovery };
    const [issue] = await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId)).returning();
    await db.update(nativeRunFinalizations).set({ resultId: null, failureCode: crash }).where(eq(nativeRunFinalizations.runId, f.runId));
    await db.delete(nativeRunResults).where(eq(nativeRunResults.runId, f.runId));
    await db.update(heartbeatRuns).set({ errorCode: crash, resultJson: restore }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(issueRecoveryActions).set({ cause: "native_continuation_requires_reconciliation", status: "resolved", outcome: "blocked",
      evidence: { ...(await action(f.actionId)).evidence, ...restore, continuationDelivery: "invalidated",
        automaticRecovery: { policy: "preserve_without_replay_v1", runId: f.runId, replay: "blocked", actionOutcome: "unknown" } },
    }).where(eq(issueRecoveryActions.id, f.actionId));
    f.runtime.retryPendingSandboxTeardown.mockResolvedValue({ providerLeaseId: f.providerLeaseId, state: "unknown" });
    await f.start();
    const waiting = await f.state();
    expect(waiting).toMatchObject({ state: "awaiting_evidence", savedStop: { proof: "lineage_ended" } });
    const deadline = waiting.deadlineAt!;
    await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      ownerType: "system", cause: crash, fingerprint: randomUUID(), nextAction: "Check the saved files",
      evidence: { runId: f.runId, freshContinuationCheck: { kind: "exact_recovery_pending",
        reason: "workspace_recovery_owns_restore", nextCheckAt: deadline + 60_000 } } });
    const presentation = () => taskInterruptionPresentation(db, issue!);
    vi.setSystemTime(deadline - 1);
    expect(await presentation()).toMatchObject({ canRetry: false });
    vi.setSystemTime(deadline);
    await f.pass();
    expect((await action(f.actionId)).ownerType).toBe("board");
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toMatchObject({ runId: f.runId, canRetry: true,
      workspaceRepairRequired: true, workspaceRecovery: { status: "blocked", canRetry: true,
        message: expect.stringContaining("Press Retry to check again.") } });
    expect(await presentation()).toMatchObject({ observedRunId: f.runId, state: "failed", nextRetryAt: null, canRetry: true });

    const { resultJson } = await run(f.runId);
    await db.update(heartbeatRuns).set({ resultJson: { ...resultJson, personStop: { requestedAt: new Date().toISOString() } } })
      .where(eq(heartbeatRuns.id, f.runId));
    expect(await presentation()).toMatchObject({ observedRunPersonStopped: true, canRetry: false });
    await db.update(heartbeatRuns).set({ resultJson }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, f.source.agentId));
    expect(await presentation()).toMatchObject({ state: "waiting_for_user", userAction: "resume", canRetry: false });
    await db.update(agents).set({ status: "idle" }).where(eq(agents.id, f.source.agentId));
    const retry = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: "board",
      actorSource: "local_implicit", observedRunId: f.runId, idempotencyKey: randomUUID() });
    expect(retry).toMatchObject({ accepted: true, requestId: expect.any(String), observedRunId: f.runId });
    expect(await f.state()).toMatchObject({ state: "scheduled", intentId: retry.requestId,
      preservationOperationIds: waiting.preservationOperationIds });
    expect(await presentation()).toMatchObject({ canRetry: false });
    expect((await f.leaseRow()).status).toBe("pending_cleanup");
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

  // The sweeps of ended runs lock the task and then its run. The booking has to come in the same order, or PostgreSQL
  // ends one of the two. Whose deadlock detector wakes first is chance in real work: here each side has its turn.
  it.each(["booking", "sweep"] as const)("books the stop beside a sweep that holds the task and asks for the run, the %s's detector first", async first => {
    const f = await scene();
    const patience = (side: typeof first) => sql.raw(`set local deadlock_timeout = '${side === first ? "1s" : "30s"}'`);
    let sweep!: Promise<unknown>, booked: unknown;
    booking.around = async book => {
      let holdsTask!: () => void;
      const held = new Promise<void>(resolve => { holdsTask = resolve; });
      sweep = db.transaction(async tx => {
        await tx.execute(patience("sweep"));
        await tx.select({ id: issues.id }).from(issues).where(eq(issues.id, f.issueId)).for("update");
        const [self] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        holdsTask();
        await waitForReal(async () => expect(await db.execute(
          sql`select pid from pg_stat_activity where ${self!.pid} = any(pg_blocking_pids(pid))`)).toHaveLength(1), { timeout: 20_000 });
        return tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)).for("update");
      }).catch((error: unknown) => error);
      await held;
      const patient = { transaction: (write: (tx: typeof db) => Promise<unknown>) => db.transaction(async tx => {
        await tx.execute(patience("booking"));
        return write(tx as unknown as typeof db);
      }) } as unknown as typeof db;
      return booked = await book(patient).catch((error: unknown) => { booked = error; throw error; });
    };
    await f.start();
    expect.soft(await sweep).toEqual([{ id: f.runId }]);
    expect.soft(booked).toMatchObject({ next: { state: "awaiting_evidence" } });
    expect(await f.state()).toMatchObject({ state: "awaiting_evidence", attempts: 1, retriesUsed: 0 });
    vi.setSystemTime(f.now + 17_000);
    await f.confirm();
    await f.pass();
    expect(await f.state()).toMatchObject({ state: "complete", attempts: 1, retriesUsed: 0 });
    expect(f.downloads).toHaveLength(1);
  }, 60_000);
});
