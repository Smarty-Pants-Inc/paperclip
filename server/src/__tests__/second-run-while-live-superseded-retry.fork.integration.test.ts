// A comment after saved-work recovery reaches the workspace gate while the
// original native writer is still running. A waiter is not a replacement.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { waitForReal } from "./helpers/deferred-execution-receipt-harness.js";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { nativeRunnerCheckpointWriter } from "../services/native-runtime/native-runner-checkpoint.js";
import { PROCESS_START_REQUESTED } from "../services/native-process-start-events.js";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, agentWakeupRequests, companies, createDb, environmentLeases, environments, executionWorkspaces,
  heartbeatRunEvents, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { issueRoutes } from "../routes/issues.js";
import { heartbeatService } from "../services/heartbeat.js";
import { claimNativeRestartRecoveries } from "../services/native-runtime/native-restart-recovery.js";

const AUTHORITY_SCHEMA = "paperclip.remote-workspace.v1";
const SYNC_SCHEMA = "paperclip.native-workspace-sync/v3";

describe("a second run waiting on a busy saved-work workspace while the first native run is live", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const app = express();
  let root: string;
  beforeAll(async () => {
    root = await mkdtemp(join(tmpdir(), "retry-source-"));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "83".repeat(32));
    temporary = await startEmbeddedPostgresTestDatabase("second-run-live-");
    db = createDb(temporary.connectionString);
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "local_implicit", userId: "local-board" }; next(); });
    app.use("/api", issueRoutes(db, {} as Parameters<typeof issueRoutes>[1]));
    app.use(errorHandler);
  }, 60_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
    if (root) await rm(root, { recursive: true, force: true });
    vi.unstubAllEnvs();
  });

  it.each(["parked", "legacy", "native", "turn.started", PROCESS_START_REQUESTED, "provider work", "unproven", "unrelated retry",
    "legacy success", "transient refused", "transient started", "transient cancelled", "reservation", "checkpoint", "other agent",
    "parked after process start", "waiter after process start", "chain parked once", "chain parked twice", "chain refused",
    "chain unrelated", "chain with process start"])("checks the later attempt before refusing the original retry: %s", async variant => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const environmentId = randomUUID(), workspaceId = randomUUID();
    const firstRunId = randomUUID(), endedWriterId = randomUUID();
    const firstLeaseId = randomUUID(), writerLeaseId = randomUUID();
    const now = new Date();
    const startedAt = new Date(now.getTime() - 60_000);
    const finishedAt = new Date(now.getTime() - 30_000);
    const remoteCwd = `/workspace/paperclip-workspace/.paperclip-workspaces/${workspaceId}-1-${firstLeaseId}`;
    const writerCwd = `/workspace/paperclip-workspace/.paperclip-workspaces/${workspaceId}-9-${writerLeaseId}`;

    await db.insert(companies).values({ id: companyId, name: "Busy saved work", issuePrefix: `BS${companyId.slice(0, 6)}`,
      defaultResponsibleUserId: "local-board", requireBoardApprovalForNewAgents: false });
    await db.insert(environments).values({ id: environmentId, name: `Sandbox ${environmentId}`, driver: "sandbox", status: "active",
      config: { provider: "fake" } });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", lifecycleState: "ready",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex", model: "test-model", cwd: process.cwd() },
      defaultEnvironmentId: environmentId, runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } }, permissions: {} });
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the report", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId: "local-board",
      // The execution lock is free (as after a person moved status); the first
      // native run is still live in the executor.
      executionRunId: null, checkoutRunId: null });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId,
      mode: "shared_workspace", strategyType: "project_primary", name: "Shared task workspace", status: "active",
      providerType: "cloud_sandbox", metadata: {
        remoteWorkspace: { schema: AUTHORITY_SCHEMA, epoch: 9, snapshotId: randomUUID(), source: { kind: "empty" },
          location: { environmentId, leaseId: writerLeaseId, providerLeaseId: `bx_${writerLeaseId.slice(0, 8)}`, remoteCwd: writerCwd },
          writerRunId: endedWriterId, dirty: true },
      } });
    await db.update(issues).set({ executionWorkspaceId: workspaceId, executionWorkspacePreference: "reuse_existing",
      executionWorkspaceSettings: { mode: "shared_workspace" } }).where(eq(issues.id, issueId));

    // The ended writer whose saved work is still recovering holds the workspace.
    await db.insert(heartbeatRuns).values({ id: endedWriterId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "failed", runtimeMode: "native", invocationSource: "assignment", errorCode: "adapter_failed",
      contextSnapshot: { issueId }, createdAt: new Date(finishedAt.getTime() - 60_000), startedAt: new Date(finishedAt.getTime() - 50_000),
      finishedAt, runnerProfileJson: { remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", state: "prepared",
        workspaceId, leaseId: writerLeaseId, providerLeaseId: `bx_${writerLeaseId.slice(0, 8)}`, remoteCwd: writerCwd, epoch: 9,
        snapshotId: randomUUID() } } });
    await db.insert(environmentLeases).values({ id: writerLeaseId, companyId, issueId, environmentId,
      heartbeatRunId: endedWriterId, executionWorkspaceId: workspaceId, provider: "fake",
      providerLeaseId: `bx_${writerLeaseId.slice(0, 8)}`, status: "active", leasePolicy: "reuse_by_environment",
      metadata: { driver: "sandbox", remoteCwd: writerCwd } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: endedWriterId, phase: "terminal_failure",
      failureCode: "native_continuation_requires_reconciliation", recoveryState: "blocked", attempt: 1 });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "system", cause: "native_continuation_requires_reconciliation",
      fingerprint: `native-workspace:${endedWriterId}`, nextAction: "Recovering saved work…", updatedAt: now,
      evidence: { runId: endedWriterId, workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [writerLeaseId] },
        systemRecovery: { sourceRunId: endedWriterId, state: "running", phase: "saving_files", attempts: 1 },
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: endedWriterId, status: "queued",
          stage: "saving_files", attempt: 1, attemptLimit: 6, retryable: true, requestIds: [] } } });

    // The first native run: live in the executor, owning the task and its remote workspace.
    const sessionId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: firstRunId, companyId, agentId, issueId, nativeIssueId: issueId,
      nativeSessionId: sessionId, status: "running", runtimeMode: "native", nativePhase: "observed",
      invocationSource: "assignment", contextSnapshot: { taskId: issueId }, createdAt: startedAt, startedAt,
      runnerProfileJson: { sessionCheckpoint: { sessionId: "driver-session", providerSessionId: "provider-session",
        identity: { runId: firstRunId, companyId, issueId, agentId, sessionId } }, nativeWorkspaceSync: { schema: SYNC_SCHEMA, state: "prepared", descriptorSha256: "a".repeat(64),
        baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId, leaseId: firstLeaseId,
        providerLeaseId: `bx_${firstLeaseId.slice(0, 8)}`, remoteCwd, resourceDisposition: "destroy" } } });
    await db.insert(environmentLeases).values({ id: firstLeaseId, companyId, issueId, environmentId,
      heartbeatRunId: firstRunId, executionWorkspaceId: workspaceId, provider: "fake",
      providerLeaseId: `bx_${firstLeaseId.slice(0, 8)}`, status: "active", leasePolicy: "reuse_by_environment",
      metadata: { driver: "sandbox", remoteCwd } });
    const owner = { bootId: randomUUID(), generation: 1, leaseOwner: randomUUID() };
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: firstRunId, phase: "observed",
      controllerBootId: owner.bootId, attempt: 1, controllerGeneration: 1, leaseOwner: owner.leaseOwner,
      leaseExpiresAt: new Date(now.getTime() + 60_000) });
    const authority = new DurablePrpControlPlane({ stateDirectory: join(root, firstRunId),
      identity: { runId: firstRunId, normalizedSessionId: sessionId, runnerInstanceId: randomUUID(),
        environmentLeaseId: firstLeaseId, turnId: randomUUID(), itemId: randomUUID() },
      expectedRunnerVersion: "scheduled-resume-fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    authority.setCheckpointPersistence(nativeRunnerCheckpointWriter(db, {
      companyId, issueId, runId: firstRunId, authorityRunId: firstRunId, ...owner,
    }));
    try { await authority.flushCheckpoint(); } finally { await authority.stop(); }

    // A person's comment wakes the task through the real route while the first
    // run is live and the workspace still has the ended writer's saved-work hold.
    const commented = await request(app).post(`/api/issues/${issueId}/comments`).send({ body: "Please continue with the report." });
    expect(commented.status).toBe(201);
    const heartbeat = heartbeatService(db);
    await heartbeat.drainActiveRunExecutions();
    // While the saved-work hold is active, the person's wake is saved, not run.
    await waitForReal(async () => expect(await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, companyId)))
      .toMatchObject([{ status: "deferred_issue_execution", reason: "issue_commented", runId: null }]), { timeout: 5_000 });

    // Saved-work recovery settles its hold ("Saved work recovered.") while
    // the first run is still live; the saved wake is then resumed.
    const [firstWhileRecovered] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, firstRunId));
    expect(firstWhileRecovered?.status).toBe("running");
    const [holdBefore] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    const { automaticRecovery: _replay, ...holdEvidence } = holdBefore!.evidence;
    await db.update(issueRecoveryActions).set({ status: "resolved", outcome: "restored", resolvedAt: new Date(), updatedAt: new Date(),
      nextAction: "Saved work recovered.", resolutionNote: "workspace_recovered_by_sibling_action",
      evidence: { ...holdEvidence, workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: endedWriterId,
        status: "recovered", stage: "saving_receipts", attempt: 1, attemptLimit: 6, retryable: false, requestIds: [] } } })
      .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
    // Once the saved-work hold is settled, the next wake arrives while the
    // first run is still live and the ended writer still holds its workspace.
    const commentedAgain = await request(app).post(`/api/issues/${issueId}/comments`).send({ body: "Now continue with the report." });
    expect(commentedAgain.status).toBe(201);
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();

    const readRuns = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId));
    await waitForReal(async () => expect((await readRuns()).some(r => r.status === "scheduled_retry")).toBe(true), { timeout: 8_000 });
    const runs = await readRuns();
    const waiting = runs.find(run => run.status === "scheduled_retry")!;
    const waiter = runs.find(run => run.errorCode === "workspace_busy")!;
    expect(waiter).toMatchObject({ status: "cancelled", resultJson: { workspaceBusy: { holderRunId: firstRunId },
      executionRecovery: { kind: "workspace_wait", providerWorkStarted: false } } });
    expect(waiting).toMatchObject({ scheduledRetryReason: "workspace_busy", retryOfRunId: waiter.id, startedAt: null });
    expect(runs.find(run => run.id === firstRunId)?.status).toBe("running");

    // The first run then fails retryably, with a same-run exact checkpoint resume due.
    const failedAt = new Date();
    await db.update(heartbeatRuns).set({ status: "failed", finishedAt: failedAt, errorCode: "native_session_interrupted",
      error: "native_finalization_missing: session returned no semantic result", nativePhase: "retryable_failure" })
      .where(eq(heartbeatRuns.id, firstRunId));
    await db.update(nativeRunFinalizations).set({ phase: "retryable_failure", attempt: 1, nextAttemptAt: new Date(failedAt.getTime() - 60_000),
      recoveryState: "resuming_session", leaseOwner: null, leaseExpiresAt: null, failureCode: "native_session_interrupted",
      failureDetail: { message: "native_finalization_missing: session returned no semantic result",
        originalFailureCode: "native_session_interrupted", recoverable: true, recoveryMode: "exact_checkpoint_resume",
        providerSessionEstablished: true, providerEventsExist: false, checkpointExists: true } })
      .where(eq(nativeRunFinalizations.runId, firstRunId));
    const claim = () => claimNativeRestartRecoveries({ db, restartKind: "hard", runIds: [firstRunId] });
    const task = async () => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
    if (variant.startsWith("chain ")) {
      // The workspace retry and up to two transient successors are each
      // refused before dispatch. Check either transient while it still owns the lock.
      const chain = [waiting.id, randomUUID(), randomUUID()];
      const parked = variant !== "chain refused";
      const length = variant === "chain parked once" ? 2 : 3;
      for (let index = 0; index < length; index++) {
        const id = chain[index]!;
        const parent = index === 2 && variant === "chain unrelated" ? endedWriterId : chain[index - 1];
        if (index) await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, status: "scheduled_retry",
          retryOfRunId: parent, scheduledRetryReason: "transient_failure", scheduledRetryAttempt: index,
          invocationSource: "automation", contextSnapshot: { issueId, wakeReason: "transient_failure_retry" } });
        if (!parked || index < length - 1) await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(),
          errorCode: "execution_reconciliation_required" }).where(eq(heartbeatRuns.id, id));
      }
      const owner = parked ? chain[length - 1]! : null;
      await db.update(issues).set({ executionRunId: owner }).where(eq(issues.id, issueId));
      if (variant === "chain with process start") await db.insert(heartbeatRunEvents).values({ companyId, agentId,
        runId: chain[1]!, seq: 99, eventType: PROCESS_START_REQUESTED });
      if (variant.startsWith("chain parked")) {
        expect(await claim()).toMatchObject([{ kind: "blocked", reason: "issue_execution_lock_changed" }]);
        expect((await task()).executionRunId).toBe(owner);
        await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: new Date(), errorCode: "execution_reconciliation_required" })
          .where(eq(heartbeatRuns.id, owner!));
        await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, issueId));
      }
    } else if (variant.endsWith("after process start")) {
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: variant.startsWith("parked") ? waiting.id : waiter.id,
        seq: 99, eventType: PROCESS_START_REQUESTED });
    } else if (variant === "unrelated retry") {
      await db.update(heartbeatRuns).set({ retryOfRunId: endedWriterId }).where(eq(heartbeatRuns.id, waiting.id));
    } else {
      if (variant === "parked") {
        // A scheduled waiter still owns its lock. Don't take it or terminalize the writer.
        expect(await claim()).toMatchObject([{ kind: "blocked", reason: "issue_execution_lock_changed" }]);
        expect((await task()).executionRunId).toBe(waiting.id);
        expect((await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, firstRunId)))[0])
          .toMatchObject({ phase: "retryable_failure", attempt: 1 });
      }
      // Match a later dispatch refusal and release, when the retry can reclaim the free lock.
      await db.update(heartbeatRuns).set({ status: "cancelled", finishedAt: failedAt, errorCode: "execution_reconciliation_required" })
        .where(eq(heartbeatRuns.id, waiting.id));
      await db.update(issues).set({ executionRunId: null, executionLockedAt: null }).where(eq(issues.id, issueId));
      if (variant === "legacy success") {
        await db.update(heartbeatRuns).set({ status: "succeeded", errorCode: null, resultJson: null }).where(eq(heartbeatRuns.id, waiter.id));
      } else if (variant !== "parked" && variant !== "legacy") {
        // The same gate after native selection rather than before it.
        await db.update(heartbeatRuns).set({ runtimeMode: "native", nativeIssueId: issueId, runtimeModeResolvedAt: waiter.startedAt,
          ...(variant === "unproven" ? { resultJson: sql`${heartbeatRuns.resultJson} - 'executionRecovery'` }
            : variant === "provider work" ? { resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{executionRecovery,providerWorkStarted}', 'true')` } : {})
        }).where(eq(heartbeatRuns.id, waiter.id));
        if (variant.startsWith("transient")) await db.insert(heartbeatRuns).values({ companyId, agentId, issueId,
          status: "cancelled", retryOfRunId: waiting.id, invocationSource: "automation", scheduledRetryReason: "transient_failure",
          contextSnapshot: { issueId, wakeReason: "transient_failure_retry" }, finishedAt: failedAt,
          startedAt: variant === "transient started" ? failedAt : null,
          errorCode: variant === "transient cancelled" ? "cancelled" : "execution_reconciliation_required" });
        if (variant === "other agent") {
          const [other] = await db.insert(agents).values({ companyId, name: "Other", adapterType: "paperclip_runner" }).returning();
          await db.update(heartbeatRuns).set({ agentId: other!.id }).where(eq(heartbeatRuns.id, waiter.id));
        }
        if (variant === "checkpoint") await db.update(heartbeatRuns).set({ runnerProfileJson: { sessionCheckpoint: { activeTurnId: randomUUID() } } })
          .where(eq(heartbeatRuns.id, waiter.id));
        if (variant === "reservation") await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || '{"firstTurnDispatchCommitted": true}'::jsonb` })
          .where(eq(heartbeatRuns.id, waiter.id));
        if (variant === "turn.started" || variant === PROCESS_START_REQUESTED) await db.insert(heartbeatRunEvents).values({
          companyId, agentId, runId: waiter.id, seq: 99, eventType: variant,
        });
      }
    }
    if (!["parked", "native", "legacy", "transient refused", "chain parked once", "chain parked twice", "chain refused"].includes(variant)) {
      expect(await claim()).toMatchObject([{ kind: "blocked", reason: "native_retry_source_superseded" }]);
      return;
    }
    expect(await claim()).toMatchObject([{ kind: "reattach_remote_runner", runId: firstRunId }]);
    expect((await task()).executionRunId).toBe(firstRunId);
    expect((await claim()).some(d => d.kind === "reattach_remote_runner")).toBe(false);
    expect(await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, firstRunId),
      eq(heartbeatRunEvents.eventType, "native.recovery.execution_reclaimed")))).toHaveLength(1);
    expect((await readRuns()).filter(r => r.status === "running").map(r => r.id)).toEqual([firstRunId]);
  }, 120_000);
});
