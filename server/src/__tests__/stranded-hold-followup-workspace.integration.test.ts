import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, executionWorkspaces, heartbeatRuns, issueRecoveryActions, issues, statusDecisions,
} from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { heartbeatService } from "../services/heartbeat.js";
import { recoveryService } from "../services/recovery/service.js";
import { deliverReconciledExecutions } from "../services/execution-recovery-resolution.js";
import { reserveRemoteWorkspace } from "../services/remote-workspaces.js";
import { REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE } from "../services/remote-workspace-writer-hold.js";
import { continueTasksAfterWorkspaceWriterReleased } from "../services/recovery/released-writer-escalation.js";
import { strandedHoldContinuesAutomatically } from "../services/recovery/stranded-hold-continuation.js";
import { RELEASED_WORKSPACE_WRITER_OUTCOME } from "../services/recovery/released-writer-escalation.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";

const describePostgres = recoveryPostgresSupport.supported ? describe : describe.skip;
if (!recoveryPostgresSupport.supported) console.warn(`Skipping stranded hold follow-up workspace tests: ${recoveryPostgresSupport.reason}`);

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * A stranded hold that reads as automatically continuable must be continued
 * once by the assigned-work sweep, as it is for a first run with a new
 * workspace. Real embedded PostgreSQL and the production recovery passes.
 */
describePostgres("stranded hold continuation of a follow-up that reuses a remote workspace", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("stranded-hold-followup-");
    db = createDb(temporary.connectionString);
  }, 240_000);

  afterEach(() => {
    vi.unstubAllEnvs();
  });

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  async function eventually(description: string, condition: () => boolean | Promise<boolean>, timeoutMs = 15_000) {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      if (await condition()) return;
      await new Promise<void>(resolve => setTimeout(resolve, 25));
    }
    throw new Error(`Timed out waiting for ${description}`);
  }

  async function seedCompany() {
    const companyId = randomUUID(), agentId = randomUUID(), userId = `owner-${companyId}`;
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: `${userId}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Stranded follow-up", defaultResponsibleUserId: userId,
      issuePrefix: `F${companyId.slice(0, 7)}` });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Builder", adapterType: "codex_local", status: "idle",
      adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    return { companyId, agentId, userId };
  }

  async function seedIssue(companyId: string, agentId: string, responsibleUserId?: string) {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Continue the task", status: "in_progress",
      assigneeAgentId: agentId, responsibleUserId, executionWorkspacePreference: "reuse_existing",
      issueNumber: parseInt(issueId.slice(0, 6), 16), identifier: `F${companyId.slice(0, 7)}-${issueId.slice(0, 8)}` });
    return issueId;
  }

  async function succeededRun(f: { companyId: string; agentId: string }, issueId: string, input: {
    finishedAt: Date; workspaceId?: string; location?: Record<string, unknown>; snapshotId?: string;
  }) {
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "succeeded",
      createdAt: new Date(input.finishedAt.getTime() - 5 * 60_000),
      startedAt: new Date(input.finishedAt.getTime() - 4 * 60_000), finishedAt: input.finishedAt,
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" },
      runnerProfileJson: input.workspaceId && input.location
        ? { remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: input.workspaceId,
            leaseId: input.location.leaseId, providerLeaseId: input.location.providerLeaseId,
            remoteCwd: input.location.remoteCwd, epoch: 2, state: "prepared", snapshotId: input.snapshotId } }
        : null });
    return runId;
  }

  async function nativeFollowUpDecision(f: { companyId: string; agentId: string }, issueId: string, sourceRunId: string,
    at: Date) {
    const decisionId = randomUUID();
    await db.transaction(async tx => {
      await tx.execute(sql`set local session_replication_role = replica`);
      await tx.insert(statusDecisions).values({ id: decisionId, companyId: f.companyId, issueId, runId: sourceRunId,
        assessmentId: randomUUID(), decisionVersion: 1, policyVersion: "test", fromStatus: "in_progress",
        toStatus: "in_progress", reasonCode: "completion_evidence_incomplete", decisionJson: {},
        decisionDigest: "test", createdAt: at });
    });
    await db.update(issues).set({ lastStatusDecisionId: decisionId }).where(eq(issues.id, issueId));
  }

  /** The assigned-work sweep as the product's recovery worker runs it: list the suspects, then check the task. */
  async function runAssignedWorkSweep(recovery: ReturnType<typeof recoveryService>, f: { companyId: string }, issueId: string) {
    const suspects = await recovery.assignedWork.listSuspects({ companyId: f.companyId }, null, 100);
    const preloaded = await recovery.assignedWork.prefetchBatch?.(f.companyId, [issueId]);
    return {
      listed: suspects.some(row => row.id === issueId),
      check: await recovery.assignedWork.checkIssue({ companyId: f.companyId, issueId,
        ...(preloaded ? { preloaded: preloaded.get(issueId) ?? null } : {}) }),
    };
  }

  it("continues the automatically continuable stranded hold once when the failed follow-up reuses the succeeded run's remote workspace", async () => {
    const f = await seedCompany();
    const issueId = await seedIssue(f.companyId, f.agentId, f.userId);
    const now = Date.now();
    const location = { environmentId: randomUUID(), leaseId: randomUUID(), providerLeaseId: "lease-1", remoteCwd: "/workspaces/task" };
    const snapshotId = randomUUID();
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId: f.companyId, sourceIssueId: issueId,
      name: "Task workspace", mode: "isolated_workspace", strategyType: "project_primary", status: "active",
      providerType: "cloud_sandbox", metadata: { remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 2, snapshotId, source: { kind: "empty" },
        // The succeeded run reused the task's workspace and still holds the writer claim at epoch 2.
        location, writerRunId: "", dirty: true } } }).returning();
    const succeededId = await succeededRun(f, issueId, { finishedAt: new Date(now - 120 * 60_000),
      workspaceId: workspace.id, location, snapshotId });
    await db.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, remoteWorkspace: {
      ...object(object(workspace.metadata).remoteWorkspace), writerRunId: succeededId } } })
      .where(eq(executionWorkspaces.id, workspace.id));
    await db.update(issues).set({ executionWorkspaceId: workspace.id }).where(eq(issues.id, issueId));
    await nativeFollowUpDecision(f, issueId, succeededId, new Date(now - 120 * 60_000));

    // The follow-up starts with retryOfRunId pointing at the succeeded run, reuses the
    // task's workspace, and fails setup before provider work because that writer is unsettled.
    const followUpId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: followUpId, companyId: f.companyId, agentId: f.agentId, issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "failed", errorCode: "setup_failed",
      error: REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE, retryOfRunId: succeededId,
      createdAt: new Date(now - 5 * 60_000), startedAt: new Date(now - 5 * 60_000 + 500),
      finishedAt: new Date(now - 4 * 60_000),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_continuation_needed" },
      runnerProfileJson: { remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: workspace.id,
        leaseId: location.leaseId, providerLeaseId: location.providerLeaseId, remoteCwd: location.remoteCwd,
        epoch: 2, state: "prepared", snapshotId } },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });

    const home = await mkdtemp(path.join(tmpdir(), "paperclip-stranded-followup-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("DATABASE_URL", temporary.connectionString);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(home, f.companyId))), provider: "s3" as const };
    const reservationAttempts: Array<{ runId: string; succeeded: boolean; error?: string; holdStatus: string | null;
      authorityAtStart: ReturnType<typeof readRemoteWorkspaceAuthority> }> = [];
    let holdId: string | null = null;
    let gateEntered: string | null = null;
    const gate: { release: (() => void) | null } = { release: null };
    const heartbeat = heartbeatService(db, {
      beforeRunAttempt: async (runId) => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        const runIssueId = run?.issueId ?? run?.nativeIssueId ?? object(run?.contextSnapshot).issueId;
        if (!run || runIssueId !== issueId || runId === succeededId || runId === followUpId) return;
        const [hold] = holdId ? await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId)) : [];
        const [wsAtStart] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id));
        const authorityAtStart = readRemoteWorkspaceAuthority(wsAtStart!.metadata);
        try {
          const reserved = await reserveRemoteWorkspace({ db, storage, companyId: f.companyId, issueId, runId,
            agentId: f.agentId, environmentId: location.environmentId, projectId: null, projectWorkspaceId: null,
            existingWorkspaceId: workspace.id, source: { kind: "empty" } });
          expect(reserved.id).toBe(workspace.id);
          reservationAttempts.push({ runId, succeeded: true, holdStatus: hold?.status ?? null, authorityAtStart });
        } catch (error) {
          reservationAttempts.push({ runId, succeeded: false, error: error instanceof Error ? error.message : String(error),
            holdStatus: hold?.status ?? null, authorityAtStart });
          throw error;
        }
        gateEntered = runId;
        await new Promise<void>(resolve => { gate.release = resolve; });
        throw new Error("test_stop_after_reservation");
      },
    });
    try {
      // Stranded-work recovery raises the board-owned hold after the failed setup run.
      const stranded = await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId, skipRelatedRecovery: true });
      expect(stranded.escalated).toBe(1);
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      expect(hold).toMatchObject({ kind: "stranded_assigned_issue", status: "active", ownerType: "board" });
      holdId = hold!.id;
      const [followUp] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, followUpId));
      expect(strandedHoldContinuesAutomatically(hold!, {
        agentId: followUp!.agentId, status: followUp!.status, errorCode: followUp!.errorCode, error: followUp!.error,
        finishedAt: followUp!.finishedAt, executionRecovery: object(object(followUp!.resultJson).executionRecovery) as never,
        retryOfRunId: followUp!.retryOfRunId, scheduledRetryReason: followUp!.scheduledRetryReason,
        contextSnapshot: followUp!.contextSnapshot, runnerProfileJson: followUp!.runnerProfileJson,
      }, f.agentId, new Date()), "the hold reads as automatically continuable").toBe(true);

      const firstCheck = await heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      await eventually("the started run to reach the workspace reservation", () => reservationAttempts.length > 0);
      if (reservationAttempts[0]!.succeeded) {
        await eventually("the reserving start to park", () => gateEntered !== null);
      }

      // A second sweep pass must not launch another durable start.
      const secondCheck = await heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      const [afterIssue] = await db.select().from(issues).where(eq(issues.id, issueId));
      const [afterHold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id));
      const [afterWorkspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id));
      const newStarts = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.issueId, issueId),
        ne(heartbeatRuns.id, succeededId), ne(heartbeatRuns.id, followUpId)));
      const attempt = reservationAttempts[0];

      expect.soft(firstCheck?.outcome, "the sweep must continue the automatically continuable hold").toBe("repaired");
      expect.soft(secondCheck?.outcome, "the second pass sees the durable start").not.toBe("repaired");
      expect.soft(newStarts, "the task has exactly one durable start after the second pass").toHaveLength(1);
      expect.soft(attempt?.succeeded, "the durable start's workspace reservation succeeds").toBe(true);
      expect.soft(attempt?.error).toBeUndefined();
      expect.soft(attempt?.holdStatus, "the hold is resolved when the start runs").toBe("resolved");
      expect.soft(attempt?.authorityAtStart, "the predecessor writer is fenced and released before the hold resolves")
        .toMatchObject({ epoch: 3, writerRunId: null, dirty: false, location: null });
      expect.soft(afterHold, "the hold resolves through the locked released-writer path")
        .toMatchObject({ status: "resolved", outcome: "restored", resolutionNote: RELEASED_WORKSPACE_WRITER_OUTCOME });
      expect.soft(afterHold?.evidence).toMatchObject({ releasedWorkspaceWriter: {
        schema: "paperclip.released-workspace-writer.v1", runId: followUpId, workspaceEpoch: 3, wake: "delivered" } });
      expect.soft(afterIssue?.status, "the task leaves the block for its continuation").not.toBe("blocked");
      expect.soft(readRemoteWorkspaceAuthority(afterWorkspace!.metadata), "the new start owns the workspace after release")
        .toMatchObject({ epoch: 4, writerRunId: newStarts[0]?.id, dirty: false, location: null });
      expect.soft(afterWorkspace!.metadata?.remoteWorkspaceAbandonedEpochs).toEqual([expect.objectContaining({
        epoch: 2, runId: succeededId, snapshotId })] );
    } finally {
      const release = gate.release;
      if (release) release();
      await heartbeat.drainActiveRunExecutions();
      vi.unstubAllEnvs();
      await rm(home, { recursive: true, force: true });
    }
  }, 60_000);

  it("races the sweep and recovery dispatchers plus a drain whose caller lost settlement for one pending wake, admitting one continuation run", async () => {
    const f = await seedCompany();
    const issueId = await seedIssue(f.companyId, f.agentId, f.userId);
    const now = Date.now();
    const location = { environmentId: randomUUID(), leaseId: randomUUID(), providerLeaseId: "lease-1", remoteCwd: "/workspaces/task" };
    const snapshotId = randomUUID();
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId: f.companyId, sourceIssueId: issueId,
      name: "Task workspace", mode: "isolated_workspace", strategyType: "project_primary", status: "active",
      providerType: "cloud_sandbox", metadata: { remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 2, snapshotId, source: { kind: "empty" },
        location, writerRunId: "", dirty: true } } }).returning();
    const succeededId = await succeededRun(f, issueId, { finishedAt: new Date(now - 120 * 60_000),
      workspaceId: workspace.id, location, snapshotId });
    await db.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, remoteWorkspace: {
      ...object(object(workspace.metadata).remoteWorkspace), writerRunId: succeededId } } })
      .where(eq(executionWorkspaces.id, workspace.id));
    await db.update(issues).set({ executionWorkspaceId: workspace.id }).where(eq(issues.id, issueId));
    await nativeFollowUpDecision(f, issueId, succeededId, new Date(now - 120 * 60_000));
    const followUpId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: followUpId, companyId: f.companyId, agentId: f.agentId, issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "failed", errorCode: "setup_failed",
      error: REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE, retryOfRunId: succeededId,
      createdAt: new Date(now - 5 * 60_000), startedAt: new Date(now - 5 * 60_000 + 500),
      finishedAt: new Date(now - 4 * 60_000),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_continuation_needed" },
      runnerProfileJson: { remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: workspace.id,
        leaseId: location.leaseId, providerLeaseId: location.providerLeaseId, remoteCwd: location.remoteCwd,
        epoch: 2, state: "prepared", snapshotId } },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });

    const home = await mkdtemp(path.join(tmpdir(), "paperclip-stranded-race-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("DATABASE_URL", temporary.connectionString);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    let gateEntered: string | null = null;
    let resolveFirstRun!: () => void;
    const firstRunRunning = new Promise<void>(resolve => { resolveFirstRun = resolve; });
    let releaseFirstGate!: () => void;
    const firstRunGate = new Promise<void>(resolve => { releaseFirstGate = resolve; });
    const heartbeat = heartbeatService(db, {
      beforeRunAttempt: async (runId) => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        const runIssueId = run?.issueId ?? run?.nativeIssueId ?? object(run?.contextSnapshot).issueId;
        if (!run || runIssueId !== issueId || runId === succeededId || runId === followUpId) return;
        if (gateEntered === null) {
          gateEntered = runId;
          resolveFirstRun();
          await firstRunGate;
          throw new Error("test_stop_after_reservation");
        }
        throw new Error("test_stop_after_race");
      },
    });
    try {
      const stranded = await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId, skipRelatedRecovery: true });
      expect(stranded.escalated).toBe(1);
      const [activeHold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      expect(activeHold).toMatchObject({ kind: "stranded_assigned_issue", status: "active", ownerType: "board" });
      const holdId = activeHold!.id;

      let wakeCalls = 0;
      let resolveSecondEntered!: () => void;
      const secondEntered = new Promise<void>(resolve => { resolveSecondEntered = resolve; });
      const wake = async (agentId: string, options: unknown) => {
        const call = ++wakeCalls;
        if (call === 1) {
          const run = await heartbeat.wakeup(agentId, options as never);
          await firstRunRunning;
          await secondEntered;
          return run;
        }
        resolveSecondEntered();
        await firstRunRunning;
        return heartbeat.wakeup(agentId, options as never);
      };
      const recovery = recoveryService(db, {
        enqueueWakeup: wake as never,
        scheduleRecoveryRetry: async (runId: string, outcome: { retryExhausted?: boolean; retryChainExhausted?: boolean } | null,
          workspaceWait?: unknown) => {
          const result = await heartbeat.scheduleBoundedRetry(runId, workspaceWait ? { retryReason: "workspace_wait" } : undefined);
          if (outcome && result.outcome === "retry_exhausted") outcome.retryExhausted = true;
          return result.outcome === "scheduled" ? result.run : null;
        },
      } as never);

      // The sweep settles the hold and drains its wake while recovery's company
      // pass and an escalation drain whose caller lost settlement race it.
      await Promise.all([
        recovery.assignedWork.checkIssue({ companyId: f.companyId, issueId }),
        recovery.reconcileActiveRecoveryActions({ companyId: f.companyId }),
        continueTasksAfterWorkspaceWriterReleased(db, wake as never, { companyId: f.companyId, issueId }),
      ]);
      expect(wakeCalls, "the racing dispatchers attempted the pending wake").toBeGreaterThanOrEqual(2);

      const receiptsBefore = await db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, f.companyId), sql`${agentWakeupRequests.payload}->>'recoveryActionId' = ${holdId}`));
      expect.soft(receiptsBefore, "one pending wake is admitted once").toHaveLength(1);

      // Let the first continuation end so the queue's release drain promotes any
      // follow-up that was queued behind its running run.
      releaseFirstGate();
      await heartbeat.cancelRun(gateEntered!, "test finish").catch(() => undefined);
      await heartbeat.drainActiveRunExecutions();
      await eventually("the first continuation run to end", async () => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, gateEntered!));
        return run?.status === "failed" || run?.status === "succeeded" || run?.status === "cancelled";
      });
      await eventually("any deferred follow-up to be promoted", async () => {
        const [stillDeferred] = await db.select().from(agentWakeupRequests).where(and(
          eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
          sql`${agentWakeupRequests.payload}->>'recoveryActionId' = ${holdId}`));
        return !stillDeferred;
      }).catch(() => undefined);
      const receiptsAfter = await db.select().from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, f.companyId), sql`${agentWakeupRequests.payload}->>'recoveryActionId' = ${holdId}`));
      const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.issueId, issueId),
        ne(heartbeatRuns.id, succeededId), ne(heartbeatRuns.id, followUpId)));
      expect.soft(receiptsAfter, "only one wake is queued for the continuation").toHaveLength(1);
      expect.soft(runs, "a follow-up queued behind the running run is promoted once").toHaveLength(1);
    } finally {
      releaseFirstGate();
      await heartbeat.drainActiveRunExecutions();
      vi.unstubAllEnvs();
      await rm(home, { recursive: true, force: true });
    }
  }, 60_000);

  it.each([
    ["another task's workspace", "foreign-workspace"],
    ["a writer that belongs to another task", "foreign-writer"],
    ["a writer that is not the follow-up's predecessor", "missing-retry-link"],
  ] as const)("still refuses %s", async (_label, variant) => {
    const f = await seedCompany();
    const issueId = await seedIssue(f.companyId, f.agentId, f.userId);
    const otherIssueId = await seedIssue(f.companyId, f.agentId, f.userId);
    const now = Date.now();
    const location = { environmentId: randomUUID(), leaseId: randomUUID(), providerLeaseId: "lease-1", remoteCwd: "/workspaces/task" };
    const snapshotId = randomUUID();
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId: f.companyId,
      sourceIssueId: variant === "foreign-workspace" ? otherIssueId : issueId,
      name: "Task workspace", mode: "isolated_workspace", strategyType: "project_primary", status: "active",
      providerType: "cloud_sandbox", metadata: { remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 2, snapshotId, source: { kind: "empty" },
        location, writerRunId: "", dirty: true } } }).returning();
    const writerIssueId = variant === "foreign-writer" ? otherIssueId : issueId;
    const succeededId = await succeededRun(f, writerIssueId, { finishedAt: new Date(now - 120 * 60_000),
      workspaceId: workspace.id, location, snapshotId });
    await db.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, remoteWorkspace: {
      ...object(object(workspace.metadata).remoteWorkspace), writerRunId: succeededId } } })
      .where(eq(executionWorkspaces.id, workspace.id));
    await db.update(issues).set({ executionWorkspaceId: workspace.id }).where(eq(issues.id, issueId));
    const notPredecessorId = variant === "missing-retry-link"
      ? await succeededRun(f, issueId, { finishedAt: new Date(now - 150 * 60_000) }) : null;
    const followUpId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: followUpId, companyId: f.companyId, agentId: f.agentId, issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "failed", errorCode: "setup_failed",
      error: REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE,
      retryOfRunId: notPredecessorId ?? succeededId,
      createdAt: new Date(now - 5 * 60_000), startedAt: new Date(now - 5 * 60_000 + 500),
      finishedAt: new Date(now - 4 * 60_000),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_continuation_needed" },
      runnerProfileJson: { remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: workspace.id,
        leaseId: location.leaseId, providerLeaseId: location.providerLeaseId, remoteCwd: location.remoteCwd,
        epoch: 2, state: "prepared", snapshotId } },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });

    const heartbeat = heartbeatService(db);
    await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId, skipRelatedRecovery: true });
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold).toMatchObject({ kind: "stranded_assigned_issue", status: "active", ownerType: "board" });

    const check = await heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId });
    const [afterHold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id));
    const [afterWorkspace] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id));
    const starts = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, issueId)))
      .filter(run => run.id !== succeededId && run.id !== followUpId && run.id !== notPredecessorId);
    expect(check?.outcome).toBe("left_to_hold_owner");
    expect(afterHold).toMatchObject({ status: "active", ownerType: "board" });
    expect(readRemoteWorkspaceAuthority(afterWorkspace!.metadata)).toMatchObject({
      epoch: 2, writerRunId: succeededId, dirty: true, location });
    expect(starts).toEqual([]);

    // Even a direct reservation of the task's workspace still refuses.
    const [probe] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId,
      nativeIssueId: issueId, runtimeMode: "legacy", status: "running",
      contextSnapshot: { issueId, taskId: issueId } }).returning();
    const home = await mkdtemp(path.join(tmpdir(), "paperclip-stranded-refuse-"));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    try {
      const storage = { ...createStorageService(createLocalDiskStorageProvider(path.join(home, f.companyId))), provider: "s3" as const };
      await expect(reserveRemoteWorkspace({ db, storage, companyId: f.companyId, issueId, runId: probe!.id,
        agentId: f.agentId, environmentId: location.environmentId, projectId: null, projectWorkspaceId: null,
        existingWorkspaceId: workspace.id, source: { kind: "empty" } })).rejects.toThrow();
      const [stillHeld] = await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, workspace.id));
      expect(readRemoteWorkspaceAuthority(stillHeld!.metadata)).toMatchObject({
        epoch: 2, writerRunId: succeededId, dirty: true, location });
    } finally {
      vi.unstubAllEnvs();
      await rm(home, { recursive: true, force: true });
    }
  }, 60_000);

  it("control: a follow-up with a new workspace is continued once", async () => {
    const f = await seedCompany();
    const issueId = await seedIssue(f.companyId, f.agentId, f.userId);
    const now = Date.now();
    const succeededId = await succeededRun(f, issueId, { finishedAt: new Date(now - 120 * 60_000) });
    await nativeFollowUpDecision(f, issueId, succeededId, new Date(now - 120 * 60_000));
    const followUpId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: followUpId, companyId: f.companyId, agentId: f.agentId, issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "failed", errorCode: "setup_failed", error: "sandbox failed to start",
      retryOfRunId: succeededId, createdAt: new Date(now - 5 * 60_000),
      startedAt: new Date(now - 5 * 60_000 + 500), finishedAt: new Date(now - 4 * 60_000),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_continuation_needed" },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });

    const home = await mkdtemp(path.join(tmpdir(), "paperclip-stranded-control-new-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("DATABASE_URL", temporary.connectionString);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    let releaseGate!: () => void;
    const gate = new Promise<void>(resolve => { releaseGate = resolve; });
    const heartbeat = heartbeatService(db, {
      beforeRunAttempt: async (runId) => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        const runIssueId = run?.issueId ?? run?.nativeIssueId ?? object(run?.contextSnapshot).issueId;
        if (!run || runIssueId !== issueId || runId === succeededId || runId === followUpId) return;
        await gate;
        throw new Error("test_stop_after_reservation");
      },
    });
    try {
      await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId, skipRelatedRecovery: true });
      await heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId });
      const second = await heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      const [afterIssue] = await db.select().from(issues).where(eq(issues.id, issueId));
      const starts = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.issueId, issueId),
        ne(heartbeatRuns.id, succeededId), ne(heartbeatRuns.id, followUpId)));
      const receipts = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
      const bound = receipts.filter(row => row.runId && starts.some(run => run.id === row.runId)
        && !["skipped", "failed"].includes(row.status));
      expect(second?.outcome, "a later pass sees the durable start").not.toBe("repaired");
      expect(afterIssue?.status).not.toBe("blocked");
      expect(starts, "continued exactly once with a real run").toHaveLength(1);
      expect(bound, "one real wake receipt carries the run id").toHaveLength(1);
      expect(bound[0]?.runId).toBe(starts[0]?.id);
    } finally {
      releaseGate();
      await heartbeat.drainActiveRunExecutions();
      vi.unstubAllEnvs();
      await rm(home, { recursive: true, force: true });
    }
  }, 60_000);

  it("control: a first run with a reused workspace is continued once", async () => {
    const f = await seedCompany();
    const issueId = await seedIssue(f.companyId, f.agentId, f.userId);
    const now = Date.now();
    const location = { environmentId: randomUUID(), leaseId: randomUUID(), providerLeaseId: "lease-1", remoteCwd: "/workspaces/task" };
    const snapshotId = randomUUID();
    const runId = randomUUID();
    const [workspace] = await db.insert(executionWorkspaces).values({ companyId: f.companyId, sourceIssueId: issueId,
      name: "Task workspace", mode: "isolated_workspace", strategyType: "project_primary", status: "active",
      providerType: "cloud_sandbox", metadata: { remoteWorkspace: {
        schema: "paperclip.remote-workspace.v1", epoch: 2, snapshotId, source: { kind: "empty" },
        location, writerRunId: runId, dirty: true } } }).returning();
    await db.update(issues).set({ executionWorkspaceId: workspace.id }).where(eq(issues.id, issueId));
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, issueId,
      nativeIssueId: issueId, runtimeMode: "native", status: "failed", errorCode: "setup_failed",
      error: "sandbox failed to start", createdAt: new Date(now - 5 * 60_000),
      startedAt: new Date(now - 5 * 60_000 + 500), finishedAt: new Date(now - 4 * 60_000),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_assigned" },
      runnerProfileJson: { remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId: workspace.id,
        leaseId: location.leaseId, providerLeaseId: location.providerLeaseId, remoteCwd: location.remoteCwd,
        epoch: 2, state: "prepared", snapshotId } },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });

    const home = await mkdtemp(path.join(tmpdir(), "paperclip-stranded-control-first-"));
    vi.stubEnv("PAPERCLIP_HOME", home);
    vi.stubEnv("DATABASE_URL", temporary.connectionString);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "62".repeat(32));
    let releaseGate!: () => void;
    const gate = new Promise<void>(resolve => { releaseGate = resolve; });
    const heartbeat = heartbeatService(db, {
      beforeRunAttempt: async (attemptRunId) => {
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, attemptRunId));
        const attemptIssueId = run?.issueId ?? run?.nativeIssueId ?? object(run?.contextSnapshot).issueId;
        if (!run || attemptIssueId !== issueId || attemptRunId === runId) return;
        await gate;
        throw new Error("test_stop_after_reservation");
      },
    });
    try {
      const stranded = await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId, skipRelatedRecovery: true });
      expect(stranded.escalated).toBe(1);
      const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      expect(hold).toMatchObject({ kind: "stranded_assigned_issue", status: "active", ownerType: "board" });
      const check = await heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId });
      const [afterHold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id));
      const [afterIssue] = await db.select().from(issues).where(eq(issues.id, issueId));
      const starts = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.issueId, issueId),
        ne(heartbeatRuns.id, runId)));
      const receipts = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
      const bound = receipts.filter(row => row.runId && starts.some(run => run.id === row.runId)
        && !["skipped", "failed"].includes(row.status));
      expect(check?.outcome).toBe("repaired");
      expect(afterHold).toMatchObject({ status: "resolved", outcome: "restored", resolutionNote: "stranded_transient_continued" });
      expect(afterIssue?.status).not.toBe("blocked");
      expect(starts, "continued exactly once with a real run").toHaveLength(1);
      expect(bound, "one real wake receipt carries the run id").toHaveLength(1);
      expect(bound[0]?.runId).toBe(starts[0]?.id);
    } finally {
      releaseGate();
      await heartbeat.drainActiveRunExecutions();
      vi.unstubAllEnvs();
      await rm(home, { recursive: true, force: true });
    }
  }, 60_000);
});
