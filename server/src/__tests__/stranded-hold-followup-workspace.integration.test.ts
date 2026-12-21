import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents, companies, createDb, executionWorkspaces, heartbeatRuns, issueRecoveryActions, issues, statusDecisions,
} from "@paperclipai/db";
import { recoveryService } from "../services/recovery/service.js";
import { deliverReconciledExecutions } from "../services/execution-recovery-resolution.js";
import { REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE } from "../services/remote-workspace-writer-hold.js";
import { strandedHoldContinuesAutomatically } from "../services/recovery/stranded-hold-continuation.js";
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

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  async function seedCompany() {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Stranded follow-up", issuePrefix: `F${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Builder", adapterType: "codex_local", status: "idle",
      adapterConfig: {}, runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    return { companyId, agentId };
  }

  async function seedIssue(companyId: string, agentId: string) {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Continue the task", status: "in_progress",
      assigneeAgentId: agentId, executionWorkspacePreference: "reuse_existing", issueNumber: 1,
      identifier: `F${companyId.slice(0, 7)}-1` });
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
    const issueId = await seedIssue(f.companyId, f.agentId);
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
      ...object(workspace.metadata).remoteWorkspace, writerRunId: succeededId } } })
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

    const sweepWakes: unknown[] = [];
    const enqueueWakeup = vi.fn(async (agentId: string, options: unknown) => {
      sweepWakes.push({ agentId, options });
      return { id: randomUUID() } as never;
    });
    // Production wiring: the bounded retry scheduler declines; the sweep owns continuation.
    const recovery = recoveryService(db, { enqueueWakeup, scheduleRecoveryRetry: async () => null } as never);

    // Stranded-work recovery raises the board-owned hold after the failed setup run.
    const stranded = await recovery.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId, skipRelatedRecovery: true });
    expect(stranded.escalated).toBe(1);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold).toMatchObject({ kind: "stranded_assigned_issue", status: "active", ownerType: "board" });
    const [followUp] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, followUpId));
    expect(strandedHoldContinuesAutomatically(hold!, {
      agentId: followUp!.agentId, status: followUp!.status, errorCode: followUp!.errorCode, error: followUp!.error,
      finishedAt: followUp!.finishedAt, executionRecovery: object(object(followUp!.resultJson).executionRecovery) as never,
      retryOfRunId: followUp!.retryOfRunId, scheduledRetryReason: followUp!.scheduledRetryReason,
      contextSnapshot: followUp!.contextSnapshot, runnerProfileJson: followUp!.runnerProfileJson,
    }, f.agentId, new Date()), "the hold reads as automatically continuable").toBe(true);

    const { listed, check } = await runAssignedWorkSweep(recovery, f, issueId);
    const delivered: unknown[] = [];
    await deliverReconciledExecutions(db, (async (agentId: string, options: unknown) => {
      const opts = options as Record<string, unknown>;
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId, issueId,
        nativeIssueId: issueId, runtimeMode: "native", status: "queued",
        contextSnapshot: (opts.contextSnapshot as Record<string, unknown> | undefined) ?? { issueId }, createdAt: new Date() }).returning();
      delivered.push(run.id);
      return run;
    }) as never);
    const [afterIssue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [afterHold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id));
    const continuations = sweepWakes.length + delivered.length;

    expect.soft(listed, "the assigned-work sweep sees the blocked task as a suspect").toBe(true);
    expect.soft(check?.outcome, "the sweep must continue the automatically continuable hold").toBe("repaired");
    expect.soft(afterHold, "the stranded hold must be resolved as continued once")
      .toMatchObject({ status: "resolved", outcome: "restored", resolutionNote: "stranded_transient_continued" });
    expect.soft(afterIssue?.status, "the task must leave the block for its continuation").not.toBe("blocked");
    expect.soft(continuations, "the task must be continued exactly once").toBe(1);
  }, 60_000);

  it("control: a follow-up with a new workspace is continued once", async () => {
    const f = await seedCompany();
    const issueId = await seedIssue(f.companyId, f.agentId);
    const now = Date.now();
    const succeededId = await succeededRun(f, issueId, { finishedAt: new Date(now - 120 * 60_000) });
    await nativeFollowUpDecision(f, issueId, succeededId, new Date(now - 120 * 60_000));
    await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "failed", errorCode: "setup_failed", error: "sandbox failed to start",
      retryOfRunId: succeededId, createdAt: new Date(now - 5 * 60_000),
      startedAt: new Date(now - 5 * 60_000 + 500), finishedAt: new Date(now - 4 * 60_000),
      contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_continuation_needed" },
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } } });

    const sweepWakes: unknown[] = [];
    const enqueueWakeup = vi.fn(async (agentId: string, options: unknown) => {
      sweepWakes.push({ agentId, options });
      return { id: randomUUID() } as never;
    });
    const recovery = recoveryService(db, { enqueueWakeup, scheduleRecoveryRetry: async () => null } as never);
    await recovery.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId, skipRelatedRecovery: true });
    await runAssignedWorkSweep(recovery, f, issueId);
    const delivered: unknown[] = [];
    await deliverReconciledExecutions(db, (async (agentId: string, options: unknown) => {
      const opts = options as Record<string, unknown>;
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId, issueId,
        nativeIssueId: issueId, runtimeMode: "native", status: "queued",
        contextSnapshot: (opts.contextSnapshot as Record<string, unknown> | undefined) ?? { issueId }, createdAt: new Date() }).returning();
      delivered.push(run.id);
      return run;
    }) as never);
    const [afterIssue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(afterIssue?.status).not.toBe("blocked");
    expect(sweepWakes.length + delivered.length, "continued exactly once").toBe(1);
  }, 60_000);

  it("control: a first run with a reused workspace is continued once", async () => {
    const f = await seedCompany();
    const issueId = await seedIssue(f.companyId, f.agentId);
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

    const sweepWakes: unknown[] = [];
    const enqueueWakeup = vi.fn(async (agentId: string, options: unknown) => {
      sweepWakes.push({ agentId, options });
      return { id: randomUUID() } as never;
    });
    const recovery = recoveryService(db, { enqueueWakeup, scheduleRecoveryRetry: async () => null } as never);
    const stranded = await recovery.reconcileStrandedAssignedIssues({ companyId: f.companyId, issueId, skipRelatedRecovery: true });
    expect(stranded.escalated).toBe(1);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold).toMatchObject({ kind: "stranded_assigned_issue", status: "active", ownerType: "board" });
    const { check } = await runAssignedWorkSweep(recovery, f, issueId);
    const [afterHold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id));
    const [afterIssue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(check?.outcome).toBe("repaired");
    expect(afterHold).toMatchObject({ status: "resolved", outcome: "restored", resolutionNote: "stranded_transient_continued" });
    expect(afterIssue?.status).not.toBe("blocked");
    expect(sweepWakes.length, "continued exactly once").toBe(1);
  }, 60_000);
});
