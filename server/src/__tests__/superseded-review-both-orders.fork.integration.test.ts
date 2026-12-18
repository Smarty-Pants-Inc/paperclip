// test-budget:allow-standalone-db: fork-only proof that the two superseded-review settlements (the recovery worker's and the dispatch gate's) share one guard in both orders; the owning run-dispatch and recovery suites are upstream files that fork cases may not extend
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, approvals, chatActions, chatEndpoints, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueApprovals, issueRecoveryActions, issues, issueThreadInteractions,
  nativeRunFinalizations, runIdentityContexts, toolApplications, toolConnections, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { reconcileRetainedWorkspaces, retainedWorkspaceCandidates } from "../services/workspace-recovery.js";

// Fork: two settlements take a superseded GitHub review's hold, and both use one guard (superseded-review-guard.ts).
// The recovery worker settles a review whose prepared epoch was set aside with nothing to recover; the dispatch gate
// settles it for the work that follows. Either may go first. Whichever does, the other leaves the hold as it is, the
// settled hold refuses any replay of the stopped review, work that would carry the stopped review's delivery is
// refused, the newer review's own run proceeds, and a person's Stop keeps the hold in both orders. Real PostgreSQL,
// the real recovery worker sweep and the real run-dispatch gate.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a superseded review's hold, settled by the worker or the gate in either order (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("superseded-review-both-orders-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  /**
   * A review the server stopped as superseded on its prepared epoch 3, with its retained-file hold as the run's no-replay
   * settlement writes it. `retired`: the workspace already set the epoch aside (the worker's case). Otherwise the save is
   * exhausted and the retained-hold fallback refused it for good (a newer writer owns the workspace: the gate's case).
   */
  async function seed(options: { retired: boolean; personStop?: "confirmed"; savedByRun?: boolean }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), earlierRunId = randomUUID();
    const workspaceId = randomUUID(), leaseId = randomUUID(), snapshotId = randomUUID(), actionId = randomUUID(), endpointId = randomUUID();
    const providerLeaseId = `bx_${runId.slice(0, 8)}`, remoteCwd = `/workspace/${workspaceId}-3`;
    const finishedAt = new Date(Date.now() - 2 * 3_600_000);
    await db.insert(companies).values({ id: companyId, name: "Reviews", issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "paperclip_runner", status: "idle",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the change", status: options.retired ? "blocked" : "todo",
      assigneeAgentId: agentId, ...(options.retired ? { blockedTransitionAt: finishedAt } : {}) });
    const [environment] = await db.insert(environments).values({ name: `env-${runId}`, driver: "sandbox" }).returning();
    const location = { leaseId, providerLeaseId, remoteCwd, environmentId: environment!.id };
    await db.insert(heartbeatRuns).values({ id: earlierRunId, companyId, agentId, issueId, nativeIssueId: issueId, status: "succeeded",
      runtimeMode: "native", contextSnapshot: { issueId }, finishedAt: new Date(finishedAt.getTime() - 3_000_000) });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox",
      metadata: options.retired
        ? { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 4, dirty: false, source: { kind: "empty" }, location,
            snapshotId, writerRunId: null },
          remoteWorkspaceAbandonedEpochs: [{ schema: "paperclip.remote-workspace-abandoned-epoch.v1", epoch: 3, runId, snapshotId, location,
            abandonedAt: finishedAt.toISOString(), retainUntil: new Date(Date.now() + 7 * 86_400_000).toISOString() }] }
        // A newer writer took the workspace.
        : { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 4, dirty: true, source: { kind: "empty" }, location,
            snapshotId, writerRunId: randomUUID() } } });
    const [save] = await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId, heartbeatRunId: earlierRunId,
      issueId, phase: "remote_workspace_snapshot", status: "succeeded", metadata: { boundary: "final", epoch: 2, snapshotId } }).returning();
    await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
      sourceOperationId: save!.id, sourceRunId: earlierRunId, generation: 2, epoch: 2, status: "committed",
      objectKey: `${companyId}/workspace-snapshots/${workspaceId}/${snapshotId}/archive`, sha256: "a".repeat(64), byteSize: 4096,
      key: { kind: "fixture" }, manifestDigest: "d".repeat(64) });
    // The stopped review: the server's expected supersession (app.ts stopSupersededGitHubReviewRun).
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "cancelled",
      errorCode: "github_review_superseded", runtimeMode: "native", contextSnapshot: { issueId },
      startedAt: new Date(finishedAt.getTime() - 590_000), finishedAt,
      resultJson: { cancellation: { source: "control_plane", expected: true, initiator: { type: "system" },
          reason: "A newer review replaced this one", recordedAt: finishedAt.toISOString() },
        ...(options.personStop ? { personStop: { requestedAt: finishedAt.toISOString(), userId: "person" } } : {}),
        workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] },
        // Its hold's saved-work recovery was adopted when the hold was written (workspace-recovery-backfill.ts).
        systemRecoveryAdoption: { policyVersion: 1, actionId } },
      runnerProfileJson: { mode: "native", remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId,
        providerLeaseId, remoteCwd, epoch: 3, state: "prepared", snapshotId } } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure" });
    // The review's own save at a run boundary ('final').
    if (options.savedByRun) await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId,
      heartbeatRunId: runId, issueId, phase: "remote_workspace_snapshot", status: "succeeded", metadata: { boundary: "final", epoch: 3 } });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId, executionWorkspaceId: workspaceId,
      environmentId: environment!.id, provider: "sandbox-test", providerLeaseId, status: "expired", leasePolicy: "reuse_by_environment",
      releasedAt: finishedAt, updatedAt: finishedAt, cleanupStatus: "success",
      metadata: { remoteCwd, pendingCleanupInFlight: false, remoteExecutionTermination: { schema: "paperclip.remote-termination.v1",
        companyId, runId, leaseId, provider: "sandbox-test", providerLeaseId, state: "destroyed", confirmedAt: finishedAt.toISOString() } } });
    const exhausted = { ...createSystemRecovery(runId), phase: "verify_execution", state: "exhausted" as const, attempts: 6, retriesUsed: 5,
      failure: { code: "source_unavailable", retryClass: "service_required", evidenceFingerprint: "f".repeat(64) } };
    const system = options.retired ? createSystemRecovery(runId) : exhausted;
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${runId}`, status: "resolved", outcome: "blocked",
      ownerType: "system", nextAction: "Recovering saved work…", resolvedAt: finishedAt, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: "github_review_superseded", workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked", actionOutcome: "unknown",
          recordedAt: finishedAt.toISOString() },
        systemRecovery: system,
        ...(options.retired ? {} : { retainedSourceFallbackCheck: { generationId: exhausted.generationId,
          reason: "workspace_authority_changed", checks: 3, checkedAt: Date.now() - 60_000, nextCheckAt: null } }),
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "blocked", stage: "verifying_source",
          attempt: 6, attemptLimit: 6, retryable: false, requestIds: [] } } });
    // The stopped review ran under its own identity, which became the task's continuation identity (run-identity.ts).
    const [identity] = await db.insert(runIdentityContexts).values({ companyId, runId, revision: 1, cause: "chat_message",
      correlationId: randomUUID(), acceptedAt: finishedAt }).returning();
    await db.update(issues).set({ continuationIdentityContextId: identity!.id }).where(eq(issues.id, issueId));
    // The review's GitHub endpoint, for the newer push's inbound message.
    const applicationId = randomUUID(), connectionId = randomUUID();
    await db.insert(toolApplications).values({ id: applicationId, companyId, applicationKey: `chat:github:${endpointId}`, name: "Reviews",
      type: "chat", status: "active" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Reviews", uid: `chat-github-${endpointId}`,
      connectionPurpose: "channel", transport: "chat_sdk", status: "active", enabled: true });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "github", publicId: randomUUID(),
      providerAccountId: "fixture", status: "active", assignedAgentId: agentId });
    return { companyId, agentId, issueId, runId, actionId, endpointId };
  }
  type Seeded = Awaited<ReturnType<typeof seed>>;

  // The recovery worker's own sweep: it adopts holds with no recovery yet, finds the due ones and recovers each.
  const sweep = async () => {
    const work = await reconcileRetainedWorkspaces(db, environmentRuntimeService(db, { drivers: [] }), async () => {});
    await Promise.all(work ?? []);
  };
  const hold = async (f: Seeded) => (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId)))[0]!;
  const gate = (f: Seeded, runId: string) =>
    createRunDispatch(db).cancelStaleQueuedRun({ companyId: f.companyId, runId, expectedStatus: "queued", now: new Date() });
  /** A queued run of the task, made its execution run. */
  const queue = async (f: Seeded, run: { contextSnapshot: Record<string, unknown>; retryOfRunId?: string }) => {
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId: f.companyId, agentId: f.agentId, status: "queued",
      retryOfRunId: run.retryOfRunId ?? null, contextSnapshot: { issueId: f.issueId, ...run.contextSnapshot } });
    await db.update(issues).set({ executionRunId: id }).where(eq(issues.id, f.issueId));
    return id;
  };
  /** The newer review's own run: it carries an inbound GitHub message, as ingress records it. */
  const newerReview = async (f: Seeded) => {
    const comment = randomUUID();
    await db.insert(chatActions).values({ companyId: f.companyId, endpointId: f.endpointId, kind: "inbound_wakeup",
      providerActionId: `inbound_wakeup:${randomUUID()}`, status: "processed",
      payload: { version: 1, issueId: f.issueId, agentId: f.agentId, commentId: comment } });
    return queue(f, { contextSnapshot: { wakeReason: "External chat message received", wakeCommentId: comment, wakeCommentIds: [comment] } });
  };
  const noCards = async (f: Seeded) => {
    expect(await db.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions)
      .where(eq(issueThreadInteractions.issueId, f.issueId))).toEqual([]);
    expect(await db.select({ id: approvals.id }).from(issueApprovals).innerJoin(approvals, eq(approvals.id, issueApprovals.approvalId))
      .where(eq(issueApprovals.issueId, f.issueId))).toEqual([]);
  };
  const workerSelects = async (f: Seeded) => {
    const lanes = await Promise.all([retainedWorkspaceCandidates(db, undefined, true), retainedWorkspaceCandidates(db, undefined, false, true),
      retainedWorkspaceCandidates(db)]);
    return lanes.some(rows => rows.some(row => row.action.id === f.actionId));
  };

  it("the worker first: the gate leaves the settled hold as it is, refuses the old delivery and any replay, and lets the newer review run",
    async () => {
      const f = await seed({ retired: true });
      await sweep();
      const settled = await hold(f);
      expect(settled.evidence).toMatchObject({ automaticRecovery: { replay: "superseded" }, supersededReviewSettlement: { runId: f.runId } });
      // Work that would take the stopped review's delivery (no message of its own) is refused before it starts.
      const sweepRun = await queue(f, { contextSnapshot: { wakeReason: "issue_continuation_needed" } });
      expect(await gate(f, sweepRun)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
      // A retry of the stopped review is refused.
      const retry = await queue(f, { retryOfRunId: f.runId, contextSnapshot: { wakeReason: "transient_failure_retry" } });
      expect(await gate(f, retry)).toMatchObject({ outcome: "cancelled" });
      // The newer review's own run proceeds.
      expect(await gate(f, await newerReview(f))).toMatchObject({ outcome: "not_stale" });
      // The gate's settlement left the worker's receipt and marker as they were, and added none of its own.
      const after = await hold(f);
      expect(after.evidence.supersededReview).toBeUndefined();
      expect(after.evidence).toMatchObject({ automaticRecovery: { replay: "superseded" }, supersededReviewSettlement: { runId: f.runId } });
      expect(await workerSelects(f)).toBe(false);
      await noCards(f);
    }, 120_000);

  it("the gate first: the worker leaves the settled hold as it is and never selects it again", async () => {
    const f = await seed({ retired: false });
    expect(await gate(f, await newerReview(f))).toMatchObject({ outcome: "not_stale" });
    const settled = await hold(f);
    expect(settled.evidence).toMatchObject({ automaticRecovery: { replay: "superseded" }, supersededReview: { sourceRunId: f.runId } });
    await sweep();
    const after = await hold(f);
    expect(after.evidence.supersededReviewSettlement).toBeUndefined();
    expect(after).toMatchObject({ status: settled.status, outcome: settled.outcome, attemptCount: settled.attemptCount });
    expect(after.evidence).toEqual(settled.evidence);
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "todo" });
    expect(await workerSelects(f)).toBe(false);
    // A retry of the stopped review is refused, and work that would take its delivery is too.
    const retry = await queue(f, { retryOfRunId: f.runId, contextSnapshot: { wakeReason: "transient_failure_retry" } });
    expect(await gate(f, retry)).toMatchObject({ outcome: "cancelled" });
    const sweepRun = await queue(f, { contextSnapshot: { wakeReason: "issue_continuation_needed" } });
    expect(await gate(f, sweepRun)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    await noCards(f);
  }, 120_000);

  it("a review that saved its own work: the gate settles it only because a newer writer owns the workspace for good", async () => {
    // The save is exhausted and refused for good (workspace_authority_changed, no next check): no recovery can complete,
    // and the saved files stay in their snapshot. Keeping the hold would cancel every following run with nothing shown.
    const f = await seed({ retired: false, savedByRun: true });
    expect(await gate(f, await newerReview(f))).toMatchObject({ outcome: "not_stale" });
    expect((await hold(f)).evidence).toMatchObject({ automaticRecovery: { replay: "superseded" }, supersededReview: { sourceRunId: f.runId } });
    // With a check still due, the same saved review keeps its hold.
    const g = await seed({ retired: false, savedByRun: true });
    const open = await hold(g);
    await db.update(issueRecoveryActions).set({ evidence: { ...open.evidence, retainedSourceFallbackCheck: {
      ...(open.evidence.retainedSourceFallbackCheck as Record<string, unknown>), nextCheckAt: Date.now() + 600_000 } } })
      .where(eq(issueRecoveryActions.id, g.actionId));
    expect(await gate(g, await newerReview(g))).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    expect(((await hold(g)).evidence.automaticRecovery as { replay?: string }).replay).toBe("blocked");
  }, 120_000);

  it.each([true, false])("a person's Stop in Pi keeps the hold in both orders (retired epoch: %s)", async retired => {
    const f = await seed({ retired, personStop: "confirmed" });
    const before = await hold(f);
    await sweep();
    expect(await gate(f, await newerReview(f))).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    await sweep();
    const after = await hold(f);
    expect((after.evidence.automaticRecovery as { replay?: string }).replay).toBe("blocked");
    expect(after.evidence.supersededReview).toBeUndefined();
    expect(after.evidence.supersededReviewSettlement).toBeUndefined();
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe(retired ? "blocked" : "todo");
    expect(before.evidence.runId).toBe(f.runId);
  }, 120_000);
});
