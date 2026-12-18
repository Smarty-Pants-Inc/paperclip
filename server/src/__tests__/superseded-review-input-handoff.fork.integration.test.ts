// test-budget:allow-standalone-db: fork-only caught RED for a person's comment saved behind a superseded GitHub review, which nothing delivered; the owning heartbeat and recovery suites are upstream files that fork cases may not extend
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, approvals, chatActions, chatEndpoints, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueApprovals, issueComments,
  issueRecoveryActions, issues, issueThreadInteractions, nativeRunFinalizations, runIdentityContexts, toolApplications, toolConnections,
  workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createRunDispatch } from "../modules/run-dispatch/index.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { heartbeatService } from "../services/heartbeat.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { inheritableIdentityParent } from "../services/superseded-review-hold.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { reconcileRetainedWorkspaces, retainedWorkspaceCandidates } from "../services/workspace-recovery.js";

// Fork: a person's board comment saved behind a GitHub review the server stopped as superseded. The review's hold keeps
// a person's waiting input for the recovery worker, which resumes it; but the worker can never resume a superseded
// review (it is never continued), and a run of the comment would take the stopped review's chat delivery as its own,
// so the gate refuses it. Nothing delivered the comment, and the newer review waited behind it too. The comment must
// reach the agent in a run of its own that does not carry the stopped review's delivery, with no card, and the stopped
// review must never run again. Real PostgreSQL, the real deferred-wake and assigned-work passes, the real recovery
// worker sweep and the real run-dispatch gate.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a person's comment saved behind a superseded review (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("superseded-review-input-handoff-");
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


  /** A person's board comment on the task, saved as the issue comment route saves its wake (routes/issues.ts). */
  const personComment = async (f: Seeded, at: Date) => {
    const commentId = randomUUID();
    await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: "person", body: "Also check the migration order.", createdAt: at });
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation",
      triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: "person", createdAt: at, requestedAt: at,
      payload: { issueId: f.issueId, commentId, mutation: "comment", executionWait: { reason: "execution_recovery", recoveryActionId: f.actionId },
        _paperclipWakeContext: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId, wakeCommentId: commentId, wakeCommentIds: [commentId] } } }).returning();
    return { commentId, wakeId: wake!.id };
  };
  /** The passes that start work by themselves, then the gate on each run they queued, as dispatch would. */
  const passes = async (f: Seeded) => {
    const outcomes: Array<{ runId: string; outcome: string; wakeCommentIds: unknown }> = [];
    for (let i = 0; i < 3; i++) {
      closeProcessRunAdmission();
      try {
        const heartbeat = heartbeatService(db);
        await heartbeat.resumeDeferredExecutionReceipts({});
        await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      } finally { resetProcessRunAdmissionForTests(); }
      await sweep();
      const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        eq(heartbeatRuns.status, "queued"), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`));
      for (const run of queued) {
        const result = await gate(f, run.id);
        outcomes.push({ runId: run.id, outcome: result.outcome, wakeCommentIds: run.contextSnapshot?.wakeCommentIds });
        // A run that may start is the task's: it holds the task until it finishes (here, at once).
        if (result.outcome === "not_stale") await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
          .where(eq(heartbeatRuns.id, run.id));
      }
    }
    return outcomes;
  };

  it.each(["before", "after"] as const)(
    "delivers a person's comment saved %s the stop in a run of its own, never on the stopped review's delivery", async when => {
      const f = await seed({ retired: false });
      const finishedAt = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.finishedAt!;
      const { commentId, wakeId } = await personComment(f, new Date(finishedAt.getTime() + (when === "before" ? -60_000 : 60_000)));
      const outcomes = await passes(f);
      // The comment's run passes the gate, carrying the comment.
      const delivered = outcomes.filter(entry => entry.outcome === "not_stale"
        && Array.isArray(entry.wakeCommentIds) && entry.wakeCommentIds.includes(commentId));
      expect(delivered).toHaveLength(1);
      const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakeId));
      expect(wake!.runId).toBe(delivered[0]!.runId);
      // It is not a continuation of the stopped review: no retry of it, no previous run, no sources from it.
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, delivered[0]!.runId));
      expect(run!.retryOfRunId).toBeNull();
      expect(JSON.stringify(run!.contextSnapshot)).not.toContain(f.runId);
      // Its identity, as the heartbeat initializes it when the run starts: the task's continuation identity is the stopped
      // review's, and the run does not take it as its parent, so its reply goes to the board, never to the stopped review's
      // GitHub delivery.
      const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      const [inherited] = await db.select().from(runIdentityContexts).where(eq(runIdentityContexts.id, task!.continuationIdentityContextId!));
      expect(inherited!.runId).toBe(f.runId);
      await initializeRunIdentity(db, { companyId: f.companyId, runId: run!.id, responsibleUserId: null, issueId: f.issueId,
        messageIds: [commentId], cause: "issue_commented",
        parentContextId: await inheritableIdentityParent(db, { companyId: f.companyId, runId: run!.id, issueId: f.issueId,
          contextId: task!.continuationIdentityContextId }) });
      const [identity] = await db.select().from(runIdentityContexts).where(eq(runIdentityContexts.runId, run!.id));
      // No chat message of its own (a board comment) and no parent: the run has no chat source at all.
      expect(identity).toMatchObject({ messageId: null, parentContextId: null });
      // Delivered once: no second run carries the comment.
      expect(outcomes.filter(entry => Array.isArray(entry.wakeCommentIds) && entry.wakeCommentIds.includes(commentId))).toHaveLength(1);
      // The hold settled as superseded; the stopped review never ran again; no card.
      expect((await hold(f)).evidence).toMatchObject({ automaticRecovery: { replay: "superseded" } });
      const carryOn = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        eq(heartbeatRuns.retryOfRunId, f.runId)));
      expect(carryOn).toEqual([]);
      await noCards(f);
    }, 180_000);

  it("control: a review a person stopped in Pi stays the person's to continue: their later comment continues it, as before", async () => {
    const f = await seed({ retired: false, personStop: "confirmed" });
    const finishedAt = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.finishedAt!;
    const { commentId } = await personComment(f, new Date(finishedAt.getTime() + 60_000));
    const outcomes = await passes(f);
    const carried = outcomes.filter(entry => Array.isArray(entry.wakeCommentIds) && entry.wakeCommentIds.includes(commentId));
    expect(carried).toHaveLength(1);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, carried[0]!.runId));
    expect(run!.contextSnapshot).toMatchObject({ explicitUserContinuation: { previousRunId: f.runId } });
    expect((await hold(f)).evidence.supersededReview).toBeUndefined();
  }, 180_000);

  it("work without a message of its own still yields behind the settled hold, so it never runs on the stopped review's identity", async () => {
    const f = await seed({ retired: false });
    const finishedAt = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.finishedAt!;
    await personComment(f, new Date(finishedAt.getTime() - 60_000));
    await passes(f);
    expect((await hold(f)).evidence).toMatchObject({ automaticRecovery: { replay: "superseded" } });
    const sweepRun = randomUUID();
    await db.insert(heartbeatRuns).values({ id: sweepRun, companyId: f.companyId, agentId: f.agentId, status: "queued",
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_continuation_needed" } });
    await db.update(issues).set({ executionRunId: sweepRun }).where(eq(issues.id, f.issueId));
    expect(await gate(f, sweepRun)).toMatchObject({ outcome: "cancelled", errorCode: "execution_reconciliation_required" });
    // Only a person's board comment drops the inherited identity; other work inherits as before, and the gate keeps it
    // from running behind the settled hold.
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(await inheritableIdentityParent(db, { companyId: f.companyId, runId: sweepRun, issueId: f.issueId,
      contextId: task!.continuationIdentityContextId })).toBe(task!.continuationIdentityContextId);
  }, 180_000);
});
