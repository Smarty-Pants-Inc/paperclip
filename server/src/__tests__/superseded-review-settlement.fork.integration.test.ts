import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, chatActions, chatConversations, chatDeliveries, chatEndpoints, chatGitHubReviews, companies, companyMemberships, createDb,
  heartbeatRunEvents, issueComments, toolApplications, toolConnections, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions, issues,
  nativeRunFinalizations, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { createSystemRecovery } from "../services/system-recovery-state.js";
import { reconcileRetainedWorkspaces, recoverRetainedWorkspace, retainedWorkspaceCandidates } from "../services/workspace-recovery.js";
import { adoptHistoricalWorkspaceRecoveries } from "../services/workspace-recovery-backfill.js";
import { executionProjectionsForRuns } from "../services/execution-projection.js";
import { getExecutionBlocker } from "../services/execution-blocker.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { heartbeatService, shouldAutoCheckoutIssueForWake } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { admitExplicitNativeContinuation } from "../services/explicit-native-continuation.js";
import { createDurableChatWakeupRequest } from "../services/durable-chat-wakeup.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";

// A GitHub review the SERVER superseded while its workspace was only prepared, whose prepared epoch the workspace already set
// aside: the recovery worker settles its hold with nothing to recover. Driven the way production drives it: the hold as the
// run's no-replay settlement first writes it, the worker adopting it (initial preservation) and finding it (discovery), then
// the wake passes, the assigned-work sweep and the heartbeat's own checkout of any run they start.
// - A person who described the block keeps it: no automatic work starts on the task, and its checkout never clears it.
// - A settled hold leaves the worker: it is never selected, scheduled or attempted again.
// - What the settlement shares with the following-work settlement (one guard): a write whose outcome is unknown, or a
//   person's input waiting behind the task, keeps the hold; the settled hold refuses any replay of the stopped review.
// Real PostgreSQL.
const support = await getEmbeddedPostgresTestSupport();

const PERSON = "superseded-review-person";

describe.skipIf(!support.supported)("a superseded review's settlement, through the recovery worker and checkout", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("superseded-review-settlement-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seed(source: "superseded_review" | "failed" = "superseded_review",
    options: { retired?: boolean; stoppedBy?: "person"; turnStarted?: boolean; savedByRun?: boolean | "initial";
      personStop?: "confirmed" | "pending"; adopted?: boolean; uncertainWrite?: boolean } = {}) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), earlierRunId = randomUUID();
    const workspaceId = randomUUID(), leaseId = randomUUID(), snapshotId = randomUUID(), actionId = randomUUID();
    const providerLeaseId = `bx_${runId.slice(0, 8)}`;
    const remoteCwd = `/home/user/paperclip-workspace/.paperclip-workspaces/${workspaceId}-3-${leaseId}`;
    const finishedAt = new Date(Date.now() - 2 * 3_600_000);
    await db.insert(authUsers).values({ id: PERSON, name: "Person", email: "person@superseded-review.example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    await db.insert(companies).values({ id: companyId, name: "Dead owner", issuePrefix: `D${companyId.replaceAll("-", "").slice(0, 7)}`,
      defaultResponsibleUserId: "responsible-user", defaultDecisionOwnerUserId: PERSON });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer", adapterType: "paperclip_runner", status: "idle",
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the change", status: "blocked", assigneeAgentId: agentId,
      blockedTransitionAt: finishedAt });
    const [environment] = await db.insert(environments).values({ name: `env-${runId}`, driver: "sandbox" }).returning();
    // The last committed save, written by an earlier run.
    await db.insert(heartbeatRuns).values({ id: earlierRunId, companyId, agentId, issueId, nativeIssueId: issueId, status: "succeeded",
      runtimeMode: "native", contextSnapshot: { issueId }, createdAt: new Date(finishedAt.getTime() - 3_600_000),
      finishedAt: new Date(finishedAt.getTime() - 3_000_000) });
    await db.insert(executionWorkspaces).values({ id: workspaceId, companyId, sourceIssueId: issueId, mode: "isolated_workspace",
      strategyType: "git_worktree", name: "Task workspace", providerType: "cloud_sandbox",
      metadata: options.retired
        // The run's prepared epoch 3 was set aside (its files kept under the abandoned-epoch receipt) and the workspace moved on to epoch 4.
        ? { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 4, dirty: false, source: { kind: "empty" },
            location: { leaseId, providerLeaseId, remoteCwd, environmentId: environment!.id }, snapshotId, writerRunId: null },
          remoteWorkspaceAbandonedEpochs: [{ schema: "paperclip.remote-workspace-abandoned-epoch.v1", epoch: 3, runId, snapshotId,
            location: { leaseId, providerLeaseId, remoteCwd, environmentId: environment!.id }, abandonedAt: finishedAt.toISOString(),
            retainUntil: new Date(Date.now() + 7 * 86_400_000).toISOString() }] }
        : { remoteWorkspace: { schema: "paperclip.remote-workspace.v1", epoch: 3, dirty: true, source: { kind: "empty" },
          location: { leaseId, providerLeaseId, remoteCwd, environmentId: environment!.id }, snapshotId, writerRunId: runId } } });
    const [save] = await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId,
      heartbeatRunId: earlierRunId, issueId, phase: "remote_workspace_snapshot", status: "succeeded",
      metadata: { boundary: "final", epoch: 2, snapshotId } }).returning();
    await db.insert(executionWorkspaceSnapshots).values({ id: snapshotId, companyId, executionWorkspaceId: workspaceId,
      sourceOperationId: save!.id, sourceRunId: earlierRunId, generation: 2, epoch: 2, status: "committed",
      objectKey: `${companyId}/workspace-snapshots/${workspaceId}/${snapshotId}/archive`, sha256: "a".repeat(64), byteSize: 4096,
      key: { kind: "fixture" }, manifestDigest: "d".repeat(64) });
    // The source run: native, stopped, its remote workspace still `prepared`. No finalization owner holds it.
    const sourceStatus = source === "superseded_review" ? { status: "cancelled" as const, errorCode: "github_review_superseded" }
      : { status: "failed" as const, errorCode: "native_provider_overloaded" };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, ...sourceStatus,
      runtimeMode: "native", contextSnapshot: { issueId },
      createdAt: new Date(finishedAt.getTime() - 600_000), startedAt: new Date(finishedAt.getTime() - 590_000), finishedAt,
      // The retention that opened the hold pinned the run's files (recordRequiredWorkspaceRestoreFailure). The server's
      // supersession is an expected control-plane cancellation by the system; a person's Stop names the person.
      resultJson: { ...(source === "superseded_review" ? { cancellation: { source: options.stoppedBy ? "operator" : "control_plane", expected: true,
          initiator: options.stoppedBy ? { type: "user", id: "responsible-user" } : { type: "system" },
          reason: "A newer review replaced this one", recordedAt: finishedAt.toISOString() },
          ...(options.stoppedBy ? { cancelledByActorType: "user", cancelledByUserId: "responsible-user" } : {}) } : {}),
        // A person's Stop pressed in Pi is recorded on its own (native-person-stop-delivery.ts): confirmed, or a press still settling.
        ...(options.personStop ? { personStop: { requestedAt: finishedAt.toISOString(), userId: PERSON,
          ...(options.personStop === "pending" ? { pending: [randomUUID()] } : {}) } } : {}),
        // A write the review made whose outcome is unknown (a tool receipt that never completed).
        ...(options.uncertainWrite ? { apiToolReceipts: { "receipt-1": { state: "started", toolName: "github.create_review" } } } : {}),
        workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] } },
      runnerProfileJson: { mode: "native", remoteWorkspace: { schema: "paperclip.remote-workspace-run.v1", workspaceId, leaseId,
        providerLeaseId, remoteCwd, epoch: 3, state: "prepared", snapshotId } } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure" });
    // A review that saved its workspace: its own save at a run boundary ('final'). A first review's workspace also has the
    // 'initial' seed its preparation wrote, which is not the review's work.
    if (options.savedByRun) await db.insert(workspaceOperations).values({ companyId, executionWorkspaceId: workspaceId,
      heartbeatRunId: runId, issueId, phase: "remote_workspace_snapshot", status: "succeeded",
      metadata: { boundary: options.savedByRun === "initial" ? "initial" : "final", epoch: 3 } });
    // A review that started its turn (a turn is not a save).
    if (options.turnStarted) await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "turn.started",
      sourceEventId: `${runId}:1`, payload: { prpEvent: { turnId: "turn-1" } } });
    // The source sandbox is destroyed, with its provider receipt.
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, heartbeatRunId: runId, executionWorkspaceId: workspaceId,
      environmentId: environment!.id, provider: "sandbox-test", providerLeaseId, status: "expired", leasePolicy: "reuse_by_environment",
      releasedAt: finishedAt, cleanupStatus: "success",
      metadata: { remoteCwd, pendingCleanupInFlight: false, remoteExecutionTermination: { schema: "paperclip.remote-termination.v1",
        companyId, runId, leaseId, provider: "sandbox-test", providerLeaseId, state: "destroyed", confirmedAt: finishedAt.toISOString() } } });
    // The retained-file hold: its source can never be verified, and saved-work recovery is exhausted.
    const system = options.retired ? createSystemRecovery(runId)
      : { ...createSystemRecovery(runId), phase: "verify_execution", state: "exhausted", attempts: 6, retriesUsed: 5,
        failure: { code: "source_unavailable", retryClass: "service_required", evidenceFingerprint: "f".repeat(64) } };
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${runId}`, status: "resolved", outcome: "blocked",
      ownerType: "system", nextAction: "Recovering saved work…", resolvedAt: finishedAt, createdAt: finishedAt,
      evidence: { runId, originalFailureCode: sourceStatus.errorCode, workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [leaseId] },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked", actionOutcome: "unknown",
          recordedAt: finishedAt.toISOString() },
        ...(options.adopted === false ? {} : { systemRecovery: system }),
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "blocked", stage: "verifying_source",
          attempt: 6, attemptLimit: 6, retryable: false, requestIds: [] } } });
    return { companyId, issueId, runId, actionId };
  }


  const runtime = () => environmentRuntimeService(db, { drivers: [] });
  // The worker's own sweep: it adopts holds that have no recovery yet, finds the due ones and recovers each.
  const sweep = async () => {
    const work = await reconcileRetainedWorkspaces(db, runtime(), async () => {});
    await Promise.all(work ?? []);
  };
  // Whether the worker would select this hold: its unfinished lane, its obligations lane and its ordinary lane.
  const selected = async (f: Awaited<ReturnType<typeof seed>>) => {
    const lanes = await Promise.all([retainedWorkspaceCandidates(db, undefined, true), retainedWorkspaceCandidates(db, undefined, false, true),
      retainedWorkspaceCandidates(db)]);
    return lanes.map(rows => rows.some(row => row.action.id === f.actionId));
  };
  // The runs that start by themselves (the wake passes and the assigned-work sweep, as the scheduler runs them), each taken
  // through the heartbeat's own automatic checkout, as it would be when it executes.
  const runsAndCheckouts = async (f: Awaited<ReturnType<typeof seed>>) => {
    closeProcessRunAdmission();
    try {
      const heartbeat = heartbeatService(db);
      for (let i = 0; i < 2; i++) {
        await heartbeat.resumeDeferredExecutionReceipts({});
        await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      }
    } finally { resetProcessRunAdmissionForTests(); }
    const queued = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued"),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`));
    for (const run of queued) {
      const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
      if (!shouldAutoCheckoutIssueForWake({ contextSnapshot: run.contextSnapshot, issueStatus: task!.status,
        issueAssigneeAgentId: task!.assigneeAgentId, issueExecutionState: task!.executionState, isDependencyReady: true, agentId: run.agentId })) continue;
      await issueService(db).checkout(f.issueId, run.agentId, ["todo", "backlog", "blocked"], run.id, { companyId: f.companyId }).catch(() => null);
    }
    return queued;
  };
  // The replacement review the Stop queued, saved behind the hold: it waits on that hold (its execution wait names it).
  const replacementWaiting = async (f: Awaited<ReturnType<typeof seed>>) => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: run!.agentId, source: "assignment",
      triggerDetail: "system", reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId: f.issueId, executionWait: { reason: "execution_recovery", recoveryActionId: f.actionId },
        _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_assigned" } } });
  };
  const hold = async (f: Awaited<ReturnType<typeof seed>>) =>
    (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId)))[0]!;
  const task = async (f: Awaited<ReturnType<typeof seed>>) => (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!;

  // A person described the block after the run. The settlement keeps the block, and the hold keeps refusing automatic work
  // until the person acts: the replacement waiting behind it does not start, so no checkout clears the person's description.
  it("never-OK: a person's later description of the block holds a waiting replacement through the passes and checkout", async () => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    const described = { owner: { userId: PERSON }, action: "Confirm the reviewer before it runs again" };
    await db.update(issues).set({ unblockDescriptor: described }).where(eq(issues.id, f.issueId));
    await sweep();
    const queued = await runsAndCheckouts(f);
    const after = await task(f);
    expect({ settled: (await hold(f)).evidence.supersededReviewSettlement !== undefined, started: queued.length, task: after.status,
      descriptor: after.unblockDescriptor }).toEqual({ settled: true, started: 0, task: "blocked", descriptor: described });
    // The person's own message still continues the task.
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: PERSON, body: "Go ahead with the newer review.", createdAt: new Date() });
    closeProcessRunAdmission();
    try {
      await heartbeatService(db).wakeup(run!.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: PERSON,
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } });
    } finally { resetProcessRunAdmissionForTests(); }
    const continued = await runsAndCheckouts(f);
    expect(continued.map(row => row.contextSnapshot?.wakeReason), "the person's message starts its run").toContain("issue_commented");
  }, 90_000);

  // The hold as the run's no-replay settlement first writes it: the worker adopts it (initial preservation, with the historical
  // source the backfill names), finds it and settles it. Once settled it leaves the worker: never selected, scheduled or
  // attempted again, and a worker that read it before the settlement cannot write over it.
  it("a settled hold leaves the worker: never selected, scheduled or attempted again", async () => {
    const f = await seed("superseded_review", { retired: true, adopted: false });
    await sweep();
    const settled = await hold(f);
    expect({ note: settled.resolutionNote, historical: settled.evidence.historicalWorkspaceSource !== undefined })
      .toEqual({ note: "superseded_review_nothing_to_recover", historical: true });
    expect(await selected(f), "the worker never selects it again (unfinished, obligations, ordinary)").toEqual([false, false, false]);
    await sweep();
    await sweep();
    const later = await hold(f);
    expect({ updatedAt: later.updatedAt.toISOString(), attempts: (later.evidence.systemRecovery as { attempts?: number }).attempts,
      owner: later.ownerType }).toEqual({ updatedAt: settled.updatedAt.toISOString(), attempts: 0, owner: "system" });
  }, 90_000);

  // The one guard both settlements share: a write the review made whose outcome is unknown keeps the reconciliation fence, so
  // nothing that follows can repeat it; the shortcut never settles that hold.
  it("never-OK: a review whose write has an unknown outcome is not settled as nothing to recover", async () => {
    const f = await seed("superseded_review", { retired: true, uncertainWrite: true });
    await sweep();
    expect({ note: (await hold(f)).resolutionNote, task: (await task(f)).status }).not.toEqual({ note: "superseded_review_nothing_to_recover", task: "todo" });
    expect((await hold(f)).evidence.supersededReviewSettlement, "no settlement receipt").toBeUndefined();
  }, 90_000);

  // Under a person's veto, a person's input saved behind the task is the worker's own obligation (it resumes that input); the
  // shortcut leaves the hold. Without a veto, the settlement keeps the block for that input (the next case).
  it("never-OK: under a person's veto, a person's input waiting behind the task keeps the hold for the worker", async () => {
    const f = await seed("superseded_review", { retired: true });
    await db.update(issues).set({ unblockDescriptor: { owner: { userId: PERSON }, action: "Confirm the reviewer before it runs again" } })
      .where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: PERSON, body: "Also check the tests.", createdAt: new Date() });
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: run!.agentId, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: PERSON, payload: { issueId: f.issueId, commentId: messageId, executionWait: { reason: "execution_recovery",
        recoveryActionId: f.actionId }, _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_commented",
        wakeCommentId: messageId, wakeCommentIds: [messageId] } } });
    await sweep();
    expect((await hold(f)).evidence.supersededReviewSettlement, "the shortcut leaves the hold to the worker").toBeUndefined();
  }, 90_000);

  // The settled hold refuses any replay of the stopped review. While the task stays blocked it keeps the fence (replay
  // blocked), exactly as under a person's veto, and its receipt says the block was kept for a person's message.
  it("the settled hold keeps the fence while the block stays, so nothing replays the stopped review", async () => {
    const f = await seed("superseded_review", { retired: true });
    await sweep();
    const settled = await hold(f);
    expect({ replay: (settled.evidence.automaticRecovery as { replay?: string; runId?: string } | undefined)?.replay,
      runId: (settled.evidence.automaticRecovery as { runId?: string } | undefined)?.runId,
      receipt: (settled.evidence.supersededReviewSettlement as { runId?: string } | undefined)?.runId,
      blockKept: (settled.evidence.supersededReviewSettlement as { blockKept?: boolean } | undefined)?.blockKept })
      .toEqual({ replay: "blocked", runId: f.runId, receipt: f.runId, blockKept: true });
  }, 90_000);

  // The settled hold after the worker's real adoption, as the person reads it: the run ledger's next action and the task's
  // blocker show the settlement, never the queued progress adoption wrote ("Recovering saved work…", which nothing would ever
  // finish), and no save is claimed. Under a person's veto the blocker names the message route.
  it("the run ledger and the task's blocker show the settlement, never 'Recovering saved work…'", async () => {
    const f = await seed("superseded_review", { retired: true, adopted: false });
    const described = { owner: { userId: PERSON }, action: "Confirm the reviewer before it runs again" };
    await db.update(issues).set({ unblockDescriptor: described }).where(eq(issues.id, f.issueId));
    await sweep();
    const ledger = (await executionProjectionsForRuns(db, f.companyId, [f.runId], new Date())).get(f.runId);
    const blocker = await getExecutionBlocker(db, f.companyId, f.issueId);
    const read = JSON.stringify({ ledger: ledger ?? null, blocker });
    expect({ settled: (await hold(f)).evidence.supersededReviewSettlement !== undefined, recovering: read.includes("Recovering saved work"),
      recovered: /"status":"recovered"/.test(read), nextAction: ledger?.nextAction ?? null })
      .toEqual({ settled: true, recovering: false, recovered: false, nextAction: expect.stringContaining("a message continues it") });
  }, 90_000);

  // A settled hold stays exactly as settled: the historical-source backfill, which runs at the start of every sweep, never
  // gives it a source again, even for a run that was never marked adopted.
  it("the backfill leaves a settled hold byte-equal", async () => {
    const f = await seed("superseded_review", { retired: true });
    await recoverRetainedWorkspace({ db, environmentRuntime: runtime(), companyId: f.companyId, issueId: f.issueId, runId: f.runId,
      actionId: f.actionId });
    const settled = await hold(f);
    expect(settled.evidence.supersededReviewSettlement, "settled").toBeDefined();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect((run!.resultJson as Record<string, unknown>).systemRecoveryAdoption, "the run was never marked adopted").toBeUndefined();
    await adoptHistoricalWorkspaceRecoveries(db);
    const after = await hold(f);
    expect({ evidence: after.evidence, status: after.status, updatedAt: after.updatedAt.toISOString() })
      .toEqual({ evidence: settled.evidence, status: settled.status, updatedAt: settled.updatedAt.toISOString() });
  }, 90_000);

  // The same for a hold the dispatch gate settled (its receipt is 'supersededReview'), which the worker never adopted: neither
  // of the backfill's lanes (holds with no recovery yet, runs never marked adopted) adopts it, so it never starts reading
  // "Recovering saved work…". Its run is still marked, so the backfill does not select it again.
  it("the backfill never adopts a hold the gate settled", async () => {
    const f = await seed("superseded_review", { retired: true, adopted: false });
    await db.update(issueRecoveryActions).set({ outcome: "cancelled", nextAction: "A newer review replaced this one.",
      evidence: sql`${issueRecoveryActions.evidence} || ${JSON.stringify({
        automaticRecovery: { policy: "preserve_without_replay_v1", runId: f.runId, replay: "superseded", actionOutcome: "unknown" },
        supersededReview: { runId: f.runId, outcome: "nothing_to_recover" } })}::jsonb` })
      .where(eq(issueRecoveryActions.id, f.actionId));
    const settled = await hold(f);
    expect(settled.evidence.systemRecovery, "never adopted").toBeUndefined();
    await adoptHistoricalWorkspaceRecoveries(db);
    const after = await hold(f);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const ledger = (await executionProjectionsForRuns(db, f.companyId, [f.runId], new Date())).get(f.runId);
    expect({ evidence: after.evidence, ownerType: after.ownerType, updatedAt: after.updatedAt.toISOString(),
      recovering: JSON.stringify(ledger ?? null).includes("Recovering saved work"),
      runMarked: (run!.resultJson as Record<string, unknown>).systemRecoveryAdoption !== undefined })
      .toEqual({ evidence: settled.evidence, ownerType: settled.ownerType, updatedAt: settled.updatedAt.toISOString(),
        recovering: false, runMarked: true });
  }, 90_000);

  // The replacement is gone by the settlement (its wake was refused or ended): lifting the block would leave the task with
  // nothing to run it, since the stopped review is never continued by itself. The block stays, naming the message route, and
  // the settlement says a message continues the task.
  it("with no replacement waiting, the block stays with the message route, and nothing runs by itself", async () => {
    const f = await seed("superseded_review", { retired: true });
    await sweep();
    const queued = await runsAndCheckouts(f);
    const after = await task(f);
    const settled = await hold(f);
    expect({ settled: settled.evidence.supersededReviewSettlement !== undefined, task: after.status, route: after.unblockDescriptor,
      started: queued.length, says: settled.nextAction })
      .toEqual({ settled: true, task: "blocked", route: { owner: "board", action: expect.stringMatching(/send a message/i) }, started: 0,
        says: expect.stringContaining("a message continues it") });
  }, 90_000);

  // A replacement waiting behind the hold (the live shape) does not lift the block: the settlement keeps it with the message
  // route, and the replacement waits behind it like any other automatic work. A person's message continues the task.
  it("never-OK: with a replacement waiting, the block stays with the message route; a person's message continues the task", async () => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    await sweep();
    const queued = await runsAndCheckouts(f);
    const after = await task(f);
    expect({ settled: (await hold(f)).evidence.supersededReviewSettlement !== undefined, task: after.status, route: after.unblockDescriptor,
      started: queued.length })
      .toEqual({ settled: true, task: "blocked", route: { owner: "board", action: expect.stringMatching(/send a message/i) }, started: 0 });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: PERSON, body: "Please review the latest head.", createdAt: new Date() });
    closeProcessRunAdmission();
    try {
      await heartbeatService(db).wakeup(run!.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: PERSON,
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } });
    } finally { resetProcessRunAdmissionForTests(); }
    const continued = await runsAndCheckouts(f);
    expect(continued.map(row => row.contextSnapshot?.wakeReason), "the person's message starts its run").toContain("issue_commented");
  }, 90_000);

  // A person's message saved before the review was stopped, waiting behind the hold: the block was kept for exactly that
  // message, so it continues the task, once, and is never told to send a new one.
  it("never-OK: a person's message saved before the block runs once and continues the task", async () => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    // Written while the review ran, before its Stop and the block; its wake reaches admission before the settlement, so the
    // admission saves it behind the hold (the production path's own receipt).
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: PERSON, body: "Also check the tests.", createdAt: new Date(run!.finishedAt!.getTime() - 60_000) });
    closeProcessRunAdmission();
    try {
      await heartbeatService(db).wakeup(run!.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: PERSON,
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } });
    } finally { resetProcessRunAdmissionForTests(); }
    const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.requestedByActorType, "user")));
    expect({ status: saved?.status, started: (await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.status, "queued")))).length }, "saved behind the hold before the settlement").toEqual({ status: "deferred_issue_execution", started: 0 });
    for (let i = 0; i < 3; i++) await sweep();
    const queued = await runsAndCheckouts(f);
    const again = await runsAndCheckouts(f);
    expect({ reasons: queued.map(row => row.contextSnapshot?.wakeReason), carries: queued.map(row => row.contextSnapshot?.wakeCommentId ?? null),
      later: again.length, task: (await task(f)).status })
      .toEqual({ reasons: ["issue_commented"], carries: [messageId], later: 1, task: "in_progress" });
  }, 120_000);

  // The automatic GitHub review that replaced the stopped one: its wake is the review policy's own saved chat receipt (the
  // inbound wakeup action whose delivery has a review receipt, as the inbound path writes them), acting as the policy's
  // responsible user and written before the Stop. It never passes the kept block as a person's message. The same receipt
  // without a review receipt is a linked person's own GitHub message, and it continues the task even though it is older
  // than the Stop. Through the wake queue's own admission call (heartbeat/queue.ts: a durable chat request is admitted as
  // issue_commented).
  it("never-OK: the automatic GitHub review is not admitted through the kept block; a linked person's GitHub message is", async () => {
    const f = await seed("superseded_review", { retired: true });
    await sweep();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const responsible = "responsible-user";
    // The task's GitHub endpoint, as the inbound path's rows name it.
    const [application] = await db.insert(toolApplications).values({ companyId: f.companyId, applicationKey: `github-${randomUUID()}`,
      name: "GitHub", type: "mcp_http", status: "active" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId: f.companyId, applicationId: application!.id, name: "GitHub",
      uid: `github-${randomUUID()}`, transport: "mcp_remote", status: "active", enabled: true }).returning();
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId: f.companyId, connectionId: connection!.id, provider: "github",
      publicId: `github-${randomUUID()}`, assignedAgentId: run!.agentId }).returning();
    const endpointId = endpoint!.id;
    const [conversation] = await db.insert(chatConversations).values({ companyId: f.companyId, endpointId, issueId: f.issueId,
      externalConversationId: "paperclipai/paperclip#418", externalLabel: "paperclipai/paperclip#418" }).returning();
    const conversationId = conversation!.id;
    await db.insert(authUsers).values({ id: responsible, name: "Responsible", email: "responsible@superseded-review.example.invalid",
      createdAt: new Date(), updatedAt: new Date() }).onConflictDoNothing();
    const admit = async (automatic: boolean) => {
      const commentId = randomUUID(), deliveryId = randomUUID(), providerEventId = `github-${randomUUID()}`;
      await db.insert(issueComments).values({ id: commentId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
        authorUserId: responsible, body: automatic ? "Review pull request #418 at its newest head." : "Please also check the tests.",
        createdAt: new Date(run!.finishedAt!.getTime() - 60_000) });
      await db.insert(chatDeliveries).values({ id: deliveryId, companyId: f.companyId, endpointId, conversationId,
        providerEventId, deduplicationKey: providerEventId, eventKind: "message", normalizedEvent: {}, state: "processed",
        receivedAt: new Date(run!.finishedAt!.getTime() - 60_000) });
      const request = createDurableChatWakeupRequest({ id: randomUUID(), companyId: f.companyId, agentId: run!.agentId, issueId: f.issueId,
        commentId, requestedByActorType: "user", requestedByActorId: responsible, requestedAt: new Date(run!.finishedAt!.getTime() - 60_000),
        resumeDeferred: true, authorize: async () => {} });
      await db.insert(chatActions).values({ id: request.id, companyId: f.companyId, endpointId, deliveryId, conversationId,
        kind: "inbound_wakeup", providerActionId: `inbound_wakeup:${deliveryId}`, status: "processed",
        payload: { version: 1, issueId: f.issueId, agentId: run!.agentId, commentId, sessionGeneration: 0,
          requestedByActorType: "user", requestedByActorId: responsible } });
      if (automatic) await db.insert(chatGitHubReviews).values({ companyId: f.companyId, endpointId, issueId: f.issueId,
        repositoryId: "97531", repository: "paperclipai/paperclip", pullNumber: 418, headSha: "f".repeat(40), deliveryId,
        configurationRevision: 1, policySnapshot: {} as never, event: {} as never, state: "queued" });
      await db.insert(agentWakeupRequests).values({ id: request.id, companyId: f.companyId, agentId: run!.agentId, source: "assignment",
        triggerDetail: "system", reason: "External chat message received", status: "deferred_issue_execution",
        requestedByActorType: "user", requestedByActorId: responsible, idempotencyKey: request.idempotencyKey,
        payload: { issueId: f.issueId, mutation: "comment", wakeCommentId: commentId,
          executionWait: { reason: "execution_recovery", recoveryActionId: f.actionId },
          _paperclipWakeContext: { issueId: f.issueId, source: "chat:github", wakeCommentId: commentId, wakeCommentIds: [commentId],
            chatConversationId: conversationId } } });
      const refusals: string[] = [];
      const admitted = await db.transaction(async tx => {
        await tx.select().from(issues).where(eq(issues.id, f.issueId)).for("update");
        return admitExplicitNativeContinuation({ db: tx as unknown as typeof db, companyId: f.companyId, issueId: f.issueId,
          agentId: run!.agentId, actorType: "user", actorId: responsible, reason: "issue_commented", commentId, successorRunId: randomUUID(),
          durableChatRequest: request, dryRun: true, onBlocked: reason => refusals.push(reason) });
      });
      return { admitted: admitted !== null, refusals };
    };
    expect(await admit(true), "the automatic review waits behind the kept block").toEqual({ admitted: false, refusals: ["superseded_review_block_kept"] });
    expect(await admit(false), "a linked person's GitHub message continues the task").toEqual({ admitted: true, refusals: [] });
    expect({ task: (await task(f)).status, route: (await task(f)).unblockDescriptor })
      .toEqual({ task: "blocked", route: { owner: "board", action: expect.stringMatching(/send a message/i) } });
  }, 120_000);

  // With no replacement, the settled review is the task's outcome, not a failure to retry: Retry names the stopped review as
  // its source run, so it would run that review again. The task's view offers no Retry, and a Retry request is refused; a
  // person's message still continues the task.
  it("no Retry is offered or admitted for a settled superseded review; the message route stays", async () => {
    const f = await seed("superseded_review", { retired: true });
    await sweep();
    const presentation = await taskInterruptionPresentation(db, await task(f));
    const retried = await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: PERSON,
      idempotencyKey: `retry-${f.runId}`, observedRunId: f.runId }).then(result => ({ accepted: result.accepted, code: null as string | null }),
      (error: { details?: { code?: string } }) => ({ accepted: false, code: error.details?.code ?? "refused" }));
    expect({ offered: Boolean(presentation?.canRetry), failed: presentation?.state === "failed", retried,
      route: (await task(f)).unblockDescriptor })
      .toEqual({ offered: false, failed: false, retried: { accepted: false, code: "task_retry_superseded_review" },
        route: { owner: "board", action: expect.stringMatching(/send a message/i) } });
  }, 90_000);
});
