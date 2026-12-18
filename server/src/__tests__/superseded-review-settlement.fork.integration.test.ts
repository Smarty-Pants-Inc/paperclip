import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, issueComments, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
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
import { recordDeferredChatWakeDecline } from "../services/durable-chat-wakeup.js";
import { taskInterruptionPresentation } from "../services/task-interruption-presentation.js";
import { requestTaskRetry } from "../services/task-retry.js";
import { heartbeatService, shouldAutoCheckoutIssueForWake } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { issueTreeControlService } from "../services/issue-tree-control.js";

// A GitHub review the SERVER superseded while its workspace was only prepared, whose prepared epoch the workspace already set
// aside: the recovery worker settles its hold with nothing to recover. Driven the way production drives it: the hold as the
// run's no-replay settlement first writes it, the worker adopting it (initial preservation) and finding it (discovery), then
// the wake passes, the assigned-work sweep and the heartbeat's own checkout of any run they start.
// - A person who described the block keeps it: no automatic work starts on the task, and its checkout never clears it.
// - A settled hold leaves the worker: it is never selected, scheduled or attempted again.
// - What the settlement shares with the following-work settlement (one guard): a write whose outcome is unknown keeps the
//   hold; a person's waiting comment does not (it runs as work of its own); the settled hold refuses any replay.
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

  // A person's input saved behind the task is the worker's own obligation (it resumes that input); the shortcut leaves the hold.
  // A person's input saved behind the task: the worker resumes input only by continuing the stopped run, which a superseded
  // review never is, so it no longer keeps the hold; the settlement leaves the comment saved for ordinary admission, which
  // runs it as work of its own (superseded-review-input-handoff).
  it("a person's input waiting behind the task no longer keeps the hold; the comment stays saved for its own run", async () => {
    const f = await seed("superseded_review", { retired: true });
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
    expect((await hold(f)).evidence.supersededReviewSettlement, "the settlement takes the hold").toBeDefined();
    const [saved] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.payload}->>'commentId' = ${messageId}`));
    expect(saved!.status, "the comment stays saved").toBe("deferred_issue_execution");
  }, 90_000);

  // The settled hold refuses any replay of the stopped review: its marker is the one the following-work settlement reads.
  it("the settled hold names the stopped review as superseded, so nothing replays it", async () => {
    const f = await seed("superseded_review", { retired: true });
    await sweep();
    const settled = await hold(f);
    expect({ replay: (settled.evidence.automaticRecovery as { replay?: string; runId?: string } | undefined)?.replay,
      runId: (settled.evidence.automaticRecovery as { runId?: string } | undefined)?.runId,
      receipt: (settled.evidence.supersededReviewSettlement as { runId?: string } | undefined)?.runId })
      .toEqual({ replay: "superseded", runId: f.runId, receipt: f.runId });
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

  // Control: with the replacement waiting (the live shape), the block is lifted and only the replacement runs.
  it("with the replacement waiting, the block is lifted and only the replacement runs", async () => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    await sweep();
    const queued = await runsAndCheckouts(f);
    expect({ settled: (await hold(f)).evidence.supersededReviewSettlement !== undefined, route: (await task(f)).unblockDescriptor,
      started: queued.map(run => run.contextSnapshot?.wakeReason) })
      .toEqual({ settled: true, route: null, started: ["issue_assigned"] });
  }, 90_000);

  // The replacement's wake can still be refused for good after the settlement lifted the block: its conversation moved on,
  // and the deferred wake's admission settles the decline as skipped (durable-chat-wakeup.ts). The task must not be left with
  // nothing to run it: the named wait comes back.
  it("a replacement refused for good after the settlement brings the named wait back", async () => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    await sweep();
    expect((await task(f)).status, "lifted for the waiting replacement").toBe("todo");
    const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      eq(agentWakeupRequests.status, "deferred_issue_execution"), sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`));
    await recordDeferredChatWakeDecline(db, { companyId: f.companyId, issueId: f.issueId, requestId: wake!.id },
      { settle: "authority_conversation_binding" });
    const after = await task(f);
    expect({ status: after.status, route: after.unblockDescriptor, started: (await runsAndCheckouts(f)).length })
      .toEqual({ status: "blocked", route: { owner: "board", action: expect.stringMatching(/send a message/i) }, started: 0 });
  }, 90_000);

  // Every other way the recorded replacement can end without a run must bring the named wait back too, durably (the worker's
  // sweep reconciles it). A board Pause cancels the runless replacement, and Resume without waking agents does not recreate it.
  it("a replacement a board Pause cancelled, resumed without waking agents, brings the named wait back", async () => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    await sweep();
    expect((await task(f)).status, "lifted for the waiting replacement").toBe("todo");
    const tree = issueTreeControlService(db);
    const actor = { actorType: "user" as const, actorId: PERSON, userId: PERSON };
    // The board's Pause, as its route makes it: the hold, then the runless wakes under it cancelled.
    const paused = await tree.createHold(f.companyId, f.issueId, { mode: "pause", actor });
    await tree.cancelUnclaimedWakeupsForTree(f.companyId, f.issueId, "Cancelled because an active subtree pause hold was created");
    await tree.releaseHold(f.companyId, f.issueId, paused.hold.id, { actor, reason: "Resume without waking agents" });
    await sweep();
    const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`));
    const after = await task(f);
    expect({ replacement: wake?.status, status: after.status, route: after.unblockDescriptor, started: (await runsAndCheckouts(f)).length })
      .toEqual({ replacement: "cancelled", status: "blocked", route: { owner: "board", action: expect.stringMatching(/send a message/i) }, started: 0 });
  }, 90_000);

  // A crash between a refusal's commit and anything after it: the replacement is settled as skipped, and nothing else ran.
  // The worker's sweep still brings the named wait back.
  it("a replacement refused just before a crash brings the named wait back on the worker's next sweep", async () => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    await sweep();
    expect((await task(f)).status, "lifted for the waiting replacement").toBe("todo");
    // The refusal's own commit (durable-chat-wakeup.ts records a decline for good this way), and then the process is gone.
    await db.update(agentWakeupRequests).set({ status: "skipped", finishedAt: new Date(), error: "authority_conversation_binding",
      updatedAt: new Date() }).where(and(eq(agentWakeupRequests.companyId, f.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`));
    await sweep();
    const after = await task(f);
    expect({ status: after.status, route: after.unblockDescriptor, started: (await runsAndCheckouts(f)).length })
      .toEqual({ status: "blocked", route: { owner: "board", action: expect.stringMatching(/send a message/i) }, started: 0 });
  }, 90_000);

  // The wake queue fails the replacement when its agent can no longer be invoked. The task is never left in To do with
  // nothing to run it: the assignee check blocks it.
  it("never-OK: a replacement the wake queue failed never leaves the task in To do with nothing to run it", async () => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    await sweep();
    expect((await task(f)).status, "lifted for the waiting replacement").toBe("todo");
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await db.update(agents).set({ status: "terminated" }).where(eq(agents.id, run!.agentId));
    await runsAndCheckouts(f);
    await sweep();
    const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${f.issueId}`));
    expect({ replacement: wake?.status, status: (await task(f)).status }).toEqual({ replacement: "failed", status: "blocked" });
  }, 90_000);

  // After the lift, a person blocks the task again and describes the block while the replacement still waits. That is the
  // person's veto, as one made before the settlement is: the replacement waits behind it, and its admission and checkout
  // never erase the block or its description. The person's own message still continues the task.
  it("never-OK: a person's block after the lift holds the waiting replacement through the passes and checkout", async () => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    await sweep();
    expect((await task(f)).status, "lifted for the waiting replacement").toBe("todo");
    const described = { owner: { userId: PERSON }, action: "Hold the newer review until I check the reviewer" };
    await db.update(issues).set({ status: "blocked", unblockDescriptor: described, blockedTransitionAt: new Date(), updatedAt: new Date() })
      .where(eq(issues.id, f.issueId));
    const queued = await runsAndCheckouts(f);
    await sweep();
    const after = await task(f);
    expect({ started: queued.length, task: after.status, descriptor: after.unblockDescriptor })
      .toEqual({ started: 0, task: "blocked", descriptor: described });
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

  // #2621: the person's message runs as work of its own, never as a continuation of the stopped review, so it is the veto's
  // owner's own later message that lifts the later veto (a `supersededReview` receipt naming the comment). Anyone else's
  // message leaves the block, its description and the waiting replacement as they are.
  it.each(["owner", "another person"] as const)("never-OK: only the veto's owner's own message lifts a later veto (%s)", async who => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    await sweep();
    const described = { owner: { userId: PERSON }, action: "Hold the newer review until I check the reviewer" };
    await db.update(issues).set({ status: "blocked", unblockDescriptor: described, blockedTransitionAt: new Date(), updatedAt: new Date() })
      .where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const author = who === "owner" ? PERSON : "someone-else", messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: author, body: "Go ahead with the newer review.", createdAt: new Date() });
    closeProcessRunAdmission();
    try {
      await heartbeatService(db).wakeup(run!.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: author,
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } });
    } finally { resetProcessRunAdmissionForTests(); }
    const started = await runsAndCheckouts(f);
    await sweep();
    const [held] = await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, f.companyId),
      eq(issueRecoveryActions.sourceIssueId, f.issueId)));
    const receipt = (held!.evidence as Record<string, unknown>).supersededReview as Record<string, unknown> | undefined;
    /** The runs that carry a comment, and the comment's saved wake. */
    const delivery = async (commentId: string) => {
      const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        sql`${heartbeatRuns.contextSnapshot}->'wakeCommentIds' ? ${commentId}`));
      const [wake] = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, f.companyId),
        sql`${agentWakeupRequests.payload}->>'commentId' = ${commentId}`));
      return { runs: runs.map(row => row.id), wake: { status: wake?.status, runId: wake?.runId ?? null } };
    };
    if (who === "owner") {
      expect(started.map(row => row.contextSnapshot?.wakeReason)).toContain("issue_commented");
      expect(receipt).toMatchObject({ sourceRunId: f.runId, followingCommentId: messageId });
      // A run of its own: never a continuation of the stopped review.
      expect(started.every(row => row.retryOfRunId !== f.runId && !JSON.stringify(row.contextSnapshot).includes(f.runId))).toBe(true);
      // Delivered exactly once: one run carries the comment, its saved wake names that run, and more passes add none.
      const once = await delivery(messageId);
      await runsAndCheckouts(f);
      await sweep();
      expect(await delivery(messageId)).toEqual(once);
      expect(once.runs).toHaveLength(1);
      expect(once.wake.runId).toBe(once.runs[0]);
    } else {
      const after = await task(f);
      expect({ started: started.length, receipt, task: after.status, descriptor: after.unblockDescriptor })
        .toEqual({ started: 0, receipt: undefined, task: "blocked", descriptor: described });
      // Never dropped: the message waits as the task's deferred execution wake, behind the hold.
      expect(await delivery(messageId)).toEqual({ runs: [], wake: { status: "deferred_issue_execution", runId: null } });
      // Once the veto's owner unblocks the task, the waiting message is delivered, once.
      await db.update(issues).set({ status: "todo", unblockDescriptor: null, updatedAt: new Date() }).where(eq(issues.id, f.issueId));
      await runsAndCheckouts(f);
      await sweep();
      await runsAndCheckouts(f);
      const delivered = await delivery(messageId);
      expect(delivered.runs).toHaveLength(1);
      expect(delivered.wake.runId).toBe(delivered.runs[0]);
    }
  }, 90_000);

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
