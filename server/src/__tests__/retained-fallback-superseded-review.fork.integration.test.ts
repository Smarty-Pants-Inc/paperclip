import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, createDb, heartbeatRunEvents, issueComments, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases, environments,
  executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, workspaceOperations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { environmentRuntimeService } from "../services/environment-runtime.js";
import { createSystemRecovery, readSystemRecovery } from "../services/system-recovery-state.js";
import { settleExhaustedRetainedHold } from "../services/workspace-recovery-fallback.js";
import { recoverRetainedWorkspace } from "../services/workspace-recovery.js";
import { heartbeatService } from "../services/heartbeat.js";
import { attentionRoutes } from "../routes/attention.js";
import { errorHandler } from "../middleware/index.js";
import { issueService } from "../services/issues.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";

// A native run's remote workspace is held by a retained-file hold whose source can never be verified, and its
// saved-work recovery is exhausted. The fallback continues the task from the last committed save. A GitHub review the
// system stopped as superseded must never be continued that way: a continuation could carry the old review's GitHub
// delivery to an old head. Its hold is settled with no continuation. When the SERVER superseded it while its workspace was only
// prepared (it saved nothing), that is no one's decision and there is nothing to keep, so its recovery is never handed to the
// board: the block stays with the message route, a person's message continues the task, and a replacement review waits behind
// the block like any other automatic work.
// A review a person stopped, or one that saved its workspace, keeps the block and names the message route.
// Real PostgreSQL; the production fallback entry, the wake passes and the heartbeat checkout.
const support = await getEmbeddedPostgresTestSupport();

const PERSON = "superseded-review-person";

describe.skipIf(!support.supported)("the retained-hold fallback for a superseded GitHub review", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("retained-fallback-superseded-review-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seed(source: "superseded_review" | "failed" = "superseded_review",
    options: { retired?: boolean; stoppedBy?: "person"; turnStarted?: boolean; savedByRun?: boolean | "initial";
      personStop?: "confirmed" | "pending" } = {}) {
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
        systemRecovery: system,
        workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "blocked", stage: "verifying_source",
          attempt: 6, attemptLimit: 6, retryable: false, requestIds: [] } } });
    return { companyId, issueId, runId, actionId };
  }

  const settle = async (f: Awaited<ReturnType<typeof seed>>) => {
    const [action] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    return settleExhaustedRetainedHold({ db, environmentRuntime: environmentRuntimeService(db, { drivers: [] }),
      companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.actionId }, readSystemRecovery(action!.evidence)!);
  };

  const recover = (f: Awaited<ReturnType<typeof seed>>) => recoverRetainedWorkspace({ db,
    environmentRuntime: environmentRuntimeService(db, { drivers: [] }), companyId: f.companyId, issueId: f.issueId, runId: f.runId, actionId: f.actionId });

  // The replacement review the server's Stop queued, saved behind the hold (its execution wait names it): the live shape, since
  // the server supersedes a review only for a newer one.
  const replacementWaiting = async (f: Awaited<ReturnType<typeof seed>>) => {
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: run!.agentId, source: "assignment",
      triggerDetail: "system", reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId: f.issueId, executionWait: { reason: "execution_recovery", recoveryActionId: f.actionId },
        _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_assigned" } } });
  };

  // The runs that start by themselves after the settle: the wake passes and the assigned-work sweep, as the scheduler runs them.
  const runsAfter = async (f: Awaited<ReturnType<typeof seed>>) => {
    closeProcessRunAdmission();
    try {
      const heartbeat = heartbeatService(db);
      for (let i = 0; i < 2; i++) {
        await heartbeat.resumeDeferredExecutionReceipts({});
        await heartbeat.reconcileStrandedAssignedIssues({ companyId: f.companyId });
      }
    } finally { resetProcessRunAdmissionForTests(); }
    return db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.status, "queued"),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${f.issueId}`));
  };

  // The person's Inbox (the attention read behind it), in both views: every item about the task.
  const inboxItemsAbout = async (f: Awaited<ReturnType<typeof seed>>) => {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as unknown as { actor: unknown }).actor = { type: "board", source: "session", userId: PERSON, companyIds: [f.companyId], isInstanceAdmin: false };
      next();
    });
    app.use("/api", attentionRoutes(db));
    app.use(errorHandler);
    const found: Array<{ view: string; kind: string; says: string }> = [];
    for (const view of ["mine", "company"]) {
      const res = await request(app).get(`/api/companies/${f.companyId}/attention?view=${view}&all=true`);
      expect(res.status).toBe(200);
      for (const item of res.body.items as Array<Record<string, unknown>>) {
        if (JSON.stringify(item).includes(f.issueId)) found.push({ view, kind: String(item.sourceKind), says: String(item.whyNow) });
      }
    }
    return found;
  };
  const boardFacing = async (f: Awaited<ReturnType<typeof seed>>) => {
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    return { holdOwner: hold!.ownerType, taskStatus: task!.status, route: (task!.unblockDescriptor as { owner?: string } | null)?.owner ?? null };
  };

  // The server superseded the review while its workspace was only prepared (it saved nothing): nothing to keep, and the stop is
  // no one's decision. The stopped review is still never continued (a continuation could carry the old review's GitHub delivery
  // to an old head), and its recovery is never handed to the board. The replacement the Stop queued does not lift the block:
  // it stays with the message route, and nothing runs by itself.
  it("never-OK: a superseded review whose replacement is waiting keeps its block with the message route: the Inbox asks for a message, and nothing runs by itself", async () => {
    const f = await seed();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    // The replacement review the Stop queued, saved behind the hold: it waits on that hold (its execution wait names it).
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: run!.agentId, source: "assignment",
      triggerDetail: "system", reason: "issue_execution_deferred", status: "deferred_issue_execution", requestedByActorType: "system",
      payload: { issueId: f.issueId, executionWait: { reason: "execution_recovery", recoveryActionId: f.actionId },
        _paperclipWakeContext: { issueId: f.issueId, wakeReason: "issue_assigned" } } });
    expect(await settle(f), "the hold is settled").toBe(true);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(hold!.evidence.continuationDelivery, "the stopped review is not continued").toBe("not_requested");
    expect(await boardFacing(f)).toEqual({ holdOwner: "system", taskStatus: "blocked", route: "board" });
    expect(await inboxItemsAbout(f), "the person's Inbox holds only the blocked task's message route, no board hold")
      .toEqual([{ view: "mine", kind: "blocker_attention", says: expect.stringMatching(/send a message/i) }]);
    expect(await runsAfter(f), "nothing runs by itself").toEqual([]);
  }, 60_000);

  // With no replacement, the same: the block stays, naming the message route, and the person's message continues the task.
  it("a superseded review with no replacement keeps its block with the message route: nothing runs by itself, and a message continues the task", async () => {
    const f = await seed();
    expect(await settle(f), "the hold is settled").toBe(true);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect(hold!.evidence.continuationDelivery, "the stopped review is not continued").toBe("not_requested");
    const [waiting] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect({ status: waiting!.status, route: waiting!.unblockDescriptor }, "a named wait, not a task with nothing to run it")
      .toEqual({ status: "blocked", route: { owner: "board", action: expect.stringMatching(/send a message/i) } });
    expect(await runsAfter(f), "nothing runs by itself").toEqual([]);
    // The person's message continues the task.
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const messageId = randomUUID();
    await db.insert(issueComments).values({ id: messageId, companyId: f.companyId, issueId: f.issueId, authorType: "user",
      authorUserId: "responsible-user", body: "Please review the latest head.", createdAt: new Date() });
    closeProcessRunAdmission();
    try {
      await heartbeatService(db).wakeup(run!.agentId, { source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        payload: { issueId: f.issueId, commentId: messageId }, requestedByActorType: "user", requestedByActorId: "responsible-user",
        contextSnapshot: { issueId: f.issueId, taskId: f.issueId, source: "issue.comment", wakeReason: "issue_commented",
          commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } });
    } finally { resetProcessRunAdmissionForTests(); }
    const queued = await runsAfter(f);
    expect(queued.map(row => row.contextSnapshot?.wakeReason), "the message starts one run").toEqual(["issue_commented"]);
    // The run's own checkout, as the heartbeat does it at run start, takes the task and clears any block and its route.
    await issueService(db).checkout(f.issueId, run!.agentId, ["todo", "backlog", "blocked"], queued[0]!.id);
    const [claimed] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect({ status: claimed!.status, unblockDescriptor: claimed!.unblockDescriptor, executionRunId: claimed!.executionRunId },
      "no stale route once the message run has the task").toEqual({ status: "in_progress", unblockDescriptor: null, executionRunId: queued[0]!.id });
  }, 60_000);

  // The live shape: the review's prepared epoch was already set aside and the workspace moved on. Verifying that source can only
  // fail (source_unavailable), and the last-save fallback cannot take an epoch the workspace has left. The real recovery entry
  // settles the hold by the system before any attempt: nothing to recover, nothing for the board.
  it("a superseded review whose prepared epoch was set aside settles in the recovery pass: no board hold, its block names the message route, which the Inbox asks for", async () => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    await recover(f);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect({ status: hold!.status, outcome: hold!.outcome, note: hold!.resolutionNote, delivery: hold!.evidence.continuationDelivery,
      attempts: (hold!.evidence.systemRecovery as { attempts?: number }).attempts })
      .toEqual({ status: "resolved", outcome: "cancelled", note: "superseded_review_nothing_to_recover", delivery: "not_requested", attempts: 0 });
    expect({ fence: (hold!.evidence.automaticRecovery as { replay?: string } | undefined)?.replay,
      blockKept: (hold!.evidence.supersededReviewSettlement as { blockKept?: boolean } | undefined)?.blockKept },
      "the hold keeps its fence while the block stays").toEqual({ fence: "blocked", blockKept: true });
    expect(await boardFacing(f)).toEqual({ holdOwner: "system", taskStatus: "blocked", route: "board" });
    expect(await inboxItemsAbout(f), "the person's Inbox holds only the blocked task's message route, no board hold")
      .toEqual([{ view: "mine", kind: "blocker_attention", says: expect.stringMatching(/send a message/i) }]);
  }, 60_000);

  // The same settlement, read again by later recovery passes: it stays the system's, with no attempt.
  it("a settled superseded review stays settled across later recovery passes", async () => {
    const f = await seed("superseded_review", { retired: true });
    await replacementWaiting(f);
    await recover(f);
    await recover(f);
    await recover(f);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect({ status: hold!.status, outcome: hold!.outcome, owner: hold!.ownerType, note: hold!.resolutionNote,
      attempts: (hold!.evidence.systemRecovery as { attempts?: number }).attempts })
      .toEqual({ status: "resolved", outcome: "cancelled", owner: "system", note: "superseded_review_nothing_to_recover", attempts: 0 });
    expect(await boardFacing(f)).toEqual({ holdOwner: "system", taskStatus: "blocked", route: "board" });
    expect(await inboxItemsAbout(f), "the person's Inbox holds only the blocked task's message route, no board hold")
      .toEqual([{ view: "mine", kind: "blocker_attention", says: expect.stringMatching(/send a message/i) }]);
  }, 60_000);

  // A first review's workspace has its 'initial' seed save; that is not the review saving its work.
  it("a superseded review whose only save is its workspace's initial seed still settles with nothing to recover", async () => {
    const f = await seed("superseded_review", { retired: true, savedByRun: "initial" });
    await replacementWaiting(f);
    await recover(f);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    expect({ status: hold!.status, outcome: hold!.outcome, note: hold!.resolutionNote })
      .toEqual({ status: "resolved", outcome: "cancelled", note: "superseded_review_nothing_to_recover" });
    expect(await boardFacing(f)).toEqual({ holdOwner: "system", taskStatus: "blocked", route: "board" });
  }, 60_000);

  // A person described the block after the run (its hold has no receipt of the block): the settlement keeps the block, the
  // person's description and the hold's fence (it still refuses automatic work); it only records that nothing is left to recover.
  it("never-OK: a person's later description of the block is kept: the hold keeps its fence, the task stays blocked as the person left it", async () => {
    const f = await seed("superseded_review", { retired: true });
    const described = { owner: { userId: PERSON }, action: "Confirm the reviewer before it runs again" };
    await db.update(issues).set({ unblockDescriptor: described }).where(eq(issues.id, f.issueId));
    await recover(f);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect({ receipt: hold!.evidence.supersededReviewSettlement !== undefined,
      fence: (hold!.evidence.automaticRecovery as { replay?: string } | undefined)?.replay, task: task!.status, descriptor: task!.unblockDescriptor })
      .toEqual({ receipt: true, fence: "blocked", task: "blocked", descriptor: described });
  }, 60_000);

  // The same on the last-save fallback (the review's own epoch): the person's description and the fence are kept, and the
  // settlement's text tells the person how to continue (a message), as the retired-epoch settlement's does.
  it("never-OK: on the last-save fallback a person's later description is kept, and the settlement says a message continues it", async () => {
    const f = await seed();
    const described = { owner: { userId: PERSON }, action: "Confirm the reviewer before it runs again" };
    await db.update(issues).set({ unblockDescriptor: described }).where(eq(issues.id, f.issueId));
    expect(await settle(f), "the hold is settled").toBe(true);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect({ fence: (hold!.evidence.automaticRecovery as { replay?: string } | undefined)?.replay, task: task!.status,
      descriptor: task!.unblockDescriptor, says: hold!.nextAction,
      shown: (hold!.evidence.workspaceRecovery as { message?: string } | undefined)?.message })
      .toEqual({ fence: "blocked", task: "blocked", descriptor: described, says: expect.stringContaining("a message continues it"),
        shown: expect.stringContaining("a message continues it") });
  }, 60_000);

  // A person's Stop pressed in Pi is recorded as personStop, not as the run's cancelling actor. A confirmed (or held) Stop is
  // the person's move: the board route stays. One still settling is decided once it settles: nothing changes until then.
  it("never-OK: a review a person stopped in Pi keeps the board route", async () => {
    const f = await seed("superseded_review", { retired: true, personStop: "confirmed" });
    await recover(f);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect({ note: hold!.resolutionNote, task: task!.status }).not.toEqual({ note: "superseded_review_nothing_to_recover", task: "todo" });
    expect(task!.status, "the task stays blocked for the person").toBe("blocked");
  }, 60_000);

  it("never-OK: a Pi Stop still settling defers the settlement: nothing changes until the press settles", async () => {
    const f = await seed("superseded_review", { retired: true, personStop: "pending" });
    await replacementWaiting(f);
    const [before] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    await recover(f);
    const [during] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect({ status: during!.status, outcome: during!.outcome, owner: during!.ownerType, task: task!.status,
      attempts: (during!.evidence.systemRecovery as { attempts?: number }).attempts })
      .toEqual({ status: before!.status, outcome: before!.outcome, owner: before!.ownerType, task: "blocked", attempts: 0 });
    // The press found no turn: no Stop was made, so the server's supersession stands and the hold settles.
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    await db.update(heartbeatRuns).set({ resultJson: { ...(run!.resultJson as Record<string, unknown>),
      personStop: { requestedAt: new Date().toISOString(), userId: PERSON, pending: [] } } }).where(eq(heartbeatRuns.id, f.runId));
    await recover(f);
    expect(await boardFacing(f)).toEqual({ holdOwner: "system", taskStatus: "blocked", route: "board" });
  }, 60_000);

  // Guards: a person's Stop keeps the board route; so does a superseded review that saved its workspace, whose retired-epoch
  // recovery still reaches the board.
  it("guard: a review a person stopped keeps the board route", async () => {
    const f = await seed("superseded_review", { stoppedBy: "person" });
    expect(await settle(f), "the hold is settled").toBe(true);
    expect(await boardFacing(f)).toMatchObject({ taskStatus: "blocked", route: "board" });
  }, 60_000);

  it("guard: a superseded review that saved its workspace keeps the board route, and its retired-epoch recovery reaches the board", async () => {
    const saved = await seed("superseded_review", { savedByRun: true });
    expect(await settle(saved), "the hold is settled").toBe(true);
    expect(await boardFacing(saved)).toMatchObject({ taskStatus: "blocked", route: "board" });
    const retired = await seed("superseded_review", { retired: true, savedByRun: true });
    await recover(retired);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, retired.actionId));
    expect({ owner: hold!.ownerType, failure: (hold!.evidence.systemRecovery as { failure?: { code?: string } }).failure?.code })
      .toEqual({ owner: "board", failure: "source_unavailable" });
  }, 60_000);

  // Guard: the release path's own native-continuation hold of the same run is not a retained-file hold; this rule leaves it alone.
  it("guard: a native-continuation hold of the same run is left as it is", async () => {
    const f = await seed("superseded_review", { retired: true });
    const [other] = await db.insert(issueRecoveryActions).values({ companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog",
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${f.runId}`, status: "active",
      ownerType: "system", nextAction: "Reconciling", evidence: { runId: f.runId } }).returning();
    const before = (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, other!.id)))[0];
    await recover(f);
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, other!.id)))[0]).toMatchObject({
      status: before!.status, ownerType: before!.ownerType, outcome: before!.outcome, resolutionNote: before!.resolutionNote });
  }, 60_000);

  it("guard: an ordinary failed run still continues from the last save", async () => {
    const f = await seed("failed");
    expect(await settle(f), "the hold is settled").toBe(true);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const [task] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "restored" });
    expect(hold!.evidence.continuationDelivery, "the run is continued").not.toBe("not_requested");
    expect(task!.status, "the task continues from the last save").toBe("todo");
  }, 60_000);
});
