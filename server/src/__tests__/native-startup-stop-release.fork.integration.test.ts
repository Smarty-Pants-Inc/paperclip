import { createHash, randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, it, vi } from "vitest";
import {
  activityLog, agents, agentWakeupRequests, authUsers, companies, companyMemberships, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns,
  issueComments, issueRecoveryActions, issueRelations, issues, nativeRunFinalizations, nativeRunnerCheckpoints, workspaceOperations, type Db,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { issueRoutes } from "../routes/issues.js";
import { attentionService } from "../services/attention.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { reconcileAbandonedExecutionControl } from "../services/execution-control-reconciliation.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";
import { createHeartbeatRunPreparation, type WakeupOptions } from "../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "../services/heartbeat/run-state.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { decodeDurablePrpCheckpoint } from "../vendor/paperclip-runner/index.js";
import { insertMigratedNativeRunnerCheckpoint } from "../services/native-runtime/native-runner-checkpoint.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "./helpers/native-restart.js";
import { longTaskConversation } from "./helpers/long-task-conversation.js";
import { shareWork } from "./helpers/shared-work.fork.js";

function releaseFor(db: Db, companyId: string, issueId: string) {
  const heartbeat = heartbeatService(db);
  const preparation = createHeartbeatRunPreparation(db);
  const state = createHeartbeatRunState(db);
  const recover = async () => { await heartbeat.reconcileStrandedAssignedIssues({ companyId, issueId }); };
  return createReleaseIssueExecution({
    issueLock: createPostgresWakeQueueAdapter(db, {
      getRoutineEnv: input => preparation.getRoutineEnvForExecutionIssue(input.companyId, input.issue),
      resolveResponsibleUserId: input => preparation.resolveResponsibleUserIdForRunSeed({
        ...input, issueContext: input.issue,
        routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof preparation.getRoutineEnvForExecutionIssue>>,
        source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"],
      }),
      resolveSessionBeforeForWakeup: async input => {
        const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, input.companyId), eq(agents.id, input.agentId)));
        return agent ? state.resolveSessionBeforeForWakeup(agent, input.taskKey) : null;
      },
    }),
    recovery: { escalateStrandedAssignedIssue: recover, escalateStrandedRecoveryIssueInPlace: recover },
  });
}

type Stop = {
  dispatched?: boolean;
  stamped?: boolean;
  actor?: "agent" | "system";
  pending?: boolean;
  deadline?: boolean;
  interrupt?: boolean;
  directInterrupt?: boolean;
  event?: string;
};

/** The record that the server saves in the same step as a run's Stop. */
async function auditIntent(db: Db, input: { companyId: string; runId: string; agentId: string; id: string }) {
  await db.insert(activityLog).values({ ...input, actorType: "system", actorId: "native-session-cancellation",
    action: "native.cancellation_intent_recorded", entityType: "heartbeat_run", entityId: input.runId,
    details: { scope: "run", reasonCode: "cancellation_run_only" } });
}

const receipts: Array<Stop & { name: string }> = [
  { name: "no stamp" },
  { name: "before turn", stamped: true },
  { name: "dispatched", dispatched: true },
];

/** What a hold keeps once a stopped run's remote files are saved. */
const savedFilesEvidence = (runId: string, saveId: string) => ({
  systemRecovery: { schema: "paperclip.system-recovery.v1", policyVersion: 1, capturePolicyVersion: 3, sourceRunId: runId,
    generationId: randomUUID(), attemptId: randomUUID(), attempts: 1, retriesUsed: 0, revision: 3, state: "complete", phase: "reconcile_effects",
    preservationOperationIds: [saveId], failure: null, intentId: null, deadlineAt: null, nextAttemptAt: null,
    firstFailureAt: null, freshAttemptRunId: null, providerCooldownAt: null },
  workspaceRestoreFailure: "restore_failed", workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [] },
  workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId, status: "recovered", stage: "saving_receipts", attempt: 1, attemptLimit: 6, requestIds: [], retryable: true },
});

describeAttentionEmbeddedPostgres("native run-only Stop at startup", () => {
  const h = createAttentionServiceHarness();

  async function seed(stop: Stop = {}, settledCause?: string) {
    const { db } = h;
    const { companyId, workerId, reviewerId } = await h.seedCompany();
    const userId = randomUUID(), other = randomUUID();
    for (const id of [userId, other]) {
      await db.insert(authUsers).values({ id, name: "Member", email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    await db.update(companies).set({ defaultResponsibleUserId: other, defaultDecisionOwnerUserId: userId })
      .where(eq(companies.id, companyId));
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", model: "example/model" } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, workerId)));
    const [issue] = await db.insert(issues).values({
      companyId, title: "Draft", status: "in_progress", createdByAgentId: reviewerId,
      responsibleUserId: userId, assigneeAgentId: workerId,
    }).returning();
    const issueId = issue!.id, runId = randomUUID(), intentAuditId = randomUUID();
    const startedAt = new Date(Date.now() - 5000), pressedAt = new Date(startedAt.getTime() + 2000);
    const finishedAt = new Date(pressedAt.getTime() + 1000), requestedAt = pressedAt.toISOString();
    const actor = stop.actor === "agent" ? { cancelledByActorType: "agent", cancelledByAgentId: reviewerId }
      : stop.actor === "system" ? { cancelledByActorType: "system" }
      : { cancelledByActorType: "user", cancelledByUserId: userId, personStop: { userId, requestedAt, returned: [] },
          ...(stop.interrupt ? { queuedCommentInterruptQueueId: randomUUID() } : {}) };
    const types = ["lifecycle", "run.startup.reuse", ...Array<string>(20).fill("run.performance.span"), "lifecycle"];
    if (stop.event) types.push(stop.event);
    await db.insert(heartbeatRuns).values({
      nextEventSeq: types.length + 1,
      id: runId, companyId, agentId: workerId, responsibleUserId: userId,
      status: stop.deadline ? "running" : "cancelled", errorCode: stop.deadline ? null : "cancelled",
      ...(stop.deadline ? { issueId, executionControlDeadlineAt: pressedAt, runnerInstanceId: randomUUID() } : {}),
      invocationSource: "automation", triggerDetail: "system", runtimeMode: "native", runtimeModeResolvedAt: startedAt,
      nativeIssueId: issueId, nativePhase: "observed", startedAt, createdAt: startedAt, finishedAt: stop.deadline ? null : finishedAt,
      contextSnapshot: { issueId, taskId: issueId, taskKey: issueId, wakeReason: "issue_reopened_via_comment" },
      resultJson: {
        ...actor, cancellation: { ...requestedRunCancellation(actor, "Cancelled"), recordedAt: requestedAt }, stopReason: "cancelled",
        startupCancellation: { requestedAt, beforeNativeSelection: false, errorCode: stop.directInterrupt ? "operator_interrupted" : "cancelled" },
        executionCancellation: { state: "requested", requestedAt },
        nativeCancellation: {
          schema: "paperclip.native-cancellation.v1", scope: "run", reasonCode: "cancellation_run_only", intentId: `native-cancellation:${randomUUID()}`,
          effects: ["release_run_resources"], companyId, runId, issueId, intentAuditId,
          dispatched: stop.dispatched ?? false, recordedAt: requestedAt,
          ...(stop.pending ? { dispatchState: "pending" }
            : { dispatchState: "acknowledged", acknowledgementAuditId: randomUUID(), acknowledgedAt: finishedAt.toISOString() }),
          ...(stop.stamped ? { beforeProviderTurn: true } : {}),
        },
      },
    });
    await auditIntent(db, { companyId, runId, agentId: workerId, id: intentAuditId });
    await db.insert(heartbeatRunEvents).values(types.map((eventType, index) => ({
      companyId, runId, agentId: workerId, seq: index + 1, eventType, stream: "system",
      sourceEventId: eventType === "workspace.ready" ? randomUUID() : null,
    })));
    await db.insert(nativeRunFinalizations).values({
      companyId, issueId, runId,
      ...(settledCause ? { phase: "terminal_failure", failureCode: settledCause, recoveryState: "blocked" } : { phase: "observed" }),
    });
    const task = and(eq(issues.id, issueId), eq(issues.companyId, companyId));
    if (!settledCause) await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(task);

    const heartbeat = heartbeatService(db);
    const release = releaseFor(db, companyId, issueId);
    const snapshot = async () => {
      const [row] = await db.select({ status: issues.status, blockedAt: issues.blockedTransitionAt,
        execution: issues.executionRunId, checkout: issues.checkoutRunId }).from(issues).where(task);
      const holds = await db.select({ cause: issueRecoveryActions.cause, status: issueRecoveryActions.status,
        outcome: issueRecoveryActions.outcome }).from(issueRecoveryActions)
        .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)));
      return { ...row, holds };
    };
    const settle = async () => {
      if (stop.deadline) await reconcileAbandonedExecutionControl(db);
      else await release({ companyId, runId, now: new Date() });
      const released = await snapshot();
      // Run the next recovery pass, not a second transaction at the same instant.
      await settleUnrecoverableExecutions(db, new Date(Date.now() + 2000));
      return { released, settled: await snapshot() };
    };
    const wakes = () => db.select({ status: agentWakeupRequests.status, runId: agentWakeupRequests.runId,
      reason: agentWakeupRequests.reason }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, workerId)))
      .orderBy(asc(agentWakeupRequests.requestedAt));
    return { companyId, workerId, userId, other, issueId, runId, pressedAt, heartbeat, settle, wakes };
  }

  const clear = { status: "in_progress", blockedAt: null, execution: null, checkout: null, holds: [] };
  it.each([
    { phase: "terminal_failure", owner: "native-cleanup", hold: false },
    { phase: "retryable_failure", owner: null, hold: false },
    { phase: "observed", owner: "resume", hold: false },
    { phase: "observed", owner: null, hold: true },
  ])("release preserves the existing coordinator: %j", async ({ phase, owner, hold }) => {
    const { db } = h;
    const { companyId, issueId, runId, workerId } = await seed();
    const scope = and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId));
    const [before] = await db.update(nativeRunFinalizations).set({
      phase, attempt: owner ? 2 : 0, controllerGeneration: owner ? 2 : 0,
      leaseOwner: owner === "resume" ? `${randomUUID()}:resume:${randomUUID()}` : owner && `${owner}:${randomUUID()}`,
      leaseExpiresAt: owner ? new Date(Date.now() + 60_000) : null, controlDeadlineAt: new Date(Date.now() + 90_000),
    }).where(scope).returning();
    if (hold) await db.insert(issueRecoveryActions).values({
      companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation",
      ownerType: "system", returnOwnerAgentId: workerId, status: "active", fingerprint: `native-continuation:${runId}`,
      evidence: { runId }, nextAction: "Verify the previous execution.",
    });
    await releaseFor(db, companyId, issueId)({ companyId, runId, now: new Date() });
    expect(await db.select().from(nativeRunFinalizations).where(scope)).toEqual([before]);
    expect(await db.select({ status: issueRecoveryActions.status }).from(issueRecoveryActions)
      .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId))))
      .toEqual(hold ? [{ status: "active" }] : []);
  });

  it.each(receipts)("leaves no card and admits a later blocker wake: $name", async stop => {
    const { companyId, workerId, userId, other, issueId, runId, heartbeat, settle, wakes } = await seed(stop);
    const { released, settled } = await settle();
    expect.soft(released).toEqual(clear);
    expect.soft(settled).toEqual(clear);
    if (!stop.dispatched) {
      expect(await h.db.select().from(nativeRunFinalizations).where(and(
        eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId))))
        .toMatchObject([{ phase: "terminal_failure", failureCode: "native_retry_cancelled", leaseOwner: null }]);
    }
    for (const viewer of [userId, other]) {
      for (const view of ["mine", "company"] as const) {
        const feed = await attentionService(h.db).list(companyId, { userId: viewer, view });
        const cards = feed.items.filter(item => item.relatedIssue?.id === issueId || item.subject.id === issueId
          || (item.subject.metadata as Record<string, unknown> | undefined)?.sourceIssueId === issueId);
        expect.soft(cards.map(item => item.sourceKind)).toEqual([]);
      }
    }
    // Run the successor locally without a provider account.
    await h.db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["--version"] } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, workerId)));
    try {
      const next = await heartbeat.wakeup(workerId, {
        source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved", requestedByActorType: "system",
        payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, source: "issue.blockers_resolved", wakeReason: "issue_blockers_resolved" },
      });
      expect(next?.id).toBeTruthy();
      expect(next!.id).not.toBe(runId);
      expect(await wakes()).toEqual([{ reason: "issue_blockers_resolved", status: "claimed", runId: next!.id }]);
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  });

  it.each(receipts)("does not promote saved comments just by releasing: $name", async stop => {
    const { db } = h;
    const { companyId, workerId, issueId, userId, runId, pressedAt, settle, wakes, heartbeat } = await seed(stop);
    for (const offset of [-500, 500]) {
      const requestedAt = new Date(pressedAt.getTime() + offset);
      const [comment] = await db.insert(issueComments).values({
        companyId, issueId, authorType: "user", authorUserId: userId, body: offset < 0 ? "First" : "Second", createdAt: requestedAt,
      }).returning();
      const commentId = comment!.id;
      await db.insert(agentWakeupRequests).values({
        companyId, agentId: workerId, requestedByActorType: "user", requestedByActorId: userId, requestedAt,
        source: "automation", triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
        payload: { issueId, commentId, mutation: "comment", _paperclipWakeContext: {
          issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
          source: "issue.comment", wakeReason: "issue_commented",
        } },
      });
    }
    const { released, settled } = await settle();
    expect(released).toEqual(clear);
    expect(settled).toEqual(clear);
    const deferred = { status: "deferred_issue_execution", runId: null, reason: "issue_commented" };
    expect(await wakes()).toEqual([deferred, deferred]);
    await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    await heartbeat.drainActiveRunExecutions();
    expect(await wakes()).toEqual([deferred, deferred]);
    const runs = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, workerId)));
    expect(runs).toEqual([{ id: runId }]);
  });

  it.each([
    { event: "workspace.ready" }, { event: "adapter.invoke" }, { event: "tool.execution.started" },
    { event: "provider.event" }, { event: "turn.completed" }, { event: "session.started", stamped: true },
    { interrupt: true }, { directInterrupt: true }, { actor: "agent" }, { actor: "system" }, { pending: true },
  ] satisfies Stop[])("keeps reconciliation for %j", async stop => {
    const { released, settled } = await (await seed(stop)).settle();
    const cause = "native_continuation_requires_reconciliation";
    expect(released).toMatchObject({ status: "blocked", holds: [{ cause, status: "active" }] });
    expect(settled).toMatchObject({ status: "blocked", holds: [{ cause, status: "resolved", outcome: "blocked" }] });
  });

  it.each(receipts.filter(stop => !stop.dispatched).flatMap(stop => [
    { ...stop, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation" },
    { ...stop, kind: "workspace_validation", cause: "native_workspace_finalization_failed" },
  ]))("starts a wake waiting on a settled $kind exactly once: $name", async stop => {
    const { db } = h;
    const { companyId, issueId, runId, workerId, heartbeat } = await seed(stop, stop.cause);
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["--version"] } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, workerId)));
    const [hold] = await db.insert(issueRecoveryActions).values({
      companyId, sourceIssueId: issueId, kind: stop.kind, cause: stop.cause, status: "resolved", outcome: "restored",
      ownerType: "system", returnOwnerAgentId: workerId, resolvedAt: new Date(),
      fingerprint: (stop.kind === "workspace_validation" ? "native-workspace:" : "native-continuation:") + runId,
      evidence: { runId, sourceRunId: runId }, nextAction: "Resume saved work.",
    }).returning();
    const [wake] = await db.insert(agentWakeupRequests).values({
      companyId, agentId: workerId, requestedByActorType: "system", source: "automation", triggerDetail: "system",
      reason: "issue_blockers_resolved", status: "deferred_issue_execution",
      payload: { issueId, executionWait: { recoveryActionId: hold!.id, reason: "execution_recovery" },
        _paperclipWakeContext: { issueId, taskId: issueId, source: "issue.blockers_resolved", wakeReason: "issue_blockers_resolved" } },
    }).returning();
    const errors: unknown[] = [];
    for (let pass = 0; pass < 3; pass++) {
      await heartbeat.resumeDeferredExecutionReceipts({ companyId, onError: error => { errors.push(error); } });
      await heartbeat.drainActiveRunExecutions();
    }
    expect(errors).toEqual([]);
    // A process that reports no task disposition can trigger its own recovery
    // requests. Count starts for the original receipt, not those separate wakes.
    const runs = await db.select({ id: heartbeatRuns.id, startedAt: heartbeatRuns.startedAt }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.wakeupRequestId, wake!.id)));
    expect(runs).toEqual([{ id: expect.any(String), startedAt: expect.any(Date) }]);
    const [promoted] = await db.select().from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, wake!.id)));
    expect(promoted).toMatchObject({ reason: "issue_execution_promoted", runId: runs[0]!.id });
  }, 120_000);

  // The system keeps a stopped run's remote files under a hold of its own. Once
  // they are saved, it goes through the messages that waited.
  async function messageAfterSavedFiles(status: string) {
    const { db } = h;
    const cause = "native_continuation_requires_reconciliation";
    const { companyId, issueId, runId, workerId, userId, pressedAt, heartbeat, wakes } = await seed({ stamped: true }, cause);
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["--version"] } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, workerId)));
    const task = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
    await db.update(issues).set({ status, blockedTransitionAt: status === "blocked" ? new Date() : null }).where(task);
    const [{ statusVersion } = { statusVersion: 0 }] = await db.select({ statusVersion: issues.statusVersion }).from(issues).where(task);
    const saveId = randomUUID();
    const [hold] = await db.insert(issueRecoveryActions).values({
      companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause, status: "resolved", outcome: "blocked",
      ownerType: "system", returnOwnerAgentId: workerId, resolvedAt: new Date(), fingerprint: `native-workspace:${runId}`,
      nextAction: "Keep the saved files.", evidence: { runId, automaticRecovery: { runId, replay: "blocked", policy: "preserve_without_replay_v1" },
        ...savedFilesEvidence(runId, saveId),
        ...(status === "blocked" ? { nativeFailureBlock: { runId, statusVersion } } : {}) },
    }).returning();
    await db.insert(workspaceOperations).values({ id: saveId, companyId, issueId, heartbeatRunId: runId, phase: "workspace_recovery",
      status: "succeeded", finishedAt: new Date(), metadata: { recoveryActionId: hold!.id, storage: "remote_workspace" } });
    await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId, phase: "workspace_finalize",
      status: "succeeded", finishedAt: new Date(), metadata: { owningService: "workspace_recovery", preservationOperationIds: [saveId] } });
    const createdAt = new Date(pressedAt.getTime() + 500);
    const [comment] = await db.insert(issueComments).values({
      companyId, issueId, authorType: "user", authorUserId: userId, body: "Check the revision.", createdAt,
    }).returning();
    const commentId = comment!.id;
    await db.insert(agentWakeupRequests).values({
      companyId, agentId: workerId, requestedByActorType: "user", requestedByActorId: userId, requestedAt: createdAt,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
      payload: { issueId, commentId, mutation: "comment", executionWait: { recoveryActionId: hold!.id, reason: "workspace_repair_required" },
        _paperclipWakeContext: { issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
          source: "issue.comment", wakeReason: "issue_commented" } },
    });
    const resume = async () => {
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      await heartbeat.resumeRemoteStopComments(run!);
      await heartbeat.drainActiveRunExecutions();
    };
    const carried = async () => (await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, workerId)))).filter(row => row.context?.wakeCommentId === commentId).length;
    const saved = [{ status: "deferred_issue_execution", runId: null, reason: "issue_commented" }];
    const current = async () => (await db.select({ status: issues.status, statusVersion: issues.statusVersion }).from(issues).where(task))[0];
    return { issueId, userId, task, resume, carried, wakes, saved, current, statusVersion };
  }

  it.each(["todo", "in_progress", "in_review"])("a message saved after the Stop starts one run on a task that is %s", async status => {
    const t = await messageAfterSavedFiles(status);
    for (let pass = 0; pass < 2; pass++) await t.resume();
    expect(await t.carried()).toBe(1);
    expect((await t.wakes()).filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
  });

  it.each(["blocked", "backlog", "done", "cancelled"])("a message saved after the Stop stays saved on a task that is %s", async status => {
    const t = await messageAfterSavedFiles(status);
    for (let pass = 0; pass < 2; pass++) await t.resume();
    expect(await t.carried()).toBe(0);
    expect(await t.wakes()).toEqual(t.saved);
    expect(await t.current()).toEqual({ status, statusVersion: t.statusVersion });
  });

  it("a person's block that lands while the message is being admitted wins; the message starts once after it is lifted", async () => {
    const { db } = h;
    const t = await messageAfterSavedFiles("in_progress");
    const waiting = async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
      where datname = current_database() and wait_event_type = 'Lock'`))[0]!.n;
    let settled = false, resumed: Promise<void> | undefined;
    await db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(t.task).for("update");
      // It reads the task as open, then waits for this lock in admission.
      resumed = t.resume().finally(() => { settled = true; });
      await expect.poll(async () => settled || await waiting() > 0, { timeout: 15_000 }).toBe(true);
      await issueService(tx as unknown as Db).update(t.issueId, { status: "blocked", actorUserId: t.userId }, tx);
    });
    await resumed;
    expect((await t.current())!.status).toBe("blocked");
    expect(await t.carried()).toBe(0);
    expect(await t.wakes()).toEqual(t.saved);
    await issueService(db).update(t.issueId, { status: "in_progress", actorUserId: t.userId });
    for (let pass = 0; pass < 2; pass++) await t.resume();
    expect(await t.carried()).toBe(1);
  });

  // A message saved after the Stop. The run's release goes through it once. After that, only the server's regular pass does.
  async function messageAfterEmptyStop(lease?: "active" | "pending_cleanup", behindSettledHold = false, withdrawn = false,
    stopProven?: "by the recovery" | "by the provider", claim?: "first" | "resume", blockerId?: string) {
    const { db } = h;
    const { companyId, issueId, runId, workerId, userId, pressedAt, heartbeat, settle } = await seed();
    if (blockerId) {
      await db.insert(issues).values({ companyId, id: blockerId, title: "Review", status: "in_progress", responsibleUserId: userId });
      await db.insert(issueRelations).values({ companyId, issueId: blockerId, type: "blocks", relatedIssueId: issueId });
      await db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date(pressedAt.getTime() - 10_000) })
        .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    }
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: process.execPath, args: ["--version"] } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, workerId)));
    if (lease) {
      const [environment] = await db.insert(environments).values({ name: `sandbox-${runId}`, driver: "sandbox" }).returning();
      await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId, environmentId: environment!.id,
        provider: "sandbox-test", providerLeaseId: `box-${runId}`, status: lease, releasedAt: lease === "active" ? null : new Date(),
        cleanupStatus: lease === "active" ? null : "failed" });
      if (stopProven) {
        const [row] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId)));
        const receipt = remoteTerminationReceipt(row!, { providerLeaseId: row!.providerLeaseId, state: "stopped" });
        await db.update(environmentLeases).set({ leasePolicy: "ephemeral", metadata: stopProven === "by the recovery"
          ? { workspaceRecoveryCleanup: { runId, stopReceipt: receipt } }
          : { runnerTaskLease: true, runnerTaskExecutionStopped: true, remoteExecutionTermination: receipt } }).where(eq(environmentLeases.id, row!.id));
      }
    }
    const [hold] = behindSettledHold ? await db.insert(issueRecoveryActions).values({
      companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation", status: "resolved",
      outcome: "restored", ownerType: "system", returnOwnerAgentId: workerId, resolvedAt: new Date(), fingerprint: `native-continuation:${runId}`,
      evidence: { runId, sourceRunId: runId }, nextAction: "Resume saved work." }).returning() : [];
    const createdAt = new Date(pressedAt.getTime() + 500);
    const [comment] = await db.insert(issueComments).values({
      companyId, issueId, authorType: "user", authorUserId: userId, body: "Check the revision.", createdAt,
    }).returning();
    const commentId = comment!.id, earlier: string[] = [];
    // The receipt still names a message that its writer deleted. Admission drops that one from the receipt.
    if (withdrawn) earlier.push((await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Check the draft.", createdAt: new Date(createdAt.getTime() - 100), deletedAt: new Date() }).returning())[0]!.id);
    const [wake] = await db.insert(agentWakeupRequests).values({
      companyId, agentId: workerId, requestedByActorType: "user", requestedByActorId: userId, requestedAt: createdAt,
      source: "automation", triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
      payload: { issueId, commentId, mutation: "comment", ...(hold ? { executionWait: { recoveryActionId: hold.id, reason: "execution_recovery" } } : {}),
        _paperclipWakeContext: { issueId, taskId: issueId, commentId, wakeCommentId: commentId,
          wakeCommentIds: [...earlier, commentId], source: "issue.comment", wakeReason: "issue_commented" } },
    }).returning();
    const coordinator = and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId));
    if (claim) await db.update(nativeRunFinalizations).set({
      leaseOwner: claim === "first" ? `${randomUUID()}:${randomUUID()}` : `${randomUUID()}:resume:${randomUUID()}`,
      attempt: claim === "first" ? 1 : 2, controllerGeneration: claim === "first" ? 1 : 2,
      leaseExpiresAt: new Date(Date.now() + 60_000),
    }).where(coordinator);
    const released = (await settle()).released;
    const receipt = async () => (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, wake!.id))))[0]!;
    const started = async () => {
      await heartbeat.drainActiveRunExecutions();
      return (await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, workerId)))).filter(row => row.context?.wakeCommentId === commentId).length;
    };
    const callback = async () => {
      const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
      await heartbeat.resumeRemoteStopComments(run!);
      return started();
    };
    // The pass leaves a message alone for 30 s after each look.
    const serverPass = async (onlyThisRequest = false) => {
      await db.update(agentWakeupRequests).set({ updatedAt: new Date(Date.now() - 31_000) }).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, wake!.id), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      const errors: unknown[] = [];
      await heartbeat.resumeDeferredExecutionReceipts({ companyId, ...(onlyThisRequest ? { requestId: wake!.id } : {}), onError: error => { errors.push(error); } });
      expect(errors).toEqual([]);
      return started();
    };
    const writtenBeforeStop = async () => {
      const before = new Date(pressedAt.getTime() - 500);
      await db.update(issueComments).set({ createdAt: before }).where(and(eq(issueComments.companyId, companyId), eq(issueComments.id, commentId)));
      await db.update(agentWakeupRequests).set({ requestedAt: before }).where(and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, wake!.id)));
    };
    const setStatus = (status: string) => issueService(db).update(issueId, { status, actorUserId: userId });
    const settleLease = () => db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date() })
      .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.heartbeatRunId, runId)));
    return { task: and(eq(issues.companyId, companyId), eq(issues.id, issueId)), issueId, userId, released, receipt,
      callback, serverPass, setStatus, settleLease, writtenBeforeStop, started, heartbeat, coordinator, companyId,
      stopped: and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)) };
  }

  it.each(["first", "resume"] as const)("the worker starts one message only after a lost %s claim expires", async claim => {
    const { db } = h;
    const t = await messageAfterEmptyStop(undefined, false, false, undefined, claim);
    const [owner] = await db.select().from(nativeRunFinalizations).where(t.coordinator);
    expect(owner!.leaseOwner).toBeTruthy();
    const deadlines: number[] = [];
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId, requestId: (await t.receipt()).id,
      onDeferredDeadline: at => deadlines.push(at), onError: error => { throw error; } });
    expect(await t.started()).toBe(0);
    expect(await db.select().from(nativeRunFinalizations).where(t.coordinator)).toEqual([owner]);
    expect.soft(deadlines).toContain(owner!.leaseExpiresAt!.getTime());
    await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1000) }).where(t.coordinator);
    expect(await t.serverPass(true)).toBe(1);
    expect(await t.serverPass()).toBe(1);
  });

  it.each(["active", "pending_cleanup"] as const)("a message saved after the Stop waits while the stopped run's environment is %s, then starts once", async lease => {
    const t = await messageAfterEmptyStop(lease);
    expect(t.released).toEqual(clear);
    expect(await t.callback()).toBe(0);
    await t.settleLease();
    expect(await t.callback()).toBe(1);
    expect(await t.callback()).toBe(1);
  });

  it.each(["active", "pending_cleanup"] as const)("the server's own pass starts the message once after the environment was %s and nothing else reports its end", async lease => {
    const t = await messageAfterEmptyStop(lease);
    expect(await t.callback()).toBe(0);
    expect(await t.serverPass()).toBe(0);
    await t.settleLease();
    expect(await t.serverPass()).toBe(1);
    expect(await t.serverPass()).toBe(1);
  });

  // The sandbox has stopped, and only its deletion still fails. A new message starts beside it, so a saved one does too.
  it.each([["by the recovery", false], ["by the provider", false], ["by the recovery", true], ["by the provider", true]] as const)(
    "the message starts once while the stopped sandbox is still being deleted: its stop is proven %s, behind a settled hold: %s", async (proof, held) => {
      const t = await messageAfterEmptyStop("pending_cleanup", held, false, proof);
      expect(held ? await t.serverPass() : await t.callback()).toBe(1);
      expect(await t.serverPass()).toBe(1);
    });

  async function messageOnBlockedTask(sandbox: boolean) {
    const { db } = h, blockerId = randomUUID();
    const t = await messageAfterEmptyStop(sandbox ? "pending_cleanup" : undefined, false, false,
      sandbox ? "by the provider" : undefined, undefined, blockerId);
    if (sandbox) {
      await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }).where(t.stopped);
      await t.settleLease();
    }
    const task = async () => (await db.select({ status: issues.status, checkout: issues.checkoutRunId,
      version: issues.statusVersion }).from(issues).where(t.task))[0]!;
    expect(await task()).toMatchObject({ status: "blocked", checkout: null });
    return { ...t, taskState: task, blockerId };
  }

  for (const sandbox of [false, true]) {
    const where = sandbox ? "with a stopped Pi sandbox" : "without a sandbox";
    it.each(["callback", "worker", "all requests"] as const)(`answers once on a task waiting for another task ${where} (%s)`, async way => {
      const t = await messageOnBlockedTask(sandbox), before = await t.taskState();
      expect(way === "callback" ? await t.callback() : await t.serverPass(way === "worker")).toBe(1);
      expect(await t.serverPass()).toBe(1);
      expect(await t.callback()).toBe(1);
      expect(await t.taskState()).toEqual(before);
      const wake = await t.receipt();
      expect(wake.runId).toBeTruthy();
      const [answer] = await h.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, wake.companyId),
        eq(heartbeatRuns.id, wake.runId!)));
      expect(answer).toMatchObject({ status: "succeeded", contextSnapshot: {
        dependencyBlockedInteraction: true, unresolvedBlockerIssueIds: [t.blockerId], wakeCommentId: wake.payload?.commentId,
      } });
    });

    it(`respects a later personal block on a task waiting for another task ${where}`, async () => {
      const t = await messageOnBlockedTask(sandbox);
      await t.setStatus("blocked");
      expect(await t.callback()).toBe(0);
      expect(await t.serverPass(true)).toBe(0);
      expect(await t.receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null,
        payload: { executionWait: { reason: "task_blocked" } } });
      expect(await t.taskState()).toMatchObject({ status: "blocked", checkout: null });
      await issueService(h.db).update(t.blockerId, { status: "done", actorUserId: t.userId });
      expect(await t.serverPass()).toBe(0);
      await t.setStatus("in_progress");
      expect(await t.serverPass()).toBe(1);
      expect(await t.serverPass()).toBe(1);
    });
  }

  /** Another task the person can name as one to wait for. */
  async function anotherTask(t: Awaited<ReturnType<typeof messageOnBlockedTask>>) {
    const id = randomUUID();
    await h.db.insert(issues).values({ companyId: t.companyId, id, title: "Second review", status: "in_progress", responsibleUserId: t.userId });
    return id;
  }

  it.each([
    ["Blocked, then one more task to wait for", true, true],
    ["Blocked, then the same task to wait for", true, false],
    ["one more task to wait for", false, true],
  ] as const)("holds a message that is older than the person's last word on the block: %s", async (_said, blockedAgain, more) => {
    const t = await messageOnBlockedTask(true), awaited = more ? [t.blockerId, await anotherTask(t)] : [t.blockerId];
    if (blockedAgain) {
      await t.setStatus("blocked");
      expect(await t.serverPass()).toBe(0);
    }
    await issueService(h.db).update(t.issueId, { blockedByIssueIds: awaited, actorUserId: t.userId });
    expect(await t.callback()).toBe(0);
    expect(await t.serverPass(true)).toBe(0);
    expect(await t.serverPass()).toBe(0);
    expect(await t.receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect(await t.taskState()).toMatchObject({ status: "blocked", checkout: null });
    for (const id of awaited) await issueService(h.db).update(id, { status: "done", actorUserId: t.userId });
    await t.setStatus("in_progress");
    expect(await t.serverPass(), "it starts when the task is open again").toBe(1);
    expect(await t.serverPass(), "and only once").toBe(1);
  });

  it("hears the held message once when the last task that the person named has ended", async () => {
    const t = await messageOnBlockedTask(true), second = await anotherTask(t);
    await t.setStatus("blocked");
    await issueService(h.db).update(t.issueId, { blockedByIssueIds: [t.blockerId, second], actorUserId: t.userId });
    const page = express();
    page.use(express.json());
    page.use((req, _res, next) => { (req as unknown as { actor: unknown }).actor = { type: "board", source: "session", userId: t.userId, companyIds: [t.companyId],
      memberships: [{ companyId: t.companyId, membershipRole: "owner", status: "active" }] }; next(); });
    page.use("/api", issueRoutes(h.db, {} as Parameters<typeof issueRoutes>[1]));
    page.use(errorHandler);
    const end = async (id: string) => expect((await request(page).patch(`/api/issues/${id}`).send({ status: "done" })).status).toBe(200);
    await end(t.blockerId);
    expect(await t.serverPass(), "one of the two is still open").toBe(0);
    await end(second);
    await expect.poll(t.started, { timeout: 15_000 }).toBe(1);
    expect(await t.receipt()).toMatchObject({ status: "coalesced", runId: expect.any(String) });
    expect(await t.serverPass()).toBe(1);
    expect(await t.callback()).toBe(1);
  });

  it("answers a message that is newer than the person's last word on what the task waits for", async () => {
    const { db } = h, t = await messageOnBlockedTask(true);
    await t.setStatus("blocked");
    await issueService(db).update(t.issueId, { blockedByIssueIds: [t.blockerId, await anotherTask(t)], actorUserId: t.userId });
    const later = new Date(Date.now() + 1_000), receipt = await t.receipt();
    await db.update(issueComments).set({ createdAt: later }).where(eq(issueComments.id, String(receipt.payload!.commentId)));
    await db.update(agentWakeupRequests).set({ requestedAt: later }).where(eq(agentWakeupRequests.id, receipt.id));
    expect(await t.callback()).toBe(1);
    expect(await t.serverPass()).toBe(1);
    expect(await t.taskState()).toMatchObject({ status: "blocked", checkout: null });
  });

  it("rechecks a personal block made under the task lock while a dependency is still open", async () => {
    const { db } = h, t = await messageOnBlockedTask(true);
    let starting: Promise<number> | undefined;
    await db.transaction(async tx => {
      // The sandbox callback locks the task before looking at the message. Hold
      // the company instead: admission takes its key share after that look.
      const companyId = (await t.receipt()).companyId;
      await tx.select({ id: companies.id }).from(companies).where(eq(companies.id, companyId)).for("update");
      const [{ pid }] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
      starting = t.callback();
      await expect.poll(async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
        where datname = current_database() and ${pid} = any(pg_blocking_pids(pid))`))[0]!.n, { timeout: 15_000 }).toBeGreaterThan(0);
      await issueService(tx as unknown as Db).update(t.issueId, { status: "blocked", actorUserId: t.userId }, tx);
    });
    expect(await starting).toBe(0);
    expect(await t.serverPass()).toBe(0);
    expect(await t.receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });

  // The provider has confirmed that a Pi start's sandbox stopped, and the callback of its cleanup looks at the saved message.
  it("a person's later block also holds the message when the stopped Pi start's sandbox reports its end", async () => {
    const { db } = h, t = await messageAfterEmptyStop("pending_cleanup", false, false, "by the provider");
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }).where(t.stopped);
    await t.setStatus("blocked");
    await t.settleLease();
    expect(await t.callback()).toBe(0);
    expect((await t.receipt()).payload?.executionWait).toMatchObject({ message: "Your message waits: the task is set to Blocked." });
    expect(await t.serverPass()).toBe(0);
    await t.setStatus("in_progress");
    expect(await t.serverPass()).toBe(1);
    expect(await t.serverPass()).toBe(1);
  });

  // The same after a Stop that met a turn. The provider confirmed the Stop and the sandbox's end, and nothing holds the task any more.
  it.each(["not blocked", "blocked before the message was written", "blocked after it", "blocked while the message is let in", "moved to backlog"] as const)(
    "a message after the confirmed Stop of a turn, on a task that a person has %s", async when => {
      const { db } = h, t = await messageAfterEmptyStop("pending_cleanup", false, false, "by the provider");
      const [run] = await db.select().from(heartbeatRuns).where(t.stopped);
      await db.insert(heartbeatRunEvents).values(["turn.started", "turn.interrupted"].map((eventType, index) => ({ companyId: run!.companyId, runId: run!.id, agentId: run!.agentId,
        seq: 900 + index, eventType, stream: "system" as const, sourceEventId: null })));
      await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } }, resultJson: { ...run!.resultJson, firstTurnDispatchCommitted: true,
        nativeCancellation: { ...(run!.resultJson!.nativeCancellation as object), dispatched: true } } }).where(t.stopped);
      if (when === "moved to backlog") await t.setStatus("backlog");
      if (when === "blocked before the message was written" || when === "blocked after it") await t.setStatus("blocked");
      if (when === "blocked before the message was written") {
        const later = new Date(Date.now() + 1_000), receipt = await t.receipt();
        await db.update(issueComments).set({ createdAt: later }).where(eq(issueComments.id, String(receipt.payload!.commentId)));
        await db.update(agentWakeupRequests).set({ requestedAt: later }).where(eq(agentWakeupRequests.id, receipt.id));
      }
      await t.settleLease();
      if (when === "not blocked" || when === "blocked before the message was written") {
        expect(await t.callback()).toBe(1);
        return;
      }
      if (when === "blocked while the message is let in") {
        let resumed: Promise<number> | undefined;
        await db.transaction(async tx => {
          await tx.select({ id: issues.id }).from(issues).where(t.task).for("update");
          resumed = t.callback();
          await expect.poll(async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
            where datname = current_database() and wait_event_type = 'Lock'`))[0]!.n, { timeout: 15_000 }).toBeGreaterThan(0);
          await issueService(tx as unknown as Db).update(t.issueId, { status: "blocked", actorUserId: t.userId }, tx);
        });
        expect(await resumed).toBe(0);
      }
      expect(await t.callback()).toBe(0);
      expect((await t.receipt()).payload?.executionWait).toMatchObject({ message: when === "moved to backlog"
        ? "Your message waits: the task is in the backlog." : "Your message waits: the task is set to Blocked." });
      expect(await t.serverPass()).toBe(0);
      await t.setStatus("in_progress");
      expect(await t.serverPass(), "it starts when the task is open again").toBe(1);
      expect(await t.serverPass(), "and only once").toBe(1);
    });

  it.each(["todo", "in_progress", "in_review"])("the server's own pass starts the message once after a person's block is lifted to %s", async status => {
    const t = await messageAfterEmptyStop();
    await t.setStatus("blocked");
    expect(await t.callback()).toBe(0);
    expect((await t.receipt()).payload?.executionWait).toMatchObject({ message: "Your message waits: the task is set to Blocked." });
    expect(await t.serverPass()).toBe(0);
    expect((await t.receipt()).status).toBe("deferred_issue_execution");
    await t.setStatus(status);
    expect(await t.serverPass()).toBe(1);
    expect(await t.serverPass()).toBe(1);
  });

  it("a message behind a settled hold also waits for the environment's cleanup, then starts once", async () => {
    const t = await messageAfterEmptyStop("pending_cleanup", true);
    const before = await t.receipt();
    expect(await t.serverPass()).toBe(0);
    const after = await t.receipt();
    expect(after).toEqual({ ...before, updatedAt: after.updatedAt });
    await t.settleLease();
    expect(await t.serverPass()).toBe(1);
    expect(await t.serverPass()).toBe(1);
  });

  // The refused message has no wait of its own on it. The live worker asks for one request, and a restart for all of them.
  it.each([["one request", true], ["all requests", false]] as const)("leaves the saved message as it was when a person's block wins, and starts it once after the lift: a pass over %s", async (_scope, one) => {
    const { db } = h;
    const t = await messageAfterEmptyStop(undefined, false, true);
    const before = await t.receipt();
    const waiting = async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
      where datname = current_database() and wait_event_type = 'Lock'`))[0]!.n;
    let settled = false, resumed: Promise<unknown> | undefined;
    await db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(t.task).for("update");
      resumed = t.callback().finally(() => { settled = true; });
      await expect.poll(async () => settled || await waiting() > 0, { timeout: 15_000 }).toBe(true);
      await issueService(tx as unknown as Db).update(t.issueId, { status: "blocked", actorUserId: t.userId }, tx);
    });
    expect(await resumed).toBe(0);
    expect(await t.receipt()).toEqual(before);
    expect(await t.serverPass(one)).toBe(0);
    await t.setStatus("in_progress");
    expect(await t.serverPass(one)).toBe(1);
    expect(await t.serverPass(one)).toBe(1);
  });

  // The live worker looks when it gets a notice or when a time is set. Nothing ages the request here, and nobody writes again.
  it.each([["without a wait", false], ["with a wait", true]] as const)("the live worker starts a message once after the lift, also right after its last look: %s", async (_what, waits) => {
    const { db } = h, t = await messageAfterEmptyStop(), errors: unknown[] = [];
    if (waits) {
      await t.setStatus("blocked");
      expect(await t.callback()).toBe(0);
    } else await db.transaction(async tx => {
      await tx.select({ id: issues.id }).from(issues).where(t.task).for("update");
      const resumed = t.callback();
      await expect.poll(async () => (await db.execute<{ n: number }>(sql`select count(*)::int as n from pg_stat_activity
        where datname = current_database() and wait_event_type = 'Lock'`))[0]!.n, { timeout: 15_000 }).toBeGreaterThan(0);
      await issueService(tx as unknown as Db).update(t.issueId, { status: "blocked", actorUserId: t.userId }, tx);
      void resumed.catch(error => { errors.push(error); });
    });
    await t.started();
    expect((await t.receipt()).payload?.executionWait !== undefined).toBe(waits);
    const work = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: error => { errors.push(error); } });
    try {
      await t.heartbeat.registerDeferredReceiptWork(work, () => true).ready;
      await t.setStatus("in_progress");
      await expect.poll(async () => (await t.receipt()).status, { timeout: 45_000, interval: 500 }).not.toBe("deferred_issue_execution");
      expect(await t.started()).toBe(1);
    } finally { await work.stop(); }
    expect(errors).toEqual([]);
  }, 90_000);

  it("a message written before the Stop stays saved in the server's own pass", async () => {
    const t = await messageAfterEmptyStop();
    await t.writtenBeforeStop();
    for (let pass = 0; pass < 2; pass++) expect(await t.serverPass()).toBe(0);
    expect((await t.receipt()).status).toBe("deferred_issue_execution");
  });

  it.each<Stop & { name: string }>([
    ...receipts.filter(stop => !stop.dispatched), { name: "deadline", pending: true, deadline: true },
  ])("holds a journaled Runner command without events: $name", async stop => {
    const { companyId, issueId, runId, settle } = await seed(stop);
    const identity = { runnerInstanceId: "runner-1", environmentLeaseId: "environment-lease-1",
      normalizedSessionId: "session-1", runId, turnId: `turn-${runId}`, itemId: `item-${runId}` };
    const prepare = { schema: "paperclip.prp.command.v1", commandId: "command_prp_00000001", controllerSeq: 1, type: "run.prepare",
      issuedAt: new Date().toISOString(), payload: {}, status: "completed", result: null };
    const state = { schema: "paperclip.runner.durable.control-plane-state.v2", identity, tickets: {}, leases: {}, connectionCount: 1,
      commandDeliveryCounts: {}, duplicateCommandResults: 0, freshBootstraps: 0, malformedFrames: 0, lastLeaseId: null,
      lastLeaseExpiresAt: null, checkpointEventPolicy: "control-v1" };
    const records = new Map<string, string>([
      ["header", JSON.stringify({ schema: "paperclip.runner.controller-checkpoint.v2", runnerVersion: "0.1.0",
        runnerDigest: `sha256:${createHash("sha256").update("runner").digest("hex")}`, state })],
      ["cursor", JSON.stringify({ ackedSourceSeq: 0, replayDeliveries: 0, commandCount: 1, eventCount: 0 })],
      ["command:1", JSON.stringify(prepare)],
    ]);
    await h.db.transaction(tx => insertMigratedNativeRunnerCheckpoint(tx, { companyId, issueId, runId },
      decodeDurablePrpCheckpoint(records)));
    const { released, settled } = await settle();
    expect(released).toMatchObject({ status: stop.deadline ? "in_progress" : "blocked", holds: [{ status: "active" }] });
    expect(settled).toMatchObject({ status: "blocked", holds: [{ outcome: "blocked" }] });
  });

  it.each<Stop & { name: string }>([
    ...receipts.filter(stop => !stop.dispatched), { name: "deadline", pending: true, deadline: true },
  ])("keeps the hold once the server has asked for a Runner process: $name", async stop => {
    const { released, settled } = await (await seed({ ...stop, event: "native.process_start_requested" })).settle();
    expect.soft(released).toMatchObject({ status: stop.deadline ? "in_progress" : "blocked", holds: [{ status: "active" }] });
    expect(settled).toMatchObject({ status: "blocked", holds: [{ status: "resolved", outcome: "blocked" }] });
  });

  it("keeps the hold if a checkpoint cannot be decoded", async () => {
    const { companyId, issueId, runId, settle } = await seed();
    await h.db.insert(nativeRunnerCheckpoints).values({ companyId, issueId, runId, part: "cursor", material: {} });
    expect((await settle()).released).toMatchObject({ status: "blocked", holds: [{ status: "active" }] });
  });

  it("ignores work recorded by another company and run", async () => {
    const { companyId, workerId } = await h.seedCompany("ALT");
    const [run] = await h.db.insert(heartbeatRuns).values({
      companyId, agentId: workerId, status: "running", invocationSource: "automation", runtimeMode: "native",
    }).returning();
    await h.db.insert(heartbeatRunEvents).values({ companyId, runId: run!.id, agentId: workerId,
      seq: 1, eventType: "turn.started", sourceEventId: randomUUID() });
    expect(await (await seed()).settle()).toEqual({ released: clear, settled: clear });
  });
});

describeEmbeddedPostgres("admission after a native startup Stop", () => {
  const fixture = nativeRestartFixture();
  let endWork = async () => {};
  afterEach(async () => { await endWork(); endWork = async () => {}; vi.unstubAllEnvs(); });

  /** With `shared`, this server shares its database with others: its delivery work starts the runs. */
  async function started(shared = false) {
    if (shared) vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    const t = await longTaskConversation(fixture, { history: 0, bytes: 0, runs: 0, actionsPerRun: 0 });
    if (shared) endWork = await shareWork(t.db, fixture.current.temporary.connectionString, t.heartbeat);
    const first = await t.send("Check the draft.");
    expect(first.run.nativeSessionId).toBeTruthy();
    return { ...t, first };
  }

  async function stopped(stop: Stop, shared = false) {
    const t = await started(shared);
    const { db, companyId, agentId, issueId, person, first } = t;
    const runId = randomUUID(), intentAuditId = randomUUID(), now = new Date(), pressed = new Date(now.getTime() - 100);
    const requestedAt = pressed.toISOString();
    const actor = { cancelledByActorType: "user", cancelledByUserId: person };
    const [run] = await db.insert(heartbeatRuns).values({
      companyId, id: runId, agentId, issueId, nativeIssueId: issueId, nativeSessionId: first.run.nativeSessionId,
      runtimeMode: "native", status: stop.deadline ? "running" : "cancelled", errorCode: stop.deadline ? null : "cancelled",
      ...(stop.deadline ? { executionControlDeadlineAt: pressed, runnerInstanceId: randomUUID() } : {}),
      invocationSource: "automation", responsibleUserId: person, contextSnapshot: { issueId, taskId: issueId },
      startedAt: pressed, finishedAt: stop.deadline ? null : now,
      resultJson: {
        ...actor, cancellation: { ...requestedRunCancellation(actor, "Cancelled"), recordedAt: requestedAt },
        startupCancellation: { requestedAt, beforeNativeSelection: false }, executionCancellation: { state: "requested", requestedAt },
        personStop: { userId: person, requestedAt, returned: [] },
        nativeCancellation: { schema: "paperclip.native-cancellation.v1", companyId, issueId, runId,
          scope: "run", reasonCode: "cancellation_run_only", recordedAt: requestedAt,
          dispatched: stop.dispatched ?? false, ...(stop.stamped ? { beforeProviderTurn: true } : {}),
          intentId: `native-cancellation:${randomUUID()}`, intentAuditId, effects: ["release_run_resources"],
          ...(stop.deadline ? { dispatchState: "pending" }
            : { dispatchState: "acknowledged", acknowledgementAuditId: randomUUID() }) },
      },
    }).returning();
    await auditIntent(db, { companyId, runId, agentId, id: intentAuditId });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", attempt: 1 });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const release = async () => {
      if (stop.deadline) {
        await reconcileAbandonedExecutionControl(db);
        await settleUnrecoverableExecutions(db, new Date(Date.now() + 2000));
      } else await releaseFor(db, companyId, issueId)({ companyId, runId, now: new Date() });
    };
    return { ...t, first, run: run!, release, pressed };
  }

  // This Runner uses the repository's unmanaged provider fixture. Compare
  // actual provider opens, not a rule about who ought to share a session.
  async function followUp(stop: Stop | null, other: boolean, saved = false, reset = false) {
    const interrupted = stop ? await stopped(stop) : null;
    const t = interrupted ?? await started();
    const { db, issueId, companyId, agentId } = t;
    const writer = other ? randomUUID() : t.person;
    if (writer !== t.person) {
      await db.insert(authUsers).values({ id: writer, name: "Member", email: `${writer}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: writer, status: "active", membershipRole: "owner" });
    }
    if (interrupted && !saved) await interrupted.release();
    const createdAt = saved && interrupted ? new Date(interrupted.pressed.getTime() + 50) : new Date();
    const [comment] = await db.insert(issueComments).values({
      companyId, issueId, authorType: "user", authorUserId: writer, body: "Check the revision.", createdAt,
    }).returning();
    const commentId = comment!.id;
    const context = { issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeCommentIds: [commentId],
      source: "issue.comment", wakeReason: "issue_commented", ...(reset ? { forceFreshSession: true } : {}) };
    const payload = { issueId, commentId, mutation: "comment" };
    if (saved && interrupted) {
      const [wake] = await db.insert(agentWakeupRequests).values({
        companyId, agentId, requestedAt: createdAt, requestedByActorType: "user", requestedByActorId: writer,
        source: "automation", triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
        payload: { ...payload, _paperclipWakeContext: context },
      }).returning();
      await interrupted.release();
      await t.heartbeat.resumeRemoteStopComments(interrupted.run, wake!.id);
    } else {
      await t.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: writer, payload, contextSnapshot: context });
    }
    await t.drain();
    const runs = await t.runs();
    expect(runs).toHaveLength(stop ? 3 : 2);
    const next = runs.at(-1)!;
    expect(next.status).toBe("succeeded");
    expect(next.nativeSessionId).toBeTruthy();
    expect(next.responsibleUserId).toBe(writer);
    const replies = await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
      eq(issueComments.createdByRunId, next.id), eq(issueComments.authorAgentId, agentId)));
    expect(replies).toHaveLength(1);
    const notices = await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, companyId), eq(issueComments.issueId, issueId),
      sql`${issueComments.presentation}->>'kind' = 'system_notice'`,
      sql`${issueComments.conversationSessionGeneration} is not null`, sql`${issueComments.metadata}->>'sourceRunId' = ${next.id}`));
    const turns = await t.turns();
    expect(turns).toHaveLength(2);
    return {
      sameConversation: next.nativeSessionId === t.first.run.nativeSessionId,
      resumed: next.sessionIdBefore === t.first.run.sessionIdAfter,
      sameThread: turns[1]!.thread === turns[0]!.thread,
      reset: next.contextSnapshot?.forceFreshSession === true,
      explicit: !!next.contextSnapshot?.explicitUserContinuation,
      newSession: notices.length > 0,
    };
  }

  realProcessIt.each(["same", "other"] as const)("matches ordinary admission for the %s writer", async who => {
    const other = who === "other";
    const ordinary = await followUp(null, other);
    expect(ordinary).toEqual({ sameConversation: true, resumed: true, sameThread: true, reset: false, explicit: false, newSession: false });
    for (const stop of [{}, { stamped: true }]) {
      expect.soft(await followUp(stop, other)).toEqual(ordinary);
    }
  }, 300_000);

  realProcessIt.each(receipts.filter(stop => !stop.dispatched))("preserves the saved writer's request and reset: $name", async stop => {
    for (const reset of [false, true]) {
      const ordinary = await followUp(null, true, false, reset);
      expect(ordinary.sameThread).toBe(!reset);
      expect(await followUp(stop, true, true, reset)).toEqual(ordinary);
    }
  }, 300_000);

  // The server had asked for this start's Runner before the Stop ended it, so what it left was known when the Stop was settled: the next
  // message is an ordinary one, whether the task got a hold for it or not. Only work that shows after the end makes it begin anew.
  for (const [servers, shared] of [["one server", false], ["one of several servers", true]] as const) realProcessIt.each([
    ["goes on", "its hold is settled", {}], ["goes on", "a person closed its card as a false positive", {}],
    ["goes on", "the task was already done when its Stop was settled", {}], ["goes on", "the hold of its unconfirmed Stop is settled", { deadline: true }],
    ["goes on", "only its files were held, and they are saved", { stamped: true }], ["goes on", "the message waited until its files were saved", { stamped: true }],
    ["begins anew", "its work shows only after the Stop, and nothing is held", {}],
    ["begins anew", "its work shows only after its files were saved", { stamped: true }],
  ] as const)(`the next message after a stopped start %s when %s (${servers})`, async (what, when, stop) => {
    const t = await stopped(stop, shared), { db, companyId, issueId, agentId, person } = t, runId = t.run.id;
    const late = what === "begins anew", files = when.includes("files"), waited = when.includes("waited"), done = when.includes("done");
    const ofRun = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)), ofTask = and(eq(issues.companyId, companyId), eq(issues.id, issueId));
    const asksForRunner = async () => {
      await db.insert(heartbeatRunEvents).values({ companyId, runId, agentId, seq: 1, eventType: "native.process_start_requested", stream: "system",
        ...(late ? {} : { createdAt: t.pressed }) });
      await db.update(heartbeatRuns).set({ nextEventSeq: 2 }).where(ofRun);
    };
    if (!late) await asksForRunner();
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: person, body: "Check the revision.",
      ...(waited ? { createdAt: new Date(t.pressed.getTime() + 50) } : {}) }).returning();
    const commentId = comment!.id, payload = { issueId, commentId, mutation: "comment" };
    const context = { issueId, taskId: issueId, commentId, wakeCommentId: commentId, wakeCommentIds: [commentId], source: "issue.comment", wakeReason: "issue_commented" };
    let wakeId: string | undefined;
    if (files) {
      const saveId = randomUUID();
      const [hold] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation",
        status: "resolved", outcome: "blocked", ownerType: "system", returnOwnerAgentId: agentId, resolvedAt: new Date(), fingerprint: `native-workspace:${runId}`,
        nextAction: "Keep the saved files.", evidence: { runId, automaticRecovery: { runId, replay: "blocked", policy: "preserve_without_replay_v1" }, ...savedFilesEvidence(runId, saveId) } }).returning();
      await db.insert(workspaceOperations).values({ id: saveId, companyId, issueId, heartbeatRunId: runId, phase: "workspace_recovery",
        status: "succeeded", finishedAt: new Date(), metadata: { recoveryActionId: hold!.id, storage: "remote_workspace" } });
      await db.insert(workspaceOperations).values({ companyId, issueId, heartbeatRunId: runId, phase: "workspace_finalize",
        status: "succeeded", finishedAt: new Date(), metadata: { owningService: "workspace_recovery", preservationOperationIds: [saveId] } });
      await db.update(issues).set({ executionRunId: null, checkoutRunId: null }).where(ofTask);
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: "native_retry_cancelled" }).where(eq(nativeRunFinalizations.runId, runId));
      await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } } }).where(ofRun);
      if (waited) {
        const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, requestedAt: comment!.createdAt, requestedByActorType: "user", requestedByActorId: person,
          source: "automation", triggerDetail: "system", reason: "issue_commented", status: "deferred_issue_execution",
          payload: { ...payload, executionWait: { recoveryActionId: hold!.id, reason: "workspace_repair_required" }, _paperclipWakeContext: context } }).returning();
        wakeId = wake!.id;
      }
    } else if (late) await t.release();
    else if (done) {
      await db.update(issues).set({ status: "done" }).where(ofTask);
      await t.release();
      expect(await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId)))).toEqual([]);
      await db.update(issues).set({ status: "in_progress" }).where(ofTask);
    }
    else {
      if ("deadline" in stop) await reconcileAbandonedExecutionControl(db);
      else await t.release();
      const held = await db.update(issueRecoveryActions).set({ status: "resolved", outcome: when.includes("false positive") ? "false_positive" : "restored", resolvedAt: new Date() })
        .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.status, "active"))).returning();
      expect(held, "the Stop left a hold").toHaveLength(1);
      await db.update(issues).set({ status: "in_progress", blockedTransitionAt: null }).where(ofTask);
    }
    if (late) await asksForRunner();
    if (wakeId) {
      const [run] = await db.select().from(heartbeatRuns).where(ofRun);
      await t.heartbeat.resumeRemoteStopComments(run!, wakeId);
    } else await t.heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: person,
      payload, contextSnapshot: context });
    await t.drain();
    const runs = await t.runs(), next = runs.at(-1)!, turns = await t.turns();
    expect(runs, "the message starts").toHaveLength(3);
    expect(next.status, next.error ?? "").toBe("succeeded");
    expect(next.contextSnapshot?.explicitUserContinuation, "an ordinary message").toBeUndefined();
    expect({ sameConversation: next.nativeSessionId === t.first.run.nativeSessionId, sameThread: turns.at(-1)!.thread === turns[0]!.thread })
      .toEqual({ sameConversation: !late, sameThread: !late });
  }, 180_000);

  realProcessIt.each(receipts)("uses the responsible person's task conversation for a system wake: $name", async stop => {
    const t = await stopped(stop);
    await t.release();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved",
      payload: { issueId: t.issueId }, requestedByActorType: "system",
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, source: "issue.blockers_resolved", wakeReason: "issue_blockers_resolved" } });
    await t.drain();
    const runs = await t.runs();
    expect(runs).toHaveLength(3);
    expect(runs[2]).toMatchObject({ status: "succeeded", responsibleUserId: t.person, nativeSessionId: t.first.run.nativeSessionId });
    expect(runs[2]!.contextSnapshot?.explicitUserContinuation).toBeUndefined();
    const turns = await t.turns();
    expect(turns).toHaveLength(2);
    expect(turns[1]!.thread).toBe(turns[0]!.thread);
  }, 180_000);
});
