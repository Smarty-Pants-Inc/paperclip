import { sameRunResumeClaimEntry } from "./scheduled-resume-continuation.js";
import { liveNativeFinalizationReserved } from "./live-native-finalization.js";
import {
  appendBoundedRecoveryHistory,
  persistedWarmLifecyclePolicy,
  PREDECESSOR_WARM_OWNER_DEFER_ROUTING,
  predecessorWarmOwner,
  predecessorWarmOwnerRetryAt,
  warmSessionOwnerClosed,
} from "./native-restart-recovery.js";
import { endOwnerWaitAtBound, WARM_OWNER_HANDOVER_TIMEOUT_MS, warmOwnerHandoverHint } from "./native-controller-recovery.js";
import { PROVIDER_WORK_EVENT_TYPES } from "./stopped-follower.js";
import { hasNativeExecutionStartEvidence } from "./native-execution-start-evidence.js";
import { parkRefusedWaiterInput } from "./native-predispatch-input.js";
import { lockQueuedStopWakes } from "../person-stop-before-turn.js";
import { notifyNativeFinalizationWork } from "../native-finalization-notifications.js";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { notifyChatRunMilestones } from "../chat-run-milestone-notifications.js";
import { notifyTerminalWorkspaceWork } from "../terminal-workspace-work.js";
import { notifyLiveRunRecovery } from "../live-run-recovery-notifications.js";
import { currentControllerProcessStamp } from "../controller-process-identity.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES } from "./native-session-resumption-statuses.js";
import { NATIVE_AGENT_DIRECTORY_BUSY_WAIT, NATIVE_RESUME_PREPARATION_FAILED, NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { dueWithinOwnerWaitBound, FROM_SAME_RUN_CLAIM_KEY } from "./same-run-resume-disposition.js";
import { notifyExternalAgentSettlement } from "../../modules/external-agents/index.js";
import { pendingNativeRunProjectionCondition } from "./native-run-projection.js";
import { wakeWorkspaceWaitersAfterRunEnded } from "../workspace-busy-wake-after-run-end.js";
import { answeredConversationStatusCondition, nativeStatusReassessmentSourceIsSuperseded, reassessNativeStatusFromSource } from "./native-status-reassessment.js";
import { resolveNativeReconciliationStatus } from "./native-reconciliation-status.js";
export { resolveNativeReconciliationStatus, type NativeReconciliationFacts } from "./native-reconciliation-status.js";
import { pendingNativeStatusEffectsCondition } from "./native-pending-effect-work.js";
import { notifyUnsafeWorkspaceExportRunChange } from "../unsafe-workspace-export-notifications.js";
import { notifyCancelledWorkspacePreservation } from "../cancelled-workspace-preservation-notifications.js";
import { notifyInstructionCollection } from "../instruction-collection-notifications.js";
import type { WorkspaceWorkers } from "../plugin-workspaces.js";
import { recoverLegacyUnsafeWorkspaceExports } from "./native-workspace-export-recovery.js";
import { dismissAutomaticCompletionReviews } from "./automatic-completion-reviews.js";
import { logger } from "../../middleware/logger.js";
import { DELIVERY_QUEUES, notifyDeliveryWork, subscribeDeliveryWork } from "../delivery-work-notifications.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import {
  createOwnershipReportState,
  DEFERRED_INTENT_NOT_PROMOTED,
  USER_COMMENT_DROPPED_BY_STALE_RUN,
  USER_COMMENT_WITHOUT_WAKE,
  ownershipReportFingerprint,
  recheckSettlingKinds,
  runOwnershipReconciliationPass,
  type OwnershipReport,
} from "../recovery/ownership-invariant-report.js";
import { deferredWorkIntentWait, promoteDeferredWorkIntents, saveUndeliveredUserComments } from "../work-intent-outbox.js";
import { notifyQueuedRunDispatch } from "../run-dispatch-notifications.js";
import { QUEUED_RUN_NOT_DISPATCHED } from "../queued-run-dispatch-liveness.js";
import { createHash, randomUUID } from "node:crypto";
import { and, asc, desc, eq, gt, inArray, isNotNull, isNull, lt, lte, not, notInArray, or, sql, type SQL } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import {
  environmentLeases,
  heartbeatRunEvents,
  heartbeatRuns,
  issues,
  nativeRunFinalizations,
  nativeRunnerCheckpoints,
  nativeRunResults,
  statusDecisionEffects,
  statusDecisions,
  workAssessments,
  workspaceOperations,
} from "@paperclipai/db";
import {
  finalizeNativeRun,
  recordNativeFinalizationFailure,
  repairCommittedNativeReviewResponse,
  repairCommittedNativeChatResponse,
} from "./native-run-finalizer.js";
import {
  dispatchPendingNativeStatusEffects,
} from "./status-decision-committer.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { issueService } from "../issues.js";
import { emitAgentTaskRun } from "../agent-task-run-telemetry.js";
import { isNewTerminalRunFailure, reportRunFailure } from "../run-failure-report.js";
import { attemptNativeWorkspaceFinalization, recordNativeWorkspaceFinalizationFailure } from "./native-workspace-finalizer.js";
import { dismissObsoleteNativePolicyReviews } from "./obsolete-policy-reviews.js";
import {
  cleanupNativeWorkspaceSync,
  readNativeWorkspaceSyncReference,
} from "./native-workspace-sync.js";
import type { EnvironmentRuntimeService } from "../environment-runtime.js";
import { createNativeReconciliationPassTiming } from "./native-reconciliation-timing.js";
import {
  isNativeRunnerOwnershipHeld,
  nativeRunnerOwnershipNotHeldCondition,
} from "./native-runner-ownership.js";
import {
  type NativeAuthoritativeIssueStatus,
} from "./status-arbiter.js";

import { admitNativeSessionResumptionAgent, nativeSessionResumptionStopped, restoreNativeSessionExecution } from "./native-session-resumption-admission.js";
import { retireSupersededNativeRetry } from "./native-superseded-retry.js";
import { legacyWorkspaceRecoveryNotMigrated } from "../legacy-workspace-recovery-migration.js";

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};
}

/** `attempt` is the coordinator attempt the claim saw; the executor bumps it when it takes provider ownership. */
export type NativeSessionResumeClaim = { runId: string; leaseOwner: string; attempt: number };

export { reconcileRetainedNativeSessionCleanups } from "./retained-native-session-cleanup.js";

export async function dispatchNativeSessionResumptions(input: {
  db: Db;
  runnerInstanceId: string;
  runIds?: string[];
  now?: Date;
  limit?: number;
  dispatch: (claim: NativeSessionResumeClaim) => void;
  onEnded: (run: typeof heartbeatRuns.$inferSelect) => Promise<void>;
  deferIneligible?: boolean;
  onError?: (error: unknown) => void;
  /** Called for each candidate the claim deferred instead of claiming. */
  onDeferred?: (runId: string, recheckInMs?: number) => void;
}) {
  const claims = await claimNativeSessionResumptions(input);
  for (const claim of claims) input.dispatch(claim);
  return claims;
}

// Called only under the claim's task, coordinator and run locks. A refusal must not strand a
// named wait on the per-run path (which otherwise leaves ineligible candidates unscheduled).
async function refuseWarmOwnerWaiter(tx: Parameters<Parameters<Db["transaction"]>[0]>[0],
  issue: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect, coordinator: typeof nativeRunFinalizations.$inferSelect,
  refusedBy: string, canSettle: boolean,
): Promise<false | { deferredUntil: Date; recheckInMs: number } | { ended: typeof heartbeatRuns.$inferSelect }> {
  const detail = record(coordinator.failureDetail);
  const wait = record(detail.waitingForOwner);
  if (coordinator.failureCode !== NATIVE_RETAINED_OWNER_WAIT || typeof wait.runId !== "string"
    || typeof wait.controllerBootId !== "string" || run.status !== "running" || run.processStartedAt
    || run.resultJson?.startupCancellation || run.resultJson?.personStop || run.resultJson?.personStopHeld
    || nativeSessionResumptionStopped(run, coordinator)) return false;

  // A caller's due time is not authority to expire a peer's lease or the handover itself.
  const [clock] = await tx.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
  const now = new Date(clock.now);
  // A fast worker may already consider the stored deadline past. Return the remaining
  // interval as measured by the database, so it keeps a local deadline even in that case.
  const defer = (deferredUntil: Date) => ({ deferredUntil, recheckInMs: deferredUntil.getTime() - now.getTime() });
  if (coordinator.leaseOwner && coordinator.leaseExpiresAt && coordinator.leaseExpiresAt > now) return defer(coordinator.leaseExpiresAt);
  if (coordinator.nextAttemptAt && coordinator.nextAttemptAt > now) return defer(coordinator.nextAttemptAt);
  const since = typeof wait.since === "string" ? Date.parse(wait.since) : NaN;
  const waitedMs = now.getTime() - since;
  const recheck = async (deferredUntil: Date) => {
    await notifyLiveRunRecovery(tx, { companyId: run.companyId, runId: run.id, agentId: run.agentId });
    await tx.update(nativeRunFinalizations).set({ nextAttemptAt: deferredUntil, updatedAt: now })
      .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, run.id)));
    return defer(deferredUntil);
  };
  const retryAt = new Date(now.getTime() + 30_000);
  if (!Number.isFinite(since) || waitedMs < WARM_OWNER_HANDOVER_TIMEOUT_MS) {
    return recheck(dueWithinOwnerWaitBound(retryAt, wait, WARM_OWNER_HANDOVER_TIMEOUT_MS));
  }

  // Only the never-started wait can end this way. A provider turn or a checkpoint of this
  // run's own belongs to ordinary recovery, not to the inherited session's owner wait.
  const recovery = record(run.resultJson?.executionRecovery);
  if (!canSettle || detail.providerSessionEstablished !== false || detail.providerEventsExist !== false
    || run.sessionIdAfter || recovery.providerWorkStarted === true || await hasNativeExecutionStartEvidence(tx, run)) return false;
  const [work] = await tx.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.id),
    inArray(heartbeatRunEvents.eventType, PROVIDER_WORK_EVENT_TYPES))).limit(1);
  if (work) return false;
  const [result] = await tx.select({ id: nativeRunResults.id }).from(nativeRunResults)
    .where(and(eq(nativeRunResults.companyId, run.companyId), eq(nativeRunResults.runId, run.id))).limit(1);
  if (result) return false;
  const [ownCheckpoint] = await tx.select({ id: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints)
    .where(and(eq(nativeRunnerCheckpoints.companyId, run.companyId), eq(nativeRunnerCheckpoints.runId, run.id))).limit(1);
  if (ownCheckpoint) return false;
  // Stop-and-retain closes local warm sessions only. A peer may still be saving its
  // completed turn on this allocation after the old lease expires. Require its own
  // close receipt, not elapsed time or a different boot's close, before any stop.
  const [reusable] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
    eq(environmentLeases.companyId, run.companyId), eq(environmentLeases.heartbeatRunId, run.id),
    eq(environmentLeases.leasePolicy, "reuse_by_environment"))).for("share").limit(1);
  if (reusable) {
    if (!run.nativeSessionId || !isUuidLike(wait.runId) || wait.runId === run.id) return recheck(retryAt);
    const [owner] = await tx.select({ controllerBootId: nativeRunFinalizations.controllerBootId,
      failureDetail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
      .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, nativeRunFinalizations.runId)))
      .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.runId, wait.runId),
        eq(nativeRunFinalizations.issueId, issue.id), eq(nativeRunFinalizations.controllerBootId, wait.controllerBootId),
        eq(heartbeatRuns.nativeIssueId, issue.id), eq(heartbeatRuns.agentId, run.agentId),
        eq(heartbeatRuns.nativeSessionId, run.nativeSessionId), eq(heartbeatRuns.status, "succeeded")))
      .for("share").limit(1);
    if (!owner || !warmSessionOwnerClosed(owner)) return recheck(retryAt);
  }
  // Another run may already own the issue, in which case release creates no continuation
  // hold. Park the input before ending this run, atomically with the terminal write. The
  // ordinary release hook uses this same source-run key and cannot make a second copy.
  if (!await parkRefusedWaiterInput(tx, issue, run)) return recheck(retryAt);
  const scope = { companyId: run.companyId, runId: run.id, agentId: run.agentId, issueId: coordinator.issueId };
  await notifyNativeFinalizationWork(tx, scope);
  await notifyExecutionRunWork(tx, scope);
  await notifyChatRunMilestones(tx, scope);
  await notifyTerminalWorkspaceWork(tx, `issue:${scope.issueId}`);
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.accounting, run.companyId);
  await notifyInstructionCollection(tx, scope);
  await notifyCancelledWorkspacePreservation(tx, scope);
  await notifyUnsafeWorkspaceExportRunChange(tx, run);
  const timeout = await endOwnerWaitAtBound(tx, { ...scope, run, now, waitedMs, refusedBy,
    waitingForOwner: { runId: wait.runId, controllerBootId: wait.controllerBootId }, waitingSince: new Date(since).toISOString() });
  const [ended] = await tx.update(heartbeatRuns).set({
    status: "failed", finishedAt: now, executionControlDeadlineAt: null, errorCode: timeout.code,
    resultJson: { ...run.resultJson, executionRecovery: { ...recovery, providerWorkStarted: false } },
    error: `Stopped waiting for the controller that holds this task's session: ${timeout.message}. The task keeps its session.`,
    updatedAt: now,
  }).where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id))).returning();
  return { ended };
}

/**
 * Claims explicit, result-less retryable failures for same-run recovery.
 * Merely expired `observed` ownership stays blocked because lease expiry alone
 * does not prove that the original provider owner stopped. Eligibility remains
 * independent of the live feature flag and legacy scheduler.
 */
export async function claimNativeSessionResumptions(input: {
  db: Db;
  runnerInstanceId: string;
  runIds?: string[];
  now?: Date;
  limit?: number;
  deferIneligible?: boolean;
  onError?: (error: unknown) => void;
  /** Called for each candidate the claim deferred instead of claiming. */
  onDeferred?: (runId: string, recheckInMs?: number) => void;
  /** Only a dispatcher able to release an ended run may take it terminal. */
  onEnded?: (run: typeof heartbeatRuns.$inferSelect) => Promise<void>;
}): Promise<NativeSessionResumeClaim[]> {
  const now = input.now ?? new Date();
  const candidates = await input.db
    .select({ runId: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, issueId: nativeRunFinalizations.issueId })
    .from(heartbeatRuns)
    .innerJoin(
      nativeRunFinalizations,
      and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)),
    )
    .where(
      and(
        eq(heartbeatRuns.runtimeMode, "native"),
        legacyWorkspaceRecoveryNotMigrated(),
        nativeRunnerOwnershipNotHeldCondition(),
        isNull(heartbeatRuns.processPid),
        isNull(heartbeatRuns.processGroupId),
        isNull(nativeRunFinalizations.resultId),
        eq(nativeRunFinalizations.phase, "retryable_failure"),
        sql`coalesce(${nativeRunFinalizations.failureDetail}->>'restartOnlyRouting', '') <> ${PREDECESSOR_WARM_OWNER_DEFER_ROUTING}`,
        or(
          isNull(nativeRunFinalizations.nextAttemptAt),
          lte(nativeRunFinalizations.nextAttemptAt, now),
        ),
        or(
          isNull(nativeRunFinalizations.leaseOwner),
          isNull(nativeRunFinalizations.leaseExpiresAt),
          lte(nativeRunFinalizations.leaseExpiresAt, now),
        ),
        ...(input.runIds?.length
          ? [inArray(heartbeatRuns.id, input.runIds)]
          : []),
      ),
    )
    .orderBy(sql`${nativeRunFinalizations.nextAttemptAt} asc nulls first`, asc(nativeRunFinalizations.runId))
    .limit(input.limit ?? 25);

  const claims: NativeSessionResumeClaim[] = [];
  for (const candidate of candidates) {
    const leaseOwner = `${input.runnerInstanceId}:resume:${randomUUID()}`;
    let terminalRunToEmit: typeof heartbeatRuns.$inferSelect | null = null;
    let endedRunningRun = false;
    let claimFailed = false;
    let claimedAttempt = 0;
    let leaseLiveByDatabaseClock = false;
    let restartOnlyRouted = false;
    let ownerWaitDeferred = false;
    // The check that left the candidate unclaimed, named when the candidate is deferred.
    let refusedBy = "claim_failed";
    const claimed = await input.db.transaction(async (tx) => {
      endedRunningRun = false;
      await tx.execute(sql`select set_config('statement_timeout', '10000', true), set_config('lock_timeout', '2000', true)`);
      // FOR UPDATE, not NO KEY UPDATE: the task update below locks this issue FOR UPDATE again, and a
      // weaker first lock would make that an upgrade, which deadlocks with a reader that holds the
      // issue's KEY SHARE and waits for the run.
      const [issue] = await tx.select().from(issues).where(and(
        eq(issues.companyId, candidate.companyId), eq(issues.id, candidate.issueId),
      )).for("update").limit(1);
      if (!issue) { refusedBy = "issue_missing"; return false; }
      const [coordinator] = await tx.select().from(nativeRunFinalizations).where(and(
        eq(nativeRunFinalizations.companyId, candidate.companyId), eq(nativeRunFinalizations.runId, candidate.runId),
        eq(nativeRunFinalizations.issueId, issue.id),
      )).for("update").limit(1);
      // A routed Stop and a handback take the issue's queued wakes before the run.
      if (coordinator?.failureCode === NATIVE_RETAINED_OWNER_WAIT && crossProcessWorkEnabled()) {
        await lockQueuedStopWakes(tx, candidate);
      }
      const [run] = await tx.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, candidate.companyId), eq(heartbeatRuns.id, candidate.runId),
        eq(heartbeatRuns.nativeIssueId, issue.id),
      )).for("update").limit(1);
      if (!run || !coordinator || run.runnerProfileJson?.legacyWorkspaceRecoveryMigration != null) { refusedBy = "run_not_resumable"; return false; }
      const retiredSuperseded = await retireSupersededNativeRetry(tx as unknown as Db, {
        run, coordinator, issueExecutionRunId: issue.executionRunId, now,
      });
      if (retiredSuperseded) {
        if (isNewTerminalRunFailure(run, retiredSuperseded)) {
          terminalRunToEmit = retiredSuperseded;
        }
        return false;
      }
      const row = { run, coordinator };
      refusedBy = row.run.runtimeMode !== "native" ? "not_native"
        : isNativeRunnerOwnershipHeld(row.run) ? "runner_ownership_held"
        : row.run.processPid !== null || row.run.processGroupId !== null ? "process_identity"
        : row.coordinator.resultId ? "result_recorded"
        : row.coordinator.phase !== "retryable_failure" ? "phase"
        : row.coordinator.nextAttemptAt && row.coordinator.nextAttemptAt > now ? "not_due"
        : row.coordinator.leaseOwner && row.coordinator.leaseExpiresAt && row.coordinator.leaseExpiresAt > now ? "lease_live"
        : "run_status";
      if (
        row.run.runtimeMode !== "native" ||
        isNativeRunnerOwnershipHeld(row.run) ||
        row.run.processPid !== null ||
        row.run.processGroupId !== null ||
        row.coordinator.resultId ||
        row.coordinator.phase !== "retryable_failure" ||
        (row.coordinator.nextAttemptAt &&
          row.coordinator.nextAttemptAt > now) ||
        (row.coordinator.leaseOwner &&
          row.coordinator.leaseExpiresAt &&
          row.coordinator.leaseExpiresAt > now) ||
        !["running", "failed"].includes(row.run.status)
      )
        return false;

      const failureDetail = record(row.coordinator.failureDetail);
      // Enforce persisted restart-only routing under the row lock: runs deferred for a live
      // predecessor warm owner belong exclusively to claimNativeRestartRecoveries.
      if (failureDetail.restartOnlyRouting === PREDECESSOR_WARM_OWNER_DEFER_ROUTING) {
        restartOnlyRouted = true;
        return false;
      }
      const admission = (NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES as readonly string[]).includes(issue.status)
        ? await admitNativeSessionResumptionAgent(tx as unknown as Db, { issue, run, coordinator })
        : { refused: "task_status" };
      if (!("agent" in admission)) {
        refusedBy = admission.refused;
        const result = await refuseWarmOwnerWaiter(tx, issue, run, coordinator, refusedBy, !!input.onEnded);
        if (result && "ended" in result && isNewTerminalRunFailure(run, result.ended)) terminalRunToEmit = result.ended;
        return result;
      }
      const { agent } = admission;
      refusedBy = "claim_failed";
      const profile = row.run.runnerProfileJson ?? {};
      const persistedInput = profile.nativeExecutionInput;
      const checkpoint = profile.sessionCheckpoint;
      const originalFailureCode =
        typeof failureDetail.originalFailureCode === "string"
          ? failureDetail.originalFailureCode
          : row.run.errorCode ?? row.coordinator.failureCode
            ?? "native_session_interrupted";
      const providerEvent = await tx
        .select({ id: heartbeatRunEvents.id })
        .from(heartbeatRunEvents)
        .where(
          and(
            eq(heartbeatRunEvents.runId, row.run.id),
            inArray(heartbeatRunEvents.eventType, [
              "harness.ready",
              "session.started",
              "session.resumed",
              "session.updated",
              "turn.started",
              "provider.event",
              "provider.rpc_result",
            ]),
          ),
        )
        .limit(1)
        .then((rows) => rows[0] ?? null);
      const checkpointRecord = record(checkpoint);
      const checkpointHasProviderIdentity =
        (typeof checkpointRecord.providerSessionId === "string"
          && checkpointRecord.providerSessionId.length > 0)
        || Object.keys(record(checkpointRecord.providerIdentity)).length > 0;
      // A same-run retry past its first provider attempt that did no provider work of its own carries its
      // predecessor's session. While the predecessor's warm owner is live, the owner wait cannot take it once leased
      // (it admits only an attempt that has not started), so it waits here, under this lock and before any lease:
      // the first time it meets the owner is kept, the owner is asked to hand over, and it is due again at the
      // owner's next re-check, never past the hand-over bound. At the bound it is claimed, and its attempt's owner
      // wait ends the run before any provider turn with the session kept.
      let inheritedRetryPastFirstAttempt = false;
      if (
        !providerEvent
        && row.coordinator.attempt > 0
        && (row.coordinator.failureCode === NATIVE_RESUME_PREPARATION_FAILED || row.coordinator.failureCode === NATIVE_AGENT_DIRECTORY_BUSY_WAIT)
        && checkpointHasProviderIdentity
        && persistedWarmLifecyclePolicy(profile) !== null
      ) {
        const [ownAuthority] = await tx.select({ runId: nativeRunnerCheckpoints.runId }).from(nativeRunnerCheckpoints)
          .where(and(eq(nativeRunnerCheckpoints.companyId, row.run.companyId), eq(nativeRunnerCheckpoints.runId, row.run.id))).limit(1);
        // Proven untouched: restart recovery's routing below is not for it (it would re-attach to the owner's Runner);
        // this dispatcher keeps it, waiting here while the owner lives and claiming it at the bound or once it is gone.
        inheritedRetryPastFirstAttempt = !ownAuthority;
        const owner = ownAuthority ? null : await predecessorWarmOwner(tx, row.run, checkpointRecord.providerSessionId, now);
        if (owner?.controllerBootId) {
          const prior = record(failureDetail.waitingForOwner);
          const since = prior.runId === owner.runId && prior.controllerBootId === owner.controllerBootId
            && typeof prior.since === "string" ? prior.since : now.toISOString();
          const bound = Date.parse(since) + WARM_OWNER_HANDOVER_TIMEOUT_MS;
          if (now.getTime() < bound) {
            const waitingForOwner = { runId: owner.runId, controllerBootId: owner.controllerBootId };
            await notifyLiveRunRecovery(tx, { companyId: row.run.companyId, runId: row.run.id, agentId: row.run.agentId });
            await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover,
              warmOwnerHandoverHint({ ...waitingForOwner, companyId: row.run.companyId }));
            await tx.update(nativeRunFinalizations).set({
              nextAttemptAt: new Date(Math.min(owner.retryAt.getTime(), bound)),
              failureDetail: { ...failureDetail, waitingForOwner: { ...waitingForOwner, since } },
              updatedAt: now,
            }).where(eq(nativeRunFinalizations.runId, row.run.id));
            ownerWaitDeferred = true;
            return false;
          }
        }
      }
      // Even before restart recovery has written restartOnlyRouting, if a failed warm bootstrap_retry
      // follow-up still has a live warm predecessor controller, route it to restart recovery and defer
      // rather than letting the ordinary retry dispatcher claim it without checking A.
      // A same-run retry handed back after a failed preparation, or deferred by a busy agent directory, stays with
      // this dispatcher: restart recovery leaves those to the same-run retry. Its attempt waits on the predecessor's
      // live warm owner itself, as every run of the session does (hand-over requested, and ended at the hand-over
      // bound with the session kept).
      const sameRunRetryExit = row.coordinator.failureCode === NATIVE_RESUME_PREPARATION_FAILED
        || (row.coordinator.failureCode === NATIVE_AGENT_DIRECTORY_BUSY_WAIT && failureDetail[FROM_SAME_RUN_CLAIM_KEY] === true
          && row.coordinator.attempt === 0);
      if (
        !providerEvent
        && !sameRunRetryExit
        && !inheritedRetryPastFirstAttempt
        && failureDetail.recoveryMode === "bootstrap_retry"
        && failureDetail.providerSessionEstablished === false
        && checkpointHasProviderIdentity
        && persistedWarmLifecyclePolicy(profile) !== null
      ) {
        const warmOwnerRetryAt = await predecessorWarmOwnerRetryAt(
          tx,
          row.run,
          checkpointRecord.providerSessionId,
          now,
        );
        if (warmOwnerRetryAt) {
          await notifyLiveRunRecovery(tx, { companyId: row.run.companyId, runId: row.run.id, agentId: row.run.agentId });
          await tx
            .update(nativeRunFinalizations)
            .set({
              nextAttemptAt: warmOwnerRetryAt,
              failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) || ${JSON.stringify({ restartOnlyRouting: PREDECESSOR_WARM_OWNER_DEFER_ROUTING })}::jsonb`,
              updatedAt: now,
            })
            .where(eq(nativeRunFinalizations.runId, row.run.id));
          restartOnlyRouted = true;
          return false;
        }
      }
      const bootstrapRetry =
        !!persistedInput
        && !checkpoint
        && !providerEvent
        && failureDetail.recoveryMode === "bootstrap_retry"
        && failureDetail.providerSessionEstablished === false;
      if (
        !persistedInput
        || (!checkpoint && !bootstrapRetry)
        || (!!checkpoint && !checkpointHasProviderIdentity)
      ) {
        const failureCode = originalFailureCode;
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.accounting, row.run.companyId);
        await notifyLiveRunRecovery(tx, { companyId: row.run.companyId, runId: row.run.id, agentId: row.run.agentId });
        await notifyQueuedRunDispatch(tx, { companyId: row.run.companyId });
        await tx.update(nativeRunFinalizations).set({
          phase: "terminal_failure",
          leaseOwner: null,
          leaseExpiresAt: null,
          failureCode,
          failureDetail: {
            ...failureDetail,
            originalFailureCode,
            recoveryMode: "ambiguous_state",
            providerSessionEstablished:
              checkpointHasProviderIdentity || providerEvent !== null,
            recoveryOwner: { kind: "board" },
            nextAction: "Inspect the original provider failure; durable state is missing or ambiguous and opening a replacement provider session is forbidden.",
          },
          nextAttemptAt: null,
          updatedAt: now,
        }).where(eq(nativeRunFinalizations.runId, row.run.id));
        await notifyExternalAgentSettlement(tx, { companyId: row.run.companyId, runId: row.run.id });
        await notifyInstructionCollection(tx, { companyId: row.run.companyId, runId: row.run.id });
        await notifyCancelledWorkspacePreservation(tx, { companyId: row.run.companyId, runId: row.run.id });
        await notifyUnsafeWorkspaceExportRunChange(tx, row.run);
        const [updatedRun] = await tx.update(heartbeatRuns).set({
          status: "failed",
          finishedAt: now,
          nativePhase: "terminal_failure",
          nativePhaseUpdatedAt: now,
          errorCode: failureCode,
          error: typeof failureDetail.message === "string"
            ? failureDetail.message
            : "Persisted native session state is ambiguous and cannot be resumed safely",
          updatedAt: now,
        }).where(eq(heartbeatRuns.id, row.run.id)).returning();
        // Only a genuine transition into "failed" is a new terminal failure.
        // A candidate that is already "failed" (the filter above admits
        // both "running" and "failed") must not send a second Sentry event,
        // unless that earlier write was an unreported pending retry.
        endedRunningRun = Boolean(updatedRun) && row.run.status === "running";
        terminalRunToEmit =
          updatedRun && isNewTerminalRunFailure(row.run, updatedRun) ? updatedRun : null;
        await issueService(tx as unknown as Db).update(
          row.coordinator.issueId,
          { status: "blocked" },
          tx,
        );
        await issueRecoveryActionService(tx as unknown as Db).upsertSourceScoped({
          companyId: row.run.companyId,
          sourceIssueId: row.coordinator.issueId,
          kind: "active_run_watchdog",
          ownerType: "board",
          ownerAgentId: null,
          returnOwnerAgentId: row.run.agentId,
          cause: failureCode,
          fingerprint: createHash("sha256").update(`${row.run.id}:${failureCode}`).digest("hex"),
          evidence: {
            runId: row.run.id,
            hasEnvelope: !!persistedInput,
            hasCheckpoint: !!checkpoint,
            providerEventsExist: providerEvent !== null,
            originalFailureCode,
          },
          nextAction: "Inspect the original provider failure and explicitly resolve recovery; do not open a duplicate provider session.",
          wakePolicy: null,
          maxAttempts: 3,
          supersedeOnIdentityChange: true,
        });
        return false;
      }

      const leaseExpiresAt = new Date(now.getTime() + 20 * 60_000);
      await notifyLiveRunRecovery(tx, { companyId: row.run.companyId, runId: row.run.id, agentId: row.run.agentId });
      const stamp = currentControllerProcessStamp();
      // Across processes, a new generation, as a restart claim takes: the failed attempt can still be finishing
      // in this process, and its owned writes name the old generation. The coordinator row is locked above.
      const controllerGeneration = crossProcessWorkEnabled() ? row.coordinator.controllerGeneration + 1 : undefined;
      const resumeClaim = sameRunResumeClaimEntry({ at: now, controllerBootId: stamp.bootId,
        providerAttempt: row.coordinator.attempt, failureDetail: row.coordinator.failureDetail, controllerGeneration });
      const updated = await tx.update(nativeRunFinalizations).set({
        phase: "observed",
        leaseOwner,
        leaseExpiresAt,
        controllerBootId: stamp.bootId, controllerPid: stamp.pid, controllerHostHash: stamp.hostHash,
        controllerProcessStartedAt: stamp.processStartedAt ? new Date(stamp.processStartedAt) : null,
        ...(controllerGeneration === undefined ? {} : { controllerGeneration }),
        recoveryHistory: appendBoundedRecoveryHistory(resumeClaim),
        failureCode: null,
        failureDetail: null,
        nextAttemptAt: null,
        updatedAt: now,
      }).where(and(
        eq(nativeRunFinalizations.runId, row.run.id),
        eq(nativeRunFinalizations.phase, row.coordinator.phase),
        or(isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.leaseExpiresAt),
          sql`${nativeRunFinalizations.leaseExpiresAt} <= clock_timestamp()`),
      )).returning({ runId: nativeRunFinalizations.runId }).then((rows) => rows[0] ?? null);
      if (!updated) {
        leaseLiveByDatabaseClock = true;
        return false;
      }
      claimedAttempt = row.coordinator.attempt;
      await tx.update(heartbeatRuns).set({
        status: "running",
        finishedAt: null,
        error: null,
        errorCode: null,
        nativePhase: "observed",
        nativePhaseUpdatedAt: now,
        updatedAt: now,
      }).where(eq(heartbeatRuns.id, row.run.id));
      await restoreNativeSessionExecution(tx as unknown as Db, { issue, run, agentName: agent.name, now });
      return true;
    }).catch((error: unknown) => {
      claimFailed = true;
      input.onError?.(error);
      terminalRunToEmit = null;
      endedRunningRun = false;
      logger.warn({ err: error, companyId: candidate.companyId, runId: candidate.runId },
        "failed to claim native session recovery candidate");
      return false;
    });
    // Telemetry is best-effort background work; it must not delay claiming
    // the remaining candidates in this loop, so fire it and do not await it.
    if (terminalRunToEmit) {
      void emitAgentTaskRun(input.db, terminalRunToEmit);
      void reportRunFailure(input.db, terminalRunToEmit);
    }
    if (typeof claimed === "object") {
      if ("deferredUntil" in claimed) {
        input.onDeferred?.(candidate.runId, claimed.recheckInMs);
        logger.warn({ runId: candidate.runId, check: refusedBy, deferredUntil: claimed.deferredUntil },
          "a warm-owner waiter's resume claim was refused; recheck scheduled");
        continue;
      }
      // Only the transaction that ended the wait settles it. Never release another run's lock by hand.
      await input.onEnded!(claimed.ended).catch(() => {
        // The opening is already durable. sweepStaleIssueLocks can release a remaining
        // execution lock, and sweepOrphanedActiveLeases retries outstanding lease releases.
        const reason = "warm_owner_waiter_settlement_failed";
        input.onError?.(new Error(reason));
        logger.warn({ companyId: candidate.companyId, runId: candidate.runId, reason }, "failed to settle an ended warm-owner waiter");
      });
      await wakeWorkspaceWaitersAfterRunEnded(input.db, candidate.runId);
      continue;
    }
    // The run left running in the committed transaction: wake its waiters now.
    if (endedRunningRun) await wakeWorkspaceWaitersAfterRunEnded(input.db, candidate.runId);
    if (claimed) claims.push({ runId: candidate.runId, leaseOwner, attempt: claimedAttempt });
    else if (!leaseLiveByDatabaseClock && !restartOnlyRouted && !ownerWaitDeferred && (claimFailed || input.deferIneligible !== false)) await input.db.transaction(async tx => {
      await tx.execute(sql`select set_config('statement_timeout', '10000', true), set_config('lock_timeout', '2000', true)`);
      await notifyLiveRunRecovery(tx, { companyId: candidate.companyId, runId: candidate.runId });
      const deferredUntil = new Date(now.getTime() + 30_000);
      const deferred = await tx.update(nativeRunFinalizations).set({
        nextAttemptAt: deferredUntil,
        updatedAt: now,
      }).where(and(
        eq(nativeRunFinalizations.companyId, candidate.companyId),
        eq(nativeRunFinalizations.issueId, candidate.issueId),
        eq(nativeRunFinalizations.runId, candidate.runId),
        eq(nativeRunFinalizations.phase, "retryable_failure"),
        sql`coalesce(${nativeRunFinalizations.failureDetail}->>'restartOnlyRouting', '') <> ${PREDECESSOR_WARM_OWNER_DEFER_ROUTING}`,
        isNull(nativeRunFinalizations.resultId),
        or(isNull(nativeRunFinalizations.nextAttemptAt), lte(nativeRunFinalizations.nextAttemptAt, now)),
        or(isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.leaseExpiresAt), lte(nativeRunFinalizations.leaseExpiresAt, now)),
      )).returning({ runId: nativeRunFinalizations.runId });
      // A dispatch for named runs (a timed same-run retry) expected to claim this run now: say why it did not.
      if (deferred.length) input.onDeferred?.(candidate.runId);
      if (deferred.length && input.runIds?.length) {
        logger.warn({ runId: candidate.runId, check: refusedBy, deferredUntil: deferredUntil.toISOString() },
          "a due native session resumption was not claimable; it is deferred 30 s");
      }
    }).catch((error: unknown) => {
      input.onError?.(error);
      logger.warn({ err: error, companyId: candidate.companyId, runId: candidate.runId },
        "failed to defer native session recovery candidate");
    });
  }
  return claims;
}

type NativeReconciliationOptions = {
  skipObsoletePolicyReviews?: boolean;
  skipAutomaticCompletionReviews?: boolean;
  skipUnsafeWorkspaceExports?: boolean;
  skipNativePendingEffects?: boolean;
  skipNativeResponsePresentation?: boolean;
  skipNativeReviewResponse?: boolean;
  skipNativeStatusReassessment?: boolean;
  skipNativeWorkspaceFinalization?: boolean;
  skipNativeResultCommit?: boolean;
  skipNativeRunProjection?: boolean;
  skipExternalConversationSettlement?: boolean;
  skipExternalAgentSettlement?: boolean;
  skipNativeRecoveryNotices?: boolean;
  pluginWorkerManager?: WorkspaceWorkers;
  environmentRuntime?: EnvironmentRuntimeService;
  onWorkspaceSettled?: (input: {
    runId: string;
    companyId: string;
    agentId: string;
    succeeded: boolean;
  }) => Promise<void>;
};

type NativeReconciliationPassTiming = ReturnType<typeof createNativeReconciliationPassTiming>;

export const NATIVE_SETTLED_COMMITTED_GRACE_MS = 60 * 60 * 1000;
export const NATIVE_SETTLED_COMMITTED_UPKEEP_PER_PASS = 10;
const NATIVE_SETTLED_RUN_STATUSES = ["succeeded", "failed", "cancelled", "timed_out"];
let settledCommittedUpkeepCursor: string | null = null;

export function resetSettledCommittedUpkeepForTests() {
  settledCommittedUpkeepCursor = null;
}

function settledCommittedFinalization(now: Date): SQL {
  return and(
    eq(nativeRunFinalizations.phase, "committed"),
    inArray(heartbeatRuns.status, NATIVE_SETTLED_RUN_STATUSES),
    isNotNull(heartbeatRuns.finishedAt),
    lt(heartbeatRuns.finishedAt, new Date(now.getTime() - NATIVE_SETTLED_COMMITTED_GRACE_MS)),
    sql<boolean>`not exists (
      select 1 from ${statusDecisionEffects} effect
      where effect.company_id = ${nativeRunFinalizations.companyId}
        and effect.issue_id = ${nativeRunFinalizations.issueId}
        and effect.decision_id = ${nativeRunFinalizations.decisionId}
        and effect.delivery_state in ('pending', 'failed')
    )`,
  )!;
}

async function nextSettledCommittedUpkeep(db: Db, now: Date): Promise<string[]> {
  const page = (after: string | null) => db
    .select({ runId: heartbeatRuns.id })
    .from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .where(and(
      eq(heartbeatRuns.runtimeMode, "native"),
      isNotNull(nativeRunFinalizations.resultId),
      settledCommittedFinalization(now),
      ...(after ? [gt(heartbeatRuns.id, after)] : []),
    ))
    .orderBy(asc(heartbeatRuns.id))
    .limit(NATIVE_SETTLED_COMMITTED_UPKEEP_PER_PASS);
  let rows = await page(settledCommittedUpkeepCursor);
  if (rows.length === 0 && settledCommittedUpkeepCursor !== null) rows = await page(null);
  settledCommittedUpkeepCursor = rows.length === NATIVE_SETTLED_COMMITTED_UPKEEP_PER_PASS
    ? rows[rows.length - 1]!.runId
    : null;
  return rows.map((row) => row.runId);
}

/** Recovery is keyed only by persisted mode/coordinator state, never the live flag. */
export async function reconcileNativeFinalizations(
  db: Db,
  runIds?: string[],
  options: NativeReconciliationOptions = {},
) {
  const timing = createNativeReconciliationPassTiming();
  let outcome: "ok" | "failed" = "ok";
  try {
    return await reconcileNativeFinalizationsPass(db, runIds, options, timing);
  } catch (error) {
    outcome = "failed";
    throw error;
  } finally {
    timing.finish({ outcome, scoped: Boolean(runIds?.length) });
  }
}

async function reconcileNativeFinalizationsPass(
  db: Db,
  runIds: string[] | undefined,
  options: NativeReconciliationOptions,
  timing: NativeReconciliationPassTiming,
) {
  if (!options.skipUnsafeWorkspaceExports) {
    timing.phase("legacy_workspace_exports");
    await recoverLegacyUnsafeWorkspaceExports(db, runIds).catch((err) => {
      logger.warn({ err }, "Historical unsafe export recovery remains pending");
    });
  }
  if (!options.skipObsoletePolicyReviews) {
    timing.phase("obsolete_policy_reviews");
    await dismissObsoleteNativePolicyReviews(db, runIds).catch((err) => {
      logger.warn({ err }, "Obsolete native policy review lookup failed; continuing native reconciliation");
    });
  }
  if (!options.skipAutomaticCompletionReviews) {
    timing.phase("automatic_completion_reviews");
    if (runIds?.length) {
      const scopes = await db.select({ issueId: nativeRunFinalizations.issueId }).from(nativeRunFinalizations)
        .where(inArray(nativeRunFinalizations.runId, runIds));
      for (const scope of scopes) await dismissAutomaticCompletionReviews(db, scope.issueId);
    } else {
      await dismissAutomaticCompletionReviews(db);
    }
  }
  timing.phase("candidate_scan");
  const now = new Date();
  const unscoped = !(runIds && runIds.length > 0);
  const upkeepRunIds = unscoped ? await nextSettledCommittedUpkeep(db, now) : [];
  const rows = await db
    .select({
      runId: heartbeatRuns.id,
      companyId: heartbeatRuns.companyId,
      agentId: heartbeatRuns.agentId,
      issueId: nativeRunFinalizations.issueId,
      issueStatus: issues.status,
      issueStatusVersion: issues.statusVersion,
      issueDecisionId: issues.lastStatusDecisionId,
      answeredConversationStatus: options.skipNativeStatusReassessment ? sql<boolean>`false` : answeredConversationStatusCondition(),
      coordinatorPhase: nativeRunFinalizations.phase,
      runProjectionPending: options.skipNativeRunProjection ? pendingNativeRunProjectionCondition(db) : sql<boolean>`false`,
      resultId: nativeRunFinalizations.resultId,
      assessmentId: nativeRunFinalizations.assessmentId,
      decisionId: nativeRunFinalizations.decisionId,
      nativeWorkspaceSync: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync'`,
      nativeStatusWakeIntentId: sql<unknown>`${heartbeatRuns.contextSnapshot}->'nativeStatusWakeIntentId'`,
    })
    .from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
    .innerJoin(issues, and(
      eq(issues.id, nativeRunFinalizations.issueId),
      eq(issues.companyId, heartbeatRuns.companyId),
    ))
    .leftJoin(statusDecisions, eq(statusDecisions.id, nativeRunFinalizations.decisionId))
    .leftJoin(workAssessments, eq(workAssessments.id, nativeRunFinalizations.assessmentId))
    .where(and(
      eq(heartbeatRuns.runtimeMode, "native"),
      isNotNull(nativeRunFinalizations.resultId),
      notInArray(nativeRunFinalizations.phase, ["terminal_failure"]),
      options.skipNativePendingEffects ? not(pendingNativeStatusEffectsCondition(db)) : undefined,
      or(
        isNull(nativeRunFinalizations.nextAttemptAt),
        lte(nativeRunFinalizations.nextAttemptAt, new Date()),
      ),
      or(
        isNull(nativeRunFinalizations.leaseOwner),
        isNull(nativeRunFinalizations.leaseExpiresAt),
        lte(nativeRunFinalizations.leaseExpiresAt, new Date()),
      ),
      ...(runIds && runIds.length > 0 ? [inArray(heartbeatRuns.id, runIds)] : []),
      ...(unscoped
        ? [upkeepRunIds.length > 0
          ? or(not(settledCommittedFinalization(now)), inArray(heartbeatRuns.id, upkeepRunIds))!
          : not(settledCommittedFinalization(now))]
        : []),
    ));
  timing.candidates(rows.length);
  timing.phase("candidates");
  const results = [];
  for (const row of rows) {
    const pendingEffects = row.decisionId
      ? await db.select({ id: statusDecisionEffects.id }).from(statusDecisionEffects).where(and(
          eq(statusDecisionEffects.companyId, row.companyId),
          eq(statusDecisionEffects.issueId, row.issueId),
          eq(statusDecisionEffects.decisionId, row.decisionId),
          inArray(statusDecisionEffects.deliveryState, ["pending", "failed"]),
        ))
      : [];
    if (row.decisionId && pendingEffects.length > 0) {
      if (options.skipNativePendingEffects) continue;
      const decision = resolveNativeReconciliationStatus({
        facts: { undeliveredEffectCount: pendingEffects.length },
        priorIssueStatus: row.issueStatus as NativeAuthoritativeIssueStatus,
        agentId: row.agentId,
      });
      if (!decision.effects.some((effect) => effect.kind === "dispatch_pending_effect")) {
        throw new Error("native_reconciliation_pending_effect_policy_missing");
      }
      const deliveredEffectIds = await dispatchPendingNativeStatusEffects({
        db,
        companyId: row.companyId,
        issueId: row.issueId,
        decisionId: row.decisionId,
        runId: row.runId,
      });
      results.push({ runId: row.runId, phase: "committed", deliveredEffectIds });
      continue;
    }
    if (row.assessmentId) {
      const currentDecision = !options.skipNativeReviewResponse && row.coordinatorPhase === "committed" && row.decisionId
        ? await db.select().from(statusDecisions).where(and(
            eq(statusDecisions.id, row.decisionId), eq(statusDecisions.companyId, row.companyId),
            eq(statusDecisions.issueId, row.issueId),
          )).limit(1).then(entries => entries[0] ?? null)
        : null;
      if (row.coordinatorPhase === "committed" && !options.skipNativeResponsePresentation) {
        // A later decision can supersede this run's task status, but cannot
        // erase its accepted, still-authorized response. Repair presentation
        // before the status-only early return below, without rerunning work.
        await repairCommittedNativeChatResponse(db, {
          companyId: row.companyId, issueId: row.issueId, runId: row.runId,
        });
      }
      if (
        !options.skipNativeReviewResponse &&
        row.coordinatorPhase === "committed" &&
        row.decisionId &&
        row.resultId &&
        row.assessmentId &&
        record(currentDecision?.decisionJson).externalChatReviewPresentation
      ) {
        // A later chat turn may retain the same pending review. Recover the
        // earlier response independently before status reconciliation skips
        // its superseded decision; this cannot change issue disposition.
        await repairCommittedNativeReviewResponse(db, {
          companyId: row.companyId,
          issueId: row.issueId,
          runId: row.runId,
          decisionId: row.decisionId,
          resultId: row.resultId,
          assessmentId: row.assessmentId,
        });
      }
      const source = { ...row, assessmentId: row.assessmentId };
      if (options.skipNativeStatusReassessment) {
        if (await nativeStatusReassessmentSourceIsSuperseded(db, source)) continue;
      } else {
        const reassessed = await reassessNativeStatusFromSource(db, source);
        if (reassessed.kind !== "unchanged") {
          if (reassessed.kind === "committed") results.push(reassessed.result);
          continue;
        }
      }
    }


    if (options.skipNativeRunProjection && row.coordinatorPhase === "committed" && row.runProjectionPending) continue;
    const barrier = await db.select({ status: workspaceOperations.status })
      .from(workspaceOperations)
      .where(and(
        eq(workspaceOperations.companyId, row.companyId),
        eq(workspaceOperations.issueId, row.issueId),
        eq(workspaceOperations.heartbeatRunId, row.runId),
        eq(workspaceOperations.phase, "workspace_finalize"),
      ))


      .orderBy(desc(sql`${workspaceOperations.status} = 'succeeded'`), desc(workspaceOperations.createdAt))
      .limit(1)
      .then((entries) => entries[0] ?? null);
    if (!barrier || barrier.status !== "succeeded") {
      if (options.skipNativeWorkspaceFinalization) continue;
      const recoveryDecision = resolveNativeReconciliationStatus({
        facts: { workspaceOperationPending: true },
        priorIssueStatus: row.issueStatus as NativeAuthoritativeIssueStatus,
        agentId: row.agentId,
      });
      if (!recoveryDecision.effects.some((effect) => effect.kind === "resume_workspace_operation")) {
        throw new Error("native_reconciliation_workspace_resume_policy_missing");
      }
      const outcome = await attemptNativeWorkspaceFinalization({
        db,
        runId: row.runId,
        environmentRuntime: options.environmentRuntime,
        pluginWorkerManager: options.pluginWorkerManager,
      });
      // Busy is ownership, not another failed export or retry-budget debit.
      if (outcome.kind !== "completed" && outcome.kind !== "failed") continue;
      if (outcome.kind === "failed" || outcome.operation.status !== "succeeded") {
        const failure = await recordNativeWorkspaceFinalizationFailure(db, row.runId, outcome.operation);
        results.push({
          ...failure,
          reconciliationAction: "resume_workspace_operation" as const,
          ...(outcome.kind === "completed" ? { workspaceOperationId: outcome.operation.id } : {}),
          workspaceFinalizeStatus: "failed" as const,
          reconciliationDecision: recoveryDecision,
        });
        if (failure.phase === "terminal_failure") {
          await options
            .onWorkspaceSettled?.({
              runId: row.runId,
              companyId: row.companyId,
              agentId: row.agentId,
              succeeded: false,
            })
            .catch(() => undefined);
        }
        continue;
      }
      const { operation } = outcome;
      const workspaceFinalizeStatus = "succeeded" as const;
      if (options.skipNativeResultCommit && row.coordinatorPhase !== "committed") continue;
      // The run's live heartbeat commits it; its release wakes the result worker.
      if (row.coordinatorPhase !== "committed" && liveNativeFinalizationReserved(row.runId)) continue;
      try {
        const finalized = await finalizeNativeRun({
          db,
          runId: row.runId,
          workspaceFinalizeStatus,
          projectRunStatus: true,
          skipNativeResponsePresentation: options.skipNativeResponsePresentation,
          skipNativeReviewResponse: options.skipNativeReviewResponse,
        skipCommittedRunProjection: options.skipNativeRunProjection,
        skipExternalConversationSettlement: options.skipExternalConversationSettlement,
        skipExternalAgentSettlement: options.skipExternalAgentSettlement,
        skipNativeRecoveryNotices: options.skipNativeRecoveryNotices,
          preserveProviderAttempt: Boolean(
            readNativeWorkspaceSyncReference(
              row.nativeWorkspaceSync,
            ),
          ),
        });
        results.push({
          ...finalized,
          reconciliationAction: "resume_workspace_operation" as const,
          workspaceOperationId: operation.id,
          workspaceFinalizeStatus,
          reconciliationDecision: recoveryDecision,
        });
        if (
          workspaceFinalizeStatus === "succeeded" &&
          finalized.phase === "committed"
        ) {
          await cleanupNativeWorkspaceSync(row.runId).catch(() => undefined);
          await options
            .onWorkspaceSettled?.({
              runId: row.runId,
              companyId: row.companyId,
              agentId: row.agentId,
              succeeded: true,
            })
            .catch(() => undefined);
        }
      } catch (error) {
        const failure = await recordNativeFinalizationFailure({
          db,
          runId: row.runId,
          error,
          projectRunStatus: true,
        });
        results.push({
          ...failure,
          reconciliationAction: "resume_workspace_operation" as const,
          workspaceOperationId: operation.id,
          workspaceFinalizeStatus,
          reconciliationDecision: recoveryDecision,
        });
      }
      continue;
    }
    if (options.skipNativeResultCommit && row.coordinatorPhase !== "committed") continue;
    // The run's live heartbeat commits it; its release wakes the result worker.
    if (row.coordinatorPhase !== "committed" && liveNativeFinalizationReserved(row.runId)) continue;
    const replayDecision = resolveNativeReconciliationStatus({
      facts: { canonicalReplay: true },
      priorIssueStatus: row.issueStatus as NativeAuthoritativeIssueStatus,
      agentId: row.agentId,
    });
    if (replayDecision.reasonCode !== "completion_contract_satisfied") {
      throw new Error("native_reconciliation_replay_policy_invalid");
    }
    try {
      const finalized = await finalizeNativeRun({
        db,
        runId: row.runId,
        workspaceFinalizeStatus: barrier.status as "succeeded" | "failed",
        projectRunStatus: true,
        skipNativeResponsePresentation: options.skipNativeResponsePresentation,
        skipNativeReviewResponse: options.skipNativeReviewResponse,
        skipCommittedRunProjection: options.skipNativeRunProjection,
        skipExternalConversationSettlement: options.skipExternalConversationSettlement,
        skipExternalAgentSettlement: options.skipExternalAgentSettlement,
        skipNativeRecoveryNotices: options.skipNativeRecoveryNotices,
        preserveProviderAttempt: Boolean(
          readNativeWorkspaceSyncReference(
            row.nativeWorkspaceSync,
          ),
        ),
      });
      results.push(finalized);
      if (finalized.phase === "committed") {
        await cleanupNativeWorkspaceSync(row.runId).catch(() => undefined);
        if (!unscoped || row.coordinatorPhase !== "committed") {
          await options
            .onWorkspaceSettled?.({
              runId: row.runId,
              companyId: row.companyId,
              agentId: row.agentId,
              succeeded: true,
            })
            .catch(() => undefined);
        }
      }
    } catch (error) {
      results.push(await recordNativeFinalizationFailure({
        db,
        runId: row.runId,
        error,
        projectRunStatus: true,
      }));
    }
  }
  return results;
}

/** Existing settled-work topics whose producers write registered kinds:
 * run lifecycle and controller renewal, environment leases, settled native
 * processes, legacy shutdown fences, native process sessions, deferred
 * receipts, stale issue locks, queued dispatch and accounting. */
const OWNERSHIP_REPORT_WAKE_QUEUES = [
  DELIVERY_QUEUES.activeExecutionRecovery,
  DELIVERY_QUEUES.orphanActiveLeases,
  DELIVERY_QUEUES.settledNativeProcesses,
  DELIVERY_QUEUES.legacyShutdownSettlement,
  DELIVERY_QUEUES.nativeProcessSessions,
  DELIVERY_QUEUES.deferredExecutionReceipts,
  DELIVERY_QUEUES.staleIssueLocks,
  DELIVERY_QUEUES.queuedRunDispatch,
  DELIVERY_QUEUES.accounting,
  // Company and agent pause changes: the hold-release watch of the deferred
  // work-intent backstop (section E).
  DELIVERY_QUEUES.agentLifecycle,
] as const;

/** Interval between report passes while in-progress records keep changing. */
export const OWNERSHIP_REPORT_INTERVAL_MS = 30_000;

/**
 * The ownership reconciliation pass of this reconciler (plan section C). It
 * classifies the owner of every registered in-progress record and records
 * invariant violations. Kinds moved to the shared path in Phase 2 register a
 * `settle`, which the pass calls only when the owner is proven gone; every
 * other kind is report-only and never changed.
 *
 * Trigger and quiet condition (rules/sleep-aware-background-work.mdc):
 * - one pass when the worker registers at startup, from durable truth;
 * - a pass after any settled `active-execution-recovery` signal, which run
 *   lifecycle, controller renewal and process-evidence writes already emit,
 *   coalesced to at most one pass per 30 s;
 * - a 30 s follow-up only while the last pass saw in-progress records whose
 *   set changed, or owners proven gone for the first time (rule I2 needs a
 *   second pass);
 * - the end of rule I7's grace window for an issue that is still inside it.
 * A pass that finds nothing in progress, or the same stuck set twice, sets no
 * deadline: an idle instance runs no SQL here. The pass runs in the shared
 * scheduler only, never on the path before `turn.start`.
 */
/** Section E backstop: a deferred intent whose hold cleared without a
 * release event is promoted through the one promotion function. Promotion
 * re-runs normal admission, so a wrong report never bypasses a gate. */
export async function applyOwnershipReportBackstops(db: Db, report: OwnershipReport): Promise<{ retryNeeded: boolean }> {
  let retryNeeded = false;
  // Rules: an undelivered user comment newer than the task's last run gets a
  // wake, and a comment a stale continuation dropped reopens its done task.
  // Save the missing outbox entry, then promote it.
  for (const violation of report.violations.filter(row =>
    row.reason === USER_COMMENT_WITHOUT_WAKE || row.reason === USER_COMMENT_DROPPED_BY_STALE_RUN)) {
    if (!violation.companyId || !violation.issueId) continue;
    const lost = violation.reason === USER_COMMENT_WITHOUT_WAKE;
    try {
      const [issue] = await db.select({ assigneeAgentId: issues.assigneeAgentId }).from(issues)
        .where(and(eq(issues.companyId, violation.companyId), eq(issues.id, violation.issueId)));
      if (!issue?.assigneeAgentId) continue;
      const saved = await saveUndeliveredUserComments(db, { companyId: violation.companyId, issueId: violation.issueId,
        agentId: issue.assigneeAgentId, commentIds: [violation.recordId], allowedStatuses: lost ? ["todo", "in_progress", "done"] : ["done"],
        ...(lost ? { executionWait: deferredWorkIntentWait("wake_lost", "This message's wake was lost; it is sent now."),
          reopenAgentClosedDone: true } : {}) });
      if (saved) await db.transaction(tx => promoteDeferredWorkIntents(tx, { companyId: violation.companyId!,
        trigger: "reconciler_backstop", issueId: violation.issueId }));
    } catch (error) {
      // The message still has no saved receipt: keep a pass due.
      retryNeeded = true;
      logger.warn({ err: error, commentId: violation.recordId }, "could not save a user comment without a wake");
    }
  }
  const companies = new Set(report.violations.filter(violation => violation.reason === DEFERRED_INTENT_NOT_PROMOTED)
    .flatMap(violation => violation.companyId ? [violation.companyId] : []));
  for (const companyId of companies) {
    await db.transaction(tx => promoteDeferredWorkIntents(tx, { companyId, trigger: "reconciler_backstop" }))
      .catch(error => { retryNeeded = true; logger.warn({ err: error, companyId }, "deferred intent backstop promotion failed"); });
  }
  const undispatched = new Set(report.newViolations.filter(violation => violation.reason === QUEUED_RUN_NOT_DISPATCHED)
    .flatMap(violation => violation.companyId ? [violation.companyId] : []));
  for (const companyId of undispatched) {
    await db.transaction(tx => notifyQueuedRunDispatch(tx, { companyId }))
      .catch(error => { retryNeeded = true; logger.warn({ err: error, companyId }, "queued run dispatch backstop failed"); });
  }
  return { retryNeeded };
}

export function registerOwnershipReconciliationWork(
  db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  canRun: () => boolean,
  options: {
    onReport?: (report: OwnershipReport) => void;
    /** False while heartbeat scheduling is suppressed for this instance. */
    enabled?: () => Promise<boolean>;
  } = {},
) {
  const state = createOwnershipReportState();
  let nextRunAt: number | null = null;
  let lastFingerprint: string | null = null;
  let lastReport: OwnershipReport | null = null;
  // A wake is consumed only by a pass that actually ran, so a wake that lands
  // during idle drain survives until dispatch reopens.
  let pendingWake = true;
  // While scheduling is suppressed the worker parks with no deadline and runs
  // no SQL; the next producer signal re-checks suppression.
  let parked = false;
  let lastPassAt: number | null = null;
  // True when the only reason a pass is due is the settle watch: the next run
  // re-checks the settling kinds alone, not every kind and invariant.
  let watchOnly = false;
  // Rule I7's grace deadline from the last full pass; the light re-check keeps
  // it and runs a full pass once it is due.
  let graceDueAt: number | null = null;
  const unsubscribers: Array<() => void> = [];
  const worker = coordinator.register(DELIVERY_QUEUES.ownershipInvariantReport, {
    retryMs: OWNERSHIP_REPORT_INTERVAL_MS,
    // A wake is handled at once, so a suppressed instance parks immediately;
    // full passes are throttled below without SQL.
    coalesceMs: 0,
    pausePassiveMaintenance: true,
    run: async () => {
      if (!canRun()) return;
      if (options.enabled && !(await options.enabled())) {
        parked = true;
        nextRunAt = null;
        return;
      }
      parked = false;
      // At most one full pass per interval; a wake inside it waits for the
      // interval's end (in memory, no SQL).
      if (lastPassAt !== null && Date.now() - lastPassAt < OWNERSHIP_REPORT_INTERVAL_MS) {
        nextRunAt = lastPassAt + OWNERSHIP_REPORT_INTERVAL_MS;
        return;
      }
      if (watchOnly && !pendingWake && (graceDueAt === null || Date.now() < graceDueAt)) {
        // Bounded and cheap: indexed listings of the settling kinds only.
        lastPassAt = Date.now();
        const recheck = await recheckSettlingKinds(db);
        // A settle changes the set; the next full pass reports it.
        if (recheck.settled.length > 0) { watchOnly = false; nextRunAt = Date.now(); return; }
        if (recheck.watched === 0) watchOnly = false;
        const watchDue = recheck.watched > 0 ? Date.now() + OWNERSHIP_REPORT_INTERVAL_MS : null;
        nextRunAt = watchDue === null ? graceDueAt : graceDueAt === null ? watchDue : Math.min(watchDue, graceDueAt);
        return;
      }
      lastPassAt = Date.now();
      pendingWake = false;
      const report = await runOwnershipReconciliationPass(db, { state });
      const backstop = await applyOwnershipReportBackstops(db, report);
      const fingerprint = ownershipReportFingerprint(report);
      const changing = report.inProgress > 0 && fingerprint !== lastFingerprint;
      // A settling kind's live owner can die without writing a signal, so
      // keep one bounded re-check due while such records exist. A backstop
      // that could not save or promote keeps one due as well.
      const fullPassDue = changing || report.awaitingSecondProof > 0 || report.retryNeeded || backstop.retryNeeded;
      watchOnly = !fullPassDue && report.settleWatch > 0;
      const followUp = fullPassDue || report.settleWatch > 0
        ? Date.now() + OWNERSHIP_REPORT_INTERVAL_MS : null;
      // A record inside a grace window (rule I7) is a real future obligation.
      const graceDue = report.nextDueAt?.getTime() ?? null;
      graceDueAt = graceDue;
      nextRunAt = followUp === null ? graceDue : graceDue === null ? followUp : Math.min(followUp, graceDue);
      if (fingerprint !== lastFingerprint) {
        // One line per change of the in-progress set: the verdict counts per
        // kind are the Phase 1 data (server log only, never Telemetry).
        logger.info({
          inProgress: report.inProgress,
          violations: report.violations.length,
          kinds: Object.fromEntries(report.kinds.filter(kind => kind.inProgress > 0 || kind.error)
            .map(kind => [kind.kind, { ...kind.verdicts, ...(kind.settled ? { settled: kind.settled } : {}),
              ...(kind.truncated ? { truncated: true } : {}),
              ...(kind.error ? { error: kind.error } : {}) }])),
        }, "ownership reconciliation pass");
      }
      lastFingerprint = fingerprint;
      lastReport = report;
      options.onReport?.(report);
    },
    hasPending: async () => pendingWake && !parked,
    nextRunAt: () => nextRunAt,
    onStop: () => { for (const unsubscribe of unsubscribers.splice(0)) unsubscribe(); },
  });
  // Producers of the registered kinds that already publish settled work
  // signals. Kinds whose writers publish none are read on any of these
  // wakes and at startup (named in the report's coverage gaps).
  for (const queue of OWNERSHIP_REPORT_WAKE_QUEUES) {
    unsubscribers.push(subscribeDeliveryWork(db, queue, () => { pendingWake = true; parked = false; worker.wake(); }));
  }
  return {
    ready: worker.ready,
    wake: worker.wake,
    lastReport: () => lastReport,
    stop: worker.stop,
  };
}
