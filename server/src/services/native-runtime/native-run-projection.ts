import { notifyExternalConversationSettlement } from "../external-conversation-settlement-notifications.js";
import { nativeEffectiveRunTerminalStateSql } from "./native-accepted-outcome.js";
import { promoteDeferredWorkIntents, promoteDeferredWorkIntentsAfterCommit } from "../work-intent-outbox.js";
import { notifyStrandedAgentStatus } from "../live-run-recovery-notifications.js";
import { notifyNativeEnvironmentSettlement } from "../native-environment-settlement-notifications.js";
import { notifyExternalAgentSettlement } from "../../modules/external-agents/index.js";
import { notifyNativeRecoveryNotices } from "../native-recovery-notice-notifications.js";
import { pendingNativeStatusEffectsCondition } from "./native-pending-effect-work.js";
import { notifyNativeRunProjection } from "../native-run-projection-notifications.js";
import { randomUUID } from "node:crypto";
import { logger } from "../../middleware/logger.js";
import { recordSteeredWakeReleaseFailure, steeredWakeReleaseFailureCode, releaseUncoveredSteeredWakes } from "../steered-wake-release.js";
import { notifySteeredWakeRelease } from "../steered-wake-release-notifications.js";
import { and, eq, exists, inArray, isNotNull, isNull, not, or, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { notifyRetainedNativeSessionCleanup } from "../retained-native-session-cleanup-notifications.js";
import { notifyInstructionCollection } from "../instruction-collection-notifications.js";
import { notifyCancelledWorkspacePreservation } from "../cancelled-workspace-preservation-notifications.js";
import { notifyUnsafeWorkspaceExportRunChange } from "../unsafe-workspace-export-notifications.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { notifyExecutionRunWork } from "../execution-control-notifications.js";
import { notifyChatRunMilestones } from "../chat-run-milestone-notifications.js";
import { emitAgentTaskRun } from "../agent-task-run-telemetry.js";
import { isNewTerminalRunFailure, reportRunFailure } from "../run-failure-report.js";
import { nativeRunnerOwnershipNotHeldCondition } from "./native-runner-ownership.js";
import { explainFailedRun, explainNativeTurnFailure, NATIVE_RUN_FAILED_UNEXPLAINED } from "./native-run-failure-explanation.js";
import { readNativeTurnFailureDiagnostic } from "./native-provider-failure.js";
import { wakeWorkspaceWaitersAfterCommit, wakeWorkspaceWaitersAfterRunEnded } from "../workspace-busy-wake-after-run-end.js";


export function projectNativeTerminalRunStatus(
  terminalState: "succeeded" | "failed" | "cancelled" | "active",
) {
  return terminalState === "active" ? ("running" as const) : terminalState;
}



function claimedNativeWakeNeedsSettlement() {
  return sql`exists (select 1 from ${agentWakeupRequests} where
    ${agentWakeupRequests.id} = ${heartbeatRuns.wakeupRequestId}
    and ${agentWakeupRequests.companyId} = ${heartbeatRuns.companyId}
    and ${agentWakeupRequests.agentId} = ${heartbeatRuns.agentId}
    and ${agentWakeupRequests.runId} = ${heartbeatRuns.id}
    and ${agentWakeupRequests.status} = 'claimed')`;
}

/** Settle only the exact persisted source claim inside terminal projection. */
export async function settleNativeTerminalWake(tx: Db, run: Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "wakeupRequestId" | "runtimeMode" | "status" | "finishedAt" | "error">) {
  // A native run that ends here (failed or cancelled: a provider killed under it) never goes through the wake queue's release, which gives a steered message its cancelled wake back.
  // A succeeded run is released after its reply is presented, by the run's own end. Every site that projects a terminal status settles through this function.
  if (run.runtimeMode === "native" && (run.status === "failed" || run.status === "cancelled")) {
    try { await releaseUncoveredSteeredWakes(tx, { companyId: run.companyId, runId: run.id }); }
    catch (error) {
      logger.error({ code: steeredWakeReleaseFailureCode(error), runId: run.id }, "could not release uncovered steered wakes at a native run's end");
      await recordSteeredWakeReleaseFailure(tx, { companyId: run.companyId, runId: run.id, error })
        .catch(markError => logger.error({ code: steeredWakeReleaseFailureCode(markError), runId: run.id }, "could not record a steered wake release failure"));
    }
  }
  // A native run that ends with acknowledged steered messages nobody has decided yet is the steered-wake release work's to decide (after its presentation, or after the grace): tell the work now,
  // in this transaction, so it does not wait for the next server start to find the run. Every terminal projection comes through here.
  if (run.runtimeMode === "native" && ["succeeded", "failed", "cancelled", "timed_out", "interrupted"].includes(run.status)) {
    const [undecided] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId),
      sql`${heartbeatRuns.resultJson} ? 'queuedSteeringAcknowledgements'`, sql`not (${heartbeatRuns.resultJson} ? 'steeredWakeReviewed')`)).limit(1);
    if (undecided) await notifySteeredWakeRelease(tx, { companyId: run.companyId, runId: run.id });
  }
  if (run.runtimeMode !== "native" || !run.wakeupRequestId || !run.finishedAt
    || !["succeeded", "failed", "cancelled"].includes(run.status)) return;
  const claim = and(eq(agentWakeupRequests.id, run.wakeupRequestId),
    eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.runId, run.id), eq(agentWakeupRequests.status, "claimed"));
  const [current] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
    .where(claim).for("update").limit(1);
  if (!current) return;
  await notifyExternalConversationSettlement(tx, { companyId: run.companyId, runId: run.id });
  await notifyStrandedAgentStatus(tx, { companyId: run.companyId, agentId: run.agentId });
  await tx.update(agentWakeupRequests).set({
    status: run.status === "succeeded" ? "completed" : run.status,
    finishedAt: run.finishedAt, error: run.error, updatedAt: new Date(),
  }).where(claim);
}

export function nativeRunProjectionNeedsRepair(projectedStatus: "succeeded" | "failed" | "cancelled" | SQL) {
  return and(
    eq(heartbeatRuns.runtimeMode, "native"),
    or(
      inArray(heartbeatRuns.status, ["queued", "running", "failed"]),
      and(eq(heartbeatRuns.status, projectedStatus),
        inArray(heartbeatRuns.status, ["succeeded", "failed", "cancelled"]), claimedNativeWakeNeedsSettlement()),
      and(
        eq(heartbeatRuns.status, "succeeded"),
        or(
          isNotNull(heartbeatRuns.error),
          isNotNull(heartbeatRuns.errorCode),
          eq(heartbeatRuns.livenessState, "failed"),
          isNull(heartbeatRuns.finishedAt),
          sql`${heartbeatRuns.nativePhase} is distinct from 'committed'`,
          sql`${heartbeatRuns.resultJson}->>'finalizationPhase' is distinct from 'committed'`,
          sql`${heartbeatRuns.resultJson}->>'nextAttemptAt' is not null`,
          sql`${heartbeatRuns.resultJson}->>'failureCode' is not null`,
          sql`${heartbeatRuns.resultJson}->>'originalFailureCode' is not null`,
        ),
      ),
    ),




    or(
      sql`${heartbeatRuns.status} is distinct from ${projectedStatus}`,
      claimedNativeWakeNeedsSettlement(),
      isNull(heartbeatRuns.finishedAt),
      sql`${heartbeatRuns.nativePhase} is distinct from 'committed'`,
      sql`${heartbeatRuns.resultJson}->>'finalizationPhase' is distinct from 'committed'`,
      sql`${heartbeatRuns.resultJson}->>'nextAttemptAt' is not null`,
      sql`${heartbeatRuns.resultJson}->>'failureCode' is not null`,
      sql`${heartbeatRuns.resultJson}->>'originalFailureCode' is not null`,
      and(
        sql`${projectedStatus} = 'succeeded'`,
        or(
          isNotNull(heartbeatRuns.error),
          isNotNull(heartbeatRuns.errorCode),
          eq(heartbeatRuns.livenessState, "failed"),
        ),
      ),
    ),
    nativeRunnerOwnershipNotHeldCondition(),
  );
}



export function pendingNativeRunProjectionCondition(db: Db) {
  const status = nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson);
  return exists(db.select({ id: nativeRunResults.id }).from(nativeRunResults).where(and(
    eq(nativeRunResults.id, nativeRunFinalizations.resultId),
    eq(nativeRunResults.runId, nativeRunFinalizations.runId),
    eq(nativeRunResults.companyId, nativeRunFinalizations.companyId),
    eq(nativeRunResults.issueId, nativeRunFinalizations.issueId),
    eq(nativeRunResults.schemaStatus, "accepted"),
    inArray(status, ["succeeded", "failed", "cancelled"]),
    nativeRunProjectionNeedsRepair(status),
  )));
}

export function recoveredExecutionFailureMetadata() {

  return sql`case when ${heartbeatRuns.error} is not null or ${heartbeatRuns.errorCode} is not null
    then jsonb_build_object('recoveredExecutionFailure', jsonb_build_object(
      'schema', 'paperclip.recovered_execution_failure.v1',
      'errorCode', ${heartbeatRuns.errorCode}, 'error', ${heartbeatRuns.error},
      'observedAt', ${heartbeatRuns.updatedAt}
    )) else '{}'::jsonb end`;
}

export function recoveredFailedLivenessFields() {
  return {
    livenessState: sql<string | null>`case when ${heartbeatRuns.status} = 'cancelled' or ${heartbeatRuns.livenessState} is distinct from 'failed' then ${heartbeatRuns.livenessState} else null end`,
    livenessReason: sql<string | null>`case when ${heartbeatRuns.status} = 'cancelled' or ${heartbeatRuns.livenessState} is distinct from 'failed' then ${heartbeatRuns.livenessReason} else null end`,
  };
}

export async function projectCommittedRun(input: {
  db: Db;
  onlyWhenEffectsSettled?: boolean;
  skipLockedRun?: boolean;
  run: Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "status" | "finishedAt" | "runtimeMode" | "nativePhase" | "nativeIssueId" | "contextSnapshot">;
  coordinator: Pick<typeof nativeRunFinalizations.$inferSelect, "resultId" | "issueId">;
} & (
  | { deferPromotion?: undefined; rootDb?: undefined }
  /** input.db is an outer transaction: the caller runs promoteDeferredWorkIntentsAfterCommit after it
   * commits when this returns true. rootDb is the root handle that wakes workspace-busy waiters after
   * that outer commit. */
  | { deferPromotion: true; rootDb: Db }
)): Promise<boolean> {
  if (!input.coordinator.resultId) return false;
  const resultRow = await input.db
    .select({ terminalState: nativeEffectiveRunTerminalStateSql(nativeRunResults.resultJson) })
    .from(nativeRunResults)
    .where(
      and(
        eq(nativeRunResults.id, input.coordinator.resultId),
        eq(nativeRunResults.runId, input.run.id),
        eq(nativeRunResults.companyId, input.run.companyId),
        eq(nativeRunResults.issueId, input.coordinator.issueId),
        eq(nativeRunResults.schemaStatus, "accepted"),
      ),
    )
    .limit(1)
    .then((rows) => rows[0] ?? null);
  const terminalState = resultRow?.terminalState;
  if (!["succeeded", "failed", "cancelled"].includes(String(terminalState))) {
    throw new Error("native_finalization_invalid");
  }
  const projectedStatus = terminalState as "succeeded" | "failed" | "cancelled";
  const needsRepair = and(eq(heartbeatRuns.id, input.run.id), eq(heartbeatRuns.companyId, input.run.companyId),
    eq(heartbeatRuns.nativeIssueId, input.coordinator.issueId), nativeRunProjectionNeedsRepair(projectedStatus),
    exists(input.db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.runId, input.run.id), eq(nativeRunFinalizations.companyId, input.run.companyId),
      eq(nativeRunFinalizations.issueId, input.coordinator.issueId), eq(nativeRunFinalizations.resultId, input.coordinator.resultId),
      eq(nativeRunFinalizations.phase, "committed"),
      input.onlyWhenEffectsSettled ? not(pendingNativeStatusEffectsCondition(input.db)) : undefined,
    ))));
  const now = new Date();
  // Under the run lock the promotion takes only the queued wakes free now (it never waits for one: a
  // queue route holds the wake and then waits for this run); a wake it met held is promoted after commit.
  let promotionHeld = false as boolean;
  const promotion = { companyId: input.run.companyId, trigger: "lock_released" as const, issueId: input.coordinator.issueId };
  const projected = await input.db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    const [before] = await tx.select({ status: heartbeatRuns.status, runtimeMode: heartbeatRuns.runtimeMode,
      nativePhase: heartbeatRuns.nativePhase, finishedAt: heartbeatRuns.finishedAt, resultJson: heartbeatRuns.resultJson })
      .from(heartbeatRuns).where(needsRepair).for("update", input.skipLockedRun ? { skipLocked: true } : undefined).limit(1);
    if (!before) return null;
    await notifyExternalAgentSettlement(tx, { companyId: input.run.companyId, runId: input.run.id });
    await notifyNativeRecoveryNotices(tx, { companyId: input.run.companyId, runId: input.run.id });
    await notifyNativeRunProjection(tx, { companyId: input.run.companyId, runId: input.run.id });
    await notifyNativeEnvironmentSettlement(tx, { companyId: input.run.companyId, runId: input.run.id });
    await notifyRetainedNativeSessionCleanup(tx, { companyId: input.run.companyId, runId: input.run.id });
    await notifyInstructionCollection(tx, { companyId: input.run.companyId, runId: input.run.id });
    await notifyCancelledWorkspacePreservation(tx, { companyId: input.run.companyId, runId: input.run.id });
    await notifyUnsafeWorkspaceExportRunChange(tx, input.run);
    await notifyDeliveryWork(tx, DELIVERY_QUEUES.accounting, input.run.companyId);
    await notifyExecutionRunWork(tx, { companyId: input.run.companyId, runId: input.run.id });
    await notifyChatRunMilestones(tx, { companyId: input.run.companyId, issueId: input.coordinator.issueId });
    const [after] = await tx
      .update(heartbeatRuns)
      .set({
        executionStatusDeliveryId: randomUUID(),
        status: projectedStatus,
        finishedAt: before.finishedAt ?? now,
        nativePhase: "committed",
        nativePhaseUpdatedAt: now,
        ...(terminalState === "succeeded"
          ? {
              error: null,
              errorCode: null,
              ...recoveredFailedLivenessFields(),
              resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
                || ${recoveredExecutionFailureMetadata()}
                || jsonb_build_object('finalizationPhase', 'committed', 'failureCode', null, 'originalFailureCode', null, 'nextAttemptAt', null)`,
            }
          : {
              // A failed accepted result keeps any recorded cause, then names a
              // recorded runner turn failure, and otherwise the unexplained failure.
              ...(terminalState === "failed" ? explainFailedRun(explainNativeTurnFailure(readNativeTurnFailureDiagnostic(
                before.resultJson?.nativeTurnFailure)) ?? NATIVE_RUN_FAILED_UNEXPLAINED, { preserveCancelled: false }) : {}),
              resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || jsonb_build_object('finalizationPhase', 'committed', 'failureCode', null, 'originalFailureCode', null, 'nextAttemptAt', null)`,
            }),
        updatedAt: now,
      })
      .where(needsRepair)
      .returning();
    if (after) {
      await settleNativeTerminalWake(tx, after);
      promotionHeld = await promoteDeferredWorkIntents(tx, { ...promotion, underRunLock: true });
    }
    return after ? { before, after } : null;
  });
  // The run left running: wake its workspace-busy waiters once the end commits,
  // before the deferred-work promotion, so a promotion failure cannot skip it.
  // Under deferPromotion this ran inside the caller's transaction, so the wake
  // waits for that commit and uses the caller's root handle.
  if (projected?.before.status === "running") {
    if (!input.deferPromotion) await wakeWorkspaceWaitersAfterRunEnded(input.db, input.run.id);
    else wakeWorkspaceWaitersAfterCommit(input.rootDb, input.run.id);
  }
  if (promotionHeld && !input.deferPromotion) await promoteDeferredWorkIntentsAfterCommit(input.db, promotion);



  if (projected && projected.after.status !== projected.before.status) {
    await emitAgentTaskRun(input.db, projected.after);
    void reportRunFailure(input.db, projected.after);
  } else if (projected && isNewTerminalRunFailure(projected.before, projected.after)) {
    void emitAgentTaskRun(input.db, projected.after);
    void reportRunFailure(input.db, projected.after);
  }
  return promotionHeld;
}
