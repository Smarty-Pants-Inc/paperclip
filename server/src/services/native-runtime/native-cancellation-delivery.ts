import { and, eq, gt, inArray, isNull, sql } from "drizzle-orm";
import { controllerInstances, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { durableNativeResponsesEnabled, notifyNativeCommand, subscribeNativeCommandOwnerAttachment, waitForNativeCommandAck } from "./native-command-delivery.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { activeNativeExecutionRunIds, subscribeActiveNativeExecutions } from "./native-active-runs.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { deliverOwnedPersonStops, type PersonStopRunCancellation } from "./native-person-stop-delivery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { effectiveControllerLeaseFenceGraceMs, effectiveControllerLeaseTtlMs, fenceBootWithoutInstanceRow } from "../controller-instance-lease.js";

const object = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
export const notifyNativeCancellation = (tx: object, runId?: string) => notifyNativeCommand(tx, DELIVERY_QUEUES.nativeCancellation, runId);

/** The run names a controller that can still acknowledge: this boot, or one
 * that is neither fenced nor stopped. Fenced and stopped cannot change back. */
export function nativeCancellationOwnerCondition(bootId: string) {
  return sql`${nativeRunFinalizations.controllerBootId} is not null and (${nativeRunFinalizations.controllerBootId} = ${bootId}
    or not exists (select 1 from ${controllerInstances} where ${controllerInstances.bootId} = ${nativeRunFinalizations.controllerBootId}
      and (${controllerInstances.fencedAt} is not null or ${controllerInstances.stoppedAt} is not null)))`;
}
// Mirrors HEARTBEAT_RUN_TERMINAL_STATUSES without loading heartbeat recovery.
const TERMINAL_RUN_STATUSES = new Set(["succeeded", "failed", "cancelled", "timed_out", "interrupted"]);
const FINAL_CHECK_LEAD_MS = 2_000;

/** Called only when this process has neither an active handle nor a startup.
 * In volume-free mode, expiry/release authorizes recovery, not a no-op
 * acknowledgement: the remote execution can still be alive while its next
 * controller is attaching.
 * Across processes, only a controller that claimed the run can acknowledge:
 * this boot, or another boot until it is fenced or stopped. An expired lease
 * is not death, so the accepting process never acts on one alone: a Stop for
 * a dead owner's run waits for the fence. The Stop intent is committed before
 * this read, and a claim refuses a fresh start under it. Any other run has no
 * owner to wait for, so the accepting process stops it as a single server does. */
export async function nativeCancellationHasUnsettledOwner(db: Db, runId: string): Promise<boolean> {
  if (!durableNativeResponsesEnabled()) return false;
  const bootId = crossProcessWorkEnabled() ? currentControllerBootId() : null;
  if (bootId !== null) await fenceUnregisteredClaimOwner(db, runId, bootId);
  const [owner] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId),
      eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId)))
    .where(and(eq(nativeRunFinalizations.runId, runId), isNull(nativeRunFinalizations.resultId),
      inArray(heartbeatRuns.status, ["running", "queued"]),
      bootId === null ? undefined : nativeCancellationOwnerCondition(bootId))).limit(1);
  return Boolean(owner);
}

/** A boot that claimed the run but never registered an instance row can never be fenced by its lease.
 * Once its claim was last written more than the lease TTL plus the fence grace ago, fence it, so the
 * owner condition above (and the acknowledgement's re-check under the coordinator lock) rests on a fact
 * that cannot change back. */
async function fenceUnregisteredClaimOwner(db: Db, runId: string, bootId: string) {
  // A row the boot registered itself is judged by its lease; a closing row the helper decided is finished by it.
  const [claim] = await db.select({ bootId: nativeRunFinalizations.controllerBootId,
    registered: sql<boolean>`exists (select 1 from ${controllerInstances} where ${controllerInstances.bootId} = ${nativeRunFinalizations.controllerBootId}
      and (${controllerInstances.fencedByEpoch} is null or ${controllerInstances.fencedAt} is not null or ${controllerInstances.stoppedAt} is not null))` })
    .from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)).limit(1);
  if (!claim?.bootId || claim.bootId === bootId || claim.registered) return;
  const owner = claim.bootId;
  const named = and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.controllerBootId, owner));
  await fenceBootWithoutInstanceRow(db, owner, async tx => {
    // Lock the claim first, then read the clock: the claim is untouched past the lease and grace.
    if (!(await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(named).for("update")).length) return false;
    return (await tx.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(named,
      sql`${nativeRunFinalizations.updatedAt} < clock_timestamp()
        - (${effectiveControllerLeaseTtlMs() + effectiveControllerLeaseFenceGraceMs()} * interval '1 millisecond')`))).length > 0;
  });
}

/** The accepting HTTP server waits for the real owner's audited ACK. Subscribe
 * before reading so a commit between admission and subscription cannot be lost.
 * The existing intent remains recoverable after timeout or process replacement.
 * An owner that stopped its startup before any provider turn acknowledges
 * without dispatch and records that proof; that ACK completes the Stop too.
 * Any other no-op ACK does not: the remote execution may still be alive. */
export const NATIVE_STOP_ACK_WAIT_MS = 20_000;

/** A wait of 0 or less reads the acknowledgement once and does not wait: a
 * caller stopping several runs records every intent first, then waits once. */
export function waitForNativeCancellation(db: Db, input: { companyId: string; runId: string; intentId: string }, timeoutMs = NATIVE_STOP_ACK_WAIT_MS) {
  const pending = () => new Error("native_cancellation_pending_recovery");
  const read = async () => {
    const [run] = await db.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).limit(1);
    const intent = object(run?.result?.nativeCancellation);
    if (intent.intentId !== input.intentId) {
      // The owner can finish the run with a result read before this
      // intent committed, which drops it. That run ended before Stop
      // reached it; a live run that lost its intent is still a conflict.
      if (intent.intentId === undefined && run && TERMINAL_RUN_STATUSES.has(run.status))
        throw new Error("native_cancellation_run_settled");
      throw new Error("native_cancellation_intent_conflict");
    }
    if (intent.dispatchState === "acknowledged" && (intent.dispatched === true || intent.beforeProviderTurn === true)
      && typeof intent.acknowledgementAuditId === "string") {
      return { dispatched: intent.dispatched === true, decisionId: typeof intent.decisionId === "string" ? intent.decisionId : null,
        auditId: intent.acknowledgementAuditId };
    }
  };
  if (timeoutMs <= 0) return read().then(result => { if (!result) throw pending(); return result; });
  // Run completion does not notify this queue, so read once more shortly before the deadline.
  return waitForNativeCommandAck(db, DELIVERY_QUEUES.nativeCancellation, input.runId, timeoutMs, pending, read, FINAL_CHECK_LEAD_MS);
}

/** Wait, at most timeoutMs, for the owner to acknowledge the Stop intent already
 * recorded on the run. False when it has not (or no intent is recorded). */
export async function waitForRecordedNativeCancellation(db: Db, runId: string, timeoutMs: number): Promise<boolean> {
  const [run] = await db.select({ companyId: heartbeatRuns.companyId, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .where(eq(heartbeatRuns.id, runId)).limit(1);
  const intentId = object(run?.result?.nativeCancellation).intentId;
  if (!run || typeof intentId !== "string") return false;
  return waitForNativeCancellation(db, { companyId: run.companyId, runId, intentId }, timeoutMs).then(() => true, (error: unknown) => {
    if (error instanceof Error && error.message === "native_cancellation_pending_recovery") return false;
    throw error;
  });
}

/** A Pause was taken by a server that does not run the turn: leave it on the run for the one that does, which ends the turn as a
 * person's Stop does. False when no other live server holds the turn. If that one does not take it, the mark's grace period
 * ends and the Pause cancels the run (pause-turn-before-cancel.ts). */
export async function handPauseToTurnOwner(db: Db, run: { id: string; companyId: string }, turnId: string): Promise<boolean> {
  const bootId = currentControllerBootId();
  return db.transaction(async tx => {
    await notifyNativeCancellation(tx, run.id);
    const handed = await tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{pauseTurnStop,handedTurnId}', to_jsonb(${turnId}::text))` })
      .where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.status, "running"),
        sql`jsonb_typeof(${heartbeatRuns.resultJson}->'pauseTurnStop') = 'object'`,
        sql`exists (select 1 from ${nativeRunFinalizations} where ${nativeRunFinalizations.runId} = ${heartbeatRuns.id}
          and ${nativeRunFinalizations.companyId} = ${heartbeatRuns.companyId} and ${nativeRunFinalizations.resultId} is null
          and ${nativeRunFinalizations.controllerBootId} <> ${bootId} and ${nativeRunFinalizations.leaseExpiresAt} > clock_timestamp()
          and ${nativeCancellationOwnerCondition(bootId)})`)).returning({ id: heartbeatRuns.id });
    return handed.length > 0;
  });
}

/** The Pauses handed to this server's own turns. Each is taken once: the interrupt is never sent a second time. */
async function deliverHandedPauses(db: Db, runIds: string[], bootId: string, signal: AbortSignal) {
  const handed = sql<string | null>`${heartbeatRuns.resultJson}#>>'{pauseTurnStop,handedTurnId}'`;
  const rows = await db.select({ id: heartbeatRuns.id, turnId: handed }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(and(inArray(heartbeatRuns.id, runIds),
      eq(heartbeatRuns.status, "running"), eq(nativeRunFinalizations.controllerBootId, bootId),
      gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`), sql`${handed} is not null`));
  for (const row of rows) {
    signal.throwIfAborted();
    const [taken] = await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} #- '{pauseTurnStop,handedTurnId}'` })
      .where(and(eq(heartbeatRuns.id, row.id), eq(heartbeatRuns.status, "running"), sql`${handed} = ${row.turnId}`)).returning({ id: heartbeatRuns.id });
    if (!taken) continue;
    const { interruptNativeTurn } = await import("./native-session-executor.js");
    await interruptNativeTurn({ runId: row.id, reason: "person_stop", expectedTurnId: row.turnId! }).catch(() => null);
  }
}

/** Reconcile only this controller's live executions. Intent lives on the run;
 * no idle scan, new command table, or competing execution claim is introduced. */
export function registerNativeCancellationDelivery(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  options: { personStopRunCancellation?: PersonStopRunCancellation } = {}) {
  let personStopRecheck = false;
  const worker = coordinator.register(DELIVERY_QUEUES.nativeCancellation, {
    retryMs: 1000, runDuringDrain: true,
    async run(signal) {
      personStopRecheck = false;
      const ids = [...activeNativeExecutionRunIds];
      if (!ids.length) return;
      const identity = await currentNativeControllerIdentity();
      const rows = await db.select({ id: heartbeatRuns.id, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
        .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(and(
          inArray(heartbeatRuns.id, ids), eq(nativeRunFinalizations.controllerBootId, identity.bootId),
          gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
          sql`${heartbeatRuns.resultJson}->'nativeCancellation'->>'dispatchState' = 'pending'`,
        ));
      for (const row of rows) {
        signal.throwIfAborted();
        if (!activeNativeExecutionRunIds.has(row.id)) continue;
        const intent = object(row.result?.nativeCancellation), startup = object(row.result?.startupCancellation);
        if (intent.schema !== "paperclip.native-cancellation.v1" || !["run", "issue", "turn"].includes(String(intent.scope))) continue;
        const { cancelNativeSession } = await import("./native-session-executor.js");
        await cancelNativeSession(row.id, typeof intent.reason === "string" ? intent.reason : "Operator requested Stop", {
          db, scope: intent.scope as "run" | "issue" | "turn",
          replacementAccepted: Array.isArray(intent.effects) && intent.effects.includes("accept_replacement_turn"),
          ...(typeof startup.cancellationRequestId === "string" ? { cancellationRequestId: startup.cancellationRequestId } : {}),
        });
      }
      // A person's Stop interrupts the live turn only; its attempt lives on the run.
      if (crossProcessWorkEnabled()) await deliverHandedPauses(db, ids, identity.bootId, signal);
      if (crossProcessWorkEnabled()) personStopRecheck = await deliverOwnedPersonStops(db, ids, identity.bootId, signal, options.personStopRunCancellation);
    },
    // A held Stop waits for its turn to be published, or an owed run cancellation
    // failed; recheck until it binds or is requested.
    hasPending: async () => personStopRecheck,
  });
  const unsubscribe = subscribeActiveNativeExecutions(worker.wake);
  const unsubscribeAttachment = subscribeNativeCommandOwnerAttachment(worker.wake);
  return { ready: worker.ready, async stop() { unsubscribe(); unsubscribeAttachment?.(); await worker.stop(); } };
}
