import { and, eq, gt, inArray, isNull, or, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { durableNativeResponsesEnabled, notifyNativeCommand, subscribeNativeCommandOwnerAttachment, waitForNativeCommandAck } from "./native-command-delivery.js";
import type { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { activeNativeExecutionRunIds, subscribeActiveNativeExecutions } from "./native-active-runs.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { deliverPersonStopInterrupt } from "./native-person-stop-delivery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";

const object = (value: unknown): Record<string, unknown> => value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
export const notifyNativeCancellation = (tx: object, runId?: string) => notifyNativeCommand(tx, DELIVERY_QUEUES.nativeCancellation, runId);

/** Called only when this process has neither an active handle nor a startup.
 * Expiry/release authorizes recovery, not a no-op acknowledgement: the remote
 * execution can still be alive while its next controller is attaching. */
export async function nativeCancellationHasUnsettledOwner(db: Db, runId: string): Promise<boolean> {
  if (!durableNativeResponsesEnabled()) return false;
  const [owner] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId),
      eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId)))
    .where(and(eq(nativeRunFinalizations.runId, runId), isNull(nativeRunFinalizations.resultId),
      inArray(heartbeatRuns.status, ["running", "queued"]))).limit(1);
  return Boolean(owner);
}

/** The accepting HTTP server waits for the real owner's audited ACK. Subscribe
 * before reading so a commit between admission and subscription cannot be lost.
 * The existing intent remains recoverable after timeout or process replacement. */
export function waitForNativeCancellation(db: Db, input: { companyId: string; runId: string; intentId: string }, timeoutMs = 20_000) {
  return waitForNativeCommandAck(db, DELIVERY_QUEUES.nativeCancellation, input.runId, timeoutMs,
    () => new Error("native_cancellation_pending_recovery"), async () => {
      const [run] = await db.select({ result: heartbeatRuns.resultJson }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).limit(1);
      const intent = object(run?.result?.nativeCancellation);
      if (intent.intentId !== input.intentId) throw new Error("native_cancellation_intent_conflict");
      if (intent.dispatchState === "acknowledged" && intent.dispatched === true && typeof intent.acknowledgementAuditId === "string") {
        return { dispatched: true as const, decisionId: typeof intent.decisionId === "string" ? intent.decisionId : null,
          auditId: intent.acknowledgementAuditId };
      }
    });
}

/** Reconcile only this controller's live executions. Intent lives on the run;
 * no idle scan, new command table, or competing execution claim is introduced. */
export function registerNativeCancellationDelivery(db: Db, coordinator: ReturnType<typeof createDeliveryWorkCoordinator>) {
  const worker = coordinator.register(DELIVERY_QUEUES.nativeCancellation, {
    retryMs: 1000, runDuringDrain: true,
    async run(signal) {
      const ids = [...activeNativeExecutionRunIds];
      if (!ids.length) return;
      const identity = await currentNativeControllerIdentity();
      const routed = crossProcessWorkEnabled();
      const cancellationPending = sql`${heartbeatRuns.resultJson}->'nativeCancellation'->>'dispatchState' = 'pending'`;
      const rows = await db.select({ id: heartbeatRuns.id, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
        .innerJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id)).where(and(
          inArray(heartbeatRuns.id, ids), eq(nativeRunFinalizations.controllerBootId, identity.bootId),
          gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
          routed ? or(cancellationPending, and(eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId), eq(heartbeatRuns.status, "running"),
            sql`${heartbeatRuns.resultJson} #>> '{personStop,interrupt,state}' = 'pending'
              and ${heartbeatRuns.resultJson} #>> '{personStop,interrupt,companyId}' = ${heartbeatRuns.companyId}::text`)) : cancellationPending,
        ));
      for (const row of rows) {
        signal.throwIfAborted();
        if (!activeNativeExecutionRunIds.has(row.id)) continue;
        const intent = object(row.result?.nativeCancellation), startup = object(row.result?.startupCancellation);
        if (routed && intent.dispatchState !== "pending") {
          const command = object(object(row.result?.personStop).interrupt);
          if (command.state === "pending" && typeof command.companyId === "string" && typeof command.turnId === "string") {
            await deliverPersonStopInterrupt(db, command.companyId, row.id, command.turnId, identity.bootId);
          }
          continue;
        }
        if (intent.schema !== "paperclip.native-cancellation.v1" || !["run", "issue", "turn"].includes(String(intent.scope))) continue;
        const { cancelNativeSession } = await import("./native-session-executor.js");
        await cancelNativeSession(row.id, typeof intent.reason === "string" ? intent.reason : "Operator requested Stop", {
          db, scope: intent.scope as "run" | "issue" | "turn",
          replacementAccepted: Array.isArray(intent.effects) && intent.effects.includes("accept_replacement_turn"),
          ...(typeof startup.cancellationRequestId === "string" ? { cancellationRequestId: startup.cancellationRequestId } : {}),
        });
      }
    },
    hasPending: async () => false,
  });
  const unsubscribe = subscribeActiveNativeExecutions(worker.wake);
  const unsubscribeAttachment = subscribeNativeCommandOwnerAttachment(worker.wake);
  return { ready: worker.ready, async stop() { unsubscribe(); unsubscribeAttachment?.(); await worker.stop(); } };
}
