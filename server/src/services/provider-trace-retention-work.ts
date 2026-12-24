import { heartbeatRuns, nativeRunFinalizations, providerTraceRecords, type Db } from "@paperclipai/db";
import { and, eq, gt, isNull, sql } from "drizzle-orm";
import { REFUSED_WAITER_ENDED_AT_BOUND } from "./native-runtime/refused-waiter-end-receipt.js";
import { providerTraceStore } from "./provider-trace-store.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { registerDeadlineWork } from "./deadline-work.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { registerIdleLocalWorkProbe } from "./idle-local-work.js";

export function registerProviderTraceRetentionWork(
  db: Db,
  coordinator: ReturnType<typeof createDeliveryWorkCoordinator>,
  canRun: () => boolean,
) {
  const traces = providerTraceStore(db);
  let deadline: number | null | undefined;

  const unregister = registerIdleLocalWorkProbe((options = {}) => {
    if (deadline === undefined) return "unknown";
    if (deadline === null) return "none";
    return options.deadlineCapability?.deadlineCatalog === "domain_deadlines_v1" && deadline > Date.now()
      ? "none" : "present";
  });
  const worker = registerDeadlineWork(coordinator, DELIVERY_QUEUES.providerTraceRetention, {
    canRun,
    retryMs: 30_000,
    onSettled: () => {
      deadline = undefined;
    },
    run: (signal) =>
      signal.aborted ? Promise.resolve() : traces.cleanupExpired(new Date(), signal).then(() => undefined),
    next: async () => {
      deadline = await traces.nextRetentionDeadline();
      return deadline;
    },
  });
  // Separate queue: a no-turn receipt can request sealing, never expiry.
  // Reconstruct outstanding captures at startup as well as after commit.
  const seal = registerDeadlineWork(coordinator, DELIVERY_QUEUES.obsoleteStallTraceSeal, {
    canRun,
    retryMs: 30_000,
    next: async () => null,
    run: async signal => {
      const pending = await db.select({ runId: providerTraceRecords.runId, companyId: providerTraceRecords.companyId, reason: heartbeatRuns.errorCode })
        .from(providerTraceRecords).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, providerTraceRecords.runId),
          eq(heartbeatRuns.companyId, providerTraceRecords.companyId)))
        .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
          eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.issueId, heartbeatRuns.nativeIssueId)))
        .where(and(eq(providerTraceRecords.status, "capturing"),
          isNull(providerTraceRecords.deletedAt), gt(providerTraceRecords.expiresAt, new Date()),
          eq(nativeRunFinalizations.phase, "terminal_failure"), isNull(nativeRunFinalizations.resultId),
          eq(nativeRunFinalizations.failureCode, heartbeatRuns.errorCode),
          // Fork: also a run that ended while it waited, with no attempt left that could write or close its trace.
          sql`((${heartbeatRuns.status} = 'cancelled' and ${heartbeatRuns.errorCode} = 'issue_dependencies_blocked'
              and ${nativeRunFinalizations.failureDetail}->>'obsoleteStallWakeId' = ${heartbeatRuns.wakeupRequestId}::text)
            or (${heartbeatRuns.status} = 'failed' and ${nativeRunFinalizations.leaseOwner} is null
              and ${nativeRunFinalizations.failureDetail}->>${REFUSED_WAITER_ENDED_AT_BOUND}::text = 'true'))`));
      const failures: unknown[] = [];
      for (const capture of pending) {
        signal.throwIfAborted();
        try { await traces.finalize(capture.runId, capture.companyId, capture.reason, { sealOnly: true }); }
        catch (error) { failures.push(error); }
      }
      if (failures.length) throw new AggregateError(failures, "Stall trace seal pending");
    },
  });
  return {
    ...worker,
    ready: Promise.all([worker.ready, seal.ready]),
    stop: async () => {
      unregister();
      await Promise.all([worker.stop(), seal.stop()]);
    },
  };
}
