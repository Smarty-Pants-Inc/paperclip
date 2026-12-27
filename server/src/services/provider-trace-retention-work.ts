import { heartbeatRuns, nativeRunFinalizations, providerTraceRecords, type Db } from "@paperclipai/db";
import { and, eq, gt, isNull, sql } from "drizzle-orm";
import { REFUSED_WAITER_ENDED_AT_BOUND } from "./native-runtime/refused-waiter-end-receipt.js";
import { providerTraceStore } from "./provider-trace-store.js";
import { DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { registerDeadlineWork } from "./deadline-work.js";
import type { createDeliveryWorkCoordinator } from "./delivery-work-coordinator.js";
import { registerIdleLocalWorkProbe } from "./idle-local-work.js";
import { appendHeartbeatRunEvent } from "./heartbeat-run-events.js";
import { logger } from "../middleware/logger.js";

/** Fork: the reason on the record of an ended run's trace that could not be closed yet. Its bytes stay as they are. */
const TRACE_NOT_CLOSED = "trace_not_closed";
const SHORTEST_PAUSE_MS = 30_000, LONGEST_PAUSE_MS = 60 * 60_000;
/** Fork: a server that dies can leave a trace open for good. It is looked at again after as long as it had waited at the last look. */
const nextLookAt = (endedAt: Date | null, lookedAt: Date) => lookedAt.getTime()
  + Math.min(LONGEST_PAUSE_MS, Math.max(SHORTEST_PAUSE_MS, lookedAt.getTime() - (endedAt ?? lookedAt).getTime()));
/** Fork: another server's look says nothing about a trace that this one can still close. Each looks once before it keeps to the pause. */
const lookedHere = new Set<string>();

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
  let nextLook: number | null = null;
  const seal = registerDeadlineWork(coordinator, DELIVERY_QUEUES.obsoleteStallTraceSeal, {
    canRun,
    retryMs: 30_000,
    next: async () => nextLook,
    run: async signal => {
      const pending = await db.select({ runId: providerTraceRecords.runId, companyId: providerTraceRecords.companyId, reason: heartbeatRuns.errorCode,
        agentId: heartbeatRuns.agentId, endedAt: heartbeatRuns.finishedAt, note: providerTraceRecords.reason, lookedAt: providerTraceRecords.updatedAt })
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
      nextLook = null;
      const failures: unknown[] = [];
      const lookAgain = (at: number) => { nextLook = Math.min(nextLook ?? at, at); };
      for (const capture of pending) {
        signal.throwIfAborted();
        const { runId, companyId, agentId, endedAt } = capture, due = nextLookAt(endedAt, capture.lookedAt);
        if (lookedHere.has(runId) && capture.note === TRACE_NOT_CLOSED && due > Date.now()) { lookAgain(due); continue; }
        try {
          await traces.finalize(runId, companyId, capture.reason, { sealOnly: true });
          lookedHere.delete(runId);
        } catch (err) {
          // The store or the database failed: that says nothing about the trace, and is reported and tried again as ever.
          if (!(err instanceof Error && err.message === "trace_capture_unsettled")) { failures.push(err); continue; }
          const lookedAt = new Date();
          lookedHere.add(runId);
          logger.warn({ err, runId, nextLookAt: new Date(nextLookAt(endedAt, lookedAt)).toISOString() }, "an ended run's trace is not closed yet");
          await db.transaction(async tx => {
            await tx.update(providerTraceRecords).set({ reason: TRACE_NOT_CLOSED, updatedAt: lookedAt }).where(and(
              eq(providerTraceRecords.runId, runId), eq(providerTraceRecords.companyId, companyId), eq(providerTraceRecords.status, "capturing")));
            if (capture.note !== TRACE_NOT_CLOSED) await appendHeartbeatRunEvent(tx as unknown as Db, { companyId, runId, agentId, eventType: "lifecycle",
              stream: "system", level: "warn", message: "The provider trace of this run is still open. What was saved of it is kept.",
              payload: { reason: TRACE_NOT_CLOSED } });
          });
          lookAgain(nextLookAt(endedAt, lookedAt));
        }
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
