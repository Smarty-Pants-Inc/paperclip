import { and, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, nativeRunnerCheckpoints, nativeRunResults, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { NATIVE_SESSION_PROVIDER_EVENT_TYPES } from "./native-session-provider-events.js";

/** Set by settleWaiterEnd at the wait deadline or on the last preparation attempt, only before any turn. */
export const REFUSED_WAITER_ENDED_AT_BOUND = "refusedWaiterEndedAtBound";

type Run = typeof heartbeatRuns.$inferSelect;

/** After the end is committed: a completion report held for this conversation's turn goes now, as after every other run's end
 * (releaseIssueExecutionAndPromote, which a waiter's end does not call), not when its lease runs out. It starts no retry. */
export async function releaseReportsHeldForWaiter(db: Db, run: Pick<Run, "id" | "companyId" | "nativeIssueId">) {
  if (run.nativeIssueId) await (await import("../chat-completion-delivery.js"))
    .releaseHeldChatCompletionReports(db, { companyId: run.companyId, conversationId: run.nativeIssueId })
    .catch(err => logger.warn({ err, runId: run.id }, "held chat completion report release deferred to its lease"));
}

/**
 * Fork: whether a run that waited for the server holding its conversation ended before it began: no provider session or turn, no
 * result and no journal of its own, whatever its status and whatever ended it (the bound of its wait, a closed task, an outdated
 * notice, a Stop). Everybody who has to know this asks here. One condition over the run's row and its coordinator's row, which the
 * caller joins. A claim after the wait clears the detail: then its history names the wait. A run that only asked for a process has
 * not begun either: who has to know of a process looks for it.
 */
export function waitEndedBeforeItBegan(): SQL {
  const detail = nativeRunFinalizations.failureDetail;
  return and(eq(heartbeatRuns.runtimeMode, "native"), inArray(heartbeatRuns.status, ["failed", "cancelled", "interrupted", "timed_out"]),
    eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id),
    eq(nativeRunFinalizations.issueId, heartbeatRuns.nativeIssueId), eq(nativeRunFinalizations.phase, "terminal_failure"),
    isNull(nativeRunFinalizations.resultId), isNull(nativeRunFinalizations.leaseOwner),
    sql`${detail}->>'providerEventsExist' is distinct from 'true' and ${detail}->>'providerSessionEstablished' is distinct from 'true'`,
    sql`(${detail}->>${REFUSED_WAITER_ENDED_AT_BOUND}::text = 'true' or ${detail}->'waitingForOwner' is not null
      or ${detail}->>'originalFailureCode' = ${NATIVE_RETAINED_OWNER_WAIT}
      or ${detail}->>'obsoleteStallWakeId' = ${heartbeatRuns.wakeupRequestId}::text
      or jsonb_path_exists(${nativeRunFinalizations.recoveryHistory}, '$[*].evidence.waitingForOwner.runId'))`,
    sql`not exists (select 1 from ${nativeRunResults} where ${nativeRunResults.companyId} = ${heartbeatRuns.companyId}
      and ${nativeRunResults.runId} = ${heartbeatRuns.id})`,
    sql`not exists (select 1 from ${nativeRunnerCheckpoints} where ${nativeRunnerCheckpoints.companyId} = ${heartbeatRuns.companyId}
      and ${nativeRunnerCheckpoints.runId} = ${heartbeatRuns.id})`,
    sql`not exists (select 1 from ${heartbeatRunEvents} where ${heartbeatRunEvents.companyId} = ${heartbeatRuns.companyId}
      and ${heartbeatRunEvents.runId} = ${heartbeatRuns.id}
      and ${inArray(heartbeatRunEvents.eventType, [...NATIVE_SESSION_PROVIDER_EVENT_TYPES, "turn.accepted", "turn.completed"])})`)!;
}

/** Fork: the same, for one run. */
export async function runNeverBeganAfterItsWait(tx: Pick<Db, "select">, run: Pick<Run, "companyId" | "id">): Promise<boolean> {
  return (await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, waitEndedBeforeItBegan())
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id)))).length > 0;
}

/**
 * A waiter that ended at its time or retry bound before any provider turn, with no Stop on it. Its finalization stays
 * terminal_failure (it has no result to commit), but it decided nothing for the task: what waited behind it, such as
 * a person's saved message, is the task's next turn, as behind an obsolete stall notification.
 */
export async function hasRefusedWaiterEndReceipt(tx: Pick<Db, "select">, run: Pick<Run,
  "companyId" | "id" | "nativeIssueId" | "errorCode" | "status" | "runtimeMode">, issueId: string | null) {
  if (run.runtimeMode !== "native" || !run.errorCode || !issueId || run.nativeIssueId !== issueId) return false;
  // Recheck Stop under the task's lock: a person's Stop settles the run its own way.
  return (await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).innerJoin(nativeRunFinalizations, waitEndedBeforeItBegan())
    .where(and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.nativeIssueId, issueId),
      sql`${heartbeatRuns.resultJson}->'executionCancellation' is null`, eq(nativeRunFinalizations.failureCode, run.errorCode),
      sql`${nativeRunFinalizations.failureDetail}->>${REFUSED_WAITER_ENDED_AT_BOUND}::text = 'true'`))).length > 0;
}
