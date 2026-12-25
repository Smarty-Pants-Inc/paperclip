import { and, eq, isNull, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";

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
 * A waiter that ended at its time or retry bound before any provider turn, with no Stop on it. Its finalization stays
 * terminal_failure (it has no result to commit), but it decided nothing for the task: what waited behind it, such as
 * a person's saved message, is the task's next turn, as behind an obsolete stall notification.
 */
export async function hasRefusedWaiterEndReceipt(tx: Pick<Db, "select">, run: Pick<Run,
  "companyId" | "id" | "nativeIssueId" | "errorCode" | "status" | "runtimeMode">, issueId: string | null) {
  if (run.runtimeMode !== "native" || run.status !== "failed" || !run.errorCode
      || !issueId || run.nativeIssueId !== issueId) return false;
  // Recheck Stop under the task's lock: a person's Stop settles the run its own way.
  const [receipt] = await tx.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId), eq(heartbeatRuns.companyId, run.companyId),
      eq(heartbeatRuns.nativeIssueId, issueId), sql`${heartbeatRuns.resultJson}->'executionCancellation' is null`))
    .where(and(eq(nativeRunFinalizations.companyId, run.companyId), eq(nativeRunFinalizations.issueId, issueId),
      eq(nativeRunFinalizations.runId, run.id), eq(nativeRunFinalizations.phase, "terminal_failure"),
      eq(nativeRunFinalizations.failureCode, run.errorCode), isNull(nativeRunFinalizations.resultId),
      isNull(nativeRunFinalizations.leaseOwner)));
  const detail = receipt?.detail as Record<string, unknown> | null | undefined;
  return detail?.[REFUSED_WAITER_ENDED_AT_BOUND] === true && detail.providerEventsExist === false
    && detail.providerSessionEstablished === false;
}
