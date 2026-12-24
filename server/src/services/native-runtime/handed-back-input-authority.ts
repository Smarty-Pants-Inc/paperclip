import { and, desc, eq, gte, inArray, or, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { recordedUserStop, userStopBoundaryAt } from "../run-cancellation.js";
import { personStopOutcome } from "../person-stop-result.js";
import { currentSameRunResumeClaim } from "./same-run-resume-disposition.js";
import { REFUSED_WAITER_ENDED_AT_BOUND } from "./refused-waiter-end-receipt.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";

/** The task's board decision a saved receipt was written under, as the shared saved-receipt authority check reads it. */
export type SavedDecision = {
  wakeId: string;
  sourceRunId: string;
  kind: "answer" | "comment" | "dependency";
  status: string;
  statusVersion: number;
  lastStatusDecisionId: string | null;
  wait?: Record<string, unknown>;
  explicitRetryAt?: string | null;
};

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/**
 * Whether a saved receipt is still the task's current authority for a new run of `agentId`, read under the task lock
 * (`task` is the locked row). False keeps the receipt saved: the caller neither promotes nor cancels it, and the
 * saved-receipt worker asks again on its next pass.
 *
 * Kept apart from the shared check (saved-receipt-authority.ts) on purpose, with its signature: the shared check takes
 * any board move since the receipt was saved as not current, which would strand a handed-back comment saved before the
 * board moves the task on (blocked to in_review, for one). Only the promotion form (four arguments) and the handed-back
 * comment kind are used here; the claim (`runId`) and checkout/dispatch (`requireExecution`) forms are the shared
 * check's. Not current while either holds:
 *  (a) a person's Stop on a run of this task by this agent came at or after the receipt's request, in either order of
 *      the Stop's run and the receipt;
 *  (b) the board's current decision does not admit the agent's next turn: the task is done or cancelled, belongs to
 *      another assignee, or is blocked by a block newer than the request or its latest admission.
 *      A block the input was written into is the
 *      task the person wrote to, and stays admitted, unless the board has since resolved the task's recovery action
 *      as blocked (that resolution leaves the status, and its version, unchanged): the same veto as the shared check,
 *      matched by the hold id, the source run, or a resolution at or after the receipt's request.
 */
export async function savedReceiptCurrent(tx: Db, task: typeof issues.$inferSelect, agentId: string, decision: SavedDecision,
  _runId?: string, _requireExecution = false): Promise<boolean> {
  if (decision.kind !== "comment") return false;
  if (["done", "cancelled"].includes(task.status)) return false;
  if (task.assigneeAgentId !== agentId || task.assigneeUserId) return false;
  const [wake] = await tx.select({ requestedAt: agentWakeupRequests.requestedAt }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, task.companyId), eq(agentWakeupRequests.id, decision.wakeId)));
  if (!wake) return false;
  const requestedAt = wake.requestedAt;
  // (a) A person's Stop since the receipt's request.
  const stopped = await tx.select({ status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt, resultJson: heartbeatRuns.resultJson })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, task.companyId), eq(heartbeatRuns.agentId, agentId),
      eq(boundRunIssueIdSql(), task.id), inArray(heartbeatRuns.status, ["cancelled", "failed", "succeeded", "timed_out"]),
      gte(heartbeatRuns.finishedAt, requestedAt), sql`${heartbeatRuns.resultJson} ?| array['cancellation', 'personStop']`));
  for (const run of stopped) {
    const boundary = recordedUserStop(run) ? userStopBoundaryAt(run) : null;
    if (boundary && requestedAt <= boundary) return false;
    if (!personStopOutcome(run.resultJson)) continue;
    const pressed = Date.parse(String(record(record(run.resultJson).personStop).requestedAt ?? ""));
    if (!Number.isFinite(pressed) || pressed >= requestedAt.getTime()) return false;
  }
  // (b) Keep the same block the person wrote into, or the exact one under which their comment was already admitted.
  if (task.status === "blocked") {
    if (task.statusVersion !== decision.statusVersion || task.lastStatusDecisionId !== decision.lastStatusDecisionId) return false;
    const [block] = await tx.select({ createdAt: activityLog.createdAt }).from(activityLog).where(and(
      eq(activityLog.companyId, task.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, task.id),
      inArray(activityLog.action, ["issue.created", "issue.updated"]),
      // The block entries interruption-block-release.ts's blockedStatusDetailsSql reads.
      sql`(${activityLog.details}->>'status' = 'blocked' or ${activityLog.details}->>'toStatus' = 'blocked'
        or ${activityLog.details}->'changes'->'status'->>'to' = 'blocked')`,
    )).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
    if (!block || block.createdAt >= requestedAt) {
      const [owner] = await tx.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, task.companyId),
        eq(nativeRunFinalizations.issueId, task.id), eq(nativeRunFinalizations.runId, decision.sourceRunId),
        eq(nativeRunFinalizations.phase, "terminal_failure")));
      if (owner?.failureDetail?.[REFUSED_WAITER_ENDED_AT_BOUND] !== true) return false;
      const admitted = record(currentSameRunResumeClaim(owner)?.admittedBlock);
      if (admitted.version !== task.statusVersion || admitted.decisionId !== task.lastStatusDecisionId) return false;
    }
    const holdId = typeof decision.wait?.recoveryActionId === "string" ? decision.wait.recoveryActionId : null;
    const [veto] = await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, task.companyId), eq(issueRecoveryActions.sourceIssueId, task.id),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "blocked"),
      or(sql`${issueRecoveryActions.id}::text = ${holdId}`,
        sql`coalesce(${issueRecoveryActions.evidence}->>'runId', ${issueRecoveryActions.evidence}->>'sourceRunId') = ${decision.sourceRunId}`,
        gte(issueRecoveryActions.resolvedAt, requestedAt)),
    )).limit(1);
    if (veto) return false;
  }
  return true;
}
