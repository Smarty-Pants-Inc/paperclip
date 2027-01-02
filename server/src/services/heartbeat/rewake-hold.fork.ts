import { randomUUID } from "node:crypto";
import { and, eq, isNull, ne, or, sql, type SQL } from "drizzle-orm";
import { activityLog, agentWakeupRequests, type Db } from "@paperclipai/db";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { isRewakeHeldSql, REWAKE_HOLD_KEY, REWAKE_HOLD_REASON } from "../../lib/rewake-hold.js";
import { wakeDispatchOrder } from "../../modules/wake-queue/index.js";
import { notifyDeferredExecutionWork } from "../deferred-execution-notifications.js";
import type { IssueRewakeThrottleDecision } from "../issue-rewake-throttle.js";
import { mergeCoalescedContextSnapshot } from "./run-preparation.js";

/** What the server renews by itself when an update only says again what the task's status is. */
const RENEWED_WITH_THE_SAME_STATUS = "{startedAt,completedAt,cancelledAt,statusVersion,checkoutRunId,executionRunId,executionAgentNameKey,executionLockedAt}";

/**
 * The activity of another agent that only brings its comment. That comment has a wake of its own, which waits for the end
 * of the reader's rest, so it is no news for a wake that brings nothing itself.
 *
 * A comment can also be sent in an update of the task, which logs an `issue.updated` beside it. The update counts only if it
 * changed something on the task: neither the times above do, nor the company's goal, which a task without a goal takes over
 * with any update (`details` names `goalId` itself only if the caller set it). An update without a list of changes counts.
 */
export function bringsOnlyAnotherAgentsComment(readerId: string): SQL {
  const changes = sql`${activityLog.details}->'changes'`;
  return and(eq(activityLog.actorType, "agent"), ne(activityLog.actorId, readerId), or(
    eq(activityLog.action, "issue.comment_added"),
    and(eq(activityLog.action, "issue.updated"), sql`case when jsonb_typeof(${changes}) = 'object' then
      (${changes}) - ${RENEWED_WITH_THE_SAME_STATUS}::text[] - (case when ${activityLog.details} ? 'goalId' then '' else 'goalId' end) = '{}'::jsonb
      else false end`),
  ))!;
}

/**
 * Save an agent's comment to an agent that rests after quiet runs. The deferred receipt worker starts the reader once,
 * when the rest ends. Later comments join the same saved wake, in order, so one run reads them all.
 *
 * The caller holds the task's lock.
 */
export async function holdCommentUntilRewake(
  tx: Db,
  wake: Pick<typeof agentWakeupRequests.$inferInsert, "companyId" | "agentId" | "source" | "triggerDetail" | "requestedByActorType"
    | "requestedByActorId" | "idempotencyKey"> & { issueId: string; payload: Record<string, unknown> },
  commentId: string,
  rest: Extract<IssueRewakeThrottleDecision, { blocked: true }>,
): Promise<void> {
  const { issueId, payload, ...request } = wake;
  const [held] = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.agentId, wake.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, isRewakeHeldSql,
  )).orderBy(...wakeDispatchOrder).limit(1).for("update");
  const commentIds = [...new Set([...queuedCommentIdsFromWakePayload(held?.payload),
    ...queuedCommentIdsFromRunContext(payload[DEFERRED_WAKE_CONTEXT_KEY]), commentId])];
  // As behind a busy run: the newer request wins, and what only the earlier one asked for (a resume) stays.
  const merged = held ? { ...held.payload, ...payload, [DEFERRED_WAKE_CONTEXT_KEY]: mergeCoalescedContextSnapshot(
    held.payload?.[DEFERRED_WAKE_CONTEXT_KEY], payload[DEFERRED_WAKE_CONTEXT_KEY] as Record<string, unknown>) } : payload;
  const saved = {
    ...withQueuedCommentIdsInWakePayload(merged, commentIds),
    [REWAKE_HOLD_KEY]: {
      until: rest.nextAllowedAt.toISOString(), lastRunFinishedAt: rest.lastRunFinishedAt.toISOString(),
      noProgressStreak: rest.noProgressStreak, cooldownMs: rest.cooldownMs,
    },
  };
  const id = held?.id ?? randomUUID();
  if (held) {
    await tx.update(agentWakeupRequests).set({ payload: saved, coalescedCount: held.coalescedCount + 1, updatedAt: new Date() })
      .where(and(eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.id, id)));
  } else {
    await tx.insert(agentWakeupRequests).values({ ...request, id, reason: REWAKE_HOLD_REASON,
      status: "deferred_issue_execution", payload: saved });
  }
  await notifyDeferredExecutionWork(tx, { companyId: wake.companyId, requestId: id });
}
