import { randomUUID } from "node:crypto";
import { and, eq, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, type Db } from "@paperclipai/db";
import { DEFERRED_WAKE_CONTEXT_KEY, queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload, withQueuedCommentIdsInWakePayload } from "../../lib/queued-comment-context.js";
import { isRewakeHeldSql, REWAKE_HOLD_KEY } from "../../lib/rewake-hold.js";
import { wakeDispatchOrder } from "../../modules/wake-queue/index.js";
import { notifyDeferredExecutionWork } from "../deferred-execution-notifications.js";
import type { IssueRewakeThrottleDecision } from "../issue-rewake-throttle.js";
import { mergeCoalescedContextSnapshot } from "./run-preparation.js";

const MENTION = "issue_comment_mentioned";
const isMention = (payload: Record<string, unknown> | null | undefined) =>
  (payload?.[DEFERRED_WAKE_CONTEXT_KEY] as { wakeReason?: unknown } | undefined)?.wakeReason === MENTION;

/**
 * Save an agent's comment to an agent that rests after quiet runs. The deferred receipt worker starts the reader once,
 * when the rest ends. Later comments join the same saved wake, in order, so one run reads them all. A mention keeps its
 * own wake: it is owed to the mentioned agent even when the task gets another assignee.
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
  const wakeReason = sql`${agentWakeupRequests.payload}#>>${`{${DEFERRED_WAKE_CONTEXT_KEY},wakeReason}`}`;
  const [held] = await tx.select().from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.agentId, wake.agentId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`, isRewakeHeldSql,
    isMention(payload) ? sql`${wakeReason} = ${MENTION}` : sql`${wakeReason} is distinct from ${MENTION}`,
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
    await tx.insert(agentWakeupRequests).values({ ...request, id, reason: "issue_execution_deferred",
      status: "deferred_issue_execution", payload: saved });
  }
  await notifyDeferredExecutionWork(tx, { companyId: wake.companyId, requestId: id });
}
