import { and, eq, inArray, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { canonicalExecutionUuid } from "./execution-identity.js";
import { queuedCommentIdsFromWakePayload } from "./issue-queued-comment-queue.js";
import { refusedWakeCommentId, PROVIDER_INPUT_ID_HOLDS_VALUE } from "./provider-input-redaction.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

// Discard removes the comment row. Only the person's receipt, committed with that
// edit to the parked queue, explains why an origin of this failed run is absent.
export async function discardedRefusedInputs(db: Db, companyId: string, runIds: string[]) {
  if (!runIds.length) return [];
  const commentId = sql<string>`${activityLog.details}->>'commentId'`;
  return db.select({ runId: heartbeatRuns.id, issueId: activityLog.entityId, agentId: heartbeatRuns.agentId, commentId })
    .from(heartbeatRuns).innerJoin(activityLog, and(
      eq(activityLog.companyId, companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, boundRunIssueIdSql()),
      eq(activityLog.action, "issue.queued_comment_discarded"), eq(activityLog.actorType, "user"),
      sql`${heartbeatRuns.contextSnapshot}->'wakeCommentIds' ? (${commentId})`,
    )).innerJoin(agentWakeupRequests, and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, heartbeatRuns.agentId),
      eq(agentWakeupRequests.id, canonicalExecutionUuid(sql`${activityLog.details}->>'queueId'`)),
      eq(agentWakeupRequests.requestedByActorId, activityLog.actorId),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${activityLog.entityId}`,
      sql`${agentWakeupRequests.payload}->'preDispatchInputOnly' = 'true'::jsonb`,
      sql`${agentWakeupRequests.idempotencyKey} = 'continuous-unanswered:' || (${agentWakeupRequests.payload}->>'preDispatchSourceRunId')`,
      // A later failed opening can take an older receipt without owning it.
      sql`(${agentWakeupRequests.payload}->>'preDispatchSourceRunId' = ${heartbeatRuns.id}::text or (
        ${heartbeatRuns.contextSnapshot}#>>'{parkedInputTaken,runId}' = ${heartbeatRuns.id}::text and
        ${heartbeatRuns.contextSnapshot}#>'{parkedInputTaken,commentIds}' ? (${commentId})))`,
    )).where(and(eq(heartbeatRuns.companyId, companyId), inArray(heartbeatRuns.id, runIds),
      eq(heartbeatRuns.status, "failed"), eq(heartbeatRuns.errorCode, "setup_failed"),
      sql`${heartbeatRuns.resultJson}#>>'{providerInputRefusal,code}' = ${PROVIDER_INPUT_ID_HOLDS_VALUE}`,
      sql`${heartbeatRuns.resultJson}#>>'{providerInputRefusal,commentId}' is not null`,
      sql`${heartbeatRuns.resultJson}#>'{executionRecovery,providerWorkStarted}' = 'false'::jsonb`));
}

// This only removes the presentation veto. Dispatch still checks the real
// opening again, including values registered while preparing its environment.
export async function clearedCommentRefusals(db: Db, companyId: string,
  runs: readonly { id: string; errorCode: string | null; resultJson: unknown }[]) {
  const cleared = new Set<string>();
  const sources = new Map(runs.flatMap(run => {
    const id = refusedWakeCommentId(run);
    return id ? [[run.id, id] as const] : [];
  }));
  const discarded = (await discardedRefusedInputs(db, companyId, [...sources.keys()]))
    .filter(row => sources.get(row.runId) === row.commentId);
  if (!discarded.length) return cleared;
  const { pendingParkedInputCondition } = await import("./native-runtime/native-predispatch-input.js");
  const { buildPaperclipWakePayload } = await import("./heartbeat/run-preparation.js");
  for (const { runId, issueId, agentId, commentId } of discarded) {
    const [issue] = await db.select({ id: issues.id, conversationAgentId: issues.conversationAgentId,
      conversationSessionGeneration: issues.conversationSessionGeneration }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.id, issueId), eq(issues.assigneeAgentId, agentId)));
    if (!issue) continue;
    const parked = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
      .where(pendingParkedInputCondition(issue, { companyId, agentId }));
    const ids = [...new Set(parked.flatMap(row => queuedCommentIdsFromWakePayload(row.payload)))];
    if (ids.includes(commentId)) continue;
    // Only after a verified Discard, check the surviving input through the
    // wake builder. Editing the text alone does not replace unsafe metadata.
    try {
      const wake = await buildPaperclipWakePayload({ db, companyId, agentId, contextSnapshot: { issueId, wakeReason: "task_retry",
        wakeCommentIds: ids, carriedQuestionCommentIds: ids, executionContinuation: { companyId, issueId } } });
      if (wake?.issue && !wake.commentWindow.missingCount) cleared.add(runId);
    } catch {
      // An unreadable registry or another rejected field is not proof of repair.
    }
  }
  return cleared;
}
