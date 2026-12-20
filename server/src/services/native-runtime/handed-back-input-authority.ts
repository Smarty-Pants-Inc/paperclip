import { and, desc, eq, gte, inArray, sql } from "drizzle-orm";
import { activityLog, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { recordedUserStop, userStopBoundaryAt } from "../run-cancellation.js";
import { personStopOutcome } from "../person-stop-result.js";
import { boundRunIssueIdSql } from "../run-task-binding.js";

/** The payload mark of input a run handed back unsent (refused-waiter-handback.ts): saved input, not a new person's act. */
export const HANDED_BACK_INPUT_KEY = "handedBackInput";

const record = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

export function isHandedBackInputPayload(payload: unknown): boolean {
  const mark = record(record(payload)[HANDED_BACK_INPUT_KEY]);
  return typeof mark.sourceRunId === "string" && typeof mark.requestedAt === "string";
}

/**
 * Whether the task's current authority still admits a new run for handed-back input, read under the task lock.
 * Returns the refusal, or null to admit. A refusal keeps the receipt saved (deferred): it is neither promoted nor
 * cancelled, and the saved-receipt worker asks again when the task changes (every reconstruction pass).
 *
 * This is the local stand-in for the shared current-board-authority check, with the same semantics: swap the body for
 * that function once it lands. Refused while either holds:
 *  (a) a person's Stop on a run of this task by this agent came at or after the input's request, in either order of
 *      the Stop's run and the input;
 *  (b) the board's current decision does not admit the agent's next turn: the task is done or cancelled, belongs to
 *      another assignee, or is blocked by a block newer than the input (a block the input was written into is the
 *      task the person wrote to, and stays admitted).
 * The caller keeps the existing holds (recovery actions, pause holds), which refuse before this is asked.
 */
export async function handedBackInputRefusal(tx: Db, input: {
  companyId: string; issueId: string; agentId: string; payload: unknown;
}): Promise<string | null> {
  const requestedAt = new Date(String(record(record(input.payload)[HANDED_BACK_INPUT_KEY]).requestedAt));
  if (!Number.isFinite(requestedAt.getTime())) return "handed_back_input_unreadable";
  const [issue] = await tx.select({ status: issues.status, assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId })
    .from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId)));
  if (!issue || ["done", "cancelled"].includes(issue.status)) return "task_closed";
  if (issue.assigneeAgentId !== input.agentId || issue.assigneeUserId) return "task_reassigned";
  // (a) A person's Stop since the input's request.
  const stopped = await tx.select({ status: heartbeatRuns.status, finishedAt: heartbeatRuns.finishedAt, resultJson: heartbeatRuns.resultJson })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId),
      eq(boundRunIssueIdSql(), input.issueId), inArray(heartbeatRuns.status, ["cancelled", "failed", "succeeded", "timed_out"]),
      gte(heartbeatRuns.finishedAt, requestedAt), sql`${heartbeatRuns.resultJson} ?| array['cancellation', 'personStop']`));
  for (const run of stopped) {
    const boundary = recordedUserStop(run) ? userStopBoundaryAt(run) : null;
    if (boundary && requestedAt <= boundary) return "person_stopped";
    if (!personStopOutcome(run.resultJson)) continue;
    const pressed = Date.parse(String(record(record(run.resultJson).personStop).requestedAt ?? ""));
    if (!Number.isFinite(pressed) || pressed >= requestedAt.getTime()) return "person_stopped";
  }
  // (b) The current block, when the task is blocked: admitted only if it is older than the input.
  if (issue.status === "blocked") {
    const [block] = await tx.select({ createdAt: activityLog.createdAt }).from(activityLog).where(and(
      eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, input.issueId),
      inArray(activityLog.action, ["issue.created", "issue.updated"]),
      // The block entries interruption-block-release.ts's blockedStatusDetailsSql reads.
      sql`(${activityLog.details}->>'status' = 'blocked' or ${activityLog.details}->>'toStatus' = 'blocked'
        or ${activityLog.details}->'changes'->'status'->>'to' = 'blocked')`,
    )).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
    if (!block || block.createdAt >= requestedAt) return "task_blocked_after_input";
  }
  return null;
}
