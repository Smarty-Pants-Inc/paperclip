// Fork: what waits for its own turn while the server starts a task again after a crash (crash-start-owed.fork.ts).
import { and, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, type Db } from "@paperclipai/db";
import { isUuidLike } from "@paperclipai/shared";
import { CRASH_START_WAIT, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";

export const CRASH_START_OWED_TEXT = "Your message is waiting until the last turn is saved. This can take up to 20 minutes. Your agent answers after that. You don't need to do anything.";

/** What still waits for its own turn, or went back to the composer instead. The comment can still be on the task
 * until the browser takes it back. Neither the next turn's objective nor the history of a new session should carry it. */
export async function messagesLeftWaiting(db: Pick<Db, "select">, input: { companyId: string; issueId: string; agentId: string; runId?: string }): Promise<Set<string>> {
  const wakes = await db.select({ runId: agentWakeupRequests.runId, payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId), eq(agentWakeupRequests.requestedByActorType, "user"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`,
    or(and(isNull(agentWakeupRequests.runId), eq(agentWakeupRequests.status, "deferred_issue_execution")),
      input.runId ? eq(agentWakeupRequests.runId, input.runId) : undefined)));
  const left = new Set(wakes.flatMap(wake => wake.runId ? [] : queuedCommentIdsFromWakePayload(wake.payload)).filter(id => isUuidLike(id)));
  // Only the stopped start that gave this run its input, not every Stop in the task's history.
  const starts = wakes.filter(wake => wake.runId).map(wake => wake.payload?.crashStartReturned)
    .filter((id): id is string => typeof id === "string" && isUuidLike(id));
  if (starts.length) {
    const stops = await db.select({ returned: sql<unknown>`${heartbeatRuns.resultJson}#>'{personStop,returned}'` }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId),
      inArray(heartbeatRuns.id, starts)));
    for (const { returned } of stops) if (Array.isArray(returned)) {
      for (const id of returned) if (typeof id === "string" && isUuidLike(id)) left.add(id);
    }
  }
  return left;
}

/** What the page says over the task while somebody waits for that start: the same as beside the message. The hold's own words ask the person to
 * press Retry or write again, which they have just done. */
export async function withCrashStartWait<Blocker extends { nextAction?: string | null }>(db: Pick<Db, "select">, issue: { id: string; companyId: string },
  presentation: { state: string } | null, blocker: Blocker | null): Promise<Blocker | null> {
  if (!blocker || presentation?.state !== "working") return blocker;
  const waiting = await db.select({ reason: agentWakeupRequests.reason }).from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, issue.companyId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issue.id}`,
    sql`${agentWakeupRequests.payload}#>>'{executionWait,reason}' = ${CRASH_START_WAIT}`));
  if (!waiting.length) return blocker;
  return { ...blocker, nextAction: waiting.every(wake => wake.reason === "task_retry") ? CRASH_START_OWED_TEXT.replace("Your message", "Your retry") : CRASH_START_OWED_TEXT };
}
