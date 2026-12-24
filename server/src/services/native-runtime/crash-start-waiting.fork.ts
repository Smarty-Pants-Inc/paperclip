// Fork: what waits for its own turn while the server starts a task again after a crash (crash-start-owed.fork.ts).
import { and, eq, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, type Db } from "@paperclipai/db";
import { CRASH_START_WAIT, queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";

export const CRASH_START_OWED_TEXT = "Your message is waiting until the last turn is saved. This can take up to 20 minutes. Your agent answers after that. You don't need to do anything.";

/** The messages that start leaves saved until a turn takes them (heartbeat/queue.ts, `leavesWaitingMessages`). */
export async function messagesLeftWaiting(db: Pick<Db, "select">, input: { companyId: string; issueId: string; agentId: string }): Promise<Set<string>> {
  const waiting = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId), isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), eq(agentWakeupRequests.requestedByActorType, "user"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`));
  return new Set(waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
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
