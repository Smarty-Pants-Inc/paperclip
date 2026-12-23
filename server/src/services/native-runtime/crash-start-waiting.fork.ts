// Fork: what waits for its own turn while the server starts a task again after a crash (crash-start-owed.fork.ts).
import { and, eq, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromWakePayload } from "../../lib/queued-comment-context.js";

/** The messages that start leaves saved until a turn takes them (heartbeat/queue.ts, `leavesWaitingMessages`). */
export async function messagesLeftWaiting(db: Pick<Db, "select">, input: { companyId: string; issueId: string; agentId: string }): Promise<Set<string>> {
  const waiting = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId), isNull(agentWakeupRequests.runId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), eq(agentWakeupRequests.requestedByActorType, "user"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${input.issueId}`));
  return new Set(waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload)));
}
