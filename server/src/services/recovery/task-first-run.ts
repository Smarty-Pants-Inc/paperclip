import { and, eq, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, type Db } from "@paperclipai/db";

/**
 * Fork: whether a task has a run, whatever became of it, or a queued wake that will start one. A sweep may start a task's
 * first run only while this is false. The queue decides by it under the issue lock. The assigned-work sweep asks it after a
 * refused wake, to tell "somebody else started the task" from "the task could not start".
 */
export async function taskHasRunOrQueuedWake(db: Db, scope: { companyId: string; issueId: string }): Promise<boolean> {
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, scope.companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${scope.issueId}`,
  )).limit(1);
  if (run) return true;
  const [wake] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, scope.companyId), sql`${agentWakeupRequests.status} = 'queued'`,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
  )).limit(1);
  return Boolean(wake);
}
