import { and, eq, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, type Db } from "@paperclipai/db";

/** Saved with a person's Done, in the same transaction (issues.ts `update`), when something still waits to start on the task. */
export const PERSON_DONE_ACTION = "issue.done_by_person";

/** What the mark says: the version of the task that the person closed, and what waited at that moment. Null when nothing did. */
export async function personDoneMark(tx: Pick<Db, "select">, task: { id: string; companyId: string; statusVersion: number }) {
  const waiting = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, task.companyId), eq(agentWakeupRequests.status, "deferred_issue_execution"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`));
  return waiting.length ? { statusVersion: task.statusVersion, waitingRequestIds: waiting.map(wake => wake.id) } : null;
}

/**
 * A person closed the task while this request waited, and the task has not been opened since: each change of the status has a new version.
 * So her Done is the later word, whoever had closed the task before and whatever the servers' clocks say. The caller holds the task's lock.
 */
export async function personClosedWhileWaiting(tx: Pick<Db, "select">, input: { companyId: string; issueId: string; wakeId: string }): Promise<boolean> {
  const [mark] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, input.companyId),
    eq(activityLog.entityType, "issue"), eq(activityLog.entityId, input.issueId), eq(activityLog.action, PERSON_DONE_ACTION),
    sql`${activityLog.details}->'waitingRequestIds' ? ${input.wakeId}`,
    sql`${activityLog.details}->'statusVersion' = (select to_jsonb(task.status_version) from issues task
      where task.company_id = ${input.companyId} and task.id = ${input.issueId} and task.status = 'done')`)).limit(1);
  return Boolean(mark);
}
