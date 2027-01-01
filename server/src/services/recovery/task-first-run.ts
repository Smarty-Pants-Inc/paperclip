import { and, desc, eq, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, type Db } from "@paperclipai/db";

/** Fork: how long both sweeps leave a changed task that its assignee has yet to run to its assigner's own wake. On a
 * busy server the slowest of 294 ordinary assignment wakes took 2.4 s. */
export const ASSIGNER_WAKE_GRACE_MS = 15_000;
const REMEMBERED_WAITS = 10_000;
const waits = new WeakMap<object, Map<string, number>>();

/**
 * Fork: until when (epoch ms) both sweeps leave a task that its assignee has yet to run to its assigner's own wake.
 * Nothing saved with an assignment says when it was made, so the wait counts from the task's last change. It counts once
 * for each assignment and status (`statusVersion`): later edits, of the title for example, don't start it again, or a task
 * whose wake was lost could wait for good. Each server remembers this for itself; a restart costs one more wait.
 */
export function assignerWakeDueBy(db: Db, issue: { id: string; statusVersion: number; updatedAt: Date }): number {
  const known = waits.get(db) ?? new Map<string, number>();
  waits.set(db, known);
  const key = `${issue.id}:${issue.statusVersion}`;
  const remembered = known.get(key);
  if (remembered !== undefined) return remembered;
  const dueBy = issue.updatedAt.getTime() + ASSIGNER_WAKE_GRACE_MS;
  if (dueBy > Date.now()) {
    if (known.size >= REMEMBERED_WAITS) known.delete(known.keys().next().value!);
    known.set(key, dueBy);
  }
  return dueBy;
}

/**
 * Fork: whether somebody started the task since a sweep looked: its newest run is another one than `newestRunId` (null: it
 * had none), or a wake is queued. The queue asks this under the issue lock.
 */
export async function taskStartedSince(db: Db, scope: { companyId: string; issueId: string; newestRunId: string | null }): Promise<boolean> {
  const [run] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, scope.companyId), sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${scope.issueId}`,
  )).orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if ((run?.id ?? null) !== scope.newestRunId) return true;
  const [wake] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, scope.companyId), sql`${agentWakeupRequests.status} = 'queued'`,
    sql`${agentWakeupRequests.payload}->>'issueId' = ${scope.issueId}`,
  )).limit(1);
  return Boolean(wake);
}
