import { and, asc, eq, gt, inArray, isNull, ne, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRunEvents, issues, type Db } from "@paperclipai/db";
import { issueService } from "../issues.js";

/**
 * A turn's first report is final, so a wait on another agent's dependency reported early in the turn stays the turn's
 * result even when that dependency finished before the turn ended. This reads the proof that the wait is stale: every
 * dependency edge of the task is resolved now, and at least one of its blockers reached done after the wait was
 * reported. A removed edge or a blocker that was already done proves nothing. It also reads whether a wake for this
 * agent and task is already pending to continue it.
 */
export interface NativeDependencyResolvedWait {
  agentId: string;
  reportedAt: string;
  pendingContinuation: boolean;
}

export async function readNativeDependencyResolvedWait(db: Db, input: {
  companyId: string; issueId: string; runId: string; agentId: string; lockSources?: boolean;
}): Promise<NativeDependencyResolvedWait | null> {
  const [reported] = await db.select({ createdAt: heartbeatRunEvents.createdAt }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.runId),
    eq(heartbeatRunEvents.eventType, "run.result.proposed"),
  )).orderBy(asc(heartbeatRunEvents.createdAt)).limit(1);
  if (!reported) return null;
  const readiness = await issueService(db).getDependencyReadiness(input.issueId, db, { lockSources: input.lockSources });
  if (readiness.blockerIssueIds.length === 0 || readiness.unresolvedBlockerCount > 0) return null;
  const [finished] = await db.select({ id: issues.id }).from(issues).where(and(
    eq(issues.companyId, input.companyId), inArray(issues.id, readiness.blockerIssueIds), eq(issues.status, "done"),
    gt(issues.completedAt, reported.createdAt),
  )).limit(1);
  if (!finished) return null;
  const wakeIssueId = sql<string | null>`coalesce(${agentWakeupRequests.payload} ->> 'issueId',
    ${agentWakeupRequests.payload} -> '_paperclipWakeContext' ->> 'issueId', ${agentWakeupRequests.payload} ->> 'taskId')`;
  const [pending] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, input.companyId), eq(agentWakeupRequests.agentId, input.agentId),
    inArray(agentWakeupRequests.status, ["queued", "claimed", "deferred_issue_execution"]),
    sql`${wakeIssueId} = ${input.issueId}`,
    or(isNull(agentWakeupRequests.runId), ne(agentWakeupRequests.runId, input.runId)),
  )).limit(1);
  return { agentId: input.agentId, reportedAt: reported.createdAt.toISOString(), pendingContinuation: Boolean(pending) };
}
