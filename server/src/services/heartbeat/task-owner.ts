// Fork: only a durable restart decision may displace normal message attribution.
import { and, asc, eq, sql } from "drizzle-orm";
import { agentWakeupRequests, companies, companyMemberships, heartbeatRuns, issueRecoveryActions, issues, type Db } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { isUuidLike } from "@paperclipai/shared";
import { FRESH_CONTINUATION_SCHEMA } from "../recovery/continuation-ledger.js";
import { RESTART_CLASS_FAILURE_CODES } from "../continuation-cause.js";

/** The task's owner by the same rule as resolveResponsibleUserIdForRunSeed:
 * the task's responsible user, else its parent task's, else the company's default/owner/first active user. */
export async function resolveTaskOwnerUserId(db: Pick<Db, "select">, companyId: string, issueId: string): Promise<string | null> {
  const [issue] = await db.select({ responsibleUserId: issues.responsibleUserId, parentId: issues.parentId })
    .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))).limit(1);
  if (!issue) return null;
  if (issue.responsibleUserId) return issue.responsibleUserId;
  if (issue.parentId) {
    const [parent] = await db.select({ responsibleUserId: issues.responsibleUserId })
      .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issue.parentId))).limit(1);
    if (parent?.responsibleUserId) return parent.responsibleUserId;
  }
  return companyResponsibleUser(db, companyId);
}

export async function companyResponsibleUser(db: Pick<Db, "select">, companyId: string) {
  const [company] = await db.select({ defaultResponsibleUserId: companies.defaultResponsibleUserId })
    .from(companies).where(eq(companies.id, companyId)).limit(1);
  if (company?.defaultResponsibleUserId) return company.defaultResponsibleUserId;
  const [owner] = await db.select({ userId: companyMemberships.principalId }).from(companyMemberships).where(and(
    eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
    eq(companyMemberships.status, "active"), eq(companyMemberships.membershipRole, "owner"),
  )).orderBy(asc(companyMemberships.createdAt), asc(companyMemberships.id)).limit(1);
  if (owner?.userId) return owner.userId;
  const [first] = await db.select({ userId: companyMemberships.principalId }).from(companyMemberships).where(and(
    eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
    eq(companyMemberships.status, "active"),
  )).orderBy(asc(companyMemberships.createdAt), asc(companyMemberships.id)).limit(1);
  return first?.userId ?? null;
}

/** The marker locates a candidate, not an actor. At dispatch the exact receipt must belong to the run. */
export async function restartContinuationOwner(db: Pick<Db, "select">, companyId: string, issueId: string,
  context: Record<string, unknown>, run?: { id: string; agentId: string; wakeupRequestId: string | null }) {
  const source = context.previousRunId;
  if (typeof source !== "string" || !isUuidLike(source)) return null;
  if (context.source !== "execution.reconciled" || context.retryOfRunId !== source) return null;
  // Recorded recovery has no authority over a message. Isolation can turn a
  // parked request into a recorded retry, or admission can add input later.
  if (queuedCommentIdsFromRunContext(context).length || context.wakeCommentId || context.commentId) return null;
  const receiptId = context.recoveryActionId;
  if (typeof receiptId !== "string" || !isUuidLike(receiptId)) return null;
  const [decision] = await db.select({ code: heartbeatRuns.errorCode }).from(issueRecoveryActions)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, source),
      eq(heartbeatRuns.agentId, issueRecoveryActions.returnOwnerAgentId), eq(heartbeatRuns.runtimeMode, "native"),
      eq(heartbeatRuns.nativeIssueId, issueId)))
    .where(and(eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "restored"),
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,delivery}' = 'recorded'`,
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,schema}' = ${FRESH_CONTINUATION_SCHEMA}`,
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}' = ${source}`,
      run && eq(heartbeatRuns.agentId, run.agentId),
      eq(issueRecoveryActions.id, receiptId),
      sql`${issueRecoveryActions.evidence}#>'{freshContinuation,restartWithoutSavedInput}' = 'true'::jsonb`,
      run && sql`exists (select 1 from ${agentWakeupRequests} w where w.company_id = ${companyId} and w.agent_id = ${run.agentId}
        and w.run_id = ${run.id} and w.payload->>'issueId' = ${issueId} and w.id = ${run.wakeupRequestId}
        and w.requested_by_actor_type = 'system' and w.requested_by_actor_id = 'execution-recovery'
        and w.idempotency_key = ${`execution-reconciliation:${receiptId}`})`)).limit(1);
  if (!decision || !RESTART_CLASS_FAILURE_CODES.some(code => code === decision.code)) return null;
  return resolveTaskOwnerUserId(db, companyId, issueId);
}
