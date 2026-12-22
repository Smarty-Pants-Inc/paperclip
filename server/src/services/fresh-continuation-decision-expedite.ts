// Fork (ours): a held task whose fresh-continuation check last read
// `question_pending` or `approval_pending` must be checked again as soon as the
// pending decision is closed, instead of waiting for the hourly recheck.
// Scoped to the task and, when the decision came from a run (a question), to
// that same source run, as the exact-recovery expedite is. A person's answer to
// a question that an earlier run of the task asked also expedites the task's
// active hold: that question is what the check waited for. A board question
// with no source run does not expedite another run's check.
import { and, eq, inArray, or, sql, type SQL } from "drizzle-orm";
import { approvals, heartbeatRuns, issueApprovals, issueRecoveryActions, issueThreadInteractions, type Db } from "@paperclipai/db";
import { notifyDeliveryWork, DELIVERY_QUEUES } from "./delivery-work-notifications.js";
import { activeIssueInteractionCondition } from "./issue-question-context.js";

/** The log code of a decision that was saved but whose held check stays on its hourly time. */
export const HELD_CHECK_NOT_EXPEDITED = "held_check_not_expedited";

export type FreshContinuationPendingDecisionReason = "question_pending" | "approval_pending";

export async function expediteFreshContinuationPendingDecisionCheck(tx: Db, input: {
  companyId: string;
  issueId: string;
  reason: FreshContinuationPendingDecisionReason;
  /** The run that raised the question; omitted for an approval, which has no source run. */
  sourceRunId?: string | null;
  /** A person or the board answered, not an agent. */
  answeredByPerson?: boolean;
}, now = new Date()): Promise<boolean> {
  // A question's answer clears the wait of the run that asked it, and, when a
  // person answered, the wait of the task's active hold. Board questions carry
  // no source run and must not expedite any run's check.
  let source: SQL | undefined;
  if (input.reason === "question_pending") {
    const sourceRunId = input.sourceRunId;
    if (!sourceRunId) return false;
    source = or(sql`${issueRecoveryActions.evidence}->>'runId' = ${sourceRunId}`,
      sql`${issueRecoveryActions.evidence}->>'sourceRunId' = ${sourceRunId}`,
      input.answeredByPerson ? and(inArray(issueRecoveryActions.status, ["active", "escalated"]),
        sql`exists (select 1 from ${heartbeatRuns} asked where asked.company_id = ${input.companyId} and asked.id = ${sourceRunId}
          and (asked.issue_id = ${input.issueId} or asked.native_issue_id = ${input.issueId}
            or asked.context_snapshot->>'issueId' = ${input.issueId}))`) : undefined);
  }
  // Another open decision of either kind still holds the task: closing one
  // sibling did not clear the wait the check last read.
  const [openApproval] = await tx.select({ id: approvals.id }).from(issueApprovals).innerJoin(approvals, and(
    eq(approvals.id, issueApprovals.approvalId), eq(approvals.companyId, input.companyId),
  )).where(and(eq(issueApprovals.companyId, input.companyId), eq(issueApprovals.issueId, input.issueId),
    inArray(approvals.status, ["pending", "revision_requested"]))).limit(1);
  if (openApproval) return false;
  const [openQuestion] = await tx.select({ id: issueThreadInteractions.id }).from(issueThreadInteractions).where(and(
    eq(issueThreadInteractions.companyId, input.companyId), eq(issueThreadInteractions.issueId, input.issueId),
    eq(issueThreadInteractions.status, "pending"), activeIssueInteractionCondition())).limit(1);
  if (openQuestion) return false;
  const updated = await tx.update(issueRecoveryActions).set({ evidence: sql`jsonb_set(${issueRecoveryActions.evidence},
    '{freshContinuationCheck,nextCheckAt}', to_jsonb(${now.getTime()}::bigint))` }).where(and(
    eq(issueRecoveryActions.companyId, input.companyId), eq(issueRecoveryActions.sourceIssueId, input.issueId),
    source,
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,kind}' = 'person_owned'`,
    // No decision of either kind is open now, so the one that the check last read is closed too, whichever closed last.
    sql`${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,reason}' in ('question_pending', 'approval_pending')`,
    sql`(${issueRecoveryActions.evidence}#>>'{freshContinuationCheck,nextCheckAt}')::bigint > ${now.getTime()}`))
    .returning({ id: issueRecoveryActions.id });
  if (!updated.length) return false;
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.executionDisposition);
  return true;
}
