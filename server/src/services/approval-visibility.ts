import { sql, type SQL } from "drizzle-orm";
import { approvals, issues } from "@paperclipai/db";
import { executionIssueCondition } from "./issue-visibility.js";
import { approvalReadConditionForIssues, memberIssueReadSqlCondition } from "./authorization.js";

export function firstApprovalIssueId(): SQL<string | null> {
  return sql`(select first_link.issue_id from issue_approvals first_link
    where first_link.company_id = ${approvals.companyId} and first_link.approval_id = ${approvals.id}
    order by first_link.issue_id limit 1)`;
}

/** The first task supplies the candidate, not the scope of the approval.
 * Return the checked ID so a subsequent task read cannot reuse the result
 * for another responsible member. Shared by the feed and the receipt. */
export function readableApprovalResponsibleUserId(): SQL<string | null> {
  const readable = memberIssueReadSqlCondition(sql`candidate.responsible_user_id`);
  return sql`(select candidate.responsible_user_id from ${issues} candidate
    where candidate.company_id = ${approvals.companyId} and candidate.id = ${firstApprovalIssueId()}
      and candidate.responsible_user_id is not null
      and ${approvalReadConditionForIssues(readable)})`;
}

export function approvalExecutionIssueCondition(): SQL {
  return sql`not exists (
    select 1 from issue_approvals linked where linked.company_id = ${approvals.companyId}
      and linked.approval_id = ${approvals.id} and linked.issue_id = ${firstApprovalIssueId()}
      and not exists (select 1 from ${issues} where ${issues.id} = linked.issue_id
        and ${issues.companyId} = ${approvals.companyId} and ${executionIssueCondition()})
  )`;
}
