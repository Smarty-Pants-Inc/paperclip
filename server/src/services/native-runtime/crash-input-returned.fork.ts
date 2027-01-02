// Fork: whether a run that fell before its turn gave its messages back. Then it is no proof of delivery that it names them.
import { and, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";
import { issueComments, issueRecoveryActions, type Db } from "@paperclipai/db";

const savedAgain = sql`jsonb_typeof(${issueRecoveryActions.evidence}#>'{freshContinuation,commentAgain}') = 'array'`;

/** For a query on `heartbeat_runs` under that name. A start after a crash has the mark in its result (crash-start-returned.fork.ts). A comment on a
 * task in review is on the recovery record of its fallen run instead (comment-after-crash.fork.ts), and that run stays as it ended. */
export const crashInputReturnedSql = (issueId: string): SQL<boolean> => sql<boolean>`(coalesce(heartbeat_runs.result_json->'crashInputReturned' = 'true'::jsonb, false)
  or exists (select 1 from issue_recovery_actions gave_back where gave_back.company_id = heartbeat_runs.company_id and gave_back.source_issue_id = ${issueId}::uuid
    and gave_back.evidence->>'runId' = heartbeat_runs.id::text and jsonb_typeof(gave_back.evidence#>'{freshContinuation,commentAgain}') = 'array'))`;

/** Which of these agents' comments went with a person's request after a crash, at the limit an hour (comment-after-crash.fork.ts). They are owed
 * as that person's own are, so that nothing which sends the request on leaves them out. */
export async function commentsAlongIds(db: Pick<Db, "select">, input: { companyId: string; issueId: string; agentId: string; commentIds: string[] }): Promise<string[]> {
  return (await db.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, input.companyId), eq(issueComments.issueId, input.issueId),
    inArray(issueComments.id, input.commentIds), eq(issueComments.authorType, "agent"), isNull(issueComments.deletedAt), sql`nullif(trim(${issueComments.body}), '') is not null`,
    sql`exists (select 1 from issue_recovery_actions gave_back where gave_back.company_id = ${issueComments.companyId} and gave_back.source_issue_id = ${issueComments.issueId}
      and gave_back.return_owner_agent_id = ${input.agentId}::uuid and gave_back.evidence#>'{freshContinuation,commentAlong}' ? ${issueComments.id}::text)`))).map(row => row.id);
}

export async function crashInputReturned(db: Pick<Db, "select">, run: { id: string; companyId: string; resultJson: Record<string, unknown> | null }, issueId: string): Promise<boolean> {
  if (run.resultJson?.crashInputReturned === true) return true;
  return (await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, run.companyId),
    eq(issueRecoveryActions.sourceIssueId, issueId), sql`${issueRecoveryActions.evidence}->>'runId' = ${run.id}`, savedAgain)).limit(1)).length > 0;
}
