import { and, eq, sql } from "drizzle-orm";
import { statusDecisions, type Db, type nativeRunFinalizations } from "@paperclipai/db";

/**
 * Fork: whether this run ended with an accepted result and only its task's status could not be settled. Such a run has its answer, its files
 * and its save; `status-decision-committer.ts` records it as `retryable_failure`, with the decision that says why. A record that another
 * failure wrote doesn't count, nor one whose files were not finished.
 */
export async function onlyStatusUnsettled(db: Db, owner: typeof nativeRunFinalizations.$inferSelect): Promise<boolean> {
  if (owner.phase !== "retryable_failure" || !owner.resultId || !owner.assessmentId || !owner.decisionId || !owner.failureCode
    || owner.failureCode === "workspace_finalization_failed") return false;
  const [decision] = await db.select({ id: statusDecisions.id }).from(statusDecisions).where(and(
    eq(statusDecisions.id, owner.decisionId), eq(statusDecisions.companyId, owner.companyId), eq(statusDecisions.issueId, owner.issueId),
    eq(statusDecisions.assessmentId, owner.assessmentId), eq(statusDecisions.applicationState, "applied"),
    sql`${statusDecisions.decisionJson}->'effects' @> ${JSON.stringify([{ kind: "record_finalization_error", cause: owner.failureCode }])}::jsonb`)).limit(1);
  return decision !== undefined;
}
