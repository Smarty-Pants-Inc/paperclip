import { and, eq, inArray, isNull, sql } from "drizzle-orm";
import { chatConversations, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";

/** Fork: a start fell before its claim, because the agent's computer gave no answer about the last turn. No Runner ran and nothing was
 * touched, so the start's own record says so, and the ordinary recovery goes on in the saved conversation instead of a new one. Only
 * for the first fall in a row, and only where that recovery will go on by itself: a task in review, one that waits for a person, and a
 * second fall are left unmarked, and get their answer in a new conversation. */
export async function keepUntouchedConversation(db: Db, { companyId, runId, issueId }: { companyId: string; runId: string; issueId: string }): Promise<void> {
  const [start] = await db.select({ run: heartbeatRuns, issue: issues }).from(heartbeatRuns)
    .innerJoin(issues, and(eq(issues.companyId, companyId), eq(issues.id, issueId)))
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId), inArray(issues.status, ["todo", "in_progress"]),
      sql`${heartbeatRuns.contextSnapshot}->'preTurnRetrySession' is null`,
      sql`not exists (select 1 from ${chatConversations} where company_id = ${companyId} and issue_id = ${issueId})`));
  const { personOwnedTaskWait } = await import("../fresh-continuation-fallback.js");
  // A declined keep must survive settlement too. Otherwise the absence of a
  // claim looks just like a fall that never tried to read the conversation.
  const untouched = start && !await personOwnedTaskWait(db, { companyId, ...start })
    ? { beforeFirstTurn: true, providerEventsExist: false, savedConversationUntouched: true, replacementDenied: "saved_conversation_untouched" }
    : { savedConversationUntouched: false };
  await db.update(nativeRunFinalizations).set({
    failureDetail: sql`coalesce(${nativeRunFinalizations.failureDetail}, '{}'::jsonb) || ${JSON.stringify(untouched)}::jsonb`,
  }).where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId),
    eq(nativeRunFinalizations.attempt, 0), eq(nativeRunFinalizations.controllerGeneration, 0), isNull(nativeRunFinalizations.leaseOwner)));
}
