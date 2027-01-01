import { and, eq, isNotNull, sql, type SQL } from "drizzle-orm";
import { activityLog, type Db } from "@paperclipai/db";

/**
 * The activity log repeats what people write: the start of each message, a file's name, and a task's title and description
 * each time they change. What a person deletes is gone for good, so its words go from there too. Of a deleted task only its
 * number is left. The rows themselves stay: what happened, when, and by whom.
 */
export async function forgetDeletedText(
  db: Pick<Db, "update">,
  deleted: { companyId: string; issueId: string } & ({ commentId?: string } | { attachmentId: string }),
) {
  const { details } = activityLog;
  const change = (left: SQL, where: SQL) => db.update(activityLog).set({ details: left }).where(and(
    eq(activityLog.companyId, deleted.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, deleted.issueId),
    isNotNull(details), where,
  ));
  if ("attachmentId" in deleted) return change(sql`${details} - 'originalFilename'`, sql`${details} ->> 'attachmentId' = ${deleted.attachmentId}`);
  if (deleted.commentId) return change(sql`${details} - 'bodySnippet'`, sql`${details} ->> 'commentId' = ${deleted.commentId}`);
  return change(sql`jsonb_strip_nulls(jsonb_build_object('identifier', ${details} -> 'identifier'))`, sql`true`);
}
