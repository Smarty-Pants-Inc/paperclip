import { and, eq, sql } from "drizzle-orm";
import { activityLog, type Db } from "@paperclipai/db";

/**
 * The activity log keeps the first 120 characters of each message. What a person deletes is gone for good, so those
 * characters go too: of one message, or of every message of a deleted task. The log's rows themselves stay.
 */
export async function forgetDeletedText(db: Pick<Db, "update">, deleted: { companyId: string; issueId: string; commentId?: string }) {
  await db.update(activityLog).set({ details: sql`${activityLog.details} - 'bodySnippet'` }).where(and(
    eq(activityLog.companyId, deleted.companyId),
    eq(activityLog.entityType, "issue"),
    eq(activityLog.entityId, deleted.issueId),
    sql`${activityLog.details} -> 'bodySnippet' IS NOT NULL`,
    deleted.commentId ? sql`${activityLog.details} ->> 'commentId' = ${deleted.commentId}` : undefined,
  ));
}
