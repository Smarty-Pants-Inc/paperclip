import { isTransientLockContention, retryTransientLockContention } from "./transient-lock-contention.js";
import { and, eq, sql } from "drizzle-orm";
import { activityLog, issueComments, issues, type Db } from "@paperclipai/db";
import type { IssueRelatedWorkSummary } from "@paperclipai/shared";
import { notFound } from "../errors.js";
import { boundedErrorFields } from "../lib/bounded-log.js";
import { logger } from "../middleware/logger.js";
import { logActivity, publishActivity, type ActivityPublication, type LogActivityInput } from "./activity-log.js";
import type { issueReferenceService } from "./issue-references.js";

type CommentReferences = Pick<ReturnType<typeof issueReferenceService>,
  "syncComment" | "listIssueReferenceSummary" | "diffIssueReferenceSummary">;
const LATE_RECEIPT_ATTEMPTS = 8;
type ReferenceDiff = ReturnType<CommentReferences["diffIssueReferenceSummary"]>;

export async function completeIssueCommentReceipt(db: Db, references: CommentReferences, input: {
  companyId: string;
  issueId: string;
  commentId: string;
  referenceSummaryBefore?: IssueRelatedWorkSummary;
  activity: (diff: ReferenceDiff) => LogActivityInput;
}) {
  const publications: ActivityPublication[] = [];
  const save = () => db.transaction(async tx => {
    publications.length = 0;
    const connection = tx as unknown as Db;
    // Match task deletion and comment mutation: lock the task before its
    // comment. NO KEY UPDATE still permits references from other tasks.
    const [issue] = await tx.select({ id: issues.id }).from(issues).where(and(
      eq(issues.id, input.issueId), eq(issues.companyId, input.companyId),
    )).for("no key update");
    if (!issue) throw notFound("Issue not found");
    const [comment] = await tx.select({ id: issueComments.id, deletedAt: issueComments.deletedAt }).from(issueComments).where(and(
      eq(issueComments.id, input.commentId), eq(issueComments.companyId, input.companyId),
      eq(issueComments.issueId, input.issueId),
    )).for("update");
    if (!comment || comment.deletedAt) throw notFound("Issue comment not found");
    const before = input.referenceSummaryBefore ?? await references.listIssueReferenceSummary(input.issueId, connection);
    await references.syncComment(input.commentId, connection);
    const after = await references.listIssueReferenceSummary(input.issueId, connection);
    const diff = references.diffIssueReferenceSummary(before, after);
    const [existing] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(
      eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "issue"),
      eq(activityLog.entityId, input.issueId), eq(activityLog.action, "issue.comment_added"),
      sql`${activityLog.details}->>'commentId' = ${input.commentId}`,
    ));
    if (!existing) {
      const activity = input.activity(diff);
      await logActivity(connection, {
        ...activity, companyId: input.companyId, action: "issue.comment_added",
        entityType: "issue", entityId: input.issueId,
        details: { ...activity.details, commentId: input.commentId },
      }, publications);
    }
  });
  const publish = () => { for (const publication of publications) publishActivity(publication); };
  // Fork: the comment is saved by now. A deadlock or a busy task here must not tell the person that it isn't.
  try {
    await retryTransientLockContention(save);
  } catch (error) {
    if (!isTransientLockContention(error)) throw error;
    // The task stays busy for longer. The answer doesn't wait for it any more: its entry in the task's history follows.
    void retryTransientLockContention(save, LATE_RECEIPT_ATTEMPTS, { backoffMs: attempt => 2_000 * attempt }).then(publish, late =>
      logger.warn({ ...boundedErrorFields(late), issueId: input.issueId, commentId: input.commentId }, "a saved comment has no entry in the task's history"));
    return;
  }
  publish();
}
