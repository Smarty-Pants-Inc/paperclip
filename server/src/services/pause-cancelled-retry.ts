import type { Db } from "@paperclipai/db";
import { persistActivity, type ActivityPublication } from "./activity-log.js";
import { insertIssueComment } from "./issue-comment-writes.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";

/** The task notice for a Retry that a pause cancelled. Visibility only: no wake, replay or status change. */
export const PAUSE_CANCELLED_RETRY_NOTICE = "Retry cancelled by the pause; press Retry after Resume.";
/** Paperclip's `issue.tree_hold_wakeup_deferred` means a wake was parked. This one says a wake was cancelled. */
export const TREE_HOLD_WAKEUP_CANCELLED_ACTION = "issue.tree_hold_wakeup_cancelled";

/**
 * A person's Retry was accepted and parked behind a pause, and the pause then cancelled its runless receipt
 * (the pause-start sweep, or the queue drain of the run that was finishing). Paperclip's cancel mechanics stay;
 * this records that the receipt was cancelled, and tells the person in the task thread.
 *
 * Call it in the cancel's own transaction, only for a `task_retry` receipt the cancel just changed. It returns the
 * activity publication for the caller to publish after the commit, or null when the receipt names no task.
 */
export async function recordPauseCancelledRetry(tx: Db, wake: { id: string; companyId: string; agentId: string; payload: unknown },
  context: { rootIssueId?: string | null } = {}): Promise<ActivityPublication | null> {
  const payload = wake.payload && typeof wake.payload === "object" ? wake.payload as Record<string, unknown> : {};
  const issueId = payload.issueId;
  if (typeof issueId !== "string" || !issueId) return null;
  await insertIssueComment(tx, { companyId: wake.companyId, issueId, authorType: "system", body: PAUSE_CANCELLED_RETRY_NOTICE,
    presentation: systemNoticePresentation({ tone: "warning", title: "Retry cancelled by the pause" }) });
  const { publication } = await persistActivity(tx, { companyId: wake.companyId, actorType: "system", actorId: "issue-tree-control",
    action: TREE_HOLD_WAKEUP_CANCELLED_ACTION, entityType: "agent_wakeup_request", entityId: wake.id, agentId: wake.agentId,
    details: { issueId, rootIssueId: context.rootIssueId ?? issueId, previousReason: "task_retry" } });
  return publication;
}
