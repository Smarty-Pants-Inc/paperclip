import { and, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { issueComments, type heartbeatRuns, type issues, type nativeRunFinalizations, type Db, agentWakeupRequests } from "@paperclipai/db";
import { queuedCommentIdsFromRunContext } from "../../lib/queued-comment-context.js";
import { allowsIssueInteractionWake, deriveCommentId, extractWakeCommentIds } from "../../modules/run-dispatch/index.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS, isVerifiedIssueTreeControlInteractionWake } from "../issue-tree-control.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";
import { carriedOwnerWait } from "./native-blocker-stall-resume.fork.js";
import { isVerifiedDependencyInteractionResponse, queuedInteractionId } from "../queued-interaction-response.js";
import { NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES } from "./native-session-resumption-statuses.js";

type Run = typeof heartbeatRuns.$inferSelect;
type Owner = typeof nativeRunFinalizations.$inferSelect;
type Task = Pick<typeof issues.$inferSelect, "id" | "companyId" | "checkoutRunId" | "assigneeAgentId" | "status">;

/** A comment, and a person's answer to the agent's card, start their run on a task that waits for another one too, for an
 * answer without a checkout. The run says so. The answer's wake names its card and no comment. */
export function answersPersonOnBlockedTask(run: Run): boolean {
  return run.contextSnapshot?.dependencyBlockedInteraction === true
    && (allowsIssueInteractionWake(run.contextSnapshot, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS)
      || queuedInteractionId(run.contextSnapshot) !== null);
}

/** Under the claim's task, coordinator and run locks. Such a run stays let in while it waits for the session that another
 * server holds: the task was blocked when it was let in, and that is no reason to refuse it later. Only before its first
 * turn, only for the assignee, and only when the comment or the answered card that started it still stands on this task.
 * After a failed preparation a comment's run stays let in, also when the comment was taken back meanwhile: every later comment
 * waits behind it. An answered card is asked again; if it is refused, the bound of the wait it carries ends the run.
 * A task can wait for another one without saying "blocked". There a claim may have been given because nothing was open
 * then, so the comment is read again until the run was let in once, and one that was taken back before that no longer counts. */
export async function readBlockedTaskInput(tx: Db, task: Task, run: Run, owner: Owner): Promise<boolean> {
  const open = (NATIVE_SESSION_RESUMPTION_ISSUE_STATUSES as readonly string[]).includes(task.status);
  if ((!open && task.status !== "blocked") || task.checkoutRunId || task.assigneeAgentId !== run.agentId || run.status !== "running"
    || run.contextSnapshot?.issueId !== task.id || !answersPersonOnBlockedTask(run)
    || owner.attempt !== 0 || owner.failureDetail?.providerEventsExist !== false
    || (owner.failureCode !== NATIVE_RETAINED_OWNER_WAIT && !carriedOwnerWait(owner))) return false;
  if (await isVerifiedDependencyInteractionResponse(tx, { companyId: run.companyId, issueId: task.id, agentId: run.agentId, context: run.contextSnapshot })) return true;
  if (carriedOwnerWait(owner) && queuedInteractionId(run.contextSnapshot) === null) return true;
  const commentIds = [...new Set([...queuedCommentIdsFromRunContext(run.contextSnapshot), ...extractWakeCommentIds(run.contextSnapshot), deriveCommentId(run.contextSnapshot)])]
    .filter((id): id is string => typeof id === "string" && id !== "");
  if (!commentIds.length || !await commentStillStands(tx, task, run, commentIds)) return false;
  const verified = (asker: { requestedByActorType?: string } = {}) => isVerifiedIssueTreeControlInteractionWake(tx, { companyId: run.companyId,
    issueId: task.id, agentId: run.agentId, contextSnapshot: run.contextSnapshot, runId: run.id, wakeupRequestId: run.wakeupRequestId, ...asker });
  if (await verified()) return true;
  // Comments saved while a turn was at work are joined into one request. It names who asked first and carries the latest
  // comment, so with two writers the two never match. Who asked must have written one of them: that one alone would do.
  if (commentIds.length < 2 || !run.wakeupRequestId) return false;
  const [joined] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).innerJoin(issueComments, and(
    eq(issueComments.companyId, run.companyId), eq(issueComments.issueId, task.id), inArray(issueComments.id, commentIds),
    or(and(eq(agentWakeupRequests.requestedByActorType, "user"), eq(issueComments.authorUserId, agentWakeupRequests.requestedByActorId)),
      and(eq(agentWakeupRequests.requestedByActorType, "agent"), sql`${issueComments.authorAgentId}::text = ${agentWakeupRequests.requestedByActorId}`)),
  )).where(and(eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId), sql`${agentWakeupRequests.payload}->>'issueId' = ${task.id}`)).limit(1);
  // The rest of the check stays: the reason, its source, and that the latest comment is on this task.
  return Boolean(joined) && verified({ requestedByActorType: "system" });
}

/** A deleted comment keeps its row. The run may carry several comments: one that nobody deleted is enough. */
async function commentStillStands(tx: Db, task: Task, run: Run, ids: string[]): Promise<boolean> {
  const [standing] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(eq(issueComments.companyId, run.companyId),
    eq(issueComments.issueId, task.id), inArray(issueComments.id, ids), isNull(issueComments.deletedAt))).limit(1);
  return Boolean(standing);
}
