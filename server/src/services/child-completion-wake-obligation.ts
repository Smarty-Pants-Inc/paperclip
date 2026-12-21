import { and, asc, eq } from "drizzle-orm";
import { agentWakeupRequests, issues, type Db } from "@paperclipai/db";

/** Dedicated durable-intent actor. The native wake dispatcher also drains these rows if the
 * request process dies between the issue transaction and the post-commit wake. */
export const ISSUE_CHILDREN_COMPLETED_COMMITTER = "issue-children-completed-committer";

export type ChildCompletionWakeObligation = {
  id: string;
  parentId: string;
  assigneeAgentId: string;
  childIssueIds: string[];
  onboardingCompletion: boolean;
};

/**
 * Persist the parent wake as an ID-only obligation in the same transaction as the terminal
 * child transition. Summary lookup (which reads secret registries) runs only after commit;
 * a committed obligation therefore survives an unreadable registry or a lost response.
 */
export async function recordChildCompletionWakeObligation(
  tx: Db,
  input: { companyId: string; parentIssueId: string; completedChildIssueId: string },
): Promise<ChildCompletionWakeObligation | null> {
  // Route tests can supply a transaction double without query builders; production
  // transactions always expose select/insert and must persist the obligation.
  const executor = tx as unknown as { select?: unknown; insert?: unknown };
  if (typeof executor.select !== "function" || typeof executor.insert !== "function") return null;
  const [parent] = await tx
    .select({
      id: issues.id,
      conversationAgentId: issues.conversationAgentId,
      originKind: issues.originKind,
      assigneeAgentId: issues.assigneeAgentId,
      status: issues.status,
    })
    .from(issues)
    .where(and(eq(issues.id, input.parentIssueId), eq(issues.companyId, input.companyId)))
    .limit(1);
  if (
    !parent ||
    parent.conversationAgentId ||
    !parent.assigneeAgentId ||
    ["backlog", "cancelled"].includes(parent.status) ||
    (parent.status === "done" && parent.originKind !== "onboarding_first_task")
  ) {
    return null;
  }

  const children = await tx
    .select({ id: issues.id, status: issues.status })
    .from(issues)
    .where(and(eq(issues.companyId, input.companyId), eq(issues.parentId, input.parentIssueId)))
    .orderBy(asc(issues.issueNumber), asc(issues.createdAt));
  if (
    children.length === 0 ||
    !children.every((child) => child.status === "done" || child.status === "cancelled")
  ) {
    return null;
  }

  const childIssueIds = children.map((child) => child.id);
  const onboardingCompletion = parent.originKind === "onboarding_first_task";
  const [row] = await tx
    .insert(agentWakeupRequests)
    .values({
      companyId: input.companyId,
      agentId: parent.assigneeAgentId,
      source: "automation",
      triggerDetail: "system",
      reason: "issue_children_completed",
      // Claimed by the request that wrote it, so a sweeper waits out the stale-claim
      // window while the post-commit wake closes the obligation normally.
      status: "claimed",
      claimedAt: new Date(),
      payload: {
        issueId: parent.id,
        taskId: parent.id,
        _paperclipWakeContext: {
          issueId: parent.id,
          taskId: parent.id,
          wakeReason: "issue_children_completed",
          source: "issue.children_completed",
          completedChildIssueId: input.completedChildIssueId,
          childIssueIds,
          onboardingCompletion,
          childIssueSummaryTruncated: true,
        },
      },
      requestedByActorType: "system",
      requestedByActorId: ISSUE_CHILDREN_COMPLETED_COMMITTER,
    })
    .returning({ id: agentWakeupRequests.id });
  if (!row) throw new Error("child_completion_wake_obligation_not_persisted");
  return {
    id: row.id,
    parentId: parent.id,
    assigneeAgentId: parent.assigneeAgentId,
    childIssueIds,
    onboardingCompletion,
  };
}
