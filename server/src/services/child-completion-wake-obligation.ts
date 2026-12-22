import { and, asc, eq, inArray, isNull, sql } from "drizzle-orm";
import { agentWakeupRequests, issues, type Db } from "@paperclipai/db";
import { notifyNativeStatusWakeWork } from "./deferred-execution-notifications.js";

/** Dedicated durable-intent actor. The native wake dispatcher also drains these rows if the
 * request process dies between the issue transaction and the post-commit wake. */
export const ISSUE_CHILDREN_COMPLETED_COMMITTER = "issue-children-completed-committer";

/** Committers whose rows are durable parent-wake intents drained by the native-status
 * dispatcher and the deferred-receipt recovery worker. */
export const NATIVE_STATUS_WAKE_COMMITTER_ACTORS = ["native-status-committer", ISSUE_CHILDREN_COMPLETED_COMMITTER] as const;

/** Shared discovery predicate: keep the queue, deferred worker and recovery in one place. */
export const nativeStatusWakeCommitterSql = sql`${agentWakeupRequests.requestedByActorType} = 'system' and ${agentWakeupRequests.requestedByActorId} IN ('native-status-committer', ${ISSUE_CHILDREN_COMPLETED_COMMITTER})`;

export function isNativeStatusWakeCommitterActor(actorId: string | null | undefined): boolean {
  return actorId !== null && actorId !== undefined
    && (NATIVE_STATUS_WAKE_COMMITTER_ACTORS as readonly string[]).includes(actorId);
}

/** One dispatch identity for both the direct post-commit wake and the recovery dispatcher. */
export const nativeStatusWakeDispatchActorId = (intentId: string) => `native-status-wake-dispatch:${intentId}`;

export type ChildCompletionWakeObligation = {
  id: string;
  parentId: string;
  assigneeAgentId: string;
  childIssueIds: string[];
  onboardingCompletion: boolean;
  claimedAt: Date;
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
  // Serialize with a concurrent parent reassignment (which rebinds pending obligations under
  // the same row lock), so the obligation cannot keep the previous assignee.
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
    .for("update");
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
  const claimedAt = new Date();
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
      claimedAt,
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
  await notifyNativeStatusWakeWork(tx, { companyId: input.companyId, requestId: row.id });
  return {
    id: row.id,
    parentId: parent.id,
    assigneeAgentId: parent.assigneeAgentId,
    childIssueIds,
    onboardingCompletion,
    claimedAt,
  };
}

/** Follow a reassignment: every pending child-completion obligation of the parent targets the new assignee. */
export async function rebindChildCompletionWakeObligations(
  tx: Db,
  input: { companyId: string; parentIssueId: string; assigneeAgentId: string },
): Promise<void> {
  await tx
    .update(agentWakeupRequests)
    .set({ agentId: input.assigneeAgentId, updatedAt: new Date() })
    .where(and(
      eq(agentWakeupRequests.companyId, input.companyId),
      eq(agentWakeupRequests.requestedByActorType, "system"),
      eq(agentWakeupRequests.requestedByActorId, ISSUE_CHILDREN_COMPLETED_COMMITTER),
      inArray(agentWakeupRequests.status, ["claimed", "queued"]),
      isNull(agentWakeupRequests.runId),
      sql`${agentWakeupRequests.payload} ->> 'issueId' = ${input.parentIssueId}`,
    ));
}

/**
 * Re-read the parent under its row lock and rebind one still-pending obligation before a
 * direct post-commit wake is attempted. Returns null when the obligation is already settled.
 */
export async function rebindChildCompletionWakeObligation(
  db: Db,
  input: { companyId: string; obligationId: string; parentId: string },
): Promise<{ assigneeAgentId: string; claimedAt: Date; status: "claimed" | "queued" } | null> {
  return db.transaction(async (tx) => {
    const [parent] = await tx
      .select({ assigneeAgentId: issues.assigneeAgentId })
      .from(issues)
      .where(and(eq(issues.id, input.parentId), eq(issues.companyId, input.companyId)))
      .for("update");
    if (!parent?.assigneeAgentId) return null;
    const [row] = await tx
      .update(agentWakeupRequests)
      .set({ agentId: parent.assigneeAgentId, updatedAt: new Date() })
      .where(and(
        eq(agentWakeupRequests.id, input.obligationId),
        eq(agentWakeupRequests.companyId, input.companyId),
        eq(agentWakeupRequests.requestedByActorType, "system"),
        eq(agentWakeupRequests.requestedByActorId, ISSUE_CHILDREN_COMPLETED_COMMITTER),
        inArray(agentWakeupRequests.status, ["claimed", "queued"]),
        isNull(agentWakeupRequests.runId),
        sql`${agentWakeupRequests.payload} ->> 'issueId' = ${input.parentId}`,
      ))
      .returning({
        assigneeAgentId: agentWakeupRequests.agentId,
        claimedAt: agentWakeupRequests.claimedAt,
        status: agentWakeupRequests.status,
      });
    if (!row?.claimedAt) return null;
    return {
      assigneeAgentId: row.assigneeAgentId,
      claimedAt: row.claimedAt,
      status: row.status === "queued" ? "queued" : "claimed",
    };
  });
}

/**
 * Admit one obligation for one wake attempt. The claimedAt compare-and-swap makes the
 * direct route wake and recovery dispatchers mutually exclusive, even after the 60 s stale
 * window, so each obligation is sent at most once.
 */
export async function claimChildCompletionWakeObligationForDispatch(
  db: Db,
  input: { companyId: string; obligationId: string; expectedClaimedAt: Date; assigneeAgentId: string },
): Promise<boolean> {
  const now = new Date();
  const rows = await db
    .update(agentWakeupRequests)
    .set({ claimedAt: now, updatedAt: now })
    .where(and(
      eq(agentWakeupRequests.id, input.obligationId),
      eq(agentWakeupRequests.companyId, input.companyId),
      eq(agentWakeupRequests.agentId, input.assigneeAgentId),
      eq(agentWakeupRequests.status, "claimed"),
      isNull(agentWakeupRequests.runId),
      eq(agentWakeupRequests.claimedAt, input.expectedClaimedAt),
    ))
    .returning({ id: agentWakeupRequests.id });
  return rows.length > 0;
}
