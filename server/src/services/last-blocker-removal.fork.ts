import { isDeepStrictEqual } from "node:util";
import { and, desc, eq, inArray, sql } from "drizzle-orm";
import { activityLog, agentWakeupRequests, issueRelations, issues, statusDecisions, type Db } from "@paperclipai/db";
import { redactNativeResultText } from "../redaction.js";
import { hasPendingWakeInteraction } from "./recovery/service.js";
import { hasUnstartedChildReport } from "./native-runtime/native-child-completion-delivery.js";
import { blockedStatusDetailsSql } from "./interruption-block-release.js";
import {
  buildIssueBlockersResolvedWakeStateKey,
  findExistingIssueBlockersResolvedWakeForReadyState,
  ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
} from "./issue-dependency-wakeups.js";
import { NATIVE_STATUS_COMMITTER_ACTOR_ID } from "./issue-rewake-throttle.js";

type BlockedTask = Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "assigneeAgentId" |
  "conversationAgentId" | "blockedTransitionAt" | "lastStatusDecisionId" | "unblockDescriptor">;

async function dependencyBlockActivity(tx: Db, issue: BlockedTask) {
  const [remaining] = await tx.select({ id: issueRelations.issueId }).from(issueRelations).where(and(
    eq(issueRelations.companyId, issue.companyId), eq(issueRelations.relatedIssueId, issue.id), eq(issueRelations.type, "blocks"),
  )).limit(1);
  if (remaining || await hasPendingWakeInteraction(tx, issue.companyId, issue.id)) return null;
  // A bare re-block can supersede a native decision without clearing its ID.
  // Read the latest block, not the latest block that happens to name dependencies.
  const [block] = await tx.select({ id: activityLog.id, actorType: activityLog.actorType, actorId: activityLog.actorId,
    details: activityLog.details, createdAt: activityLog.createdAt }).from(activityLog).where(and(
    eq(activityLog.companyId, issue.companyId), eq(activityLog.entityType, "issue"), eq(activityLog.entityId, issue.id),
    inArray(activityLog.action, ["issue.created", "issue.updated"]), blockedStatusDetailsSql(activityLog.details),
  )).orderBy(desc(activityLog.createdAt), desc(activityLog.id)).limit(1);
  const decision = block?.details;
  if (!decision) return null;
  if (block.actorType === "system") {
    const owner = issue.unblockDescriptor?.owner;
    if (block.actorId !== NATIVE_STATUS_COMMITTER_ACTOR_ID || decision.source !== "native_status_decision" ||
        decision.reasonCode !== "durable_dependency_blocker_bound" || !issue.lastStatusDecisionId ||
        decision.decisionId !== issue.lastStatusDecisionId || !owner || owner === "board" ||
        !("agentId" in owner) || owner.agentId !== issue.assigneeAgentId) return null;
    // A descriptor-only edit need not change the decision ID or the owner.
    // Compare the complete projection written by commitNativeStatusDecision.
    const [record] = await tx.select({ json: statusDecisions.decisionJson }).from(statusDecisions).where(and(
      eq(statusDecisions.companyId, issue.companyId), eq(statusDecisions.issueId, issue.id),
      eq(statusDecisions.id, issue.lastStatusDecisionId), eq(statusDecisions.applicationState, "applied"),
      eq(statusDecisions.reasonCode, decision.reasonCode), eq(statusDecisions.toStatus, "blocked"),
    ));
    const descriptor = record?.json.unblockDescriptor;
    if (!descriptor || typeof descriptor !== "object" || !("action" in descriptor) || typeof descriptor.action !== "string") return null;
    return isDeepStrictEqual(issue.unblockDescriptor, { ...descriptor, action: redactNativeResultText(descriptor.action) })
      ? block.id : null;
  }
  // REST records the dependencies in the same activity as the transition.
  // A later relation edit alone does not turn a manual block into that decision.
  return (block.actorType === "user" || block.actorType === "agent") && decision.status === "blocked" &&
    (!issue.blockedTransitionAt || block.createdAt >= issue.blockedTransitionAt) &&
    !issue.unblockDescriptor && !decision.unblockDescriptor &&
    Array.isArray(decision.blockedByIssueIds) && decision.blockedByIssueIds.length > 0 ? block.id : null;
}

/** The caller holds the dependent's row lock and has removed these edges.
 * After commit neither completion nor recovery can discover the old graph. */
export async function wakeAfterLastBlockerRemoval(
  tx: Db,
  issue: BlockedTask,
  removedIds: string[],
) {
  const { companyId, id: issueId, assigneeAgentId: agentId } = issue;
  if (!removedIds.length || issue.status !== "blocked" || !agentId || issue.conversationAgentId) return;
  const blockActivityId = await dependencyBlockActivity(tx, issue);
  if (!blockActivityId) return;

  // Check company scope without locking the child. Native completion and the
  // removal serialize on the deleted relation, after their respective task locks.
  const blockers = await tx.select({ id: issues.id }).from(issues).where(and(
    eq(issues.companyId, companyId), inArray(issues.id, removedIds),
  ));
  if (blockers.length !== removedIds.length) return;

  // Match the key a completion of this set would have used, not a generic empty set.
  const ready = { companyId, dependentIssueId: issueId, blockerIssueIds: removedIds, blockedTransitionAt: issue.blockedTransitionAt };
  if (await findExistingIssueBlockersResolvedWakeForReadyState(tx, ready)) return;

  // A real edit resets the failed-wake backoff, just like issue.blockers_updated.
  // Reuse native completion's outbox so dispatch can defer behind the editing run.
  const { enqueueWake } = await import("./native-runtime/status-decision-committer.js");
  await enqueueWake({ tx, companyId, issueId, agentId, reason: ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
    idempotencyKey: buildIssueBlockersResolvedWakeStateKey(ready),
    payload: { resolvedBlockerIssueId: removedIds[0], blockerIssueIds: removedIds, mutation: "blocker_removed", blockActivityId },
  });
}

type Intent = Pick<typeof agentWakeupRequests.$inferSelect, "companyId" | "agentId" | "reason" | "payload" | "idempotencyKey">;

export function isLastBlockerRemoval(intent: Pick<Intent, "reason" | "payload">) {
  return intent.reason === ISSUE_BLOCKERS_RESOLVED_WAKE_REASON && intent.payload?.mutation === "blocker_removed";
}

/** Check the cycle, not just the status string. A task can leave blocked and
 * enter it again, or a person can replace the wait without leaving blocked.
 * Call under the task lock. A harmless empty edit also increments statusVersion. */
export async function removalStillCurrent(db: Db, intent: Intent, issueId: string) {
  if (intent.payload?.issueId !== issueId) return false;
  const blockerIssueIds = intent.payload.blockerIssueIds;
  if (!Array.isArray(blockerIssueIds) || !blockerIssueIds.length || !blockerIssueIds.every(id => typeof id === "string")) return false;
  const [task] = await db.select({ id: issues.id, companyId: issues.companyId, status: issues.status,
    assigneeAgentId: issues.assigneeAgentId, conversationAgentId: issues.conversationAgentId,
    blockedTransitionAt: issues.blockedTransitionAt, lastStatusDecisionId: issues.lastStatusDecisionId,
    unblockDescriptor: issues.unblockDescriptor }).from(issues).where(and(
    eq(issues.companyId, intent.companyId), eq(issues.id, issueId),
  ));
  if (!task || task.status !== "blocked" || task.assigneeAgentId !== intent.agentId || task.conversationAgentId) return false;
  const key = buildIssueBlockersResolvedWakeStateKey({ dependentIssueId: issueId, blockerIssueIds,
    blockedTransitionAt: task.blockedTransitionAt });
  const blockActivityId = intent.payload?.blockActivityId;
  // A pending child report owns the next turn, even when the scheduler
  // dispatches one request at a time. Leave its authorized payload intact.
  return key === intent.idempotencyKey && typeof blockActivityId === "string" &&
    blockActivityId === await dependencyBlockActivity(db, task) && !await hasUnstartedChildReport(db, {
      companyId: intent.companyId, issueId, agentId: intent.agentId,
    });
}

/** A completion may have checked the ready set before this edit committed.
 * Check its exact key again under the dependent's admission lock. */
export async function removalOwnsDependencyWake(tx: Pick<Db, "select">, companyId: string, key: string) {
  const [intent] = await tx.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.idempotencyKey, key),
    eq(agentWakeupRequests.requestedByActorId, NATIVE_STATUS_COMMITTER_ACTOR_ID),
    sql`${agentWakeupRequests.payload}->>'mutation' = 'blocker_removed'`,
    inArray(agentWakeupRequests.status, ["queued", "claimed", "coalesced", "completed"]),
  )).limit(1);
  return Boolean(intent);
}
