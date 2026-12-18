import { and, eq, inArray, sql } from "drizzle-orm";
import { agentWakeupRequests, issueRelations, issues, type Db } from "@paperclipai/db";
import {
  buildIssueBlockersResolvedWakeStateKey,
  findExistingIssueBlockersResolvedWakeForReadyState,
  ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
} from "./issue-dependency-wakeups.js";
import { NATIVE_STATUS_COMMITTER_ACTOR_ID } from "./issue-rewake-throttle.js";

/** The caller holds the dependent's row lock and has removed these edges.
 * After commit neither completion nor recovery can discover the old graph. */
export async function wakeAfterLastBlockerRemoval(
  tx: Db,
  issue: Pick<typeof issues.$inferSelect, "id" | "companyId" | "status" | "assigneeAgentId" | "conversationAgentId" | "blockedTransitionAt">,
  removedIds: string[],
) {
  const { companyId, id: issueId, assigneeAgentId: agentId } = issue;
  if (!removedIds.length || issue.status !== "blocked" || !agentId || issue.conversationAgentId) return;
  const [remaining] = await tx.select({ id: issueRelations.issueId }).from(issueRelations).where(and(
    eq(issueRelations.companyId, companyId), eq(issueRelations.relatedIssueId, issueId), eq(issueRelations.type, "blocks"),
  )).limit(1);
  if (remaining) return;

  // Native completion writes its wake while holding the blocker's row. Either
  // see that wake below, or commit the removal before it can read the edge.
  await tx.select({ id: issues.id }).from(issues).where(and(
    eq(issues.companyId, companyId), inArray(issues.id, removedIds),
  )).orderBy(issues.id).for("share");

  // Match the key a completion of this set would have used, not a generic empty set.
  const ready = { companyId, dependentIssueId: issueId, blockerIssueIds: removedIds, blockedTransitionAt: issue.blockedTransitionAt };
  if (await findExistingIssueBlockersResolvedWakeForReadyState(tx, ready)) return;

  // A real edit resets the failed-wake backoff, just like issue.blockers_updated.
  // Reuse native completion's outbox so dispatch can defer behind the editing run.
  const { enqueueWake } = await import("./native-runtime/status-decision-committer.js");
  await enqueueWake({ tx, companyId, issueId, agentId, reason: ISSUE_BLOCKERS_RESOLVED_WAKE_REASON,
    idempotencyKey: buildIssueBlockersResolvedWakeStateKey(ready),
    payload: { resolvedBlockerIssueId: removedIds[0], blockerIssueIds: removedIds, mutation: "blocker_removed" },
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
