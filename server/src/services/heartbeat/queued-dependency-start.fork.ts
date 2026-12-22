import { and, eq } from "drizzle-orm";
import { agentWakeupRequests, type Db, type heartbeatRuns } from "@paperclipai/db";
import { allowsDependencyBlockedWake } from "../../modules/run-dispatch/domain/wake-context.js";
import { verifyIssueMonitorWake } from "../issue-monitors.js";
import { ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS } from "../issue-tree-control.js";
import { removalForRun } from "../last-blocker-removal.fork.js";
import { isVerifiedDependencyInteractionResponse } from "../queued-interaction-response.js";
import { verifyBlockerStallWake } from "../recovery/blocker-stall-wakeups.js";
import { savedDecision } from "../saved-receipt-authority.js";

type Run = typeof heartbeatRuns.$inferSelect;

/**
 * The queue's start rule for a run whose task still has an unresolved dependency: only a wake that may run past one
 * (a comment, a verified answer, a verified stall notice or monitor), or one whose own locked claim rechecks the graph.
 * One function for the queue's claim and for a run that waited on a warm owner, so the two cannot drift apart.
 */
export async function startsPastOpenDependency(db: Db, run: Run, issueId: string): Promise<boolean> {
  const context = (run.contextSnapshot ?? {}) as Record<string, unknown>;
  // The run's wake request records who asked for it.
  const [wake] = run.wakeupRequestId ? await db.select({ actor: agentWakeupRequests.requestedByActorType }).from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.id, run.wakeupRequestId))) : [];
  const stallVerified = await verifyBlockerStallWake(db, { companyId: run.companyId, issueId, contextSnapshot: context,
    requestedByActorType: wake?.actor ?? null });
  const monitorVerified = await verifyIssueMonitorWake(db, { companyId: run.companyId, issueId, agentId: run.agentId,
    contextSnapshot: context, wakeupRequestId: run.wakeupRequestId });
  const answerVerified = await isVerifiedDependencyInteractionResponse(db, { companyId: run.companyId, issueId, agentId: run.agentId, context });
  if (allowsDependencyBlockedWake(context, ISSUE_TREE_CONTROL_INTERACTION_WAKE_REASONS, stallVerified, answerVerified, monitorVerified)) return true;
  // A removal has to restore the new wait, not just drop the run. Its locked claim rechecks the entire dependency graph.
  return Boolean(savedDecision(run)) || Boolean(await removalForRun(db, run));
}
