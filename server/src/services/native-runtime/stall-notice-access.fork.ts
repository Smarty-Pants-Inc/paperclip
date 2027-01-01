import { and, eq, inArray } from "drizzle-orm";
import { issues, type Db, type heartbeatRuns } from "@paperclipai/db";
import { ISSUE_BLOCKER_STALLED_WAKE_REASON, isUuidLike } from "@paperclipai/shared";
import { authorizationService } from "../authorization.js";

type Run = typeof heartbeatRuns.$inferSelect;

// A grant at enqueue time cannot authorize the saved prompt after a handover.
// Check the same agent and person as the stall sweep, using today's task and
// blocker. Withhold the entire input on denial: it can repeat the title in
// several places, and an admitted native envelope is immutable.
export async function savedStallNoticeDenied(db: Db, run: Run): Promise<boolean> {
  const context = run.contextSnapshot;
  if (context?.wakeReason !== ISSUE_BLOCKER_STALLED_WAKE_REASON || context.dependencyBlockedInteraction !== true ||
      !run.runnerProfileJson?.nativeExecutionInput) return false;
  const blockerId = (context.blockerStall as { stalledIssueId?: unknown } | undefined)?.stalledIssueId;
  if (!run.nativeIssueId || typeof blockerId !== "string" || !isUuidLike(blockerId)) return true;
  // The prompt includes the other unresolved dependencies as they were at
  // enqueue. Removing an edge does not remove its title from that envelope.
  const ids = new Set([blockerId]);
  const { unresolvedBlockerSummaries: summaries = [], unresolvedBlockerIssueIds: references = [] } = context;
  if (!Array.isArray(summaries) || !Array.isArray(references)) return true;
  for (const id of [...references, ...summaries.map(summary => summary?.id)]) {
    if (typeof id !== "string" || !isUuidLike(id)) return true;
    ids.add(id);
  }
  const [task] = await db.select({ person: issues.responsibleUserId }).from(issues).where(and(
    eq(issues.companyId, run.companyId), eq(issues.id, run.nativeIssueId), eq(issues.assigneeAgentId, run.agentId)));
  if (!task || (run.responsibleUserId && task.person !== run.responsibleUserId)) return true;
  const blockers = await db.select({ issueId: issues.id, projectId: issues.projectId, parentIssueId: issues.parentId,
    assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId, status: issues.status })
    .from(issues).where(and(eq(issues.companyId, run.companyId), inArray(issues.id, [...ids])));
  if (blockers.length !== ids.size) return true;
  const auth = authorizationService(db);
  for (const blocker of blockers) {
    const decision = await auth.decide({
      actor: { type: "agent", companyId: run.companyId, agentId: run.agentId, onBehalfOfUserId: task.person },
      action: "issue:read", resource: { type: "issue", companyId: run.companyId, ...blocker },
    });
    if (!decision.allowed) return true;
  }
  return false;
}
