import { and, eq } from "drizzle-orm";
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
  const [task] = await db.select({ person: issues.responsibleUserId }).from(issues).where(and(
    eq(issues.companyId, run.companyId), eq(issues.id, run.nativeIssueId), eq(issues.assigneeAgentId, run.agentId)));
  if (!task || (run.responsibleUserId && task.person !== run.responsibleUserId)) return true;
  const [blocker] = await db.select({ issueId: issues.id, projectId: issues.projectId, parentIssueId: issues.parentId,
    assigneeAgentId: issues.assigneeAgentId, assigneeUserId: issues.assigneeUserId, status: issues.status })
    .from(issues).where(and(eq(issues.companyId, run.companyId), eq(issues.id, blockerId)));
  if (!blocker) return true;
  const decision = await authorizationService(db).decide({
    actor: { type: "agent", companyId: run.companyId, agentId: run.agentId, onBehalfOfUserId: task.person },
    action: "issue:read", resource: { type: "issue", companyId: run.companyId, ...blocker },
  });
  return !decision.allowed;
}
