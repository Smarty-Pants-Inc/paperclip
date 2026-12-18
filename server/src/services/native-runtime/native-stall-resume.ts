import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";

export const STALL_RESUME_SUPERSEDED = "stall_resume_superseded";

type Run = Pick<typeof heartbeatRuns.$inferSelect, "id" | "contextSnapshot">;
type Task = Pick<typeof issues.$inferSelect, "id" | "status" | "statusVersion">;
type StallClaim = { runId: string; issueId: string; status: string; statusVersion: number };

function claimFor(run: Run, issue: Task) {
  const claim = run.contextSnapshot?.nativeStallResume as StallClaim | undefined;
  return claim?.runId === run.id && claim.issueId === issue.id ? claim : null;
}

/** Both claim paths hold the issue and run locks. Keep the first claim across same-run
 * reclaims, but never inherit a different run's receipt from a retry's copied context. */
export function stallResumeClaimFields(issue: Task, run: Run) {
  if (!run.contextSnapshot?.blockerStall || claimFor(run, issue)) return {};
  const receipt: StallClaim = { runId: run.id, issueId: issue.id, status: issue.status, statusVersion: issue.statusVersion };
  return { contextSnapshot: sql`${heartbeatRuns.contextSnapshot} || ${JSON.stringify({ nativeStallResume: receipt })}::jsonb` };
}

/** Recheck before acquiring a sandbox and under the final dispatch lock. Only the very
 * same block the resume claimed permits continuing after a checkout conflict. */
export async function stallResumeStillCurrent(db: Db, run: Run & { companyId: string; agentId: string }, issueId: string,
  checkoutConflict = false) {
  const [issue] = await db.select({ id: issues.id, status: issues.status, statusVersion: issues.statusVersion,
    checkoutRunId: issues.checkoutRunId, unblockDescriptor: issues.unblockDescriptor }).from(issues)
    .where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId), eq(issues.assigneeAgentId, run.agentId),
      eq(issues.executionRunId, run.id)));
  if (!issue || (issue.checkoutRunId && issue.checkoutRunId !== run.id)) return false;
  const claim = claimFor(run, issue);
  return !!claim && (!checkoutConflict || (issue.status === "blocked" && claim.status === "blocked")) &&
    !stallResumeSuperseded(run, issue);
}

/** A new unblock action bumps statusVersion even if status stays blocked. Parking
 * the task can change only status. The run's own todo checkout is not a board edit. */
export function stallResumeSuperseded(run: Run, issue: Task & Pick<typeof issues.$inferSelect, "checkoutRunId" | "unblockDescriptor">) {
  const claim = claimFor(run, issue);
  if (!claim) return false;
  const ownCheckout = claim.status === "todo" && issue.status === "in_progress" && issue.checkoutRunId === run.id;
  // The issue status trigger advances the version exactly once for our own checkout.
  return issue.statusVersion !== claim.statusVersion + (ownCheckout ? 1 : 0) || (claim.status !== issue.status && !ownCheckout) ||
    issue.status === "backlog" || issue.unblockDescriptor !== null;
}
