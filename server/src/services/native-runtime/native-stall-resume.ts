import { sql } from "drizzle-orm";
import { heartbeatRuns, type issues } from "@paperclipai/db";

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

/** A new unblock action bumps statusVersion even if status stays blocked. Parking
 * the task can change only status. The run's own todo checkout is not a board edit. */
export function stallResumeSuperseded(run: Run, issue: Task & Pick<typeof issues.$inferSelect, "checkoutRunId" | "unblockDescriptor">) {
  const claim = claimFor(run, issue);
  if (!claim) return false;
  const ownCheckout = claim.status === "todo" && issue.status === "in_progress" && issue.checkoutRunId === run.id;
  return claim.statusVersion !== issue.statusVersion || (claim.status !== issue.status && !ownCheckout) ||
    issue.status === "backlog" || issue.unblockDescriptor !== null;
}
