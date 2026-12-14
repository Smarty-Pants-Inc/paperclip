import { and, eq, inArray, or, sql } from "drizzle-orm";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { getExecutionBlocker, hasPendingRunCleanup } from "../execution-blocker.js";
import { issueService } from "../issues.js";
import { issueTreeControlService } from "../issue-tree-control.js";
import { runOwingWarmClose } from "../warm-close-owed.js";
import { isHeartbeatRunTerminalStatus } from "./run-lifecycle.js";

export type IssueExecutionReadiness =
  | { ready: true }
  | { ready: false; reason: string; waitingOnRunId: string | null };

const NO_RUN = "00000000-0000-0000-0000-000000000000";

/**
 * Whether a new run for this task could be admitted and claimed now. Read-only;
 * built from the claim's own tests (settling execution owner, cleanup and
 * finalization holds, warm close owed, pause hold, unresolved dependencies)
 * plus admission's active-run test. A ledger calls it before any provider read,
 * so a busy writer costs no external request; admission and the claim still
 * decide.
 */
export async function issueExecutionReadiness(
  db: Db,
  input: { companyId: string; issueId: string; agentId: string },
): Promise<IssueExecutionReadiness> {
  const { companyId, issueId, agentId } = input;
  const [issue] = await db.select({ executionRunId: issues.executionRunId }).from(issues)
    .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId))).limit(1);
  if (!issue) return { ready: false, reason: "issue_missing", waitingOnRunId: null };

  const [active] = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId),
    inArray(heartbeatRuns.status, ["queued", "claimed", "running", "scheduled_retry"]),
    or(eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.issueId, issueId),
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`),
  )).limit(1);
  if (active) return { ready: false, reason: "issue_run_active", waitingOnRunId: active.id };

  if (issue.executionRunId) {
    const [owner] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.id, issue.executionRunId), eq(heartbeatRuns.companyId, companyId))).limit(1);
    if (owner && !isHeartbeatRunTerminalStatus(owner.status))
      return { ready: false, reason: "execution_owner_settling", waitingOnRunId: issue.executionRunId };
    if (await hasPendingRunCleanup(db, companyId, issue.executionRunId))
      return { ready: false, reason: "predecessor_cleanup_pending", waitingOnRunId: issue.executionRunId };
  }

  const blocker = await getExecutionBlocker(db, companyId, issueId);
  if (blocker) return { ready: false, reason: blocker.cause, waitingOnRunId: blocker.runId };

  const owing = await runOwingWarmClose(db, { companyId, agentId, issueId, runId: NO_RUN });
  if (owing) return { ready: false, reason: "predecessor_cleanup_pending", waitingOnRunId: owing };

  if (await issueTreeControlService(db).getActivePauseHoldGate(companyId, issueId))
    return { ready: false, reason: "issue_tree_hold_active", waitingOnRunId: null };

  const dependencies = (await issueService(db).listDependencyReadiness(companyId, [issueId])).get(issueId);
  if (dependencies && !dependencies.isDependencyReady)
    return { ready: false, reason: "issue_dependencies_blocked", waitingOnRunId: null };

  return { ready: true };
}
