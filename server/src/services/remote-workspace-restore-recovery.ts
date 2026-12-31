import { and, eq } from "drizzle-orm";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { issueRecoveryActionService } from "./issue-recovery-actions.js";
import { savedFilesMissing, savedFilesMissingText, savedFilesNotWhole, UNREADABLE_SAVE_POLICY } from "./remote-workspace-missing-save-reason.fork.js";
import { REMOTE_WORKSPACE_RESTORE_FAILED_CODE } from "./remote-workspace-transport.js";
import { unreadableSaveRoute } from "./recovery/assignment-refusal.js";
import { REMOTE_WORKSPACE_RESTORE_NEXT_ACTION } from "./recovery/stranded-notice.js";

type Run = typeof heartbeatRuns.$inferSelect;

// Stranded-work recovery scans these statuses and names this failure itself.
const STRANDED_RECOVERY_STATUSES = new Set(["todo", "in_progress", "in_review"]);
const TERMINAL_STATUSES = new Set(["done", "cancelled"]);

/**
 * Leave a named board recovery action for a saved workspace that could not be
 * restored and will not be retried automatically. Stranded-work recovery owns
 * the statuses it scans; this covers the rest (for example a `blocked` task
 * woken by a reply), which would otherwise keep no recovery action at all.
 * The task row is locked while its status and assignee are checked, and an
 * active action, including one a concurrent writer just created, is kept as is.
 */
export async function escalateRemoteWorkspaceRestoreFailure(db: Db, run: Run): Promise<boolean> {
  if (run.errorCode !== REMOTE_WORKSPACE_RESTORE_FAILED_CODE) return false;
  const contextIssueId = run.contextSnapshot?.issueId;
  const issueId = run.nativeIssueId ?? run.issueId ?? (typeof contextIssueId === "string" ? contextIssueId : null);
  if (!issueId) return false;
  const missing = savedFilesMissing(run.error);
  return db.transaction(async tx => {
    const [issue] = await tx.select().from(issues).where(and(eq(issues.companyId, run.companyId), eq(issues.id, issueId))).for("update");
    if (!issue || TERMINAL_STATUSES.has(issue.status) || STRANDED_RECOVERY_STATUSES.has(issue.status)
      || issue.assigneeUserId || issue.assigneeAgentId !== run.agentId) return false;
    const workspaceId = run.contextSnapshot?.executionWorkspaceId;
    const unreadable = savedFilesNotWhole(run.error) ? await unreadableSaveRoute(tx as unknown as Db, issue, run.id) : null;
    const maker = unreadable?.maker;
    const action = await issueRecoveryActionService(tx as unknown as Db).upsertSourceScoped({
      companyId: run.companyId,
      sourceIssueId: issue.id,
      kind: "stranded_assigned_issue",
      ownerType: maker ? "agent" : "board",
      ownerAgentId: maker?.agentId ?? null,
      returnOwnerAgentId: run.agentId,
      cause: REMOTE_WORKSPACE_RESTORE_FAILED_CODE,
      fingerprint: `remote-workspace-restore:${typeof workspaceId === "string" ? workspaceId : issue.id}`,
      evidence: {
        runId: run.id,
        originalFailureCode: run.errorCode,
        // The run error is the server-built, redacted restore cause.
        restoreFailure: run.error,
        executionRecovery: { kind: "bootstrap", providerWorkStarted: false },
        ...(maker ? { routingPolicy: UNREADABLE_SAVE_POLICY, makerIssueId: maker.issueId, makerRunId: maker.runId } : {}),
      },
      nextAction: missing ? savedFilesMissingText(missing) : unreadable?.nextAction ?? REMOTE_WORKSPACE_RESTORE_NEXT_ACTION,
      maxAttempts: null,
      wakePolicy: maker ? { type: "bounded_recovery_owner", reason: REMOTE_WORKSPACE_RESTORE_FAILED_CODE, preservesSourceAssignee: true } : null,
      createOnly: true,
    });
    return action.cause === REMOTE_WORKSPACE_RESTORE_FAILED_CODE && action.evidence?.runId === run.id;
  });
}
