import { and, eq, inArray, isNotNull, not, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { heartbeatRuns, issueRecoveryActions, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { executionBlockerPredicate } from "../execution-blocker.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { nativeSuccessfulTerminalCondition } from "./native-accepted-outcome.js";
import { NATIVE_CHECKPOINT_RESUME_REFUSED } from "./native-checkpoint-resume-stop.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";

/** Fork: a start that failed before its turn leaves a card that offers Retry. Once the run that goes on from exactly that
 * start has answered the same person, the card has nothing left to ask. It stays while files of the failed start are
 * still being saved, while it holds the task back, and when the answer went to somebody else. */
export async function settleAnsweredFailureNotice(db: Db, scope: { companyId: string; issueId: string; runId: string }) {
  const failed = alias(heartbeatRuns, "failed_start");
  const answered = await db.select({ id: issueRecoveryActions.id }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, scope.companyId), eq(nativeRunFinalizations.issueId, scope.issueId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.phase, "committed"), isNotNull(nativeRunFinalizations.resultId)))
    // A result can also say that the turn failed: then nobody has answered.
    .innerJoin(nativeRunResults, and(eq(nativeRunResults.companyId, scope.companyId), eq(nativeRunResults.runId, heartbeatRuns.id),
      eq(nativeRunResults.id, nativeRunFinalizations.resultId), nativeSuccessfulTerminalCondition(nativeRunResults.resultJson)))
    .innerJoin(failed, and(eq(failed.companyId, scope.companyId), eq(failed.nativeIssueId, scope.issueId), eq(failed.status, "failed"),
      eq(failed.agentId, heartbeatRuns.agentId), eq(failed.responsibleUserId, heartbeatRuns.responsibleUserId),
      sql`${failed.id}::text = ${heartbeatRuns.contextSnapshot}->>'previousRunId'`))
    .innerJoin(issueRecoveryActions, and(eq(issueRecoveryActions.companyId, scope.companyId), eq(issueRecoveryActions.sourceIssueId, scope.issueId),
      eq(issueRecoveryActions.kind, "active_run_watchdog"), inArray(issueRecoveryActions.status, ["active", "escalated"]),
      inArray(issueRecoveryActions.cause, [NATIVE_PROVIDER_CRASH_HOLD_CAUSE, NATIVE_CHECKPOINT_RESUME_REFUSED]),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${failed.id}::text`,
      sql`coalesce(${issueRecoveryActions.evidence}#>>'{systemRecovery,state}', 'complete') = 'complete'`, not(executionBlockerPredicate()!)))
    .where(and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.nativeIssueId, scope.issueId)));
  for (const { id } of answered) await issueRecoveryActionService(db).resolveActiveForIssue({ companyId: scope.companyId, sourceIssueId: scope.issueId,
    actionId: id, status: "resolved", outcome: "restored", resolutionNote: "A later run went on from this failed start and answered." });
}
