import { and, eq, inArray, isNotNull, not, or, sql } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { executionBlockerPredicate } from "../execution-blocker.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { asksAboutLeftSave, settleLeavesSaveCard } from "../last-save-notice.fork.js";
import { personStopOutcome } from "../person-stop-result.js";
import { nativeSuccessfulTerminalCondition } from "./native-accepted-outcome.js";
import { NATIVE_CHECKPOINT_RESUME_REFUSED } from "./native-checkpoint-resume-stop.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE } from "./native-terminal-hold.js";
import { preservedResultHasStop } from "./preserved-native-result-finalization.js";

/** Pi ends a stopped turn as a completed one. Nobody has answered then, and the card stays the way to an answer. */
const stopped = ({ status, result }: { status: string; result: Record<string, unknown> | null }) => status === "cancelled" || personStopOutcome(result) !== null
  || preservedResultHasStop(result && { ...result, personStop: undefined });

/** Fork: the card about saved files that no sandbox took asks what to do next. Any later answer on the task settles that, with the files or
 * without. An earlier run can be committed again meanwhile: that is no answer. */
async function settleAnsweredSaveCard(db: Db, scope: { companyId: string; issueId: string; runId: string }) {
  if (!await asksAboutLeftSave(db, scope)) return;
  await db.transaction(async tx => {
    const [issue] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId))).for("update");
    const card = issue && await asksAboutLeftSave(tx, scope);
    if (!card?.runId) return;
    const [answer] = await tx.select({ status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
      .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, scope.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id),
        eq(nativeRunFinalizations.phase, "committed")))
      .innerJoin(nativeRunResults, and(eq(nativeRunResults.companyId, scope.companyId), eq(nativeRunResults.id, nativeRunFinalizations.resultId),
        nativeSuccessfulTerminalCondition(nativeRunResults.resultJson)))
      .where(and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.nativeIssueId, scope.issueId),
        sql`${heartbeatRuns.createdAt} > (select fell.created_at from heartbeat_runs fell where fell.company_id = ${scope.companyId} and fell.id::text = ${card.runId})`));
    if (answer && !stopped(answer)) await settleLeavesSaveCard(tx as unknown as Db, scope, card);
  });
}

/** Fork: a start that failed before its turn leaves a card that offers Retry. Once the run that goes on from exactly that
 * start has answered the same person, the card has nothing left to ask. It stays while files of the failed start are
 * still being saved, while it holds the task back, when the answer went to somebody else, and after a
 * Stop; then the first later run that answers closes it. An answer to a message that only waited for that start and came back by itself is
 * none to what the start carried itself, when that was not given back: that is still the person's to decide (settleAnsweredCrashStarts). */
export async function settleAnsweredFailureNotice(db: Db, scope: { companyId: string; issueId: string; runId: string }) {
  await settleAnsweredSaveCard(db, scope);
  const failed = alias(heartbeatRuns, "failed_start");
  const matching = (reader: Pick<Db, "select">) => reader.select({ id: issueRecoveryActions.id, status: heartbeatRuns.status, result: heartbeatRuns.resultJson }).from(heartbeatRuns)
    .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, scope.companyId), eq(nativeRunFinalizations.issueId, scope.issueId),
      eq(nativeRunFinalizations.runId, heartbeatRuns.id), eq(nativeRunFinalizations.phase, "committed"), isNotNull(nativeRunFinalizations.resultId)))
    // A result can also say that the turn failed: then nobody has answered.
    .innerJoin(nativeRunResults, and(eq(nativeRunResults.companyId, scope.companyId), eq(nativeRunResults.runId, heartbeatRuns.id),
      eq(nativeRunResults.id, nativeRunFinalizations.resultId), nativeSuccessfulTerminalCondition(nativeRunResults.resultJson)))
    .innerJoin(failed, and(eq(failed.companyId, scope.companyId), eq(failed.nativeIssueId, scope.issueId), eq(failed.status, "failed"),
      eq(failed.agentId, heartbeatRuns.agentId), eq(failed.responsibleUserId, heartbeatRuns.responsibleUserId),
      or(sql`${failed.id}::text = ${heartbeatRuns.contextSnapshot}->>'previousRunId'`,
        // The run that went on from it was stopped, and this one ended after that.
        sql`exists (select 1 from ${heartbeatRuns} stopped where stopped.company_id = ${scope.companyId} and stopped.native_issue_id = ${scope.issueId}
          and stopped.id <> ${scope.runId} and stopped.context_snapshot->>'previousRunId' = ${failed.id}::text
          and (stopped.status = 'cancelled' or stopped.result_json->'personStop' is not null)
          and stopped.finished_at <= coalesce(${heartbeatRuns.finishedAt}, now()))`)))
    .innerJoin(issueRecoveryActions, and(eq(issueRecoveryActions.companyId, scope.companyId), eq(issueRecoveryActions.sourceIssueId, scope.issueId),
      eq(issueRecoveryActions.kind, "active_run_watchdog"), inArray(issueRecoveryActions.status, ["active", "escalated"]),
      inArray(issueRecoveryActions.cause, [NATIVE_PROVIDER_CRASH_HOLD_CAUSE, NATIVE_CHECKPOINT_RESUME_REFUSED]),
      sql`${issueRecoveryActions.evidence}->>'runId' = ${failed.id}::text`,
      sql`coalesce(${issueRecoveryActions.evidence}#>>'{systemRecovery,state}', 'complete') = 'complete'`, not(executionBlockerPredicate()!),
      sql`not exists (select 1 from ${agentWakeupRequests} back where back.company_id = ${scope.companyId} and back.run_id = ${scope.runId}
        and back.payload->>'crashStartReturned' = ${failed.id}::text
        and coalesce(${failed.resultJson}->'crashInputReturned' <> 'true'::jsonb, true)
        and (${failed.contextSnapshot}->>'wakeCommentId' is not null or jsonb_array_length(coalesce(${failed.contextSnapshot}->'wakeCommentIds', '[]'::jsonb)) > 0))`))
    .where(and(eq(heartbeatRuns.companyId, scope.companyId), eq(heartbeatRuns.id, scope.runId), eq(heartbeatRuns.nativeIssueId, scope.issueId)));
  // Most answers have no card. When there is one, take the task lock first, as a person's click does,
  // then check the answer and card again and resolve in the same transaction.
  if (!(await matching(db).limit(1)).length) return;
  await db.transaction(async tx => {
    const [issue] = await tx.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, scope.companyId), eq(issues.id, scope.issueId))).for("update");
    if (!issue) return;
    const answered = await matching(tx).for("update", { of: [heartbeatRuns, issueRecoveryActions] });
    for (const { id } of answered.filter(run => !stopped(run))) await issueRecoveryActionService(db).resolveActiveForIssue({
      companyId: scope.companyId, sourceIssueId: scope.issueId, actionId: id, status: "resolved", outcome: "restored",
      resolutionNote: "A later run went on from this failed start and answered." }, tx);
  });
}
