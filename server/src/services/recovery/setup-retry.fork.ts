import { and, eq, inArray, isNull, or, sql } from "drizzle-orm";
import { agentTaskSessions, chatConversations, environmentLeases, heartbeatRuns, issues, personStopReceipts, type Db } from "@paperclipai/db";
import { readProviderFailure, readRunFailureCause } from "@paperclipai/shared";
import { adapterExecutionControls } from "../adapter-execution-control.js";
import { isAiAuthenticationFailure } from "../ai-auth-failure.js";
import { continuationCauseIsSystemOwned, isSetupFailureBeforeProviderWork, isSystemOwnedFailureCode } from "../continuation-cause.js";
import { hasPendingRunCleanup } from "../execution-blocker.js";
import { hasRequestedStopMark } from "../explicit-native-continuation.js";
import { readFailedBeforeProviderTurnRecord, REFUSED_TURN_COMMAND_CAUSE, STARTUP_REFUSED_SESSION_CAUSE } from "../native-runtime/failed-before-provider-turn.js";
import { hasNativeExecutionStartEvidence } from "../native-runtime/native-execution-start-evidence.js";
import { preTurnFailure } from "../native-runtime/pre-turn-session.js";
import { isProviderQuotaActionRequired } from "../provider-quota-reset.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE } from "../remote-workspace-writer-hold.js";
import { readSetupCommandFailure } from "../workspace-setup-command-failure.js";

// Ownership, not permission. Release, the stranded pass and the assigned-work
// sweep must agree even on the *second* failure and on a refused retry. Before
// runtime selection a Runner start is still a legacy row. A first assignment
// without a saved conversation keeps its existing recovery paths.
export async function conversationSetup(db: Db, companyId: string, issueId: string, runId: string) {
  const r = heartbeatRuns;
  const [row] = await db.select({ run: r }).from(r).innerJoin(issues, and(eq(issues.companyId, companyId),
    eq(issues.id, issueId), eq(issues.assigneeAgentId, r.agentId), isNull(issues.assigneeUserId), isNull(issues.hiddenAt),
    inArray(issues.status, ["todo", "in_progress", "blocked"]), sql`${issues.originKind} is distinct from 'chat_channel'`))
    .where(and(eq(r.companyId, companyId), eq(r.id, runId), eq(r.issueId, issueId), eq(r.scopeKind, "issue"),
      eq(r.status, "failed"), eq(r.errorCode, "setup_failed"), sql`${r.contextSnapshot}->>'issueId' = ${issueId}`,
      sql`${r.error} is distinct from ${REMOTE_WORKSPACE_WRITER_PENDING_MESSAGE}`,
      sql`not exists (select 1 from ${chatConversations} where company_id = ${companyId} and issue_id = ${issueId})`,
      or(eq(r.runtimeMode, "native"), sql`${r.runnerProfileJson}#>>'{adapterDispatch,adapterType}' = 'paperclip_runner'`),
      or(sql`${r.sessionIdBefore} is not null`, sql`${r.contextSnapshot} ? 'setupRetryOfRunId'`,
        sql`exists (select 1 from ${agentTaskSessions} saved where saved.company_id = ${companyId}
          and saved.agent_id = ${r.agentId} and saved.task_key = ${issueId} and saved.adapter_type = 'paperclip_runner'
          and saved.last_run_id is not null and saved.created_at <= ${r.createdAt})`,
        // A reset can already have removed the pointer. History distinguishes
        // this from a first assignment, but never supplies the retry's session.
        sql`exists (select 1 from ${heartbeatRuns} prior where prior.company_id = ${companyId}
          and prior.native_issue_id = ${issueId} and prior.agent_id = ${r.agentId} and prior.status = 'succeeded'
          and prior.native_session_id is not null and prior.created_at < ${r.createdAt})`)));
  return row?.run;
}

export async function setupRetryDecision(db: Db, run: typeof heartbeatRuns.$inferSelect) {
  const { companyId, agentId, issueId, id: runId, resultJson: result, contextSnapshot: context } = run;
  if (hasRequestedStopMark(run) || result?.personStopPresses ||
      (await db.select({ id: personStopReceipts.runId }).from(personStopReceipts)
        .where(eq(personStopReceipts.runId, runId)).limit(1)).length) return "stop";
  const provider = readProviderFailure(result?.providerFailure);
  const causes = [readRunFailureCause(result), readFailedBeforeProviderTurnRecord(run.runnerProfileJson)?.technicalCause];
  if (!issueId || !run.finishedAt || context?.setupRetryOfRunId || context?.requireSameSession ||
      !continuationCauseIsSystemOwned(run) || isProviderQuotaActionRequired(run) ||
      causes.some(cause => cause && (!isSystemOwnedFailureCode(cause) || isAiAuthenticationFailure(cause) ||
        [REFUSED_TURN_COMMAND_CAUSE, STARTUP_REFUSED_SESSION_CAUSE, "budget_exhausted", "provider_http_401", "provider_http_403"].includes(cause))) ||
      provider?.retryability === "requires_action" || provider?.category === "invalid_request" || provider?.category === "model_unavailable" ||
      result?.configurationIncomplete || result?.workspaceValidation || readSetupCommandFailure(result, run.error)) return "refused";

  // A click can win before the booking transaction. It spends this try too,
  // but a retry of some other failure can itself be the first failed setup.
  const parent = run.retryOfRunId ?? (context?.wakeReason === "task_retry" ? context.previousRunId : null);
  if (typeof parent === "string" && (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId), eq(heartbeatRuns.agentId, agentId),
    sql`${heartbeatRuns.id}::text = ${parent}`, eq(heartbeatRuns.errorCode, "setup_failed"))).limit(1)).length) return "refused";

  if (run.runtimeMode === "legacy" && (!isSetupFailureBeforeProviderWork(run) || run.runtimeModeResolvedAt ||
      run.runnerInstanceId || run.processPid || run.processGroupId || run.processStartedAt || run.runnerProfileJson?.nativeExecutionInput ||
      await hasNativeExecutionStartEvidence(db, run))) return "refused";
  if (!await preTurnFailure(db, { companyId, agentId, issueId, runId }, "setup")) return "refused";

  // A failed status precedes teardown. Neither a released timestamp alone nor
  // a missing lease for a recorded remote workspace proves a remote stop.
  if (adapterExecutionControls.has(runId) || (run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt > new Date()) ||
      await hasPendingRunCleanup(db, companyId, runId)) return "settling";
  const leases = await db.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    eq(environmentLeases.heartbeatRunId, runId)));
  if ((!leases.length && run.runnerProfileJson?.remoteWorkspace) || leases.some(lease => lease.issueId !== issueId ||
      (lease.provider === "local" ? !lease.releasedAt || lease.cleanupStatus !== "success" : !hasRemoteTerminationReceipt(lease)))) return "settling";
  return "retry";
}
