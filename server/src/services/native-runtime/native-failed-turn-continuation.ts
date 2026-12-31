import { and, eq, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, type Db } from "@paperclipai/db";
import { NATIVE_RUN_FAILED_RETRY_CAUSE } from "./status-arbiter.js";

type Attempt = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "contextSnapshot" | "wakeupRequestId">;

/** An exact restore of an unopened second try is that same try. Follow one delivered watchdog back to
 * the dispatch, never an unauthenticated previousRunId or a copy of the retry intent in the new context. */
export async function isFailedTurnContinuationRun(db: Pick<Db, "select">,
  run: Attempt & Pick<typeof heartbeatRuns.$inferSelect, "retryOfRunId" | "nativeSessionId">, issueId: string): Promise<boolean> {
  if (await dispatchedRetry(db, run, issueId)) return true;
  if (!run.wakeupRequestId || !run.retryOfRunId || !run.nativeSessionId) return false;
  const [source] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    contextSnapshot: heartbeatRuns.contextSnapshot, wakeupRequestId: heartbeatRuns.wakeupRequestId })
    .from(agentWakeupRequests).innerJoin(issueRecoveryActions, and(
      eq(issueRecoveryActions.companyId, run.companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.returnOwnerAgentId, run.agentId), eq(issueRecoveryActions.kind, "active_run_watchdog"),
      eq(issueRecoveryActions.ownerType, "system"), eq(issueRecoveryActions.cause, "native_provider_process_crashed"),
      eq(issueRecoveryActions.status, "resolved"), eq(issueRecoveryActions.outcome, "restored"),
      sql`${issueRecoveryActions.id}::text = ${agentWakeupRequests.payload}->>'recoveryActionId'`,
      sql`${agentWakeupRequests.idempotencyKey} = 'execution-reconciliation:' || ${issueRecoveryActions.id}::text`,
      sql`${issueRecoveryActions.evidence}->>'continuationDelivery' = 'delivered'`,
      sql`${issueRecoveryActions.evidence}->>'continuationRunId' = ${run.id}`,
      sql`${issueRecoveryActions.evidence}#>>'{freshContinuation,session}' = 'kept'`))
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId),
      eq(heartbeatRuns.id, run.retryOfRunId), eq(heartbeatRuns.nativeSessionId, run.nativeSessionId),
      eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.errorCode, "native_provider_process_crashed"),
      sql`${heartbeatRuns.id}::text = ${issueRecoveryActions.evidence}->>'runId'`,
      sql`${heartbeatRuns.id}::text = ${issueRecoveryActions.evidence}#>>'{freshContinuation,sourceRunId}'`,
      sql`${heartbeatRuns.nativeSessionId}::text = ${issueRecoveryActions.evidence}#>>'{crashSession,nativeSessionId}'`))
    .where(and(eq(agentWakeupRequests.companyId, run.companyId), eq(agentWakeupRequests.agentId, run.agentId),
      eq(agentWakeupRequests.id, run.wakeupRequestId), eq(agentWakeupRequests.runId, run.id),
      eq(agentWakeupRequests.requestedByActorType, "system"), eq(agentWakeupRequests.requestedByActorId, "execution-recovery"),
      eq(agentWakeupRequests.reason, "issue_recovery_action_restored"), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`));
  return !!source && dispatchedRetry(db, source, issueId);
}

/**
 * True when this run was dispatched from the committer's `schedule_retry` wake
 * for an earlier failed turn. The intent id is set by the native-status wake
 * dispatcher, and the intent row itself proves the retry cause, so provider
 * output or a copied context cannot claim or hide the used continuation.
 */
async function dispatchedRetry(db: Pick<Db, "select">, run: Attempt, issueId: string): Promise<boolean> {
  const intentId = run.contextSnapshot?.nativeStatusWakeIntentId;
  if (typeof intentId !== "string" || !/^[0-9a-f-]{36}$/i.test(intentId) || !run.wakeupRequestId) return false;
  // The run's own dispatch receipt must be the one the dispatcher created for
  // this intent, so a copied intent id on another run proves nothing.
  const [dispatch] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.id, run.wakeupRequestId),
    eq(agentWakeupRequests.runId, run.id),
    eq(agentWakeupRequests.requestedByActorId, `native-status-wake-dispatch:${intentId}`),
  )).limit(1);
  if (!dispatch) return false;
  const [intent] = await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, run.companyId),
    eq(agentWakeupRequests.agentId, run.agentId),
    eq(agentWakeupRequests.id, intentId),
    eq(agentWakeupRequests.requestedByActorId, "native-status-committer"),
    sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`,
    sql`${agentWakeupRequests.payload}->>'retryCause' = ${NATIVE_RUN_FAILED_RETRY_CAUSE}`,
  )).limit(1);
  return Boolean(intent);
}
